use crate::exec::{ExecOutput, run_osascript, run_sdef};
use crate::protocol::{DEFAULT_CHAN, HelloFrame, IncomingFrame, InstanceInfo, PLATFORM, ReplyFrame, http_to_ws_url};
use crate::store::Prefs;
use crate::{Event, Task};
use futures_util::{SinkExt, StreamExt};
use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use tokio::sync::{mpsc, oneshot};
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::http::HeaderValue;
use uuid::Uuid;

const APPROVAL_TIMEOUT: Duration = Duration::from_secs(120);

/// Sending on `approve` runs the script. Dropping it refuses.
#[derive(Debug)]
pub struct ApprovalRequest { pub req_id: String, pub instance_id: i64, pub script: String, pub approve: oneshot::Sender<()> }

/// Withdraws a request once it's settled or its session has gone
struct Withdraw(String, mpsc::UnboundedSender<Event>);

impl Drop for Withdraw { fn drop(&mut self) { let _ = self.1.send(Event::Cancel(std::mem::take(&mut self.0))); } }

pub type RunnerFn = Arc<dyn Fn(String) -> Pin<Box<dyn Future<Output = Result<ExecOutput, String>> + Send>> + Send + Sync>;

#[derive(Clone)]
pub struct WsSessionConfig {
    pub ws_url: String, pub cookie: String, pub instance_id: i64, pub auto_approve: Arc<AtomicBool>, pub approval_timeout: Duration,
    pub runner: Option<RunnerFn>, pub events: mpsc::UnboundedSender<Event>
}

struct ConnectedGuard<'a>(&'a WsSessionConfig);

impl<'a> ConnectedGuard<'a> {
    fn new(cfg: &'a WsSessionConfig) -> Self { let _ = cfg.events.send(Event::Connection(cfg.instance_id, true)); Self(cfg) }
}

impl Drop for ConnectedGuard<'_> { fn drop(&mut self) { let _ = self.0.events.send(Event::Connection(self.0.instance_id, false)); } }

/// Ask the user, unless this instance is trusted. No answer in time means no.
async fn approved(cfg: &WsSessionConfig, script: &str) -> bool {
    if cfg.auto_approve.load(Ordering::Relaxed) { return true; }
    let (approve, approval) = oneshot::channel();
    let req_id = Uuid::new_v4().to_string();
    let _withdraw = Withdraw(req_id.clone(), cfg.events.clone());
    let _ = cfg.events.send(Event::Approval(ApprovalRequest { req_id, instance_id: cfg.instance_id, script: script.into(), approve }));
    matches!(tokio::time::timeout(cfg.approval_timeout, approval).await, Ok(Ok(())))
}

/// Serve one connection until it ends. `Err` means it never opened.
pub async fn run_ws_session(cfg: &WsSessionConfig) -> Result<(), String> {
    let mut req = cfg.ws_url.as_str().into_client_request().map_err(|e| format!("invalid websocket request `{}`: {e}", cfg.ws_url))?;
    if !cfg.cookie.is_empty() {
        let cookie_val = HeaderValue::from_str(&format!("_solveit={}", cfg.cookie)).map_err(|e| format!("invalid cookie header: {e}"))?;
        req.headers_mut().insert("Cookie", cookie_val);
    }

    let (ws, _) = connect_async(req).await.map_err(|e| format!("websocket connect failed: {e}"))?;
    let _connected = ConnectedGuard::new(cfg);

    let (mut sink, mut stream) = ws.split();
    let (out_tx, mut out_rx) = mpsc::unbounded_channel::<Message>();
    let write = async move { while let Some(msg) = out_rx.recv().await { if sink.send(msg).await.is_err() { break; } } };
    let mut writer = std::pin::pin!(write);
    // Dropping the set stops any script still waiting.
    let mut handlers: tokio::task::JoinSet<()> = tokio::task::JoinSet::new();

    if let Ok(hello) = serde_json::to_string(&HelloFrame::current()) { let _ = out_tx.send(Message::Text(hello.into())); }

    loop {
        let frame = tokio::select! {
            biased;
            _ = &mut writer => break,
            next = stream.next() => match next { Some(Ok(frame)) => frame, _ => break },
        };
        while handlers.try_join_next().is_some() {}
        match frame {
            Message::Text(text) => {
                let Ok(msg) = serde_json::from_str::<IncomingFrame>(&text) else { continue; };
                let id = msg.id;
                match msg.cmd.as_str() {
                    "ping" => send_reply(&out_tx, &ReplyFrame::Ping { id, ok: true, platform: PLATFORM.into() }),
                    "osascript" => {
                        let (script, out_tx, cfg) = (msg.script, out_tx.clone(), cfg.clone());
                        handlers.spawn(async move {
                            let reply = if approved(&cfg, &script).await {
                                exec_reply(id, match &cfg.runner { Some(f) => f(script).await, None => run_osascript(&script).await })
                            } else { ReplyFrame::Error { id, error: "denied by user".into() } };
                            send_reply(&out_tx, &reply);
                        });
                    }
                    "sdef" => {
                        let (app, out_tx) = (msg.app, out_tx.clone());
                        handlers.spawn(async move { send_reply(&out_tx, &exec_reply(id, run_sdef(&app).await)); });
                    }
                    other => send_reply(&out_tx, &ReplyFrame::Error { id, error: format!("unknown command `{other}`") }),
                }
            }
            Message::Ping(payload) => { let _ = out_tx.send(Message::Pong(payload)); }
            Message::Close(_) => break,
            _ => {}
        }
    }
    Ok(())
}

fn send_reply(out_tx: &mpsc::UnboundedSender<Message>, reply: &ReplyFrame) {
    if let Ok(raw) = serde_json::to_string(reply) { let _ = out_tx.send(Message::Text(raw.into())); }
}

fn exec_reply(id: String, res: Result<ExecOutput, String>) -> ReplyFrame {
    match res {
        Ok(out) => ReplyFrame::Exec { id, stdout: out.stdout, stderr: out.stderr, returncode: out.returncode }, Err(error) => ReplyFrame::Error { id, error }
    }
}

/// Run `session` for ever. The wait doubles up to 15 seconds while sessions fail to open, and starts again after one that did.
pub(crate) async fn keep_open<F: Future<Output = Result<(), E>>, E>(session: impl Fn() -> F) {
    let mut wait = Duration::from_secs(1);
    loop {
        if session().await.is_ok() { wait = Duration::from_secs(1); }
        tokio::time::sleep(wait).await;
        wait = (wait * 2).min(Duration::from_secs(15));
    }
}

struct ManagedConn { ws_url: String, auto_approve: Arc<AtomicBool>, _session: Task }

pub struct BridgeManager { conns: HashMap<i64, ManagedConn>, events: mpsc::UnboundedSender<Event> }

impl BridgeManager {
    pub fn new(events: mpsc::UnboundedSender<Event>) -> Self { Self { conns: HashMap::new(), events } }

    /// Connect to each enabled running instance and drop every other connection. A dropped session reports that it ended and withdraws its requests.
    pub fn sync(&mut self, instances: &[InstanceInfo], prefs: &Prefs, token: &str) {
        let wanted: HashMap<i64, String> = instances.iter().filter(|i| i.running && prefs.is_enabled(i.id, i.owned))
            .filter_map(|i| Some((i.id, http_to_ws_url(i.url.as_deref()?, DEFAULT_CHAN).ok()?))).collect();
        self.conns.retain(|id, conn| wanted.get(id) == Some(&conn.ws_url));
        for (id, ws_url) in wanted {
            let auto = prefs.is_auto_approve(id);
            if let Some(conn) = self.conns.get(&id) { conn.auto_approve.store(auto, Ordering::Relaxed); continue; }
            let auto_approve = Arc::new(AtomicBool::new(auto));
            let cfg = WsSessionConfig { ws_url: ws_url.clone(), cookie: token.into(), instance_id: id, auto_approve: auto_approve.clone(),
                approval_timeout: APPROVAL_TIMEOUT, runner: None, events: self.events.clone() };
            let session = Task::spawn(async move { keep_open(|| run_ws_session(&cfg)).await });
            self.conns.insert(id, ManagedConn { ws_url, auto_approve, _session: session });
        }
    }

    pub fn disconnect_all(&mut self) { self.conns.clear(); }
}
