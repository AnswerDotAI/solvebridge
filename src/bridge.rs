use crate::exec::{ExecOutput, run_osascript, run_sdef};
use crate::protocol::{DEFAULT_CHAN, HelloFrame, IncomingFrame, InstanceInfo, PLATFORM, ReplyFrame, http_to_ws_url};
use crate::store::Prefs;
use futures_util::{SinkExt, StreamExt};
use serde::Deserialize;
use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinHandle;
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::http::HeaderValue;
use uuid::Uuid;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ApprovalDecision { Approve, ApproveAndTrust, Deny }

pub const APPROVAL_TIMEOUT: Duration = Duration::from_secs(120);

pub struct ApprovalRequest { pub req_id: String, pub instance_id: i64, pub script: String, pub respond: oneshot::Sender<ApprovalDecision> }

pub enum ApprovalEvent { Request(ApprovalRequest), Cancel(String) }

struct CancelGuard { req_id: Option<String>, tx: mpsc::UnboundedSender<ApprovalEvent> }

impl Drop for CancelGuard { fn drop(&mut self) { if let Some(id) = self.req_id.take() { let _ = self.tx.send(ApprovalEvent::Cancel(id)); } } }

pub type RunnerFn = Arc<dyn Fn(String) -> Pin<Box<dyn Future<Output = Result<ExecOutput, String>> + Send>> + Send + Sync>;

pub fn default_runner() -> RunnerFn { Arc::new(|script: String| Box::pin(async move { run_osascript(&script).await })) }

#[derive(Clone)]
pub struct WsSessionConfig {
    pub ws_url: String, pub cookie: String, pub instance_id: i64, pub auto_approve: Arc<AtomicBool>, pub approval_tx: mpsc::UnboundedSender<ApprovalEvent>,
    pub approval_timeout: Duration, pub runner: RunnerFn,
    /// Told `(instance_id, connected)` when a session opens and when it ends.
    pub status_tx: mpsc::UnboundedSender<(i64, bool)>,
}

struct ConnectedGuard<'a>(&'a WsSessionConfig);

impl<'a> ConnectedGuard<'a> { fn new(cfg: &'a WsSessionConfig) -> Self { let _ = cfg.status_tx.send((cfg.instance_id, true)); Self(cfg) } }

impl Drop for ConnectedGuard<'_> { fn drop(&mut self) { let _ = self.0.status_tx.send((self.0.instance_id, false)); } }

/// Ask the user, unless this instance is trusted. No answer in time means no.
async fn approved(cfg: &WsSessionConfig, script: &str) -> bool {
    if cfg.auto_approve.load(Ordering::Relaxed) { return true; }
    let (respond, answer) = oneshot::channel();
    let req_id = Uuid::new_v4().to_string();
    let mut cancel = CancelGuard { req_id: Some(req_id.clone()), tx: cfg.approval_tx.clone() };
    let req = ApprovalRequest { req_id, instance_id: cfg.instance_id, script: script.into(), respond };
    if cfg.approval_tx.send(ApprovalEvent::Request(req)).is_err() { return false; }
    let Ok(Ok(decision)) = tokio::time::timeout(cfg.approval_timeout, answer).await else { return false };
    cancel.req_id = None;
    decision != ApprovalDecision::Deny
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
    // Dropping the set stops the writer and any script still waiting.
    let mut handlers: tokio::task::JoinSet<()> = tokio::task::JoinSet::new();

    handlers.spawn(async move { while let Some(msg) = out_rx.recv().await { if sink.send(msg).await.is_err() { break; } } });

    if let Ok(hello) = serde_json::to_string(&HelloFrame::current()) { let _ = out_tx.send(Message::Text(hello.into())); }

    while let Some(Ok(frame)) = stream.next().await {
        while handlers.try_join_next().is_some() {}
        match frame {
            Message::Text(text) => {
                let Ok(msg) = serde_json::from_str::<IncomingFrame>(&text) else { continue; };
                let (Some(id), Some(cmd)) = (msg.id, msg.cmd) else { continue; };
                match cmd.as_str() {
                    "ping" => send_reply(&out_tx, &ReplyFrame::Ping { id, ok: true, platform: PLATFORM.into() }),
                    "osascript" => {
                        let (script, out_tx, cfg) = (msg.script.unwrap_or_default(), out_tx.clone(), cfg.clone());
                        handlers.spawn(async move {
                            let reply = if approved(&cfg, &script).await { exec_reply(id, (cfg.runner)(script).await) }
                            else { ReplyFrame::Error { id, error: "denied by user".into() } };
                            send_reply(&out_tx, &reply);
                        });
                    }
                    "sdef" => {
                        let (app, out_tx) = (msg.app.unwrap_or_default(), out_tx.clone());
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

struct ManagedConn { ws_url: String, auto_approve: Arc<AtomicBool>, handle: JoinHandle<()> }

pub struct BridgeManager {
    conns: HashMap<i64, ManagedConn>, approval_tx: mpsc::UnboundedSender<ApprovalEvent>, status_tx: mpsc::UnboundedSender<(i64, bool)>, runner: RunnerFn
}

impl BridgeManager {
    pub fn new(approval_tx: mpsc::UnboundedSender<ApprovalEvent>, status_tx: mpsc::UnboundedSender<(i64, bool)>) -> Self {
        Self { conns: HashMap::new(), approval_tx, status_tx, runner: default_runner() }
    }

    pub fn sync(&mut self, instances: &[InstanceInfo], prefs: &Prefs, token: &str) {
        let wanted: HashMap<i64, String> = instances.iter().filter(|i| i.running && prefs.is_enabled(i.id, i.owned))
            .filter_map(|i| Some((i.id, http_to_ws_url(i.url.as_deref()?, DEFAULT_CHAN).ok()?))).collect();
        // An aborted session reports its own disconnection and cancels its approvals.
        self.conns.retain(|id, conn| {
            let keep = wanted.get(id) == Some(&conn.ws_url);
            if !keep { conn.handle.abort(); }
            keep
        });
        for (id, ws_url) in wanted {
            let auto = prefs.is_auto_approve(id);
            if let Some(conn) = self.conns.get(&id) { conn.auto_approve.store(auto, Ordering::Relaxed); continue; }
            let auto_approve = Arc::new(AtomicBool::new(auto));
            let cfg = WsSessionConfig { ws_url: ws_url.clone(), cookie: token.into(), instance_id: id, auto_approve: auto_approve.clone(),
                approval_tx: self.approval_tx.clone(), approval_timeout: APPROVAL_TIMEOUT, runner: self.runner.clone(), status_tx: self.status_tx.clone() };
            let handle = tokio::spawn(async move {
                let mut backoff = Duration::from_secs(1);
                loop {
                    if run_ws_session(&cfg).await.is_ok() { backoff = Duration::from_secs(1); }
                    tokio::time::sleep(backoff).await;
                    backoff = (backoff * 2).min(Duration::from_secs(15));
                }
            });
            self.conns.insert(id, ManagedConn { ws_url, auto_approve, handle });
        }
    }

    pub fn set_auto_approve(&self, id: i64, enabled: bool) { if let Some(conn) = self.conns.get(&id) { conn.auto_approve.store(enabled, Ordering::Relaxed); } }

    pub fn disconnect_all(&mut self) { for (_, conn) in self.conns.drain() { conn.handle.abort(); } }
}
