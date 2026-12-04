use crate::exec::{ExecOutput, run_osascript, run_sdef};
use crate::protocol::{DEFAULT_CHAN, HelloFrame, IncomingFrame, InstanceInfo, PLATFORM, ReplyFrame, http_to_ws_url};
use crate::store::Prefs;
use futures_util::{SinkExt, StreamExt};
use serde::Deserialize;
use std::collections::{HashMap, HashSet};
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

pub struct ApprovalRequest {
    pub req_id: String, pub instance_id: i64, pub instance_name: String, pub script: String, pub respond: oneshot::Sender<ApprovalDecision>
}

pub enum ApprovalEvent { Request(ApprovalRequest), Cancel(String) }

struct CancelGuard { req_id: Option<String>, tx: mpsc::UnboundedSender<ApprovalEvent> }

impl Drop for CancelGuard { fn drop(&mut self) { if let Some(id) = self.req_id.take() { let _ = self.tx.send(ApprovalEvent::Cancel(id)); } } }

pub type RunnerFn = Arc<dyn Fn(String) -> Pin<Box<dyn Future<Output = Result<ExecOutput, String>> + Send>> + Send + Sync>;

pub fn default_runner() -> RunnerFn { Arc::new(|script: String| Box::pin(async move { run_osascript(&script).await })) }

pub struct WsSessionConfig {
    pub ws_url: String, pub cookie: String, pub instance_id: i64, pub instance_name: String, pub auto_approve: Arc<AtomicBool>,
    pub approval_tx: mpsc::UnboundedSender<ApprovalEvent>, pub approval_timeout: Duration, pub runner: RunnerFn,
    pub on_connected: Option<Arc<dyn Fn(bool) + Send + Sync>>
}

pub async fn run_ws_session(cfg: WsSessionConfig) -> Result<(), String> {
    let WsSessionConfig { ws_url, cookie, instance_id, instance_name, auto_approve, approval_tx, approval_timeout, runner, on_connected } = cfg;
    let mut req = ws_url.as_str().into_client_request().map_err(|e| format!("invalid websocket request `{ws_url}`: {e}"))?;
    if !cookie.is_empty() {
        let cookie_val = HeaderValue::from_str(&format!("_solveit={cookie}")).map_err(|e| format!("invalid cookie header: {e}"))?;
        req.headers_mut().insert("Cookie", cookie_val);
    }

    let (ws, _) = connect_async(req).await.map_err(|e| format!("websocket connect failed: {e}"))?;

    if let Some(cb) = &on_connected { cb(true); }

    struct ConnectedGuard(Option<Arc<dyn Fn(bool) + Send + Sync>>);
    impl Drop for ConnectedGuard { fn drop(&mut self) { if let Some(cb) = &self.0 { cb(false); } } }
    let _conn_guard = ConnectedGuard(on_connected);

    let (mut sink, mut stream) = ws.split();
    let (out_tx, mut out_rx) = mpsc::unbounded_channel::<Message>();
    let mut handlers: tokio::task::JoinSet<()> = tokio::task::JoinSet::new();

    handlers.spawn(async move { while let Some(msg) = out_rx.recv().await { if sink.send(msg).await.is_err() { break; } } });

    if let Ok(hello) = serde_json::to_string(&HelloFrame::current()) { let _ = out_tx.send(Message::Text(hello.into())); }

    let mut result = Ok(());
    while let Some(frame) = stream.next().await {
        while handlers.try_join_next().is_some() {}
        match frame {
            Ok(Message::Text(text)) => {
                let Ok(msg) = serde_json::from_str::<IncomingFrame>(&text) else { continue; };
                let (Some(id), Some(cmd)) = (msg.id, msg.cmd) else { continue; };
                match cmd.as_str() {
                    "ping" => {
                        let reply = ReplyFrame::Ping { id, ok: true, platform: PLATFORM.into() };
                        send_reply(&out_tx, &reply);
                    }
                    "osascript" => {
                        let script = msg.script.unwrap_or_default();
                        let out_tx = out_tx.clone();
                        let auto_approve = auto_approve.clone();
                        let approval_tx = approval_tx.clone();
                        let runner = runner.clone();
                        let inst_name = instance_name.clone();
                        handlers.spawn(async move {
                            let allowed = if auto_approve.load(Ordering::Relaxed) { true } else {
                                let (resp_tx, resp_rx) = oneshot::channel();
                                let req_id = Uuid::new_v4().to_string();
                                let mut cancel_guard = CancelGuard { req_id: Some(req_id.clone()), tx: approval_tx.clone() };
                                let req = ApprovalRequest { req_id, instance_id, instance_name: inst_name, script: script.clone(), respond: resp_tx };
                                if approval_tx.send(ApprovalEvent::Request(req)).is_err() { cancel_guard.req_id = None; false } else {
                                    match tokio::time::timeout(approval_timeout, resp_rx).await {
                                        Ok(Ok(dec)) => {
                                            cancel_guard.req_id = None;
                                            matches!(dec, ApprovalDecision::Approve | ApprovalDecision::ApproveAndTrust)
                                        }
                                        _ => false,
                                    }
                                }
                            };
                            if !allowed { send_reply(&out_tx, &ReplyFrame::Error { id, error: "denied by user".into() }); return; }
                            send_reply(&out_tx, &exec_reply(id, runner(script).await));
                        });
                    }
                    "sdef" => {
                        let app = msg.app.unwrap_or_default();
                        let out_tx = out_tx.clone();
                        handlers.spawn(async move { send_reply(&out_tx, &exec_reply(id, run_sdef(&app).await)); });
                    }
                    other => { send_reply(&out_tx, &ReplyFrame::Error { id, error: format!("unknown command `{other}`") }); }
                }
            }
            Ok(Message::Ping(payload)) => { let _ = out_tx.send(Message::Pong(payload)); }
            Ok(Message::Close(_)) => break,
            Ok(_) => {}
            Err(e) => { result = Err(format!("websocket read error: {e}")); break; }
        }
    }

    handlers.abort_all();
    result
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

#[derive(Default)]
pub struct BridgeManager { conns: HashMap<i64, ManagedConn> }

impl BridgeManager {
    pub fn sync(
        &mut self, instances: &[InstanceInfo], prefs: &Prefs, token: &str, approval_tx: &mpsc::UnboundedSender<ApprovalEvent>,
        status_tx: &mpsc::UnboundedSender<(i64, bool)>, runner: &RunnerFn) {
        let mut wanted = HashSet::new();
        for inst in instances {
            if !inst.running || !prefs.is_enabled(inst.id, inst.owned) { continue; }
            let Some(url) = inst.url.as_deref() else { continue; };
            let Ok(ws_url) = http_to_ws_url(url, DEFAULT_CHAN) else { continue; };
            wanted.insert(inst.id);
            let auto = prefs.is_auto_approve(inst.id);
            if let Some(existing) = self.conns.get(&inst.id) {
                existing.auto_approve.store(auto, Ordering::Relaxed);
                if existing.ws_url == ws_url { continue; }
                existing.handle.abort();
                self.conns.remove(&inst.id);
            }

            let auto_flag = Arc::new(AtomicBool::new(auto));
            let ws_url_task = ws_url.clone();
            let cookie = token.to_string();
            let inst_id = inst.id;
            let inst_name = if inst.owned { inst.name.clone() } else { format!("{} (shared)", inst.name) };
            let auto_task = auto_flag.clone();
            let approval_tx = approval_tx.clone();
            let status_tx = status_tx.clone();
            let runner = runner.clone();

            let handle = tokio::spawn(async move {
                let mut backoff = Duration::from_secs(1);
                let cb: Arc<dyn Fn(bool) + Send + Sync> = Arc::new(move |connected| {
                    let _ = status_tx.send((inst_id, connected));
                });
                loop {
                    let res = run_ws_session(WsSessionConfig { ws_url: ws_url_task.clone(), cookie: cookie.clone(), instance_id: inst_id,
                        instance_name: inst_name.clone(), auto_approve: auto_task.clone(), approval_tx: approval_tx.clone(), approval_timeout: APPROVAL_TIMEOUT,
                        runner: runner.clone(), on_connected: Some(cb.clone()) }).await;
                    if res.is_ok() { backoff = Duration::from_secs(1); }
                    tokio::time::sleep(backoff).await;
                    backoff = (backoff * 2).min(Duration::from_secs(15));
                }
            });

            self.conns.insert(inst.id, ManagedConn { ws_url, auto_approve: auto_flag, handle });
        }

        let stale: Vec<i64> = self.conns.keys().copied().filter(|id| !wanted.contains(id)).collect();
        for id in stale {
            if let Some(conn) = self.conns.remove(&id) {
                conn.handle.abort();
                let _ = status_tx.send((id, false));
            }
        }
    }

    pub fn set_auto_approve(&self, id: i64, enabled: bool) { if let Some(conn) = self.conns.get(&id) { conn.auto_approve.store(enabled, Ordering::Relaxed); } }

    pub fn disconnect_all(&mut self) { for (_, conn) in self.conns.drain() { conn.handle.abort(); } }
}
