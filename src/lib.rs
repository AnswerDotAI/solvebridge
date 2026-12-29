pub mod auth;
pub mod bridge;
pub mod exec;
pub mod instances;
pub mod protocol;
pub mod store;

use crate::bridge::{ApprovalRequest, BridgeManager};
use crate::instances::watch_instances;
use crate::protocol::InstanceInfo;
use crate::store::{Prefs, toggle};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::{HashSet, VecDeque};
use std::process::Stdio;
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::Command;
use tokio::sync::{mpsc::{self, UnboundedSender}, watch};
use tokio::task::AbortHandle;

const CONFIRM_HTML: &str = include_str!("../ui/index.html");

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Choice { Approve, ApproveAndTrust, Deny }

#[derive(Debug, Deserialize)]
pub struct Decision { req_id: String, decision: Choice }

/// Everything that can change the menu or the approval window
#[derive(Debug)]
pub enum Event {
    Snapshot(Vec<InstanceInfo>),
    Instance(InstanceInfo),
    AuthExpired,
    Note(String),
    SignedIn(Result<String, String>),
    /// Sent when a session opens or ends so the menu refreshes
    Connection,
    Approval(ApprovalRequest),
    Cancel(String),
    Decision(Decision),
    /// The approval window has gone. `Some(req_id)` if the user closed it while showing that request, `None` if it failed.
    WindowClosed(Option<String>),
}

/// A background task that stops when dropped
pub struct Task(AbortHandle);

impl Task { pub fn spawn(task: impl Future<Output: Send> + Send + 'static) -> Self { Self(tokio::spawn(task).abort_handle()) } }

impl Drop for Task { fn drop(&mut self) { self.0.abort(); } }

fn label(title: impl Into<String>) -> Value { json!({ "title": title.into(), "enabled": false }) }
fn action(id: &str, title: &str, enabled: bool) -> Value { json!({ "id": id, "title": title, "enabled": enabled }) }
fn check(id: String, title: &str, checked: bool) -> Value { json!({ "id": id, "title": title, "enabled": true, "checked": checked }) }

/// What the menu shows
#[derive(Default)]
pub struct State {
    pub prefs: Prefs, pub direct_url: Option<String>, pub token: Option<String>, pub sign_in: Option<Task>, pub note: Option<String>,
    pub instances: Vec<InstanceInfo>, pub connected: HashSet<i64>
}

impl State {
    /// Imp's menu, in the JSON it reads
    pub fn menu(&self) -> Value {
        let (direct, lp_url) = (self.direct_url.as_deref(), self.prefs.lp_url());
        let title = if direct.is_some() {
            format!("Solvebridge — Direct ({})", if self.connected.contains(&0) { "connected" } else { "disconnected" })
        } else if self.sign_in.is_some() { "Solvebridge — Signing in...".into() }
        else if self.token.is_some() { format!("Solvebridge ({} connected)", self.connected.len()) }
        else { "Solvebridge (not signed in)".into() };

        let mut items = Vec::new();
        if let Some(url) = direct { items.push(label(format!("Target: {url}"))); }
        else if lp_url != store::DEFAULT_LP_URL { items.push(label(format!("Server: {lp_url}"))); }
        if let Some(note) = &self.note { items.push(label(note.char_indices().nth(72).map_or(note.clone(), |(end, _)| format!("{}...", &note[..end])))); }
        if !items.is_empty() { items.push(json!({ "sep": true })); }

        if direct.is_none() && self.token.is_none() { items.push(action("sign_in", "Sign in with Solveit...", self.sign_in.is_none())); } else {
            let mut instances: Vec<_> = self.instances.iter().collect();
            instances.sort_by_key(|&i| (!i.owned, &i.name, i.id));
            if instances.is_empty() { items.push(label("No instances found")); }
            for group in instances.chunk_by(|a, b| a.owned == b.owned) {
                if !group[0].owned {
                    if group.len() < instances.len() { items.push(json!({ "sep": true })); }
                    items.push(label("Shared with you"));
                }
                items.extend(group.iter().map(|i| self.instance_menu(i)));
            }
            if direct.is_none() {
                items.extend([json!({ "sep": true }), action("refresh", "Refresh Instances", true), action("sign_out", "Sign out", true)]);
            }
        }
        json!({ "title": title, "items": items })
    }

    fn instance_menu(&self, inst: &InstanceInfo) -> Value {
        let (enabled, connected) = (self.prefs.is_enabled(inst.id, inst.owned), self.connected.contains(&inst.id));
        let state = if !enabled { "paused" } else if connected { "connected" } else if inst.running { "connecting" } else { "stopped" };
        json!({ "title": format!("{} {} ({state})", if connected { "●" } else { "○" }, inst.name), "items": [
            check(format!("enable:{}", inst.id), "Enabled", enabled),
            check(format!("auto:{}", inst.id), "Auto-approve osascript", self.prefs.is_auto_approve(inst.id)),
        ] })
    }
}

/// The request shown in the approval window
#[derive(Clone, PartialEq, Serialize)]
struct Pending { req_id: String, instance_name: String, script: String, queued: usize }

struct App {
    state: State, client: reqwest::Client, events: UnboundedSender<Event>, bridges: BridgeManager, watcher: Option<Task>, pending: VecDeque<ApprovalRequest>,
    window: Option<watch::Sender<Pending>>
}

impl App {
    fn new(events: UnboundedSender<Event>) -> Self {
        let direct_url = std::env::var("SOLVEIT_URL").ok().map(|s| s.trim().trim_end_matches('/').to_string()).filter(|s| !s.is_empty());
        let token = if direct_url.is_some() { None } else { store::load_token() };
        Self { state: State { prefs: Prefs::load(), direct_url, token, ..Default::default() }, client: reqwest::Client::new(),
            bridges: BridgeManager::new(events.clone()), events, watcher: None, pending: VecDeque::new(), window: None }
    }

    fn watch(&mut self) {
        let st = &mut self.state;
        if let Some(url) = st.direct_url.clone() {
            st.instances = vec![InstanceInfo { id: 0, name: "local".into(), running: true, owned: true, url: Some(url) }];
            self.sync_bridges();
        } else if let Some(token) = st.token.clone() {
            self.watcher = Some(Task::spawn(watch_instances(self.client.clone(), st.prefs.lp_url(), token, self.events.clone())));
        }
    }

    fn sync_bridges(&mut self) {
        let st = &self.state;
        let token = if st.direct_url.is_some() { Some("") } else { st.token.as_deref() };
        if let Some(token) = token { self.bridges.sync(&st.instances, &st.prefs, token); }
    }

    fn save_prefs(&mut self) {
        if let Err(e) = self.state.prefs.save() { eprintln!("solvebridge: failed to save preferences: {e}"); }
        self.sync_bridges();
        for req in std::mem::take(&mut self.pending) {
            if self.state.prefs.is_auto_approve(req.instance_id) { let _ = req.approve.send(()); } else { self.pending.push_back(req); }
        }
    }

    fn sign_in(&mut self) {
        self.state.note = Some("Opening browser for sign-in...".into());
        let (client, lp_url, events) = (self.client.clone(), self.state.prefs.lp_url(), self.events.clone());
        self.state.sign_in = Some(Task::spawn(async move {
            let token = async {
                let (paircode, url) = auth::start_cli_login(&client, &lp_url).await?;
                open::that(&url).map_err(|e| format!("failed to open browser: {e}"))?;
                let _ = events.send(Event::Note("Waiting for browser sign-in...".into()));
                auth::poll_cli_token(&client, &lp_url, &paircode, Duration::from_secs(2), Duration::from_secs(600)).await
            }.await;
            let _ = events.send(Event::SignedIn(token));
        }));
    }

    /// Sessions cancel their own approvals as they stop.
    fn sign_out(&mut self) {
        store::delete_token();
        self.state = State { prefs: std::mem::take(&mut self.state.prefs), ..Default::default() };
        self.watcher = None;
        self.bridges.disconnect_all();
    }

    fn click(&mut self, id: &str) {
        let (action, inst) = id.split_once(':').map_or((id, None), |(action, inst)| (action, inst.parse().ok()));
        match (action, inst) {
            ("sign_in", _) => self.sign_in(),
            ("sign_out", _) => self.sign_out(),
            ("refresh", _) => self.watch(),
            ("enable", Some(id)) => {
                if let Some(inst) = self.state.instances.iter().find(|i| i.id == id) {
                    self.state.prefs.toggle_enabled(id, inst.owned);
                    self.save_prefs();
                }
            }
            ("auto", Some(id)) => {
                toggle(&mut self.state.prefs.auto_approve_instances, id);
                self.save_prefs();
            }
            _ => {}
        }
    }

    fn handle(&mut self, event: Event) {
        let st = &mut self.state;
        match event {
            Event::Snapshot(instances) => {
                (st.note, st.instances) = (None, instances);
                self.sync_bridges();
            }
            Event::Instance(inst) => {
                st.note = None;
                match st.instances.iter_mut().find(|i| i.id == inst.id) { Some(slot) => *slot = inst, None => st.instances.push(inst) }
                self.sync_bridges();
            }
            Event::AuthExpired => {
                self.sign_out();
                self.state.note = Some("Session expired — sign in again".into());
            }
            Event::Note(note) => st.note = Some(note),
            Event::SignedIn(token) => {
                st.sign_in = None;
                match token.and_then(|t| store::save_token(&t).map(|_| t).map_err(|e| format!("Failed to save token: {e}"))) {
                    Ok(token) => {
                        (st.note, st.token) = (None, Some(token));
                        self.watch();
                    }
                    Err(e) => st.note = Some(e),
                }
            }
            Event::Connection => {}
            Event::Approval(req) => { if st.prefs.is_auto_approve(req.instance_id) { let _ = req.approve.send(()); } else { self.pending.push_back(req); } }
            Event::Cancel(req_id) => self.pending.retain(|r| r.req_id != req_id),
            Event::Decision(Decision { req_id, decision }) => {
                if let Some(i) = self.pending.iter().position(|r| r.req_id == req_id) {
                    let req = self.pending.remove(i).unwrap();
                    if decision != Choice::Deny { let _ = req.approve.send(()); }
                    if decision == Choice::ApproveAndTrust && st.prefs.auto_approve_instances.insert(req.instance_id) { self.save_prefs(); }
                }
            }
            Event::WindowClosed(_) if self.window.as_ref().is_none_or(|w| !w.is_closed()) => {}
            Event::WindowClosed(id) => { self.window = None; match id { Some(id) => self.pending.retain(|r| r.req_id != id), None => self.pending.clear() } }
        }
    }

    /// Show the oldest request, or close the window if there are none.
    fn sync_window(&mut self) {
        let Some(req) = self.pending.front() else { self.window = None; return; };
        let instance_name = self.state.instances.iter().find(|i| i.id == req.instance_id)
            .map_or_else(|| "an instance".into(), |i| if i.owned { i.name.clone() } else { format!("{} (shared)", i.name) });
        let view = Pending { req_id: req.req_id.clone(), instance_name, script: req.script.clone(), queued: self.pending.len() };
        if let Some(window) = &self.window {
            window.send_if_modified(|shown| {
                let changed = *shown != view;
                *shown = view;
                changed
            });
            return;
        }
        let (window, mut views) = watch::channel(view);
        self.window = Some(window);
        let events = self.events.clone();
        tokio::spawn(async move {
            let closed = confirm_window(&mut views, &events).await.inspect_err(|e| eprintln!("solvebridge: {e}; denying pending requests")).ok();
            // An error here means that we closed it.
            if views.has_changed().is_ok() {
                drop(views);
                let _ = events.send(Event::WindowClosed(closed));
            }
        });
    }
}

#[derive(Deserialize)]
#[serde(tag = "kind", rename_all = "lowercase")]
enum WindowEvent { Ready, Message { value: Decision } }

/// Show each of `views` in an Imp window until it closes or `views` ends.
async fn confirm_window(views: &mut watch::Receiver<Pending>, events: &UnboundedSender<Event>) -> Result<String, String> {
    let html = store::write_config("confirm.html", CONFIRM_HTML)?;
    let imp = std::env::var("IMP_BIN").unwrap_or_else(|_| "Imp".into());
    let mut child = Command::new(&imp).args(["--web", "Solvebridge — Approve Script"]).arg(&html).args(["--live", "--key", "--frame", "540x380"])
        .stdin(Stdio::piped()).stdout(Stdio::piped()).kill_on_drop(true).spawn().map_err(|e| format!("failed to launch {imp} --web: {e}"))?;
    let (mut stdin, mut lines) = (child.stdin.take().unwrap(), BufReader::new(child.stdout.take().unwrap()).lines());
    let (mut ready, mut shown) = (false, views.borrow().req_id.clone());
    let ended = loop {
        tokio::select! {
            line = lines.next_line() => {
                let Ok(Some(line)) = line else { break false; };
                match serde_json::from_str(&line) {
                    Ok(WindowEvent::Ready) => ready = true,
                    Ok(WindowEvent::Message { value }) => { let _ = events.send(Event::Decision(value)); continue; }
                    Err(_) => continue,
                }
            }
            changed = views.changed() => if changed.is_err() { break true; }
        }
        if ready {
            let (id, raw) = { let p = views.borrow_and_update(); (p.req_id.clone(), serde_json::to_string(&*p).unwrap()) };
            if stdin.write_all(format!("window.setPending({raw});\n").as_bytes()).await.is_err() { break false; }
            shown = id;
        }
    };
    drop(stdin);
    let status = child.wait().await.map_err(|e| e.to_string())?;
    if ended || status.code() == Some(2) { Ok(shown) } else { Err(format!("approval window exited unexpectedly ({status})")) }
}

#[derive(Deserialize)]
struct Click { click: String }

pub async fn run() {
    let (events, mut received) = mpsc::unbounded_channel();
    let mut app = App::new(events);
    app.watch();
    let (mut lines, mut out) = (BufReader::new(tokio::io::stdin()).lines(), tokio::io::stdout());
    let mut shown = Value::Null;
    loop {
        app.sync_window();
        app.state.connected = app.bridges.connected();
        let menu = app.state.menu();
        if menu != shown {
            if out.write_all(format!("{menu}\n").as_bytes()).await.is_err() || out.flush().await.is_err() { return; }
            shown = menu;
        }
        tokio::select! {
            Some(event) = received.recv() => app.handle(event),
            line = lines.next_line() => match line {
                Ok(Some(line)) => if let Ok(Click { click }) = serde_json::from_str(&line) { app.click(&click); },
                _ => return,
            },
        }
    }
}
