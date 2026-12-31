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

/// The session lifecycle and the data needed to render Imp's menu
pub enum Session<T = ()> { Direct(InstanceInfo), SignedOut, SigningIn(T), SignedIn { token: String, watcher: T, instances: Vec<InstanceInfo> } }

impl<T> Session<T> {
    fn instances(&self) -> &[InstanceInfo] {
        match self { Self::Direct(instance) => std::slice::from_ref(instance), Self::SignedIn { instances, .. } => instances, _ => &[] }
    }

    /// Imp's menu, in the JSON it reads
    pub fn menu(&self, prefs: &Prefs, note: Option<&str>, connected: &HashSet<i64>) -> Value {
        let title = match self {
            Self::Direct(_) => format!("Solvebridge — Direct ({})", if connected.contains(&0) { "connected" } else { "disconnected" }),
            Self::SigningIn(_) => "Solvebridge — Signing in...".into(), Self::SignedIn { .. } => format!("Solvebridge ({} connected)", connected.len()),
            Self::SignedOut => "Solvebridge (not signed in)".into()
        };
        let mut items = Vec::new();
        match self {
            Self::Direct(inst) => { if let Some(url) = &inst.url { items.push(label(format!("Target: {url}"))); } }
            _ if prefs.lp_url() != store::DEFAULT_LP_URL => items.push(label(format!("Server: {}", prefs.lp_url()))), _ => {}
        }
        if let Some(note) = note {
            items.push(label(note.char_indices().nth(72).map_or_else(|| note.to_string(), |(end, _)| format!("{}...", &note[..end]))));
        }
        if !items.is_empty() { items.push(json!({ "sep": true })); }

        match self {
            Self::SignedOut | Self::SigningIn(_) => items.push(action("sign_in", "Sign in with Solveit...", matches!(self, Self::SignedOut))),
            Self::Direct(instance) => items.push(instance_menu(instance, prefs, connected)),
            Self::SignedIn { instances: raw, .. } => {
                let mut instances: Vec<_> = raw.iter().collect();
                instances.sort_by_key(|&i| (!i.owned, &i.name, i.id));
                if instances.is_empty() { items.push(label("No instances found")); }
                for group in instances.chunk_by(|a, b| a.owned == b.owned) {
                    if !group[0].owned {
                        if group.len() < instances.len() { items.push(json!({ "sep": true })); }
                        items.push(label("Shared with you"));
                    }
                    items.extend(group.iter().map(|i| instance_menu(i, prefs, connected)));
                }
                items.extend([json!({ "sep": true }), action("refresh", "Refresh Instances", true), action("sign_out", "Sign out", true)]);
            }
        }
        json!({ "title": title, "items": items })
    }
}

fn instance_menu(inst: &InstanceInfo, prefs: &Prefs, connected: &HashSet<i64>) -> Value {
    let (enabled, connected) = (prefs.is_enabled(inst.id, inst.owned), connected.contains(&inst.id));
    let state = if !enabled { "paused" } else if connected { "connected" } else if inst.running { "connecting" } else { "stopped" };
    json!({ "title": format!("{} {} ({state})", if connected { "●" } else { "○" }, inst.name), "items": [
        check(format!("enable:{}", inst.id), "Enabled", enabled), check(format!("auto:{}", inst.id), "Auto-approve osascript", prefs.is_auto_approve(inst.id)),
    ] })
}

fn watch_task(client: &reqwest::Client, prefs: &Prefs, token: &str, events: &UnboundedSender<Event>) -> Task {
    Task::spawn(watch_instances(client.clone(), prefs.lp_url(), token.into(), events.clone()))
}

/// The request shown in the approval window
#[derive(Clone, PartialEq, Serialize)]
struct Pending { req_id: String, instance_name: String, script: String, queued: usize }

struct App {
    prefs: Prefs, session: Session<Task>, note: Option<String>, client: reqwest::Client, events: UnboundedSender<Event>, bridges: BridgeManager,
    pending: VecDeque<ApprovalRequest>, window: Option<watch::Sender<Pending>>
}

impl App {
    fn new(events: UnboundedSender<Event>) -> Self {
        let mut app = Self { prefs: Prefs::load(), session: Session::SignedOut, note: None, client: reqwest::Client::new(),
            bridges: BridgeManager::new(events.clone()), events, pending: VecDeque::new(), window: None };
        if let Some(url) = std::env::var("SOLVEIT_URL").ok().map(|s| s.trim().trim_end_matches('/').to_string()).filter(|s| !s.is_empty()) {
            app.session = Session::Direct(InstanceInfo { id: 0, name: "local".into(), running: true, owned: true, url: Some(url) });
            app.sync_bridges();
        } else if let Some(token) = store::load_token() {
            app.session = Session::SignedIn { watcher: watch_task(&app.client, &app.prefs, &token, &app.events), token, instances: vec![] };
        }
        app
    }

    fn sync_bridges(&mut self) {
        match &self.session {
            Session::Direct(instance) => self.bridges.sync(std::slice::from_ref(instance), &self.prefs, ""),
            Session::SignedIn { token, instances, .. } => self.bridges.sync(instances, &self.prefs, token), Session::SignedOut | Session::SigningIn(_) => {}
        }
    }

    fn save_prefs(&mut self) {
        if let Err(e) = self.prefs.save() { eprintln!("solvebridge: failed to save preferences: {e}"); }
        self.sync_bridges();
        for req in std::mem::take(&mut self.pending) {
            if self.prefs.is_auto_approve(req.instance_id) { let _ = req.approve.send(()); } else { self.pending.push_back(req); }
        }
    }

    fn sign_in(&mut self) {
        if !matches!(self.session, Session::SignedOut) { return; }
        self.note = Some("Opening browser for sign-in...".into());
        let (client, lp_url, events) = (self.client.clone(), self.prefs.lp_url(), self.events.clone());
        self.session = Session::SigningIn(Task::spawn(async move {
            let token = async {
                let (paircode, url) = auth::start_cli_login(&client, &lp_url).await?;
                open::that(&url).map_err(|e| format!("failed to open browser: {e}"))?;
                let _ = events.send(Event::Note("Waiting for browser sign-in...".into()));
                auth::poll_cli_token(&client, &lp_url, &paircode, Duration::from_secs(2), Duration::from_secs(600)).await
            }.await;
            let _ = events.send(Event::SignedIn(token));
        }));
    }

    fn sign_out(&mut self) {
        if matches!(self.session, Session::Direct(_)) { return; }
        store::delete_token();
        self.session = Session::SignedOut;
        self.note = None;
        self.pending.clear();
        self.bridges.disconnect_all();
    }

    fn click(&mut self, id: &str) {
        let (action, inst) = id.split_once(':').map_or((id, None), |(action, inst)| (action, inst.parse().ok()));
        match (action, inst) {
            ("sign_in", _) => self.sign_in(),
            ("sign_out", _) => self.sign_out(),
            ("refresh", _) => {
                if let Session::SignedIn { token, watcher, .. } = &mut self.session { *watcher = watch_task(&self.client, &self.prefs, token, &self.events); }
            }
            ("enable", Some(id)) => {
                if let Some(inst) = self.session.instances().iter().find(|i| i.id == id) {
                    self.prefs.toggle_enabled(id, inst.owned);
                    self.save_prefs();
                }
            }
            ("auto", Some(id)) => {
                toggle(&mut self.prefs.auto_approve_instances, id);
                self.save_prefs();
            }
            _ => {}
        }
    }

    fn handle(&mut self, event: Event) {
        use {Event as E, Session as S};
        match (event, &mut self.session) {
            (E::Snapshot(new), S::SignedIn { instances, .. }) => {
                (self.note, *instances) = (None, new);
                self.sync_bridges();
            }
            (E::Instance(inst), S::SignedIn { instances, .. }) => {
                self.note = None;
                match instances.iter_mut().find(|i| i.id == inst.id) { Some(slot) => *slot = inst, None => instances.push(inst) }
                self.sync_bridges();
            }
            (E::AuthExpired, S::SignedIn { .. }) => {
                self.sign_out();
                self.note = Some("Session expired — sign in again".into());
            }
            (E::Note(note), S::SigningIn(_) | S::SignedIn { .. }) => self.note = Some(note),
            (E::SignedIn(token), S::SigningIn(_)) => {
                match token.and_then(|t| store::save_token(&t).map(|_| t).map_err(|e| format!("Failed to save token: {e}"))) {
                    Ok(token) => {
                        self.note = None;
                        self.session = S::SignedIn { watcher: watch_task(&self.client, &self.prefs, &token, &self.events), token, instances: vec![] };
                    }
                    Err(e) => (self.session, self.note) = (S::SignedOut, Some(e)),
                }
            }
            (E::Approval(req), S::Direct(_) | S::SignedIn { .. }) => {
                if self.prefs.is_auto_approve(req.instance_id) { let _ = req.approve.send(()); } else { self.pending.push_back(req); }
            }
            (E::Cancel(req_id), _) => self.pending.retain(|r| r.req_id != req_id),
            (E::Decision(Decision { req_id, decision }), _) => {
                if let Some(i) = self.pending.iter().position(|r| r.req_id == req_id) {
                    let req = self.pending.remove(i).unwrap();
                    if decision != Choice::Deny { let _ = req.approve.send(()); }
                    if decision == Choice::ApproveAndTrust && self.prefs.auto_approve_instances.insert(req.instance_id) { self.save_prefs(); }
                }
            }
            (E::WindowClosed(_), _) if self.window.as_ref().is_none_or(|w| !w.is_closed()) => {}
            (E::WindowClosed(id), _) => { self.window = None; match id { Some(id) => self.pending.retain(|r| r.req_id != id), None => self.pending.clear() } }
            (E::Snapshot(_) | E::Instance(_) | E::AuthExpired | E::Note(_) | E::SignedIn(_) | E::Approval(_) | E::Connection, _) => {}
        }
    }

    /// Show the oldest request, or close the window if there are none.
    fn sync_window(&mut self) {
        let Some(req) = self.pending.front() else { self.window = None; return; };
        let instance_name = self.session.instances().iter().find(|i| i.id == req.instance_id)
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
    let (mut lines, mut out) = (BufReader::new(tokio::io::stdin()).lines(), tokio::io::stdout());
    let mut shown = Value::Null;
    loop {
        app.sync_window();
        let menu = app.session.menu(&app.prefs, app.note.as_deref(), &app.bridges.connected());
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
