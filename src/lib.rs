pub mod auth;
pub mod bridge;
pub mod exec;
pub mod instances;
pub mod protocol;
pub mod store;

use crate::bridge::{ApprovalDecision, ApprovalEvent, ApprovalRequest, BridgeManager, RunnerFn, default_runner};
use crate::instances::{InstanceFeedEvent, watch_instances};
use crate::protocol::InstanceInfo;
use crate::store::Prefs;
use serde::{Deserialize, Serialize};
use std::collections::{HashSet, VecDeque};
use std::process::Stdio;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::Command;
use tokio::sync::{Notify, mpsc};
use tokio::task::JoinHandle;

const CONFIRM_HTML: &str = include_str!("../ui/index.html");

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct MenuItem {
    #[serde(skip_serializing_if = "Option::is_none")] pub sep: Option<bool>, #[serde(skip_serializing_if = "Option::is_none")] pub title: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")] pub id: Option<String>, #[serde(skip_serializing_if = "Option::is_none")] pub enabled: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")] pub checked: Option<bool>, #[serde(skip_serializing_if = "Option::is_none")]
    pub items: Option<Vec<MenuItem>>
}

impl MenuItem {
    pub fn sep() -> Self { Self { sep: Some(true), ..Default::default() } }
    pub fn label(title: impl Into<String>) -> Self { Self { title: Some(title.into()), enabled: Some(false), ..Default::default() } }
    pub fn action(id: impl Into<String>, title: impl Into<String>, enabled: bool) -> Self {
        Self { id: Some(id.into()), title: Some(title.into()), enabled: Some(enabled), ..Default::default() }
    }
    pub fn check(id: impl Into<String>, title: impl Into<String>, checked: bool) -> Self {
        Self { id: Some(id.into()), title: Some(title.into()), enabled: Some(true), checked: Some(checked), ..Default::default() }
    }
    pub fn submenu(title: impl Into<String>, items: Vec<MenuItem>) -> Self { Self { title: Some(title.into()), items: Some(items), ..Default::default() } }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MenuSpec { pub title: String, pub items: Vec<MenuItem> }

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct ClickEvent { pub click: String }

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MenuAction { SignIn, SignOut, Refresh, ToggleEnable(i64), ToggleAutoApprove(i64) }

impl MenuAction {
    pub fn parse(id: &str) -> Option<Self> {
        match id {
            "sign_in" => Some(Self::SignIn), "sign_out" => Some(Self::SignOut), "refresh" => Some(Self::Refresh), _ => id.strip_prefix("enable:")
                .and_then(|s| s.parse().ok()).map(Self::ToggleEnable)
                .or_else(|| id.strip_prefix("auto:").and_then(|s| s.parse().ok()).map(Self::ToggleAutoApprove))
        }
    }
}

pub fn build_menu_spec(
    direct_url: Option<&str>, signed_in: bool, signing_in: bool, lp_url: &str, note: Option<&str>, instances: &[InstanceInfo], connected: &HashSet<i64>,
    prefs: &Prefs) -> MenuSpec {
    let title = if direct_url.is_some() {
        format!("Solvebridge — Direct ({})", if connected.contains(&0) { "connected" } else { "disconnected" })
    } else if signing_in { "Solvebridge — Signing in...".into() }
    else if signed_in { format!("Solvebridge ({} connected)", connected.len()) }
    else { "Solvebridge (not signed in)".into() };

    let mut items = Vec::new();
    if let Some(url) = direct_url { items.push(MenuItem::label(format!("Target: {url}"))); }
    else if lp_url != store::DEFAULT_LP_URL { items.push(MenuItem::label(format!("Server: {lp_url}"))); }
    if let Some(note) = note {
        let short = if note.chars().count() > 72 { format!("{}...", note.chars().take(69).collect::<String>()) } else { note.to_string() };
        items.push(MenuItem::label(short));
    }
    if !items.is_empty() { items.push(MenuItem::sep()); }

    if direct_url.is_none() && !signed_in { items.push(MenuItem::action("sign_in", "Sign in with Solveit...", !signing_in)); } else {
        let (mut owned, mut shared): (Vec<&InstanceInfo>, Vec<&InstanceInfo>) = instances.iter().partition(|i| i.owned);
        owned.sort_by(|a, b| a.name.cmp(&b.name).then_with(|| a.id.cmp(&b.id)));
        shared.sort_by(|a, b| a.name.cmp(&b.name).then_with(|| a.id.cmp(&b.id)));
        let mk_inst = |inst: &InstanceInfo| {
            let en = prefs.is_enabled(inst.id, inst.owned);
            let auto = prefs.is_auto_approve(inst.id);
            let state = if !en { "paused" } else if connected.contains(&inst.id) { "connected" } else if inst.running { "connecting" } else { "stopped" };
            let dot = if connected.contains(&inst.id) { "●" } else { "○" };
            MenuItem::submenu(format!("{dot} {} ({state})", inst.name), vec![
                MenuItem::check(format!("enable:{}", inst.id), "Enabled", en), MenuItem::check(format!("auto:{}", inst.id), "Auto-approve osascript", auto),
            ])
        };
        if owned.is_empty() && shared.is_empty() { items.push(MenuItem::label("No instances found")); } else {
            items.extend(owned.iter().map(|i| mk_inst(i)));
            if !shared.is_empty() {
                if !owned.is_empty() { items.push(MenuItem::sep()); }
                items.push(MenuItem::label("Shared with you"));
                items.extend(shared.iter().map(|i| mk_inst(i)));
            }
        }
        if direct_url.is_none() {
            items.push(MenuItem::sep());
            items.push(MenuItem::action("refresh", "Refresh Instances", true));
            items.push(MenuItem::action("sign_out", "Sign out", true));
        }
    }
    MenuSpec { title, items }
}

#[derive(Clone, Serialize)]
struct PendingApprovalView { req_id: String, instance_id: i64, instance_name: String, script: String, queued: usize }

#[derive(Deserialize)]
struct ImpWebEvent { kind: String, #[serde(default)] value: Option<serde_json::Value> }

#[derive(Deserialize)]
struct PopupDecision { req_id: String, decision: ApprovalDecision }

struct PopupHandle { id: u64, tx: mpsc::UnboundedSender<Option<PendingApprovalView>> }

struct CoreState {
    prefs: Prefs, direct_url: Option<String>, token: Option<String>, signing_in: bool, status_note: Option<String>, instances: Vec<InstanceInfo>,
    connected: HashSet<i64>, sign_in_task: Option<JoinHandle<()>>, watcher: Option<JoinHandle<()>>, manager: BridgeManager
}

struct AppController {
    client: reqwest::Client, runner: RunnerFn, refresh_notify: Arc<Notify>, approval_tx: mpsc::UnboundedSender<ApprovalEvent>,
    status_tx: mpsc::UnboundedSender<(i64, bool)>, feed_tx: mpsc::UnboundedSender<InstanceFeedEvent>, menu_tx: mpsc::UnboundedSender<MenuSpec>,
    pending: Mutex<VecDeque<ApprovalRequest>>, popup: Mutex<Option<PopupHandle>>, next_popup_id: AtomicU64, state: Mutex<CoreState>
}

impl AppController {
    fn new(
        approval_tx: mpsc::UnboundedSender<ApprovalEvent>, status_tx: mpsc::UnboundedSender<(i64, bool)>, feed_tx: mpsc::UnboundedSender<InstanceFeedEvent>,
        menu_tx: mpsc::UnboundedSender<MenuSpec>) -> Self {
        let prefs = Prefs::load();
        let direct_url = std::env::var("SOLVEIT_URL").ok().map(|s| s.trim().trim_end_matches('/').to_string()).filter(|s| !s.is_empty());
        let token = if direct_url.is_some() { None } else { store::load_token().ok().flatten() };
        Self { client: reqwest::Client::new(), runner: default_runner(), refresh_notify: Arc::new(Notify::new()), approval_tx, status_tx, feed_tx, menu_tx,
            pending: Mutex::new(VecDeque::new()), popup: Mutex::new(None), next_popup_id: AtomicU64::new(1), state: Mutex::new(CoreState { prefs, direct_url,
                token, signing_in: false, status_note: None, instances: Vec::new(), connected: HashSet::new(), sign_in_task: None, watcher: None,
                manager: BridgeManager::default() }) }
    }

    fn emit_menu(&self) {
        let menu = {
            let st = self.state.lock().unwrap();
            build_menu_spec(
                st.direct_url.as_deref(), st.token.is_some(), st.signing_in, &st.prefs.lp_url(), st.status_note.as_deref(), &st.instances, &st.connected,
                &st.prefs)
        };
        let _ = self.menu_tx.send(menu);
    }

    fn start_watcher(&self) {
        let mut st = self.state.lock().unwrap();
        if let Some(h) = st.watcher.take() { h.abort(); }
        if let Some(url) = st.direct_url.clone() {
            st.instances = vec![InstanceInfo { id: 0, name: "local".into(), running: true, owned: true, url: Some(url) }];
            self.sync_bridges(&mut st);
            drop(st);
            self.emit_menu();
            return;
        }
        let Some(token) = st.token.clone() else {
            st.manager.disconnect_all();
            st.instances.clear();
            st.connected.clear();
            drop(st);
            self.emit_menu();
            return;
        };
        let (lp_url, client, refresh, feed_tx) = (st.prefs.lp_url(), self.client.clone(), self.refresh_notify.clone(), self.feed_tx.clone());
        st.watcher = Some(tokio::spawn(async move { watch_instances(client, lp_url, token, refresh, feed_tx).await; }));
        drop(st);
        self.emit_menu();
    }

    fn sync_bridges(&self, st: &mut CoreState) {
        let token = if st.direct_url.is_some() { Some(String::new()) } else { st.token.clone() };
        if let Some(token) = token {
            let (instances, prefs) = (st.instances.clone(), st.prefs.clone());
            st.manager.sync(&instances, &prefs, &token, &self.approval_tx, &self.status_tx, &self.runner);
        } else { st.manager.disconnect_all(); }
    }

    fn handle_feed_event(self: &Arc<Self>, event: InstanceFeedEvent) {
        let mut purge_all = false;
        let mut st = self.state.lock().unwrap();
        match event {
            InstanceFeedEvent::Snapshot(list) => {
                st.status_note = None;
                st.instances = list;
                self.sync_bridges(&mut st);
            }
            InstanceFeedEvent::Upsert(inst) => {
                st.status_note = None;
                if let Some(slot) = st.instances.iter_mut().find(|i| i.id == inst.id) { *slot = inst; }
                else { st.instances.push(inst); }
                self.sync_bridges(&mut st);
            }
            InstanceFeedEvent::AuthExpired => {
                let _ = store::delete_token();
                st.token = None;
                st.status_note = Some("Session expired — sign in again".into());
                st.instances.clear();
                st.connected.clear();
                if let Some(h) = st.watcher.take() { h.abort(); }
                st.manager.disconnect_all();
                purge_all = true;
            }
            InstanceFeedEvent::FeedError(msg) => { st.status_note = Some(msg); }
        }
        drop(st);
        if purge_all { self.purge_pending(None); }
        self.emit_menu();
    }

    fn handle_conn_status(self: &Arc<Self>, inst_id: i64, is_connected: bool) {
        {
            let mut st = self.state.lock().unwrap();
            if is_connected { st.connected.insert(inst_id); } else { st.connected.remove(&inst_id); }
        }
        if !is_connected { self.purge_pending(Some(inst_id)); }
        self.emit_menu();
    }

    fn pending_view(&self) -> Option<PendingApprovalView> {
        let mut q = self.pending.lock().unwrap();
        q.retain(|r| !r.respond.is_closed());
        let front = q.front()?;
        Some(PendingApprovalView { req_id: front.req_id.clone(), instance_id: front.instance_id, instance_name: front.instance_name.clone(),
            script: front.script.clone(), queued: q.len() })
    }

    fn sync_confirm_window(self: &Arc<Self>) {
        let Some(view) = self.pending_view() else { if let Some(h) = self.popup.lock().unwrap().take() { let _ = h.tx.send(None); } return; };
        let mut slot = self.popup.lock().unwrap();
        if let Some(h) = slot.as_ref() && h.tx.send(Some(view.clone())).is_ok() { return; }
        let id = self.next_popup_id.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = mpsc::unbounded_channel();
        *slot = Some(PopupHandle { id, tx });
        drop(slot);
        let ctrl = self.clone();
        tokio::spawn(async move { run_confirm_popup(ctrl, id, view, rx).await; });
    }

    fn purge_pending(self: &Arc<Self>, instance_id: Option<i64>) {
        let removed: Vec<ApprovalRequest> = {
            let mut q = self.pending.lock().unwrap();
            let (mut kept, mut dropped) = (VecDeque::with_capacity(q.len()), Vec::new());
            while let Some(req) = q.pop_front() {
                if req.respond.is_closed() || instance_id.is_none_or(|id| req.instance_id == id) { dropped.push(req); } else { kept.push_back(req); }
            }
            *q = kept;
            dropped
        };
        for req in removed { let _ = req.respond.send(ApprovalDecision::Deny); }
        self.sync_confirm_window();
    }

    fn handle_approval_event(self: &Arc<Self>, event: ApprovalEvent) {
        match event {
            ApprovalEvent::Request(req) => {
                let mut q = self.pending.lock().unwrap();
                q.retain(|r| !r.respond.is_closed());
                q.push_back(req);
            }
            ApprovalEvent::Cancel(req_id) => {
                let mut q = self.pending.lock().unwrap();
                q.retain(|r| r.req_id != req_id && !r.respond.is_closed());
            }
        }
        self.sync_confirm_window();
    }

    fn resolve_approval(self: &Arc<Self>, req_id: Option<&str>, decision: ApprovalDecision) {
        let removed = {
            let mut q = self.pending.lock().unwrap();
            q.retain(|r| !r.respond.is_closed());
            match req_id { Some(id) => q.iter().position(|r| r.req_id == id).and_then(|i| q.remove(i)), None => q.pop_front() }
        };
        if let Some(req) = removed {
            if decision == ApprovalDecision::ApproveAndTrust {
                let mut st = self.state.lock().unwrap();
                st.prefs.auto_approve_instances.insert(req.instance_id);
                let _ = st.prefs.save();
                st.manager.set_auto_approve(req.instance_id, true);
                drop(st);
                self.emit_menu();
            }
            let _ = req.respond.send(decision);
        }
        self.sync_confirm_window();
    }

    fn sign_in(self: &Arc<Self>) {
        let lp_url = {
            let mut st = self.state.lock().unwrap();
            if st.signing_in { return; }
            st.signing_in = true;
            st.status_note = Some("Opening browser for sign-in...".into());
            st.prefs.lp_url()
        };
        self.emit_menu();

        let ctrl = self.clone();
        let handle = tokio::spawn(async move {
            let res = async {
                let (paircode, url) = auth::start_cli_login(&ctrl.client, &lp_url).await?;
                open::that(&url).map_err(|e| format!("failed to open browser: {e}"))?;
                { ctrl.state.lock().unwrap().status_note = Some("Waiting for browser sign-in...".into()); }
                ctrl.emit_menu();
                auth::poll_cli_token(&ctrl.client, &lp_url, &paircode, Duration::from_secs(2), Duration::from_secs(600)).await
            }.await;
            let res = res.and_then(|tok| store::save_token(&tok).map(|()| tok).map_err(|e| format!("Failed to save token: {e}")));
            {
                let mut st = ctrl.state.lock().unwrap();
                st.signing_in = false;
                st.sign_in_task = None;
                match &res {
                    Ok(tok) => {
                        st.status_note = None;
                        st.token = Some(tok.clone());
                    }
                    Err(e) => st.status_note = Some(e.clone()),
                }
            }
            if res.is_ok() { ctrl.start_watcher(); } else { ctrl.emit_menu(); }
        });
        let mut st = self.state.lock().unwrap();
        if st.signing_in { st.sign_in_task = Some(handle); } else { handle.abort(); }
    }

    fn sign_out(self: &Arc<Self>) {
        let _ = store::delete_token();
        {
            let mut st = self.state.lock().unwrap();
            st.token = None;
            st.signing_in = false;
            st.status_note = None;
            st.instances.clear();
            st.connected.clear();
            if let Some(h) = st.sign_in_task.take() { h.abort(); }
            if let Some(h) = st.watcher.take() { h.abort(); }
            st.manager.disconnect_all();
        }
        self.purge_pending(None);
        self.emit_menu();
    }

    fn toggle_enable(self: &Arc<Self>, inst_id: i64) {
        let disabled = {
            let mut st = self.state.lock().unwrap();
            let Some(owned) = st.instances.iter().find(|i| i.id == inst_id).map(|i| i.owned) else { return; };
            let now_enabled = st.prefs.toggle_enabled(inst_id, owned);
            let _ = st.prefs.save();
            self.sync_bridges(&mut st);
            !now_enabled
        };
        if disabled { self.purge_pending(Some(inst_id)); }
        self.emit_menu();
    }

    fn toggle_auto_approve(&self, inst_id: i64) {
        {
            let mut st = self.state.lock().unwrap();
            let now_auto = if st.prefs.auto_approve_instances.remove(&inst_id) { false } else { st.prefs.auto_approve_instances.insert(inst_id); true };
            let _ = st.prefs.save();
            st.manager.set_auto_approve(inst_id, now_auto);
        }
        self.emit_menu();
    }

    fn handle_click(self: &Arc<Self>, id: &str) {
        match MenuAction::parse(id) {
            Some(MenuAction::SignIn) => self.sign_in(), Some(MenuAction::SignOut) => self.sign_out(),
            Some(MenuAction::Refresh) => self.refresh_notify.notify_one(), Some(MenuAction::ToggleEnable(inst_id)) => self.toggle_enable(inst_id),
            Some(MenuAction::ToggleAutoApprove(inst_id)) => self.toggle_auto_approve(inst_id), None => {}
        }
    }

    fn shutdown(self: &Arc<Self>) {
        {
            let mut st = self.state.lock().unwrap();
            if let Some(h) = st.sign_in_task.take() { h.abort(); }
            if let Some(h) = st.watcher.take() { h.abort(); }
            st.manager.disconnect_all();
        }
        self.purge_pending(None);
    }
}

fn push_pending_js(view: &PendingApprovalView) -> String {
    let json = serde_json::to_string(view).unwrap_or_else(|_| "null".into()).replace('\u{2028}', "\\u2028").replace('\u{2029}', "\\u2029");
    format!("window.setPending({json});\n")
}

async fn run_confirm_popup(
    ctrl: Arc<AppController>, popup_id: u64, initial: PendingApprovalView, mut rx: mpsc::UnboundedReceiver<Option<PendingApprovalView>>) {
    let clear_slot = |ctrl: &Arc<AppController>| {
        let mut slot = ctrl.popup.lock().unwrap();
        if slot.as_ref().is_some_and(|h| h.id == popup_id) { *slot = None; }
    };
    let html_path = store::config_dir().join("confirm.html");
    if let Some(p) = html_path.parent() && let Err(e) = std::fs::create_dir_all(p) {
        eprintln!("solvebridge: failed to create config dir: {e}");
        clear_slot(&ctrl);
        ctrl.purge_pending(None);
        return;
    }
    if let Err(e) = std::fs::write(&html_path, CONFIRM_HTML) {
        eprintln!("solvebridge: failed to write confirm.html: {e}");
        clear_slot(&ctrl);
        ctrl.purge_pending(None);
        return;
    }
    let imp_bin = std::env::var("IMP_BIN").ok().filter(|s| !s.trim().is_empty()).unwrap_or_else(|| "Imp".into());
    let mut child = match Command::new(&imp_bin).args(["--web", "Solvebridge — Approve Script"]).arg(&html_path)
        .args(["--live", "--key", "--frame", "540x380"]).stdin(Stdio::piped()).stdout(Stdio::piped()).stderr(Stdio::inherit()).spawn() {
            Ok(c) => c,
            Err(e) => {
                eprintln!("solvebridge: failed to launch {imp_bin} --web: {e}");
                clear_slot(&ctrl);
                ctrl.purge_pending(None);
                return;
            }
        };
    let mut stdin = child.stdin.take();
    let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
    let (mut latest, mut ready, mut closing) = (initial, false, false);

    loop {
        tokio::select! {
            line = lines.next_line() => match line {
                Ok(Some(text)) => {
                    let Ok(ev) = serde_json::from_str::<ImpWebEvent>(&text) else { continue; };
                    if ev.kind == "ready" {
                        ready = true;
                        if let Some(w) = stdin.as_mut() { let _ = w.write_all(push_pending_js(&latest).as_bytes()).await; let _ = w.flush().await; }
                    } else if ev.kind == "message" && let Some(val) = ev.value && let Ok(dec) = serde_json::from_value::<PopupDecision>(val) {
                        ctrl.resolve_approval(Some(&dec.req_id), dec.decision);
                    }
                }
                _ => break
            },
            upd = rx.recv() => match upd {
                Some(Some(view)) => {
                    latest = view;
                    if ready && let Some(w) = stdin.as_mut() { let _ = w.write_all(push_pending_js(&latest).as_bytes()).await; let _ = w.flush().await; }
                }
                Some(None) | None => { closing = true; drop(stdin.take()); break; }
            }
        }
    }
    drop(stdin);
    let status = child.wait().await.ok();
    clear_slot(&ctrl);
    if closing { return; }
    if status.and_then(|s| s.code()) == Some(2) { ctrl.resolve_approval(None, ApprovalDecision::Deny); } else {
        eprintln!("solvebridge: confirm popup exited unexpectedly ({status:?}); denying pending requests");
        ctrl.purge_pending(None);
    }
}

pub async fn run() {
    let (approval_tx, mut approval_rx) = mpsc::unbounded_channel();
    let (status_tx, mut status_rx) = mpsc::unbounded_channel();
    let (feed_tx, mut feed_rx) = mpsc::unbounded_channel();
    let (menu_tx, mut menu_rx) = mpsc::unbounded_channel();
    let ctrl = Arc::new(AppController::new(approval_tx, status_tx, feed_tx, menu_tx));

    let writer = tokio::spawn(async move {
        let mut out = tokio::io::stdout();
        while let Some(menu) = menu_rx.recv().await {
            if let Ok(mut line) = serde_json::to_string(&menu) {
                line.push('\n');
                if out.write_all(line.as_bytes()).await.is_err() || out.flush().await.is_err() { break; }
            }
        }
    });

    let c1 = ctrl.clone();
    let h1 = tokio::spawn(async move { while let Some(ev) = feed_rx.recv().await { c1.handle_feed_event(ev); } });
    let c2 = ctrl.clone();
    let h2 = tokio::spawn(async move { while let Some((id, conn)) = status_rx.recv().await { c2.handle_conn_status(id, conn); } });
    let c3 = ctrl.clone();
    let h3 = tokio::spawn(async move { while let Some(ev) = approval_rx.recv().await { c3.handle_approval_event(ev); } });

    ctrl.start_watcher();

    let mut stdin_lines = BufReader::new(tokio::io::stdin()).lines();
    #[cfg(unix)] let mut sigterm = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).ok();

    loop {
        #[cfg(unix)] let term = async { if let Some(s) = sigterm.as_mut() { s.recv().await; } else { std::future::pending::<()>().await; } };
        #[cfg(not(unix))] let term = std::future::pending::<()>();

        tokio::select! {
            line = stdin_lines.next_line() => match line {
                Ok(Some(text)) => {
                    if let Ok(ev) = serde_json::from_str::<ClickEvent>(&text) { ctrl.handle_click(&ev.click); }
                }
                Ok(None) | Err(_) => break
            },
            _ = tokio::signal::ctrl_c() => break,
            _ = term => break
        }
    }

    ctrl.shutdown();
    for h in [h1, h2, h3] {
        h.abort();
        let _ = h.await;
    }
    drop(ctrl);
    let _ = tokio::time::timeout(Duration::from_secs(1), writer).await;
}
