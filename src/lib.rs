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
use serde::Serialize;
use std::collections::{HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tauri::async_runtime::JoinHandle;
use tauri::image::Image;
use tauri::menu::{CheckMenuItem, Menu, MenuItem, PredefinedMenuItem, Submenu};
use tauri::tray::TrayIconBuilder;
use tauri::{AppHandle, Emitter, Manager, RunEvent, State, WindowEvent};
use tokio::sync::{Notify, mpsc};

const TRAY_ID: &str = "main";

#[derive(Serialize)]
struct PendingApprovalView { req_id: String, instance_id: i64, instance_name: String, script: String, queued: usize }

struct CoreState {
    prefs: Prefs, direct_url: Option<String>, token: Option<String>, signing_in: bool, status_note: Option<String>, instances: Vec<InstanceInfo>,
    connected: HashSet<i64>, sign_in_task: Option<JoinHandle<()>>, watcher: Option<JoinHandle<()>>, manager: BridgeManager
}

struct AppController {
    client: reqwest::Client, runner: RunnerFn, refresh_notify: Arc<Notify>, approval_tx: mpsc::UnboundedSender<ApprovalEvent>,
    status_tx: mpsc::UnboundedSender<(i64, bool)>, feed_tx: mpsc::UnboundedSender<InstanceFeedEvent>, pending: Mutex<VecDeque<ApprovalRequest>>,
    state: Mutex<CoreState>, exiting: AtomicBool
}

impl AppController {
    fn new(
        approval_tx: mpsc::UnboundedSender<ApprovalEvent>, status_tx: mpsc::UnboundedSender<(i64, bool)>, feed_tx: mpsc::UnboundedSender<InstanceFeedEvent>
    ) -> Self {
        let prefs = Prefs::load();
        let direct_url = std::env::var("SOLVEIT_URL").ok().map(|s| s.trim().trim_end_matches('/').to_string()).filter(|s| !s.is_empty());
        let token = if direct_url.is_some() { None } else { store::load_token().ok().flatten() };
        Self { client: reqwest::Client::new(), runner: default_runner(), refresh_notify: Arc::new(Notify::new()), approval_tx, status_tx, feed_tx,
            pending: Mutex::new(VecDeque::new()), state: Mutex::new(CoreState { prefs, direct_url, token, signing_in: false, status_note: None,
                instances: Vec::new(), connected: HashSet::new(), sign_in_task: None, watcher: None, manager: BridgeManager::default() }),
            exiting: AtomicBool::new(false) }
    }

    fn start_watcher(&self, app: &AppHandle) {
        let mut st = self.state.lock().unwrap();
        if let Some(h) = st.watcher.take() { h.abort(); }
        if let Some(url) = st.direct_url.clone() {
            st.instances = vec![InstanceInfo { id: 0, name: "local".into(), running: true, owned: true, url: Some(url) }];
            self.sync_bridges(&mut st);
            drop(st);
            self.rebuild_tray(app);
            return;
        }
        let Some(token) = st.token.clone() else {
            st.manager.disconnect_all();
            st.instances.clear();
            st.connected.clear();
            drop(st);
            self.rebuild_tray(app);
            return;
        };
        let lp_url = st.prefs.lp_url();
        let client = self.client.clone();
        let refresh = self.refresh_notify.clone();
        let feed_tx = self.feed_tx.clone();
        st.watcher = Some(tauri::async_runtime::spawn(async move { watch_instances(client, lp_url, token, refresh, feed_tx).await; }));
        drop(st);
        self.rebuild_tray(app);
    }

    fn sync_bridges(&self, st: &mut CoreState) {
        let token = if st.direct_url.is_some() { Some(String::new()) } else { st.token.clone() };
        if let Some(token) = token {
            let instances = st.instances.clone();
            let prefs = st.prefs.clone();
            st.manager.sync(&instances, &prefs, &token, &self.approval_tx, &self.status_tx, &self.runner);
        } else { st.manager.disconnect_all(); }
    }

    fn handle_feed_event(&self, app: &AppHandle, event: InstanceFeedEvent) {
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
        if purge_all { self.purge_pending(app, None); }
        self.rebuild_tray(app);
    }

    fn handle_conn_status(&self, app: &AppHandle, inst_id: i64, is_connected: bool) {
        {
            let mut st = self.state.lock().unwrap();
            if is_connected { st.connected.insert(inst_id); } else { st.connected.remove(&inst_id); }
        }
        if !is_connected { self.purge_pending(app, Some(inst_id)); }
        self.rebuild_tray(app);
    }

    fn sync_confirm_window(&self, app: &AppHandle, focus_if_nonempty: bool) {
        let remaining = {
            let mut q = self.pending.lock().unwrap();
            q.retain(|r| !r.respond.is_closed());
            q.len()
        };
        if remaining == 0 { if let Some(w) = app.get_webview_window("confirm") { let _ = w.hide(); } } else {
            if focus_if_nonempty && let Some(w) = app.get_webview_window("confirm") {
                let _ = w.show();
                let _ = w.unminimize();
                let _ = w.set_focus();
            }
            let _ = app.emit("approval-updated", ());
        }
    }

    fn purge_pending(&self, app: &AppHandle, instance_id: Option<i64>) {
        let removed: Vec<ApprovalRequest> = {
            let mut q = self.pending.lock().unwrap();
            let mut kept = VecDeque::with_capacity(q.len());
            let mut dropped = Vec::new();
            while let Some(req) = q.pop_front() {
                let drop_it = req.respond.is_closed() || instance_id.is_none_or(|id| req.instance_id == id);
                if drop_it { dropped.push(req); } else { kept.push_back(req); }
            }
            *q = kept;
            dropped
        };
        for req in removed { let _ = req.respond.send(ApprovalDecision::Deny); }
        self.sync_confirm_window(app, false);
    }

    fn handle_approval_event(&self, app: &AppHandle, event: ApprovalEvent) {
        match event {
            ApprovalEvent::Request(req) => {
                {
                    let mut q = self.pending.lock().unwrap();
                    q.retain(|r| !r.respond.is_closed());
                    q.push_back(req);
                }
                self.sync_confirm_window(app, true);
            }
            ApprovalEvent::Cancel(req_id) => {
                {
                    let mut q = self.pending.lock().unwrap();
                    q.retain(|r| r.req_id != req_id && !r.respond.is_closed());
                }
                self.sync_confirm_window(app, false);
            }
        }
    }

    fn pending_view(&self) -> Option<PendingApprovalView> {
        let mut q = self.pending.lock().unwrap();
        q.retain(|r| !r.respond.is_closed());
        let front = q.front()?;
        Some(PendingApprovalView { req_id: front.req_id.clone(), instance_id: front.instance_id, instance_name: front.instance_name.clone(),
            script: front.script.clone(), queued: q.len() })
    }

    fn resolve_approval(&self, app: &AppHandle, req_id: Option<&str>, decision: ApprovalDecision) {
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
                self.rebuild_tray(app);
            }
            let _ = req.respond.send(decision);
        }
        self.sync_confirm_window(app, false);
    }

    fn sign_in(self: &Arc<Self>, app: AppHandle) {
        let lp_url = {
            let mut st = self.state.lock().unwrap();
            if st.signing_in { return; }
            st.signing_in = true;
            st.status_note = Some("Opening browser for sign-in...".into());
            st.prefs.lp_url()
        };
        self.rebuild_tray(&app);

        let ctrl = self.clone();
        let app_task = app.clone();
        let handle = tauri::async_runtime::spawn(async move {
            let res = async {
                let (paircode, url) = auth::start_cli_login(&ctrl.client, &lp_url).await?;
                open::that(&url).map_err(|e| format!("failed to open browser: {e}"))?;
                {
                    let mut st = ctrl.state.lock().unwrap();
                    st.status_note = Some("Waiting for Chrome sign-in...".into());
                }
                ctrl.rebuild_tray(&app_task);
                auth::poll_cli_token(&ctrl.client, &lp_url, &paircode, Duration::from_secs(2), Duration::from_secs(600)).await
            }.await;

            match res {
                Ok(token) => {
                    if let Err(e) = store::save_token(&token) {
                        let mut st = ctrl.state.lock().unwrap();
                        st.signing_in = false;
                        st.sign_in_task = None;
                        st.status_note = Some(format!("Failed to save token: {e}"));
                        drop(st);
                        ctrl.rebuild_tray(&app_task);
                        return;
                    }
                    {
                        let mut st = ctrl.state.lock().unwrap();
                        st.signing_in = false;
                        st.sign_in_task = None;
                        st.status_note = None;
                        st.token = Some(token);
                    }
                    ctrl.start_watcher(&app_task);
                }
                Err(e) => {
                    let mut st = ctrl.state.lock().unwrap();
                    st.signing_in = false;
                    st.sign_in_task = None;
                    st.status_note = Some(e);
                    drop(st);
                    ctrl.rebuild_tray(&app_task);
                }
            }
        });
        let mut st = self.state.lock().unwrap();
        if st.signing_in { st.sign_in_task = Some(handle); } else { handle.abort(); }
    }

    fn sign_out(&self, app: &AppHandle) {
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
        self.purge_pending(app, None);
        self.rebuild_tray(app);
    }

    fn toggle_enable(&self, app: &AppHandle, inst_id: i64) {
        let disabled = {
            let mut st = self.state.lock().unwrap();
            let Some(owned) = st.instances.iter().find(|i| i.id == inst_id).map(|i| i.owned) else { return; };
            let now_enabled = st.prefs.toggle_enabled(inst_id, owned);
            let _ = st.prefs.save();
            self.sync_bridges(&mut st);
            !now_enabled
        };
        if disabled { self.purge_pending(app, Some(inst_id)); }
        self.rebuild_tray(app);
    }

    fn toggle_auto_approve(&self, app: &AppHandle, inst_id: i64) {
        {
            let mut st = self.state.lock().unwrap();
            let now_auto = if st.prefs.auto_approve_instances.contains(&inst_id) { st.prefs.auto_approve_instances.remove(&inst_id); false }
            else { st.prefs.auto_approve_instances.insert(inst_id); true };
            let _ = st.prefs.save();
            st.manager.set_auto_approve(inst_id, now_auto);
        }
        self.rebuild_tray(app);
    }

    fn rebuild_tray(&self, app: &AppHandle) {
        let Some(tray) = app.tray_by_id(TRAY_ID) else { return; };
        let Ok(menu) = self.build_menu(app) else { return; };
        let _ = tray.set_menu(Some(menu));
    }

    fn build_menu(&self, app: &AppHandle) -> tauri::Result<Menu<tauri::Wry>> {
        let (direct_url, signed_in, signing_in, lp_url, note, owned_instances, shared_instances, connected, prefs) = {
            let st = self.state.lock().unwrap();
            let (mut owned, mut shared): (Vec<InstanceInfo>, Vec<InstanceInfo>) = st.instances.iter().cloned().partition(|i| i.owned);
            owned.sort_by(|a, b| a.name.cmp(&b.name).then_with(|| a.id.cmp(&b.id)));
            shared.sort_by(|a, b| a.name.cmp(&b.name).then_with(|| a.id.cmp(&b.id)));
            (st.direct_url.clone(), st.token.is_some(), st.signing_in, st.prefs.lp_url(), st.status_note.clone(), owned, shared, st.connected.clone(),
                st.prefs.clone())
        };

        let menu = Menu::new(app)?;
        let header_label = if direct_url.is_some() {
            let state = if connected.contains(&0) { "connected" } else { "disconnected" };
            format!("Solvebridge — Direct ({state})")
        } else if signing_in { "Solvebridge — Signing in...".to_string() }
        else if signed_in { let count = connected.len(); format!("Solvebridge — {count} connected") }
        else { "Solvebridge — Not signed in".to_string() };
        menu.append(&MenuItem::with_id(app, "header", header_label, false, None::<&str>)?)?;
        if let Some(url) = &direct_url {
            menu.append(&MenuItem::with_id(app, "server", format!("Target: {url}"), false, None::<&str>)?)?;
        } else if lp_url != store::DEFAULT_LP_URL { menu.append(&MenuItem::with_id(app, "server", format!("Server: {lp_url}"), false, None::<&str>)?)?; }
        if let Some(note) = note {
            let short: String = if note.chars().count() > 72 { format!("{}...", note.chars().take(69).collect::<String>()) } else { note };
            menu.append(&MenuItem::with_id(app, "note", short, false, None::<&str>)?)?;
        }
        menu.append(&PredefinedMenuItem::separator(app)?)?;

        if direct_url.is_none() && !signed_in {
            menu.append(&MenuItem::with_id(app, "sign_in", "Sign in with Solveit...", !signing_in, None::<&str>)?)?;
        } else {
            let append_instance = |inst: &InstanceInfo| -> tauri::Result<()> {
                let enabled = prefs.is_enabled(inst.id, inst.owned);
                let auto = prefs.is_auto_approve(inst.id);
                let state_str = if !enabled { "paused" }
                else if connected.contains(&inst.id) { "connected" }
                else if inst.running { "connecting" }
                else { "stopped" };
                let dot = if connected.contains(&inst.id) { "●" } else { "○" };
                let label = format!("{dot} {} ({state_str})", inst.name);
                let sub = Submenu::new(app, label, true)?;
                sub.append(&CheckMenuItem::with_id(app, format!("enable:{}", inst.id), "Enabled", true, enabled, None::<&str>)?)?;
                sub.append(&CheckMenuItem::with_id(app, format!("auto:{}", inst.id), "Auto-approve osascript", true, auto, None::<&str>)?)?;
                menu.append(&sub)
            };
            if owned_instances.is_empty() && shared_instances.is_empty() {
                menu.append(&MenuItem::with_id(app, "no_instances", "No instances found", false, None::<&str>)?)?;
            } else {
                for inst in &owned_instances { append_instance(inst)?; }
                if !shared_instances.is_empty() {
                    if !owned_instances.is_empty() { menu.append(&PredefinedMenuItem::separator(app)?)?; }
                    menu.append(&MenuItem::with_id(app, "shared_header", "Shared with you", false, None::<&str>)?)?;
                    for inst in &shared_instances { append_instance(inst)?; }
                }
            }
            if direct_url.is_none() {
                menu.append(&PredefinedMenuItem::separator(app)?)?;
                menu.append(&MenuItem::with_id(app, "refresh", "Refresh Instances", true, None::<&str>)?)?;
                menu.append(&MenuItem::with_id(app, "sign_out", "Sign out", true, None::<&str>)?)?;
            }
        }

        menu.append(&PredefinedMenuItem::separator(app)?)?;
        menu.append(&MenuItem::with_id(app, "quit", "Quit Solvebridge", true, None::<&str>)?)?;
        Ok(menu)
    }
}

#[tauri::command]
fn get_pending_approval(ctrl: State<'_, Arc<AppController>>) -> Option<PendingApprovalView> { ctrl.pending_view() }

#[tauri::command]
fn respond_approval(app: AppHandle, ctrl: State<'_, Arc<AppController>>, req_id: String, decision: ApprovalDecision) {
    ctrl.resolve_approval(&app, Some(&req_id), decision);
}

#[cfg_attr(mobile, tauri::mobile_entry_point)]
pub fn run() {
    let (approval_tx, mut approval_rx) = mpsc::unbounded_channel();
    let (status_tx, mut status_rx) = mpsc::unbounded_channel();
    let (feed_tx, mut feed_rx) = mpsc::unbounded_channel();
    let ctrl = Arc::new(AppController::new(approval_tx, status_tx, feed_tx));

    let ctrl_setup = ctrl.clone();
    let ctrl_win = ctrl.clone();
    let ctrl_run = ctrl.clone();

    let app = tauri::Builder::default().manage(ctrl.clone()).invoke_handler(tauri::generate_handler![get_pending_approval, respond_approval]).setup(move |app| {
        #[cfg(target_os = "macos")]
        app.set_activation_policy(tauri::ActivationPolicy::Accessory);

        let handle = app.handle().clone();
        let menu = ctrl_setup.build_menu(&handle)?;
        let tray_img = Image::from_bytes(include_bytes!("../icons/tray.png"))?;
        let ctrl_menu = ctrl_setup.clone();

        let mut builder = TrayIconBuilder::with_id(TRAY_ID).icon(tray_img).menu(&menu).show_menu_on_left_click(true).on_menu_event(move |app, event| {
            let id = event.id().as_ref();
            if id == "sign_in" { ctrl_menu.sign_in(app.clone()); }
            else if id == "sign_out" { ctrl_menu.sign_out(app); }
            else if id == "refresh" { ctrl_menu.refresh_notify.notify_one(); }
            else if id == "quit" {
                ctrl_menu.exiting.store(true, Ordering::Relaxed);
                {
                    let mut st = ctrl_menu.state.lock().unwrap();
                    if let Some(h) = st.sign_in_task.take() { h.abort(); }
                    if let Some(h) = st.watcher.take() { h.abort(); }
                    st.manager.disconnect_all();
                }
                ctrl_menu.purge_pending(app, None);
                app.exit(0);
            } else if let Some(rest) = id.strip_prefix("enable:") && let Ok(inst_id) = rest.parse::<i64>() {
                ctrl_menu.toggle_enable(app, inst_id);
            } else if let Some(rest) = id.strip_prefix("auto:") && let Ok(inst_id) = rest.parse::<i64>() { ctrl_menu.toggle_auto_approve(app, inst_id); }
        });

        #[cfg(target_os = "macos")]
        { builder = builder.icon_as_template(true); }
        builder.build(app)?;

        let c1 = ctrl_setup.clone();
        let h1 = handle.clone();
        tauri::async_runtime::spawn(async move { while let Some(ev) = feed_rx.recv().await { c1.handle_feed_event(&h1, ev); } });

        let c2 = ctrl_setup.clone();
        let h2 = handle.clone();
        tauri::async_runtime::spawn(async move {
            while let Some((inst_id, connected)) = status_rx.recv().await { c2.handle_conn_status(&h2, inst_id, connected); }
        });

        let c3 = ctrl_setup.clone();
        let h3 = handle.clone();
        tauri::async_runtime::spawn(async move { while let Some(ev) = approval_rx.recv().await { c3.handle_approval_event(&h3, ev); } });

        ctrl_setup.start_watcher(&handle);
        Ok(())
    }).on_window_event(move |window, event| {
        if window.label() == "confirm" && let WindowEvent::CloseRequested { api, .. } = event {
            api.prevent_close();
            ctrl_win.resolve_approval(window.app_handle(), None, ApprovalDecision::Deny);
        }
    }).build(tauri::generate_context!()).expect("error building solvebridge application");

    app.run(move |_app, event| {
        if let RunEvent::ExitRequested { api, .. } = event && !ctrl_run.exiting.load(Ordering::Relaxed) { api.prevent_exit(); }
    });
}
