use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use std::io::Write;
use std::os::unix::fs::OpenOptionsExt;
use std::path::PathBuf;
use std::{fs, io};

pub const DEFAULT_LP_URL: &str = "https://solve.it.com";

fn app_dir(app: &str) -> Result<PathBuf, String> {
    if let Some(xdg) = std::env::var_os("XDG_CONFIG_HOME").map(PathBuf::from).filter(|p| p.is_absolute()) { return Ok(xdg.join(app)); }
    let home = std::env::var_os("HOME").filter(|h| !h.is_empty()).ok_or("HOME is not set")?;
    Ok(PathBuf::from(home).join(".config").join(app))
}

pub fn config_dir() -> Result<PathBuf, String> { app_dir("solvebridge") }

pub fn session_path() -> Result<PathBuf, String> { Ok(app_dir("solveit")?.join("session")) }

fn write_private(path: PathBuf, text: &str) -> Result<PathBuf, String> {
    path.parent().map_or(Ok(()), fs::create_dir_all).and_then(|()| fs::OpenOptions::new().write(true).create(true).truncate(true).mode(0o600).open(&path))
        .and_then(|mut file: fs::File| -> io::Result<()> { file.write_all(text.as_bytes()) }).map_err(|e| format!("failed to write {}: {e}", path.display()))?;
    Ok(path)
}

/// Write a file that only this user can read in the config directory.
pub fn write_config(name: &str, text: &str) -> Result<PathBuf, String> { write_private(config_dir()?.join(name), text) }

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Prefs {
    pub solve_lp_url: Option<String>, #[serde(default)] pub disabled_instances: HashSet<i64>, #[serde(default)] pub enabled_shared_instances: HashSet<i64>,
    #[serde(default)] pub auto_approve_instances: HashSet<i64>
}

pub fn toggle(ids: &mut HashSet<i64>, id: i64) { if !ids.remove(&id) { ids.insert(id); } }

impl Prefs {
    pub fn load() -> Self {
        let Some(raw) = config_dir().ok().and_then(|d| fs::read_to_string(d.join("prefs.json")).ok()) else { return Self::default(); };
        serde_json::from_str(&raw).unwrap_or_default()
    }

    pub fn save(&self) -> Result<PathBuf, String> { write_config("prefs.json", &serde_json::to_string_pretty(self).map_err(|e| e.to_string())?) }

    pub fn lp_url(&self) -> String {
        let raw = std::env::var("SOLVE_LP_URL").ok().filter(|s| !s.trim().is_empty()).or_else(|| self.solve_lp_url.clone())
            .unwrap_or_else(|| DEFAULT_LP_URL.to_string());
        raw.trim_end_matches('/').to_string()
    }

    pub fn is_enabled(&self, id: i64, owned: bool) -> bool {
        if owned { !self.disabled_instances.contains(&id) } else { self.enabled_shared_instances.contains(&id) }
    }

    pub fn toggle_enabled(&mut self, id: i64, owned: bool) { toggle(if owned { &mut self.disabled_instances } else { &mut self.enabled_shared_instances }, id) }

    pub fn is_auto_approve(&self, id: i64) -> bool { self.auto_approve_instances.contains(&id) }
}

pub fn load_token() -> Option<String> { fs::read_to_string(session_path().ok()?).ok().map(|raw| raw.trim().to_string()).filter(|t| !t.is_empty()) }

pub fn save_token(token: &str) -> Result<PathBuf, String> { write_private(session_path()?, token) }

pub fn delete_token() { if let Ok(path) = session_path() { let _ = fs::remove_file(path); } }
