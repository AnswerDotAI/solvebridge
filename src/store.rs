use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use std::io::Write;
use std::os::unix::fs::OpenOptionsExt;
use std::path::PathBuf;
use std::{fs, io};

pub const DEFAULT_LP_URL: &str = "https://solve.it.com";

pub fn config_dir() -> PathBuf {
    if let Ok(xdg) = std::env::var("XDG_CONFIG_HOME") && !xdg.is_empty() { return PathBuf::from(xdg).join("solvebridge"); }
    let home = std::env::var("HOME").unwrap_or_else(|_| ".".into());
    PathBuf::from(home).join(".config").join("solvebridge")
}

/// Write a file that only this user can read in the config directory.
pub fn write_config(name: &str, text: &str) -> Result<PathBuf, String> {
    let path = config_dir().join(name);
    fs::create_dir_all(config_dir()).and_then(|()| fs::OpenOptions::new().write(true).create(true).truncate(true).mode(0o600).open(&path))
        .and_then(|mut file: fs::File| -> io::Result<()> { file.write_all(text.as_bytes()) }).map_err(|e| format!("failed to write {}: {e}", path.display()))?;
    Ok(path)
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Prefs {
    pub solve_lp_url: Option<String>, #[serde(default)] pub disabled_instances: HashSet<i64>, #[serde(default)] pub enabled_shared_instances: HashSet<i64>,
    #[serde(default)] pub auto_approve_instances: HashSet<i64>
}

pub fn toggle(ids: &mut HashSet<i64>, id: i64) { if !ids.remove(&id) { ids.insert(id); } }

impl Prefs {
    pub fn load() -> Self {
        let Ok(raw) = fs::read_to_string(config_dir().join("prefs.json")) else { return Self::default(); };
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

pub fn load_token() -> Option<String> { fs::read_to_string(config_dir().join("session")).ok().map(|raw| raw.trim().to_string()).filter(|t| !t.is_empty()) }

pub fn save_token(token: &str) -> Result<PathBuf, String> { write_config("session", token) }

pub fn delete_token() { let _ = fs::remove_file(config_dir().join("session")); }
