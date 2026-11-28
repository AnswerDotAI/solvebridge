use serde::{Deserialize, Serialize};
use std::collections::HashSet;
use std::fs;
use std::path::PathBuf;

pub const DEFAULT_LP_URL: &str = "https://solve.it.com";
#[cfg(target_os = "macos")] const KEYCHAIN_SERVICE: &str = "solvebridge";
#[cfg(target_os = "macos")] const KEYCHAIN_ACCOUNT: &str = "solveit_cookie";

pub fn config_dir() -> PathBuf {
    if let Ok(xdg) = std::env::var("XDG_CONFIG_HOME") && !xdg.is_empty() { return PathBuf::from(xdg).join("solvebridge"); }
    let home = std::env::var("HOME").unwrap_or_else(|_| ".".into());
    PathBuf::from(home).join(".config").join("solvebridge")
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Prefs {
    pub solve_lp_url: Option<String>, #[serde(default)] pub disabled_instances: HashSet<i64>, #[serde(default)] pub enabled_shared_instances: HashSet<i64>,
    #[serde(default)] pub auto_approve_instances: HashSet<i64>
}

impl Prefs {
    fn path() -> PathBuf { config_dir().join("prefs.json") }

    pub fn load() -> Self {
        let Ok(raw) = fs::read_to_string(Self::path()) else { return Self::default(); };
        serde_json::from_str(&raw).unwrap_or_default()
    }

    pub fn save(&self) -> Result<(), String> {
        let path = Self::path();
        if let Some(parent) = path.parent() { fs::create_dir_all(parent).map_err(|e| e.to_string())?; }
        let body = serde_json::to_string_pretty(self).map_err(|e| e.to_string())?;
        fs::write(path, body).map_err(|e| e.to_string())
    }

    pub fn lp_url(&self) -> String {
        let raw = std::env::var("SOLVE_LP_URL").ok().filter(|s| !s.trim().is_empty()).or_else(|| self.solve_lp_url.clone())
            .unwrap_or_else(|| DEFAULT_LP_URL.to_string());
        raw.trim_end_matches('/').to_string()
    }

    pub fn is_enabled(&self, id: i64, owned: bool) -> bool {
        if owned { !self.disabled_instances.contains(&id) } else { self.enabled_shared_instances.contains(&id) }
    }

    pub fn toggle_enabled(&mut self, id: i64, owned: bool) -> bool {
        if owned {
            if self.disabled_instances.remove(&id) { true } else { self.disabled_instances.insert(id); false }
        } else if self.enabled_shared_instances.remove(&id) { false }
        else { self.enabled_shared_instances.insert(id); true }
    }

    pub fn is_auto_approve(&self, id: i64) -> bool { self.auto_approve_instances.contains(&id) }
}

#[cfg(target_os = "macos")]
pub fn load_token() -> Result<Option<String>, String> {
    let entry = keyring::Entry::new(KEYCHAIN_SERVICE, KEYCHAIN_ACCOUNT).map_err(|e| e.to_string())?;
    match entry.get_password() { Ok(tok) if !tok.is_empty() => Ok(Some(tok)), Ok(_) | Err(keyring::Error::NoEntry) => Ok(None), Err(e) => Err(e.to_string()) }
}

#[cfg(target_os = "macos")]
pub fn save_token(token: &str) -> Result<(), String> {
    let entry = keyring::Entry::new(KEYCHAIN_SERVICE, KEYCHAIN_ACCOUNT).map_err(|e| e.to_string())?;
    entry.set_password(token).map_err(|e| e.to_string())
}

#[cfg(target_os = "macos")]
pub fn delete_token() -> Result<(), String> {
    let entry = keyring::Entry::new(KEYCHAIN_SERVICE, KEYCHAIN_ACCOUNT).map_err(|e| e.to_string())?;
    match entry.delete_credential() { Ok(()) | Err(keyring::Error::NoEntry) => Ok(()), Err(e) => Err(e.to_string()) }
}

#[cfg(not(target_os = "macos"))]
fn token_path() -> PathBuf { config_dir().join("session") }

#[cfg(not(target_os = "macos"))]
pub fn load_token() -> Result<Option<String>, String> {
    match fs::read_to_string(token_path()) {
        Ok(raw) => { let trimmed = raw.trim().to_string(); Ok((!trimmed.is_empty()).then_some(trimmed)) }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None), Err(e) => Err(e.to_string())
    }
}

#[cfg(not(target_os = "macos"))]
pub fn save_token(token: &str) -> Result<(), String> {
    use std::io::Write;
    let path = token_path();
    if let Some(parent) = path.parent() { fs::create_dir_all(parent).map_err(|e| e.to_string())?; }
    let mut opts = fs::OpenOptions::new();
    opts.write(true).create(true).truncate(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }
    let mut file = opts.open(&path).map_err(|e| e.to_string())?;
    file.write_all(token.as_bytes()).map_err(|e| e.to_string())?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).map_err(|e| e.to_string())?;
    }
    Ok(())
}

#[cfg(not(target_os = "macos"))]
pub fn delete_token() -> Result<(), String> {
    match fs::remove_file(token_path()) { Ok(()) => Ok(()), Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()), Err(e) => Err(e.to_string()) }
}
