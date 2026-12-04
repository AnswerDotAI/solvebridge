use std::{ffi::OsStr, path::{Component, Path, PathBuf}, time::Duration};

pub const OSASCRIPT_TIMEOUT: Duration = Duration::from_secs(90);
pub const SDEF_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExecOutput { pub stdout: String, pub stderr: String, pub returncode: i32 }

fn is_bundle_ext(p: &Path) -> bool {
    p.extension().and_then(|e| e.to_str()).is_some_and(|e| e.eq_ignore_ascii_case("app") || e.eq_ignore_ascii_case("osax"))
}

fn validate_bundle(p: &Path) -> Result<PathBuf, String> {
    if p.components().any(|c| matches!(c, Component::ParentDir)) { return Err("path must not contain `..`".into()); }
    if !is_bundle_ext(p) { return Err(format!("expected .app or .osax bundle path, got `{}`", p.display())); }
    let canon = std::fs::canonicalize(p).map_err(|e| format!("bundle not found `{}`: {e}", p.display()))?;
    if !canon.is_dir() || !is_bundle_ext(&canon) { return Err(format!("not an .app or .osax bundle: `{}`", canon.display())); }
    Ok(canon)
}

#[cfg(target_os = "macos")]
async fn run_cmd(prog: &str, args: &[&OsStr], input: Option<&[u8]>) -> Result<ExecOutput, String> {
    use std::{io::ErrorKind, process::Stdio};
    use tokio::{io::AsyncWriteExt, process::Command};

    let mut cmd = Command::new(prog);
    cmd.args(args).stdin(if input.is_some() { Stdio::piped() } else { Stdio::null() }).stdout(Stdio::piped()).stderr(Stdio::piped()).kill_on_drop(true);
    let mut child = cmd.spawn().map_err(|e| format!("failed to launch {prog}: {e}"))?;
    let stdin = child.stdin.take();
    let write = async move {
        if let (Some(mut s), Some(bytes)) = (stdin, input) && let Err(e) = s.write_all(bytes).await && e.kind() != ErrorKind::BrokenPipe {
            return Err(format!("failed to write to {prog} stdin: {e}"));
        }
        Ok::<(), String>(())
    };
    let (_, out) = tokio::try_join!(write, async { child.wait_with_output().await.map_err(|e| format!("failed waiting for {prog}: {e}")) })?;
    Ok(ExecOutput { stdout: String::from_utf8_lossy(&out.stdout).into_owned(), stderr: String::from_utf8_lossy(&out.stderr).into_owned(),
        returncode: out.status.code().unwrap_or(-1) })
}

pub async fn resolve_app_path(app: &str) -> Result<PathBuf, String> {
    if app.trim().is_empty() || app.bytes().any(|b| b < 0x20 || b == 0x7f) { return Err("invalid app name".into()); }
    let app = app.trim();
    if app.contains('/') || app.starts_with('~') {
        let path = if let Some(rest) = app.strip_prefix("~/") {
            PathBuf::from(std::env::var_os("HOME").ok_or("HOME is not set")?).join(rest)
        } else if app.starts_with('/') { PathBuf::from(app) }
        else { return Err(format!("app path must be absolute or a bare app name: `{app}`")); };
        return validate_bundle(&path);
    }
    if app == "." || app == ".." || app.contains('\\') { return Err(format!("invalid app name `{app}`")); }

    let cands = if is_bundle_ext(Path::new(app)) { vec![app.to_string()] } else { vec![format!("{app}.app"), format!("{app}.osax")] };
    let mut dirs = vec![PathBuf::from("/Applications")];
    if let Some(h) = std::env::var_os("HOME") { dirs.push(PathBuf::from(h).join("Applications")); }
    let sub_roots = dirs.clone();
    dirs.extend([
        "/System/Applications", "/System/Applications/Utilities", "/System/Library/CoreServices", "/System/Library/ScriptingAdditions",
        "/Library/ScriptingAdditions",
    ].map(PathBuf::from));
    for root in sub_roots {
        if let Ok(es) = std::fs::read_dir(root) { dirs.extend(es.flatten().map(|e| e.path()).filter(|p| p.is_dir() && !is_bundle_ext(p))); }
    }
    for p in dirs.iter().flat_map(|d| cands.iter().map(move |c| d.join(c))) { if p.exists() { return validate_bundle(&p); } }
    #[cfg(target_os = "macos")]
    if !app.contains(['"', '\'', '*', '?']) && !app.to_ascii_lowercase().ends_with(".osax") {
        let query = format!(r#"kMDItemContentTypeTree == "com.apple.application-bundle" && kMDItemFSName == "{}"c"#, cands[0]);
        if let Ok(out) = run_cmd("/usr/bin/mdfind", &[OsStr::new(&query)], None).await && out.returncode == 0
            && let Some(p) = out.stdout.lines().find_map(|l| validate_bundle(Path::new(l.trim())).ok()) { return Ok(p); }
    }
    Err(format!("application not found: `{app}`"))
}

pub async fn run_osascript(script: &str) -> Result<ExecOutput, String> { run_osascript_with_timeout(script, OSASCRIPT_TIMEOUT).await }

#[cfg(target_os = "macos")]
pub async fn run_osascript_with_timeout(script: &str, timeout: Duration) -> Result<ExecOutput, String> {
    tokio::time::timeout(timeout, run_cmd("/usr/bin/osascript", &[OsStr::new("-")], Some(script.as_bytes()))).await
        .map_err(|_| format!("osascript timed out after {}s", timeout.as_secs()))?
}

#[cfg(not(target_os = "macos"))]
pub async fn run_osascript_with_timeout(_script: &str, _timeout: Duration) -> Result<ExecOutput, String> { Err("osascript is only supported on macOS".into()) }

pub async fn run_sdef(app: &str) -> Result<ExecOutput, String> { run_sdef_with_timeout(app, SDEF_TIMEOUT).await }

#[cfg(target_os = "macos")]
pub async fn run_sdef_with_timeout(app: &str, timeout: Duration) -> Result<ExecOutput, String> {
    tokio::time::timeout(timeout, async move {
        let path = resolve_app_path(app).await?;
        let out = run_cmd("/usr/bin/sdef", &[path.as_os_str()], None).await?;
        if out.returncode != 0 || !out.stdout.contains("xi:include") { return Ok(out); }
        run_cmd("/usr/bin/xmllint", &[OsStr::new("--xinclude"), OsStr::new("--nonet"), OsStr::new("-")], Some(out.stdout.as_bytes())).await
    }).await.map_err(|_| format!("sdef timed out after {}s", timeout.as_secs()))?
}

#[cfg(not(target_os = "macos"))]
pub async fn run_sdef_with_timeout(_app: &str, _timeout: Duration) -> Result<ExecOutput, String> { Err("sdef is only supported on macOS".into()) }
