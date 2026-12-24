use std::{ffi::OsStr, io::ErrorKind, path::{Component, Path, PathBuf}, process::Stdio, time::Duration};
use tokio::{io::AsyncWriteExt, process::Command, time::timeout};

const OSASCRIPT_TIMEOUT: Duration = Duration::from_secs(90);
const SDEF_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExecOutput { pub stdout: String, pub stderr: String, pub returncode: i32 }

fn is_bundle_ext(p: &Path) -> bool { p.extension().is_some_and(|e| e.eq_ignore_ascii_case("app") || e.eq_ignore_ascii_case("osax")) }

fn validate_bundle(p: &Path) -> Result<PathBuf, String> {
    if p.components().any(|c| matches!(c, Component::ParentDir)) { return Err("path must not contain `..`".into()); }
    if !is_bundle_ext(p) { return Err(format!("expected .app or .osax bundle path, got `{}`", p.display())); }
    let canon = std::fs::canonicalize(p).map_err(|e| format!("bundle not found `{}`: {e}", p.display()))?;
    if !canon.is_dir() || !is_bundle_ext(&canon) { return Err(format!("not an .app or .osax bundle: `{}`", canon.display())); }
    Ok(canon)
}

async fn run_cmd(prog: &str, args: &[&OsStr], input: &str) -> Result<ExecOutput, String> {
    let mut child = Command::new(prog).args(args).stdin(Stdio::piped()).stdout(Stdio::piped()).stderr(Stdio::piped()).kill_on_drop(true).spawn()
        .map_err(|e| format!("failed to launch {prog}: {e}"))?;
    let mut stdin = child.stdin.take().unwrap();
    let write = async move { match stdin.write_all(input.as_bytes()).await { Err(e) if e.kind() != ErrorKind::BrokenPipe => Err(e), _ => Ok(()) } };
    let (_, out) = tokio::try_join!(write, child.wait_with_output()).map_err(|e| format!("{prog} failed: {e}"))?;
    Ok(ExecOutput { stdout: String::from_utf8_lossy(&out.stdout).into_owned(), stderr: String::from_utf8_lossy(&out.stderr).into_owned(),
        returncode: out.status.code().unwrap_or(-1) })
}

/// Find the bundle for an absolute path, a `~/` path or a bare app name.
pub async fn resolve_app_path(app: &str) -> Result<PathBuf, String> {
    let app = app.trim();
    let home = PathBuf::from(std::env::var_os("HOME").ok_or("HOME is not set")?);
    if let Some(rest) = app.strip_prefix("~/") { return validate_bundle(&home.join(rest)); }
    if app.starts_with('/') { return validate_bundle(Path::new(app)); }
    if app.is_empty() || app.contains(['/', '\\', '"', '\'', '*', '?']) { return Err(format!("app must be a name or an absolute path: `{app}`")); }

    let names = if is_bundle_ext(Path::new(app)) { vec![app.to_string()] } else { vec![format!("{app}.app"), format!("{app}.osax")] };
    let installed = [PathBuf::from("/Applications"), home.join("Applications"), "/System/Applications".into()];
    let mut dirs = installed.to_vec();
    dirs.extend(["/System/Library/CoreServices", "/System/Library/ScriptingAdditions", "/Library/ScriptingAdditions"].map(PathBuf::from));
    dirs.extend(installed.iter().filter_map(|d| std::fs::read_dir(d).ok()).flatten().flatten().map(|e| e.path()).filter(|p| !is_bundle_ext(p)));
    if let Some(path) = dirs.iter().flat_map(|d| names.iter().map(move |n| d.join(n))).find_map(|p| validate_bundle(&p).ok()) { return Ok(path); }

    let query = format!(r#"kMDItemContentTypeTree == "com.apple.application-bundle" && kMDItemFSName == "{}"c"#, names[0]);
    let found = run_cmd("/usr/bin/mdfind", &[OsStr::new(&query)], "").await?;
    found.stdout.lines().find_map(|l| validate_bundle(Path::new(l)).ok()).ok_or_else(|| format!("application not found: `{app}`"))
}

pub async fn run_osascript(script: &str) -> Result<ExecOutput, String> {
    timeout(OSASCRIPT_TIMEOUT, run_cmd("/usr/bin/osascript", &[OsStr::new("-")], script)).await
        .map_err(|_| format!("osascript timed out after {OSASCRIPT_TIMEOUT:?}"))?
}

pub async fn run_sdef(app: &str) -> Result<ExecOutput, String> {
    timeout(SDEF_TIMEOUT, async {
        let out = run_cmd("/usr/bin/sdef", &[resolve_app_path(app).await?.as_os_str()], "").await?;
        if out.returncode != 0 || !out.stdout.contains("xi:include") { return Ok(out); }
        run_cmd("/usr/bin/xmllint", &["--xinclude", "--nonet", "-"].map(OsStr::new), &out.stdout).await
    }).await.map_err(|_| format!("sdef timed out after {SDEF_TIMEOUT:?}"))?
}
