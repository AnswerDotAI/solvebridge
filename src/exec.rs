use std::time::Duration;

pub const OSASCRIPT_TIMEOUT: Duration = Duration::from_secs(90);

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExecOutput { pub stdout: String, pub stderr: String, pub returncode: i32 }

pub async fn run_osascript(script: &str) -> Result<ExecOutput, String> { run_osascript_with_timeout(script, OSASCRIPT_TIMEOUT).await }

#[cfg(target_os = "macos")]
pub async fn run_osascript_with_timeout(script: &str, timeout: Duration) -> Result<ExecOutput, String> {
    use std::process::Stdio;
    use tokio::io::AsyncWriteExt;
    use tokio::process::Command;

    let mut child = Command::new("/usr/bin/osascript").arg("-").stdin(Stdio::piped()).stdout(Stdio::piped()).stderr(Stdio::piped()).kill_on_drop(true).spawn()
        .map_err(|e| format!("failed to launch osascript: {e}"))?;

    let mut stdin = child.stdin.take();
    let script_bytes = script.as_bytes().to_vec();
    let run = async move {
        if let Some(mut s) = stdin.take() { s.write_all(&script_bytes).await.map_err(|e| format!("failed to write script to osascript stdin: {e}"))?; }
        let out = child.wait_with_output().await.map_err(|e| format!("failed waiting for osascript: {e}"))?;
        Ok::<ExecOutput, String>(ExecOutput { stdout: String::from_utf8_lossy(&out.stdout).into_owned(),
            stderr: String::from_utf8_lossy(&out.stderr).into_owned(), returncode: out.status.code().unwrap_or(-1) })
    };

    tokio::time::timeout(timeout, run).await.map_err(|_| format!("osascript timed out after {}s", timeout.as_secs()))?
}

#[cfg(not(target_os = "macos"))]
pub async fn run_osascript_with_timeout(_script: &str, _timeout: Duration) -> Result<ExecOutput, String> { Err("osascript is only supported on macOS".into()) }
