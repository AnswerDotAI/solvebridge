use crate::protocol::extract_solveit_cookie;
use reqwest::header::SET_COOKIE;
use std::time::{Duration, Instant};
use url::Url;
use uuid::Uuid;

pub fn validate_login_url(raw: &str) -> Result<String, String> {
    let url = Url::parse(raw.trim()).map_err(|e| format!("cli_login returned an invalid URL: {e}"))?;
    if !matches!(url.scheme(), "http" | "https") { return Err(format!("cli_login returned unsupported URL scheme `{}`", url.scheme())); }
    Ok(url.into())
}

pub async fn start_cli_login(client: &reqwest::Client, lp_url: &str) -> Result<(String, String), String> {
    let paircode = Uuid::new_v4().to_string();
    let url = format!("{lp_url}/cli_login");
    let resp = client.post(&url).form(&[("paircode", paircode.as_str())]).send().await.map_err(|e| format!("cli_login request failed: {e}"))?;
    let status = resp.status();
    let body = resp.text().await.map_err(|e| format!("cli_login body read failed: {e}"))?;
    if !status.is_success() { return Err(format!("cli_login returned HTTP {status}: {body}")); }
    Ok((paircode, validate_login_url(&body)?))
}

pub async fn poll_cli_token(client: &reqwest::Client, lp_url: &str, paircode: &str, poll_interval: Duration, max_wait: Duration) -> Result<String, String> {
    let url = format!("{lp_url}/cli_token");
    let deadline = Instant::now() + max_wait;
    loop {
        let resp = client.post(&url).form(&[("paircode", paircode)]).send().await.map_err(|e| format!("cli_token request failed: {e}"))?;
        match resp.status().as_u16() {
            200 => {
                let cookies = resp.headers().get_all(SET_COOKIE).iter().filter_map(|v| v.to_str().ok());
                return extract_solveit_cookie(cookies).ok_or_else(|| "cli_token succeeded without a _solveit Set-Cookie header".into());
            }
            204 => {
                if Instant::now() >= deadline { return Err("Timed out waiting for browser sign-in".into()); }
                tokio::time::sleep(poll_interval).await;
            }
            404 => return Err("Sign-in request expired or was already used".into()),
            code => { let text = resp.text().await.unwrap_or_default(); return Err(format!("cli_token returned HTTP {code}: {text}")); }
        }
    }
}
