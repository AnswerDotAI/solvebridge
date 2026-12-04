use serde::{Deserialize, Serialize};
use url::Url;

pub const DEFAULT_CHAN: &str = "mac";
pub const APP_NAME: &str = "solvebridge";

pub const PLATFORM: &str = if cfg!(target_os = "macos") { "macos" } else { "linux" };

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InstanceInfo { pub id: i64, pub name: String, pub running: bool, pub owned: bool, #[serde(default)] pub url: Option<String> }

#[derive(Debug, Clone, Deserialize)]
pub struct SnapshotPayload { pub instances: Vec<InstanceInfo> }

#[derive(Debug, Clone, Deserialize)]
pub struct GetAppResponse { pub url: String }

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct HelloFrame { pub event: String, pub platform: String, pub app: String }

impl HelloFrame { pub fn current() -> Self { Self { event: "hello".into(), platform: PLATFORM.into(), app: APP_NAME.into() } } }

#[derive(Debug, Clone, Deserialize)]
pub struct IncomingFrame { pub id: Option<String>, pub cmd: Option<String>, pub script: Option<String>, pub app: Option<String> }

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(untagged)]
pub enum ReplyFrame {
    Ping { id: String, ok: bool, platform: String }, Exec { id: String, stdout: String, stderr: String, returncode: i32 }, Error { id: String, error: String }
}

pub fn http_to_ws_url(base_url: &str, chan: &str) -> Result<String, String> {
    let mut url = Url::parse(base_url).map_err(|e| format!("invalid url `{base_url}`: {e}"))?;
    let ws_scheme = match url.scheme() {
        "http" => "ws", "https" => "wss", "ws" => "ws", "wss" => "wss", other => return Err(format!("unsupported scheme `{other}`"))
    };
    url.set_scheme(ws_scheme).map_err(|_| format!("failed to switch scheme to `{ws_scheme}`"))?;
    url.set_path("/rusty/api/wsx");
    url.query_pairs_mut().clear().append_pair("chan", chan);
    url.set_fragment(None);
    Ok(url.into())
}

pub fn extract_solveit_cookie<'a>(headers: impl IntoIterator<Item = &'a str>) -> Option<String> {
    for raw in headers {
        let first = raw.split(';').next()?.trim();
        if let Some(val) = first.strip_prefix("_solveit=") { let val = val.trim(); if !val.is_empty() { return Some(val.to_string()); } }
    }
    None
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SseEvent { pub event: String, pub data: String }

#[derive(Default)]
pub struct SseParser { buf: Vec<u8>, event: Option<String>, data_lines: Vec<String> }

impl SseParser {
    pub fn push(&mut self, chunk: &[u8]) -> Vec<SseEvent> {
        self.buf.extend_from_slice(chunk);
        let mut out = Vec::new();
        while let Some(pos) = self.buf.iter().position(|&b| b == b'\n') {
            let mut raw: Vec<u8> = self.buf.drain(..=pos).collect();
            raw.pop();
            if raw.last() == Some(&b'\r') { raw.pop(); }
            let line = String::from_utf8_lossy(&raw);
            if line.is_empty() {
                if !self.data_lines.is_empty() {
                    out.push(SseEvent { event: self.event.take().unwrap_or_else(|| "message".into()), data: self.data_lines.join("\n") });
                    self.data_lines.clear();
                } else { self.event = None; }
                continue;
            }
            if line.starts_with(':') { continue; }
            let (field, value) = match line.split_once(':') { Some((f, v)) => (f, v.strip_prefix(' ').unwrap_or(v)), None => (line.as_ref(), "") };
            match field { "event" => self.event = Some(value.to_string()), "data" => self.data_lines.push(value.to_string()), _ => {} }
        }
        out
    }
}
