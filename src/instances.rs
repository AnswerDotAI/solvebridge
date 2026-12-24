use crate::Event;
use crate::bridge::keep_open;
use crate::protocol::{SnapshotPayload, SseParser};
use reqwest::{RequestBuilder, StatusCode, header::ACCEPT};
use tokio::sync::mpsc::UnboundedSender;

/// Follow the server's list of instances.
pub async fn watch_instances(client: reqwest::Client, lp_url: String, token: String, events: UnboundedSender<Event>) {
    let url = format!("{lp_url}/instance_events");
    keep_open(|| async { read_events(client.get(&url).bearer_auth(&token), &events).await.map_err(|e| events.send(e)) }).await
}

/// Forward one stream of events until it ends. `Err` means it never opened.
async fn read_events(req: RequestBuilder, events: &UnboundedSender<Event>) -> Result<(), Event> {
    let mut resp = req.header(ACCEPT, "text/event-stream").send().await.map_err(|e| Event::Note(format!("instance_events connect failed: {e}")))?;
    if resp.status() == StatusCode::UNAUTHORIZED { return Err(Event::AuthExpired); }
    if !resp.status().is_success() { return Err(Event::Note(format!("instance_events returned HTTP {}", resp.status()))); }
    let mut parser = SseParser::default();
    while let Ok(Some(chunk)) = resp.chunk().await {
        for ev in parser.push(&chunk) {
            let event = match ev.event.as_str() {
                "snapshot" => serde_json::from_str::<SnapshotPayload>(&ev.data).map(|s| Event::Snapshot(s.instances)),
                "instance" => serde_json::from_str(&ev.data).map(Event::Instance), _ => continue
            };
            if let Ok(event) = event { let _ = events.send(event); }
        }
    }
    Ok(())
}
