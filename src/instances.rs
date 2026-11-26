use crate::protocol::{GetAppResponse, InstanceInfo, SnapshotPayload, SseParser};
use futures_util::StreamExt;
use reqwest::header::{ACCEPT, AUTHORIZATION};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{Notify, mpsc};

#[derive(Debug)]
pub enum InstanceFeedEvent { Snapshot(Vec<InstanceInfo>), Upsert(InstanceInfo), AuthExpired, FeedError(String) }

#[derive(Debug)]
pub enum PollError { Unauthorized, Other(String) }

pub async fn fetch_instances_poll(
    client: &reqwest::Client, lp_url: &str, token: &str, url_cache: &mut HashMap<i64, String>) -> Result<Vec<InstanceInfo>, PollError> {
    let base = lp_url.trim_end_matches('/');
    let auth = format!("Bearer {token}");
    let resp = client.get(format!("{base}/list_instances")).header(AUTHORIZATION, &auth).header(ACCEPT, "application/json").send().await
        .map_err(|e| PollError::Other(format!("list_instances failed: {e}")))?;

    if resp.status().as_u16() == 401 { return Err(PollError::Unauthorized); }
    if !resp.status().is_success() { return Err(PollError::Other(format!("list_instances returned HTTP {}", resp.status()))); }
    let payload: SnapshotPayload = resp.json().await.map_err(|e| PollError::Other(format!("invalid list_instances JSON: {e}")))?;

    let active_ids: HashSet<i64> = payload.instances.iter().filter(|i| i.running).map(|i| i.id).collect();
    url_cache.retain(|id, _| active_ids.contains(id));

    let mut instances = payload.instances;
    for inst in &mut instances {
        if !inst.owned || !inst.running { inst.url = None; continue; }
        if inst.url.is_some() { if let Some(u) = &inst.url { url_cache.insert(inst.id, u.clone()); } continue; }
        if let Some(cached) = url_cache.get(&inst.id) { inst.url = Some(cached.clone()); continue; }
        // Only call /get_app on already-running instances since /get_app starts stopped ones.
        let r = client.get(format!("{base}/get_app")).query(&[("inst_id", inst.id.to_string())]).header(AUTHORIZATION, &auth).header(ACCEPT, "application/json")
            .send().await;
        match r {
            Ok(resp) if resp.status().is_success() => {
                if let Ok(app) = resp.json::<GetAppResponse>().await {
                    url_cache.insert(inst.id, app.url.clone());
                    inst.url = Some(app.url);
                }
            }
            Ok(resp) if resp.status().as_u16() == 401 => return Err(PollError::Unauthorized),
            _ => {}
        }
    }
    Ok(instances)
}

pub async fn watch_instances(
    client: reqwest::Client, lp_url: String, token: String, refresh_notify: Arc<Notify>, tx: mpsc::UnboundedSender<InstanceFeedEvent>) {
    let base = lp_url.trim_end_matches('/').to_string();
    let auth = format!("Bearer {token}");
    let mut backoff = Duration::from_secs(1);

    loop {
        let resp = client.get(format!("{base}/instance_events")).header(AUTHORIZATION, &auth).header(ACCEPT, "text/event-stream").send().await;

        match resp {
            Ok(r) if r.status().as_u16() == 401 => { let _ = tx.send(InstanceFeedEvent::AuthExpired); return; }
            Ok(r) if r.status().as_u16() == 404 => { poll_loop(&client, &base, &token, &refresh_notify, &tx).await; return; }
            Ok(r) if r.status().is_success() => {
                backoff = Duration::from_secs(1);
                let mut stream = r.bytes_stream();
                let mut parser = SseParser::default();
                loop {
                    tokio::select! {
                        _ = refresh_notify.notified() => break,
                        item = stream.next() => match item {
                            Some(Ok(bytes)) => {
                                for ev in parser.push(&bytes) {
                                    match ev.event.as_str() {
                                        "snapshot" => {
                                            if let Ok(snap) = serde_json::from_str::<SnapshotPayload>(&ev.data) {
                                                let _ = tx.send(InstanceFeedEvent::Snapshot(snap.instances));
                                            }
                                        }
                                        "instance" => {
                                            if let Ok(inst) = serde_json::from_str::<InstanceInfo>(&ev.data) {
                                                let _ = tx.send(InstanceFeedEvent::Upsert(inst));
                                            }
                                        }
                                        _ => {}
                                    }
                                }
                            }
                            Some(Err(e)) => {
                                let _ = tx.send(InstanceFeedEvent::FeedError(format!("SSE stream error: {e}")));
                                break;
                            }
                            None => break,
                        }
                    }
                }
            }
            Ok(r) => { let _ = tx.send(InstanceFeedEvent::FeedError(format!("instance_events returned HTTP {}", r.status()))); }
            Err(e) => { let _ = tx.send(InstanceFeedEvent::FeedError(format!("instance_events connect failed: {e}"))); }
        }

        tokio::select! {
            _ = tokio::time::sleep(backoff) => {}
            _ = refresh_notify.notified() => {}
        }
        backoff = (backoff * 2).min(Duration::from_secs(15));
    }
}

async fn poll_loop(client: &reqwest::Client, lp_url: &str, token: &str, refresh_notify: &Arc<Notify>, tx: &mpsc::UnboundedSender<InstanceFeedEvent>) {
    let mut url_cache = HashMap::new();
    loop {
        match fetch_instances_poll(client, lp_url, token, &mut url_cache).await {
            Ok(list) => { let _ = tx.send(InstanceFeedEvent::Snapshot(list)); }
            Err(PollError::Unauthorized) => { let _ = tx.send(InstanceFeedEvent::AuthExpired); return; }
            Err(PollError::Other(msg)) => { let _ = tx.send(InstanceFeedEvent::FeedError(msg)); }
        }
        tokio::select! {
            _ = tokio::time::sleep(Duration::from_secs(20)) => {}
            _ = refresh_notify.notified() => {}
        }
    }
}
