use futures_util::{SinkExt, StreamExt};
use solvebridge::Event;
use solvebridge::auth::validate_login_url;
use solvebridge::bridge::{ApprovalRequest, WsSessionConfig, run_ws_session};
use solvebridge::protocol::{HelloFrame, PLATFORM, ReplyFrame, SseParser, extract_solveit_cookie, http_to_ws_url};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tokio_tungstenite::accept_hdr_async;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::handshake::server::{Request, Response};

async fn next(events: &mut mpsc::UnboundedReceiver<Event>) -> Event { tokio::time::timeout(Duration::from_secs(5), events.recv()).await.unwrap().unwrap() }

async fn next_request(events: &mut mpsc::UnboundedReceiver<Event>) -> ApprovalRequest {
    match next(events).await { Event::Approval(req) => req, other => panic!("expected an approval request, got {other:?}") }
}

#[test]
fn sse_and_url_parsing() {
    let mut p = SseParser::default();
    assert!(p.push(b": keepalive\r\n\r\nevent: snap").is_empty());
    let mut evs = p.push(b"shot\r\ndata: {\"instances\":[]}\r\n\r\nevent: instance\ndata: caf\xc3");
    assert_eq!(evs.len(), 1);
    evs.extend(p.push(b"\xa9\ndata: line2\n\n"));
    assert_eq!(evs.len(), 2);
    assert_eq!(evs[0].event, "snapshot");
    assert_eq!(evs[0].data, "{\"instances\":[]}");
    assert_eq!(evs[1].event, "instance");
    assert_eq!(evs[1].data, "café\nline2");

    assert_eq!(http_to_ws_url("https://abc.solve.it.com/", "mac").unwrap(), "wss://abc.solve.it.com/rusty/api/wsx?chan=mac");
    assert_eq!(http_to_ws_url("http://localhost:5001", "mac").unwrap(), "ws://localhost:5001/rusty/api/wsx?chan=mac");
    assert_eq!(extract_solveit_cookie(["other=1; Path=/", "_solveit=signed.tok; HttpOnly; Path=/"]).as_deref(), Some("signed.tok"));
    assert_eq!(validate_login_url(" https://accounts.google.com/o/oauth2/auth \n").unwrap(), "https://accounts.google.com/o/oauth2/auth");
    assert_eq!(validate_login_url("http://127.0.0.1:5001/login").unwrap(), "http://127.0.0.1:5001/login");
    for bad in ["", "   ", "/Applications/Calculator.app", "file:///etc/passwd", "javascript:alert(1)", "https://"] {
        assert!(validate_login_url(bad).is_err(), "expected error for {bad:?}");
    }
}

#[tokio::test]
async fn ws_bridge_hello_ping_approval_and_auto_approve() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let ws_url = format!("ws://{addr}/rusty/api/wsx?chan=mac");

    let (tx, mut events) = mpsc::unbounded_channel();
    let (auto_approve, connected) = (Arc::new(AtomicBool::new(false)), Arc::new(AtomicBool::new(false)));

    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut saw_cookie = String::new();
        #[allow(clippy::result_large_err)]
        let mut ws = accept_hdr_async(stream, |req: &Request, resp: Response| {
            if let Some(v) = req.headers().get("cookie") { saw_cookie = v.to_str().unwrap_or("").to_string(); }
            Ok(resp)
        }).await.unwrap();
        assert_eq!(saw_cookie, "_solveit=test-cookie");

        let hello_msg = ws.next().await.unwrap().unwrap().into_text().unwrap();
        let hello: HelloFrame = serde_json::from_str(&hello_msg).unwrap();
        assert_eq!(hello.event, "hello");
        assert_eq!(hello.platform, PLATFORM);
        assert_eq!(hello.app, "solvebridge");

        ws.send(Message::Text(r#"{"cmd":"ping"}"#.into())).await.unwrap();
        ws.send(Message::Text(r#"{"id":"p1","cmd":"ping"}"#.into())).await.unwrap();
        let pong: ReplyFrame = serde_json::from_str(&ws.next().await.unwrap().unwrap().into_text().unwrap()).unwrap();
        assert_eq!(pong, ReplyFrame::Ping { id: "p1".into(), ok: true, platform: PLATFORM.into() });

        ws.send(Message::Text(r#"{"id":"s1","cmd":"sdef","app":"../bad.app"}"#.into())).await.unwrap();
        let bad_sdef: ReplyFrame = serde_json::from_str(&ws.next().await.unwrap().unwrap().into_text().unwrap()).unwrap();
        assert!(matches!(bad_sdef, ReplyFrame::Error { ref id, .. } if id == "s1"));
        #[cfg(target_os = "macos")]
        {
            ws.send(Message::Text(r#"{"id":"s2","cmd":"sdef","app":"Finder"}"#.into())).await.unwrap();
            let got: ReplyFrame = serde_json::from_str(&ws.next().await.unwrap().unwrap().into_text().unwrap()).unwrap();
            assert!(matches!(got, ReplyFrame::Exec { ref id, returncode: 0, ref stdout, .. } if id == "s2" && stdout.contains("<dictionary")));
        }

        ws.send(Message::Text(r#"{"id":"d1","cmd":"osascript","script":"bad"}"#.into())).await.unwrap();
        let denied: ReplyFrame = serde_json::from_str(&ws.next().await.unwrap().unwrap().into_text().unwrap()).unwrap();
        assert_eq!(denied, ReplyFrame::Error { id: "d1".into(), error: "denied by user".into() });

        #[cfg(target_os = "macos")]
        {
            ws.send(Message::Text(r#"{"id":"a1","cmd":"osascript","script":"return \"ok\""}"#.into())).await.unwrap();
            let ran: ReplyFrame = serde_json::from_str(&ws.next().await.unwrap().unwrap().into_text().unwrap()).unwrap();
            assert_eq!(ran, ReplyFrame::Exec { id: "a1".into(), stdout: "ok\n".into(), stderr: String::new(), returncode: 0 });

            ws.send(Message::Text(r#"{"id":"a2","cmd":"osascript","script":"return \"auto\""}"#.into())).await.unwrap();
            let auto_ran: ReplyFrame = serde_json::from_str(&ws.next().await.unwrap().unwrap().into_text().unwrap()).unwrap();
            assert_eq!(auto_ran, ReplyFrame::Exec { id: "a2".into(), stdout: "auto\n".into(), stderr: String::new(), returncode: 0 });
        }
    });

    let (auto_clone, connected_clone) = (auto_approve.clone(), connected.clone());
    let client = tokio::spawn(async move {
        // The peer drops the socket without a close handshake.
        run_ws_session(&WsSessionConfig { ws_url, cookie: "test-cookie".into(), instance_id: 7, auto_approve: auto_clone, connected: connected_clone,
            approval_timeout: Duration::from_secs(5), events: tx }).await.expect("a connection that opened is not a failure");
    });

    assert!(matches!(next(&mut events).await, Event::Connection) && connected.load(Ordering::Relaxed));
    let req = next_request(&mut events).await;
    assert_eq!((req.instance_id, req.script.as_str()), (7, "bad"));
    drop(req.approve);
    assert!(matches!(next(&mut events).await, Event::Cancel(id) if id == req.req_id));

    #[cfg(target_os = "macos")]
    {
        let req = next_request(&mut events).await;
        assert_eq!(req.script, r#"return "ok""#);
        auto_approve.store(true, Ordering::Relaxed);
        req.approve.send(()).unwrap();
        assert!(matches!(next(&mut events).await, Event::Cancel(id) if id == req.req_id));
    }

    tokio::time::timeout(Duration::from_secs(5), server).await.unwrap().unwrap();
    assert!(matches!(next(&mut events).await, Event::Connection) && !connected.load(Ordering::Relaxed));
    client.await.unwrap();
    assert!(events.recv().await.is_none());
}

#[tokio::test]
async fn approval_timeout_emits_cancel_and_denies() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (tx, mut events) = mpsc::unbounded_channel();

    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
        let _ = ws.next().await;
        ws.send(Message::Text(r#"{"id":"t1","cmd":"osascript","script":"slow"}"#.into())).await.unwrap();
        let reply: ReplyFrame = serde_json::from_str(&ws.next().await.unwrap().unwrap().into_text().unwrap()).unwrap();
        assert_eq!(reply, ReplyFrame::Error { id: "t1".into(), error: "denied by user".into() });
        let _ = ws.close(None).await;
    });

    let client = tokio::spawn(async move {
        let _ = run_ws_session(&WsSessionConfig { ws_url: format!("ws://{addr}/rusty/api/wsx?chan=mac"), cookie: "c".into(), instance_id: 1,
            auto_approve: Arc::new(AtomicBool::new(false)), connected: Arc::new(AtomicBool::new(false)), approval_timeout: Duration::from_millis(50), events: tx
        }).await;
    });

    assert!(matches!(next(&mut events).await, Event::Connection));
    let req = next_request(&mut events).await;
    assert!(matches!(next(&mut events).await, Event::Cancel(id) if id == req.req_id));
    assert!(req.approve.is_closed());

    tokio::time::timeout(Duration::from_secs(5), server).await.unwrap().unwrap();
    client.abort();
}

#[cfg(target_os = "macos")]
#[tokio::test]
async fn macos_osascript_executes_stdin() {
    let out = solvebridge::exec::run_osascript(r#"return "solvebridge-ok""#).await.unwrap();
    assert_eq!(out.returncode, 0);
    assert_eq!(out.stdout.trim(), "solvebridge-ok");
}

#[tokio::test]
async fn resolve_app_path_validation() {
    use solvebridge::exec::resolve_app_path;
    for bad in [
        "", "   ", "/etc/hosts", "/System/Library", "../Finder.app", "foo/Finder.app", "/Applications/../System/Library/CoreServices/Finder.app",
        "~other/Foo.app", "..", r"a\b",
    ] { assert!(resolve_app_path(bad).await.is_err(), "expected error for {bad:?}"); }
    #[cfg(target_os = "macos")]
    {
        assert!(resolve_app_path("Finder").await.unwrap().ends_with("Finder.app"));
        assert!(resolve_app_path("StandardAdditions").await.unwrap().ends_with("StandardAdditions.osax"));
        assert!(resolve_app_path("/System/Library/CoreServices/Finder.app").await.unwrap().ends_with("Finder.app"));
    }
}

#[cfg(target_os = "macos")]
#[tokio::test]
async fn macos_sdef_runs_and_expands_xinclude() {
    let finder = solvebridge::exec::run_sdef("Finder").await.unwrap();
    assert_eq!(finder.returncode, 0);
    assert!(finder.stdout.contains("<dictionary"));

    let se = solvebridge::exec::run_sdef("System Events").await.unwrap();
    assert_eq!(se.returncode, 0);
    assert!(se.stdout.contains("<dictionary") && !se.stdout.contains("xi:include") && se.stdout.contains(r#"name="make""#));
}

#[test]
fn menu() {
    use solvebridge::Session;
    use solvebridge::protocol::InstanceInfo;
    use solvebridge::store::Prefs;
    use std::collections::HashSet;

    let mut prefs = Prefs::default();
    let m = Session::<()>::SignedOut.menu(&prefs, None, &HashSet::new());
    assert_eq!((&m["title"], m["items"].as_array().unwrap().len(), &m["items"][0]["id"]), (&"Solvebridge (not signed in)".into(), 1, &"sign_in".into()));

    let inst = |id, name: &str, owned| InstanceInfo { id, name: name.into(), running: true, owned, url: None };
    prefs.auto_approve_instances.insert(1);
    let m =
        Session::SignedIn { token: "tok".into(), watcher: (), instances: vec![inst(2, "team", false), inst(1, "alpha", true)] }.menu(&prefs, None, &[1].into());
    let items = &m["items"];
    assert_eq!(m["title"], "Solvebridge (1 connected)");
    assert_eq!(items[0]["title"], "● alpha (connected)");
    assert_eq!((&items[0]["items"][0]["id"], &items[0]["items"][0]["checked"]), (&"enable:1".into(), &true.into()));
    assert_eq!((&items[0]["items"][1]["id"], &items[0]["items"][1]["checked"]), (&"auto:1".into(), &true.into()));
    assert_eq!(items[2]["title"], "Shared with you");
    assert_eq!(items[3]["title"], "○ team (paused)");
}
