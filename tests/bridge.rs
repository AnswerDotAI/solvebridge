use futures_util::{SinkExt, StreamExt};
use solvebridge::bridge::{ApprovalDecision, ApprovalEvent, RunnerFn, WsSessionConfig, run_ws_session};
use solvebridge::exec::ExecOutput;
use solvebridge::protocol::{HelloFrame, PLATFORM, ReplyFrame, SseParser, extract_solveit_cookie, http_to_ws_url};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tokio_tungstenite::accept_hdr_async;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::handshake::server::{Request, Response};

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
}

#[tokio::test]
async fn ws_bridge_hello_ping_approval_and_auto_approve() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let ws_url = format!("ws://{addr}/rusty/api/wsx?chan=mac");

    let (approval_tx, mut approval_rx) = mpsc::unbounded_channel::<ApprovalEvent>();
    let auto_approve = Arc::new(AtomicBool::new(false));
    let runner: RunnerFn =
        Arc::new(|script: String| Box::pin(async move { Ok(ExecOutput { stdout: format!("ran:{script}"), stderr: String::new(), returncode: 0 }) }));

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

        ws.send(Message::Text(r#"{"id":"a1","cmd":"osascript","script":"ok"}"#.into())).await.unwrap();
        let ran: ReplyFrame = serde_json::from_str(&ws.next().await.unwrap().unwrap().into_text().unwrap()).unwrap();
        assert_eq!(ran, ReplyFrame::Exec { id: "a1".into(), stdout: "ran:ok".into(), stderr: String::new(), returncode: 0 });

        ws.send(Message::Text(r#"{"id":"a2","cmd":"osascript","script":"auto"}"#.into())).await.unwrap();
        let auto_ran: ReplyFrame = serde_json::from_str(&ws.next().await.unwrap().unwrap().into_text().unwrap()).unwrap();
        assert_eq!(auto_ran, ReplyFrame::Exec { id: "a2".into(), stdout: "ran:auto".into(), stderr: String::new(), returncode: 0 });
    });

    let auto_clone = auto_approve.clone();
    let (status_tx, mut status_rx) = mpsc::unbounded_channel();
    let client = tokio::spawn(async move {
        // The peer drops the socket without a close handshake.
        run_ws_session(&WsSessionConfig { ws_url, cookie: "test-cookie".into(), instance_id: 7, auto_approve: auto_clone, approval_tx,
            approval_timeout: Duration::from_secs(5), runner, status_tx }).await.expect("a connection that opened is not a failure");
    });

    let ApprovalEvent::Request(req1) = tokio::time::timeout(Duration::from_secs(5), approval_rx.recv()).await.unwrap().unwrap() else {
        panic!("expected Request");
    };
    assert_eq!(req1.instance_id, 7);
    assert_eq!(req1.script, "bad");
    req1.respond.send(ApprovalDecision::Deny).unwrap();

    let ApprovalEvent::Request(req2) = tokio::time::timeout(Duration::from_secs(5), approval_rx.recv()).await.unwrap().unwrap() else {
        panic!("expected Request");
    };
    assert_eq!(req2.script, "ok");
    auto_approve.store(true, Ordering::Relaxed);
    req2.respond.send(ApprovalDecision::Approve).unwrap();

    tokio::time::timeout(Duration::from_secs(5), server).await.unwrap().unwrap();
    assert_eq!((status_rx.recv().await, status_rx.recv().await), (Some((7, true)), Some((7, false))));
    client.await.unwrap();
    assert!(approval_rx.try_recv().is_err());
}

#[tokio::test]
async fn approval_timeout_emits_cancel_and_denies() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (approval_tx, mut approval_rx) = mpsc::unbounded_channel::<ApprovalEvent>();
    let runner: RunnerFn = Arc::new(|_| Box::pin(async { unreachable!("must not run on timeout") }));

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
            auto_approve: Arc::new(AtomicBool::new(false)), approval_tx, approval_timeout: Duration::from_millis(50), runner,
            status_tx: mpsc::unbounded_channel().0 }).await;
    });

    let ApprovalEvent::Request(req) = tokio::time::timeout(Duration::from_secs(5), approval_rx.recv()).await.unwrap().unwrap() else {
        panic!("expected Request");
    };
    let req_id = req.req_id.clone();
    let ApprovalEvent::Cancel(cancelled_id) = tokio::time::timeout(Duration::from_secs(5), approval_rx.recv()).await.unwrap().unwrap() else {
        panic!("expected Cancel");
    };
    assert_eq!(cancelled_id, req_id);
    assert!(req.respond.is_closed());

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
        "", "   ", "Finder\n", "/etc/hosts", "/System/Library", "../Finder.app", "foo/Finder.app", "/Applications/../System/Library/CoreServices/Finder.app",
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
fn menu_spec_and_click_parsing() {
    use solvebridge::protocol::InstanceInfo;
    use solvebridge::store::Prefs;
    use solvebridge::{MenuAction, build_menu_spec};
    use std::collections::HashSet;

    let mut prefs = Prefs::default();
    prefs.auto_approve_instances.insert(1);
    let insts = vec![
        InstanceInfo { id: 2, name: "team".into(), running: true, owned: false, url: None },
        InstanceInfo { id: 1, name: "alpha".into(), running: true, owned: true, url: None },
    ];
    let connected = HashSet::from([1]);

    let logged_out = build_menu_spec(None, false, false, "https://solve.it.com", None, &[], &HashSet::new(), &prefs);
    assert_eq!(logged_out.title, "Solvebridge (not signed in)");
    assert_eq!(logged_out.items.len(), 1);
    assert_eq!(logged_out.items[0].id.as_deref(), Some("sign_in"));

    let menu = build_menu_spec(None, true, false, "https://solve.it.com", None, &insts, &connected, &prefs);
    assert_eq!(menu.title, "Solvebridge (1 connected)");
    let alpha = &menu.items[0];
    assert_eq!(alpha.title.as_deref(), Some("● alpha (connected)"));
    let sub = alpha.items.as_ref().unwrap();
    assert_eq!(sub[0].id.as_deref(), Some("enable:1"));
    assert_eq!(sub[0].checked, Some(true));
    assert_eq!(sub[1].id.as_deref(), Some("auto:1"));
    assert_eq!(sub[1].checked, Some(true));
    assert_eq!(menu.items[2].title.as_deref(), Some("Shared with you"));
    assert_eq!(menu.items[3].title.as_deref(), Some("○ team (paused)"));

    let json = serde_json::to_string(&menu).unwrap();
    assert!(!json.contains('\n'));
    assert_eq!(MenuAction::parse("sign_in"), Some(MenuAction::SignIn));
    assert_eq!(MenuAction::parse("enable:42"), Some(MenuAction::ToggleEnable(42)));
    assert_eq!(MenuAction::parse("auto:7"), Some(MenuAction::ToggleAutoApprove(7)));
    assert_eq!(MenuAction::parse("unknown"), None);
}
