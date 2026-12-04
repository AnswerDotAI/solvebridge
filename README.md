# Solvebridge

Headless Rust plugin for `Imp` that connects remote `solve.it.com` kernels to local macOS AppleScript (`osascript`) over `rustygate`'s `/rusty/api/wsx?chan=mac` WebSocket relay.

## How it works

1. Install Solvebridge through `Imp`'s menu bar (`Manage Plugins...`) from a catalog containing `AnswerDotAI/solvebridge`. `Imp` launches the `solvebridge` binary as a child process so it inherits `Imp`'s `automation:com.apple.systemevents` permission and renders its submenu in `Imp`'s menu bar over JSON lines on stdio.
2. Click `Sign in with Solveit...` in the Solvebridge submenu. Solvebridge starts `solve-lp`'s `/cli_login` pairing flow, opens Google sign-in in your browser, polls `/cli_token`, and stores the returned signed `_solveit` session cookie in `~/.config/solvebridge/session` with mode `0600`.
3. Solvebridge subscribes to `GET /instance_events` (Server-Sent Events) on `solve-lp` to track your owned and shared running instances, falling back to polling `GET /list_instances` if the server returns HTTP 404.
4. For each enabled running instance (owned instances start enabled; shared instances stay paused until enabled), Solvebridge connects to `/rusty/api/wsx?chan=mac`, announces `{"event": "hello"}`, answers `ping` probes and read-only `sdef` dictionary lookups without prompting, and handles `osascript` requests. Unless `Auto-approve osascript` is checked for that instance, Solvebridge opens a confirmation panel through `$IMP_BIN --web ... --live --key --frame 540x380` using the embedded `ui/index.html`.

Set `SOLVE_LP_URL` (default `https://solve.it.com`) to point at a local `solve-lp` instance during development.

### Direct local Solveit mode (no `solve-lp` / Docker)

To connect straight to a local Solveit server without signing in through `solve-lp`, set `SOLVEIT_URL`:

```sh
SOLVEIT_URL=http://127.0.0.1:5001 cargo run
```

In direct mode Solvebridge skips `solve-lp` sign-in and connects to `/rusty/api/wsx?chan=mac` on `SOLVEIT_URL` without auth headers, keeping the `Enabled`, `Auto-approve osascript`, and confirmation panel controls active.

## Local development

```sh
cargo test
cargo build --profile dist
```

`imp.json` declares the plugin manifest (`kind: "plugin"`, `solvebridge-{tag}-macos-arm64.tar.gz`, `SHA256SUMS`, `automation:com.apple.systemevents`).

## Installing standalone from a GitHub Release

```sh
curl -fsSL https://raw.githubusercontent.com/AnswerDotAI/solvebridge/main/install.sh | bash
```
