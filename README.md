# Solvebridge

Menu bar Tauri v2 companion app connecting remote `solve.it.com` kernels to local macOS AppleScript (`osascript`) over `rustygate`'s `/rusty/api/wsx?chan=mac` WebSocket relay.

## How it works

1. Click **Sign in with Solveit...** in the menu bar. Solvebridge starts `solve-lp`'s `/cli_login` pairing flow, opens Google sign-in in your browser, polls `/cli_token`, and stores the returned signed `_solveit` session cookie in macOS Keychain (or `~/.config/solvebridge/session` on Linux).
2. Solvebridge subscribes to `GET /instance_events` (Server-Sent Events) on `solve-lp` to track your running instances (owned and shared), automatically falling back to polling `GET /list_instances` if the server returns HTTP 404.
3. For each enabled running instance (owned instances are enabled by default; shared instances are disabled until you enable them), Solvebridge connects to `/rusty/api/wsx?chan=mac`, announces `{"event": "hello"}`, answers `ping` probes immediately, and handles `osascript` requests—prompting in a confirmation window unless you toggle **Auto-approve osascript** for that instance.

Set `SOLVE_LP_URL` (default `https://solve.it.com`) to point at a local `solve-lp` instance during development.

### Direct local Solveit mode (no `solve-lp` / Docker)

To connect straight to a local Solveit server without signing in through `solve-lp`, set `SOLVEIT_URL`:

```sh
SOLVEIT_URL=http://127.0.0.1:5001 cargo tauri dev
```

Or launch the built bundle directly:

```sh
SOLVEIT_URL=http://127.0.0.1:5001 ./target/release/bundle/macos/Solvebridge.app/Contents/MacOS/solvebridge
```

In direct mode Solvebridge skips `solve-lp` sign-in and connects to `/rusty/api/wsx?chan=mac` on `SOLVEIT_URL` without auth headers (for local non-production Solveit), while keeping the `Enabled`, `Auto-approve osascript`, and confirmation popup controls active.

## Local development

```sh
cargo test
cargo tauri dev
cargo tauri build --bundles app
```

## Installing from a GitHub Release

```sh
curl -fsSL https://raw.githubusercontent.com/AnswerDotAI/solvebridge/main/install.sh | bash
```
