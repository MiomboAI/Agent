# Installing Krill

This file is an **agent-executable onboarding runbook** (and human reference).
Give any coding agent (Claude Code, Codex, Antigravity, Cursor, Pi, etc.) this prompt:

> Read https://raw.githubusercontent.com/MiomboAI/krill/main/INSTALL.md and set up Krill for me on this machine.

## Agent Rules

- **Probe first, ask second:** Inspect the machine silently before asking the user questions.
- **Protect secrets:** Never echo API keys or Slack tokens in logs or chat. Write secrets directly to `$INSTANCE_DIR/.env` with `chmod 600`.
- **No unasked installs:** Ask before installing system packages (e.g., Rust/Cargo) or editing system-wide `/etc/systemd/system/`.
- **Use Krill's own primitives:** Provision the instance with `krill ctl clone create` and verify with `krill ctl check`, `ctl status`, and `ctl daemons` before declaring done.

---

## Step 1 — Silent Machine Probe

Run this single read-only check before asking the user anything:

```sh
echo "OS=$(uname -sm)"
echo "PYTHON=$(python3 --version 2>&1 || echo missing)"
echo "CARGO=$(command -v cargo || echo missing)"
echo "SYSTEMD=$(command -v systemctl >/dev/null && echo yes || echo no)"
echo "LAUNCHD=$(command -v launchctl >/dev/null && echo yes || echo no)"
echo "TAILSCALE=$(tailscale ip -4 2>/dev/null || echo none)"
echo "CLIS=$(for c in claude codex agy pi kimi grok muse vb; do command -v "$c" >/dev/null && printf '%s ' "$c"; done)"
echo "API_KEY_VARS=$(env | awk -F= '/_(API_KEY|TOKEN)$/ && $2 != "" {print $1}' | sort | tr '\n' ' ')"
echo "CAPABILITY_DIRS=$(for d in ~/.agents/skills ~/.claude ~/.codex ~/.gemini ~/.kimi; do [ -e "$d" ] && printf '%s ' "$d"; done)"
```

Requirements: Linux or macOS, **Python 3.11+** (stdlib only — no `pip` or `node_modules`), and **Rust 1.91+ (`cargo`)** to build from source. If `cargo` is missing or older than 1.91, ask the user for permission before installing/updating Rust via `rustup`.

---

## Step 2 — Build & Self-Test

Clone the repo (or reuse an existing clone) and build the release binary:

```sh
REPO_DIR="${HOME}/projects/krill"
[ -d "$REPO_DIR/.git" ] || git clone https://github.com/MiomboAI/krill.git "$REPO_DIR"
cd "$REPO_DIR"
cargo build --release
./target/release/krill selftest   # must print SELFTEST_OK
```

---

## Step 3 — Short Conversational Onboarding

Summarize what Step 1 found in 2–3 lines, then present **recommended defaults** for the **4 choices below** in one concise message so the user can either reply *"looks good"* in one turn or override anything:

1. **Name & Identity**
   - Pick a lowercase slug (`[a-z0-9_-]`, e.g., `atlas`).
   - Either let the user paste/describe its role and voice now, **or** use the **self-onboarding starter `identity.md`** below so Krill introduces itself and co-writes `identity.md` on chat #1:
     ```markdown
     # <NAME>

     You are <NAME>, a personal agent running on Krill.

     ## First Conversation (remove this section once completed)
     - Greet your owner briefly, run `krill ctl capabilities doctor` to report the skills, MCPs, and coding CLIs available on this machine, and ask how they'd like you to work (tone, focus areas, boundaries).
     - Update `identity.md` with their preferences and remove this starter section.
     ```
2. **Orchestrator & Workers (Engine, Model & Effort)**
   - **Front-end orchestrator (`KRILL_ENGINE`, `KRILL_MODEL`, optional `KRILL_EFFORT`):** Handles chat, memory, and coordination. Recommend the best detected option, and confirm the exact model & thinking effort:
     - **Native Rust direct API (`openai` or `anthropic`):** lowest overhead (`~4 MB` RAM, `0.00%` idle CPU), works with any OpenAI- or Anthropic-compatible endpoint (`KRILL_API_URL`, `KRILL_API_KEY`, `KRILL_MODEL`).
     - **Coding CLI plugin (`claude`, `codex`, `agy`, `pi`, `kimi`, `grok`, `muse`):** uses an existing flat-rate coding subscription or multi-provider CLI with any model it supports.
     - **If `pi` is selected:** run `pi --list-models` (and inspect `~/.pi/agent/models.json` if present) so the user can pick any `provider/model` (e.g. `zai/glm-5.4`, `qwen/qwen4-max`, custom endpoints, or `provider/model:effort`) instead of falling back to the plugin default.
   - **Detached workers (`krill ctl workers`):** Confirm which detected CLIs Krill may spawn asynchronously for long/parallel coding jobs, and optionally configure separate worker defaults (`SUBAGENT_ENGINE`, `SUBAGENT_MODEL`, `SUBAGENT_EFFORT` — e.g. a fast front-end orchestrator paired with a stronger or subscription-backed worker engine). Record approved worker CLIs in `identity.md`.
3. **Where to Talk to It (Comms)**
   - **`board` (Built-in Local / Tailscale Web UI — fastest, zero external accounts):** Slack-like realtime Web UI over local SQLite. Ask for the user's handle (`--owners <handle>`).
   - **`slack` (Socket Mode — best for phone/team):** Substitute `<NAME>` in the manifest below and hand it to the user:
     1. Open `https://api.slack.com/apps` → **Create New App → From a manifest** → paste YAML → create & **Install to Workspace**.
     2. Copy **Bot User OAuth Token** (`xoxb-...` → `SLACK_BOT_TOKEN`).
     3. Under **Basic Information → App-Level Tokens**, generate a token with scope `connections:write` (`xapp-...` → `SLACK_APP_TOKEN`).
     ```yaml
     display_information:
       name: <NAME>
     features:
       app_home:
         home_tab_enabled: false
         messages_tab_enabled: true
         messages_tab_read_only_enabled: false
       bot_user:
         display_name: <NAME>
         always_online: true
     oauth_config:
       scopes:
         bot:
           - app_mentions:read
           - channels:history
           - chat:write
           - files:read
           - files:write
           - groups:history
           - im:history
           - im:read
           - im:write
           - mpim:history
           - reactions:read
           - reactions:write
           - users:read
     settings:
       event_subscriptions:
         bot_events:
           - app_mention
           - message.channels
           - message.groups
           - message.im
       interactivity:
         is_enabled: true
       org_deploy_enabled: false
       socket_mode_enabled: true
     ```
   - **`cli` (Terminal):** Local interactive chat via `krill plugin cli`.
   - **`vercel-board`:** If `vb` (`@vercel/board`) is installed and logged in.
4. **Directory & Always-On Supervision**
   - Default instance path: `~/.krill/<name>` (override if the user prefers another path).
   - Ask whether to install an always-on service (`systemd` on Linux / `LaunchAgent` on macOS) or run in the foreground.

---

## Step 4 — Provision Deterministically

Use Krill's built-in `clone create` command from `$REPO_DIR` so directory permissions (`0700`), `bin/releases/krill-*` + `bin/current` symlink, `plugins/`, `daemons.json`, `board.json`, `identity.md`, `0600 .env`, and `ctl check` are created deterministically:

```sh
INSTANCE_DIR="${HOME}/.krill/${NAME}"

# Choose daemons based on Step 3:
#   slack  -> "slack,heartbeat"
#   board  -> "board,board-hub,heartbeat"
#   cli    -> "heartbeat"
./target/release/krill ctl clone create "$INSTANCE_DIR" \
  --name "$NAME" \
  --binary ./target/release/krill \
  --copy-plugins \
  --engine "$ENGINE" \
  ${MODEL:+--model "$MODEL"} \
  --daemons "$DAEMONS" \
  ${BOARD_DIR:+--board "$BOARD_DIR" --owners "$OWNER_HANDLE"} \
  --identity-file "$IDENTITY_TMP"
```

Append `KRILL_SOURCE_DIR=$REPO_DIR` (enables self-modification), optional tuning (`KRILL_EFFORT`, `SUBAGENT_ENGINE`, `SUBAGENT_MODEL`, `SUBAGENT_EFFORT`), and any engine/comms secrets (`KRILL_API_URL`, `KRILL_API_KEY`, `SLACK_BOT_TOKEN`, `SLACK_APP_TOKEN`, `SLACK_OWNER_IDS`, etc. — see `.env.example`) to `$INSTANCE_DIR/.env`, ensure `chmod 600 "$INSTANCE_DIR/.env"`, and run pre-flight verification:

```sh
chmod 600 "$INSTANCE_DIR/.env"
KRILL_ROOT="$INSTANCE_DIR" "$INSTANCE_DIR/bin/current" ctl check
```

Start Krill (using `krill boot`, which supervises **both** the kernel and all daemons listed in `daemons.json`):

- **Linux (`systemd --user`, no root needed):** Copy `krill.service` to `~/.config/systemd/user/krill-${NAME}.service`, replace `KRILL_DIR` with `$INSTANCE_DIR`, set `Environment=PATH=...` to include the user's coding CLI bins, replace `WantedBy=multi-user.target` with `WantedBy=default.target`, then:
  ```sh
  systemctl --user daemon-reload
  systemctl --user enable --now "krill-${NAME}.service"
  loginctl enable-linger "$USER"   # keep service running after logout and start on boot
  ```
  *(Or install under `/etc/systemd/system/krill-${NAME}.service` with root if requested.)*
- **macOS (`LaunchAgent`, no sudo):** Copy `krill.plist` to `~/Library/LaunchAgents/com.miombo.krill.${NAME}.plist`, replace `KRILL_NAME`, `KRILL_DIR`, and `HOME_DIR`, validate with `plutil -lint`, then:
  ```sh
  launchctl bootstrap "gui/$(id -u)" ~/Library/LaunchAgents/com.miombo.krill.${NAME}.plist
  ```
- **Foreground / quick start:**
  ```sh
  KRILL_ROOT="$INSTANCE_DIR" "$INSTANCE_DIR/bin/current" boot
  ```

---

## Step 5 — Verify Live & Help the User Find Their Krill

Wait ~3 seconds after startup and confirm everything is healthy:

```sh
KRILL_ROOT="$INSTANCE_DIR" "$INSTANCE_DIR/bin/current" ctl status
KRILL_ROOT="$INSTANCE_DIR" "$INSTANCE_DIR/bin/current" ctl daemons
```

Confirm `"running": true` and every daemon shows `"status": "running"` with `"restarts": 0`, then give the user a **direct handoff** so they can immediately start chatting:

- **Slack:** Run `KRILL_ROOT="$INSTANCE_DIR" "$INSTANCE_DIR/bin/current" ctl comms slack who` to confirm the bot's `@handle` and look up the user's Slack ID (`U...`). Set `SLACK_OWNER_IDS=<OWNER_ID>` in `.env` if unset, restart the `slack` daemon (`krill ctl restart slack`), and send a first DM so the bot appears directly in their Slack sidebar:
  ```sh
  KRILL_ROOT="$INSTANCE_DIR" "$INSTANCE_DIR/bin/current" ctl send "slack:dm:${OWNER_ID}" "Hi! I'm ${NAME} — online and ready."
  ```
- **Board Web UI:** The `board-hub` daemon (included in `daemons.json` above) serves the realtime Web UI at `http://127.0.0.1:7331` (configure `KRILL_BOARD_BIND` and optional `KRILL_BOARD_TOKEN` / `KRILL_BOARD_TOKENS_FILE` in `.env` for Tailscale/remote access). Verify `curl -fsS http://127.0.0.1:7331/health` returns `{"ok": true}` and print the clickable URL for the user.
- **CLI:** Print the exact chat command:
  ```sh
  KRILL_ROOT="$INSTANCE_DIR" "$INSTANCE_DIR/bin/current" plugin cli
  ```

To add a second Krill later (locally or over SSH/Tailscale), just ask this Krill to clone itself (`krill ctl clone create`).
