# Installing Agent v2

## 1. Build and Verify

```sh
cargo build --release
./target/release/agent selftest   # must print SELFTEST_OK
./target/release/agent detect     # shows available CLI engines on this host
```

## 2. Create an Instance Directory

```sh
mkdir -p /srv/agents/my-agent/bin
cp target/release/agent /srv/agents/my-agent/bin/agent
cp .env.example /srv/agents/my-agent/.env
chmod 600 /srv/agents/my-agent/.env
cp identity.example.md /srv/agents/my-agent/identity.md
```

Edit `/srv/agents/my-agent/.env` to set `AGENT_ENGINE` (and `SLACK_BOT_TOKEN` / `SLACK_APP_TOKEN` if using Slack) and customize `identity.md`.

## 3. Run Locally or Install Systemd Units

- **Interactive CLI smoke test:**
  ```sh
  AGENT_ROOT=/srv/agents/my-agent /srv/agents/my-agent/bin/agent boot
  # In another terminal:
  AGENT_ROOT=/srv/agents/my-agent /srv/agents/my-agent/bin/agent adapter cli
  ```
- **Systemd (Linux):** copy `agent.service` and `agent-slack.service` into `/etc/systemd/system/`, replace `AGENT_DIR` with `/srv/agents/my-agent`, then enable and start both units.
- **LaunchAgent (macOS):** copy `agent.plist` into `~/Library/LaunchAgents/`, replace `AGENT_DIR`, and bootstrap with `launchctl`.

## 4. Self-Modification

Keep a clone of this repo accessible to the agent. After editing and building a new binary:

```sh
"$AGENT_BIN" ctl promote ./target/release/agent \
  --addr "$AGENT_ADDR" \
  --note "Upgraded cleanly; verify and report back."
```

`agent boot` verifies `run/ready` and automatically rolls back to `bin/previous` with a crash report in `state/inbox/` if startup fails.
