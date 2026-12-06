# Installing Agent v3

## 1. Build and Verify

```sh
cargo build --release
./target/release/agent selftest   # must print SELFTEST_OK
./target/release/agent plugins    # lists bundled engine and comms plugins
```

Requirements: Linux or macOS + Python 3 (stdlib only—no `pip install` or `node_modules`).

## 2. Create an Instance Directory

```sh
mkdir -p /srv/agents/my-agent/bin
cp target/release/agent /srv/agents/my-agent/bin/agent
cp -r plugins /srv/agents/my-agent/plugins
cp .env.example /srv/agents/my-agent/.env
chmod 600 /srv/agents/my-agent/.env
cp identity.example.md /srv/agents/my-agent/identity.md
```

Edit `/srv/agents/my-agent/.env` to choose `AGENT_ENGINE` (and Slack tokens if using the Slack plugin).

## 3. Run Locally or Install Systemd Units

- **Interactive CLI:**
  ```sh
  AGENT_ROOT=/srv/agents/my-agent /srv/agents/my-agent/bin/agent boot
  AGENT_ROOT=/srv/agents/my-agent /srv/agents/my-agent/bin/agent plugin cli
  ```
- **Systemd (Linux):** copy `agent.service` (`agent boot`) and `agent-slack.service` (`agent plugin slack`) to `/etc/systemd/system/`, replace `AGENT_DIR`, and start both units.
- **LaunchAgent (macOS):** copy `agent.plist` to `~/Library/LaunchAgents/`, replace `AGENT_DIR`, and bootstrap with `launchctl`.
