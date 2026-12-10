# Installing Krill

## 1. Build and Verify

```sh
cargo build --release
./target/release/krill selftest   # must print SELFTEST_OK
./target/release/krill plugins    # lists bundled engine and comms plugins
```

Requirements: Linux or macOS + Python 3 (stdlib only—no `pip install` or `node_modules`).

## 2. Create an Instance Directory

```sh
mkdir -p /srv/krill/my-agent/bin
cp target/release/krill /srv/krill/my-agent/bin/current
cp -r plugins /srv/krill/my-agent/plugins
cp .env.example /srv/krill/my-agent/.env
chmod 600 /srv/krill/my-agent/.env
cp identity.example.md /srv/krill/my-agent/identity.md
```

Edit `/srv/krill/my-agent/.env` to choose `KRILL_ENGINE` (and Slack tokens if using the Slack plugin).

## 3. Run Locally or Install Systemd Units

- **Interactive CLI:**
  ```sh
  KRILL_ROOT=/srv/krill/my-agent /srv/krill/my-agent/bin/current boot
  KRILL_ROOT=/srv/krill/my-agent /srv/krill/my-agent/bin/current plugin cli
  ```
- **Systemd (Linux):** copy `krill.service` (`krill boot`) and `krill-slack.service` (`krill plugin slack`) to `/etc/systemd/system/`, replace `KRILL_DIR`, and start both units.
- **LaunchAgent (macOS):** copy `krill.plist` to `~/Library/LaunchAgents/`, replace `KRILL_DIR`, and bootstrap with `launchctl`.
