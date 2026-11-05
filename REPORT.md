# Spec follow-up: session provenance and delegation job tags

Base: `main` at `c73756a` (PR #6). Branch: `feature/spec-gaps`.
Serving model verified from this session's transcript before implementation:
`gpt-6-astra`, effort `ultra`.

## Result and per-file changes

| File | Change |
| --- | --- |
| `src/app.rs` | Adds persisted birth `effort` alongside `engine` and `model` in `tmux_list`. Uses one current sub-agent engine snapshot for heartbeat mismatch comparison and reporting. |
| `src/tmux.rs` | Queues a session-local `@fh-job` assignment with `new-session`, targeting the exact session as `=name:`. Creation/tagging errors propagate to the caller. |
| `tests/parity.rs` | Extends the creation/supervision test to check the job join and all three birth fields after `config_set`. Adds legacy/missing metadata and prefix-filter coverage, plus six heartbeat provenance cases with unchanged-pane skips and `NO_UPDATE` silence. Extends fake tmux to handle the queued option. |
| `tests/tmux_job.rs` | Four tests cover preserved names/workdir/command, duplicate protection, creation/tag errors, and session-local tags on a real private tmux server. An independent baseline probe skips only when real tmux is absent or cannot create a server. |
| `ARCHITECTURE.md` | Records the resolved follow-ups, job-id definition, preserved naming, and remaining lifecycle boundaries. |
| `README.md` | Replaces the stale claim that these features are missing with their implemented behavior. |
| `REPORT.md` | Records this lane's changes, scope, and verification; the previous lane's report remains in git history. |

The architecture's previous deviation text was partially stale: the base already
listed birth engine/model and included heartbeat mismatch guidance. This lane
completes the effort display and protects the existing annotation with regression
tests, while making its comparison and message use the same configuration snapshot.

## Job-id definition and scope decisions

The job id is the **final sanitized, prefixed tmux session name**, for example
`agent-research`. It is the delegation identifier, not the conversation's supervision
key: one conversation can supervise several separately named child tasks. This
lets a crawl join `@fh-job` to the matching session name in
`state/supervision.json`, the key in `state/tmux-sessions.json`, and the delegation's
`runtime/sessions/<name>/TASK.md` using the existing state model.

- Existing `<prefix>-<name>` naming, sanitization, ownership checks, and supervision
  lookups are preserved. The tag is set in the common session-creation path, so all
  child engines use it without adapter changes.
- Creation and tagging share one tmux command queue, avoiding a second client
  invocation. `=name:` is deliberate: local tmux 3.6 rejects `=name` alone for this
  option target; the trailing colon selects the exact session correctly.
- A tagging error is returned as a failed creation operation; the already-created
  session is retained rather than destroyed. The launcher stops before sending
  the task instruction. This is not a transactional rollback guarantee.
- Existing sessions are not backfilled or renamed. Session-name ids can be reused
  after a session is removed; this lane introduces no global or historical job-id
  registry, artifact registry, closed-job detection, or harvest enforcement.
- Missing birth metadata remains null in lists; unknown/empty birth engines do not
  trigger mismatch guidance. Model-only changes are not engine mismatches. A
  mismatch alone does not cause a model turn on an unchanged screen.
- Engine adapters, transport, identity handling, dependencies, and heartbeat timing
  and escalation rules are unchanged. No installation or live-agent deployment
  was performed.

## Verification

- `cargo test --locked --offline`: **127 passed**, zero failed or ignored
  (all 121 pre-existing tests retained, six new tests added).
- `cargo clippy --locked --offline --all-targets --all-features -- -D warnings`:
  passed without warnings.
- `cargo build --locked --offline --release`: passed.
- `cargo doc --locked --offline --no-deps`: passed without warnings.
- From `target/release`, `./rust-supervisor-prototype --selftest`: printed
  **SELFTEST_OK**. Real tmux creation/capture/teardown ran on an isolated server.
  The optional live Muse probe was deliberately disabled with an absent `MUSE_BIN`;
  mock adapters for all seven engines and the mock daemon lifecycle passed.
  `AGENT_ROOT` pointed at a verification directory and `AGENT_ENGINE=mock`.
- After peer review's test-portability fix, reran
  `cargo test --locked --offline --test tmux_job -- --nocapture`: **4 passed**,
  including the real tmux test with no skip. Reran the full Clippy command: passed.
- `git diff --check`: passed. `Cargo.toml` and `Cargo.lock` are unchanged.
- `cargo fmt --version` and `rustfmt --version` both report that the component
  is not installed. `rustup component list --installed` confirms this for the
  sole installed toolchain; no component was installed. Existing formatting
  was retained.

Gate logs are local at
`/root/projects/fleet-ops/fleet-health/agent-spec-gaps-gates-20261102.log` and
`agent-spec-gaps-review-check-20261102.log` in the same directory. Both runs
were recorded through `/root/bin/with-ledger.sh`.

A same-pool peer review found and resolved the real-tmux test's socket-portability
issue and ended with no outstanding findings. This is not the independent review
required before merge. Delivery is a draft PR to `main`; merging still requires
independent review and Derek's approval.
