# Dependency and LOC reduction report

Base: `feature/rust-supervisor` at `3fe9925` (the polished README commit).
Change branch: `feature/minimize-deps-loc`.

## Result

| Scope | Before | After | Reduction |
| --- | ---: | ---: | ---: |
| `src/` | 8,437 | 8,048 | 389 (4.61%) |
| `tests/` | 2,326 | 2,349 | -23 (three added regression tests) |
| **Combined** | **10,763** | **10,397** | **366 (3.40%)** |
| Unique direct runtime crates | 6 | 6 | 0 |
| Dependency declarations, including dev-dependencies | 7 | 6 | 1 redundant declaration |

No runtime crate had a smaller, clearer replacement that preserved behavior. The only dependency cut is the repeated `tungstenite` dev-dependency. `Cargo.lock` is unchanged (111 resolved packages including this project), so this does not claim a smaller transitive graph or binary.

Counts are physical lines, including blanks, comments, and embedded tests, counted recursively over `src/**/*.rs` and `tests/**/*.rs`. The baseline totals match the brief; the checkout actually contains 15 source files and four integration-test files, rather than the brief's 14/three. The after count includes the new shared test-support file.

## Per-file measurements

| File | Before | After | Change |
| --- | ---: | ---: | ---: |
| `src/app.rs` | 2,174 | 2,006 | -168 |
| `src/daemon.rs` | 214 | 214 | +0 |
| `src/detect.rs` | 292 | 292 | +0 |
| `src/engine.rs` | 1,666 | 1,499 | -167 |
| `src/heartbeat.rs` | 95 | 95 | +0 |
| `src/lib.rs` | 20 | 20 | +0 |
| `src/main.rs` | 1,125 | 1,081 | -44 |
| `src/render.rs` | 372 | 372 | +0 |
| `src/rules.rs` | 71 | 71 | +0 |
| `src/setup.rs` | 135 | 135 | +0 |
| `src/state.rs` | 519 | 519 | +0 |
| `src/status.rs` | 137 | 137 | +0 |
| `src/tmux.rs` | 300 | 300 | +0 |
| `src/tools.rs` | 278 | 278 | +0 |
| `src/transport.rs` | 1,039 | 1,029 | -10 |
| `tests/e2e.rs` | 92 | 92 | +0 |
| `tests/engines.rs` | 340 | 340 | +0 |
| `tests/live_supervisor.rs` | 494 | 455 | -39 |
| `tests/parity.rs` | 1,400 | 1,389 | -11 |
| `tests/support/http.rs` | 0 | 73 | +73 |

## Cuts and rationale

- **Manifest:** removed `[dev-dependencies] tungstenite = "0.26"`; integration tests already inherit the identical regular dependency and its features.
- **App posting:** combined repeated chunk loops for ordinary replies and markdown/upload fallbacks while keeping fallback logging and error propagation.
- **App configuration:** shared model/effort validation and update construction across front, subagent, and heartbeat slots, retaining validation order, messages, env keys, and atomic persistence.
- **App supervision:** reused live-session/hash helpers and built the watched-session list once instead of repeating those operations.
- **Engine parsing:** shared four JSONL decoders, optional argv pairs, and Muse argument construction; reused stderr-tail handling and simplified session-ID fallback allocation and readiness handling.
- **CLI:** shared command-result handling, cached user-name lookup, and fake-engine selftest setup while keeping separate caches and engine-specific fixtures.
- **Slack HTTP:** shared response decoding between API calls and uploads, retaining HTTP/non-HTTP error wording and the API-only bounded retry.
- **Tests:** replaced duplicate local HTTP servers with `tests/support/http.rs`, preserving both suites' buffer sizes and all existing assertions; fixture/import consolidation saved 61 lines before regression coverage.
- **Comments:** condensed repeated port history and descriptions of obvious adjacent code, keeping the engine quirks and behavior contracts; documentation accounts for a substantial part of the source reduction.

## Dependency list before and after

| Dependency | Before | After | Reason kept |
| --- | --- | --- | --- |
| `serde` | `1`, `derive` | unchanged | Derives preserve state keys, aliases, defaults, and field omission with little code. |
| `serde_json` | `1` | unchanged | Required for persisted state, engine protocols, tool calls, and Slack payloads. |
| `regex` | `1` | unchanged | Seventeen pattern applications depend on capture replacement and Unicode matching; equivalent manual parsing would grow code. |
| `tungstenite` | `0.26`, `rustls-tls-webpki-roots`; repeated dev entry | runtime unchanged; dev entry removed | Supplies Slack WebSocket framing, handshake, control frames, and TLS. |
| `ureq` | `2`, `tls` + `json` | unchanged | Supplies HTTPS, timeouts, headers, JSON responses, and multipart transport. |
| `signal-hook` | `0.3` | unchanged | Two safe registrations avoid larger, platform-specific unsafe signal code. |

## Baseline dependency usage

Measured from `git show 3fe9925:<path>`, before implementation changes. Counts are static source sites, not runtime invocations. `src/` counts include embedded unit tests; integration-test counts refer to `tests/`. Imports, comments, type annotations, pattern matches, and ordinary operations on `serde_json::Value` (such as `get`, `as_str`, indexing and `to_string`) are not counted as JSON entrypoints. The separate categories below make the counting scope explicit rather than equating namespace mentions with call sites.

| Dependency | Locations | Static operation sites |
| --- | --- | --- |
| `serde` 1, `derive` | `src/state.rs`, `src/setup.rs`, `src/detect.rs` | 9 derive applications across 5 structs: 5 `Serialize`, 4 `Deserialize`; 31 `#[serde(...)]` attributes; 2 generic trait-bound sites in state persistence |
| `serde_json` 1 | 10 source files listed below; `src/daemon.rs` additionally names `Value` in types; `tests/live_supervisor.rs`, `tests/parity.rs` | 37 parsing/serialization function calls and 79 `json!` invocations = 116 entrypoints; 62 production and 54 embedded/integration-test sites |
| `regex` 1 | `src/render.rs`, `src/app.rs` | 7 `Regex::new` source sites, 4 `replace_all`, 2 `captures`, 1 `is_match`; the rendering helper has 11 callers, giving 17 distinct pattern applications overall |
| `tungstenite` 0.26, `rustls-tls-webpki-roots` | `src/transport.rs`, `tests/live_supervisor.rs`, `tests/parity.rs` | 9 production connection/socket-operation sites; 13 integration-test connection/socket-operation sites; additional message/error/stream enum matching and message constructors |
| `ureq` 2, `tls` + `json` | `src/transport.rs` | 18 HTTP API method/function sites: builder `new`/`timeout`/`build` (3), `post` (2), `set` (4), `send_json` (1), `send_bytes` (1), `status` (1), `header` (2), `into_json` (4) |
| `signal-hook` 0.3 | `src/daemon.rs` | 2 `flag::register` calls, one each for `SIGTERM` and `SIGINT` |

The manifest declares six unique runtime dependencies and repeats `tungstenite = "0.26"` under `[dev-dependencies]`: seven declarations, six unique crates.

## JSON entrypoints by file

| File | `from_str` | `to_string` | `to_string_pretty` | `json!` | Total |
| --- | ---: | ---: | ---: | ---: | ---: |
| `src/app.rs` | 1 | 3 | 0 | 20 | 24 |
| `src/detect.rs` | 1 | 1 | 0 | 0 | 2 |
| `src/engine.rs` | 5 | 0 | 0 | 0 | 5 |
| `src/main.rs` | 2 | 0 | 1 | 2 | 5 |
| `src/render.rs` | 1 | 0 | 0 | 0 | 1 |
| `src/setup.rs` | 1 | 2 | 0 | 0 | 3 |
| `src/state.rs` | 4 | 2 | 1 | 0 | 7 |
| `src/status.rs` | 1 | 0 | 0 | 0 | 1 |
| `src/tools.rs` | 2 | 1 | 0 | 5 | 8 |
| `src/transport.rs` | 2 | 0 | 0 | 31 | 33 |
| `tests/live_supervisor.rs` | 2 | 0 | 0 | 0 | 2 |
| `tests/parity.rs` | 4 | 0 | 0 | 21 | 25 |
| **Total** | **26** | **9** | **2** | **79** | **116** |

Function counts match `serde_json::(from_str|to_string_pretty|to_string)` in baseline Rust files; macros match `\bjson!\s*\(`, including qualified calls. Each was checked against the source. Production counts exclude the `#[cfg(test)] mod tests` suffix in source files: 21 function calls plus 41 macros. `Value` is imported in `app`, `tools`, and `transport`; the other files use its qualified name. Derive macros are imported in the three serde-consuming modules.

## Remaining operation details

- Regex: `render::convert_prose_chunk` supplies 11 patterns to the shared replacement helper. Rendering additionally compiles inline-code, placeholder-restoration, tool-markup, and blank-line patterns; onboarding in `app` compiles front/back model-selection patterns. `Captures` is imported for two replacement closures. Replacing this with hand-written string parsing would need to preserve capture replacement, case-insensitive Unicode matching, Unicode whitespace/digit classes, and malformed-markup behavior.
- Tungstenite production operations in `transport`: `get_mut` (1), `read` (1), `send` (3), `close` (2), `into_client_request` (1), `client_tls` (1). Integration operations: `accept` (3), `send` (5), `read` (2), `close` (3). This counts connection/socket operations, excluding message constructors, text accessors, and enum patterns. The `IntoClientRequest` trait is imported locally in `connect_ws`.
- Serde derives: `state` contains three structs with both derives (6 applications), `setup` has one with both (2), and `detect` has one with `Serialize` (1). Attributes: `state` 21, `setup` 6, `detect` 4. Persistence also explicitly bounds generic values by `Deserialize` and `Serialize`.


## Verification

- Baseline `cargo test --locked`: **118 passed**, zero failed or ignored.
- Final `cargo test --locked --offline`: **121 passed**, zero failed or ignored; all 118 original test names remain and pass.
- Added tests cover raw Muse effort versus mapped CLI effort and empty resume IDs; slot persistence, effort clearing and validation precedence/atomicity; API/upload malformed JSON and HTTP-status response handling.
- `cargo clippy --locked --offline --all-targets --all-features -- -D warnings`: passed without warnings.
- `cargo build --locked --offline --release`: passed.
- `cargo doc --locked --offline --no-deps`: passed without warnings.
- Compared the original and changed debug binaries: identical exit code, stdout, and stderr for no arguments, an unknown flag, version, version with an ignored extra flag, daemon without Slack tokens, detection with absent engines, setup with absent engines, and the offline selftest. Only selftest process IDs in temporary paths were normalized. Both offline selftests ended `SELFTEST_OK`.
- Mock-daemon SIGTERM shutdown: both binaries exited successfully with identical stdout/stderr.
- CLI comparisons forced engine binaries absent and used a local fixture root; they did not use live engines or Slack credentials. Ordinary engine/network tests use local fakes.
- `git diff --check`: passed. The lockfile is unchanged.
- `cargo fmt --check` could not run because `cargo-fmt`/`rustfmt` is not installed for the only installed toolchain. `rustup component list --installed` confirms its absence. No component was installed; existing formatting was retained.

The first offline baseline attempt lacked cached `signal-hook`; a normal locked build fetched the existing lockfile dependencies and passed. All final checks used offline mode. Raw verification logs and comparison artifacts remain locally under `target/measurements/`; they contain test data only.

## Deliberately retained

- All six runtime dependencies: the brief's clarity and behavior requirements outweigh forcing the dependency count down.
- Separate original Muse and shared CLI process runners: output caps, pipe handling, timeouts, and error text differ.
- Engine-specific parsers, command flags, effort mappings, trust handling, and resume rules where formats genuinely differ.
- Different fake-script installation helpers: fixed versus unique executable paths serve different existing test semantics.
- Public compatibility/test helpers, all existing tests, and all selftest checks: removing coverage or observable entrypoints would not be behavior-preserving.
- Regex/TLS/default features, retry behavior, serialization formats, env keys, and CLI surface: no feature pruning or protocol rewrites.

Work is authored and verified, not independently reviewed. The independent review requested by the brief remains a later step. No merge, protected-branch push, release, or deployment was performed.
