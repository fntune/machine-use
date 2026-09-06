# Local verification — 2026-09-06

Three runs happened on this date.

- 13:50 to 13:55 IST, the first run: macOS ARM64 only, Rust 1.92.0, Python 3.12.12, on the uncommitted worktree based on `5f51eed8b325d1023dc86d6eee2786286059e8e2`. It counted 34 Rust and 15 Python tests and produced the simulated runs below.
- 20:09 IST, the second run: the same macOS host and a Linux container, on commit `0c285b3` plus the Linux verification files and a test timing fix.
- 22:41 IST, the third run: both hosts, on commit `17d9127` plus the MCP tool annotations. This is the run the tables below record. [The source manifest](software-verification.json) holds its files and hashes.

## Software gates, third run

| Host | System | Rust | Python |
| --- | --- | --- | --- |
| macOS | macOS 26.5.2, ARM64 | 1.92.0 | 3.12.12 |
| Linux container | Debian 12 (`rust:1.92.0-bookworm`), aarch64, Docker Desktop on the same Mac, unprivileged user | 1.92.0 | 3.13.14 |

| Check | macOS, 22:41 IST | Linux container, 22:43 IST |
| --- | --- | --- |
| `cargo fmt --all --check` | Passed | Passed |
| `cargo clippy --locked --workspace --all-targets -- -D warnings` | Passed | Passed |
| `cargo test --locked --workspace` | 36 passed: 21 controller, 8 connector, 7 MCP interface tests | 36 passed: 21 controller, 8 connector, 7 MCP interface tests |
| `cargo build --locked --workspace` | Passed | Passed |
| `uv run ruff check python tests examples` | Passed | Passed |
| `uv run ruff format --check python tests examples` | 16 files formatted | 16 files formatted |
| `uv run pytest tests examples/acceptance -vv` | 16 passed in 34.15 seconds | 16 passed in 46.54 seconds |

The second run counted 35 Rust tests on both hosts. The third adds one MCP interface test for the tool annotations.

The macOS gates ran as one chained command. The Linux gates ran `verification/linux/verify.sh` inside the image that `verification/linux/Dockerfile` builds; [docs/verification.md](../docs/verification.md) has the build and run commands.

Full results: [Rust test output, macOS](rust-tests.txt), [Python test report, macOS](software-tests.xml), [Python test report, Linux](linux-software-tests.xml).

The Python suite starts actual controllers, a private Jupyter Server, Python kernels, a Python MCP connector, the Rust stdio bridge, and Chromium. It verifies controller restart, retained data without code replay, the kernel limit, live view reconnection, client disconnection, scoped controls, execution context, and operation records. The existing TypeScript starter is unchanged and is outside these checks.

## MCP tool annotations

Every MCP tool now carries its behavior hints. `capability_tools_hint_their_effect_and_name_the_connector_key` in `crates/machine-use/tests/interfaces.rs` attaches the simulator and a fixture connector, lists the tools, and checks the four hints for six capabilities across all five effects. It also checks that each description carries the serialized effect name and the connector's own capability key.

The plan named the MCP Inspector for this check. The Inspector is a browser program, so this session used the stdio bridge instead, which is the path an MCP client uses. `tests/python/test_bridge.py` starts `machine-use mcp` as a child program and asserts the hints of the four default tools through it. The assertion holds both true and false values, so an absent annotation cannot satisfy it.

Two rules were checked by breaking them, to establish that the assertions discriminate. Replacing the idempotent rule with a constant failed the property-write case. Renaming the destructive effect to `destroy` failed the description check, which is what keeps the hand-written effect name equal to the serialized name.

## Linux container history

The container run passed on the fourth attempt. Each earlier attempt failed for one cause.

1. 19:02 IST, as root. Rust: 35 passed. Python: 4 passed, 12 errors. Every test that starts the daemon failed at fixture setup with `private Jupyter Server exited with exit status: 1`. Jupyter Server prints `Running as root is not recommended. Use --allow-root to bypass.` and exits. Fix: the Dockerfile runs the gates as an unprivileged user, the same as a CI runner. Product code is unchanged.
2. 19:42 IST, as the unprivileged user. Rust: `rediscovery_restarts_failed_observation_streams_without_duplicate_watchers` failed with `deadline has elapsed` at its 2 second bound. The other 34 tests passed. The Python gates did not run.
3. 19:44 IST, same image. Rust: `cancellation_and_expired_deadlines_after_hooks_do_not_reach_the_connector` did not finish in 20 minutes and was stopped. Its SQLite state showed the second operation queued with a 30 millisecond deadline and failed with `deadline exceeded: before dispatch`, with `persistence_ms` of 46 for one store write. The controller expired the operation before the `before` hook ran, and the test waited for the hook without a bound. The process used no CPU while it waited.
4. 20:09 IST, with the test fix. All gates passed (table above).

Cause of attempts 2 and 3: one SQLite commit took about 50 milliseconds in the container (WAL journal, one fsync per commit, on the Docker Desktop virtual disk, with 21 tests writing in parallel). The tests assumed fast commits. The fix is in the test file only: every wait on background work uses the 30 second bound `WAIT_BOUND`; the cancellation test holds the hook until the `cancellation_requested` event is recorded and, for the deadline case, until the operation's own deadline has passed, instead of sleeping 10 and 50 milliseconds; the result-hook test waits for the `result_hook_failed` event instead of sleeping 20 milliseconds. The controller suite takes 1.2 seconds on macOS after the fix, against 0.6 seconds before, because the deadline case now holds the hook for about one second.

## Simulated runs, first run

The [live demonstration](live-demo.json) completes 59 tracking frames in 8.108 seconds. [The screenshot](live-view.png) shows the authenticated view while the operation runs. This is a simulator run. Its error values describe the target error before each motion command; they do not establish physical tracking accuracy.

The [benchmark](benchmark.json) uses the same ten managed operations and completion checks in each case:

| Case | Wall time | External HTTP requests | External JSON body bytes |
| --- | ---: | ---: | ---: |
| Individual SDK calls | 22.19 ms | 20 | 17,646 |
| Routine with a new kernel | 290.95 ms | 2 | 2,518 |
| Routine with the retained kernel | 39.17 ms | 2 | 2,585 |

All cases reach the known fixture objective of zero bubbles. The routine reduces external requests and JSON body bytes. It is slower than individual SDK calls on this local fixture. No model participates: actual model requests are zero, model context bytes are unavailable, and token counts are estimates. Cold time includes kernel creation within an already running Jupyter Server. Persistence time measures the final operation checkpoint; connector round-trip time does not separate network and device time.

The temporary demo controllers are stopped. The demonstration sessions are closed, and temporary grants are revoked. Operation records and artifacts remain in the private local state directory for retrieval.

## Remaining verification

| Requirement | Status |
| --- | --- |
| Linux software gates in a local container | Passed on 2026-09-06 (table above) |
| Linux software CI (GitHub Actions) | Configured; not run in this session |
| Windows software CI | Configured; not run in this session |
| Physical Linux ARM64 controller on the Pi | Not run |
| Five-minute physical camera and motion acceptance | [Not run](physical-camera-motion.json) |
| Physical PC recovery and authorized Windows/Linux installation | [Not run](physical-pc-recovery.json) |

Physical acceptance requires the supplied equipment, connections, credentials, calibration, operating limits, media, disk identity, and partition requirements. The reporting tools do not execute controls or perform installation.
