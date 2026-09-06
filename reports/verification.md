# Local verification — 2026-09-06

This run uses macOS ARM64, Rust 1.92.0, and Python 3.12.12. The implementation is an uncommitted worktree based on `5f51eed8b325d1023dc86d6eee2786286059e8e2`. [The source manifest](software-verification.json) records the files and hashes for this run.

| Check | Actual result |
| --- | --- |
| `cargo build --workspace` | Passed |
| `cargo fmt --all --check` | Passed |
| `cargo clippy --workspace --all-targets -- -D warnings` | Passed |
| `cargo test --workspace` | 34 passed: 20 controller, 8 connector, 6 MCP interface tests |
| `uv run ruff check python tests examples` | Passed |
| `uv run ruff format --check python tests examples` | 15 files formatted |
| `uv run pytest tests examples/acceptance -vv --junitxml=reports/software-tests.xml` | 15 passed in 29.01 seconds |
| `git diff --check` | Passed |

The Python suite starts actual controllers, a private Jupyter Server, Python kernels, a Python MCP connector, the Rust stdio bridge, and Chromium. It verifies controller restart, retained data without code replay, the kernel limit, live view reconnection, client disconnection, scoped controls, and operation records. The existing TypeScript starter is unchanged and is outside these checks.

Full results: [Rust test output](rust-tests.txt), [Python test report](software-tests.xml).

## Simulated runs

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
| Linux software CI | Configured; not run in this session |
| Windows software CI | Configured; not run in this session |
| Physical Linux ARM64 controller on the Pi | Not run |
| Five-minute physical camera and motion acceptance | [Not run](physical-camera-motion.json) |
| Physical PC recovery and authorized Windows/Linux installation | [Not run](physical-pc-recovery.json) |

Physical acceptance requires the supplied equipment, connections, credentials, calibration, operating limits, media, disk identity, and partition requirements. The reporting tools do not execute controls or perform installation.
