# Local verification — 2026-09-06

Five runs happened on this date.

- 13:50 to 13:55 IST, the first run: macOS ARM64 only, Rust 1.92.0, Python 3.12.12, on the uncommitted worktree based on `5f51eed8b325d1023dc86d6eee2786286059e8e2`. It counted 34 Rust and 15 Python tests and produced the simulated runs below.
- 20:09 IST, the second run: the same macOS host and a Linux container, on commit `0c285b3` plus the Linux verification files and a test timing fix.
- 22:41 IST, the third run: both hosts, on commit `17d9127` plus the MCP tool annotations.
- 23:12 IST, the fourth run: both hosts, on commit `06705e5` plus the Bluetooth Low Energy connector. Every gate passed except the Python suite in the Linux container, which failed two tests. The failure is unresolved and has its own section.
- 23:56 IST, the fifth run: both hosts, on the committed tree at `a4afe84`. Every gate passed. The tables below record this run. [The source manifest](software-verification.json) holds its files and hashes, and records both the fourth run and the fifth.

## Software gates, fifth run

| Host | System | Rust | Python |
| --- | --- | --- | --- |
| macOS | macOS 26.5.2, ARM64 | 1.92.0 | 3.12.12 |
| Linux container | Debian 12 (`rust:1.92.0-bookworm`), aarch64, Docker Desktop on the same Mac, unprivileged user | 1.92.0 | 3.13.14 |

| Check | macOS, 23:56 IST | Linux container, 23:58 IST |
| --- | --- | --- |
| `cargo fmt --all --check` | Passed | Passed |
| `cargo clippy --locked --workspace --all-targets -- -D warnings` | Passed | Passed |
| `cargo test --locked --workspace` | 43 passed: 21 controller, 15 connector, 7 MCP interface tests | 43 passed: 21 controller, 15 connector, 7 MCP interface tests |
| `cargo build --locked --workspace` | Passed | Passed |
| `uv run ruff check python tests examples` | Passed | Passed |
| `uv run ruff format --check python tests examples` | 16 files formatted | 16 files formatted |
| `uv run pytest tests examples/acceptance -vv` | 16 passed in 32.38 seconds | 16 passed in 68.56 seconds |

The Rust count grew from 36 to 43. The Bluetooth Low Energy connector adds seven tests.

The fourth run at 23:12 IST used the same commands and the same commit content. It differed in one
result: the Linux Python suite failed two tests. That failure is described under "Unresolved
intermittent failure in the container" below. A passing fifth run does not close it.

The macOS gates ran as one chained command. The Linux gates ran `verification/linux/verify.sh` inside the image that `verification/linux/Dockerfile` builds; [docs/verification.md](../docs/verification.md) has the build and run commands.

Full results: [Rust test output, macOS](rust-tests.txt), [Python test report, macOS](software-tests.xml),
[Python test report, Linux](linux-software-tests.xml). All three come from the fifth run.

The fourth run's failing output is kept separately, in
[linux-run4-failed.log](linux-run4-failed.log). Its JUnit file is gone. The repeat runs described
below wrote to the same path and replaced it before the fifth run overwrote it again. The log file
holds the failing run's output, and its per-test durations are in the table below.

The Python suite starts actual controllers, a private Jupyter Server, Python kernels, a Python MCP connector, the Rust stdio bridge, and Chromium. It verifies controller restart, retained data without code replay, the kernel limit, live view reconnection, client disconnection, scoped controls, execution context, and operation records. The existing TypeScript starter is unchanged and is outside these checks.

## MCP tool annotations

Every MCP tool now carries its behavior hints. `capability_tools_hint_their_effect_and_name_the_connector_key` in `crates/machine-use/tests/interfaces.rs` attaches the simulator and a fixture connector, lists the tools, and checks the four hints for six capabilities across all five effects. It also checks that each description carries the serialized effect name and the connector's own capability key.

The plan named the MCP Inspector for this check. The Inspector is a browser program, so this session used the stdio bridge instead, which is the path an MCP client uses. `tests/python/test_bridge.py` starts `machine-use mcp` as a child program and asserts the hints of the four default tools through it. The assertion holds both true and false values, so an absent annotation cannot satisfy it.

Two rules were checked by breaking them, to establish that the assertions discriminate. Replacing the idempotent rule with a constant failed the property-write case. Renaming the destructive effect to `destroy` failed the description check, which is what keeps the hand-written effect name equal to the serialized name.

## Bluetooth Low Energy connector

The `ble` connector enumerates a machine's capabilities from the GATT protocol itself. It reads
the services and characteristics the peripheral reports, then maps each characteristic to a
capability by its property flags. A readable characteristic becomes a property read with the
observe effect. A characteristic that only notifies becomes an event. A writable characteristic
becomes a property write with the unknown effect, because the device declares that a write is
permitted and never declares what the write does. The controller denies an unknown effect until
an operator classifies it.

Seven tests in `crates/machine-use/tests/connectors.rs` cover the connector. Six use a fake link
and call the connector directly. They check the property mapping, the decoding of known
characteristics, the identity read from the Device Information Service, the difference between a
write with a response and a write without one, input validation, notification publishing, and
configuration validation. A GATT peripheral cannot be created inside a test process, so the
connector reaches the device through the `Link` trait and the fake supplies that trait.

The seventh test, `ble_writes_reach_the_controller_and_stay_denied_until_classification`, attaches
the connector to an actual controller. It replaces manual acceptance step 5 of the plan, which
required hardware. The test submits a write and asserts the denial names classification. It then
submits a read from the same connection and asserts the read dispatches, so the denial belongs to
the unknown effect and not to the connector. Attaching through the controller also proves the
capability keys are unique, because the refresh path rejects a duplicate key and a direct call to
discover never reaches that check.

The assertion was checked by breaking the rule. Classifying the write as configure inside the
connector made the test fail, and the operation reached the pending approval state instead of
denial. That is the behavior the plan's manual step 6 expects after an operator classifies a
capability. The effect was then restored to unknown.

### Two plan blockers, both resolved

The plan marked two facts as unverified. Both were checked on 2026-09-06.

The Linux build dependency is real. btleplug reaches BlueZ over D-Bus on Linux, and the
`libdbus-sys` crate needs the D-Bus development headers to build. Installing `libdbus-1-dev` and
`pkg-config` fixes it. Inside the container, `pkg-config --modversion dbus-1` reports 1.14.10 and
the workspace builds. The same install step is in the Linux job of the GitHub Actions workflow.
The fallback cargo feature the plan described is not needed and was not added.

The Bluetooth SIG assigned number tables were not vendored, which is a deliberate deviation from
the approved plan. The plan said to copy the service and characteristic tables into the crate and
to check the file license first. The check failed. The repository has no license file, and the
headers of the YAML files state that the document is proprietary to Bluetooth SIG and that
furnishing it grants no license. The connector therefore carries a small built-in name table for
the attributes it decodes, and every other attribute keeps its UUID in the capability key. The
script `scripts/vendor_sig.py`, a named deliverable of the plan, was not written.

## Unresolved intermittent failure in the container

The Linux container's Python suite failed two tests at 23:13 IST. This failure is not explained.
It is recorded here because it is unresolved, not because it is understood.

| Test | Duration | Observed state | Expected state |
| --- | ---: | --- | --- |
| `test_nested_routines_keep_context_and_serialize_internal_writes` | 13.77 s | `paused` | `completed` |
| `test_experiment_coordinates_devices_and_improves_measured_objective` | 20.59 s | `failed` | `completed` |

### What was measured

The container was not uniformly slow. The other twelve tests in that run each finished within one
second of the same test on macOS. The bridge test took 5.16 seconds against 6.28 on macOS, the
restart test 5.80 against 5.45, and the kernel variables test 6.61 against 7.12. Only the two
failing tests were anomalous, at 15 and 14 times their macOS duration. Both stalled until an
operation deadline expired. The nested routine test sets a 10 second deadline on its child
operation, and 13.77 seconds is consistent with that child expiring and the parent then raising.
The experiment test sets a 20 second deadline and stopped at 20.59 seconds.

Twenty-five further runs followed, in this order. Seventeen of them ran the whole suite on this
commit. Two ran part of the suite, and six ran the whole suite on the previous commit.

| Time, IST | Configuration | Runs | Failures | Failing tests |
| --- | --- | ---: | ---: | --- |
| 23:16 | the three routine tests alone | 1 | 0 | none |
| 23:20 | the three routine tests alone, limited to half a processor | 1 | 0 | none |
| 23:24 | the whole suite, no bind mount | 1 | 0 | none |
| 23:29 to 23:34 | the whole suite, no bind mount | 6 | 0 | none |
| 23:35 to 23:39 | the whole suite, reports directory bind mounted | 4 | 2 | `test_calibrated_tracking_processing_target_loss_and_stale_frames`; `test_kernel_variables_saved_data_and_worker_failure` |
| 23:42 to 23:47 | the whole suite at the previous commit `06705e5`, bind mounted | 6 | 0 | none |
| 23:48 to 23:54 | the whole suite, bind mounted, same directory as the previous commit | 6 | 0 | none |

### What this establishes

Three failures happened, at 23:13 and inside the 23:35 to 23:39 window. A different test failed each
time. Every failure left an operation in `paused`, `failed`, or `unknown` instead of `completed`, and
every one of them ran Python in a kernel. The failure is therefore not tied to one test. It reaches
whichever operation is running when it happens.

Counting whole-suite runs on this commit, seventeen ran and three failed. The three failures fell
inside a 26 minute window, and the ten such runs after 23:41 all passed.

The bind mount is not the cause. It looked like one after the 23:35 window, and the two runs that
followed removed that reading. The previous commit passed six times with the mount, and this commit
then passed six more times with the same mount and the same directory, at 38 to 43 seconds against
the previous commit's 37 to 48 seconds. The two commits behave the same.

Restricting the processor to one half did not reproduce the failure either, so a shortage of
processor time is not the cause on its own. Neither is elapsed time. The fifth run's container took
68.56 seconds for the same suite and passed all 16 tests, against 68.44 seconds for the failing
run.

The Bluetooth Low Energy connector is not involved. Its connector is constructed only through the
`ble` configuration kind, no test configuration names that kind, and the previous commit shows the
same behavior in the controlled comparison above.

### Not done

The condition that produced the three failures is not identified. Every experiment that tried to
force it failed to do so. Finding the cause needs the controller's own event records from a failing
run, and the runs above did not retain them. Until then, a Linux container run of the Python suite
can fail without a change to the product, and a single passing run does not prove the failure is
gone.

### Cause, identified on 2026-10-11

The stall is a lost wake-up in ipykernel 7.0 to 7.3,
[ipython/ipykernel#1554](https://github.com/ipython/ipykernel/issues/1554). The kernel reads shell
requests through a `ZMQStream` but sent each shell reply with a raw send on the same ROUTER socket.
That send consumes the socket's edge-triggered read signal, so a request that arrives during it stays
unread until another connection reaches the kernel. ipykernel 7.4.0 sends replies through the stream
([#1529](https://github.com/ipython/ipykernel/pull/1529)). The `execution` extra now requires it.

The controller opens a new kernel websocket for each execution. Jupyter Server checks every new
websocket with a `kernel_info_request` on a temporary shell channel and on the control channel, and
closes the shell channel as soon as the control reply arrives. The kernel's shell reply then goes to
a closed peer while the controller's `execute_request` arrives. Processor contention makes that
ordering common. The request never runs. At the deadline the controller interrupts an idle kernel,
and the operation ends `unknown` with `kernel did not settle after interruption`. An unresolved
routine keeps machine write ownership, so the next routine fails with `machine write ownership` at
its own deadline. The 23:13 failure fits this: the nested test's child stalled for its 10 second
deadline plus the 3 second interrupt grace, and the experiment test then waited out its 20 second
deadline for ownership.

A script that opens one websocket per `execute_request` against a private Jupyter Server, without the
controller, lost 12 of 70 requests with ipykernel 7.3.0 under processor load on macOS and none of 60
with 7.4.0. The kernel's debug log showed each lost request run only when the next websocket
connected.

## Linux container history

This list covers how the container harness itself reached a passing state on 2026-09-06. It
does not cover the failure at 23:13 IST, which is a product path and has its own section
above. The harness passed on the fourth attempt. Each earlier attempt failed for one cause.

1. 19:02 IST, as root. Rust: 35 passed. Python: 4 passed, 12 errors. Every test that starts the daemon failed at fixture setup with `private Jupyter Server exited with exit status: 1`. Jupyter Server prints `Running as root is not recommended. Use --allow-root to bypass.` and exits. Fix: the Dockerfile runs the gates as an unprivileged user, the same as a CI runner. Product code is unchanged.
2. 19:42 IST, as the unprivileged user. Rust: `rediscovery_restarts_failed_observation_streams_without_duplicate_watchers` failed with `deadline has elapsed` at its 2 second bound. The other 34 tests passed. The Python gates did not run.
3. 19:44 IST, same image. Rust: `cancellation_and_expired_deadlines_after_hooks_do_not_reach_the_connector` did not finish in 20 minutes and was stopped. Its SQLite state showed the second operation queued with a 30 millisecond deadline and failed with `deadline exceeded: before dispatch`, with `persistence_ms` of 46 for one store write. The controller expired the operation before the `before` hook ran, and the test waited for the hook without a bound. The process used no CPU while it waited.
4. 20:09 IST, with the test fix. All gates passed. The 22:43 IST run also passed every gate.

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
| Linux software gates in a local container | Passed on 2026-09-06 in the fifth run. The Python suite failed once before that. The cause, an ipykernel defect fixed in 7.4.0, is described in the unresolved failure section. |
| Linux software CI (GitHub Actions) | Configured; not run in this session |
| macOS software CI | Not configured, on purpose. Those runners cost more, so the macOS gates run locally and appear in the tables above. |
| Windows software CI | Not configured, on purpose. Those runners cost more, and no local Windows run is recorded. |
| Physical Linux ARM64 controller on the Pi | Not run |
| Five-minute physical camera and motion acceptance | [Not run](physical-camera-motion.json) |
| Physical PC recovery and authorized Windows/Linux installation | [Not run](physical-pc-recovery.json) |

Physical acceptance requires the supplied equipment, connections, credentials, calibration, operating limits, media, disk identity, and partition requirements. The reporting tools do not execute controls or perform installation.
