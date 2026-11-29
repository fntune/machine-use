# Verification and release acceptance

See [the recorded local verification](../reports/verification.md) for the actual macOS checks, simulated runs, and remaining physical acceptance.

Keep three evidence classes separate:

| Class | What it establishes | What it does not establish |
| --- | --- | --- |
| Software | Rust validation, persistence, authentication, MCP, CLI, kernel isolation, routines, and browser behavior against running local services. | Physical wiring, device limits, or real device timing. |
| Simulated | Known laboratory objectives, deterministic faults, images, calibration, tracking routines, and measured controller execution on the simulator. | Physical camera tracking, stopping hardware, or a PC installation. |
| Physical | Recorded runs on the supplied camera/motion rig and independent Pi/PC setup. | Behavior on equipment that was not tested. |

**Physical acceptance is NOT RUN.** Do not convert simulator tests, a five-minute simulator run, or the presence of PiKVM/SSH connectors into physical acceptance. The controller's CI covers Linux only. The macOS gates run locally, and nothing currently verifies Windows. Physical reference acceptance additionally requires Linux ARM64 on the Pi.

## Software gates

From the repository root:

```sh
uv sync --locked --all-extras
uv run --locked playwright install chromium
bash verification/verify.sh
```

The [software gate script](../verification/verify.sh) runs Rust formatting, Clippy, tests and a build, followed by Ruff lint and format checks and the Python suites. Use the script's exit code to judge the run. To collect JUnit, pass a fresh path:

```sh
report_dir=$(mktemp -d) &&
  bash verification/verify.sh "$report_dir/software-tests.xml"
```

If an earlier check fails, pytest does not run and no JUnit report is written. The checked-in XML files under `reports/` are historical evidence, not results of the current run.

On Linux machines without browser system libraries, use `uv run --locked playwright install --with-deps chromium`. The tests create temporary controller configurations and start actual subprocesses. They use a real private Jupyter Server and Python MCP example. The browser test executes the generated view's JavaScript in Chromium. No hardware or external credentials are needed.

The [CI workflow](../.github/workflows/verify.yml) runs the same gates on Linux with no hardware skip gates. macOS and Windows are not in CI, because those runners cost more; run the macOS gates locally and record them. Windows has no CI job, so a Windows result needs its own recorded run. A local macOS pass does not prove the Linux job passed. Record the commit, command, platform, time, and result for each completed gate. Keep compiler or environment failures distinct from product behavior failures.

### Linux container

`verification/linux/` runs the same gates in a Debian container without a Linux host. Build the image from the repository root and mount `reports/` for the JUnit file:

```sh
docker build -f verification/linux/Dockerfile -t machine-use-verification:linux .
docker run --rm -v "$PWD/reports:/reports" machine-use-verification:linux
```

With that mount, the container writes `reports/linux-software-tests.xml`. To keep the archived result untouched, mount a fresh host directory at `/reports` instead. The mounted directory must be writable by the unprivileged container user. The gates run as that user because Jupyter Server exits with status 1 when it runs as root, and the execution backend starts a private Jupyter Server from the daemon under test. `.dockerignore` keeps `target/`, `.venv/`, private state directories, and old reports out of the build context.

## Simulator benchmark

Start the simulator with Python execution enabled. Then run:

```sh
uv run python examples/benchmark.py \
  --endpoint-file .machine-use/endpoint.json \
  --agent-token-file .machine-use/agent.token \
  --operator-token-file .machine-use/operator.token \
  --output reports/benchmark.json
```

The benchmark rejects a selected machine unless all of its connections are available simulators. If several simulator machines exist, provide `--machine UUID`. Supplying the operator token authorizes the benchmark to create short-lived grants for that simulator and the exact benchmark routine. It revokes those grants and closes its kernels after the run.

The fixture tries rates `0`, `2`, `4`, and `6`, then restores the best rate and measures it again. Its known objective is `bubbles = (rate - 4)^2`. Each case performs the same ten managed operations and checks every measurement plus the final objective. The cases are individual SDK calls, a published Python routine with a new kernel, and the same routine with that kernel reused.

The report includes wall time and every root's operation family. Those records contain queue, worker startup, dispatch, verification, persistence, and optional connector network/device timings. Cold means a new kernel within an already running Jupyter Server. Discovery, test/publish, grant setup, and evidence retrieval are excluded from the measured cases and identified separately.

`persistence_ms` measures the final operation checkpoint. It does not measure every SQLite write in the operation. `dispatch_ms` includes the final validation, the dispatch checkpoint, and connector execution. `round_trip_ms` measures the connector's request and response together; it does not separate network time from device response time. These measurements overlap. The report leaves unavailable component measurements as `null`.

The client counts serialized HTTP request and response body bytes at the external SDK boundary. It excludes credentials and headers. Internal routine calls remain in the operation family, but their results do not enter that external boundary individually. The individual case is a Python driver: **actual model requests are zero in every case**. The report does not claim measured model latency or model context savings. Token values use a stated four-bytes-per-token estimate unless a separate calling agent supplies actual counts.

## Live laboratory example

`examples/run_lab.py` prepares the simulator's tracking routine, calibration, and generated view against an existing controller. Use its `--help` for the exact invocation and explicit simulator authorization option. The script rejects physical targets. Its view shows observations, derived images, progress, and errors while the operation runs. Use `machine-use view VIEW_ID` to reopen the same view; opening the HTML file directly does not authenticate it.

The laboratory routine coordinates motion and gripping, acquires an image, and changes a transfer-rate parameter from measured results. The visual routine calculates a target centroid, transforms image coordinates through a saved calibration, commands motion, and records selected raw and derived frames. Tests inject stale frames and target loss and check that the routine requests the declared stop.

## Physical camera and motion acceptance

Copy [camera-motion.json](../examples/acceptance/camera-motion.json) into the run's evidence directory. Before execution, fill and save its operator, declaration time, Pi host, equipment models, connection identifiers, calibration version, trajectory, coordinate frame, tolerance, observation-age limit, absolute limits, and stop mechanism. Declare at least 300 seconds of continuous tracking. Do not choose a tolerance after observing the result.

1. Attach the supplied camera and motion controller through the same native or MCP interfaces used by the simulator. Confirm reported stop behavior and enforce absolute physical limits in the connector and the appropriate local controller.
2. Calibrate image coordinates against independently measured machine coordinates. Retain source frames, measurements, transform, coordinate units, compatible firmware/configuration, and residual error.
3. Test a bounded movement and observe completion. Test a command outside the configured absolute limits and retain evidence that it never reaches the device.
4. Run the declared trajectory for at least five continuous minutes. Retain capture times, frame identities, observed target and tool positions, error values, commands, calibration versions, gaps, and selected raw and derived frames. Measure error from simultaneous observations; command coordinates alone are not an observed tracking result.
5. Exercise target loss and stale observations in separate fault trials. Request supported stop, then observe that motion stops. Also exercise stop while an ordinary write owns the machine. A stop acknowledgement alone does not pass the stop check.
6. Create a live view during the run. Close and reopen it. Retrieve the same operation and verify that controller access remains available.

The operator supplies the physical trajectory source and its repeatable measurement method. Device or independent-controller enforcement is necessary when stopping must survive a controller crash. A Python exception or software callback is not that guarantee.

## Physical PC recovery acceptance

Copy [pc-recovery.json](../examples/acceptance/pc-recovery.json) and complete the declaration. Supply a PC, independently powered/networked Pi, compatible PiKVM capture/input/power/media connections, SSH access when the OS is available, installation media with hashes, exact target-disk identity, partition requirements, and intended server-access checks. Keep credentials in private process configuration or files.

1. Gather OS and hardware diagnostics through the available connections. Save logs, screenshots, and commands as operation evidence.
2. Run the agent-authored reproduction procedure. Observe and record loss of OS access. Check that the Pi controller remains accessible and retains the PC's machine identity and evidence.
3. Use supported recovery controls and capture the visible result. Boot the supplied installation media through PiKVM. Verify the actual boot screen or equivalent evidence.
4. Present the exact disk identifier and partition changes to the user. Record disk-change authorization before dispatching those changes. This is a separate authorization from power, keyboard, or media access.
5. The calling agent performs the authorized Windows and Linux installation. Machine-use supplies controls and records; it does not provide a maintained automatic installer.
6. Boot each installed OS separately. Save evidence of its identity and the selected installation. Restore and verify the requested server access, including the intended Tailscale route if specified.
7. Retrieve the full operation family, authorization, screenshots, diagnostics, media hashes, and boot/access evidence from the independent controller.

## Physical evidence reports

The default declarations contain no results. Generate an explicit NOT RUN report without connecting to any controller:

```sh
uv run python examples/acceptance/report.py \
  --declaration examples/acceptance/camera-motion.json \
  --output reports/physical-camera-motion.json
```

After a physical run, fill a copy of [results.json](../examples/acceptance/results.json). Include all declared checks, passed/failed results, explanatory notes, operation identifiers, artifact identifiers, timestamps, measurements, and the operator's attestation. The collector retrieves existing records only:

```sh
uv run python examples/acceptance/report.py \
  --declaration reports/camera-motion-declaration.json \
  --results reports/camera-motion-results.json \
  --endpoint-file .machine-use/endpoint.json \
  --agent-token-file .machine-use/agent.token \
  --output reports/physical-camera-motion.json
```

The report includes a hash of the declaration, retrieved operation families, and artifact metadata. It rejects incomplete checks and camera measurements that violate the declared duration, tolerance, or age limit. Its successful status is `evidence_complete`, not an assertion that the collector independently observed the hardware. Retain the raw measurement artifacts for review. This tool issues no controls, approves no operations, and performs no installation.
