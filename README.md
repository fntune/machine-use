# Machine-use

> Let AI agents operate real machines, safely. One controller for boards, PCs, SSH hosts and Bluetooth devices, with approvals and a durable record of every action.

Agents are good at deciding what to do. They are a bad place to keep the rules about what a machine may do. Machine-use puts a controller between the two: your existing agent finds machines, reads what each one can do, and asks the controller to act. The controller checks the request, holds anything risky for an operator to approve, runs it, and keeps the evidence.

It works with any agent that speaks MCP, and with a Python SDK and a CLI for everything else. The controller runs on its own, apart from both the agent and the machine, so a small board only has to speak its connector's protocol.

![The live view of a running operation: a camera frame from the simulated laboratory, the latest observation record, and the operation's progress events](reports/live-view.png)

*A simulated tracking run in its authenticated live view, recorded in [the verification report](reports/verification.md). This is the simulator, not hardware; see [Release status](#release-status).*

```sh
cargo run -- init     # a simulator config, ready to go
cargo run -- serve    # start the controller
cargo run -- list     # from another terminal: see the machines
```

## Why machine-use

- **Approvals where they matter.** Every capability declares its effect: observe, actuate, destructive, or unknown. Reads run straight away. Writes without a grant wait as `pending_approval` until an operator approves that exact operation, and an unknown effect is denied until someone classifies it.
- **Hard limits.** Absolute limits are JSON Schema constraints that approvals cannot exceed.
- **Evidence, not just logs.** Operations, observations, images and artifacts land in durable SQLite records and files, keyed by stable operation ids, so you can show what an agent did and what the machine reported.
- **Bring your own agent.** The MCP interface is four small tools (search, describe, call, image), so an agent pulls only the schemas it needs. The SDK and CLI call the same service.
- **Machines keep their identity.** A logical machine keeps its id across connections and OS reinstalls. Losing one connection, such as SSH during a reinstall, does not remove another, such as PiKVM.
- **Repeatable routines.** Agents save tested Python routines with typed inputs, preconditions and completion checks, then run them again with no model in the loop.

## What it connects to

| Connector | Use it for |
| --- | --- |
| Simulator | A deterministic laboratory with motion, a camera and injected faults, for development and tests |
| PiKVM | Keyboard, video and power control of a PC, below the OS |
| SSH | Commands and files on a running host |
| Bluetooth Low Energy | Any peripheral. Capabilities come from its GATT table, with no config entry per characteristic |
| Upstream MCP | An existing MCP service or program, put behind the same approvals, limits and evidence |

Connectors can also be written in another language. See [extensions](docs/extensions.md).

## Quick start

You need Rust 1.92, which `rust-toolchain.toml` pins. On Linux, the Bluetooth connector also needs the D-Bus headers: `sudo apt-get install libdbus-1-dev pkg-config` on Debian or Ubuntu.

```sh
git clone https://github.com/fntune/machine-use
cd machine-use
cargo build --workspace
cargo run -- init
cargo run -- serve
```

Leave the controller running and, from another terminal:

```sh
cargo run -- list             # logical machines
cargo run -- inspect          # their capability definitions
cargo run -- schema invoke    # the exact JSON Schema for a method
```

`init` writes a configuration with one simulated machine. State lives under `.machine-use`, including private `agent.token` and `operator.token` files. Keep those tokens out of prompts and generated views.

### Add Python execution

Routines run in a private Jupyter kernel, which needs Python 3.12 or later:

```sh
uv sync --all-extras
```

Then add this table to `machine-use.toml` and restart the controller:

```toml
[jupyter]
python = "/absolute/path/to/machine-use/.venv/bin/python"
sdk_path = "/absolute/path/to/machine-use/python"
kernel = "python3"
```

On Windows, point `python` at `.venv/Scripts/python.exe`. `python3` here is the Jupyter kernel name. Use absolute paths so the controller does not depend on the shell it was started from.

## Connect an agent

Point any MCP client at the stdio bridge:

```json
{
  "command": "/absolute/path/to/machine-use/target/debug/machine-use",
  "args": ["--config", "/absolute/path/to/machine-use/machine-use.toml", "mcp"]
}
```

Start the controller first. The bridge reads the agent token and connects to it, and closing the bridge leaves the controller running. Clients that speak MCP over HTTP can use the authenticated `/mcp` endpoint instead, with the bearer token kept in their own credential settings.

The agent sees four tools: `machine_use_search`, `machine_use_describe`, `machine_use_call` and `machine_use_image`. Set `expose_capabilities = true` to also list one tool per capability. Each tool carries MCP hints for its behavior, but hints are advice to the client. The controller is what enforces authorization.

## Use the SDK or CLI

```python
from pathlib import Path

from machine_use.client import Client

token = Path(".machine-use/agent.token").read_text(encoding="utf-8")
with Client("http://127.0.0.1:7331", token) as mu:
    machines = mu.request("machines")
    machine = machines[0]["id"]
    state = mu.find(machine, "state")
    result = mu.call(state, {})
```

When a write is held for approval, an operator resumes the same operation:

```sh
cargo run -- approve OPERATION_ID --reason "The declared motion is authorized"
```

`machine-use call request.json` submits any typed request. The full CLI and the Rust SDK are in [usage](docs/usage.md).

## Routines, visual feedback and views

The simulator examples cover image processing, target tracking, coordinated motion and gripping, and measured parameter adjustment.

- [Laboratory routine](examples/routines/laboratory.py)
- [Visual tracking routine](examples/routines/track.py)
- [Generated view bundle](examples/view/index.html)
- Example configs for a [PC over PiKVM and SSH](examples/pc.toml), a [BLE peripheral](examples/ble.toml) and an [upstream MCP service](examples/upstream.toml)

Python execution runs with the OS account's own permissions. Policy governs managed operations, not what code can reach directly on the OS or network, so give the execution interface only to trusted operators and agents.

## Release status

Machine-use is at 0.1. The software gates (Rust, Python, MCP, CLI, kernels and a browser test against live local services) and the simulator runs pass, and are recorded in [the verification report](reports/verification.md).

**Physical acceptance has not been run.** The camera and motion run and the PC recovery and dual-boot demonstration stay NOT RUN until compatible equipment, limits, credentials, media and disks are available. Simulator results are never counted as hardware results. [Verification](docs/verification.md) explains the three evidence classes and what each one proves.

Not in this release: a bundled agent, an installer, an appliance image, a general-purpose dashboard, and execution languages other than Python.

## Documentation

- [Configuration and use](docs/usage.md)
- [Runtime, authorization and failure contract](docs/runtime.md)
- [Extensions and other-language connectors](docs/extensions.md)
- [Verification and release acceptance](docs/verification.md)

## Development

```sh
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
cargo build --workspace
uv run ruff check python tests examples
uv run pytest tests examples/acceptance
```

The tests start real controllers, private Python kernels and an upstream MCP connector. CI runs them on Linux. The macOS gates run locally, and Windows is not verified yet.

See [CONTRIBUTING.md](CONTRIBUTING.md) for how to propose a change, and [SECURITY.md](SECURITY.md) to report a vulnerability.

## License

MIT. See [LICENSE](LICENSE).
