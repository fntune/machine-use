# Machine-use

Machine-use lets existing AI agents discover and operate machines through configured connections. A Rust controller owns connections, managed operations, approvals, and durable evidence. Optional Python kernels execute reusable routines with local feedback and no intermediate model decisions.

The controller runs independently of the target and agent client. Small boards need only support their connector's protocol. The supplied connectors cover a deterministic laboratory simulator, upstream MCP services, PiKVM, SSH, and Bluetooth Low Energy. The BLE connector reads its capabilities from the GATT attribute table, so a peripheral needs no configuration entry per characteristic.

**Release status:** software and simulator verification are separate from physical acceptance. The camera and motion run and the PC recovery and dual-boot demonstration remain **NOT RUN** until compatible equipment, limits, credentials, media, and disk requirements are supplied. See [verification](docs/verification.md).

## Start a simulator

Requirements: Rust 1.92 with Cargo. Python execution additionally requires Python 3.12 or later and the packages in the `execution` extra. Use `uv sync --all-extras` for development, examples, and tests.

```sh
cargo build --workspace
cargo run -- init
cargo run -- serve
```

Keep the controller running. From another terminal:

```sh
cargo run -- list
cargo run -- inspect
cargo run -- schema invoke
```

The initial configuration has one simulator and no Python backend. State is stored under `.machine-use`. The controller creates private `agent.token` and `operator.token` files. Do not paste these files into prompts or generated views.

For Python execution, install the environment and configure its interpreter:

```sh
uv sync --all-extras
```

Add this table to `machine-use.toml`, then restart the controller:

```toml
[jupyter]
python = "/absolute/path/to/machine-use/.venv/bin/python"
sdk_path = "/absolute/path/to/machine-use/python"
kernel = "python3"
```

On Windows, use the environment's `.venv/Scripts/python.exe`. `python3` in this table is the Jupyter kernel name. Use an absolute interpreter path so the daemon does not depend on a terminal's active environment.

## Connect an agent

Configure an MCP client to run the stdio bridge:

```json
{
  "command": "/absolute/path/to/machine-use/target/debug/machine-use",
  "args": ["--config", "/absolute/path/to/machine-use/machine-use.toml", "mcp"]
}
```

Start the daemon before the bridge. The bridge reads the configured agent token file and connects to the daemon; closing the bridge does not stop the daemon. Direct MCP clients use the authenticated `/mcp` HTTP endpoint. Configure their bearer token through their private credential settings.

The default MCP interface has four tools: `machine_use_search`, `machine_use_describe`, `machine_use_call`, and `machine_use_image`. Search retrieves small capability summaries. Describe retrieves the schema for a method. Call submits that method to the same service used by the SDK and CLI. Image retrieves an existing image artifact for visual inspection. Set `expose_capabilities = true` to list individual capability tools as well.

Every tool carries the MCP hints for its behavior. A capability tool is read-only when its effect is observe, and destructive when its effect is actuate, destructive, or unknown. Only a property write is idempotent. Its description names the effect and the connector's own capability key, which is device data. The hints describe intent for the client. The controller enforces authorization, and it denies an unknown effect until an operator classifies it.

## Use the SDK or CLI

The Python SDK uses the same controller and retains operation identifiers:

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

Writes without a grant return an operation in `pending_approval`. An operator resumes the same operation:

```sh
cargo run -- approve OPERATION_ID --reason "The declared motion is authorized"
```

`machine-use call request.json` submits any typed request. `machine-use schema METHOD` prints its exact schema. CLI subcommands and the Rust SDK are described in [usage](docs/usage.md). Extension interfaces and another-language connector are described in [extensions](docs/extensions.md).

## Routines, visual feedback, and views

Agents save Python routines with typed inputs, machine bindings, required capability versions, preconditions, completion checks, and calibration references. A tested version can be published and invoked repeatedly in a retained kernel. The simulator examples include image processing, target tracking, coordinated motion and gripping, and measured parameter adjustment.

- [Laboratory routine](examples/routines/laboratory.py)
- [Visual tracking routine](examples/routines/track.py)
- [Generated view bundle](examples/view/index.html)
- [Benchmark and acceptance instructions](docs/verification.md)
- [Runtime, authorization, and failure contract](docs/runtime.md)

Python execution uses the configured OS account's permissions. Policy governs managed operations; it does not restrict code's direct OS or network access. Use the execution interface only with trusted operators and agents.

## Development

```sh
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
cargo build --workspace
uv run ruff check python tests examples
uv run pytest tests examples/acceptance
```

The software tests start actual controllers, private Python kernels, and an upstream MCP connector. CI runs these gates on Linux only. macOS and Windows runners cost more, so neither is in CI; the macOS gates run locally, and nothing currently verifies Windows. A CI workflow is a configuration, not evidence that those remote jobs have passed.

The existing TypeScript starter apps and packages remain in the repository. They are separate from the headless Rust controller and are not required to use it. A bundled agent, maintained installer, appliance image, general-purpose dashboard, and additional execution languages are outside this release.
