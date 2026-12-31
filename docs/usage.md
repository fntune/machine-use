# Configuration and use

## Configuration

`machine-use --config PATH COMMAND` selects a TOML configuration. `init` creates a new file and refuses to overwrite one. `serve` starts the independent controller. Its state directory contains SQLite records, artifact files, endpoint information, a lock against concurrent controllers, and private credentials.

| Field | Meaning |
| --- | --- |
| `listen` | Host address and TCP port. The examples use loopback. Port `0` requests an available port. |
| `public_url` | Optional externally reachable HTTP(S) origin for view links and browser Origin checks. Local workers and CLI still use the private endpoint record. |
| `state_dir` | Durable state directory, relative to the configuration file when not absolute. |
| `queue_capacity` | Bound on accepted pending execution. |
| `observation_capacity` | Maximum retained observations per buffered topic. |
| `expose_capabilities` | Whether MCP lists individual capability tools in addition to its small default interface. |
| `jupyter` | Optional private Python execution backend. |
| `machines` | Stable logical machine UUIDs and human-readable names. |
| `connectors` | Connection UUID, machine UUID, connector kind, and protocol-specific settings. |

Copy and edit the [simulator](../examples/simulator.toml), [PC](../examples/pc.toml), [BLE](../examples/ble.toml), or [upstream MCP](../examples/upstream.toml) example. Example paths and addresses are placeholders. The state directory, SDK directory, SSH key and known-hosts files, and PiKVM CA path resolve relative to the configuration file. Interpreter and connector executable paths with multiple path components also resolve there; a single executable name uses the process search path. Upstream child programs start in the configuration directory by default. Absolute paths avoid ambiguity when a service starts from another directory.

A remote connection must use a private network such as the configured Tailscale network or a suitable authenticated TLS endpoint. Machine-use does not configure Tailscale, firewalls, or public certificates. When a reverse proxy serves generated views, set `public_url` to its exact origin. The private endpoint record remains suitable for local CLI and worker connections even when `listen` binds a wildcard address.

The BLE example attaches one Bluetooth Low Energy peripheral. Supply exactly one of `address` or `name`. Linux and Windows report a MAC address; macOS reports a CoreBluetooth identifier that differs on every host, so use the advertised name there. The connector reads the GATT attribute table, so every characteristic becomes a capability without a configuration entry. A writable characteristic starts with an unknown effect and the controller denies it, because the peripheral declares only that a write is permitted, never what the write does. Classify it with `definition_classify` and its evidence first.

macOS stops a process that uses CoreBluetooth when the terminal that started it has no Bluetooth permission. Grant it in System Settings, Privacy and Security, Bluetooth, or the controller stops at attachment. A configuration with no `ble` connector never reaches CoreBluetooth.

The PC example attaches PiKVM and SSH to one logical machine. Keep that UUID through OS replacement. Change the SSH connection's compatibility identifier when its OS contract changes, then refresh discovery and inspect newly versioned definitions. An unavailable SSH connection does not remove the independent PiKVM connection or PC history.

## CLI

| Command | Result |
| --- | --- |
| `init [--state-dir PATH]` | Create a simulator configuration. |
| `serve` | Start the long-lived controller. |
| `mcp` | Start the separate authenticated stdio bridge. |
| `list` | List logical machines. |
| `inspect [MACHINE_ID]` | Retrieve current capability definitions. |
| `schema [METHOD]` | List methods or print one method's complete JSON Schema. |
| `call FILE` | Submit a typed request from JSON. Use `-` for standard input. |
| `approve ID --reason TEXT` | Resume the existing pending operation after validation. |
| `approve ID --deny --reason TEXT` | Deny the pending operation. |
| `audit [--operation ID] [--since SEQUENCE]` | Export append-only events as JSONL. |
| `view ID` | Open an authenticated generated view without printing its access ticket. |

The CLI reads `operator.token` for operator commands and `agent.token` for its MCP bridge. Both files stay in the configured state directory. Logs go to standard error; protocol and scripted results go to standard output.

A read request has this form:

```json
{"method":"machines","params":{}}
```

An invocation uses the exact definition returned by discovery:

```json
{
  "method": "invoke",
  "params": {
    "definition": {"id": "DEFINITION_UUID", "version": 1},
    "input": {},
    "timeout_ms": 30000,
    "completion": []
  }
}
```

Replace placeholders before submission. Invoke returns an operation identifier. Use `wait` or `operation` with that identifier. A timeout while retrieving an operation is not a reason to submit the physical action again.

## Connect an agent

Point any MCP client at the stdio bridge. Use absolute paths, so the bridge does not depend on the directory the client starts it from:

```json
{
  "command": "/absolute/path/to/machine-use/target/debug/machine-use",
  "args": ["--config", "/absolute/path/to/machine-use/machine-use.toml", "mcp"]
}
```

For Claude Code, the same thing as one command, run from the repository root:

```sh
claude mcp add machine-use -- "$PWD/target/debug/machine-use" --config "$PWD/machine-use.toml" mcp
```

Start the controller first. The bridge reads the agent token and connects to it, and closing the bridge leaves the controller running. Clients that speak MCP over HTTP can use the authenticated `/mcp` endpoint instead, with the bearer token kept in their own credential settings.

The agent sees four tools: `machine_use_search`, `machine_use_describe`, `machine_use_call` and `machine_use_image`. Set `expose_capabilities = true` to also list one tool per capability. Each tool carries MCP hints for its behavior, but hints are advice to the client. The controller is what enforces authorization.

When a write is held for approval, an operator resumes the same operation by its identifier:

```sh
machine-use approve OPERATION_ID --reason "The declared motion is authorized"
```

## Python execution setup

Routines and sessions run in a private Jupyter kernel, which needs Python 3.12 or later. Install the extras with [uv](https://docs.astral.sh/uv/):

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

## Python sessions and routines

`session_create` returns a persistent session. `execute` accepts its identifier, code, a timeout, and declared machine writes. The backend supplies `mu`, the Python client, to the kernel. Assign `_mu_result` to return a JSON result. Use `mu.save(name, value)` for data that must survive kernel loss. Closing a client does not close the session; `session_close` does. `jupyter.max_kernels` defaults to eight. Close unused or lost sessions before creating more when the limit is reached.

`routine_save` accepts source with a `run(mu, inputs)` function, input and output schemas, exact required definitions, machine write bindings, preconditions, completion conditions, calibration versions, and evidence. Save a draft, run `routine_test`, and inspect its operation and evidence. `routine_publish` requires a completed test operation for that version. `routine_invoke` runs a published version. Pass the session from a prior routine operation to reuse its kernel. `routine_current` retrieves the selected published version by routine identifier. `routine_rollback` selects a previously published version; it does not modify any existing operation.

Use `operation_family` to retrieve parent and child operations. Within a routine, `mu.record(kind, data)` records an experimental iteration on the current operation. Record the inputs, measured values, chosen action, and derivation artifacts together.

## Python SDK

The `machine-use-client` package in `python/` calls the same service:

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

## Rust SDK

The `machine-use` library provides `machine_use::client::Client`. Domain types and requests come from `mu_core`. The SDK connects to the authenticated MCP service and uses the same typed operation dispatcher as other interfaces.

```rust,ignore
use machine_use::client::Client;
use mu_core::api::Request;
use mu_core::model::Machine;

let token = tokio::fs::read_to_string(".machine-use/agent.token").await?;
let client = Client::connect("http://127.0.0.1:7331/mcp", token.trim().to_owned()).await?;
let machines: Vec<Machine> = client.request(Request::Machines {}).await?;
```

This fragment belongs in an async function that returns a compatible `Result`. The client does not automatically repeat uncertain tool calls. Its `invoke` and `wait` helpers preserve operation identifiers.

## Artifact and view access

Use `artifact_put` for small encoded artifacts and `artifact_get` for metadata. Python's `mu.artifact(id)` retrieves binary bytes without adding those bytes to model context. Store large image, log, and measurement results as artifacts and return identifiers.

When the agent needs to inspect an image, call the MCP tool `machine_use_image` with `{"id":"ARTIFACT_UUID"}`. It returns an existing image artifact as an MCP image content block with metadata and accepts images up to 16 MiB. Capture the image through a machine capability first. Routine image processing can keep binary data outside model context until visual inspection is useful.

A view manifest maps relative file names to existing artifact identifiers, then declares its operation, machines, and controls. The sample bundle requests `../api` with the scoped cookie. It cannot create kernels or issue arbitrary unrelated controls. Closing the page does not cancel its operation.

## Examples

The simulator examples cover image processing, target tracking, coordinated motion and gripping, and measured parameter adjustment.

- [Laboratory routine](../examples/routines/laboratory.py)
- [Visual tracking routine](../examples/routines/track.py)
- [Live tracking run with its generated view](../examples/run_lab.py)
- [Generated view bundle](../examples/view/index.html)
- [Simulator benchmark](../examples/benchmark.py)
