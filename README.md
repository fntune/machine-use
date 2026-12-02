# Machine-use

**Let your agent operate real machines, with every write waiting for your approval.**

Give an agent an SSH shell or a raw device MCP server and it gets every command, with no limits and no record. Machine-use puts a controller, written in Rust, in between: your agent sees what a PC, board or Bluetooth device can do. Observations run at once, writes wait for you, and every action lands in a durable record with its evidence.

[Quick start](#quick-start) · [How it works](#how-it-works) · [Docs](docs/usage.md) · [Verification report](reports/verification.md)

[![CI](https://github.com/fntune/machine-use/actions/workflows/verify.yml/badge.svg)](https://github.com/fntune/machine-use/actions/workflows/verify.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)
[![Written in Rust](https://img.shields.io/badge/written%20in-Rust-orange.svg?logo=rust)](rust-toolchain.toml)

![The live view of a running operation: a camera frame from the simulated laboratory, the latest observation record, and the operation's progress events](reports/live-view.png)

*A simulated tracking run in its live view: the camera frame and its red target on the left, the operation's progress events on the right. This is the built-in simulator, not hardware; the run completed 59 tracking frames in 8.1 seconds ([verification report](reports/verification.md)).*

## Quick start

The built-in simulated lab needs no hardware. You need Rust 1.92, which `rust-toolchain.toml` pins. On Debian or Ubuntu, first install the D-Bus headers that the Bluetooth connector links against: `sudo apt-get install libdbus-1-dev pkg-config`.

```sh
git clone https://github.com/fntune/machine-use && cd machine-use
cargo build --workspace              # the controller, CLI and MCP bridge in one binary
./target/debug/machine-use init      # writes machine-use.toml with one simulated lab
./target/debug/machine-use serve     # starts the controller on 127.0.0.1:7331
```

**Verify**, from a second terminal: `./target/debug/machine-use list` prints one machine named `simulated-lab`.

Now hand it to your agent. For Claude Code, from the repository root:

```sh
claude mcp add machine-use -- "$PWD/target/debug/machine-use" --config "$PWD/machine-use.toml" mcp
```

Ask it to take a snapshot of the simulated lab, then to move the stage to x 20, y 10. The snapshot runs at once. The move comes back as `pending_approval`, and nothing moves until you release it:

```sh
./target/debug/machine-use inspect     # every capability, with its effect class and limits
echo '{"method":"approvals","params":{}}' | ./target/debug/machine-use call -   # pending ones show "approved": null
./target/debug/machine-use approve OPERATION_ID --reason "Inside the workspace"  # dispatch that one operation
./target/debug/machine-use audit       # every event so far, as JSONL
```

Other MCP clients, the HTTP endpoint and Python execution are in [configuration and use](docs/usage.md).

## Why machine-use

- **Approvals where they matter.** Every capability declares its effect: `observe`, `configure`, `actuate`, `destructive` or `unknown`. Reads run straight away. Writes without a grant wait as `pending_approval` until an operator approves that exact operation. An unknown effect is denied until someone classifies it.
- **Hard limits.** Absolute limits are JSON Schema ranges and connector checks that an approval cannot exceed. The simulator rejects any move outside its 100 mm workspace, approved or not.
- **Evidence, not just logs.** Operations, observations, images and artifacts land in SQLite records and files, keyed by stable operation ids. You can show what an agent did and what the machine reported.
- **Small agent surface.** The MCP interface is four tools (search, describe, call, image), so an agent pulls only the schemas it needs.
- **Machines keep their identity.** A logical machine keeps its id across connections and OS reinstalls. Losing SSH during a reinstall does not drop the PiKVM connection to the same PC.
- **Repeatable routines.** An agent can save a tested Python routine with typed inputs, preconditions and completion checks, then run it again with no model in the loop.

## Works with

**Agents:** any MCP client, over the stdio bridge (`machine-use mcp`) or the authenticated HTTP `/mcp` endpoint. Scripts use the [Python SDK](docs/usage.md#python-sdk), the [Rust SDK](docs/usage.md#rust-sdk) or the CLI.

**Machines:**

| Connector | Use it for |
| --- | --- |
| Simulator | A deterministic laboratory with motion, a camera and injected faults, for development and tests |
| PiKVM | Keyboard, video and power control of a PC, below the OS |
| SSH | Commands and files on a running host |
| Bluetooth Low Energy | Any peripheral. Capabilities come from its GATT table, with no config entry per characteristic |
| Upstream MCP | An existing MCP service or program, put behind the same approvals, limits and evidence |

Example configs: [simulator](examples/simulator.toml), [PC over PiKVM and SSH](examples/pc.toml), [BLE peripheral](examples/ble.toml), [upstream MCP service](examples/upstream.toml). Connectors can also be written in another language; see [extensions](docs/extensions.md).

## How it works

The controller is one long-running process, separate from both the agent and the machine. An agent discovers capability definitions and submits an operation. The controller validates the input against the schema and limits, checks for a grant or holds the operation for approval, takes write ownership of the machine, dispatches through the connector, and records progress and outcome. If the agent disconnects, its operations keep running, and it can pick one up again by its id.

```text
agent ──MCP──▶ machine-use controller ──connector──▶ PiKVM · SSH · BLE · upstream MCP · simulator
               validate · approve · own · dispatch · record
                         │
                   SQLite + artifact files
```

A small board only has to speak its connector's protocol. The [runtime contract](docs/runtime.md) covers operation states, grants, ownership and stop semantics.

## Benchmark

On the simulator, the same ten managed operations took **20 HTTP requests and 17,646 bytes** of JSON as individual SDK calls, and **2 requests and 2,518 bytes** as one saved routine. The routine was slower on this local fixture: 291 ms with a new kernel and 39 ms with a reused one, against 22 ms for individual calls. No model took part, so these are request and byte counts, not measured tokens. Recorded on macOS ARM64 on 2026-09-06; see the [method and rerun command](docs/verification.md#simulator-benchmark) and the [raw results](reports/benchmark.json).

## Status and limits

Machine-use is at **0.1 and verified on the simulator only**. The Rust, Python, MCP, CLI, kernel and browser tests passed on macOS and in a Linux container, recorded in [the verification report](reports/verification.md). CI runs the same checks on Linux. Windows is not verified. There is no tagged release yet; the release workflow builds a Linux x86_64 binary when a version is tagged.

- **No physical acceptance yet.** The camera and motion run and the PC recovery demonstration stay NOT RUN until the equipment is available. Simulator results are never counted as hardware results. [Verification](docs/verification.md) explains the evidence classes.
- **Python execution is not a sandbox.** It is off until you configure it. Once on, code sent to it is not held for approval and runs with the OS account's own permissions. Policy governs managed operations, not what that code reaches directly, so enable it only for trusted operators and agents.
- **Stops need help from the device.** An SSH process exit or a dropped Bluetooth link does not prove motion stopped. A stop that must survive a controller failure belongs in the device or a local controller.
- **Not in this release:** a bundled agent, an installer, an appliance image, a general-purpose dashboard, and execution languages other than Python.

## Privacy and safety

The controller listens on loopback by default and talks only to the machines you configure. It sends no telemetry. State lives under `.machine-use`, including private `agent.token` and `operator.token` files. The agent token cannot approve anything, and neither token belongs in a prompt or a generated view. To reach a controller remotely, put it on a private network or behind an authenticated TLS endpoint; machine-use does not set either up.

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md) for setup and the checks CI runs, and [SECURITY.md](SECURITY.md) to report a vulnerability privately.

## License

MIT. See [LICENSE](LICENSE).
