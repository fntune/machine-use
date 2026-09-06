# Extension interfaces

The core uses the `Connector`, `ExecutionBackend`, and `Hook` traits in `mu_core::interface`. It does not have a closed enum of device transports. A native connector can call a vendor library, command-line program, serial controller, TCP service, or intermediate board. The target does not need to implement MCP.

## Native Rust connector

Implement these operations:

| Method | Contract |
| --- | --- |
| `kind` | Stable connector kind string used for inspection. |
| `attach` | Establish the configured connection. The default does no work. |
| `identify` | Report identity information. The default returns no additional identity fields. |
| `discover` | Identity fields, compatibility identifier, and the capabilities currently known. |
| `enumerate` | Wrap discovery with completeness and limitations. Override this method for partial reports; the default marks discovery complete. |
| `enrich` | Add connector knowledge to the discovered report. The default leaves it unchanged. |
| `validate` | Connector-specific absolute constraints, including constraints that depend on several arguments or current state. Reject before dispatch. |
| `execute` | Execute one capability with its operation context; report the established outcome and evidence. |
| `watch` | Publish observations until the supplied cancellation token is cancelled. The default implementation publishes none. |
| `cancel` | Request cancellation only when the capability advertises support. The default returns unsupported. |

The operation context contains the current operation, root operation, machine, deadline, cancellation token, store, and observation publisher. Use it to retain progress and artifacts under the correct operation. A connector must not turn a lost connection after dispatch into successful completion. Return acknowledgement when the protocol confirms receipt but does not verify the effect.

Build a controller with `Controller::open`, supply its execution backend and hooks, then register an `Arc<dyn Connector>` with `Controller::attach(machine_id, connection_id, connector)`. This is the same interface used by supplied connectors. A custom executable can embed the controller and register native connectors without changing the core. The bundled executable's configuration factory lists its supplied kinds; extend that factory in your own executable or use the MCP extension path.

The simulator is the native reference implementation. It enforces an absolute circular workspace, publishes camera and state observations, and implements observable cancellation and stop. Its constraints and outcome behavior are useful examples; they are not limits for physical equipment.

## Enumerating a protocol

The [BLE connector](../crates/machine-use/src/connectors/ble.rs) is the reference for a connector that reads its capabilities from the protocol rather than declaring them in Rust. It maps every GATT characteristic through its property flags: a readable characteristic becomes a property read that observes, a writable one becomes a property write whose effect is unknown, and a characteristic that only notifies becomes an event. The key is `{service}.{characteristic}`, and a write appends `.write` so both capabilities of one characteristic stay distinct.

Two rules carry over to any protocol-enumerating connector. A declared permission is not a declared effect, so an enumerated write stays unknown until an operator classifies it. A transport that confirms nothing returns acknowledgement, not completion: a GATT write without response is acknowledged.

The connector reaches the peripheral through its own `Link` trait, so its tests supply a fake peripheral and run without hardware. Vendor UUIDs keep their number in the key. The Bluetooth SIG assigned number tables are proprietary and grant no license, so this repository copies only the few short names it decodes.

## Hooks

`Hook` provides discovery, connection-change, before-execution, after-result, and policy methods. Default methods leave normal behavior unchanged. Policy can allow, require confirmation, deny, or abstain. A policy hook does not remove input validation or absolute connector constraints. Keep machine-reported text as data and retain its source; do not convert it into trusted instructions.

Hooks run inside the trusted Rust host. They can call its libraries and OS APIs. Use separate processes for failure isolation when a connector or extension cannot meet the host's trust and reliability requirements.

## Connector in another language

[The Python MCP sensor](../examples/mcp_sensor.py) exposes a measurement and a configurable gain through the official Python MCP SDK. [The upstream configuration](../examples/upstream.toml) launches that program. No core code changes are required.

The upstream connector supports exactly one of a child program or a remote MCP URL. It reuses the MCP connection and discovers the upstream tool schemas. Configure effect classifications explicitly. Unclassified upstream tools have unknown effects and cannot perform managed writes. Upstream descriptions and annotations are device data; they are not authorization.

A connector's declared effect and capability kind reach the agent as MCP tool hints and in the tool description. Report the kind that matches the operation: a property write is idempotent, an action is not. Leave the effect unknown when the connector cannot establish it, so the controller denies dispatch until an operator classifies it.

Configure absolute limits as JSON Schema constraints under `limits`. These constraints combine with the upstream schema; approvals cannot exceed them. Configure `verified_tools` only when the upstream tool's documented response establishes completion. Otherwise writes return acknowledgement and require independent verification. Declare `stop`, `emergency_stop`, `cancel`, or `disconnect` only when the corresponding tool has that meaning.

Optional resource feeds map upstream JSON resources to observation topics. Supply the resource URI, topic, interval, and whether changes are critical. Use capture timestamps supplied by the source when available. A receive timestamp does not establish when a camera exposed a frame.

Child MCP programs use the configured OS account and must be trusted. The current Rust MCP SDK does not bound a stdio message before parsing it. The connector's decoded media limit applies after parsing. HTTP connectors have a separate limit for each server event. This stdio limit is a known boundary of the supplied transport.

## Learned definitions

`definition_create` binds a new schema to an existing exact definition. Each argument either selects a JSON pointer from the submitted input or supplies a literal. Store source and test evidence with the definition. `definition_revise` creates a new version. `definition_publish` checks a completed test operation. An agent cannot use a declarative wrapper to bypass the underlying operation's effect classification or limits.

Use a new connector when a protocol requires translation that a declarative binding cannot express. Use a routine when the task requires branching, waiting, image processing, repeated commands, or coordination across machines.

## Routines and execution backends

Python routines use the same managed SDK as interactive sessions. Their exact requirements and declared machine writes bound child operations. Routines can inspect measurements and choose the next permitted action without another model request. They should return a decision request or error when observations are stale, a target disappears, or a condition falls outside the declared contract.

`ExecutionBackend` separates kernel creation, execution, interruption, and closure from the controller. The supplied backend uses private Jupyter kernels. Another language backend can implement this contract later. Kernel interruption is an execution signal; it is not a physical-stop guarantee.

Native Rust or device-resident routines can be added through the same domain contract in a later extension. Do not route a hard real-time motor loop through MCP or a Python kernel. Submit a bounded objective to a suitable local controller and observe its result.
