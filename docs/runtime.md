# Runtime and operation contract

Machine-use runs on an OS host that remains available when a target fails. A Raspberry Pi can host the controller and use PiKVM and SSH connections to one PC. An Arduino needs only the protocol that its connector supports. It does not need Rust, Python, MCP, or a model.

## Components

| Component | Responsibility |
| --- | --- |
| `mu-core` | Domain types, schema validation, durable operations, policy, ownership, observations, calibration, and extension interfaces. It does not depend on MCP. |
| `machine-use` | HTTP service, MCP service and bridge, Rust SDK, CLI, Jupyter backend, and supplied connectors. |
| `machine-use-client` | Python SDK used by external scripts and private kernels. |
| SQLite and artifact directory | Records and append-only events; large outputs stored as files with identifiers and hashes. |

The CLI, Rust SDK, MCP tools, Python SDK, and worker SDK use the same service. Closing a client, a stdio bridge, or a view does not stop the controller. An agent can reconnect and retrieve an operation by its identifier.

## Identity and discovery

Configuration assigns UUIDs to logical machines and connections. Keep the machine UUID when an address, firmware version, operating system, or connector changes. Two connectors attached to the same PC share its machine UUID and write ownership.

No scanner runs by default. Configure a connector and its target explicitly. `discover` retrieves its identity, compatibility identifier, and current capability report. Native extensions can supply partial reports and add protocol-specific inspection. An agent can inspect those reports and documentation, bind a new declarative definition to a supported operation, test it, and publish it with evidence. The controller does not ask a model to infer operations itself.

Read and write definitions are separate. Effects are `observe`, `configure`, `actuate`, `destructive`, or `unknown`. Schema ranges and connector constraints define absolute limits. A range does not establish that a write is harmless. Unknown effects require operator classification before managed execution.

A definition uses an `{id, version}` reference. Definitions, routines, and calibrations retain their source and evidence. A revision creates a new version. Running operations keep the versions with which they start. Publishing or approving a definition does not remove its original provenance.

## Operation states

| State | Meaning and next action |
| --- | --- |
| `pending_approval` | The operation exists but has no sufficient grant. Approve or deny this operation. |
| `queued` | The controller accepts the operation and has not dispatched it. |
| `running` | Execution is in progress. Inspect progress or request supported cancellation. |
| `acknowledged` | The connector reports command acceptance. The requested effect is not yet verified. |
| `completed` | The connector observes its documented completion, and declared completion checks pass. |
| `failed` | The operation fails with an established outcome. Read its error and evidence. |
| `unknown` | An action might have reached the target, but its outcome is not established. Do not repeat it automatically. |
| `paused` | Execution needs a decision or has unresolved child operations. Inspect the operation family. |
| `cancelled` | Cancellation completes according to the connector or execution backend contract. |

Use `operation_verify` to establish completion from fresh observations. A completion condition identifies a machine, topic, JSON pointer, comparison, value, observation age limit, and optional lower timestamp bound. A check against a stale value does not establish that a new command completed. Use `resolve` only after an operator gathers evidence for an unresolved outcome. It records the evidence and the explicit result; it does not repeat the action.

Operations store caller identity, root and parent identifiers, authorization, pinned definitions, inputs, dispatch time, progress, result, evidence, and timing fields. `operation_family` retrieves nested operations under the same root. The event history preserves the sequence of changes; `audit` exports JSONL.

## Authorization and ownership

Observations are permitted by default. Managed writes require approval or a grant. Grants identify an actor, exact routine or definition versions, machines, an input schema, and an expiry time. A grant for one routine version does not authorize a revised version. Absolute limits and connector constraints apply after approval as well as before it.

Pending approval belongs to the existing operation. Approval resumes that identifier and rechecks compatibility, limits, and authorization before dispatch. Operator access is required to issue grants, classify effects, approve writes, or resolve uncertain outcomes.

The controller acquires declared machine write ownership in stable order. Writes through different connectors to one machine conflict. Reads do not acquire or refresh write ownership. A routine declares its machine write set and required capability versions. Child calls retain its root context and cannot expand those managed permissions. Unresolved dispatched writes retain ownership until their effects are reconciled. A restart never repeats them automatically.

Stop, emergency stop, cancellation, and disconnect are distinct capabilities. A connector exposes only supported meanings. Authorized stop operations receive priority over ordinary writes. An SSH process exit, kernel interrupt, or disconnected BLE link does not by itself prove that physical motion stops. A device or independent local controller must implement any stop that must survive controller failure.

## Execution and retained data

The optional Jupyter backend starts a private Jupyter Server on loopback with a generated token. Each execution session has a separate Python kernel. Variables remain while the kernel runs. Code history, operation history, saved definitions, artifacts, and data explicitly stored with `mu.save` survive kernel failure. A replacement kernel does not replay code to reconstruct variables.

Python code runs with the configured OS account's permissions. It can use that account's files and network directly. Managed-operation policy is not a sandbox for Python code or native extensions. Use execution access only for trusted operators and agents. The controller passes worker credentials through private process configuration; bundles and routine source do not need credentials.

## Observations and images

Observations carry capture and receive timestamps, sequence numbers, frame identities, and calibration references when available. Each topic has a bounded buffer. Incremental reads return a cursor and an explicit gap flag when the requested interval is no longer available. Critical transitions are also retained in the event history. Use condition waits instead of frequent model polling.

Images are artifacts. Derived images identify their source artifacts and processing metadata. Calibration records include coordinate frames, an affine transform, compatible connections, and evidence. A routine checks calibration compatibility before it uses the transform. Observation freshness must be checked again after image processing and before motion dispatch.

## Live views

An agent can store HTML, JavaScript, CSS, and data as artifacts, then publish a view manifest that binds paths to artifact identifiers. The manifest names one operation family, its machines, and the exact managed controls the view can call. `machine-use view VIEW_ID` opens a single-use access ticket and exchanges it for a scoped HttpOnly cookie. The bundle contains no controller bearer token.

Views retrieve operation progress, observations, derived artifacts, and allowed controls through the scoped view API. Refreshing or reopening a view retrieves the same operation. The controller has no required dashboard. The sample HTML under `examples/view` demonstrates a generated bundle; opening that file directly does not establish authenticated live access.

## Timing and limits

Queue, worker, dispatch, verification, persistence, request-size, and result-size fields belong to each operation. Network and device timings are optional because a connector cannot always distinguish them. `null` means unavailable, not zero. Nested timings overlap; do not add them to infer total elapsed time. Use the benchmark's measured wall time for that comparison.

The current persistence measurement covers the final operation checkpoint. Dispatch time includes the final validation, the dispatch checkpoint, and connector execution. A connector's round-trip measurement includes both network and device time. It does not establish the separate duration of either component.

The first implementation bounds pending operations, observation buffers, HTTP request bodies, and captured process or kernel output. Large routine results should return artifact identifiers. Reuse sessions and connections for repeated routines. Timing-critical loops must run on hardware with suitable scheduling and stop guarantees.
