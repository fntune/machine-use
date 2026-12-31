# Security policy

Machine-use lets agents act on real machines: boards, PCs, SSH hosts and Bluetooth devices. A flaw here can let an agent, or someone pretending to be one, move hardware, run commands or change a disk without the approval the controller is meant to require. Security reports are welcome and taken seriously.

## Report a vulnerability

Please report privately through GitHub's private vulnerability reporting:

1. Go to the repository's **Security** tab.
2. Click **Report a vulnerability**, or open [a new advisory](https://github.com/fntune/machine-use/security/advisories/new) directly.
3. Describe the issue, the version or commit, your configuration (with tokens and hostnames removed), and the steps to reproduce it.

Do not open a public issue, pull request or discussion for a security problem. Do not include real tokens, credentials or addresses of your own machines in the report.

You will get an acknowledgement in the advisory thread. Fixes are released as a new tagged version, and the advisory is published once a fix is out.

## Supported versions

Only the latest release and `main` get security fixes.

## In scope

- **Approval bypass.** Any way for an operation with a `configure`, `actuate`, `destructive` or `unknown` effect to run without a matching grant or operator approval, including a declarative definition or routine that reaches an underlying operation with a weaker classification.
- **Limit bypass.** An operation exceeding the absolute JSON Schema limits of a capability, with or without an approval.
- **Token handling.** The agent token being enough for an operator action, either token leaking into logs, operation records, artifacts, generated views or error messages, or a view bundle that can reach the controller beyond the managed controls its manifest names.
- **HTTP and MCP surface.** Routes answering without the bearer token, a browser page on another origin calling the controller, or a view ticket that can be reused or widened.
- **Evidence integrity.** An operation, observation or artifact record that an agent can alter or delete after the fact.

## Out of scope

These are known limits of the current design, described in the README and [docs/runtime.md](docs/runtime.md):

- Code run through the Python execution interface. It runs with the OS account's own permissions, and policy governs managed operations, not what that code can reach directly.
- A process already running as the controller's OS user. It can read the token files in the state directory.
- Exposing the controller beyond loopback without a private network or an authenticated TLS endpoint in front of it.
- Actions an operator approved, or actions covered by a grant the operator created.

If you are not sure whether something is in scope, report it anyway.
