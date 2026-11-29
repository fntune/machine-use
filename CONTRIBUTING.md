# Contributing to machine-use

Thanks for helping. Bug reports, connector ideas and pull requests are all welcome.

## Before you start

For anything larger than a small fix, open an issue first and describe what you want to change. New connectors and changes to the authorization model need agreement on the design before code.

Security problems go through [SECURITY.md](SECURITY.md), not a public issue.

## Set up

You need Rust 1.92 (pinned in `rust-toolchain.toml`), and for the Python SDK, routines and tests, Python 3.12 or later with [uv](https://docs.astral.sh/uv/). On Debian or Ubuntu the Bluetooth connector needs `libdbus-1-dev` and `pkg-config`.

```sh
git clone https://github.com/fntune/machine-use
cd machine-use
cargo build --workspace
uv sync --all-extras
```

## Run the checks

CI runs these on Linux, and a pull request needs all of them to pass:

```sh
cargo fmt --all --check
cargo clippy --locked --workspace --all-targets -- -D warnings
cargo test --locked --workspace
uv run ruff check python tests examples
uv run playwright install chromium
uv run pytest tests examples/acceptance
```

The tests start real controllers, private Python kernels and an upstream MCP connector, so they take a few minutes.

## Rules for changes

- **Every capability declares its effect.** A new connector or definition must classify each operation as `observe`, `configure`, `actuate`, `destructive` or `unknown`. When in doubt, use the stricter class.
- **Never count the simulator as hardware.** Simulator results and physical results are separate evidence classes. See [docs/verification.md](docs/verification.md). A change that claims hardware support needs a physical run recorded in `reports/`.
- **Keep tokens out of output.** No token in logs, operation records, artifacts or generated views.
- **Docs move with the code.** Update the README or the page under `docs/` that describes the behavior you changed.

## Pull requests

Keep each pull request to one change, describe what it does for someone using machine-use, and say how you checked it. The pull request template has the checklist.

## Releases

Maintainers tag a version (`vX.Y.Z`) on `main`, after bumping `version` in the workspace `Cargo.toml`. The release workflow builds the Linux binary, attaches it to a GitHub release with checksums, and generates the release notes.

## License

By contributing, you agree that your contributions are licensed under the [MIT License](LICENSE).
