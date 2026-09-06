#!/usr/bin/env bash
# Software gates inside the Linux verification container. Build the image from the
# repository root with -f verification/linux/Dockerfile and mount /reports for the JUnit file.
set -euo pipefail
rustc --version
uv run python --version
uname -sm
cargo fmt --all --check
cargo clippy --locked --workspace --all-targets -- -D warnings
cargo test --locked --workspace
cargo build --locked --workspace
uv run ruff check python tests examples
uv run ruff format --check python tests examples
uv run pytest tests examples/acceptance -vv --junitxml=/reports/linux-software-tests.xml
