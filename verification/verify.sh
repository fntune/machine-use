#!/usr/bin/env bash
# Software gate shared by local development, CI, and the Linux container.
# Run from the repository root after installing dependencies and Chromium.
set -euo pipefail
if (( $# > 1 )); then
    printf 'Usage: bash %s [JUNIT_XML_PATH]\n' "$0" >&2
    exit 2
fi
pytest_args=(tests examples/acceptance -vv)
if (( $# == 1 )); then
    pytest_args+=("--junitxml=$1")
fi

rustc --version
uv run --locked python --version
uname -sm
cargo fmt --all --check
cargo clippy --locked --workspace --all-targets -- -D warnings
cargo test --locked --workspace
cargo build --locked --workspace
uv run --locked ruff check python tests examples
uv run --locked ruff format --check python tests examples
uv run --locked pytest "${pytest_args[@]}"
