FROM rust:1.92.0-bookworm
COPY --from=ghcr.io/astral-sh/uv:0.11.21 /uv /uvx /bin/
RUN rustup component add rustfmt clippy
# btleplug reaches BlueZ over D-Bus on Linux, so libdbus-sys needs these headers to build.
RUN apt-get update && apt-get install -y --no-install-recommends libdbus-1-dev pkg-config \
    && rm -rf /var/lib/apt/lists/*
ENV UV_PYTHON_INSTALL_DIR=/opt/python
RUN uv python install 3.13
# Jupyter Server exits with status 1 when it runs as root ("Running as root is not
# recommended. Use --allow-root to bypass."). The execution backend launches a private
# Jupyter Server from the daemon under test, so the gates run as an unprivileged user,
# the same as a CI runner. CARGO_HOME moves to that user's home so cargo can write its
# registry cache without changing the ownership of the toolchain layers.
RUN useradd --create-home --shell /bin/bash mu && mkdir /work && chown mu:mu /work
ENV CARGO_HOME=/home/mu/.cargo
WORKDIR /work
USER mu
COPY --chown=mu:mu pyproject.toml uv.lock ./
RUN uv sync --locked --all-extras --python 3.13 --no-install-project
# Chromium's shared libraries come from apt, which needs root. The browser itself
# installs into the unprivileged user's cache.
USER root
RUN .venv/bin/python -m playwright install-deps chromium
USER mu
RUN .venv/bin/python -m playwright install chromium
COPY --chown=mu:mu Cargo.toml Cargo.lock rust-toolchain.toml ./
COPY --chown=mu:mu crates ./crates
COPY --chown=mu:mu python ./python
COPY --chown=mu:mu tests ./tests
COPY --chown=mu:mu examples ./examples
RUN uv sync --locked --all-extras --python 3.13
COPY --chown=mu:mu verification/verify.sh ./verify.sh
CMD ["bash", "verify.sh", "/reports/linux-software-tests.xml"]
