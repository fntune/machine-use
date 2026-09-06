import json
import os
import subprocess
import sys
import time
import uuid
from collections.abc import Iterator
from pathlib import Path

import httpx
import pytest
from machine_use.client import Client


@pytest.fixture(scope="module")
def controller(tmp_path_factory: pytest.TempPathFactory) -> Iterator[dict[str, object]]:
    root = Path(__file__).resolve().parents[2]
    directory = tmp_path_factory.mktemp("controller")
    state = directory / "state"
    machine, sensor = str(uuid.uuid4()), str(uuid.uuid4())
    configuration = directory / "machine-use.toml"
    configuration.write_text(
        f"""listen = "127.0.0.1:0"
state_dir = {json.dumps(str(state))}
queue_capacity = 32
observation_capacity = 8

[jupyter]
python = {json.dumps(sys.executable)}
sdk_path = {json.dumps(str(root / "python"))}
kernel = "python3"

[[machines]]
id = "{machine}"
name = "software laboratory"
[[machines]]
id = "{sensor}"
name = "Python MCP sensor"

[[connectors]]
id = "{uuid.uuid4()}"
machine = "{machine}"
kind = "simulator"

[[connectors]]
id = "{uuid.uuid4()}"
machine = "{sensor}"
kind = "mcp"
[connectors.settings]
program = {json.dumps(sys.executable)}
args = [{json.dumps(str(root / "examples/mcp_sensor.py"))}]
compatibility = "example-sensor-v1"
verified_tools = ["gain"]
[connectors.settings.effects]
measure = "observe"
gain = "configure"
[connectors.settings.limits.gain]
type = "object"
properties = {{value = {{type = "number", minimum = 0, maximum = 4}}}}
""",
        encoding="utf-8",
    )
    binary = root / "target/debug" / ("machine-use.exe" if os.name == "nt" else "machine-use")
    with (directory / "daemon.log").open("w", encoding="utf-8") as log:
        process = subprocess.Popen(
            [str(binary), "--config", str(configuration), "serve"], stdout=log, stderr=log
        )
        try:
            deadline = time.monotonic() + 60
            while not (state / "endpoint.json").exists():
                if process.poll() is not None or time.monotonic() > deadline:
                    raise RuntimeError((directory / "daemon.log").read_text(encoding="utf-8"))
                time.sleep(0.1)
            endpoint = json.loads((state / "endpoint.json").read_text(encoding="utf-8"))
            with Client(
                endpoint["url"], (state / "agent.token").read_text(encoding="utf-8")
            ) as agent:
                with Client(
                    endpoint["url"], (state / "operator.token").read_text(encoding="utf-8")
                ) as operator:
                    for _ in range(50):
                        try:
                            agent.request("machines")
                            break
                        except httpx.ConnectError:
                            time.sleep(0.1)
                    yield {
                        "agent": agent,
                        "operator": operator,
                        "machine": machine,
                        "sensor": sensor,
                        "url": endpoint["url"],
                        "state": state,
                        "directory": directory,
                        "binary": binary,
                        "config": configuration,
                        "process": process,
                    }
        finally:
            process.terminate()
            try:
                process.wait(timeout=20)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=5)


def allow(
    operator: Client,
    machine: str,
    definitions: list[dict[str, object]],
    routine: dict[str, object] | None = None,
    schema: dict[str, object] | None = None,
) -> None:
    operator.request(
        "grant_create",
        grant={
            "id": str(uuid.uuid4()),
            "actor": "agent",
            "routine": routine,
            "machines": [machine],
            "definitions": definitions,
            "input_schema": schema or {},
            "expires_at": int(time.time() * 1000) + 600000,
            "revoked": False,
        },
    )
