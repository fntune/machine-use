import json
import subprocess
import time
from pathlib import Path

import httpx
import pytest
from machine_use.client import Client


def test_controller_restart_retains_history_without_replaying_code_and_bounds_kernels(
    controller: dict[str, object],
) -> None:
    agent = controller["agent"]
    assert isinstance(agent, Client)
    session = agent.request("session_create")
    executed = agent.request(
        "execute",
        session=session["id"],
        code="counter = 41\nmu.save('counter', counter)\n_mu_result = counter",
        timeout_ms=10000,
    )
    executed = agent.wait(executed["id"], 20)
    assert executed["state"] == "completed", executed
    process = controller["process"]
    process.terminate()
    process.wait(timeout=20)
    configuration = Path(controller["config"])
    configuration.write_text(
        configuration.read_text(encoding="utf-8").replace(
            'kernel = "python3"', 'kernel = "python3"\nmax_kernels = 1'
        ),
        encoding="utf-8",
    )
    state = Path(controller["state"])
    with (Path(controller["directory"]) / "restarted.log").open("w", encoding="utf-8") as log:
        restarted = subprocess.Popen(
            [str(controller["binary"]), "--config", str(configuration), "serve"],
            stdout=log,
            stderr=log,
        )
        try:
            deadline = time.monotonic() + 40
            while True:
                endpoint = json.loads((state / "endpoint.json").read_text(encoding="utf-8"))
                if endpoint["pid"] == restarted.pid:
                    break
                assert restarted.poll() is None, "Restarted controller exits before readiness"
                assert time.monotonic() < deadline, "Restarted controller does not become ready"
                time.sleep(0.1)
            with Client(endpoint["url"], (state / "agent.token").read_text()) as reconnected:
                assert (
                    reconnected.request("data_get", session=session["id"], name="counter")["value"]
                    == 41
                )
                assert reconnected.request("operation", id=executed["id"])["result"] == 41
                sessions = reconnected.request("sessions")
                assert (
                    next(item for item in sessions if item["id"] == session["id"])["state"]
                    == "lost"
                )
                replacement = reconnected.request("session_create")
                empty = reconnected.request(
                    "execute", session=replacement["id"], code="_mu_result = 'counter' in globals()"
                )
                assert reconnected.wait(empty["id"], 20)["result"] is False
                with pytest.raises(httpx.HTTPStatusError) as error:
                    reconnected.request("session_create")
                assert error.value.response.status_code == 409
                reconnected.request("session_close", id=replacement["id"])
                next_session = reconnected.request("session_create")
                reconnected.request("session_close", id=next_session["id"])
                assert len(reconnected.request("machines")) == 2
        finally:
            restarted.terminate()
            restarted.wait(timeout=20)
