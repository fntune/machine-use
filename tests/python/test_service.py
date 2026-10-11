import json
import socket
import subprocess
import uuid

import httpx
import pytest
from conftest import allow
from machine_use.client import Client


def test_http_cli_mcp_auth_and_disconnected_clients(controller: dict[str, object]) -> None:
    agent = controller["agent"]
    assert isinstance(agent, Client)
    assert (
        httpx.post(
            f"{controller['url']}/api", json={"method": "machines", "params": {}}
        ).status_code
        == 403
    )
    result = subprocess.run(
        [str(controller["binary"]), "--config", str(controller["config"]), "list"],
        capture_output=True,
        text=True,
        timeout=15,
        check=True,
    )
    assert len(json.loads(result.stdout)) == 2
    definition = agent.find(controller["machine"], "state")
    operation = agent.invoke(definition, {})
    # Reconnect through a separate HTTP client. The operation belongs to the daemon.
    token = (controller["state"] / "agent.token").read_text(encoding="utf-8")
    with Client(controller["url"], token) as reconnected:
        result = reconnected.wait(operation["id"])
        assert result["state"] == "completed"
        assert reconnected.request("events", operation=result["id"], since=0, limit=100)


def test_rejected_request_is_answered_after_its_body_is_read(
    controller: dict[str, object],
) -> None:
    url = httpx.URL(str(controller["url"]))
    body = json.dumps({"method": "machines", "params": {}}).encode()
    head = (
        f"POST /api HTTP/1.1\r\nHost: {url.netloc.decode()}\r\n"
        f"Content-Type: application/json\r\nContent-Length: {len(body)}\r\n\r\n"
    )
    with socket.create_connection((url.host, url.port)) as connection:
        connection.sendall(head.encode())
        connection.settimeout(0.5)
        with pytest.raises(TimeoutError):
            connection.recv(1)
        connection.sendall(body)
        connection.settimeout(15)
        assert connection.recv(65536).startswith(b"HTTP/1.1 403")


def test_upstream_connector_uses_the_same_validation_and_policy(
    controller: dict[str, object],
) -> None:
    agent, operator = controller["agent"], controller["operator"]
    gain = agent.find(controller["sensor"], "gain")
    measure = agent.find(controller["sensor"], "measure")
    pending = agent.invoke(gain, {"value": 2})
    assert pending["state"] == "pending_approval"
    operator.request("approve", id=pending["id"], allow=True, reason="test sensor settings")
    assert agent.wait(pending["id"])["state"] == "completed"
    assert agent.call(measure, {}) == {"measurement": 5.0}
    response = agent.http.post(
        "/api", json={"method": "invoke", "params": {"definition": gain, "input": {"value": 5}}}
    )
    assert response.status_code == 400


def test_kernel_variables_saved_data_and_worker_failure(controller: dict[str, object]) -> None:
    agent = controller["agent"]
    session = agent.request("session_create")
    first = agent.request(
        "execute",
        session=session["id"],
        code="counter = 40\nmu.save('counter', counter)\n_mu_result = counter",
        timeout_ms=20000,
    )
    first = agent.wait(first["id"], 30)
    assert first["state"] == "completed", first
    assert first["result"] == 40
    second = agent.request(
        "execute",
        session=session["id"],
        code="counter += 2\n_mu_result = counter",
        timeout_ms=10000,
    )
    assert agent.wait(second["id"], 20)["result"] == 42
    failed = agent.request(
        "execute", session=session["id"], code="import os\nos._exit(17)", timeout_ms=3000
    )
    failed = agent.wait(failed["id"], 15)
    assert failed["state"] == "unknown", failed
    assert agent.request("data_get", session=session["id"], name="counter")["value"] == 40
    assert len(agent.request("machines")) == 2
    assert agent.request("operation", id=first["id"])["result"] == 40
    assert agent.request("events", operation=second["id"], since=0, limit=100)


def test_versioned_routine_runs_local_calls_and_reuses_kernel(
    controller: dict[str, object],
) -> None:
    agent, operator, machine = controller["agent"], controller["operator"], controller["machine"]
    rate, measure = agent.find(machine, "rate"), agent.find(machine, "measure")
    reference = {"id": str(uuid.uuid4()), "version": 1}
    routine = {
        "reference": reference,
        "name": "optimize transfer rate",
        "source": f"""def run(mu, inputs):
    trials = []
    for rate in inputs["rates"]:
        mu.call({rate!r}, {{"rate": rate}})
        result = mu.call({measure!r}, {{}})
        trial = {{"rate": rate, "bubbles": result["bubbles"]}}
        trials.append(trial)
        mu.record("iteration", trial)
    best = min(trials, key=lambda trial: trial["bubbles"])
    mu.call({rate!r}, {{"rate": best["rate"]}})
    return {{"baseline": trials[0]["bubbles"], "best": best, "iterations": len(trials)}}
""",
        "input_schema": {
            "type": "object",
            "properties": {
                "rates": {
                    "type": "array",
                    "minItems": 1,
                    "maxItems": 11,
                    "items": {"type": "number", "minimum": 0, "maximum": 10},
                }
            },
            "required": ["rates"],
            "additionalProperties": False,
        },
        "output_schema": {"type": "object", "required": ["baseline", "best", "iterations"]},
        "requirements": [rate, measure],
        "write_machines": [machine],
        "preconditions": [],
        "completion": [],
        "calibrations": [],
        "publication": "draft",
        "evidence": [],
    }
    agent.request("routine_save", routine=routine)
    allow(
        operator,
        machine,
        [],
        reference,
        {"type": "object", "properties": {"rates": {"maxItems": 11}}},
    )
    tested = agent.request(
        "routine_test", reference=reference, input={"rates": [0, 2, 4, 6]}, timeout_ms=30000
    )
    tested = agent.wait(tested["id"], 40)
    assert tested["state"] == "completed", tested
    assert tested["result"]["baseline"] == 16
    assert tested["result"]["best"] == {"rate": 4, "bubbles": 0}
    agent.request("routine_publish", reference=reference, test_operation=tested["id"])
    repeated = agent.request(
        "routine_invoke",
        reference=reference,
        input={"rates": [0, 4]},
        session=tested["task"]["session"],
        timeout_ms=10000,
    )
    repeated = agent.wait(repeated["id"], 20)
    assert repeated["state"] == "completed", repeated
    events = agent.request("events", operation=repeated["id"], since=0, limit=100)
    assert len([event for event in events if event["kind"] == "procedure.iteration"]) == 2
    assert repeated["task"]["routine"] == reference
    # A saved new version does not change a published invocation or its grant.
    revised = {
        **routine,
        "reference": {**reference, "version": 2},
        "source": "def run(mu, inputs):\n    return {'new': True}",
    }
    agent.request("routine_save", routine=revised)
    assert agent.request("routine_get", reference=reference)["source"] == routine["source"]
    assert (
        agent.request(
            "routine_test", reference=revised["reference"], input={"rates": [0]}, timeout_ms=1000
        )["state"]
        == "pending_approval"
    )


def test_live_view_has_scoped_cookie_without_credentials_in_bundle(
    controller: dict[str, object],
) -> None:
    agent = controller["agent"]
    operation = agent.invoke(agent.find(controller["machine"], "snapshot"), {})
    operation = agent.wait(operation["id"])
    page = agent.put(
        b"<!doctype html><title>Live experiment</title><script>fetch('../api',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({method:'operation',params:{id:location.hash.slice(1)}})})</script>",
        "text/html",
        operation["id"],
    )
    view = {
        "id": str(uuid.uuid4()),
        "title": "generated experiment view",
        "operation": operation["id"],
        "assets": {"index.html": page["id"]},
        "machines": [controller["machine"]],
        "controls": [],
    }
    agent.request("view_publish", view=view)
    ticket = agent.http.post(f"/views/{view['id']}/ticket").json()["url"]
    with httpx.Client(follow_redirects=True) as browser:
        page_response = browser.get(ticket)
        assert page_response.status_code == 200
        assert "MACHINE_USE_TOKEN" not in page_response.text
        assert browser.get(ticket).status_code == 403
        api = f"{controller['url']}/views/{view['id']}/api"
        result = browser.post(api, json={"method": "operation", "params": {"id": operation["id"]}})
        assert result.json()["value"]["id"] == operation["id"]
        denied = browser.post(
            api,
            json={"method": "execute", "params": {"session": str(uuid.uuid4()), "code": "pass"}},
        )
        assert denied.status_code == 403
        assert (
            browser.post(
                f"{controller['url']}/api", json={"method": "machines", "params": {}}
            ).status_code
            == 403
        )
        refreshed = browser.get(f"{controller['url']}/views/{view['id']}/files/index.html")
        assert refreshed.status_code == 200
