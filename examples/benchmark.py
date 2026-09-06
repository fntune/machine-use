"""Compare individual calls and retained routines on one configured simulator."""

import argparse
import inspect
import json
import logging
import math
import platform
import time
import uuid
from pathlib import Path

import httpx
from machine_use.client import Client, Json


class MeasuredClient(Client):
    """Measure HTTP body bytes at the external SDK boundary without recording credentials."""

    def __init__(self, url: str, token: str) -> None:
        super().__init__(url, token)
        self.requests = 0
        self.request_bytes = 0
        self.response_bytes = 0
        self.roots: list[str] = []
        self.http.event_hooks = {"request": [self.sent], "response": [self.received]}

    def sent(self, request: httpx.Request) -> None:
        self.requests += 1
        self.request_bytes += len(request.content)

    def received(self, response: httpx.Response) -> None:
        self.response_bytes += len(response.read())

    def request(self, method: str, **params: Json) -> Json:
        value = super().request(method, **params)
        if method in ("invoke", "routine_invoke"):
            if not isinstance(value, dict) or not isinstance(value.get("id"), str):
                raise TypeError("Invocation must return an operation identifier")
            self.roots.append(value["id"])
        return value

    def measurements(self) -> dict[str, Json]:
        context_bytes = self.request_bytes + self.response_bytes
        return {
            "http_requests": self.requests,
            "request_body_bytes": self.request_bytes,
            "response_body_bytes": self.response_bytes,
            "context_bytes": context_bytes,
            "context_definition": "All measured external SDK JSON request and response bodies",
            "estimated_tokens_at_four_bytes_per_token": math.ceil(context_bytes / 4),
            "token_count_status": "estimate; no tokenizer or model provider counts supplied",
            "actual_model_requests": 0,
            "model_context_bytes": None,
            "model_context_status": "unavailable; no model participates in this benchmark",
            "operation_roots": list(self.roots),
        }


def optimize(mu: Client, inputs: dict[str, Json]) -> dict[str, Json]:
    """Use exactly the same managed calls and completion checks in all benchmark cases."""
    trials = []
    for rate in inputs["rates"]:
        mu.call(inputs["rate"], {"rate": rate})
        measured = mu.call(inputs["measure"], {})
        expected = (rate - 4) ** 2
        if measured["bubbles"] != expected:
            raise ValueError(f"Fixture mismatch at rate {rate}")
        trials.append({"rate": rate, "bubbles": measured["bubbles"]})
    best = min(trials, key=lambda trial: trial["bubbles"])
    mu.call(inputs["rate"], {"rate": best["rate"]})
    final = mu.call(inputs["measure"], {})
    if final["bubbles"] != best["bubbles"]:
        raise ValueError("The final observation does not establish the selected objective")
    return {"trials": trials, "best": best, "final_bubbles": final["bubbles"]}


def completed(client: Client, operation: Json) -> dict[str, Json]:
    if not isinstance(operation, dict) or not isinstance(operation.get("id"), str):
        raise TypeError("Expected an operation")
    result = client.wait(operation["id"], 120)
    if result["state"] != "completed":
        raise RuntimeError(f"Benchmark operation {result['id']} ends as {result['state']}")
    return result


def grant(
    operator: Client,
    machine: str,
    definitions: list[dict[str, Json]],
    routine: dict[str, Json] | None,
    schema: dict[str, Json],
) -> str:
    identifier = str(uuid.uuid4())
    operator.request(
        "grant_create",
        grant={
            "id": identifier,
            "actor": "agent",
            "routine": routine,
            "machines": [machine],
            "definitions": definitions,
            "input_schema": schema,
            "expires_at": int(time.time() * 1000) + 600000,
            "revoked": False,
        },
    )
    return identifier


def simulator(client: Client, requested: str | None) -> str:
    connections = client.request("connections")
    if not isinstance(connections, list):
        raise TypeError("Expected a list of connections")
    machines: dict[str, list[dict[str, Json]]] = {}
    for connection in connections:
        if not isinstance(connection, dict):
            raise TypeError("Expected a connection object")
        machines.setdefault(str(connection["machine"]), []).append(connection)
    candidates = [
        machine
        for machine, attached in machines.items()
        if all(item["kind"] == "simulator" and item["available"] for item in attached)
        and (requested is None or machine == requested)
    ]
    if len(candidates) != 1:
        raise ValueError("Select exactly one available machine with only simulator connectors")
    return candidates[0]


def run(args: argparse.Namespace) -> dict[str, Json]:
    endpoint = json.loads(args.endpoint_file.read_text(encoding="utf-8"))
    if not isinstance(endpoint, dict) or not isinstance(endpoint.get("url"), str):
        raise ValueError("The endpoint file must contain a URL")
    url = endpoint["url"]
    token = args.agent_token_file.read_text(encoding="utf-8")
    operator_token = args.operator_token_file.read_text(encoding="utf-8")
    grants = []
    sessions = []
    with Client(url, token) as setup, Client(url, operator_token) as operator:
        machine = simulator(setup, args.machine)
        rate, measure = setup.find(machine, "rate"), setup.find(machine, "measure")
        reference = {"id": str(uuid.uuid4()), "version": 1}
        inputs = {"rates": [0, 2, 4, 6], "rate": rate, "measure": measure}
        schema = {
            "type": "object",
            "properties": {key: {"const": value} for key, value in inputs.items()},
            "required": list(inputs),
            "additionalProperties": False,
        }
        source = (
            "from machine_use.client import Client, Json\n"
            + inspect.getsource(optimize)
            + "\nrun = optimize\n"
        )
        routine = {
            "reference": reference,
            "name": "measured simulator parameter search",
            "source": source,
            "input_schema": schema,
            "output_schema": {
                "type": "object",
                "required": ["trials", "best", "final_bubbles"],
            },
            "requirements": [rate, measure],
            "write_machines": [machine],
            "preconditions": [],
            "completion": [],
            "calibrations": [],
            "publication": "draft",
            "evidence": [],
        }
        setup.request("routine_save", routine=routine)
        try:
            grants.append(
                grant(
                    operator,
                    machine,
                    [rate],
                    None,
                    {
                        "type": "object",
                        "properties": {"rate": {"enum": [0, 2, 4, 6]}},
                        "required": ["rate"],
                        "additionalProperties": False,
                    },
                )
            )
            grants.append(grant(operator, machine, [], reference, schema))
            tested = completed(
                setup,
                setup.request("routine_test", reference=reference, input=inputs, timeout_ms=90000),
            )
            test_session = tested["task"]["session"]
            sessions.append(test_session)
            setup.request("routine_publish", reference=reference, test_operation=tested["id"])
            setup.request("session_close", id=test_session)
            sessions.remove(test_session)
            results = []
            expected = tested["result"]
            for mode in ("individual_calls", "routine_cold", "routine_warm"):
                with MeasuredClient(url, token) as client:
                    started = time.perf_counter()
                    if mode == "individual_calls":
                        result = optimize(client, inputs)
                    else:
                        operation = completed(
                            client,
                            client.request(
                                "routine_invoke",
                                reference=reference,
                                input=inputs,
                                session=sessions[0] if mode == "routine_warm" else None,
                                timeout_ms=90000,
                            ),
                        )
                        result = operation["result"]
                        if mode == "routine_cold":
                            sessions.append(operation["task"]["session"])
                    elapsed_ms = (time.perf_counter() - started) * 1000
                    if result != expected:
                        raise ValueError(f"Completion checks differ in {mode}")
                    measured = client.measurements()
                family = []
                for root in measured["operation_roots"]:
                    family.extend(setup.request("operation_family", id=root))
                results.append(
                    {
                        "mode": mode,
                        "wall_ms": elapsed_ms,
                        "measurement": measured,
                        "result": result,
                        "operations": family,
                    }
                )
            return {
                "schema_version": 1,
                "verification_class": "simulated",
                "recorded_at_ms": int(time.time() * 1000),
                "host": {"os": platform.system(), "machine": platform.machine()},
                "machine": machine,
                "routine": reference,
                "preparatory_test_operation": tested["id"],
                "fixture": inputs,
                "completion": "Each observed bubbles value equals (rate - 4)^2; final equals best",
                "notes": [
                    "All cases start with rate 0 and execute the same 10 managed operations.",
                    "Routine test, publication, discovery, grant setup, and evidence retrieval are excluded.",
                    "Cold creates a new kernel; warm reuses that kernel. The Jupyter Server is already running.",
                    "Each measured external client is new; its first HTTP request establishes a connection.",
                    "The individual-call case is a Python driver, not a sequence of real model turns.",
                    "Context bytes measure JSON bodies at the external SDK boundary, excluding headers.",
                    "Internal worker calls stay outside that boundary and remain in operation records.",
                    "Per-operation timings can overlap. Optional network/device values can be unavailable.",
                    "persistence_ms measures the final operation checkpoint, not all SQLite writes.",
                    "dispatch_ms includes final validation, the dispatch checkpoint, and connector execution.",
                ],
                "cases": results,
            }
        finally:
            for session in sessions:
                setup.request("session_close", id=session)
            for identifier in grants:
                operator.request("grant_revoke", id=identifier)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--endpoint-file", type=Path, required=True)
    parser.add_argument("--agent-token-file", type=Path, required=True)
    parser.add_argument("--operator-token-file", type=Path, required=True)
    parser.add_argument("--machine")
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    result = run(args)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    logging.info("Simulator benchmark report: %s", args.output.resolve())


if __name__ == "__main__":
    main()
