"""Create a simulated tracking experiment and its authenticated live view."""

import argparse
import json
import logging
import time
import uuid
import webbrowser
from pathlib import Path

from machine_use.client import Client, Json


def setup(
    agent: Client, machine: str, duration: float, max_age_ms: int = 1000
) -> tuple[dict[str, Json], dict[str, Json]]:
    """Save a versioned tracking routine and its explicit calibration."""
    connections = agent.request("connections")
    attached = [connection for connection in connections if connection["machine"] == machine]
    if not attached or any(connection["kind"] != "simulator" for connection in attached):
        raise ValueError("This demonstration only permits a machine with simulator connectors")
    names = {
        "motion": "move",
        "camera": "snapshot",
        "pose": "state",
        "stop": "stop",
        "scene": "target",
    }
    controls = {name: agent.find(machine, key) for name, key in names.items()}
    calibration = {
        "reference": {"id": str(uuid.uuid4()), "version": 1},
        "camera": machine,
        "machine": machine,
        "source_frame": "image_pixels",
        "target_frame": "stage_delta_mm",
        "affine": [0.5, 0, -40, 0, 0.5, -30],
        "compatibility": {connection["id"]: connection["compatibility"] for connection in attached},
        "evidence": [
            {
                "source": "simulator fixture",
                "artifact": None,
                "note": "160x120 image and two pixels per mm",
            }
        ],
    }
    agent.request("calibration_save", calibration=calibration)
    inputs = {
        **controls,
        "calibration": calibration["reference"],
        "duration_s": duration,
        "max_age_ms": max_age_ms,
        "minimum_pixels": 8,
        "interval_ms": 100,
        "retain_every": 5,
        "radius_mm": 8,
        "angular_speed": 0.2,
        "visible": True,
        "stale_ms": 0,
    }
    properties = {key: {"const": value} for key, value in inputs.items() if key != "duration_s"}
    properties["duration_s"] = {"type": "number", "minimum": 1, "maximum": 600}
    routine = {
        "reference": {"id": str(uuid.uuid4()), "version": 1},
        "name": "Simulated visual tracking",
        "source": (Path(__file__).parent / "routines/track.py").read_text(encoding="utf-8"),
        "input_schema": {
            "type": "object",
            "properties": properties,
            "required": list(inputs),
            "additionalProperties": False,
        },
        "output_schema": {"type": "object", "required": ["frames", "series", "duration_s"]},
        "requirements": list(controls.values()),
        "write_machines": [machine],
        "preconditions": [],
        "completion": [],
        "calibrations": [calibration["reference"]],
        "publication": "draft",
        "evidence": [],
    }
    agent.request("routine_save", routine=routine)
    return routine, inputs


def publish_view(
    agent: Client, operation: str, machine: str, stop: dict[str, Json]
) -> dict[str, Json]:
    """Attach a view bundle containing identifiers but no controller credentials."""
    html = (Path(__file__).parent / "view/index.html").read_bytes()
    configuration = json.dumps({"operation": operation, "stop": stop}).encode()
    assets = {
        "index.html": agent.put(html, "text/html", operation)["id"],
        "config.json": agent.put(configuration, "application/json", operation)["id"],
    }
    return agent.request(
        "view_publish",
        view={
            "id": str(uuid.uuid4()),
            "title": "Visual tracking",
            "operation": operation,
            "assets": assets,
            "machines": [machine],
            "controls": [stop],
        },
    )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--state-dir", type=Path, required=True)
    parser.add_argument("--machine")
    parser.add_argument("--duration", type=float, default=30)
    parser.add_argument("--authorize-simulator", action="store_true")
    parser.add_argument("--view", action="store_true")
    arguments = parser.parse_args()
    if not 1 <= arguments.duration <= 600:
        parser.error("duration must be between 1 and 600 seconds")
    endpoint = json.loads((arguments.state_dir / "endpoint.json").read_text(encoding="utf-8"))
    with Client(
        endpoint["url"], (arguments.state_dir / "agent.token").read_text(encoding="utf-8")
    ) as agent:
        machines = agent.request("machines")
        if arguments.machine is None and len(machines) != 1:
            parser.error("specify --machine when more than one machine is configured")
        machine = arguments.machine or machines[0]["id"]
        routine, inputs = setup(agent, machine, arguments.duration)
        if arguments.authorize_simulator:
            with Client(
                endpoint["url"],
                (arguments.state_dir / "operator.token").read_text(encoding="utf-8"),
            ) as operator:
                for reference in (routine["reference"], None):
                    operator.request(
                        "grant_create",
                        grant={
                            "id": str(uuid.uuid4()),
                            "actor": "agent",
                            "routine": reference,
                            "machines": [machine],
                            "definitions": [] if reference else [inputs["stop"]],
                            "input_schema": routine["input_schema"]
                            if reference
                            else {"type": "object", "additionalProperties": False},
                            "expires_at": int(time.time() * 1000) + 900000,
                            "revoked": False,
                        },
                    )
        operation = agent.request(
            "routine_test",
            reference=routine["reference"],
            input=inputs,
            timeout_ms=int((arguments.duration + 30) * 1000),
        )
        view = publish_view(agent, operation["id"], machine, inputs["stop"])
        logging.info(
            "Operation %s; view %s; state %s", operation["id"], view["id"], operation["state"]
        )
        if arguments.view:
            response = agent.http.post(f"/views/{view['id']}/ticket")
            response.raise_for_status()
            webbrowser.open(response.json()["url"])
        result = agent.wait(operation["id"], arguments.duration + 40)
        logging.info("Operation result: %s", json.dumps(result))


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    main()
