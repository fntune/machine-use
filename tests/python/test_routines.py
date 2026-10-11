import io
import json
import uuid
from pathlib import Path

from conftest import allow
from machine_use.client import Client, Json
from PIL import Image


def save_routine(
    agent: Client,
    name: str,
    source: str,
    requirements: list[dict[str, Json]],
    machines: list[str],
    schema: dict[str, Json],
    calibrations: list[dict[str, Json]] | None = None,
) -> Json:
    routine = {
        "reference": {"id": str(uuid.uuid4()), "version": 1},
        "name": name,
        "source": source,
        "input_schema": schema,
        "output_schema": {"type": "object"},
        "requirements": requirements,
        "write_machines": machines,
        "preconditions": [],
        "completion": [],
        "calibrations": calibrations or [],
        "publication": "draft",
        "evidence": [],
    }
    return agent.request("routine_save", routine=routine)


def test_calibrated_tracking_processing_target_loss_and_stale_frames(
    controller: dict[str, object],
) -> None:
    agent, operator, machine = controller["agent"], controller["operator"], controller["machine"]
    names = {
        "motion": "move",
        "camera": "snapshot",
        "pose": "state",
        "stop": "stop",
        "scene": "target",
    }
    definitions = {name: agent.find(machine, key) for name, key in names.items()}
    motion = next(
        item for item in agent.definitions(machine) if item["reference"] == definitions["motion"]
    )
    calibration = {
        "reference": {"id": str(uuid.uuid4()), "version": 1},
        "camera": machine,
        "machine": machine,
        "source_frame": "image_pixels",
        "target_frame": "stage_delta_mm",
        "affine": [0.5, 0, -40, 0, 0.5, -30],
        "compatibility": {motion["connector"]: motion["compatibility"]},
        "evidence": [
            {
                "source": "deterministic simulator fixture",
                "artifact": None,
                "note": "160x120 image; measured fixture scale is 2 pixels per mm",
            }
        ],
    }
    agent.request("calibration_save", calibration=calibration)
    inputs = {
        **definitions,
        "calibration": calibration["reference"],
        "duration_s": 20,
        "max_frames": 3,
        "max_age_ms": 4000,
        "minimum_pixels": 8,
        "interval_ms": 30,
        "retain_every": 2,
        "radius_mm": 8,
        "angular_speed": 0.01,
        "visible": True,
        "stale_ms": 0,
    }
    schema = {
        "type": "object",
        "properties": {
            **{key: {"const": value} for key, value in definitions.items()},
            "duration_s": {"type": "number", "minimum": 0.1, "maximum": 300},
            "max_age_ms": {"type": "integer", "minimum": 10, "maximum": 4000},
        },
        "required": list(inputs),
    }
    source = (Path(__file__).resolve().parents[2] / "examples/routines/track.py").read_text(
        encoding="utf-8"
    )
    routine = save_routine(
        agent,
        "calibrated visual tracking",
        source,
        list(definitions.values()),
        [machine],
        schema,
        [calibration["reference"]],
    )
    allow(operator, machine, [], routine["reference"])
    operation = agent.request(
        "routine_test", reference=routine["reference"], input=inputs, timeout_ms=30000
    )
    operation = agent.wait(operation["id"], 40)
    assert operation["state"] == "completed", operation["error"]
    assert operation["result"]["frames"] == inputs["max_frames"]
    assert operation["result"]["last_error_before_mm"] < 0.5
    series = json.loads(agent.artifact(operation["result"]["series"]))
    assert all(frame["age_ms"] <= inputs["max_age_ms"] for frame in series)
    derived = next(frame["derived"] for frame in series if frame["derived"])
    assert Image.open(io.BytesIO(agent.artifact(derived))).size == (160, 120)
    for fault, value, expected in [
        ("visible", False, "Target was lost"),
        ("stale_ms", 5000, "Observation is stale"),
    ]:
        bad = {**inputs, fault: value}
        failed = agent.request(
            "routine_test",
            reference=routine["reference"],
            input=bad,
            session=operation["task"]["session"],
            timeout_ms=10000,
        )
        failed = agent.wait(failed["id"], 15)
        assert failed["state"] == "paused", failed
        assert expected in failed["error"]
        family = agent.request("operation_family", id=failed["id"])
        motion_calls = [
            child for child in family if child["task"].get("definition") == definitions["motion"]
        ]
        assert not motion_calls
        assert any(
            child["task"].get("definition") == definitions["stop"] and child["state"] == "completed"
            for child in family
        )
        operator.request(
            "resolve",
            id=failed["id"],
            state="failed",
            evidence=[
                {
                    "source": "simulator state",
                    "artifact": None,
                    "note": "stop completed, no motion dispatched after failure",
                }
            ],
        )
    allow(operator, machine, [definitions["scene"]])
    agent.call(definitions["scene"], {"x": 0, "y": 0, "visible": True, "stale_ms": 0})


def test_nested_routines_keep_context_and_serialize_internal_writes(
    controller: dict[str, object],
) -> None:
    agent, operator, machine = controller["agent"], controller["operator"], controller["machine"]
    move = agent.find(machine, "move")
    source = f"""from concurrent.futures import ThreadPoolExecutor
def run(mu, inputs):
    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(lambda x: mu.call({move!r}, {{'x': x, 'y': 0, 'duration_ms': 150}}), [1, 2]))
    return {{'positions': [result['x'] for result in results]}}
"""
    child = save_routine(
        agent,
        "two managed writes",
        source,
        [move],
        [machine],
        {"type": "object", "additionalProperties": False},
    )
    parent_source = f"""def run(mu, inputs):
    child = mu.request('routine_test', reference={child["reference"]!r}, input={{}}, timeout_ms=10000)
    result = mu.wait(child['id'], 15)
    if result['state'] != 'completed':
        raise RuntimeError(result)
    return {{'child': result['id'], 'positions': result['result']['positions']}}
"""
    parent = save_routine(
        agent,
        "nested routine",
        parent_source,
        [move],
        [machine],
        {"type": "object", "additionalProperties": False},
    )
    allow(operator, machine, [], parent["reference"])
    operation = agent.request(
        "routine_test", reference=parent["reference"], input={}, timeout_ms=20000
    )
    operation = agent.wait(operation["id"], 30)
    assert operation["state"] == "completed", operation
    family = agent.request("operation_family", id=operation["id"])
    assert len(family) == 4
    assert all(child["root"] == operation["id"] for child in family)
    writes = [child for child in family if child["task"]["kind"] == "capability"]
    assert all(child["parent"] == operation["result"]["child"] for child in writes)
    intervals = []
    for write in writes:
        events = agent.request("events", operation=write["id"], since=0, limit=100)
        dispatched = next(event["timestamp"] for event in events if event["kind"] == "dispatched")
        completed = next(event["timestamp"] for event in events if event["kind"] == "outcome")
        intervals.append((dispatched, completed))
    intervals.sort()
    assert intervals[1][0] >= intervals[0][1]


def test_experiment_coordinates_devices_and_improves_measured_objective(
    controller: dict[str, object],
) -> None:
    agent, operator, machine = controller["agent"], controller["operator"], controller["machine"]
    sensor = controller["sensor"]
    definitions = {
        key: agent.find(machine, operation)
        for key, operation in {
            "motion": "move",
            "grip": "grip",
            "camera": "snapshot",
            "rate": "rate",
            "measure": "measure",
        }.items()
    }
    source = (Path(__file__).resolve().parents[2] / "examples/routines/laboratory.py").read_text(
        encoding="utf-8"
    )
    # A second machine is measured in the same routine, using the other implementation language.
    external = agent.find(sensor, "measure")
    source += f"\n_original_run = run\ndef run(mu, inputs):\n    result = _original_run(mu, inputs)\n    result['external_sensor'] = mu.call({external!r}, {{}})\n    return result\n"
    routine = save_routine(
        agent,
        "coordinated laboratory",
        source,
        [*definitions.values(), external],
        [machine],
        {"type": "object"},
    )
    allow(operator, machine, [], routine["reference"])
    operation = agent.request(
        "routine_test",
        reference=routine["reference"],
        input={
            **definitions,
            "pickup": [1, 2],
            "destination": [5, 6],
            "iterations": 7,
            "max_rate": 10,
        },
        timeout_ms=20000,
    )
    operation = agent.wait(operation["id"], 30)
    assert operation["state"] == "completed", operation
    assert operation["result"]["baseline"] == 16
    assert operation["result"]["final"]["bubbles"] == 0
    assert operation["result"]["improvement"] == 16
    assert "external_sensor" in operation["result"]
    family = agent.request("operation_family", id=operation["id"])
    assert any(child["task"].get("definition") == external for child in family)
    assert Image.open(io.BytesIO(agent.artifact(operation["result"]["image"]))).format == "PNG"
