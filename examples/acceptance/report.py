"""Collect declared physical acceptance evidence without issuing machine controls."""

import argparse
import hashlib
import json
import logging
import math
import time
from pathlib import Path

from machine_use.client import Client, Json


def document(path: Path) -> dict[str, Json]:
    with path.open(encoding="utf-8") as source:
        value = json.load(source)
    if not isinstance(value, dict):
        raise ValueError(f"Expected a JSON object in {path}")
    return value


def missing(value: Json, path: str = "declaration") -> list[str]:
    if value is None or value == "" or value == []:
        return [path]
    if isinstance(value, dict):
        return [item for key, child in value.items() for item in missing(child, f"{path}.{key}")]
    return []


def number(value: Json, label: str) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"{label} must be a number")
    result = float(value)
    if not math.isfinite(result) or result < 0:
        raise ValueError(f"{label} must be a finite nonnegative number")
    return result


def required_checks(scenario: Json) -> tuple[str, ...]:
    if scenario == "camera_motion":
        return (
            "calibration",
            "tracking",
            "target_loss",
            "stale_observation",
            "stop",
            "limit_refusal",
            "live_view",
            "controller_access",
        )
    if scenario == "pc_recovery":
        return (
            "diagnostics",
            "reproduction",
            "os_access_lost",
            "recovery_controls",
            "installation_media_boot",
            "disk_change_authorization",
            "windows_boot",
            "linux_boot",
            "server_access",
            "controller_access",
            "evidence_retrieval",
        )
    raise ValueError("The physical scenario must be camera_motion or pc_recovery")


def validate(declaration: dict[str, Json], results: dict[str, Json]) -> list[str]:
    errors = [f"Missing {field}" for field in missing(declaration)]
    fields = [
        "schema_version",
        "scenario",
        "declared_at_ms",
        "operator",
        "machines",
        "controller.host",
        "controller.os",
        "controller.architecture",
    ]
    if declaration.get("scenario") == "camera_motion":
        fields.extend(
            [
                "hardware.camera",
                "hardware.motion_controller",
                "hardware.stop_mechanism",
                "calibration",
                "trajectory.description",
                "trajectory.coordinate_frame",
                "trajectory.duration_s",
                "tolerance.maximum_error",
                "tolerance.unit",
                "tolerance.metric",
                "observation_age_limit_ms",
                "physical_limits.description",
                "physical_limits.enforcement_location",
            ]
        )
    else:
        fields.extend(
            [
                "hardware.pc",
                "hardware.pikvm",
                "hardware.power_wiring",
                "hardware.installation_media_connection",
                "disk.stable_identifier",
                "disk.capacity_bytes",
                "disk.partition_requirements",
                "disk.disk_change_authorization_operation",
                "installation_media.windows.artifact",
                "installation_media.windows.sha256",
                "installation_media.linux.artifact",
                "installation_media.linux.sha256",
                "server_access.description",
                "server_access.verification_procedure",
            ]
        )
    for field in fields:
        value = declaration
        for part in field.split("."):
            value = value.get(part) if isinstance(value, dict) else None
        if value is None:
            errors.append(f"Missing declaration field {field}")
    if declaration.get("verification_class") != "physical":
        errors.append("The declaration must classify this run as physical")
    if results.get("verification_class") != "physical":
        errors.append("The result must classify this run as physical")
    required = declaration.get("required_checks")
    checks = results.get("checks")
    if not isinstance(required, list) or not isinstance(checks, list):
        raise ValueError("required_checks and checks must be arrays")
    if not set(required_checks(declaration.get("scenario"))).issubset(required):
        errors.append("The declaration omits a required release check")
    records = {}
    for check in checks:
        if not isinstance(check, dict) or not isinstance(check.get("id"), str):
            raise ValueError("Each check must have a string identifier")
        if check["id"] in records:
            errors.append(f"Duplicate check {check['id']}")
        records[check["id"]] = check
    for name in required:
        check = records.get(name)
        if check is None:
            errors.append(f"Missing check {name}")
        elif check.get("passed") is not True:
            errors.append(f"Check {name} does not pass")
        elif not check.get("operations") or not check.get("artifacts") or not check.get("note"):
            errors.append(f"Check {name} requires operations, artifacts, and an explanatory note")
    try:
        declared = number(declaration.get("declared_at_ms"), "declared_at_ms")
        started = number(results.get("started_at_ms"), "started_at_ms")
        finished = number(results.get("finished_at_ms"), "finished_at_ms")
        if not declared <= started < finished <= time.time() * 1000:
            errors.append("The declaration must precede a completed run with valid timestamps")
        if not results.get("attested_by"):
            errors.append("The results require the operator's attestation")
        if declaration.get("scenario") == "camera_motion":
            trajectory = declaration["trajectory"]
            tolerance = declaration["tolerance"]
            measured = results["measurements"]
            duration = number(measured.get("tracking_duration_s"), "tracking_duration_s")
            if duration < max(300, number(trajectory["duration_s"], "trajectory.duration_s")):
                errors.append(
                    "Continuous tracking does not meet the declared duration of at least 300 s"
                )
            if duration * 1000 > finished - started:
                errors.append("Tracking duration exceeds the complete run's elapsed time")
            if number(measured.get("max_error"), "max_error") > number(
                tolerance["maximum_error"], "tolerance.maximum_error"
            ):
                errors.append("Tracking exceeds the declared error tolerance")
            if measured.get("error_unit") != tolerance["unit"]:
                errors.append("The measured and declared error units differ")
            if number(measured.get("max_observation_age_ms"), "max_observation_age_ms") > number(
                declaration["observation_age_limit_ms"], "observation_age_limit_ms"
            ):
                errors.append("Tracking uses observations older than the declared limit")
        else:
            authorization = declaration["disk"]["disk_change_authorization_operation"]
            check = records.get("disk_change_authorization", {})
            if authorization not in check.get("operations", []):
                errors.append("Disk authorization evidence must include the declared operation")
    except (KeyError, TypeError, ValueError) as error:
        errors.append(f"Incomplete physical measurements: {error}")
    return errors


def collect(args: argparse.Namespace) -> dict[str, Json]:
    declaration = document(args.declaration)
    base = {
        "schema_version": 1,
        "verification_class": "physical",
        "declaration": declaration,
        "declaration_sha256": hashlib.sha256(args.declaration.read_bytes()).hexdigest(),
        "recorded_at_ms": int(time.time() * 1000),
        "verification_scope": "Operator-attested physical evidence and controller-record completeness",
        "tool_behavior": "This collector does not execute, repeat, or authorize machine actions",
    }
    if args.results is None:
        return {**base, "status": "not_run", "errors": ["No physical results supplied"]}
    results = document(args.results)
    errors = validate(declaration, results)
    operations = {}
    artifacts = {}
    if args.endpoint_file is None or args.agent_token_file is None:
        errors.append(
            "Controller endpoint and token files are required to retrieve supporting records"
        )
    else:
        endpoint = document(args.endpoint_file)
        token = args.agent_token_file.read_text(encoding="utf-8")
        with Client(endpoint["url"], token) as client:
            for check in results["checks"]:
                for identifier in check.get("operations", []):
                    if identifier not in operations:
                        family = client.request("operation_family", id=identifier)
                        operations[identifier] = family
                        for operation in family:
                            if operation["created_at"] < results["started_at_ms"]:
                                errors.append(
                                    f"Operation {operation['id']} precedes the declared run"
                                )
                for identifier in check.get("artifacts", []):
                    if identifier not in artifacts:
                        artifacts[identifier] = client.request("artifact_get", id=identifier)
    return {
        **base,
        "status": "evidence_complete" if not errors else "incomplete",
        "results": results,
        "errors": errors,
        "operation_families": operations,
        "artifacts": artifacts,
        "interpretation": "Evidence completeness does not independently verify the operator's physical measurements",
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--declaration", type=Path, required=True)
    parser.add_argument("--results", type=Path)
    parser.add_argument("--endpoint-file", type=Path)
    parser.add_argument("--agent-token-file", type=Path)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    result = collect(args)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    logging.info("Physical acceptance %s: %s", result["status"], args.output.resolve())
    if result["status"] == "incomplete":
        raise SystemExit(1)


if __name__ == "__main__":
    main()
