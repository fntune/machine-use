import copy
import time

from report import required_checks, validate


def evidence() -> tuple[dict[str, object], dict[str, object]]:
    finished = int(time.time() * 1000) - 1000
    declaration = {
        "schema_version": 1,
        "scenario": "camera_motion",
        "verification_class": "physical",
        "declared_at_ms": finished - 400000,
        "operator": "test operator",
        "machines": ["camera", "motion"],
        "controller": {"host": "Pi", "os": "Linux", "architecture": "aarch64"},
        "hardware": {
            "camera": "fixture camera",
            "motion_controller": "fixture motion",
            "stop_mechanism": "observed stop",
        },
        "calibration": {"id": "calibration", "version": 1},
        "trajectory": {"duration_s": 300, "description": "circle", "coordinate_frame": "stage"},
        "tolerance": {"maximum_error": 1, "unit": "mm", "metric": "observed distance"},
        "physical_limits": {"description": "bounded movement", "enforcement_location": "device"},
        "observation_age_limit_ms": 100,
        "required_checks": list(required_checks("camera_motion")),
    }
    results = {
        "verification_class": "physical",
        "started_at_ms": finished - 350000,
        "finished_at_ms": finished,
        "attested_by": "test operator",
        "measurements": {
            "tracking_duration_s": 300,
            "max_error": 0.5,
            "error_unit": "mm",
            "max_observation_age_ms": 80,
        },
        "checks": [
            {
                "id": name,
                "passed": True,
                "operations": ["operation"],
                "artifacts": ["artifact"],
                "note": "Test evidence",
            }
            for name in required_checks("camera_motion")
        ],
    }
    return declaration, results


def test_physical_evidence_requires_all_checks_and_declared_duration() -> None:
    declaration, results = evidence()
    assert validate(declaration, results) == []
    results["measurements"]["tracking_duration_s"] = 299.9
    assert any("300 s" in error for error in validate(declaration, results))
    results["checks"].pop()
    assert any("Missing check" in error for error in validate(declaration, results))


def test_simulator_and_late_declarations_do_not_satisfy_physical_evidence() -> None:
    declaration, results = evidence()
    results["verification_class"] = "simulated"
    declaration["declared_at_ms"] = results["started_at_ms"] + 1
    errors = validate(declaration, results)
    assert any("physical" in error for error in errors)
    assert any("precede" in error for error in errors)


def test_tracking_requires_finite_values_within_both_declared_limits() -> None:
    declaration, results = evidence()
    for field, value in (
        ("max_error", 1.1),
        ("max_observation_age_ms", 101),
        ("max_error", float("nan")),
        ("max_observation_age_ms", -1),
    ):
        changed = copy.deepcopy(results)
        changed["measurements"][field] = value
        assert validate(declaration, changed)


def test_removing_a_required_check_from_both_documents_does_not_pass() -> None:
    declaration, results = evidence()
    declaration["required_checks"].remove("stop")
    results["checks"] = [check for check in results["checks"] if check["id"] != "stop"]
    assert any("release check" in error for error in validate(declaration, results))
