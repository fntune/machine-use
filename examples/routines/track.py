import io
import json
import math
import time

from machine_use.client import Client, Json
from PIL import Image, ImageDraw


def run(mu: Client, inputs: dict[str, Json]) -> dict[str, Json]:
    """Track a target with calibrated feedback and explicit loss handling."""
    calibration = mu.request("calibration_get", reference=inputs["calibration"])
    frames = []
    deadline = time.monotonic() + inputs["duration_s"]
    limit = inputs.get("max_frames")
    iterations = 0
    started = time.monotonic()
    while time.monotonic() < deadline and (limit is None or iterations < limit):
        if "scene" in inputs:
            elapsed = time.monotonic() - started
            angle = elapsed * inputs["angular_speed"]
            mu.call(
                inputs["scene"],
                {
                    "x": inputs["radius_mm"] * math.cos(angle),
                    "y": inputs["radius_mm"] * math.sin(angle),
                    "visible": inputs.get("visible", True),
                    "stale_ms": inputs.get("stale_ms", 0),
                },
            )
        snapshot = mu.call(inputs["camera"], {})
        age = int(time.time() * 1000) - snapshot["captured_at"]
        if age > inputs["max_age_ms"] or age < 0:
            mu.call(inputs["stop"], {}, accept_acknowledgement=True)
            mu.record("stale_observation", {"frame": snapshot["frame"], "age_ms": age})
            raise RuntimeError("Observation is stale; a stop was requested")
        image = Image.open(io.BytesIO(mu.artifact(snapshot["artifact"]))).convert("RGB")
        points = [
            (index % image.width, index // image.width)
            for index, pixel in enumerate(image.getdata())
            if pixel[0] > 180 and pixel[1] < 90 and pixel[2] < 90
        ]
        if len(points) < inputs["minimum_pixels"]:
            mu.call(inputs["stop"], {}, accept_acknowledgement=True)
            mu.record("target_lost", {"frame": snapshot["frame"]})
            raise RuntimeError("Target was lost; a stop was requested")
        center = [sum(point[axis] for point in points) / len(points) for axis in (0, 1)]
        delta = mu.request(
            "calibration_transform", reference=calibration["reference"], point=center
        )
        pose = mu.call(inputs["pose"], {})
        command = {"x": pose["x"] + delta[0], "y": pose["y"] + delta[1]}
        # Recheck freshness after image processing, before submitting any motion.
        if int(time.time() * 1000) - snapshot["captured_at"] > inputs["max_age_ms"]:
            mu.call(inputs["stop"], {}, accept_acknowledgement=True)
            raise RuntimeError("Observation expired during image processing")
        result = mu.call(inputs["motion"], command)
        error = math.hypot(delta[0], delta[1])
        derived = None
        if iterations % inputs["retain_every"] == 0:
            ImageDraw.Draw(image).ellipse(
                (center[0] - 7, center[1] - 7, center[0] + 7, center[1] + 7),
                outline="white",
                width=1,
            )
            output = io.BytesIO()
            image.save(output, format="PNG")
            derived = mu.put(
                output.getvalue(),
                "image/png",
                derived_from=[snapshot["artifact"]],
                metadata={
                    "processing": "red-centroid-v1",
                    "calibration": calibration["reference"],
                    "center": center,
                },
            )["id"]
        frame = {
            "index": iterations,
            "frame": snapshot["frame"],
            "artifact": snapshot["artifact"],
            "derived": derived,
            "captured_at": snapshot["captured_at"],
            "age_ms": age,
            "calibration": calibration["reference"],
            "error_before_mm": error,
            "command": command,
            "observed_pose": result,
        }
        frames.append(frame)
        mu.record("tracking", frame)
        iterations += 1
        time.sleep(inputs["interval_ms"] / 1000)
    mu.call(inputs["stop"], {}, accept_acknowledgement=True)
    report = mu.put(
        json.dumps(frames).encode(),
        "application/json",
        metadata={"kind": "tracking-series"},
    )
    return {
        "frames": iterations,
        "duration_s": time.monotonic() - started,
        "series": report["id"],
        "max_error_before_mm": max(frame["error_before_mm"] for frame in frames),
        "last_error_before_mm": frames[-1]["error_before_mm"],
    }
