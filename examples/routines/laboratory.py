from machine_use.client import Client, Json


def run(mu: Client, inputs: dict[str, Json]) -> dict[str, Json]:
    """Coordinate motion, gripping, imaging, and a measured parameter search."""
    mu.call(inputs["motion"], {"x": inputs["pickup"][0], "y": inputs["pickup"][1]})
    mu.call(inputs["grip"], {"closed": True})
    mu.call(inputs["motion"], {"x": inputs["destination"][0], "y": inputs["destination"][1]})
    mu.call(inputs["grip"], {"closed": False})
    snapshot = mu.call(inputs["camera"], {})
    trials = []
    current, step, best = 0.0, 2.0, None
    for iteration in range(inputs["iterations"]):
        mu.call(inputs["rate"], {"rate": current})
        measured = mu.call(inputs["measure"], {})
        trial = {"index": iteration, "rate": current, "bubbles": measured["bubbles"]}
        trials.append(trial)
        if best is None or trial["bubbles"] < best["bubbles"]:
            best = trial
            next_rate = min(inputs["max_rate"], current + step)
        else:
            step /= 2
            next_rate = max(0, best["rate"] - step)
        mu.record(
            "iteration",
            {
                "parameters": {"rate": current},
                "measurement": measured,
                "next_action": {"rate": next_rate},
            },
        )
        current = next_rate
    mu.call(inputs["rate"], {"rate": best["rate"]})
    final = mu.call(inputs["measure"], {})
    return {
        "baseline": trials[0]["bubbles"],
        "best": best,
        "final": final,
        "image": snapshot["artifact"],
        "improvement": trials[0]["bubbles"] - final["bubbles"],
    }
