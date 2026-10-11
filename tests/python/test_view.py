import json
import runpy
import time
from pathlib import Path

from conftest import allow
from machine_use.client import Client
from playwright.sync_api import Error, expect, sync_playwright

# The routine stops on any frame older than this limit. Here Chromium shares the runner with it, and
# on a Windows runner a frame that usually takes under 100 ms took 1206 ms and ended the routine.
# Stale frames are covered in test_routines; this limit matches the 10 s the test allows per frame.
VIEW_MAX_AGE_MS = 10000


def test_live_view_reconnects_and_requests_both_cancellation_and_stop(
    controller: dict[str, object],
) -> None:
    agent, operator = controller["agent"], controller["operator"]
    assert isinstance(agent, Client)
    assert isinstance(operator, Client)
    machine = str(controller["machine"])
    helpers = runpy.run_path(str(Path(__file__).resolve().parents[2] / "examples/run_lab.py"))
    routine, inputs = helpers["setup"](agent, machine, 90, VIEW_MAX_AGE_MS)
    allow(operator, machine, [], routine["reference"], routine["input_schema"])
    allow(operator, machine, [inputs["stop"]])
    operation = agent.request(
        "routine_test", reference=routine["reference"], input=inputs, timeout_ms=120000
    )
    view = helpers["publish_view"](agent, operation["id"], machine, inputs["stop"])
    ticket = agent.http.post(f"/views/{view['id']}/ticket")
    ticket.raise_for_status()
    errors: list[str] = []

    def page_error(error: Error) -> None:
        errors.append(str(error))

    with sync_playwright() as playwright:
        with playwright.chromium.launch(headless=True) as browser:
            context = browser.new_context()
            page = context.new_page()
            page.on("pageerror", page_error)
            page.goto(ticket.json()["url"])
            expect(page.locator("#status")).to_contain_text(operation["id"])
            expect(page.locator("#metrics")).to_contain_text("error_before_mm", timeout=30000)
            # The view's CSP forbids eval. Playwright polls a string expression with eval, but not a
            # function, so an expression fails whenever the image is still loading.
            page.wait_for_function(
                "() => document.querySelector('#image').complete"
                " && document.querySelector('#image').naturalWidth > 0"
            )
            first = json.loads(page.locator("#metrics").inner_text())
            assert first["artifact"] and first["frame"] and first["calibration"]
            assert page.locator("#error").inner_text() == ""
            clean_url = page.url
            assert "ticket=" not in clean_url
            page.reload()
            expect(page.locator("#status")).to_contain_text(operation["id"])
            expect(page.locator("#metrics")).to_contain_text("error_before_mm", timeout=10000)
            page.close()

            # The operation continues without a page or client-side polling.
            before = agent.request("events", operation=operation["id"], since=0, limit=1000)
            cursor = before[-1]["sequence"]
            deadline = time.monotonic() + 10
            continued = False
            while time.monotonic() < deadline:
                events = agent.request(
                    "events", operation=operation["id"], since=cursor, limit=1000
                )
                if any(event["kind"] == "procedure.tracking" for event in events):
                    continued = True
                    break
                time.sleep(0.1)
            if not continued:
                stalled = agent.request("operation", id=operation["id"])
                raise AssertionError(
                    "The routine must produce another frame while its view is closed: "
                    f"{stalled['state']}, {stalled['error']}, {events}"
                )
            assert agent.request("operation", id=operation["id"])["state"] == "running"

            page = context.new_page()
            page.on("pageerror", page_error)
            page.goto(clean_url)
            expect(page.locator("#status")).to_contain_text(operation["id"])
            expect(page.locator("#metrics")).to_contain_text("error_before_mm", timeout=10000)
            page.get_by_role("button", name="Request stop").click()
            expect(page.locator("#cancel-result")).to_have_attribute(
                "data-operation", operation["id"], timeout=10000
            )
            expect(page.locator("#stop-result")).to_have_attribute("data-operation", timeout=10000)
            stop_id = page.locator("#stop-result").get_attribute("data-operation")
            assert stop_id and stop_id != operation["id"]
            stopped = agent.wait(stop_id, 15)
            assert stopped["state"] == "completed", stopped
            cancelled = agent.wait(operation["id"], 15)
            assert cancelled["state"] not in ("running", "queued"), cancelled
            events = agent.request("events", operation=operation["id"], since=0, limit=1000)
            assert any(event["kind"] == "cancellation_requested" for event in events)
            pose = agent.call(inputs["pose"], {})
            time.sleep(0.2)
            next_pose = agent.call(inputs["pose"], {})
            assert (pose["x"], pose["y"]) == (next_pose["x"], next_pose["y"])
            expect(page.locator("#stop-results")).to_contain_text(
                "do not establish that physical motion has stopped"
            )
            assert not errors, errors
            context.close()
