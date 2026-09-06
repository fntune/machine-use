from machine_use.client import Client


def test_retained_client_cannot_inherit_a_later_execution_context(
    controller: dict[str, object],
) -> None:
    agent = controller["agent"]
    assert isinstance(agent, Client)
    session = agent.request("session_create")
    definition = agent.find(str(controller["machine"]), "state")
    try:
        first = agent.request(
            "execute", session=session["id"], code="previous_mu = mu\n_mu_result = mu.operation"
        )
        first = agent.wait(first["id"], 20)
        assert first["result"] == first["id"]
        second = agent.request(
            "execute",
            session=session["id"],
            code=f"""import httpx
try:
    previous_mu.invoke({definition!r}, {{}})
    refused = False
except httpx.HTTPStatusError as error:
    refused = error.response.status_code == 403
current = mu.invoke({definition!r}, {{}})
mu.wait(current["id"])
_mu_result = {{"refused": refused, "previous": previous_mu.operation,
              "current": mu.operation, "child": current["id"],
              "connection_reused": previous_mu.http is mu.http}}
""",
        )
        second = agent.wait(second["id"], 20)
        assert second["state"] == "completed", second
        assert second["result"]["refused"], "An earlier client's managed call inherits the new root"
        assert second["result"]["previous"] == first["id"]
        assert second["result"]["current"] == second["id"]
        assert second["result"]["connection_reused"]
        child = agent.request("operation", id=second["result"]["child"])
        assert child["parent"] == second["id"]
        assert child["root"] == second["id"]
    finally:
        agent.request("session_close", id=session["id"])
