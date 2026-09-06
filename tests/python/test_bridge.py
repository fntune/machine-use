import asyncio

from conftest import allow
from machine_use.client import Client
from mcp import ClientSession, StdioServerParameters
from mcp.client.stdio import stdio_client


async def submit_through_bridge(
    controller: dict[str, object], definition: dict[str, object]
) -> str:
    parameters = StdioServerParameters(
        command=str(controller["binary"]),
        args=["--config", str(controller["config"]), "mcp"],
    )
    async with stdio_client(parameters) as (reader, writer):
        async with ClientSession(reader, writer) as session:
            await session.initialize()
            tools = await session.list_tools()
            assert [tool.name for tool in tools.tools] == [
                "machine_use_call",
                "machine_use_describe",
                "machine_use_image",
                "machine_use_search",
            ]
            hints = {
                tool.name: (
                    tool.annotations.readOnlyHint,
                    tool.annotations.idempotentHint,
                    tool.annotations.openWorldHint,
                )
                for tool in tools.tools
            }
            assert hints == {
                "machine_use_call": (None, None, False),
                "machine_use_describe": (True, True, False),
                "machine_use_image": (True, True, False),
                "machine_use_search": (True, True, False),
            }
            invalid = await session.call_tool("machine_use_describe", arguments={"method": False})
            assert invalid.isError
            assert invalid.structuredContent["code"] == "invalid_input"
            response = await session.call_tool(
                "machine_use_call",
                arguments={
                    "method": "invoke",
                    "params": {
                        "definition": definition,
                        "input": {"x": 3, "y": 4, "duration_ms": 2000},
                        "timeout_ms": 10000,
                    },
                },
            )
            assert not response.isError
            operation = response.structuredContent["value"]
            assert operation["state"] in {"queued", "running"}
            return operation["id"]


def test_stdio_bridge_disconnect_leaves_controller_operation_running(
    controller: dict[str, object],
) -> None:
    agent, operator = controller["agent"], controller["operator"]
    assert isinstance(agent, Client)
    assert isinstance(operator, Client)
    machine = str(controller["machine"])
    definition = agent.find(machine, "move")
    allow(operator, machine, [definition])
    operation = asyncio.run(submit_through_bridge(controller, definition))
    completed = agent.wait(operation, timeout=10)
    assert completed["id"] == operation
    assert completed["state"] == "completed"
    assert agent.request("events", operation=operation, since=0, limit=100)
    assert agent.request("machines")
