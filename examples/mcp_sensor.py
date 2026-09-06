"""An MCP connector in Python; a small board only needs the wrapped protocol."""

from mcp.server.fastmcp import FastMCP


def main() -> None:
    server = FastMCP("Example sensor")
    settings = {"gain": 1.0}

    @server.tool()
    def measure() -> dict[str, float]:
        """Read a deterministic sensor measurement."""
        return {"measurement": 2.5 * settings["gain"]}

    @server.tool()
    def gain(value: float) -> dict[str, float]:
        """Set gain within the sensor's absolute limit."""
        if not 0 <= value <= 4:
            raise ValueError("Gain must be in [0, 4]")
        settings["gain"] = value
        return settings.copy()

    server.run(transport="stdio")


if __name__ == "__main__":
    main()
