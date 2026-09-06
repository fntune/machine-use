import base64
import copy
import os
import time
from collections.abc import Mapping
from typing import Self

import httpx

type Json = None | bool | int | float | str | list[Json] | dict[str, Json]


class OperationError(RuntimeError):
    """Retain the operation when execution needs intervention."""

    def __init__(self, operation: dict[str, Json]) -> None:
        self.operation = operation
        super().__init__(
            f"Operation {operation['id']}: {operation['state']}: {operation.get('error')}"
        )


def _object(value: Json) -> dict[str, Json]:
    if not isinstance(value, dict):
        raise TypeError("The controller response must be a JSON object")
    return value


class Client:
    """Reuse a connection to the controller without retrying dispatched actions."""

    def __init__(self, url: str, token: str, session: str | None = None) -> None:
        self.session = session
        self.operation: str | None = None
        self.root: str | None = None
        self.http = httpx.Client(
            base_url=url,
            headers={"Authorization": f"Bearer {token.strip()}"},
            timeout=httpx.Timeout(70, connect=5),
        )

    @classmethod
    def from_env(cls) -> Self:
        """Connect with private credentials supplied by the worker backend."""
        return cls(
            os.environ["MACHINE_USE_URL"],
            os.environ["MACHINE_USE_TOKEN"],
            os.environ.get("MACHINE_USE_SESSION"),
        )

    def request(self, method: str, **params: Json) -> Json:
        """Call one typed method; schema discovery uses the describe method."""
        headers = {"X-Machine-Use-Execution": self.operation} if self.operation else {}
        response = self.http.post(
            "/api", json={"method": method, "params": params}, headers=headers
        )
        response.raise_for_status()
        return _object(response.json())["value"]

    def in_execution(self, operation: str, root: str) -> Self:
        """Bind a client to one execution while retaining the shared HTTP connection."""
        client = copy.copy(self)
        client.operation = operation
        client.root = root
        return client

    def definitions(self, machine: str | None = None) -> list[dict[str, Json]]:
        """Retrieve current capability definitions for a machine."""
        value = self.request("definitions", machine=machine)
        if not isinstance(value, list):
            raise TypeError("Definitions must be a JSON array")
        return [_object(item) for item in value]

    def find(self, machine: str, key: str) -> dict[str, Json]:
        """Select one capability and return its exact version."""
        found = [
            item for item in self.definitions(machine) if _object(item["capability"])["key"] == key
        ]
        if len(found) != 1:
            raise ValueError(f"Expected one capability {key}, found {len(found)}")
        return _object(found[0]["reference"])

    def invoke(
        self,
        definition: Mapping[str, Json],
        inputs: Json,
        timeout_ms: int = 30000,
        completion: list[Json] | None = None,
    ) -> dict[str, Json]:
        """Submit once and return the existing operation identifier."""
        return _object(
            self.request(
                "invoke",
                definition=dict(definition),
                input=inputs,
                timeout_ms=timeout_ms,
                completion=completion or [],
            )
        )

    def wait(self, operation: str, timeout: float = 60) -> dict[str, Json]:
        """Wait for a result or a required decision without issuing another action."""
        deadline = time.monotonic() + timeout
        while True:
            remaining = max(0, deadline - time.monotonic())
            result = _object(
                self.request("wait", id=operation, timeout_ms=min(60000, int(remaining * 1000)))
            )
            if result["state"] not in ("queued", "running") or remaining <= 0:
                return result

    def call(
        self,
        definition: Mapping[str, Json],
        inputs: Json,
        timeout_ms: int = 30000,
        *,
        accept_acknowledgement: bool = False,
    ) -> Json:
        """Execute and require completion unless acknowledgement is explicitly accepted."""
        submitted = self.invoke(definition, inputs, timeout_ms)
        operation = self.wait(str(submitted["id"]), timeout_ms / 1000 + 5)
        accepted = ("completed", "acknowledged") if accept_acknowledgement else ("completed",)
        if operation["state"] not in accepted:
            raise OperationError(operation)
        return operation["result"]

    def artifact(self, artifact: str) -> bytes:
        """Retrieve binary data outside the calling model's context."""
        response = self.http.get(f"/artifacts/{artifact}")
        response.raise_for_status()
        return response.content

    def put(
        self,
        data: bytes,
        mime: str,
        operation: str | None = None,
        derived_from: list[Json] | None = None,
        metadata: Json = None,
    ) -> dict[str, Json]:
        """Retain a small artifact and its derivation references."""
        return _object(
            self.request(
                "artifact_put",
                mime=mime,
                base64=base64.b64encode(data).decode("ascii"),
                operation=operation or self.operation,
                derived_from=derived_from or [],
                metadata=metadata,
            )
        )

    def record(self, kind: str, data: Json) -> Json:
        """Append iteration parameters, observations, metrics, and actions to this operation."""
        if self.operation is None:
            raise ValueError("Recording an iteration requires an active operation")
        return self.request("event_append", operation=self.operation, kind=kind, data=data)

    def save(self, name: str, value: Json) -> Json:
        """Save explicit data that survives kernel loss."""
        if self.session is None:
            raise ValueError("Saving data requires a session")
        return self.request("data_save", session=self.session, name=name, value=value)

    def load(self, name: str) -> Json:
        """Read saved data without replaying code."""
        if self.session is None:
            raise ValueError("Loading data requires a session")
        return self.request("data_get", session=self.session, name=name)

    def close(self) -> None:
        """Close this client's connection; controller operations continue."""
        self.http.close()

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()
