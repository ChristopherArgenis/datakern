from __future__ import annotations

import pytest

from datakern.telemetry import TelemetryServer, TelemetryStream

pytestmark = pytest.mark.integration


def test_server_registers_streams():
    server = TelemetryServer()
    server.register(TelemetryStream("audio"))
    with pytest.raises(ValueError):
        server.register(TelemetryStream("audio"))


@pytest.mark.skip(reason="WebSocket transport is delivered in Bloque 3")
def test_end_to_end_websocket_stream():  # pragma: no cover
    ...
