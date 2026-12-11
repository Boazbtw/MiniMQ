"""Newline-delimited JSON framing over asyncio TCP streams."""

import asyncio
import json
from typing import Any

MAX_FRAME_BYTES = 1024 * 1024  # 1 MiB


class ProtocolError(Exception):
    """Raised on malformed or oversized TCP frames."""


async def write_frame(writer: asyncio.StreamWriter, payload: dict[str, Any]) -> None:
    """Serialize ``payload`` as a single JSON line and flush to the TCP stream."""
    encoded = (json.dumps(payload, separators=(",", ":")) + "\n").encode("utf-8")
    if len(encoded) > MAX_FRAME_BYTES:
        raise ProtocolError(f"Frame exceeds {MAX_FRAME_BYTES} bytes")
    writer.write(encoded)
    await writer.drain()


async def read_frame(reader: asyncio.StreamReader) -> dict[str, Any] | None:
    """Read and decode a single JSON line frame. Returns None on clean EOF."""
    try:
        raw = await reader.readline()
    except ValueError as exc:
        raise ProtocolError("Frame exceeds StreamReader line buffer") from exc

    if not raw:
        return None
    if len(raw) > MAX_FRAME_BYTES:
        raise ProtocolError(f"Frame exceeds {MAX_FRAME_BYTES} bytes")

    try:
        decoded = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ProtocolError("Malformed JSON frame") from exc

    if not isinstance(decoded, dict):
        raise ProtocolError("JSON frame must be an object")
    return decoded
