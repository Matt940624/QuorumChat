from __future__ import annotations

import asyncio
from typing import Any, Dict

from app.protocol.codec import decode_message, encode_message


async def send_request(host: str, port: int, payload: Dict[str, Any], timeout: float = 2.0) -> Dict[str, Any]:
    reader, writer = await asyncio.wait_for(asyncio.open_connection(host, port), timeout=timeout)
    try:
        writer.write(encode_message(payload))
        await writer.drain()
        raw = await asyncio.wait_for(reader.readline(), timeout=timeout)
        if not raw:
            return {"status": "error", "error": "empty_response"}
        return decode_message(raw)
    finally:
        writer.close()
        await writer.wait_closed()


async def reply(writer: asyncio.StreamWriter, payload: Dict[str, Any]) -> None:
    writer.write(encode_message(payload))
    await writer.drain()
