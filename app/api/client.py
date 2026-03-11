from __future__ import annotations

import asyncio
from typing import Any, Dict

from app.protocol.messages import envelope
from app.protocol.transport import send_request
from app.settings import ClusterConfig


async def send_chat_message(
    config: ClusterConfig,
    node_id: int,
    conversation: str,
    sender: str,
    text: str,
) -> Dict[str, Any]:
    target = config.node_map[node_id]
    return await send_request(
        target.host,
        target.port,
        envelope(
            "CLIENT_SEND",
            conversation=conversation,
            sender=sender,
            text=text,
        ),
        timeout=4.0,
    )


async def fetch_status(config: ClusterConfig, node_id: int) -> Dict[str, Any]:
    target = config.node_map[node_id]
    return await send_request(target.host, target.port, envelope("STATUS"), timeout=2.0)


async def send_crash_command(config: ClusterConfig, node_id: int) -> Dict[str, Any]:
    target = config.node_map[node_id]
    return await send_request(
        target.host,
        target.port,
        envelope("CRASH_NODE"),
        timeout=2.0,
    )