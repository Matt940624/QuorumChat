from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING

from app.protocol.messages import envelope
from app.protocol.transport import send_request

if TYPE_CHECKING:
    from app.api.server import QuorumNode


async def heartbeat_loop(node: "QuorumNode") -> None:
    while True:
        await asyncio.sleep(node.config.heartbeat_interval_sec)
        for peer_id in node.registry.all_node_ids():
            if peer_id == node.node_id:
                continue
            peer = node.registry.get(peer_id)
            try:
                await send_request(
                    peer.host,
                    peer.port,
                    envelope(
                        "HEARTBEAT",
                        from_node=node.node_id,
                        leader_id=node.membership.leader_id,
                        term=node.membership.term,
                    ),
                    timeout=0.75,
                )
                await node.report_state()
            except Exception:
                pass


async def failure_detector_loop(node: "QuorumNode") -> None:
    while True:
        await asyncio.sleep(0.5)
        failed = node.membership.detect_failures()
        for failed_id in failed:
            node.log_event(f"node {failed_id} marked dead")
            await node.report_event("heartbeat_timeout", {"dead_node": failed_id})
        if node.membership.leader_id == node.node_id and node.last_announced_leader != node.node_id:
            node.last_announced_leader = node.node_id
            node.log_event(f"node {node.node_id} is now leader for term {node.membership.term}")
            await node.report_event(
                "leader_changed",
                {"leader_id": node.node_id, "term": node.membership.term},
            )
