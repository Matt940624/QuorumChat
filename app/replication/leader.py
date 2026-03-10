from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING

from app.protocol.messages import envelope
from app.protocol.transport import send_request
from app.replication.commit import quorum_size
from app.types import ChatMessage

if TYPE_CHECKING:
    from app.api.server import QuorumNode


async def replicate_client_message(
    node: "QuorumNode",
    conversation: str,
    sender: str,
    text: str,
) -> ChatMessage:
    seq_no = node.rlog.reserve_seq_no()
    message = ChatMessage(
        conversation=conversation,
        sender=sender,
        text=text,
        seq_no=seq_no,
        term=node.membership.term,
        leader_id=node.node_id,
    )
    node.rlog.add_pending(message, initial_acks={node.node_id})
    await node.report_event(
        "append_sent",
        {
            "seq_no": seq_no,
            "conversation": conversation,
            "sender": sender,
        },
    )

    alive_peers = [peer_id for peer_id in sorted(node.membership.alive_nodes) if peer_id != node.node_id]
    append_payload = envelope("APPEND", from_node=node.node_id, message=message.to_dict())

    async def send_append(peer_id: int) -> tuple[int, bool]:
        peer = node.registry.get(peer_id)
        try:
            response = await send_request(
                peer.host,
                peer.port,
                append_payload,
                timeout=node.config.append_timeout_sec,
            )
            return peer_id, response.get("status") == "ok"
        except Exception:
            return peer_id, False

    results = await asyncio.gather(*(send_append(peer_id) for peer_id in alive_peers), return_exceptions=False)
    for peer_id, ok in results:
        if ok:
            node.rlog.mark_acked(seq_no, peer_id)
            await node.report_event(
                "append_acked",
                {"seq_no": seq_no, "from_node": peer_id},
            )

    required = quorum_size(len(node.membership.alive_nodes))
    ack_count = len(node.rlog.pending_by_seq[seq_no].acked_nodes)
    if ack_count < required:
        node.rlog.pending_by_seq.pop(seq_no, None)
        raise RuntimeError(f"failed to reach quorum for seq {seq_no}: {ack_count}/{required}")

    committed = node.rlog.commit(seq_no)
    node.persist_message(committed)
    await node.report_event(
        "message_committed",
        {"message": committed.to_dict(), "node_id": node.node_id},
    )

    commit_payload = envelope("COMMIT", from_node=node.node_id, seq_no=seq_no)
    await asyncio.gather(
        *(send_request(node.registry.get(peer_id).host, node.registry.get(peer_id).port, commit_payload, timeout=1.0)
          for peer_id, ok in results if ok),
        return_exceptions=True,
    )
    node.log_event(f"committed seq={seq_no} conversation={conversation} sender={sender}")
    return committed
