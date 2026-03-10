from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Any, Dict

from app.cluster.heartbeat import failure_detector_loop, heartbeat_loop
from app.cluster.membership import MembershipState
from app.cluster.node_registry import NodeRegistry
from app.protocol.messages import envelope
from app.protocol.transport import reply, send_request
from app.replication.follower import chat_message_from_dict
from app.replication.leader import replicate_client_message
from app.replication.log import ReplicatedLog
from app.settings import ClusterConfig
from app.storage.shard_map import ShardMap
from app.storage.store import ConversationStore
from app.storage.wal import WriteAheadLog
from app.types import ChatMessage


class QuorumNode:
    def __init__(self, config: ClusterConfig, node_id: int) -> None:
        self.config = config
        self.node_id = node_id
        self.registry = NodeRegistry(config)
        self.node_cfg = self.registry.get(node_id)
        self.membership = MembershipState(
            local_node_id=node_id,
            all_nodes=set(self.registry.all_node_ids()),
            failure_timeout_sec=config.failure_timeout_sec,
        )
        self.rlog = ReplicatedLog()
        self.last_announced_leader = self.membership.leader_id

        data_dir = Path(self.node_cfg.data_dir)
        self.wal = WriteAheadLog(data_dir / "replicated_log.jsonl")
        self.store = ConversationStore(data_dir / "conversations", ShardMap(self.registry.all_node_ids()))
        self._restore_from_wal()

    def _restore_from_wal(self) -> None:
        for message in self.wal.load():
            self.rlog.committed_by_seq[message.seq_no] = message
            self.rlog.next_seq_no = max(self.rlog.next_seq_no, message.seq_no + 1)
            self.store.append_if_owner(self.node_id, message)

    def persist_message(self, message: ChatMessage) -> None:
        self.wal.append(message)
        self.store.append_if_owner(self.node_id, message)

    def log_event(self, message: str) -> None:
        print(f"[node {self.node_id}] {message}", flush=True)

    async def start(self) -> None:
        server = await asyncio.start_server(self.handle_connection, self.node_cfg.host, self.node_cfg.port)
        self.log_event(
            f"started at {self.node_cfg.host}:{self.node_cfg.port} leader={self.membership.leader_id} term={self.membership.term}"
        )
        async with server:
            await asyncio.gather(server.serve_forever(), heartbeat_loop(self), failure_detector_loop(self))

    async def handle_connection(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            raw = await reader.readline()
            if not raw:
                await reply(writer, envelope("ERROR", status="error", error="empty_request"))
                return
            import json
            payload: Dict[str, Any] = json.loads(raw.decode("utf-8"))
            response = await self.handle_message(payload)
            await reply(writer, response)
        except Exception as exc:  # pragma: no cover - demo server guardrail
            await reply(writer, envelope("ERROR", status="error", error=str(exc)))
        finally:
            writer.close()
            await writer.wait_closed()

    async def handle_message(self, payload: Dict[str, Any]) -> Dict[str, Any]:
        message_type = payload["type"]

        if message_type == "HEARTBEAT":
            from_node = int(payload["from_node"])
            revived = self.membership.mark_seen(from_node)
            leader_hint = int(payload.get("leader_id", self.membership.leader_id))
            if leader_hint in self.membership.alive_nodes and leader_hint < self.membership.leader_id:
                self.membership.leader_id = leader_hint
            if revived:
                self.log_event(f"node {from_node} revived")
            return envelope("HEARTBEAT_ACK", status="ok", leader_id=self.membership.leader_id, term=self.membership.term)

        if message_type == "CLIENT_SEND":
            if self.membership.leader_id != self.node_id:
                leader = self.registry.get(self.membership.leader_id)
                forwarded = await send_request(
                    leader.host,
                    leader.port,
                    envelope(
                        "FORWARD_TO_LEADER",
                        conversation=payload["conversation"],
                        sender=payload["sender"],
                        text=payload["text"],
                        from_node=self.node_id,
                    ),
                    timeout=4.0,
                )
                return forwarded
            committed = await replicate_client_message(
                self,
                conversation=payload["conversation"],
                sender=payload["sender"],
                text=payload["text"],
            )
            return envelope("CLIENT_SEND_ACK", status="ok", committed=committed.to_dict(), leader_id=self.node_id)

        if message_type == "FORWARD_TO_LEADER":
            if self.membership.leader_id != self.node_id:
                return envelope("FORWARD_REJECTED", status="error", error="not_leader", leader_id=self.membership.leader_id)
            committed = await replicate_client_message(
                self,
                conversation=payload["conversation"],
                sender=payload["sender"],
                text=payload["text"],
            )
            return envelope("FORWARD_ACK", status="ok", committed=committed.to_dict(), leader_id=self.node_id)

        if message_type == "APPEND":
            from_node = int(payload["from_node"])
            self.membership.mark_seen(from_node)
            message = chat_message_from_dict(payload["message"])
            self.rlog.add_follower_pending(message)
            return envelope("APPEND_ACK", status="ok", seq_no=message.seq_no, node_id=self.node_id)

        if message_type == "COMMIT":
            seq_no = int(payload["seq_no"])
            committed = self.rlog.commit(seq_no)
            self.persist_message(committed)
            return envelope("COMMIT_ACK", status="ok", seq_no=seq_no)

        if message_type == "STATUS":
            return envelope(
                "STATUS_ACK",
                status="ok",
                node_id=self.node_id,
                leader_id=self.membership.leader_id,
                term=self.membership.term,
                alive_nodes=sorted(self.membership.alive_nodes),
                committed=[msg.to_dict() for msg in self.rlog.all_committed()],
            )

        return envelope("UNKNOWN", status="error", error=f"unknown message type: {message_type}")
