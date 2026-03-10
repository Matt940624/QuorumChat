from __future__ import annotations

from dataclasses import dataclass
from typing import Dict

from app.types import ChatMessage


@dataclass
class PendingEntry:
    message: ChatMessage
    acked_nodes: set[int]


class ReplicatedLog:
    def __init__(self) -> None:
        self.next_seq_no = 1
        self.pending_by_seq: Dict[int, PendingEntry] = {}
        self.committed_by_seq: Dict[int, ChatMessage] = {}

    def reserve_seq_no(self) -> int:
        seq = self.next_seq_no
        self.next_seq_no += 1
        return seq

    def add_pending(self, message: ChatMessage, initial_acks: set[int]) -> None:
        self.pending_by_seq[message.seq_no] = PendingEntry(message=message, acked_nodes=set(initial_acks))

    def add_follower_pending(self, message: ChatMessage) -> None:
        self.pending_by_seq[message.seq_no] = PendingEntry(message=message, acked_nodes=set())
        self.next_seq_no = max(self.next_seq_no, message.seq_no + 1)

    def mark_acked(self, seq_no: int, node_id: int) -> int:
        entry = self.pending_by_seq[seq_no]
        entry.acked_nodes.add(node_id)
        return len(entry.acked_nodes)

    def commit(self, seq_no: int) -> ChatMessage:
        entry = self.pending_by_seq.pop(seq_no)
        self.committed_by_seq[seq_no] = entry.message
        self.next_seq_no = max(self.next_seq_no, seq_no + 1)
        return entry.message

    def get_pending_message(self, seq_no: int) -> ChatMessage:
        return self.pending_by_seq[seq_no].message

    def all_committed(self) -> list[ChatMessage]:
        return [self.committed_by_seq[seq] for seq in sorted(self.committed_by_seq)]
