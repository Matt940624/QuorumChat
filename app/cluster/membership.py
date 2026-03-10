from __future__ import annotations

import time
from dataclasses import dataclass, field
from typing import Dict, Set

from app.cluster.leader_election import choose_leader


@dataclass
class MembershipState:
    local_node_id: int
    all_nodes: Set[int]
    failure_timeout_sec: float
    alive_nodes: Set[int] = field(default_factory=set)
    last_seen: Dict[int, float] = field(default_factory=dict)
    leader_id: int = 0
    term: int = 1

    def __post_init__(self) -> None:
        now = time.time()
        self.alive_nodes = set(self.all_nodes)
        self.last_seen = {node_id: now for node_id in self.all_nodes}
        self.leader_id = choose_leader(self.alive_nodes)

    def mark_seen(self, node_id: int) -> bool:
        now = time.time()
        was_dead = node_id not in self.alive_nodes
        self.last_seen[node_id] = now
        self.alive_nodes.add(node_id)
        if was_dead:
            self._recompute_leader()
        return was_dead

    def detect_failures(self) -> list[int]:
        now = time.time()
        failed: list[int] = []
        for node_id in list(self.alive_nodes):
            if node_id == self.local_node_id:
                continue
            last = self.last_seen.get(node_id, 0.0)
            if now - last > self.failure_timeout_sec:
                self.alive_nodes.discard(node_id)
                failed.append(node_id)
        if failed:
            self._recompute_leader()
        return failed

    def _recompute_leader(self) -> None:
        new_leader = choose_leader(self.alive_nodes)
        if new_leader != self.leader_id:
            self.leader_id = new_leader
            self.term += 1
