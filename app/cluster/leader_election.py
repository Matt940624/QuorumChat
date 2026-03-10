from __future__ import annotations


def choose_leader(alive_node_ids: set[int]) -> int:
    if not alive_node_ids:
        raise RuntimeError("no alive nodes available for leader election")
    return min(alive_node_ids)
