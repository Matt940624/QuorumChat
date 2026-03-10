from __future__ import annotations


def quorum_size(alive_count: int) -> int:
    return (alive_count // 2) + 1
