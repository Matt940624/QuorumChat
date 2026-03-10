from __future__ import annotations

import hashlib


class ShardMap:
    def __init__(self, node_ids: list[int]) -> None:
        self.node_ids = sorted(node_ids)

    def owner_for_conversation(self, conversation: str) -> int:
        digest = hashlib.sha256(conversation.encode("utf-8")).hexdigest()
        value = int(digest[:8], 16)
        return self.node_ids[value % len(self.node_ids)]
