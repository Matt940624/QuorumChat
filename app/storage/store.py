from __future__ import annotations

import json
from pathlib import Path

from app.storage.shard_map import ShardMap
from app.types import ChatMessage


class ConversationStore:
    def __init__(self, base_dir: Path, shard_map: ShardMap) -> None:
        self.base_dir = base_dir
        self.base_dir.mkdir(parents=True, exist_ok=True)
        self.shard_map = shard_map

    def append_if_owner(self, local_node_id: int, message: ChatMessage) -> None:
        owner = self.shard_map.owner_for_conversation(message.conversation)
        if owner != local_node_id:
            return
        path = self.base_dir / f"conversation_{message.conversation}.jsonl"
        with path.open("a", encoding="utf-8") as handle:
            handle.write(json.dumps(message.to_dict()) + "\n")

    def read_conversation(self, conversation: str) -> list[dict]:
        path = self.base_dir / f"conversation_{conversation}.jsonl"
        if not path.exists():
            return []
        return [json.loads(line) for line in path.read_text(encoding="utf-8").splitlines() if line.strip()]
