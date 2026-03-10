from __future__ import annotations

import json
from pathlib import Path
from typing import Iterable

from app.types import ChatMessage


class WriteAheadLog:
    def __init__(self, path: Path) -> None:
        self.path = path
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.path.touch(exist_ok=True)

    def append(self, message: ChatMessage) -> None:
        with self.path.open("a", encoding="utf-8") as handle:
            handle.write(json.dumps(message.to_dict()) + "\n")

    def load(self) -> list[ChatMessage]:
        messages: list[ChatMessage] = []
        for raw in self.path.read_text(encoding="utf-8").splitlines():
            if not raw.strip():
                continue
            payload = json.loads(raw)
            messages.append(ChatMessage(**payload))
        return messages
