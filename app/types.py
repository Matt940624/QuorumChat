from __future__ import annotations

from dataclasses import dataclass, asdict
from typing import Any, Dict


@dataclass
class ChatMessage:
    conversation: str
    sender: str
    text: str
    seq_no: int
    term: int
    leader_id: int

    def to_dict(self) -> Dict[str, Any]:
        return asdict(self)
