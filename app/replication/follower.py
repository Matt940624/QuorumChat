from __future__ import annotations

from app.types import ChatMessage


def chat_message_from_dict(payload: dict) -> ChatMessage:
    return ChatMessage(
        conversation=payload["conversation"],
        sender=payload["sender"],
        text=payload["text"],
        seq_no=payload["seq_no"],
        term=payload["term"],
        leader_id=payload["leader_id"],
    )
