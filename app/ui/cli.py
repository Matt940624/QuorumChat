from __future__ import annotations

from app.types import ChatMessage


def render_log(messages: list[ChatMessage]) -> str:
    if not messages:
        return "<empty log>"
    lines = []
    for message in messages:
        lines.append(
            f"seq={message.seq_no} term={message.term} leader={message.leader_id} "
            f"conversation={message.conversation} sender={message.sender} text={message.text}"
        )
    return "\n".join(lines)
