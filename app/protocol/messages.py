from __future__ import annotations

from typing import Any, Dict


def envelope(message_type: str, **payload: Any) -> Dict[str, Any]:
    return {"type": message_type, **payload}
