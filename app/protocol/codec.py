from __future__ import annotations

import json
from typing import Any, Dict


def encode_message(payload: Dict[str, Any]) -> bytes:
    return (json.dumps(payload, separators=(",", ":")) + "\n").encode("utf-8")


def decode_message(raw: bytes) -> Dict[str, Any]:
    return json.loads(raw.decode("utf-8"))
