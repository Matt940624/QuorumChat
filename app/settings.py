from __future__ import annotations

import json
from dataclasses import dataclass
from pathlib import Path
from typing import Dict, List


@dataclass(frozen=True)
class NodeConfig:
    id: int
    host: str
    port: int
    data_dir: str


@dataclass(frozen=True)
class ClusterConfig:
    heartbeat_interval_sec: float
    failure_timeout_sec: float
    append_timeout_sec: float
    nodes: List[NodeConfig]

    @property
    def node_map(self) -> Dict[int, NodeConfig]:
        return {node.id: node for node in self.nodes}



def load_config(path: str | Path) -> ClusterConfig:
    payload = json.loads(Path(path).read_text())
    nodes = [NodeConfig(**item) for item in payload["nodes"]]
    return ClusterConfig(
        heartbeat_interval_sec=payload.get("heartbeat_interval_sec", 1.0),
        failure_timeout_sec=payload.get("failure_timeout_sec", 3.0),
        append_timeout_sec=payload.get("append_timeout_sec", 2.0),
        nodes=nodes,
    )
