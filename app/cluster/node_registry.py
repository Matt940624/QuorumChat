from __future__ import annotations

from app.settings import ClusterConfig, NodeConfig


class NodeRegistry:
    def __init__(self, config: ClusterConfig) -> None:
        self.config = config
        self._node_map = config.node_map

    def get(self, node_id: int) -> NodeConfig:
        return self._node_map[node_id]

    def all_node_ids(self) -> list[int]:
        return sorted(self._node_map)
