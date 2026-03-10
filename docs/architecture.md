# Architecture

## High-level flow

1. A client sends a message to any node.
2. If that node is not the leader, it forwards the request to the current leader.
3. The leader assigns a monotonically increasing `seq_no`.
4. The leader broadcasts `APPEND` to followers.
5. After quorum acknowledgements, the leader commits the message and persists it.
6. The leader broadcasts `COMMIT` so followers persist the same ordered message.
7. All nodes continuously exchange heartbeats. If the leader dies, the lowest alive node becomes the next leader.

## Components

- `cluster.membership`: heartbeat-driven membership and failure detection
- `cluster.leader_election`: deterministic lowest-id leader election
- `replication.leader`: ordered replication and quorum commit
- `storage.wal`: durable local write-ahead log
- `storage.store`: conversation history files using hash-based ownership

## Important note

This project is intentionally a demo-oriented MVP. It is **not** a full Multi-Paxos implementation, but it is directly inspired by membership, consensus, and DHT ideas from distributed systems coursework.
