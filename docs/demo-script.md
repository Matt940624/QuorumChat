# Suggested demo script

## Start
Run node 1, 2, and 3.

Explain:
"All nodes exchange heartbeats and maintain the same view of alive members. The lowest alive node is the leader."

## Send messages
Send two messages through follower nodes.

Explain:
"Followers forward writes to the leader. The leader assigns an ordered sequence number and replicates the message to followers before commit."

## Show consistency
Run `show-log` against all three nodes.

Explain:
"All replicas agree on the same ordered log."

## Fail leader
Kill node 1. Wait ~3 seconds.

Explain:
"The remaining nodes detect leader failure through missed heartbeats, then elect the next lowest alive node as leader."

## Send another message
Send one more message through node 2.

Explain:
"The cluster continues serving writes after failover."
