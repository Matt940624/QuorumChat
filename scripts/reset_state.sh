#!/usr/bin/env bash
set -euo pipefail
rm -f data/node1/replicated_log.jsonl data/node2/replicated_log.jsonl data/node3/replicated_log.jsonl
rm -rf data/node1/conversations data/node2/conversations data/node3/conversations
mkdir -p data/node1 data/node2 data/node3
