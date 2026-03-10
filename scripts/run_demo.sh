#!/usr/bin/env bash
set -euo pipefail

python -m app.main node --config configs/cluster.local.json --node-id 1 &
PID1=$!
python -m app.main node --config configs/cluster.local.json --node-id 2 &
PID2=$!
python -m app.main node --config configs/cluster.local.json --node-id 3 &
PID3=$!

cleanup() {
  kill $PID1 $PID2 $PID3 2>/dev/null || true
}
trap cleanup EXIT

sleep 3
python -m app.main send --config configs/cluster.local.json --node-id 2 --conversation general --sender alice --text "hello"
python -m app.main send --config configs/cluster.local.json --node-id 3 --conversation general --sender bob --text "hi"
python -m app.main show-log --config configs/cluster.local.json --node-id 1
kill $PID1
sleep 4
python -m app.main send --config configs/cluster.local.json --node-id 2 --conversation general --sender alice --text "still works"
python -m app.main show-log --config configs/cluster.local.json --node-id 2
