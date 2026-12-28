#!/usr/bin/env bash
# Starts the compose cluster, kills the leader's container, and checks that
# acknowledged data survives and the node rejoins. Uses its own project name
# and removes only what it created.
set -euo pipefail
cd "$(dirname "$0")/.."
dc() { docker compose -p dkv-smoke "$@"; }
trap 'dc down -v >/dev/null 2>&1' EXIT
dc up -d --wait ${BUILD_FLAG---build}
leader() {
    local i n
    for i in $(seq 100); do
        for n in 1 2 3; do
            if curl -s -m1 "localhost:800$n/v1/status" | grep -q '"role":"leader"'; then echo "$n"; return; fi
        done
        sleep .1
    done
    echo "no leader" >&2; return 1
}
L=$(leader)
for i in $(seq 50); do curl -sfL -o /dev/null -X PUT -d "v$i" "localhost:800$L/v1/kv/k$i"; done
echo "wrote 50 keys through node$L; killing it"
dc kill -s KILL "node$L"
N=$(leader)
[ "$N" != "$L" ]
for i in $(seq 50); do [ "$(curl -sfL "localhost:800$N/v1/kv/k$i")" = "v$i" ] || { echo "lost k$i"; exit 1; }; done
echo "node$N leads and has all 50 keys"
curl -sfL -o /dev/null -X PUT -d after "localhost:800$N/v1/kv/after"
dc up -d --wait --no-build
for i in $(seq 100); do
    [ "$(curl -s "localhost:800$L/v1/kv/after?consistency=stale")" = after ] && { echo "node$L rejoined and caught up"; exit 0; }
    sleep .1
done
echo "node$L did not catch up"; exit 1
