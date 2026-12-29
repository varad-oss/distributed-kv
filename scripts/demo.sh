#!/usr/bin/env bash
# Starts three nodes, writes, kills the leader with kill -9 and shows that the
# data is still there and that writes go on. Uses ports 7101-7103 and 8101-8103
# and a temporary directory, and stops and removes only what it created.
set -euo pipefail
cd "$(dirname "$0")/.."
D=$(mktemp -d)
PEERS="1=localhost:7101/localhost:8101,2=localhost:7102/localhost:8102,3=localhost:7103/localhost:8103"
PIDS=(0 0 0 0)
cleanup() {
    for p in "${PIDS[@]}"; do
        [ "$p" = 0 ] || kill -9 "$p" 2>/dev/null || true
        while [ "$p" != 0 ] && kill -0 "$p" 2>/dev/null; do sleep .05; done
    done
    rm -rf "$D"
}
trap cleanup EXIT
go build -o "$D/bin/" ./cmd/dkv ./cmd/dkvctl
for p in 8101 8102 8103; do
    if curl -s -o /dev/null -m1 "localhost:$p/healthz"; then echo "port $p is in use" >&2; exit 1; fi
done

start() {
    "$D/bin/dkv" -id "$1" -peers "$PEERS" -data "$D/$1" 2>>"$D/log$1" &
    PIDS[$1]=$!
    disown
}
dkvctl() { "$D/bin/dkvctl" -endpoints localhost:8101,localhost:8102,localhost:8103 "$@"; }
say() { printf '\n# %s\n' "$*"; }
run() { echo "\$ $*"; "$@"; }
leader() {
    local n
    for _ in $(seq 200); do
        for n in 1 2 3; do
            if curl -s -m1 "localhost:810$n/v1/status" | grep -q '"role":"leader"'; then echo "$n"; return; fi
        done
        sleep .05
    done
    echo "no leader" >&2
    return 1
}

echo "# three nodes, every write on disk on a majority before it is acknowledged"
for i in 1 2 3; do start $i; done
L=$(leader)
run dkvctl put balance 100
run dkvctl cas balance "$(dkvctl get balance 2>&1 >/dev/null | awk '{print $2}')" 75

say "node $L is the leader: kill it without warning"
echo "\$ kill -9 <node $L>"
kill -9 "${PIDS[$L]}"
PIDS[$L]=0

say "the next write waits for the election, then succeeds"
TIMEFORMAT='(%2R s)'
time run dkvctl put status working
N=$(leader)
say "node $N leads now, and nothing was lost"
run dkvctl get balance

say "node $L restarts, catches up and serves reads itself"
start "$L"
for _ in $(seq 100); do curl -sf -m1 -o /dev/null "localhost:810$L/readyz" && break; sleep .05; done
echo "\$ curl localhost:810$L/v1/kv/status"
curl -sf "localhost:810$L/v1/kv/status"
echo
