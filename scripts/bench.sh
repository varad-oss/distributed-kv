#!/usr/bin/env bash
# Benchmarks a local cluster of separate processes.
#
#   scripts/bench.sh new        this tree, 3 nodes
#   scripts/bench.sh single     this tree, 1 node (cost of replication)
#   scripts/bench.sh baseline   the original implementation (commit b609ec4)
#   scripts/bench.sh failover   longest write outage when the leader is killed
#   scripts/bench.sh recovery   restart time after kill -9, by amount of data
#
# Run one at a time on an otherwise idle machine. DUR sets seconds per workload.
set -euo pipefail
cd "$(dirname "$0")/.."
MODE=${1:-new} DUR=${DUR:-5}
W=$(mktemp -d)
PIDS=()
trap 'kill -9 "${PIDS[@]}" 2>/dev/null || true; rm -rf "$W"' EXIT
for p in 7401 7402 7403 7501 7502 7503; do
    if (exec 3<>"/dev/tcp/127.0.0.1/$p") 2>/dev/null; then echo "port $p is in use; is another benchmark running?" >&2; exit 1; fi
done
go build -o "$W/" ./cmd/dkv ./cmd/dkv-bench
R=(7401 7402 7403) H=(7501 7502 7503)
EP="127.0.0.1:${H[0]},127.0.0.1:${H[1]},127.0.0.1:${H[2]}"

start_new() { # node count
    local peers="" i
    for ((i = 0; i < $1; i++)); do peers+=",$((i + 1))=127.0.0.1:${R[i]}/127.0.0.1:${H[i]}"; done
    for ((i = 0; i < $1; i++)); do
        "$W/dkv" -id $((i + 1)) -peers "${peers#,}" -data "$W/n$i" 2>>"$W/log$i" & PIDS[i]=$!
        disown
    done
}
start_baseline() {
    local i j peers
    for i in 0 1 2; do
        peers=""
        for j in 0 1 2; do ((i == j)) || peers+=",n$j=127.0.0.1:${R[j]}=127.0.0.1:${H[j]}"; done
        "$W/old" --id=n$i --grpc-addr=127.0.0.1:${R[i]} --http-addr=127.0.0.1:${H[i]} --peers="${peers#,}" --data-dir="$W/n$i" >"$W/log$i" 2>&1 & PIDS[i]=$!
        disown
    done
}
bench() { "$W/dkv-bench" -endpoints "$EP" -duration "${DUR}s" ${EXTRA:-} "$@"; }

case $MODE in
failover)
    start_new 3
    bench -clients 1 -duration 1s -name warmup >/dev/null
    for run in 1 2 3 4 5; do
        bench -clients 8 -duration 5s -name "kill -9 leader #$run" & B=$!
        sleep 3
        for i in 0 1 2; do
            if curl -s "127.0.0.1:${H[i]}/v1/status" | grep -q '"role":"leader"'; then
                kill -9 "${PIDS[i]}"; L=$i
            fi
        done
        wait $B
        peers="1=127.0.0.1:${R[0]}/127.0.0.1:${H[0]},2=127.0.0.1:${R[1]}/127.0.0.1:${H[1]},3=127.0.0.1:${R[2]}/127.0.0.1:${H[2]}"
        "$W/dkv" -id $((L + 1)) -peers "$peers" -data "$W/n$L" 2>>"$W/log$L" & PIDS[L]=$!
        disown
        sleep 1
    done
    ;;
recovery)
    for keys in 20000 100000 250000; do
        start_new 1
        EP="127.0.0.1:${H[0]}"
        bench -load -keys $keys -clients 1 -duration 100ms >/dev/null
        kill -9 "${PIDS[0]}"; sleep .5
        : >"$W/log0"
        start_new 1
        for i in $(seq 200); do grep -q recovered "$W/log0" && break; sleep .05; done
        echo "$keys keys, $(du -sm "$W/n0" | cut -f1) MB on disk: $(grep -o 'took=[^ ]*' "$W/log0")"
        kill -9 "${PIDS[0]}"; sleep .5; rm -rf "$W/n0"
    done
    ;;
baseline)
    # The original degrades as its log grows, so give every workload a fresh
    # cluster and no preload. It acknowledges writes before replicating or
    # storing them, so its write numbers are not for durable writes.
    mkdir "$W/src" && git archive b609ec4 | tar x -C "$W/src"
    (cd "$W/src" && go build -o "$W/old" ./cmd/server)
    EXTRA="-legacy -keys 2000"
    for args in "-clients 1" "-clients 16" "-clients 64" "-clients 256" "-clients 64 -reads 95" "-clients 64 -reads 50"; do
        start_baseline
        sleep 1
        bench $args -name "$args"
        kill -9 "${PIDS[@]}"; sleep .3; rm -rf "$W"/n?
    done
    ;;
*)
    case $MODE in new) start_new 3 ;; single) start_new 1; EP="127.0.0.1:${H[0]}" ;; *) echo "unknown mode $MODE"; exit 2 ;; esac
    KEYS=${KEYS:-20000}
    LOAD=(-load -keys "$KEYS")
    for c in 1 16 64 256; do
        bench ${LOAD[@]+"${LOAD[@]}"} -keys "$KEYS" -clients $c -name "write 128B"
        LOAD=()
    done
    bench -keys "$KEYS" -clients 64 -value 4096 -name "write 4KB"
    for c in 1 64 256; do bench -keys "$KEYS" -clients $c -reads 100 -name "read"; done
    bench -keys "$KEYS" -clients 256 -reads 100 -spread -name "read, all nodes"
    bench -keys "$KEYS" -clients 64 -reads 95 -name "95% read / 5% write"
    bench -keys "$KEYS" -clients 64 -reads 50 -name "50% read / 50% write"
    ps -o rss= -p "$(IFS=,; echo "${PIDS[*]}")" | awk '{printf "node RSS %.0f MB\n", $1/1024}'
    ;;
esac
