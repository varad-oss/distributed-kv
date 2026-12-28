#!/bin/bash
# live reproduction against the original binary. $1=binary $2=workdir
BIN=$1; W=$2; rm -rf $W; mkdir -p $W; cd $W
P=(0 7001 7002 7003); H=(0 7101 7102 7103); PID=(0 0 0 0)
start(){ local i=$1 peers=""; for j in 1 2 3; do [ $j != $i ] && peers="$peers,node$j=127.0.0.1:${P[$j]}=127.0.0.1:${H[$j]}"; done
 $BIN --id=node$i --grpc-addr=127.0.0.1:${P[$i]} --http-addr=127.0.0.1:${H[$i]} --peers=${peers#,} --data-dir=$W/n$i >>$W/n$i.log 2>&1 & PID[$i]=$!; }
leader(){ for t in $(seq 50); do for i in $*; do curl -s -m1 127.0.0.1:${H[$i]}/cluster/status | grep -q '"state":"Leader"' && { echo $i; return; }; done; sleep .1; done; echo 0; }
trap 'kill -CONT ${PID[@]:1} 2>/dev/null; kill -9 ${PID[@]:1} 2>/dev/null' EXIT
for i in 1 2 3; do start $i; done; sleep 1
L=$(leader 1 2 3); F=(); for i in 1 2 3; do [ $i != $L ] && F+=($i); done
echo "leader=node$L followers=${F[*]}"
echo "--- follower redirect:"; curl -s -o /dev/null -w '%{http_code}\n' 127.0.0.1:${H[${F[0]}]}/kv/x;  curl -s 127.0.0.1:${H[${F[1]}]}/kv/x
echo "--- E1: freeze both followers, write to leader, kill -9 leader, thaw followers"
curl -s -X PUT -d precious 127.0.0.1:${H[$L]}/kv/warm; sleep .5
kill -STOP ${PID[${F[0]}]} ${PID[${F[1]}]}
curl -s -m3 -o /dev/null -w 'PUT status with no quorum: %{http_code}\n' -X PUT -d precious 127.0.0.1:${H[$L]}/kv/acct
kill -9 ${PID[$L]}; wait ${PID[$L]} 2>/dev/null; kill -CONT ${PID[${F[0]}]} ${PID[${F[1]}]}; sleep 2
N=$(leader ${F[*]}); curl -s -w 'GET acct from new leader node'$N': %{http_code}\n' 127.0.0.1:${H[$N]}/kv/acct
start $L; sleep 1
echo "--- E2: isolated leader serves stale reads"
L=$(leader 1 2 3); F=(); for i in 1 2 3; do [ $i != $L ] && F+=($i); done
curl -s -X PUT -d v1 127.0.0.1:${H[$L]}/kv/s; sleep .5
kill -STOP ${PID[$L]}; sleep 1.5; N=$(leader ${F[*]}); curl -s -X PUT -d v2 -w 'PUT s=v2 via node'$N': %{http_code}\n' 127.0.0.1:${H[$N]}/kv/s; sleep .5
kill -STOP ${PID[${F[0]}]} ${PID[${F[1]}]}; kill -CONT ${PID[$L]}; sleep 1
curl -s -m2 -w '  <- GET s from old leader (isolated 1s) %{http_code}\n' 127.0.0.1:${H[$L]}/kv/s
