#!/usr/bin/env bash
set -euo pipefail
repo_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
run_dir="${1:?usage: r03_start.sh /absolute/new-run-directory}"
[[ "$run_dir" = /* ]] || { echo 'run directory must be absolute' >&2; exit 2; }
[[ ! -e "$run_dir" ]] || { echo 'use a new run directory; existing state is never overwritten' >&2; exit 2; }
command -v jq >/dev/null
: "${XPLORE_HISTORY_DSN:?set history DSN in environment}"
export XPLORE_HISTORY_DSN
store="${XPLORE_HISTORY_STORE:-mysql}"
[[ "$store" = mysql || "$store" = postgres ]] || { echo 'UNSUPPORTED history store' >&2; exit 2; }
transport="${XPLORE_LIVE:-redis_pubsub}"
[[ "$transport" = redis_pubsub || "$transport" = direct ]] || { echo 'UNSUPPORTED live transport' >&2; exit 2; }
go_bin="${GO_BIN:-go}"
mkdir -p "$run_dir/bin" "$run_dir/config" "$run_dir/state" "$run_dir/log"
cd "$repo_dir"
for role in roomd edged archived; do
 flock /tmp/opsagent_go.lock "$go_bin" build -p 1 -o "$run_dir/bin/$role" "./cmd/$role"
done
archive_json="$(jq -n --arg store "$store" --arg brokers "${XPLORE_KAFKA_BROKERS:-127.0.0.1:29092,127.0.0.1:39092,127.0.0.1:49092}" --arg topic "${XPLORE_KAFKA_TOPIC:-xplore.events.v1}" --arg generation "${XPLORE_ARCHIVE_GENERATION:-1}" --arg consumer "archive-$store-v1" '{engine:"kafka",store:$store,dsn_env:"XPLORE_HISTORY_DSN",brokers:($brokers|split(",")),topic:$topic,partitions:12,consumer:$consumer,generation:$generation,max_bytes:1048576}')"
fanout_json="$(jq -n --arg transport "$transport" --arg addr "${XPLORE_REDIS_ADDR:-127.0.0.1:16379}" '{transport:$transport,redis:{addr:$addr,environment:"r03",subchannels:1}}')"
peers='{"r1":"127.0.0.1:18101","r2":"127.0.0.1:18102","r3":"127.0.0.1:18103"}'
members='{"r1":"http://127.0.0.1:18201","r2":"http://127.0.0.1:18202","r3":"http://127.0.0.1:18203"}'
for i in 1 2 3; do
 jq -n --arg id "r$i" --arg listen "127.0.0.1:$((18200+i))" --arg raft "127.0.0.1:$((18100+i))" --arg wal "$run_dir/state/r$i.wal" --arg db "$run_dir/state/r$i.db" --argjson peers "$peers" --argjson members "$members" --argjson archive "$archive_json" --argjson fanout "$fanout_json" '{listen:$listen,fanout:$fanout,archive:$archive,room:{id:$id,group:"group-1",raft_listen:$raft,peers:$peers,members:$members,wal:$wal,db:$db}}' > "$run_dir/config/r$i.json"
done
for i in 1 2; do
 jq -n --arg listen "127.0.0.1:$((18300+i))" --arg id "edge-$i" --arg boot "r03-$i" --argjson fanout "$fanout_json" --argjson members "$members" '{listen:$listen,fanout:$fanout,edge_runtime:{edge:{target:{EdgeID:$id,EdgeBoot:$boot,Lane:0}},members:($members|to_entries|map(.value)),live:"http://127.0.0.1:18201/tail",uid:"demo",scope:"r03"}}' > "$run_dir/config/e$i.json"
done
jq -n --argjson archive "$archive_json" '{listen:"127.0.0.1:18401",archive:$archive}' > "$run_dir/config/archive.json"
# 当前脚本拥有的进程随退出回收；不影响外部服务，不删除任何持久状态。
pids=()
finish() {
 trap - EXIT INT TERM
 for pid in "${pids[@]}"; do kill -TERM "$pid" 2>/dev/null || true; done
 for pid in "${pids[@]}"; do wait "$pid" 2>/dev/null || true; done
}
trap finish EXIT INT TERM
start_role() {
 "$run_dir/bin/$1" -runtime-config "$run_dir/config/$2.json" > "$run_dir/log/$2.log" 2>&1 &
 pids+=("$!")
 echo "$!" > "$run_dir/$2.pid"
}
start_role archived archive
for i in 1 2 3; do start_role roomd "r$i"; done
for i in 1 2; do start_role edged "e$i"; done
printf 'R03 processes started; external adapters not yet verified. logs: %s/log\n' "$run_dir"
wait -n "${pids[@]}"
echo 'A process exited; stopping this run. Inspect logs.' >&2
exit 1
