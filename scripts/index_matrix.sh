#!/usr/bin/env bash
set -euo pipefail

# 本 runner 只测进程内索引块；调用者提供产物目录，不把实验输出写进源码。
usage() {
    echo "Usage: $0 --out ABSOLUTE_DIR [--index.impl all|gomap|hotring] [--buckets 32|256|4096]" >&2
}
out=""
impl="all"
buckets="32"
while (( $# )); do
    case "$1" in
        --out|--index.impl|--buckets)
            if (( $# < 2 )); then usage; exit 2; fi
            case "$1" in
                --out) out="$2" ;;
                --index.impl) impl="$2" ;;
                --buckets) buckets="$2" ;;
            esac
            shift 2
            ;;
        *) usage; exit 2 ;;
    esac
done
if [[ "$out" != /* || "$out" == / ]]; then usage; exit 2; fi
case "$impl" in all|gomap|hotring) ;; *) usage; exit 2 ;; esac
case "$buckets" in 32|256|4096) ;; *) usage; exit 2 ;; esac
out="$(realpath -m -- "$out")"
repo="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
case "$out/" in "$repo/"*) echo "output directory must be outside the source tree" >&2; exit 2 ;; esac
if [[ -e "$out" ]]; then echo "output directory already exists: $out" >&2; exit 2; fi
GO_BIN="${GO_BIN:-go}"
GO_LOCK="${GO_LOCK:-/tmp/opsagent_go.lock}"
if [[ "$GO_LOCK" != /* ]]; then echo "GO_LOCK must be absolute" >&2; exit 2; fi
if ! command -v "$GO_BIN" >/dev/null; then echo "Go binary unavailable: $GO_BIN" >&2; exit 2; fi
mkdir -p -- "$out"
export GO_BIN GO_LOCK
export INDEX_IMPL="$impl" INDEX_BUCKETS="$buckets" INDEX_LOAD=1
export GOMAXPROCS="${GOMAXPROCS:-2}"
cd -- "$repo"
# timeout 包括等待共享锁、构建、初始化和测量；超时保留此前日志且返回非零。
set +e
timeout --signal=TERM --kill-after=10s 540s bash -c '
    set -euo pipefail
    out="$1"
    date -u +%FT%TZ > "$out/start.txt"
    flock "$GO_LOCK" "$GO_BIN" version > "$out/environment.txt"
    printf "GOMAXPROCS=%s\nINDEX_IMPL=%s\nINDEX_BUCKETS=%s\n" "$GOMAXPROCS" "$INDEX_IMPL" "$INDEX_BUCKETS" >> "$out/environment.txt"
    uname -a >> "$out/environment.txt"
    flock "$GO_LOCK" "$GO_BIN" test -p 1 ./edge -run "^TestIndexExperimentPlan$" -count=1 -timeout=30s 2>&1 | tee "$out/plan-test.log"
    flock "$GO_LOCK" "$GO_BIN" test -p 1 ./edge -run "^$" -bench "^BenchmarkSubscriptionIndex$" -benchmem -benchtime=100ms -count=1 -timeout=300s 2>&1 | tee "$out/benchmark.log"
    flock "$GO_LOCK" "$GO_BIN" test -p 1 ./edge -run "^TestIndexLoad$" -v -count=1 -timeout=180s 2>&1 | tee "$out/load.log"
    flock "$GO_LOCK" "$GO_BIN" test -p 1 ./edge -run "^TestIndexDriftLoad$" -v -count=1 -timeout=180s 2>&1 | tee "$out/drift.log"
    sed -n "/^{\"kind\":/p" "$out/load.log" "$out/drift.log" > "$out/metrics.jsonl"
' index-matrix "$out"
status=$?
set -e
date -u +%FT%TZ > "$out/end.txt"
printf '%s\n' "$status" > "$out/exit-code.txt"
exit "$status"
