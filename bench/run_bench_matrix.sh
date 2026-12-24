#!/usr/bin/env bash
# Reproducible 5-scenario RPC benchmark matrix + KV smoke test.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "${SCRIPT_DIR}/.." && pwd)"
BUILD_DIR="${1:-${ROOT_DIR}/build}"

BENCH_BIN="${BUILD_DIR}/rpc_bench"
KV_SERVER_BIN="${BUILD_DIR}/kv_server"
KV_CLIENT_BIN="${BUILD_DIR}/kv_client"

for bin in "${BENCH_BIN}" "${KV_SERVER_BIN}" "${KV_CLIENT_BIN}"; do
    if [[ ! -x "${bin}" ]]; then
        echo "ERROR: required executable not found: ${bin}" >&2
        echo "Build first (e.g. cmake --build <build_dir> -j) or pass BUILD_DIR." >&2
        exit 1
    fi
done

run_bench() {
    local name="$1"
    shift
    echo ""
    echo "================================================================"
    echo "== ${name}"
    echo "================================================================"
    "${BENCH_BIN}" "$@"
}

echo "###############################################################"
echo "# NanoRPC-Lab Benchmark Matrix (BUILD_DIR=${BUILD_DIR})"
echo "###############################################################"

run_bench "async worker=4 64B log=off" \
    --io-threads=2 --worker-threads=4 --client-threads=4 --client-io=2 \
    --conns=8 --pipeline=32 --requests=200000 --payload=64 --crc=1 --log=off

run_bench "async worker=0 inline 64B log=off" \
    --io-threads=4 --worker-threads=0 --client-threads=4 --client-io=2 \
    --conns=8 --pipeline=32 --requests=200000 --payload=64 --crc=1 --log=off

run_bench "sync pipeline=1 worker=4 64B log=off" \
    --io-threads=2 --worker-threads=4 --client-threads=4 --client-io=2 \
    --conns=4 --pipeline=1 --requests=50000 --payload=64 --crc=1 --log=off

run_bench "async worker=4 64B log=async" \
    --io-threads=2 --worker-threads=4 --client-threads=4 --client-io=2 \
    --conns=8 --pipeline=32 --requests=200000 --payload=64 --crc=1 --log=async

run_bench "async worker=4 4096B log=off" \
    --io-threads=2 --worker-threads=4 --client-threads=4 --client-io=2 \
    --conns=8 --pipeline=32 --requests=100000 --payload=4096 --crc=1 --log=off

echo ""
echo "================================================================"
echo "== kv smoke test (kv_server :19091 + kv_client)"
echo "================================================================"

KV_SERVER_PID=""
cleanup() {
    if [[ -n "${KV_SERVER_PID}" ]] && kill -0 "${KV_SERVER_PID}" 2>/dev/null; then
        kill -TERM "${KV_SERVER_PID}" 2>/dev/null || true
        wait "${KV_SERVER_PID}" 2>/dev/null || true
    fi
}
trap cleanup EXIT

"${KV_SERVER_BIN}" 19091 >/tmp/nanorpc_kv_server_console.log 2>&1 &
KV_SERVER_PID=$!

ready=0
for _ in $(seq 1 100); do
    if ! kill -0 "${KV_SERVER_PID}" 2>/dev/null; then
        break
    fi
    if (exec 3<>/dev/tcp/127.0.0.1/19091) 2>/dev/null; then
        ready=1
        break
    fi
    sleep 0.05
done

if [[ "${ready}" -ne 1 ]]; then
    echo "ERROR: kv_server did not start on 127.0.0.1:19091" >&2
    cat /tmp/nanorpc_kv_server_console.log >&2 || true
    exit 1
fi

"${KV_CLIENT_BIN}" 127.0.0.1 19091

kill -TERM "${KV_SERVER_PID}"
wait "${KV_SERVER_PID}"
KV_SERVER_PID=""
trap - EXIT

rm -f /tmp/nanorpc_bench_async.log

echo ""
echo "Benchmark matrix and KV smoke test completed."
