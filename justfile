set positional-arguments

# Build and run a disposable pool. Select evm, solana, or both.
demo chain="evm":
    python3 scripts/local_pool.py --chain "$1"

# Leave a funded pool running on loopback and print sample requests.
dev chain="evm" members="4":
    python3 scripts/local_pool.py --serve --chain "$1" --members "$2"

# Test 1, 2 and 4 addresses on disposable validators. Select evm, solana, or both.
benchmark chain="evm" seconds="90":
    sh scripts/benchmarks/run.sh "$1" --seconds "$2"

# Exercise rolling recovery with both local chains.
recovery:
    python3 scripts/local_pool.py --chain both --check-rebuild

# Optional Anvil with a variable-latency proxy. Only stop the child we start.
local-chain:
    #!/usr/bin/env bash
    set -euo pipefail
    command -v speedbump >/dev/null || { echo 'Install speedbump for the proxy or use just demo.' >&2; exit 1; }
    anvil --host 127.0.0.1 --port 8546 --block-time 1 &
    anvil_pid=$!
    cleanup() {
        kill "$anvil_pid" 2>/dev/null || true
        wait "$anvil_pid" 2>/dev/null || true
    }
    trap cleanup EXIT
    trap 'exit 130' INT TERM
    sleep 1
    kill -0 "$anvil_pid" 2>/dev/null || { wait "$anvil_pid"; exit 1; }
    speedbump --port=8545 --latency=300ms --sine-amplitude=150ms --sine-period=1m 127.0.0.1:8546

# Set one address balance to 1 ETH on the local Anvil instance.
fund address:
    #!/usr/bin/env bash
    set -euo pipefail
    [[ $1 =~ ^0x[0-9a-fA-F]{40}$ ]] || { echo 'Expected a 20-byte EVM address.' >&2; exit 1; }
    cast rpc --rpc-url http://127.0.0.1:8546 anvil_setBalance "$1" 0xde0b6b3a7640000
