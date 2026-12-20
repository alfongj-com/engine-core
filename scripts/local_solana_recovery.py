#!/usr/bin/env python3
"""Actual Engine -> Redis -> Ed25519 signer -> isolated Solana validator recovery.

The proxy discards accepted send responses and hides statuses. Engine is killed
and restarted against the same Redis; recovery must retransmit identical bytes,
then complete once historical statuses become visible. Only loopback RPCs are
used. Requires a built Engine, redis-server/redis-cli, and Solana CLI/validator.
Fresh keys and ledger live in a private temporary directory outside the repo.
Runs both retained-Redis and missing-projection recovery by default. The latter
removes only signed Redis projections while Engine is stopped; the independent
journal must reconstruct the original wires. Use either scenario flag to run one.
"""
import argparse
import base64
import concurrent.futures
import hashlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import random
import signal
import socket
import struct
import subprocess
import tempfile
import threading
import time
import urllib.error
import urllib.request
import uuid

from local_journal import read_journal

ROOT = Path(__file__).resolve().parents[1]
RESERVED_PORTS = set()


def port(pair=False):
    while True:
        with socket.socket() as first:
            first.bind(("127.0.0.1", 0))
            number = first.getsockname()[1]
            if number in RESERVED_PORTS or (pair and number + 1 in RESERVED_PORTS):
                continue
            if not pair:
                RESERVED_PORTS.add(number)
                return number
            try:
                with socket.socket() as second:
                    second.bind(("127.0.0.1", number + 1))
                RESERVED_PORTS.update([number, number + 1])
                return number
            except OSError:
                pass


def validator_ports():
    """Find a clear loopback range before launching the disposable validator."""
    # Stay below the usual Linux and macOS ephemeral port ranges. Shuffle
    # disjoint candidates so independent runs rarely choose the same block.
    starts = list(range(12000, 32000 - 200, 201))
    random.SystemRandom().shuffle(starts)
    for start in starts:
        numbers = range(start, start + 201)
        if not RESERVED_PORTS.isdisjoint(numbers):
            continue
        try:
            for number in numbers:
                for kind in (socket.SOCK_STREAM, socket.SOCK_DGRAM):
                    with socket.socket(socket.AF_INET, kind) as probe:
                        probe.bind(("127.0.0.1", number))
        except OSError:
            continue
        return f"{start}-{start + 200}"
    raise RuntimeError("No available loopback TCP/UDP range for solana-test-validator")


def request(url, data=None, headers=None, timeout=10):
    body = None if data is None else json.dumps(data).encode()
    req = urllib.request.Request(url, data=body, headers={"Content-Type": "application/json", **(headers or {})})
    with urllib.request.urlopen(req, timeout=timeout) as response:
        return response.status, json.load(response)


def until(check, timeout=90, label="condition"):
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        try:
            last = check()
            if last:
                return last
        except (OSError, urllib.error.URLError, subprocess.CalledProcessError, subprocess.TimeoutExpired):
            pass
        time.sleep(0.1)
    raise AssertionError(f"Timed out waiting for {label}; last result={last}")


def stop(proc, crash=False):
    if proc.poll() is None:
        proc.send_signal(signal.SIGKILL if crash else signal.SIGINT)
        try:
            proc.wait(timeout=8)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()


class FaultProxy:
    def __init__(self, upstream, rpc_port, adaptive=False):
        self.quotes = 0
        self.simulations = 0
        self.signed_checks = set()
        self.leader_reads = 0
        self.upstream = upstream
        self.lock = threading.Lock()
        self.hide_statuses = True
        self.drop_responses = True
        self.messages = {}  # keyed by exact base64 wire bytes
        self.dropped = 0
        self.errors = []
        owner = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *_):
                pass

            def do_POST(self):
                try:
                    length = int(self.headers.get("Content-Length", "0"))
                    assert 0 < length <= 65536
                    body = json.loads(self.rfile.read(length))
                    method = body["method"]
                    if method == "getSlotLeaders":
                        with owner.lock:
                            owner.leader_reads += 1
                    if method == "simulateTransaction" and body["params"][1].get("sigVerify") is True:
                        # Unlike unsigned sizing, a slow-send preflight can run
                        # after restoration, but only on the exact retained bytes.
                        assert body["params"][1]["replaceRecentBlockhash"] is False
                        with owner.lock:
                            owner.signed_checks.add(body["params"][0])
                    elif adaptive and method in ("getRecentPrioritizationFees", "simulateTransaction"):
                        with owner.lock:
                            assert owner.drop_responses, "Recovery tried to reprice or resimulate"
                            owner.quotes += method == "getRecentPrioritizationFees"
                            owner.simulations += method == "simulateTransaction"
                    if adaptive and method == "getRecentPrioritizationFees":
                        # Force clipping of a wildly overpriced quote. The actual
                        # simulation, signature, preflight and receipt use Agave.
                        _, slot = request(owner.upstream, {"id": 1, "jsonrpc": "2.0",
                            "method": "getSlot", "params": [{"commitment": "processed"}]})
                        response = {"jsonrpc": "2.0", "id": body["id"], "result": [
                            {"slot": slot["result"] - 1, "prioritizationFee": 2**64 - 1}]}
                    elif method == "getSignatureStatuses":
                        assert body["params"][1]["searchTransactionHistory"] is True
                        with owner.lock:
                            hide = owner.hide_statuses
                        if hide:
                            response = {"jsonrpc": "2.0", "id": body["id"], "result": {
                                "context": {"slot": 0}, "value": [None] * len(body["params"][0])}}
                        else:
                            _, response = request(owner.upstream, body)
                    else:
                        _, response = request(owner.upstream, body)
                    if method == "sendTransaction":
                        wire = body["params"][0]
                        assert body["params"][1]["encoding"] == "base64"
                        assert body["params"][1]["maxRetries"] == 0
                        base64.b64decode(wire, validate=True)
                        with owner.lock:
                            entry = owner.messages.setdefault(wire, {"calls": 0, "signature": None})
                            entry["calls"] += 1
                            if isinstance(response.get("result"), str):
                                entry["signature"] = response["result"]
                            drop = owner.drop_responses
                            if drop:
                                owner.dropped += 1
                        if drop:
                            # Forwarding finished: the validator may execute the transaction,
                            # but Engine cannot distinguish acceptance from a failed send.
                            self.close_connection = True
                            self.connection.shutdown(socket.SHUT_RDWR)
                            return
                    encoded = json.dumps(response).encode()
                    self.send_response(200)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(encoded)))
                    self.end_headers()
                    self.wfile.write(encoded)
                except (BrokenPipeError, ConnectionResetError):
                    pass
                except Exception as error:
                    with owner.lock:
                        owner.errors.append(str(error))
                    self.close_connection = True

        self.server = ThreadingHTTPServer(("127.0.0.1", rpc_port), Handler)
        self.server.daemon_threads = True
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()

    def close(self):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join(timeout=5)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--transactions", type=int, default=12)
    parser.add_argument("--adaptive", action="store_true", help="Clip an extreme quote, crash, and forbid repricing")
    parser.add_argument("--leader-routing", action="store_true", help="Exercise leader discovery across recovery")
    parser.add_argument("--rebuild-queues", action="store_true", help="Delete stopped queue/admission/attempt projections and rebuild twice from retained journal")
    parser.add_argument("--report", type=Path)
    parser.add_argument("--rust-log", default="info", help="Engine log filter; use debug to verify credential redaction")
    scenario = parser.add_mutually_exclusive_group()
    scenario.add_argument("--drop-attempts-on-restart", action="store_true",
                          help="Run only missing-projection recovery from the exact retained journal wire")
    scenario.add_argument("--keep-attempts-on-restart", action="store_true",
                          help="Run only response-loss recovery with Redis attempts retained")
    parser.add_argument("--solana-bin-dir", type=Path, default=os.environ.get("SOLANA_BIN_DIR"))
    args = parser.parse_args()
    assert 1 <= args.transactions <= 40
    modes = [True] if args.drop_attempts_on_restart else [False] if args.keep_attempts_on_restart else [False, True]
    for drop in modes:
        case = argparse.Namespace(**vars(args))
        case.drop_attempts_on_restart = drop
        if drop and len(modes) == 2 and args.report:
            case.report = args.report.with_name(args.report.stem + "-projection-loss" + args.report.suffix)
        run_scenario(case)


def run_scenario(args):
    bindir = args.solana_bin_dir
    def solana_bin(name):
        return str(bindir / name) if bindir else name
    redis_bin = os.environ.get("REDIS_SERVER_BIN", "redis-server")
    redis_cli = os.environ.get("REDIS_CLI_BIN", "redis-cli")
    run_id = uuid.uuid4().hex
    logs = Path(tempfile.mkdtemp(prefix="engine-solana-recovery-"))
    os.chmod(logs, 0o700)
    keydir = Path(tempfile.mkdtemp(prefix="engine-solana-keys-"))
    os.chmod(keydir, 0o700)
    children, streams, proxy = [], [], None
    report = {"scenario": "Solana accepted-send response loss, Engine crash/restart, identical-byte retransmission, duplicate admission",
              "transactions": args.transactions, "log_directory": str(logs),
              "drop_attempts_on_restart": args.drop_attempts_on_restart}
    started = time.monotonic()
    rpc_port, redis_port, server_port, proxy_port, faucet_port = port(True), port(), port(), port(), port()
    gossip_port = port()
    upstream = f"http://127.0.0.1:{rpc_port}"
    base = f"http://127.0.0.1:{server_port}"

    def spawn(command, name, cwd=None, child_env=None):
        stream = (logs / name).open("w")
        streams.append(stream)
        proc = subprocess.Popen(command, cwd=cwd, env=child_env, stdout=stream, stderr=subprocess.STDOUT)
        children.append(proc)
        return proc

    def rpc(method, params):
        _, response = request(upstream, {"jsonrpc": "2.0", "id": 1, "method": method, "params": params})
        if "error" in response:
            raise AssertionError(f"Local validator {method}: {response['error']}")
        return response["result"]

    def redis(*command):
        output = subprocess.check_output([redis_cli, "-p", str(redis_port), "--json", *map(str, command)], text=True, timeout=5, stdin=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        return json.loads(output)

    try:
        identities = {}
        for name in ["payer", "recipient"]:
            path = keydir / f"{name}.json"
            subprocess.run([solana_bin("solana-keygen"), "new", "--no-bip39-passphrase", "--silent", "--outfile", str(path)],
                           check=True, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
            os.chmod(path, 0o600)
            identities[name] = subprocess.check_output([solana_bin("solana-keygen"), "pubkey", str(path)], text=True).strip()
        payer, recipient = identities["payer"], identities["recipient"]
        validator = spawn([solana_bin("solana-test-validator"), "--quiet", "--reset", "--ledger", str(logs / "ledger"),
            "--rpc-port", str(rpc_port), "--faucet-port", str(faucet_port), "--gossip-port", str(gossip_port),
            "--dynamic-port-range", validator_ports(), "--bind-address", "127.0.0.1"], "validator.log")
        until(lambda: rpc("getHealth", []) == "ok", timeout=120, label="isolated validator startup")
        report["validator_version"] = rpc("getVersion", [])
        spawn([redis_bin, "--bind", "127.0.0.1", "--port", str(redis_port), "--save", "", "--appendonly", "no"], "redis.log")
        until(lambda: redis("PING") == "PONG", label="Redis startup")
        for address, amount in [(payer, 10_000_000_000), (recipient, 1_000_000_000)]:
            signature = rpc("requestAirdrop", [address, amount, {"commitment": "confirmed"}])
            until(lambda: (rpc("getSignatureStatuses", [[signature], {"searchTransactionHistory": True}])["value"][0] or {}).get("confirmationStatus") == "finalized",
                  label="local faucet finalization")
        initial_payer = rpc("getBalance", [payer, {"commitment": "finalized"}])["value"]
        initial_recipient = rpc("getBalance", [recipient, {"commitment": "finalized"}])["value"]
        proxy = FaultProxy(upstream, proxy_port, args.adaptive)
        token = uuid.uuid4().hex + uuid.uuid4().hex
        sentinel = "LOCAL_RPC_SECRET_" + uuid.uuid4().hex
        env = os.environ.copy()
        env.pop("ENGINE_PRIVATE_KEY", None)
        env.update({"APP_ENVIRONMENT": "production", "RUST_LOG": args.rust_log, "ENGINE_SOLANA_KEYPAIR_FILE": str(keydir / "payer.json"),
            "ENGINE_SIGNING_TOKEN": token, "APP__REDIS__URL": f"redis://127.0.0.1:{redis_port}/",
            "APP__SERVER__HOST": "127.0.0.1", "APP__SERVER__PORT": str(server_port),
            "APP__SERVER__DIAGNOSTIC_ACCESS_PASSWORD": uuid.uuid4().hex,
            "APP__RECOVERY__JOURNAL_PATH": str(logs / "recovery.sqlite"),
            "APP__QUEUE__EXECUTION_NAMESPACE": run_id, "APP__QUEUE__LOCAL_CONCURRENCY": "4",
            "APP__QUEUE__POLLING_INTERVAL_MS": "20", "APP__QUEUE__LEASE_DURATION_SECONDS": "5"})
        for network in ["LOCAL", "DEVNET", "MAINNET"]:
            env[f"APP__SOLANA__{network}__HTTP_URL"] = f"http://127.0.0.1:{proxy_port}/{sentinel}?apiKey={sentinel}"
            env[f"APP__SOLANA__{network}__WS_URL"] = f"ws://127.0.0.1:{rpc_port+1}"
        if args.leader_routing:
            env["APP__SOLANA__LOCAL__LEADER_ROUTING"] = "true"
        for name in ["WEBHOOK_WORKERS", "EXTERNAL_BUNDLER_SEND_WORKERS", "USEROP_CONFIRM_WORKERS", "EOA_EXECUTOR_WORKERS", "SOLANA_EXECUTOR_WORKERS"]:
            env[f"APP__QUEUE__{name}"] = "4" if name == "SOLANA_EXECUTOR_WORKERS" else "1"
        def engine(name):
            proc = spawn([str(ROOT / "target/debug/thirdweb-engine")], name, ROOT / "server", env)
            until(lambda: request(base + "/health")[0] == 200, label="Engine startup")
            return proc
        subprocess.run([str(ROOT / "target/debug/thirdweb-engine"), "--initialize-recovery"],
            cwd=ROOT / "server", env=env, check=True, capture_output=True)
        process = engine("engine-before.log")
        lamports = 1000
        payloads = [{"idempotencyKey": f"{run_id}-{i}", "instructions": [{"programId": "11111111111111111111111111111111",
            "accounts": [{"pubkey": payer, "isSigner": True, "isWritable": True}, {"pubkey": recipient, "isSigner": False, "isWritable": True}],
            "data": base64.b64encode(struct.pack("<IQ", 2, lamports)).decode(), "encoding": "base64"}],
            "executionOptions": {"signerAddress": payer, "chainId": "solana:local", "commitment": "finalized"}}
            for i in range(args.transactions)]
        if args.adaptive:
            for payload in payloads:
                payload["executionOptions"]["priorityFee"] = {"type": "adaptive", "maxLamports": 713, "targetSlots": 2}
        def send(payload):
            status, body = request(base + "/v1/solana/transaction", payload, {"x-engine-signing-token": token})
            assert status == 202, body
        with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:
            list(pool.map(send, payloads))
        def accepted_all():
            with proxy.lock:
                return len(proxy.messages) == args.transactions and all(item["signature"] for item in proxy.messages.values())
        until(accepted_all, label="all sends accepted with responses discarded")
        # Kill between attempts: no stale storage-lock wait is needed to replay.
        until(lambda: not redis("KEYS", f"{run_id}:solana_tx_lock:*"), label="transaction locks released after unknown sends")
        stop(process, crash=True)
        attempts = {}
        for payload in payloads:
            txid = payload["idempotencyKey"]
            key = f"{run_id}:solana_tx_attempt:{txid}"
            attempt = json.loads(redis("GET", key))
            assert redis("TTL", key) == -1, "recovery evidence must not expire"
            admission = f"{run_id}:solana_admission:{txid}"
            assert redis("HGET", admission, "state") == "active"
            assert redis("TTL", admission) == -1, "unknown intent must retain admission identity"
            assert attempt["signed_transaction"] in proxy.messages
            assert attempt["signature"] == proxy.messages[attempt["signed_transaction"]]["signature"]
            attempts[txid] = attempt
        assert len({a["signature"] for a in attempts.values()}) == args.transactions
        if args.drop_attempts_on_restart:
            # Only the stopped, disposable fixture is altered. Verify the retained
            # authority first; a marker alone is not signed-transaction evidence.
            with read_journal(logs / "recovery.sqlite") as journal:
                for txid, attempt in attempts.items():
                    row = journal.execute(
                        "SELECT payload FROM attempts WHERE id=? ORDER BY sequence DESC LIMIT 1",
                        (txid,),
                    ).fetchone()
                    assert row is not None, "signed attempt absent from retained authority"
                    durable = json.loads(row[0])
                    assert durable["signature"] == attempt["signature"]
                    assert durable["attempt"]["signed_transaction"] == attempt["signed_transaction"]
            removed = redis("DEL", *[f"{run_id}:solana_tx_attempt:{txid}" for txid in attempts])
            assert removed == args.transactions
            assert not redis("KEYS", f"{run_id}:solana_tx_attempt:*")
            report["signed_projections_removed"] = removed
        if args.rebuild_queues:
            for pattern in [f"{run_id}:solana_*", f"twmq:{run_id}_solana_executor:*"]:
                keys = redis("KEYS", pattern)
                if keys:
                    redis("DEL", *keys)
            for _ in range(2):
                subprocess.run([str(ROOT / "target/debug/thirdweb-engine"), "--rebuild-queues"],
                    cwd=ROOT / "server", env=env, check=True, capture_output=True)
            report["missing_queue_admission_attempt_projections_rebuilt_twice"] = True
        with proxy.lock:
            before_counts = {wire: item["calls"] for wire, item in proxy.messages.items()}
            proxy.drop_responses = False
        process = engine("engine-after.log")
        def replayed_all():
            with proxy.lock:
                assert set(proxy.messages) == set(before_counts), "recovery changed a signed message"
                return all(proxy.messages[wire]["calls"] > count for wire, count in before_counts.items())
        until(replayed_all, label="identical-byte retransmission after restart")
        if args.drop_attempts_on_restart:
            for txid, original in attempts.items():
                restored = json.loads(redis("GET", f"{run_id}:solana_tx_attempt:{txid}"))
                assert restored["signature"] == original["signature"]
                assert restored["signed_transaction"] == original["signed_transaction"]
            report["exact_signed_projections_restored"] = args.transactions
        with proxy.lock:
            proxy.hide_statuses = False
        queue = f"twmq:{run_id}_solana_executor"
        until(lambda: redis("LLEN", queue + ":success") == args.transactions, label="all queue terminal commits")
        assert redis("LLEN", queue + ":failed") == 0
        assert not redis("KEYS", f"{run_id}:solana_tx_attempt:*"), "terminal commit did not clean attempts"
        signatures = [attempt["signature"] for attempt in attempts.values()]
        until(lambda: all((s or {}).get("confirmationStatus") == "finalized" for s in rpc("getSignatureStatuses", [signatures, {"searchTransactionHistory": True}])["value"]),
              label="finalized on-chain effects")
        fees = 0
        for txid, attempt in attempts.items():
            admission = f"{run_id}:solana_admission:{txid}"
            assert redis("HGET", admission, "state") == "completed"
            assert 0 < redis("TTL", admission) <= 86_400
            result = json.loads(redis("HGET", queue + ":jobs:result", txid))
            assert result["signature"] == attempt["signature"]
            receipt = rpc("getTransaction", [attempt["signature"], {"encoding": "json", "commitment": "finalized", "maxSupportedTransactionVersion": 0}])
            assert receipt["meta"]["err"] is None
            index = receipt["transaction"]["message"]["accountKeys"].index(recipient)
            assert receipt["meta"]["postBalances"][index] - receipt["meta"]["preBalances"][index] == lamports
            if args.adaptive:
                assert receipt["meta"]["fee"] == 5_713, "Adaptive priority ceiling was not applied"
            fees += receipt["meta"]["fee"]
        # Duplicate HTTP admission must preserve terminal deduplication and wire identity.
        with proxy.lock:
            sends_before_duplicate = sum(item["calls"] for item in proxy.messages.values())
        with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:
            list(pool.map(send, payloads))
        # Remove exactly the bounded queue history that normal completion pruning
        # removes. Admission tombstones must still prevent a fresh signature.
        for txid in attempts:
            redis("SREM", queue + ":dedup", txid)
            redis("HDEL", queue + ":jobs:data", txid)
            redis("HDEL", queue + ":jobs:result", txid)
            redis("DEL", queue + f":job:{txid}:meta", queue + f":job:{txid}:errors")
            redis("LREM", queue + ":success", 0, txid)
        assert redis("LLEN", queue + ":success") == 0
        with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:
            list(pool.map(send, payloads))
        time.sleep(2)
        assert redis("LLEN", queue + ":success") == 0, "pruned duplicate was re-enqueued"
        assert not redis("KEYS", f"{run_id}:solana_tx_attempt:*")
        assert rpc("getBalance", [recipient, {"commitment": "finalized"}])["value"] == initial_recipient + args.transactions * lamports
        assert rpc("getBalance", [payer, {"commitment": "finalized"}])["value"] == initial_payer - args.transactions * lamports - fees
        with proxy.lock:
            assert not proxy.errors, proxy.errors
            assert proxy.signed_checks <= proxy.messages.keys()
            assert bool(proxy.leader_reads) == args.leader_routing
            report.update(leader_reads=proxy.leader_reads, signed_preflight_wires=len(proxy.signed_checks))
            if args.adaptive:
                assert proxy.quotes > 0 and proxy.simulations > 0
                report.update({"priority_cap": 713, "quotes": proxy.quotes, "simulations": proxy.simulations,
                               "post_crash_repricing": 0})
            assert sum(item["calls"] for item in proxy.messages.values()) == sends_before_duplicate
            replay_count = sum(item["calls"] - 1 for item in proxy.messages.values())
        stop(process)
        for log in ["engine-before.log", "engine-after.log"]:
            assert sentinel not in (logs / log).read_text(), "RPC path/query credentials leaked into Engine logs"
        report.update({"outcome": "pass", "unique_chain_effects": args.transactions, "duplicate_chain_effects": 0,
            "same_wire_retransmissions": replay_count, "discarded_send_responses": proxy.dropped,
            "terminal_attempt_records_remaining": 0, "completed_admission_tombstones": args.transactions,
            "duplicates_after_queue_pruning": "no new queue jobs or RPC sends",
            "rpc_url_secret_logged": False, "rust_log": args.rust_log,
            "payer": payer, "recipient": recipient, "lamports_per_transfer": lamports, "total_transaction_fees_lamports": fees,
            "wire_sha256": sorted(hashlib.sha256(base64.b64decode(wire)).hexdigest() for wire in proxy.messages),
            "elapsed_seconds": round(time.monotonic() - started, 3),
            "redis_persistence": "disabled; Engine process-restart test, not Redis power-loss durability"})
    except Exception as error:
        report.update({"outcome": "fail", "error": str(error)})
        raise
    finally:
        for child in reversed(children):
            stop(child)
        if proxy:
            proxy.close()
        for stream in streams:
            stream.close()
        # Delete only generated key files; retain logs/ledger for reproducing failures.
        for keyfile in keydir.iterdir():
            keyfile.unlink()
        keydir.rmdir()
        if args.report:
            args.report.parent.mkdir(parents=True, exist_ok=True)
            args.report.write_text(json.dumps(report, indent=2) + "\n")
        print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
