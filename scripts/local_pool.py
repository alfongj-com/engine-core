#!/usr/bin/env python3
"""Run real pooled transactions locally. The processes, funds and keys are disposable."""
import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import secrets
import shlex
import signal
import socket
import subprocess
from threading import Barrier, Event, Thread

from local_redis_tests import child_ready
from pool_fixture import (EVM_RECIPIENT, PREFIX, SOL_AMOUNT, TOKEN_HEADER, build_binaries,
                          expected_member, local_fixture, preflight, require, tool, verify_transfers)


def rejection_checks(f):
    """Reject ambiguous or unsafe input before allocating any journal identity."""
    code, schema = f.http.request("/api.json")
    require(code == 200, "Missing OpenAPI document")
    for path in ["/v1/pools", "/v1/pools/{pool}/activity", "/v1/pools/{pool}/evm", "/v1/pools/{pool}/solana",
                 "/v1/pools/{pool}/transactions/{id}",
                 "/v1/pools/{pool}/transactions/{id}/reconcile-solana"]:
        require(path in schema["paths"], f"Undocumented pool route {path}")
    definitions = schema["components"]["schemas"]
    policies = definitions["SolanaPriorityFee"]["oneOf"]
    adaptive = [p for p in policies if p.get("properties", {}).get("type", {}).get("enum") == ["adaptive"]]
    require(len(adaptive) == 1 and set(adaptive[0]["required"]) == {"type", "targetSlots", "maxLamports"}
            and adaptive[0]["properties"]["targetSlots"]["maximum"] == 32
            and adaptive[0]["properties"]["targetSlots"]["minimum"] == 1, "Incomplete adaptive fee schema")
    for route in ("SolanaPoolRequest", "SolanaExecutionOptions"):
        fields = definitions[route]["properties"]["priorityFee"]["oneOf"]
        require(any(item.get("$ref") == "#/components/schemas/SolanaPriorityFee" for item in fields),
                f"Missing Solana pricing on {route}")
    roster = definitions["PoolAddresses"]
    require(set(roster["properties"]) == {"name", "evm", "solana", "draining"}
            and set(roster["required"]) == {"name", "evm", "solana"}, "Unexpected public roster type")
    probe = definitions["CheckSolanaReceipt"]
    require(probe["additionalProperties"] is False and list(probe["properties"]) == ["signature"]
            and probe["required"] == ["signature"], "Unexpected receipt request type")
    for path in ["/v1/pools", f"{PREFIX}/activity", f"{PREFIX}/transactions/unknown"]:
        require(f.http.request(path)[0] in (400, 401, 403), "Unauthenticated pool read")
    require(f.http.request(f"{PREFIX}/transactions/unknown", headers=f.auth)[0] == 404, "Unknown ID")
    for family in f.families:
        path = f"{PREFIX}/{family}"
        body = f.body(family, "bad")
        for headers in [{}, {TOKEN_HEADER: "x" * 32}, {**f.auth, "x-thirdweb-secret-key": "bad"},
                        {**f.auth, "x-aws-kms-arn": "bad"}]:
            require(f.http.request(path, body, headers)[0] in (400, 401, 403), "Unauthenticated mutation")
        invalid = [dict(body, idempotencyKey=key) for key in ("", "noop", "__engine_noop:1", "i" * 129)]
        if family == "evm":
            invalid += [dict(body, chainId=111), dict(body, transaction={**body["transaction"], "nonce": 1})]
        else:
            invalid += [dict(body, transaction="AQ=="), dict(body, instructions=[]),
                        dict(body, transfer={"to": "not-a-key", "lamports": 1}),
                        dict(body, priorityFee={"type": "adaptive", "targetSlots": 0, "maxLamports": 1}),
                        dict(body, priorityFee={"type": "adaptive", "targetSlots": 2, "maxLamports": 1},
                             microLamportsPerUnit=10)]
        for item in invalid:
            require(f.http.request(path, item, f.auth)[0] == 400, "Invalid payload accepted")
    require(f.counts() == (0, 0, 0), "Rejected requests created durable work")


def rebuild_missing_queues(f, missing):
    """Remove only this stopped fixture's queue projections. Keep its journal and checkpoint."""
    require(f.engine.poll() is not None, "Engine must have exited")
    namespace = f.env["APP__QUEUE__EXECUTION_NAMESPACE"]
    cli = tool("redis-cli", os.environ.get("REDIS_CLI_BIN"))

    def redis(*command):
        require(f.redis.poll() is None and child_ready(f.redis_port, f.redis.pid), "Lost disposable Redis")
        return json.loads(subprocess.check_output(
            [cli, "-h", "127.0.0.1", "-p", str(f.redis_port), "--json", *command],
            env=f.clean, cwd=f.dir, timeout=5))

    def evidence():
        with f.read() as db:
            return (db.execute("SELECT id,payload,state,replay_key FROM admissions ORDER BY id").fetchall(),
                    db.execute("SELECT id,payload FROM attempts ORDER BY sequence").fetchall())

    before = evidence()
    checkpoint = f"{namespace}:recovery:checkpoint"
    original = redis("GET", checkpoint)
    require(original, "Missing checkpoint before queue loss")
    for family in f.families:
        queue, projection = (("eoa_executor", "eoa_executor:") if family == "evm"
                             else ("solana_executor", "solana_"))
        for prefix in (f"twmq:{namespace}_{queue}:", f"{namespace}:{projection}"):
            keys = redis("KEYS", prefix + "*")
            require(keys and all(k.startswith(prefix) for k in keys), "Missing queue fixture")
            require(redis("DEL", *keys) == len(keys), "Incomplete fixture removal")
    require(redis("GET", checkpoint) == original, "Removed the checkpoint")
    result = f.command("--rebuild-queues", env=missing, expect_error=True)
    require(b"missing pool signer" in result.stderr, "Rebuild accepted missing keys")
    for _ in range(2):
        f.command("--rebuild-queues")
        require(evidence() == before, "Queue repair changed retained intents or signed attempts")
    print("Rebuilt missing pooled queue projections twice without changing the signed attempts.")


def check_worker_network(f):
    """Resume without a client request. A misrouted RPC may receive only an identity probe."""
    calls = []

    class OtherNetwork(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def do_POST(self):
            data = json.loads(self.rfile.read(int(self.headers["content-length"])))
            calls.append(data["method"])
            reply = json.dumps({"jsonrpc": "2.0", "id": data["id"], "result": "0x1"}).encode()
            self.send_response(200)
            self.send_header("Content-Length", str(len(reply)))
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(reply)

    def evidence():
        with f.read() as db:
            return db.execute("""
                SELECT id, state, replay_key, (SELECT COUNT(*) FROM attempts WHERE id=a.id)
                FROM admissions a WHERE kind='eoa' ORDER BY id""").fetchall()

    url = "APP__EVM_RPC__ENDPOINTS__31337__URL"
    original = f.env[url]
    before = evidence()
    with ThreadingHTTPServer(("127.0.0.1", 0), OtherNetwork) as rpc:
        thread = Thread(target=rpc.serve_forever, daemon=True)
        thread.start()
        f.env[url] = f"http://127.0.0.1:{rpc.server_port}"
        try:
            f.start_engine()
            f.wait(lambda: bool(calls), "restored workers checking the network")
            f.stop_engine()
        finally:
            rpc.shutdown()
            thread.join()
            f.env[url] = original
    require(set(calls) == {"eth_chainId"} and evidence() == before,
            "Recovered work progressed on the wrong network")
    print("Confirmed restored wallets only probed the mismatched endpoint for its chain ID.")


def rotate(f, command, source, destination, members):
    options = [v for address in members for v in ("--address", address)]
    return f.pool_command(command, "--file", f.dir / source, "--name", "payments",
                          "--out", f.dir / destination, *options)


def check_activity(f, assignments=None):
    """No new work enters while we read. The live set can only shrink."""
    def counts():
        with f.read() as db:
            rows = db.execute("SELECT id FROM admissions WHERE state='admitted'")
            return Counter((assignments or {})[row[0]] for row in rows)

    before = counts()
    code, response = f.http.request(f"{PREFIX}/activity", headers=f.auth)
    after = counts()
    require(code == 200, "Pool activity unavailable")
    report = response["result"]
    require(set(report) == {"name", "evm", "solana", "uninstalledQuarantined"}
            and report["name"] == "payments" and report["uninstalledQuarantined"] == 0, "Wrong activity")
    for family in ("evm", "solana"):
        require(set(report[family]) == set(f.public[family]), "Activity roster mismatch")
        for key, item in report[family].items():
            require(set(item) == {"admitted", "attempted", "draining", "quarantined"}
                    and item["draining"] == (key in f.public.get("draining", []))
                    and item["quarantined"] == 0, "Wrong public activity fields")
            require(after[key] <= item["admitted"] + item["attempted"] <= before[key],
                    "Activity differs from the surrounding journal snapshots")


def check_revocation(f, token, path, body=None):
    code, data = f.http.request(path, body, {TOKEN_HEADER: token})
    require(code == 400 and "Invalid or unconfigured environment signing token" in data["error"]["message"],
            f"Stale operator token did not fail authentication on {path}")


def restart_with_more_keys(f, assignments, rebuild):
    """Kill with live assignments, enlarge the pool, then resubmit all original IDs."""
    def attempted():
        with f.read() as db:
            query = "SELECT COUNT(DISTINCT kind) FROM admissions WHERE replay_key IS NOT NULL"
            return db.execute(query).fetchone() == (len(f.families),)

    f.wait(attempted, "a durable attempt on each chain")
    f.stop_engine(crash=True)
    require(f.counts()[2] < len(assignments), "Crash cut missed unfinalized work")
    missing = f.env.copy()
    del missing["ENGINE_SIGNER_POOLS_FILE"]
    result = f.command(env=missing, expect_error=True)
    require(b"missing pool signer" in result.stderr, "Startup did not fence missing keys")
    active = None
    if "evm" in f.families:
        with f.read() as db:
            active = db.execute("SELECT 1 FROM admissions WHERE kind='eoa' AND state='admitted' LIMIT 1").fetchone()
        if active:
            no_rpc = {key: value for key, value in f.env.items() if not key.startswith("APP__EVM_RPC__")}
            result = f.command(env=no_rpc, expect_error=True)
            require(b"missing configured endpoint" in result.stderr, "Restart lost the configured EVM endpoint")
            changed = dict(f.env, APP__EVM_RPC__ENDPOINTS__31337__FINALITY__CONFIRMATIONS=str(f.depth + 1))
            result = f.command(env=changed, expect_error=True)
            require(b"original EVM finality policy" in result.stderr, "Restart accepted a new finality policy")
            print("Verified startup fences for a removed RPC and changed EVM finality.")
        # Add an explicit endpoint under a wrong chain id without touching the honest one.
        f.env["APP__EVM_RPC__ENDPOINTS__31338__URL"] = f"http://127.0.0.1:{f.evm.number}"
    output = f.dir / "extended.pool.json"
    expanded = f.pool_command("extend", "--file", f.keys, "--name", "payments", "--out", output,
                              "--evm", str(f.members if "evm" in f.families else 0),
                              "--solana", str(f.members if "solana" in f.families else 0))
    old = [key for family in f.families for key in f.funded[family]]
    f.public = rotate(f, "drain", output.name, "draining.pool.json", old)
    require(all(f.public[k] == expanded[k] for k in expanded) and set(f.public["draining"]) == set(old),
            "Draining changed installed keys")
    # Prepare a future roster without the old keys. It must be refused
    # while even one old assignment needs them, even with new keys available.
    rotate(f, "retire", "draining.pool.json", "replacement.pool.json", old)
    early = dict(f.env, ENGINE_SIGNER_POOLS_FILE=str(f.dir / "replacement.pool.json"))
    result = f.command(env=early, expect_error=True)
    require(b"missing pool signer" in result.stderr, "Startup accepted early retirement")
    f.env["ENGINE_SIGNER_POOLS_FILE"] = str(f.dir / "draining.pool.json")
    print("Rejected early retirement and retained all pending pins on draining keys.")
    check_resume = rebuild and active is not None
    if rebuild:
        rebuild_missing_queues(f, missing)
    # A pin identifies the original intent and signer. It conveys no authority
    # to a caller who has lost access since the first request.
    previous = f.token
    f.token = secrets.token_hex(32)
    f.auth = {TOKEN_HEADER: f.token}
    f.env["ENGINE_SIGNING_TOKEN"] = f.token
    if check_resume:
        check_worker_network(f)
    f.start_engine()
    check_revocation(f, previous, "/v1/pools")
    check_revocation(f, previous, f"{PREFIX}/activity")
    check_revocation(f, previous, f"{PREFIX}/statuses", {"transactionIds": list(assignments)[:32]})
    for family in f.families:
        identifier = f"{family}-0"
        check_revocation(f, previous, f"{PREFIX}/transactions/{identifier}")
        check_revocation(f, previous, f"{PREFIX}/{family}", f.body(family, identifier))
    check_activity(f, assignments)
    if check_resume:
        f.wait(lambda: f.settled(len(assignments)), "recovery without resubmission", 150)
    if "evm" in f.families:
        wrong = dict(f.body("evm", "wrong-network"), chainId=31338)
        code, _ = f.http.request(f"{PREFIX}/evm", wrong, f.auth)
        require(code == 503, "Pool accepted an endpoint on another network")
        require(f.http.request(f"{PREFIX}/transactions/wrong-network", headers=f.auth)[0] == 404,
                "Network mismatch created an admission")
        del f.env["APP__EVM_RPC__ENDPOINTS__31338__URL"]
        print("Rejected an endpoint serving the wrong chain ID before admission.")
    for identifier, signer in assignments.items():
        require(f.submit(identifier.split("-")[0], identifier) == signer, "A retry changed signers")
    return previous


def check_no_secrets(f, previous=None):
    """Scan the disposable journal, WAL, Redis AOF and application logs for fixture secrets."""
    needles = [token.encode() for token in (f.token, previous) if token]
    for file in f.dir.glob("*.pool.json"):
        for pool in json.loads(file.read_text())["pools"]:
            needles.extend(k.removeprefix("0x").encode() for k in pool["evm"])
            for pair in pool["solana"]:
                needles.extend((bytes(pair), json.dumps(pair, separators=(",", ":")).encode()))
    files = [*f.dir.glob("recovery.sqlite*"), *(f.dir / "redis").rglob("*.aof"), f.dir / "engine.log"]
    for path in files:
        data = path.read_bytes()
        require(all(key not in data for key in needles), "Fixture secret escaped into durable state or logs")


def verify_halt(f):
    """A lost checkpoint must reject fresh admissions and archived retries."""
    require(f.redis.poll() is None and child_ready(f.redis_port, f.redis.pid),
            "Lost ownership of the disposable Redis instance")
    before = f.counts()
    marker = (f.env["APP__QUEUE__EXECUTION_NAMESPACE"] + ":recovery:checkpoint").encode()
    with socket.create_connection(("127.0.0.1", f.redis_port), timeout=5) as conn:
        conn.sendall(b"*2\r\n$3\r\nDEL\r\n$%d\r\n%s\r\n" % (len(marker), marker))
        with conn.makefile("rb") as reader:
            require(reader.readline(64) == b":1\r\n", "Expected one disposable checkpoint")
    for family in f.families:
        for identifier in (f"{family}-recovery-test", f"{family}-0"):
            code, _ = f.http.request(f"{PREFIX}/{family}", f.body(family, identifier), f.auth)
            require(code == 503, "Submission bypassed a missing checkpoint")
    require(f.http.request("/health")[0] == 503, "Readiness reported success after continuity loss")
    require(f.http.request(f"{PREFIX}/activity", headers=f.auth)[0] == 503,
            "Broken continuity allowed an activity report")
    request = {"transactionIds": [f"{family}-0" for family in f.families]}
    code, body = f.http.request(f"{PREFIX}/statuses", request, f.auth)
    require(code == 503 and "result" not in body, "Broken continuity exposed a status page")
    require(f.counts() == before, "A failed continuity check admitted work")
    with f.read() as db:
        require(db.execute("SELECT halted FROM control").fetchone() == (1,), "Expected durable halt")
    print("Verified missing-checkpoint rejection on new submissions and retries.")


def race_pool_intents(f):
    """Two payloads per chain, each sent twice, all competing for one fresh ID."""
    identifier = "one-global-intent"
    before = f.counts()

    def balances():
        return (int(f.evm.rpc("eth_getBalance", [EVM_RECIPIENT, "latest"]), 16),
                f.sol_balance(f.sol_recipient))

    start = balances()
    offers = [(family, amount) for amount in (1, 2) for family in f.families] * 2
    ready = Barrier(len(offers))

    def offer(item):
        family, amount = item
        body = f.body(family, identifier)
        if family == "evm":
            body["transaction"]["value"] = hex(amount)
        else:
            body["transfer"]["lamports"] = SOL_AMOUNT * amount
        ready.wait(timeout=15)
        return body, f.http.request(f"{PREFIX}/{family}", body, f.auth)

    with ThreadPoolExecutor(max_workers=len(offers)) as workers:
        replies = list(workers.map(offer, offers))
    winners = [i for i, (_, (code, _)) in enumerate(replies) if code == 202]
    require(len(winners) == 2, "Expected only one intent and its duplicate to succeed")
    family, amount = offers[winners[0]]
    body, (_, admission) = replies[winners[0]]
    for intent, (_, (code, data)) in zip(offers, replies):
        if intent == (family, amount):
            require(code == 202 and data == admission, "A retry changed the winning assignment")
        else:
            require(code == 400, "A competing intent was not rejected")
    f.wait(lambda: f.settled(before[0] + 1), "single cross-chain winner", 90)
    status = f.status(identifier)
    member = expected_member(f.public, family, identifier)
    require(f.counts() == tuple(n + 1 for n in before) and status["state"] == "terminal"
            and status["outcome"] == "success" and status["chainId"] == admission["result"]["chainId"]
            and status["signerAddress"] == admission["result"]["signerAddress"] == member,
            "Wrong durable winner")
    expected = (amount, 0) if family == "evm" else (0, SOL_AMOUNT * amount)
    processed = f.sol.rpc("getBalance", [f.sol_recipient, {"commitment": "processed"}])["value"]
    require(tuple(b - a for a, b in zip(start, balances())) == expected
            and processed == start[1] + expected[1],
            "Unexpected recipient effect in concurrent admission race")
    print(f"Verified one {family} transfer from eight competing cross-chain requests.")
    return f"{PREFIX}/{family}", body, admission, status


def check_outcomes(f):
    """Exercise contract creation, unsigned failure, revert and custom instructions."""
    saved = []

    def execute(family, body, expected):
        path = f"{PREFIX}/{family}"
        identifier = body["idempotencyKey"]
        before = f.counts()[0]
        code, data = f.http.request(path, body, f.auth)
        require(code == 202, f"{family} admission failed for {identifier}")
        f.wait(lambda: f.settled(before + 1), f"outcome for {identifier}", 90)
        status = f.status(identifier)
        require(status["state"] == "terminal" and status["outcome"] == expected
                and status["signerAddress"] == data["result"]["signerAddress"]
                and status["signerAddress"] == expected_member(f.public, family, identifier),
                f"Unexpected outcome for {identifier}")
        saved.append((path, body, data, status))
        return status

    if "evm" in f.families:
        # The initialization code returns a five-byte program which always
        # reverts. Omit gasLimit for a rejection, then set it to test a mined revert.
        creation = execute("evm", {
            "idempotencyKey": "deploy", "chainId": 31337,
            "transaction": {"data": "0x6005600c60003960056000f360006000fd"},
        }, "success")
        deploy = f.evm.rpc("eth_getTransactionReceipt", [creation["transactionHash"]])
        address = deploy["contractAddress"]
        require(deploy["status"] == "0x1" and deploy["from"].lower() == creation["signerAddress"].lower()
                and f.evm.rpc("eth_getCode", [address, "latest"]) == "0x60006000fd",
                "Unexpected contract deployment")
        unsigned = execute("evm", {
            "idempotencyKey": "estimate", "chainId": 31337, "transaction": {"to": address},
        }, "preparationFailed")
        require(not {"nonce", "transactionHash", "blockNumber"}.intersection(unsigned),
                "Unsigned failure acquired a replay identity")
        with f.read() as db:
            require(db.execute("SELECT COUNT(*) FROM attempts WHERE id='estimate'").fetchone() == (0,),
                    "Unsigned failure has a retained attempt")
        mined = execute("evm", {
            "idempotencyKey": "reverted", "chainId": 31337,
            "transaction": {"to": address, "gasLimit": 65000},
        }, "reverted")
        receipt = f.evm.rpc("eth_getTransactionReceipt", [mined["transactionHash"]])
        transaction = f.evm.rpc("eth_getTransactionByHash", [mined["transactionHash"]])
        require(receipt["status"] == "0x0" and receipt["from"].lower() == mined["signerAddress"].lower()
                and receipt["to"].lower() == address.lower() and mined["nonce"] == int(transaction["nonce"], 16)
                and int(receipt["blockNumber"], 16) == mined["blockNumber"],
                "Reverted execution lost its receipt")
        print("Verified contract creation, unsigned rejection and a mined revert.")
    if "solana" in f.families:
        # Same native transfer as the convenience API, this time using the
        # documented payer substitution and an explicit compute-unit price.
        before = f.sol_balance(f.sol_recipient)
        settled = execute("solana", {
            "idempotencyKey": "instructions", "chainId": "solana:local",
            "computeUnitLimit": 100000, "microLamportsPerUnit": 1,
            "instructions": [{
                "programId": "11111111111111111111111111111111",
                "accounts": [
                    {"pubkey": "$payer", "isSigner": True, "isWritable": True},
                    {"pubkey": f.sol_recipient, "isSigner": False, "isWritable": True},
                ],
                "encoding": "hex", "data": "02000000e803000000000000",
            }],
        }, "success")
        receipt = f.sol.rpc("getTransaction", [settled["signature"], {
            "commitment": "finalized", "maxSupportedTransactionVersion": 0, "encoding": "json"}])
        require(receipt["slot"] == settled["slot"] and receipt["meta"]["err"] is None
                and receipt["transaction"]["message"]["accountKeys"][0] == settled["signerAddress"]
                and receipt["transaction"]["signatures"] == [settled["signature"]]
                and f.sol_balance(f.sol_recipient) == before + 1000,
                "Incorrect instruction payer, signature or transfer")
        print("Verified payer substitution and compute budget on a finalized Solana transfer.")
    if len(f.families) == 2:
        saved.append(race_pool_intents(f))
    return saved


def run(f, args):
    rejection_checks(f)
    if args.check_rebuild and "solana" in f.families:
        # Exercise both memo formats, including the ID raced, retrieved after
        # payer retirement, and checked via the operator receipt endpoint.
        f.adaptive_ids = frozenset(f"solana-{i}" for i in range(0, args.count, 2))
    jobs = [(family, f"{family}-{i}") for i in range(args.count) for family in f.families]
    with ThreadPoolExecutor(max_workers=16) as pool:
        # Same-ID races in addition to independent submissions.
        offers = jobs + jobs[:len(f.families)] * 8
        results = list(pool.map(lambda pair: f.submit(*pair), offers))
    assignments = {identifier: signer for (_, identifier), signer in zip(offers, results)}
    require(all(assignments[identifier] == signer for (_, identifier), signer in zip(offers, results)),
            "Concurrent retries chose different signers")
    for family in f.families:
        body = f.body(family, f"{family}-0")
        if family == "evm":
            body["transaction"]["value"] = "0x2"
        else:
            if "priorityFee" in body:
                for field in ("targetSlots", "maxLamports"):
                    changed = dict(body["priorityFee"])
                    changed[field] += 1
                    require(f.http.request(f"{PREFIX}/solana", dict(body, priorityFee=changed), f.auth)[0] == 400,
                            "An existing Solana ID accepted different pricing")
            body["transfer"]["lamports"] += 1
        require(f.http.request(f"{PREFIX}/{family}", body, f.auth)[0] == 400, "Conflicting ID accepted")
    if len(f.families) == 2:
        cross_chain = f.body("solana", "evm-0")
        require(f.http.request(f"{PREFIX}/solana", cross_chain, f.auth)[0] == 400,
                "The same ID was allowed to move between chain families")
    previous = restart_with_more_keys(f, assignments, args.check_rebuild) if args.check_restart else None
    f.wait(lambda: f.settled(len(jobs)), "all transactions to settle", 150)
    for family in f.families:
        identifier = f"{family}-0"
        require(f.submit(family, identifier) == assignments[identifier], "Terminal retry moved the transaction")
    settled = verify_transfers(f, assignments, all_statuses=True, adaptive_ids=f.adaptive_ids)
    # Check the full public JSON, order and repetitions, including IDs from
    # both families when running the mixed demo.
    ids = list(assignments)[:30] + ["missing", jobs[0][1]]
    code, page = f.http.request(f"{PREFIX}/statuses", {"transactionIds": ids}, f.auth)
    require(code == 200 and page == {"result": [f.status(key) if key in assignments else None for key in ids]},
            "Page and individual status reads disagree")
    check_activity(f)
    if args.check_restart:
        # Pause fresh work, leaving every previous assignment readable.
        f.stop_engine()
        added = [key for family in f.families for key in f.public[family] if key not in f.funded[family]]
        f.public = rotate(f, "drain", "draining.pool.json", "paused.pool.json", added)
        f.env["ENGINE_SIGNER_POOLS_FILE"] = str(f.dir / "paused.pool.json")
        f.start_engine()
        check_activity(f)
        before = f.counts()
        for family in f.families:
            key = f"{family}-0"
            require(f.submit(family, key) == assignments[key], "Paused retry moved")
            fresh = f.body(family, f"paused-{family}")
            require(f.http.request(f"{PREFIX}/{family}", fresh, f.auth)[0] == 400,
                    "All-draining pool accepted new work")
        require(f.counts() == before, "Paused admissions changed the journal")
        # Resume one funded key in each family. New transactions must
        # choose exactly those keys. The newly generated keys have no funds.
        f.stop_engine()
        eligible = [f.funded[family][0] for family in f.families]
        f.public = rotate(f, "resume", "paused.pool.json", "resumed.pool.json", eligible)
        f.env["ENGINE_SIGNER_POOLS_FILE"] = str(f.dir / "resumed.pool.json")
        f.start_engine()
        archived = check_outcomes(f)
        print("Verified that only resumed addresses received new work.")
        before = f.counts()
        # Once all work is durably terminal, retire every original member.
        # Exact retries still return their historical public addresses.
        f.stop_engine()
        retired = f.dir / "replacement.pool.json"
        f.public = f.pool_command("inspect", "--file", retired)
        f.env["ENGINE_SIGNER_POOLS_FILE"] = str(retired)
        f.start_engine()
        check_activity(f)
        for family in f.families:
            identifier = f"{family}-0"
            f.submit(family, identifier, archived_signer=assignments[identifier])
            archived_result = f.status(identifier)
            require(archived_result["signerAddress"] == assignments[identifier], "Lost archived result")
            if family == "solana":
                url = f"{PREFIX}/transactions/{identifier}/reconcile-solana"
                request = {"signature": archived_result["signature"]}
                check_revocation(f, previous, url, request)
                require(f.http.request(url, request, f.auth) == (200, {"result": archived_result}),
                        "Operator check changed a retired payer's receipt")
        for path, body, admission, expected in archived:
            require(f.http.request(path, body, f.auth) == (202, admission),
                    "An archived outcome changed its assignment")
            require(f.status(body["idempotencyKey"]) == expected, "An archived outcome changed")
        require(f.counts() == before, "Archived retry created work")
        print("Verified token rotation across live and archived operations.")
    for family, counts in settled.items():
        print(f"{family.upper()}  {sum(counts)} settled   transactions per signer  {counts}")
        print(json.dumps(f.status(f"{family}-0"), indent=2))
    print("Verified chain receipts, sender balances, idempotency and final outcomes.")
    if args.check_restart:
        verify_halt(f)
    check_no_secrets(f, previous)


def demo_commands(f):
    """Print commands that keep the temporary token off stdout and out of argv."""
    headers = f.dir / "demo.headers"
    with os.fdopen(os.open(headers, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600), "w") as output:
        output.write(f"{TOKEN_HEADER}: {f.token}\nContent-Type: application/json\n")
    curl = 'curl -q --noproxy 127.0.0.1 -sS -H "@$DEMO_HEADERS"'
    commands = [
        f'DEMO_URL=http://127.0.0.1:{f.http.number}',
        f'DEMO_HEADERS={shlex.quote(str(headers))}',
        f'{curl} "$DEMO_URL/v1/pools"',
    ]
    for family in f.families:
        identifier = f"{family}-1"
        body = json.dumps(f.body(family, identifier), separators=(",", ":"))
        commands.extend([
            f'{curl} -d {shlex.quote(body)} "$DEMO_URL{PREFIX}/{family}"',
            f'{curl} "$DEMO_URL{PREFIX}/transactions/{identifier}"',
        ])
    return commands


def serve(f):
    stopping = Event()
    previous = signal.signal(signal.SIGTERM, lambda *_: stopping.set())
    try:
        print(f"Local pool ready with {f.members} funded signers per chain. "
              "Use only test funds. Ctrl+C stops the services and removes the keys and journal.")
        print("Run these commands in another terminal. Repeat the final GET for the outcome. "
              "Use a new ID for each new operation.\n")
        print("\n".join(demo_commands(f)), flush=True)
        while not stopping.wait(0.5):
            for name, child in f.children:
                if child.poll() is not None:
                    raise RuntimeError(f"{name} exited unexpectedly with code {child.returncode}")
    except KeyboardInterrupt:
        pass
    finally:
        signal.signal(signal.SIGTERM, previous)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--chain", choices=["evm", "solana", "both"], default="evm")
    parser.add_argument("--members", type=int, default=4, help="signers per family")
    parser.add_argument("--count", type=int, help="transfers per family in the automated demo (default 32)")
    parser.add_argument("--serve", action="store_true", help="leave the local API running for your own requests")
    parser.add_argument("--bin-dir", type=Path, help="use existing binaries and skip the release build")
    parser.add_argument("--solana-bin-dir", type=Path, default=os.environ.get("SOLANA_BIN_DIR") or None,
                        help="directory with solana-test-validator (default SOLANA_BIN_DIR or PATH)")
    parser.add_argument("--check-restart", action="store_true", help="also crash, grow and retire keys, verify outcomes and halt on checkpoint loss")
    parser.add_argument("--check-rebuild", action="store_true",
                        help="include restart checks and rebuild missing queue projections (needs redis-cli)")
    args = parser.parse_args()
    if args.serve and (args.check_restart or args.check_rebuild or args.count is not None):
        parser.error("--serve starts without submitting transfers and cannot be combined with checks or --count")
    if args.count is None:
        args.count = 32
    if args.check_rebuild:
        args.check_restart = True
        tool("redis-cli", os.environ.get("REDIS_CLI_BIN"))
    limit = 256 if args.serve else 32
    if not 1 <= args.members <= limit or not 1 <= args.count <= 500:
        parser.error(f"Choose 1 to {limit} members and 1 to 500 transfers")
    families = ("evm", "solana") if args.chain == "both" else (args.chain,)
    preflight(families, args.solana_bin_dir)
    bins = build_binaries(args.bin_dir)
    print(f"Starting disposable {', '.join(families)} nodes and Redis on loopback.", flush=True)
    with local_fixture(bins, families, args.members, solana_bin_dir=args.solana_bin_dir,
                       depth=5 if args.check_restart else 2) as f:
        if args.serve:
            serve(f)
        else:
            run(f, args)


if __name__ == "__main__":
    main()
