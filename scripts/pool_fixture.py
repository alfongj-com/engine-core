"""Loopback-only, disposable processes shared by the pool demo and benchmarks."""
import concurrent.futures
import contextlib
import hashlib
import http.client
import itertools
import json
import os
from pathlib import Path
import shutil
import sqlite3
import subprocess
import tempfile
import threading
import time
import uuid

from local_redis_tests import child_ready
from local_solana_recovery import ROOT, port, stop, validator_ports

EVM_RECIPIENT = "0x1111111111111111111111111111111111111111"
EVM_FUNDS = 10**24
DEFAULT_EVM_ID = 31337
DEFAULT_GAS_LIMIT = 100_000_000
SOL_FUNDS = 100_000_000_000
SOL_AMOUNT = 1_000
PREFIX = "/v1/pools/payments"
TOKEN_HEADER = "x-engine-signing-token"


class AdmissionOverloaded(AssertionError):
    """A definite HTTP 429 from the local server, distinct from a lost reply."""


def require(condition, message):
    if not condition:
        raise AssertionError(message)


def build_binaries(directory):
    if directory:
        path = directory.resolve()
    else:
        subprocess.run(["cargo", "build", "--release", "--locked", "-p", "thirdweb-engine", "--bins"],
                       cwd=ROOT, check=True)
        # Cargo resolves a relative target directory from the build directory.
        target = os.environ.get("CARGO_TARGET_DIR") or os.environ.get("CARGO_BUILD_TARGET_DIR") or "target"
        path = (ROOT / target / "release").resolve()
    for binary in ("thirdweb-engine", "engine-pool"):
        require(os.access(path / binary, os.X_OK), f"Missing executable {path / binary}")
    return path


def tool(name, override=None):
    binary = shutil.which(str(override or name))
    if not binary:
        raise SystemExit(f"Cannot find {name}. Install it on PATH or check the configured path.")
    # Keep the executable name for multi-call programs such as Ubuntu's redis-server.
    return str(Path(binary).absolute())


def preflight(families, solana_bin_dir):
    """Report missing local services before starting a potentially long Rust build."""
    tool("redis-server", os.environ.get("REDIS_SERVER_BIN"))
    if "evm" in families:
        tool("anvil", os.environ.get("ANVIL_BIN"))
    if "solana" in families:
        validator = solana_bin_dir / "solana-test-validator" if solana_bin_dir else None
        tool("solana-test-validator", validator)


class Client:
    """Reuse loopback sockets per thread. No redirects, implicit retries or HTTP proxies."""
    def __init__(self, number):
        self.number = number
        self.local = threading.local()

    def request(self, path, body=None, headers=None):
        if not hasattr(self.local, "socket"):
            self.local.socket = http.client.HTTPConnection("127.0.0.1", self.number, timeout=20)
        conn = self.local.socket
        try:
            conn.request("GET" if body is None else "POST", path,
                         None if body is None else json.dumps(body).encode(),
                         {"Content-Type": "application/json", **(headers or {})})
            response = conn.getresponse()
            data = json.loads(response.read())
            # An extractor can reject a request before consuming its body.
            # The server may then close the connection after writing the error.
            if response.status >= 400:
                conn.close()
            return response.status, data
        except Exception:
            conn.close()
            raise

    def rpc(self, method, params):
        code, result = self.request("/", {"jsonrpc": "2.0", "id": 1, "method": method, "params": params})
        require(code == 200 and "result" in result, f"Local RPC {method} failed: {result.get('error')}")
        return result["result"]

    def close(self):
        if hasattr(self.local, "socket"):
            self.local.socket.close()


class Fixture:
    def __init__(self, directory, binaries, families, members, *, solana_bin_dir=None,
                 window=50, workers=100, block_seconds=1, depth=2, poll_seconds=1, lease_seconds=600,
                 solana_recipients=1, queue_poll_ms=20, broadcast_concurrency=32, status_batch_ms=5,
                 preparation_concurrency=32, ledger_shred_limit=None, evm_chain_id=DEFAULT_EVM_ID,
                 gas_limit=DEFAULT_GAS_LIMIT, rpc_delay_ms=None, leader_routing=False, solana_proxy=None,
                 adaptive_all=False):
        self.dir = Path(directory).resolve()
        self.bins = binaries
        self.families = tuple(families)
        self.members = members
        require(type(evm_chain_id) is int and 0 < evm_chain_id < 2**64, "Invalid EVM chain ID")
        require(type(gas_limit) is int and 21000 <= gas_limit < 2**64, "Invalid block gas limit")
        self.evm_chain_id, self.gas_limit = evm_chain_id, gas_limit
        self.rpc_delay_ms = rpc_delay_ms
        self.proxy = None
        self.window, self.workers = window, workers
        self.queue_poll_ms, self.broadcast_concurrency = queue_poll_ms, broadcast_concurrency
        self.block_seconds, self.depth = block_seconds, depth
        self.poll_seconds, self.lease_seconds = poll_seconds, lease_seconds
        self.solana_bin_dir = solana_bin_dir
        self.ledger_shred_limit = ledger_shred_limit
        self.preparation_concurrency = preparation_concurrency
        self.status_batch_ms = status_batch_ms
        self.recipient_count = solana_recipients
        self.adaptive_ids = frozenset()
        self.adaptive_all = adaptive_all
        self.leader_routing = leader_routing
        self.solana_proxy = solana_proxy
        self.redis_port = port()
        self.http = Client(port())
        self.evm = Client(port())
        self.sol = Client(port(True))
        self.journal = self.dir / "recovery.sqlite"
        self.keys = self.dir / "payments.pool.json"
        self.token = uuid.uuid4().hex + uuid.uuid4().hex
        self.auth = {TOKEN_HEADER: self.token}
        self.children = []
        self.logs = []
        # Do not inherit credentials, application overrides, proxies or real CLI profiles.
        self.clean = {k: os.environ[k] for k in ("PATH", "LANG", "LD_LIBRARY_PATH", "DYLD_LIBRARY_PATH")
                      if k in os.environ}
        self.clean.update(HOME=str(self.dir), TMPDIR=str(self.dir), RUST_LOG="warn")
        self.version = {}

    def spawn(self, name, command, env=None):
        stream = (self.dir / (name + ".log")).open("ab")
        self.logs.append(stream)
        child = subprocess.Popen(list(map(str, command)), cwd=ROOT / "server" if env else self.dir,
                                 env=env or self.clean, stdout=stream, stderr=subprocess.STDOUT)
        self.children.append((name, child))
        return child

    def wait(self, check, label, timeout=60):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            for name, child in self.children:
                if child.poll() is not None:
                    raise RuntimeError(f"{name} exited unexpectedly with code {child.returncode}")
            try:
                result = check()
                if result:
                    return result
            except (OSError, http.client.HTTPException):
                pass
            time.sleep(0.1)
        raise TimeoutError(f"Timeout waiting for {label}")

    def pool_command(self, *args):
        output = subprocess.check_output([self.bins / "engine-pool", *args], cwd=self.dir, env=self.clean)
        return json.loads(output)[0]

    def start(self):
        self.public = self.pool_command("generate", "--name", "payments", "--out", self.keys,
                                       "--evm", str(self.members if "evm" in self.families else 0),
                                       "--solana", str(self.members if "solana" in self.families else 0))
        require(self.public == self.pool_command("inspect", "--file", self.keys), "Pool readback failed")
        self.funded = self.public
        database = self.dir / "redis"
        database.mkdir(mode=0o700)
        self.redis = self.spawn("redis", [tool("redis-server", os.environ.get("REDIS_SERVER_BIN")),
                             "--bind", "127.0.0.1", "--port", self.redis_port, "--dir", database,
                             "--save", "", "--appendonly", "yes", "--appendfsync", "always"])
        self.wait(lambda: child_ready(self.redis_port, self.redis.pid), "disposable Redis")
        if "evm" in self.families:
            self.start_evm()
        if "solana" in self.families:
            self.start_solana()

        self.env = dict(self.clean, APP_ENVIRONMENT="production", ENGINE_SIGNER_POOLS_FILE=str(self.keys),
                        ENGINE_SIGNING_TOKEN=self.token, APP__REDIS__URL=f"redis://127.0.0.1:{self.redis_port}/",
                        APP__SERVER__HOST="127.0.0.1", APP__SERVER__PORT=str(self.http.number),
                        APP__RECOVERY__JOURNAL_PATH=str(self.journal), APP__QUEUE__EXECUTION_NAMESPACE=uuid.uuid4().hex,
                        APP__QUEUE__POLLING_INTERVAL_MS=str(self.queue_poll_ms),
                        APP__QUEUE__LEASE_DURATION_SECONDS=str(self.lease_seconds), APP__QUEUE__EOA_MAX_INFLIGHT=str(self.window),
                        APP__QUEUE__SOLANA_CONFIRMATION_POLL_INTERVAL_SECONDS=str(self.poll_seconds))
        # The observer and the final receipt audit always use the node directly.
        # Only Engine traffic sees the optional loopback RPC delay and meter.
        evm_url = f"http://127.0.0.1:{self.evm.number}"
        sol_url = f"http://127.0.0.1:{self.sol.number}"
        if self.solana_proxy is not None:
            require(self.families == ("solana",) and self.rpc_delay_ms is None, "Expected one Solana proxy")
            self.proxy = self.solana_proxy(sol_url)
            sol_url = self.proxy.url
        if self.rpc_delay_ms is not None:
            from capacity_faults import FaultPlan, RpcFaultProxy
            require(len(self.families) == 1, "Meter one chain per trial")
            plan = FaultPlan(http_delay_ms=self.rpc_delay_ms, max_inflight=512)
            if "evm" in self.families:
                self.proxy = RpcFaultProxy(evm_url, plan)
                evm_url = self.proxy.url
            else:
                self.proxy = RpcFaultProxy(sol_url, plan)
                sol_url = self.proxy.url
        if "evm" in self.families:
            self.env["APP__QUEUE__EOA_PREPARATION_CONCURRENCY"] = str(self.preparation_concurrency)
            self.env["APP__QUEUE__EOA_BROADCAST_CONCURRENCY"] = str(self.broadcast_concurrency)
            prefix = f"APP__EVM_RPC__ENDPOINTS__{self.evm_chain_id}"
            self.env[prefix + "__URL"] = evm_url
            self.env[prefix + "__FINALITY__MODE"] = "depth"
            self.env[prefix + "__FINALITY__CONFIRMATIONS"] = str(self.depth)
        if "solana" in self.families:
            self.env["APP__SOLANA__STATUS_BATCHING_ENABLED"] = "true"
            self.env["APP__SOLANA__STATUS_BATCH_WINDOW_MS"] = str(self.status_batch_ms)
            if self.leader_routing:
                self.env["APP__SOLANA__LOCAL__LEADER_ROUTING"] = "true"
        for network in ("LOCAL", "DEVNET", "MAINNET"):
            self.env[f"APP__SOLANA__{network}__HTTP_URL"] = sol_url
            self.env[f"APP__SOLANA__{network}__WS_URL"] = f"ws://127.0.0.1:{self.sol.number + 1}"
        for queue in ("WEBHOOK", "EXTERNAL_BUNDLER_SEND", "USEROP_CONFIRM", "EOA_EXECUTOR", "SOLANA_EXECUTOR"):
            concurrency = {"EOA_EXECUTOR": self.workers if "evm" in self.families else 1,
                           "SOLANA_EXECUTOR": self.workers if "solana" in self.families else 1}.get(queue, 1)
            self.env[f"APP__QUEUE__{queue}_WORKERS"] = str(concurrency)
        self.command("--initialize-recovery")
        self.start_engine()

    def start_evm(self):
        self.spawn("anvil", [tool("anvil", os.environ.get("ANVIL_BIN")), "--port", self.evm.number,
                             "--host", "127.0.0.1", "--chain-id", self.evm_chain_id, "--block-time", self.block_seconds,
                             "--gas-limit", self.gas_limit, "--silent"])
        self.wait(lambda: self.evm.rpc("eth_chainId", []) == hex(self.evm_chain_id), "disposable Anvil")
        self.version["anvil"] = self.evm.rpc("web3_clientVersion", [])
        for address in self.public["evm"]:
            self.evm.rpc("anvil_setBalance", [address, hex(EVM_FUNDS)])

    def start_solana(self):
        # Keep the EVM demo independent of the Solana load-test stack.
        from capacity_campaign import SOLANA_LEDGER_SHRED_LIMIT

        self.sol_recipients = self.pool_command("generate", "--name", "recipient", "--out",
                                                self.dir / "recipient.pool.json", "--solana",
                                                str(self.recipient_count))["solana"]
        require(len(set(self.sol_recipients)) == self.recipient_count
                and not set(self.sol_recipients).intersection(self.public["solana"]),
                "Duplicate Solana fixture account")
        self.sol_recipient = self.sol_recipients[0]
        accounts = self.dir / "genesis-accounts"
        accounts.mkdir(mode=0o700)
        for address in [*self.sol_recipients, *self.public["solana"]]:
            data = {"pubkey": address, "account": {"lamports": SOL_FUNDS, "data": ["", "base64"],
                    "owner": "11111111111111111111111111111111", "executable": False, "rentEpoch": 0, "space": 0}}
            (accounts / f"{address}.json").write_text(json.dumps(data))
        validator = tool("solana-test-validator", self.solana_bin_dir / "solana-test-validator" if self.solana_bin_dir else None)
        # Keep the first signature queryable through the post-load audit.
        limit = self.ledger_shred_limit
        if limit is None:
            limit = SOLANA_LEDGER_SHRED_LIMIT
        self.spawn("validator", [validator, "--quiet", "--reset", "--ledger", self.dir / "ledger",
                                 "--limit-ledger-size", limit,
                                 "--rpc-port", self.sol.number, "--faucet-port", port(), "--gossip-port", port(),
                                 "--dynamic-port-range", validator_ports(), "--bind-address", "127.0.0.1",
                                 "--account-dir", accounts])
        self.wait(lambda: self.sol.rpc("getHealth", []) == "ok", "disposable Solana validator", 120)
        self.version["agave"] = self.sol.rpc("getVersion", [])["solana-core"]
        # At genesis getHealth can succeed before a finalized bank is available.
        self.wait(lambda: self.sol.rpc("getSlot", [{"commitment": "finalized"}]) > 0,
                  "a finalized local slot")
        require(not any(self.sol_credits()), "Incorrect genesis balance")

    def sol_destination(self, identifier):
        """Round robin by scheduled position, independent of payer or client drops."""
        if len(self.sol_recipients) == 1:
            return self.sol_recipient
        prefix, _, position = identifier.partition("-")
        require(prefix == "solana" and position.isdecimal(), "Expected a scheduled Solana ID")
        return self.sol_recipients[int(position) % len(self.sol_recipients)]

    def sol_credits(self):
        """Count recipients in one finalized bank. Never sum staggered RPC reads."""
        if len(self.sol_recipients) == 1:
            balances = [self.sol_balance(self.sol_recipient)]
        else:
            rows = self.sol.rpc("getMultipleAccounts", [
                self.sol_recipients, {"commitment": "finalized", "encoding": "base64"}])["value"]
            require(len(rows) == len(self.sol_recipients) and all(rows), "Missing Solana recipient")
            balances = [row["lamports"] for row in rows]
        credits = [balance - SOL_FUNDS for balance in balances]
        require(all(value >= 0 and value % SOL_AMOUNT == 0 for value in credits),
                "Unexpected recipient balance delta")
        return [value // SOL_AMOUNT for value in credits]

    def sol_balance(self, address):
        return self.sol.rpc("getBalance", [address, {"commitment": "finalized"}])["value"]

    def command(self, *options, env=None, expect_error=False):
        result = subprocess.run([self.bins / "thirdweb-engine", *options], cwd=ROOT / "server",
                                env=env or self.env, timeout=45, capture_output=True)
        require((result.returncode != 0) == expect_error, f"Unexpected result from engine {' '.join(options)}")
        return result

    def start_engine(self):
        self.engine = self.spawn("engine", [self.bins / "thirdweb-engine"], self.env)
        self.wait(lambda: self.http.request("/health")[0] == 200, "Engine health")
        code, result = self.http.request("/v1/pools", headers=self.auth)
        require(code == 200 and result["result"] == [self.public], "Public members differ from verified keys")

    def stop_engine(self, crash=False):
        self.http.close()
        stop(self.engine, crash)
        self.children.remove(("engine", self.engine))

    def body(self, family, identifier):
        if family == "evm":
            return {"chainId": self.evm_chain_id, "idempotencyKey": identifier,
                    "transaction": {"to": EVM_RECIPIENT, "value": "0x1", "gasLimit": 21000}}
        body = {"chainId": "solana:local", "idempotencyKey": identifier,
                "transfer": {"to": self.sol_destination(identifier), "lamports": SOL_AMOUNT}}
        if self.adaptive_all or identifier in self.adaptive_ids:
            body["priorityFee"] = {"type": "adaptive", "targetSlots": 2, "maxLamports": 713}
        return body

    def submit(self, family, identifier, *, archived_signer=None):
        code, data = self.http.request(f"{PREFIX}/{family}", self.body(family, identifier), self.auth)
        if code == 429:
            raise AdmissionOverloaded(f"{family} admission returned 429")
        require(code == 202, f"{family} admission returned {code}")
        record = data["result"]
        expected = [archived_signer] if archived_signer is not None else self.public[family]
        require(record["transactionId"] == identifier and record["pool"] == "payments"
                and record["signerAddress"] in expected, "Unrecognized assignment")
        return record["signerAddress"]

    def status(self, identifier):
        code, data = self.http.request(f"{PREFIX}/transactions/{identifier}", headers=self.auth)
        require(code == 200, f"Status returned {code}")
        return data["result"]

    @contextlib.contextmanager
    def read(self):
        with contextlib.closing(sqlite3.connect(f"{self.journal.as_uri()}?mode=ro", uri=True, timeout=5)) as db:
            db.execute("BEGIN")
            yield db

    def counts(self):
        with self.read() as db:
            return db.execute("SELECT COUNT(*),COUNT(replay_key),COUNT(*) FILTER(WHERE state='terminal') FROM admissions").fetchone()

    def progress(self):
        """Use covering indexes for load samples. Audit actual states separately at the end."""
        with self.read() as db:
            return db.execute("""
                SELECT (SELECT COUNT(*) FROM admissions),
                       (SELECT COUNT(*) FROM admissions WHERE replay_key IS NOT NULL),
                       (SELECT COUNT(*) FROM (SELECT DISTINCT id FROM terminal_evidence))
            """).fetchone()

    def settled(self, count):
        """A staged terminal row can be visible before its checkpoint is acknowledged."""
        with self.read() as db:
            # The first query uses live_admission_ids. Avoid repeatedly scanning
            # completed payload history while a large burst drains.
            if db.execute("SELECT 1 FROM admissions WHERE state='admitted' LIMIT 1").fetchone():
                return False
            return db.execute("""
                SELECT COUNT(*) = ?
                       AND COUNT(*) FILTER (WHERE state='terminal') = ?
                       AND NOT EXISTS (SELECT 1 FROM projection_pending)
                       AND (SELECT halted FROM control) = 0
                FROM admissions
            """, (count, count)).fetchone() == (1,)

    def close(self):
        for client in (self.http, self.evm, self.sol):
            client.close()
        for _, child in reversed(self.children):
            stop(child)
        if self.proxy is not None:
            self.proxy.close()
        for stream in self.logs:
            stream.close()


@contextlib.contextmanager
def local_fixture(*args, **kwargs):
    with tempfile.TemporaryDirectory(prefix="engine-pools-") as directory:
        fixture = Fixture(directory, *args, **kwargs)
        try:
            fixture.start()
            yield fixture
        finally:
            fixture.close()


def expected_member(original, family, identifier, evm_chain_id=DEFAULT_EVM_ID):
    """Compute the bucket independently, using the membership at first admission."""
    digest = hashlib.sha256(b"engine-core/pool/v1")
    chain = f"evm:{evm_chain_id}" if family == "evm" else "solana:local"
    for component in (original["name"], chain, identifier):
        encoded = component.encode()
        digest.update(len(encoded).to_bytes(8, "big") + encoded)
    number = int.from_bytes(digest.digest()[:8], "big")
    members = original[family]
    if original.get("draining"):
        members = [key for key in members if key not in original["draining"]]
    require(members, "No eligible member")
    return members[(number * len(members)) // 2**64]


def check_sol_wire(wire, identifier, signature, wallet, recipient, *, decode_budget=False, adaptive=False, work_bytes=0):
    """Decode the original transaction independently of the Engine signer and journal."""
    import base64
    import struct
    from capacity_faults import FaultError, decode_solana_wire
    try:
        decoded = decode_solana_wire(wire, expected_txid=identifier, decode_budget=decode_budget,
                                     adaptive=adaptive, work_bytes=work_bytes)
    except (FaultError, ValueError) as error:
        raise AssertionError("Malformed Solana wire or wrong signed memo") from error
    expected = {
        "programId": "11111111111111111111111111111111",
        "accounts": [
            {"pubkey": wallet, "isSigner": True, "isWritable": True},
            {"pubkey": recipient, "isSigner": False, "isWritable": True},
        ],
        "data": base64.b64encode(struct.pack("<IQ", 2, SOL_AMOUNT)).decode(),
        "encoding": "base64",
    }
    require(decoded["signature"] == signature and decoded["intent_fields"]["payer"] == wallet
            and decoded["intent_fields"]["instructions"] == [expected],
            "Solana signed instructions differ from the scheduled transfer")
    return decoded["intent_fields"].get("budget")


def settlement_rows(fixture, assignments, all_statuses, *, allow_solana_reverts=False):
    """Stream a consistent journal snapshot, retaining one intent's attempts at a time."""
    count = len(assignments)
    with fixture.read() as db:
        require(not db.execute("PRAGMA foreign_key_check").fetchone(), "Dangling journal rows")
        inventory = db.execute("""
            SELECT COUNT(*), COUNT(DISTINCT replay_key),
                   COUNT(*) FILTER (WHERE state='terminal'),
                   (SELECT COUNT(*) FROM terminal_evidence),
                   (SELECT COUNT(*) FROM projection_pending),
                   (SELECT halted FROM control)
            FROM admissions""").fetchone()
        require(inventory == (count, count, count, count, 0, 0),
                "Incomplete, halted or inconsistent journal inventory")
        rows = db.execute("""
            SELECT a.id,a.kind,a.replay_key,t.evidence
            FROM admissions AS a JOIN terminal_evidence AS t USING(id) ORDER BY a.id""")
        checked, previous, seen = set(), None, 0
        for identifier, kind, replay, evidence in rows:
            require(identifier in assignments and identifier != previous,
                    "Duplicate or unexpected terminal identity")
            previous = identifier
            seen += 1
            attempts = {}
            for key, body in db.execute("SELECT replay_key,payload FROM attempts WHERE id=?", (identifier,)):
                wire = json.loads(body)
                identity = (key, wire.get("transactionHash", wire.get("signature")))
                require(key == replay and identity not in attempts, "Duplicate or conflicting attempt")
                attempts[identity] = (wire["signedTransaction"] if "transactionHash" in wire
                                      else wire["attempt"]["signed_transaction"])
            wallet = assignments[identifier]
            proof = json.loads(evidence)
            require(proof["outcome"] == "success"
                    or (allow_solana_reverts and kind == "solana" and proof["outcome"] == "reverted"),
                    "Unexpected terminal failure")
            require(kind in ("eoa", "solana"), "Unexpected admission family")
            family = "evm" if kind == "eoa" else "solana"
            require(wallet == expected_member(fixture.funded, family, identifier, fixture.evm_chain_id),
                    "Incorrect signer bucket")
            identity = proof["transactionHash" if family == "evm" else "signature"]
            require((replay, identity) in attempts,
                    "Winning receipt is not bound to the original replay identity")
            if family == "solana":
                require(len(attempts) == 1 and replay == f"solana:solana:local:{identity}",
                        "Solana signature changed")
            if all_statuses or wallet not in checked:
                status = fixture.status(identifier)
                require(status["transactionId"] == identifier and status["signerAddress"] == wallet
                        and status["state"] == "terminal" and status["outcome"] == proof["outcome"]
                        and status.get("transactionHash", status.get("signature")) == identity,
                        "Status endpoint disagrees with durable settlement")
                checked.add(wallet)
            yield family, wallet, identity, replay, proof, identifier, attempts[replay, identity]
        require(seen == count, "Missing terminal evidence")


def verify_transfers(fixture, assignments, *, all_statuses=False, adaptive_ids=frozenset()):
    """Bind every ID to its replay key, signed attempt, receipt and actual debits after timing."""
    from collections import Counter, defaultdict

    def receipt(item):
        family, wallet, identity, replay, proof, identifier, wire = item
        if family == "evm":
            tx = fixture.evm.rpc("eth_getTransactionByHash", [identity])
            result = fixture.evm.rpc("eth_getTransactionReceipt", [identity])
            require(isinstance(tx, dict) and isinstance(result, dict),
                    f"Missing EVM transaction or receipt for {identifier}")
            nonce = int(tx["nonce"], 16)
            require(fixture.evm.rpc("eth_getRawTransactionByHash", [identity]) == wire,
                    "EVM receipt winner differs from its retained signed bytes")
            require(result["status"] == "0x1" and tx["from"].lower() == wallet.lower()
                    and int(tx["chainId"], 16) == fixture.evm_chain_id and tx["input"] == "0x"
                    and tx["to"].lower() == EVM_RECIPIENT and int(tx["value"], 16) == 1
                    and tx["hash"] == result["transactionHash"] == identity
                    and replay == f"evm:{fixture.evm_chain_id}:{wallet.lower()}:{nonce}"
                    and result["blockHash"] == proof["finality"]["blockHash"]
                    and int(result["blockNumber"], 16) == proof["finality"]["blockNumber"],
                    "Invalid EVM receipt, amount, nonce or sender")
            return family, wallet, nonce, 1 + int(result["gasUsed"], 16) * int(result["effectiveGasPrice"], 16)
        adaptive = fixture.adaptive_all or identifier in adaptive_ids
        budget = check_sol_wire(wire, identifier, identity, wallet, fixture.sol_destination(identifier),
                                decode_budget=adaptive, adaptive=adaptive)
        result = fixture.sol.rpc("getTransaction", [identity, {
            "commitment": "finalized", "maxSupportedTransactionVersion": 0, "encoding": "base64"}])
        require(isinstance(result, dict) and isinstance(result.get("meta"), dict),
                f"Missing finalized Solana history for {identifier} at slot {proof['slot']}. "
                "Check validator retention before repeating the trial.")
        meta = result["meta"]
        if adaptive:
            require(set(budget) == {"units", "price", "data_limit"} and 0 < budget["units"] <= 1_400_000
                    and 1 << 20 <= budget["data_limit"] <= 64 << 20
                    and meta["fee"] - 5_000 == (budget["units"] * budget["price"] + 999_999) // 1_000_000 <= 713,
                    "Rebuilt Solana budget differs from its admitted cap or receipt")
        # The independent decoder fixes the signer and destination at indexes 0 and 1.
        require(result["transaction"] == [wire, "base64"] and result["slot"] == proof["slot"]
                and meta["err"] is None
                and meta["postBalances"][1] - meta["preBalances"][1] == SOL_AMOUNT
                and meta["preBalances"][0] - meta["postBalances"][0] == SOL_AMOUNT + meta["fee"],
                "Finalized Solana transaction differs from the retained attempt or expected debits")
        return family, wallet, fixture.sol_destination(identifier), SOL_AMOUNT + meta["fee"]

    debits, distribution, credits, nonces = Counter(), Counter(), Counter(), defaultdict(set)
    # Executor.map otherwise keeps an unbounded queue of futures and signed wires.
    with contextlib.closing(settlement_rows(fixture, assignments, all_statuses)) as work, \
            concurrent.futures.ThreadPoolExecutor(max_workers=12) as pool:
        while batch := list(itertools.islice(work, 256)):
            for family, signer, position, cost in pool.map(receipt, batch):
                debits[signer] += cost
                distribution[signer] += 1
                if family == "evm":
                    nonces[signer].add(position)
                else:
                    credits[position] += 1
    if "evm" in fixture.families:
        for wallet in fixture.public["evm"]:
            require(nonces[wallet] == set(range(distribution[wallet]))
                    and int(fixture.evm.rpc("eth_getTransactionCount", [wallet, "latest"]), 16) == distribution[wallet]
                    and int(fixture.evm.rpc("eth_getBalance", [wallet, "latest"]), 16) == (EVM_FUNDS if wallet in fixture.funded["evm"] else 0) - debits[wallet],
                    "EVM nonce gap, duplicate or incorrect sender debit")
        require(int(fixture.evm.rpc("eth_getBalance", [EVM_RECIPIENT, "latest"]), 16)
                == sum(distribution[w] for w in fixture.public["evm"]), "Incorrect EVM settlement total")
    if "solana" in fixture.families:
        for wallet in fixture.public["solana"]:
            require(fixture.sol_balance(wallet) == (SOL_FUNDS if wallet in fixture.funded["solana"] else 0) - debits[wallet], "Incorrect Solana payer debit")
        require(fixture.sol_credits() == [credits[key] for key in fixture.sol_recipients],
                "Incorrect SOL settlement per recipient")
    return {family: [distribution[w] for w in fixture.public[family]] for family in fixture.families}
