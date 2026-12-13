#!/usr/bin/env python3
"""Run real pooled transactions locally. The processes, funds and keys are disposable."""
import argparse
from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
import socket

from pool_fixture import PREFIX, TOKEN_HEADER, build_binaries, local_fixture, require, verify_transfers


def rejection_checks(f):
    """Reject ambiguous or unsafe input before allocating any journal identity."""
    code, schema = f.http.request("/api.json")
    require(code == 200, "Missing OpenAPI document")
    for path in ["/v1/pools", "/v1/pools/{pool}/evm", "/v1/pools/{pool}/solana",
                 "/v1/pools/{pool}/transactions/{id}"]:
        require(path in schema["paths"], f"Undocumented pool route {path}")
    for path in ["/v1/pools", f"{PREFIX}/transactions/unknown"]:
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
                        dict(body, transfer={"to": "not-a-key", "lamports": 1})]
        for item in invalid:
            require(f.http.request(path, item, f.auth)[0] == 400, "Invalid payload accepted")
    require(f.counts() == (0, 0, 0), "Rejected requests created durable work")


def restart_with_more_keys(f, assignments):
    """Kill with live assignments, enlarge the pool, then resubmit all original IDs."""
    f.wait(lambda: f.counts()[1] > 0, "a durable attempt")
    f.stop_engine(crash=True)
    require(f.counts()[2] < len(assignments), "Crash cut missed unfinalized work")
    missing = f.env.copy()
    del missing["ENGINE_SIGNER_POOLS_FILE"]
    result = f.command(env=missing, expect_error=True)
    require(b"missing pool signer" in result.stderr, "Startup did not fence missing keys")
    output = f.dir / "extended.pool.json"
    f.public = f.pool_command("extend", "--file", f.keys, "--name", "payments", "--out", output,
                              "--evm", str(f.members if "evm" in f.families else 0),
                              "--solana", str(f.members if "solana" in f.families else 0))
    f.env["ENGINE_SIGNER_POOLS_FILE"] = str(output)
    f.start_engine()
    for identifier, signer in assignments.items():
        require(f.submit(identifier.split("-")[0], identifier) == signer, "A retry changed signers")


def check_no_secrets(f):
    """Scan the disposable journal, WAL, Redis AOF and application logs for fixture secrets."""
    needles = [f.token.encode()]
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
    require(f.counts() == before, "A failed continuity check admitted work")
    with f.read() as db:
        require(db.execute("SELECT halted FROM control").fetchone() == (1,), "Expected durable halt")
    print("Verified missing-checkpoint rejection on new submissions and retries.")


def run(f, args):
    rejection_checks(f)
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
            body["transfer"]["lamports"] += 1
        require(f.http.request(f"{PREFIX}/{family}", body, f.auth)[0] == 400, "Conflicting ID accepted")
    if len(f.families) == 2:
        cross_chain = f.body("solana", "evm-0")
        require(f.http.request(f"{PREFIX}/solana", cross_chain, f.auth)[0] == 400,
                "The same ID was allowed to move between chain families")
    if args.check_restart:
        restart_with_more_keys(f, assignments)
    f.wait(lambda: f.counts()[2] == len(jobs), "all transactions to settle", 150)
    for family in f.families:
        identifier = f"{family}-0"
        require(f.submit(family, identifier) == assignments[identifier], "Terminal retry moved the transaction")
    settled = verify_transfers(f, assignments, all_statuses=True)
    if args.check_restart:
        # Once all work is durably terminal, retire every original member.
        # Exact retries still return their historical public addresses.
        f.stop_engine()
        retired = f.dir / "replacement.pool.json"
        f.public = f.pool_command("generate", "--name", "payments", "--out", retired,
                                  "--evm", str(int("evm" in f.families)),
                                  "--solana", str(int("solana" in f.families)))
        f.env["ENGINE_SIGNER_POOLS_FILE"] = str(retired)
        f.start_engine()
        for family in f.families:
            identifier = f"{family}-0"
            f.submit(family, identifier, archived_signer=assignments[identifier])
            require(f.status(identifier)["signerAddress"] == assignments[identifier], "Lost archived result")
        require(f.counts() == (len(jobs),) * 3, "Archived retry created work")
    for family, counts in settled.items():
        print(f"{family.upper()}  {sum(counts)} settled   transactions per signer  {counts}")
        print(json.dumps(f.status(f"{family}-0"), indent=2))
    print("Verified chain receipts, sender balances, idempotency and final outcomes.")
    if args.check_restart:
        verify_halt(f)
    check_no_secrets(f)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--chain", choices=["evm", "solana", "both"], default="evm")
    parser.add_argument("--members", type=int, default=4, help="signers per family")
    parser.add_argument("--count", type=int, default=32, help="transfers per family")
    parser.add_argument("--bin-dir", type=Path, help="use existing binaries and skip the release build")
    parser.add_argument("--solana-bin-dir", type=Path, help="location of solana-test-validator")
    parser.add_argument("--check-restart", action="store_true", help="also crash, double membership and retry")
    args = parser.parse_args()
    if not 1 <= args.members <= 32 or not 1 <= args.count <= 500:
        parser.error("Choose 1 to 32 members and 1 to 500 transfers")
    bins = build_binaries(args.bin_dir)
    families = ("evm", "solana") if args.chain == "both" else (args.chain,)
    print(f"Starting disposable {', '.join(families)} nodes and Redis on loopback.", flush=True)
    with local_fixture(bins, families, args.members, solana_bin_dir=args.solana_bin_dir,
                       depth=5 if args.check_restart else 2, lease_seconds=12 if args.check_restart else 600) as f:
        run(f, args)


if __name__ == "__main__":
    main()
