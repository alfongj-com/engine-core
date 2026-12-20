#!/usr/bin/env python3
"""Run finite TLC models and require specific counterexamples from fault models.

Uses only the Python standard library and Java 11+. No RPC credentials or chain
access. Downloaded TLC bytes are checked against a pinned digest before execution.
"""
import argparse
from concurrent.futures import ThreadPoolExecutor
from functools import partial
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile
import time
from download import download

ROOT = Path(__file__).resolve().parent.parent
HERE = ROOT / "formal"
TLC_VERSION = "1.7.4"
TLC_SHA256 = "936a262061c914694dfd669a543be24573c45d5aa0ff20a8b96b23d01e050e88"
TLC_URL = f"https://github.com/tlaplus/tlaplus/releases/download/v{TLC_VERSION}/tla2tools.jar"


def sha256(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def tlc_jar():
    path = Path(os.environ.get("TLA_JAR", HERE / ".cache" / f"tla2tools-{TLC_VERSION}.jar"))
    if not path.exists():
        download(TLC_URL, TLC_SHA256, path, max_bytes=16 * 1024 * 1024)
    if sha256(path) != TLC_SHA256:
        raise RuntimeError(f"TLC checksum mismatch: {path}")
    return path.resolve()


def state_counts(output):
    """Use the complete TLC summary only. Large models also print interim counts."""
    summaries = re.findall(
        r"^([\d,]+) states generated, ([\d,]+) distinct states found, ([\d,]+) states left on queue\.$",
        output, re.MULTILINE,
    )
    if len(summaries) != 1:
        return None, None, None
    return tuple(int(field.replace(",", "")) for field in summaries[0])


def classify_output(output, code, expected):
    """A parser error, resource failure or unrelated invariant is never a pass."""
    if expected == "pass":
        return (code == 0 and "Model checking completed. No error has been found." in output
                and state_counts(output)[2] == 0
                and "Error:" not in output)
    if expected.startswith("invariant:"):
        name = expected.split(":", 1)[1]
        return (code == 12 and f"Error: Invariant {name} is violated." in output
                and "State 1:" in output and "Error: The behavior up to this point is:" in output)
    if expected == "liveness":
        return (code == 13 and "Error: Temporal properties were violated." in output
                and "Error: The following behavior constitutes a counter-example:" in output
                and "State 1:" in output
                and re.search(r"^(?:State [1-9]\d*: Stuttering$|Back to state [1-9]\d*:)", output,
                              re.MULTILINE) is not None
                and state_counts(output)[2] == 0)
    raise ValueError(f"Unknown expected result: {expected}")


# Guard additions as well as changes. Only the offline timing fixture is
# excluded within these protocol trees. A hash records review, never refinement.
PROTOCOL_TREES = (
    "core/src/recovery", "core/src/finality", "core/src/pools", "executors/src/eoa",
    "executors/src/solana_executor", "executors/src/external_bundler", "server/src/execution_router",
    "server/src/http/routes/pools", "server/src/bin", "twmq/src",
)
# Keep this inventory independent of the reviewed hashes. Deleting a map
# entry must not silently narrow the scope of the certificate.
PROTOCOL_ROOTS = {
    "aa-types/src/userop.rs",
    "core/src/chain.rs",
    "core/src/credentials.rs",
    "core/src/error.rs",
    "core/src/execution_options/solana.rs",
    "core/src/finality.rs",
    "core/src/finality_tests.rs",
    "core/src/lib.rs",
    "core/src/pools.rs",
    "core/src/recovery.rs",
    "core/src/rpc_clients/bundler.rs",
    "core/src/signer.rs",
    "core/src/transaction.rs",
    "core/src/userop.rs",
    "core/tests/aws_kms_protocol.rs",
    "executors/src/clock.rs",
    "executors/src/finality.rs",
    "executors/src/finality_observations.rs",
    "executors/src/finality_tests.rs",
    "executors/src/lib.rs",
    "executors/src/metrics.rs",
    "executors/src/metrics/operations.rs",
    "executors/src/receipt_poll_tests.rs",
    "executors/src/recovery.rs",
    "executors/src/recovery_tests.rs",
    "executors/src/retry.rs",
    "executors/src/shared_read.rs",
    "executors/src/transaction_registry.rs",
    "formal/rust/src/state_table.rs",
    "scripts/benchmarks/landing_csv.py",
    "scripts/capacity_faults.py",
    "scripts/local_eoa_preparation_failure.py",
    "scripts/local_eoa_recovery.py",
    "scripts/local_eoa_reorg.py",
    "scripts/local_journal.py",
    "scripts/local_pool.py",
    "scripts/local_redis_disaster.py",
    "scripts/local_solana_recovery.py",
    "scripts/pool_benchmark.py",
    "scripts/pool_fixture.py",
    "scripts/solana_landing.py",
    "scripts/solana_relay.py",
    "scripts/test_local_eoa_recovery.py",
    "scripts/test_local_eoa_reorg.py",
    "scripts/test_solana_landing.py",
    "server/configuration/server_base.yaml",
    "server/configuration/server_production.yaml",
    "server/src/chains.rs",
    "server/src/chains_tests.rs",
    "server/src/config.rs",
    "server/src/http/error.rs",
    "server/src/http/extractors.rs",
    "server/src/http/routes/admin/eoa_diagnostics.rs",
    "server/src/http/routes/admin/queue.rs",
    "server/src/http/routes/mod.rs",
    "server/src/http/routes/pools.rs",
    "server/src/http/routes/transaction.rs",
    "server/src/http/server.rs",
    "server/src/http/server_tests.rs",
    "server/src/lib.rs",
    "server/src/main.rs",
    "server/src/queue/manager.rs",
    "server/src/queue_rebuild.rs",
    "server/src/recovery.rs",
    "server/src/shutdown.rs",
    "server/src/solana_admission.rs",
    "server/src/solana_admission_tests.rs",
    "server/tests/api_safety.rs",
    "server/tests/pool_cli.rs",
    "server/tests/pool_retries/mod.rs",
    "server/tests/receipt_probe/mod.rs",
    "solana-core/examples/solana_pressure.rs",
    "solana-core/src/transaction.rs",
    "test-support/redis_reply_loss.rs",
    "twmq/tests/redis/multilane_batch_pop.rs",
    "twmq/tests/redis/prune.rs",
}


def protocol_sources(root):
    return PROTOCOL_ROOTS | {
        path.relative_to(root).as_posix()
        for tree in PROTOCOL_TREES
        for path in (root / tree).rglob("*")
        if path.suffix in {".rs", ".lua"} and path.is_file()
    }


def config_bytes(case, directory):
    """Render simple controls. Positive cases and custom specs stay standalone."""
    if "fault" not in case:
        if "invariants" in case:
            raise RuntimeError("Generated invariants need a fault setting")
        return (directory / case["config"]).read_bytes()

    names = case.get("invariants")
    fault = case["fault"]
    if (not isinstance(fault, str) or not re.fullmatch(r"[A-Za-z_][A-Za-z_0-9]*", fault)
            or case["kind"] == "positive" or not isinstance(names, list)
            or not all(isinstance(n, str) and re.fullmatch(r"[A-Za-z][A-Za-z_0-9]*", n) for n in names)
            or len(names) != len(set(names))
            or case["expected"] not in {"invariant:" + name for name in names}):
        raise RuntimeError(f"Malformed generated TLC configuration: {case['config']}")
    lines = ["SPECIFICATION Spec", f'CONSTANT Fault = "{fault}"',
             *(f"INVARIANT {name}" for name in names), "CHECK_DEADLOCK FALSE"]
    return ("\n".join(lines) + "\n").encode("ascii")


def check_inventory(cases, mapping, root=ROOT):
    """Require every model, configuration and protocol source to have a review link."""
    directory = root / "formal" / "tla"
    modules = {path.stem for path in directory.glob("*.tla") if "_TTrace_" not in path.name}
    configs = {path.name for path in directory.glob("*.cfg")}
    listed = [case["config"] for case in cases]
    standalone = {case["config"] for case in cases if "fault" not in case}
    if (len(listed) != len(set(listed)) or standalone != configs
            or any(not re.fullmatch(r"[A-Za-z][A-Za-z_0-9]*\.cfg", name) for name in listed)):
        raise RuntimeError("Every TLC configuration must appear exactly once in models.json")
    if not modules or {case["module"] for case in cases} != modules:
        raise RuntimeError("Every TLC module must appear in models.json")
    for case in cases:
        name, module = case["config"], case["module"]
        expected, kind = case["expected"], case["kind"]
        # Legacy cases use both ModuleCase.cfg and Module_case.cfg.
        owner = max((m for m in modules if name.startswith(m)), key=len, default=None)
        if owner != module:
            raise RuntimeError(f"Configuration belongs to another module: {name}")
        if (kind not in {"positive", "fault", "witness", "boundary"}
                or (kind == "positive") != (expected == "pass")
                or not re.fullmatch(r"pass|liveness|invariant:[A-Za-z][A-Za-z0-9_]*", expected)):
            raise RuntimeError(f"Invalid proof or counterexample classification: {name}")
        config = config_bytes(case, directory).decode("utf-8")
        if not re.search(r"(?m)^\s*(?:INVARIANTS?|PROPERT(?:Y|IES))\b", config):
            raise RuntimeError(f"No property or invariant declared in {name}")
    for module in sorted(modules):
        kinds = {case["kind"] for case in cases if case["module"] == module}
        if not {"positive", "fault"} <= kinds:
            raise RuntimeError(f"{module} requires a positive case and a fault counterexample")

    entries = mapping["files"]
    paths = {item["path"] for item in entries}
    if len(paths) != len(entries):
        raise RuntimeError("Duplicate path in the formal source map")
    covered = set()
    for entry in entries:
        links = entry["models"]
        if (not links or len(links) != len(set(links))
                or set(links) - modules - {"Fees"}):
            raise RuntimeError(f"Missing, duplicate or unknown model for {entry['path']}")
        covered.update(links)
    if missing := modules - covered:
        raise RuntimeError("Models without any mapped source: " + ", ".join(sorted(missing)))
    required = protocol_sources(root)
    if unguarded := paths - required:
        raise RuntimeError("Mapped files need an independent inventory guard: " + ", ".join(sorted(unguarded)))
    if missing := required - paths - {"core/src/recovery/benchmark.rs"}:
        raise RuntimeError("New protocol sources require model review: " + ", ".join(sorted(missing)))


def check_source_map():
    mapping = json.loads((HERE / "source-map.json").read_text())
    if not mapping["files"]:
        raise RuntimeError("The modeled-source map is empty")
    stale = []
    for item in mapping["files"]:
        path = ROOT / item["path"]
        if not path.is_file() or sha256(path) != item["sha256"]:
            stale.append(item["path"])
    if stale:
        raise RuntimeError("Modeled source changed; review models and the coverage map, then update "
                           "formal/source-map.json. This guard is NOT a refinement proof.\n"
                           + "\n".join(stale))
    return mapping


def run_model(case, java, jar, results, timeout):
    started = time.monotonic()
    model_hash = sha256(HERE / "tla" / (case["module"] + ".tla"))
    config = config_bytes(case, HERE / "tla")
    config_hash = hashlib.sha256(config).hexdigest()
    with tempfile.TemporaryDirectory(prefix="engine-tlc-") as tmp:
        # Isolate TLC state, generated traces and imports even when many
        # cases use the same module. No generated files enter the checkout.
        work = Path(tmp)
        for path in (HERE / "tla").glob("*.tla"):
            if "_TTrace_" not in path.name:
                shutil.copyfile(path, work / path.name)
        (work / case["config"]).write_bytes(config)
        if "fault" in case:
            (results / "configs").mkdir(exist_ok=True)
            (results / "configs" / case["config"]).write_bytes(config)
        # A periodic liveness check can find the expected cycle before TLC has
        # explored the remaining transitions and checked their safety invariants.
        liveness = ["-lncheck", "final"] if case["expected"] == "liveness" else []
        # TLC 1.7.4 also unpacks its bundled standard modules into
        # java.io.tmpdir. A separate -metadir alone leaves those files shared.
        java_tmp = work / "jdk"
        java_tmp.mkdir()
        command = [java, f"-Djava.io.tmpdir={java_tmp}", "-XX:+UseParallelGC",
                   "-XX:ActiveProcessorCount=2", "-Xmx2g", "-cp", str(jar), "tlc2.TLC",
                   "-workers", "1", "-seed", "1", "-fp", "0", "-cleanup",
                   "-metadir", str(work / "states"), "-coverage", "999", *liveness,
                   "-config", case["config"], case["module"] + ".tla"]
        try:
            proc = subprocess.run(command, cwd=work, text=True, stdout=subprocess.PIPE,
                                  stderr=subprocess.STDOUT, timeout=timeout)
            output, code = proc.stdout, proc.returncode
        except subprocess.TimeoutExpired as exc:
            output = exc.stdout or b""
            if isinstance(output, bytes):
                output = output.decode("utf-8", errors="replace")
            output += f"\nRUNNER TIMEOUT after {timeout}s\n"
            code = -1
    log_name = Path(case["config"]).stem + ".log"
    (results / log_name).write_text(output)
    generated, distinct, pending = state_counts(output)
    record = dict(case, passed=classify_output(output, code, case["expected"]),
                  exit_code=code, seconds=round(time.monotonic() - started, 3), log=log_name,
                  generated=generated, distinct=distinct, pending=pending,
                  model_sha256=sha256(HERE / "tla" / (case["module"] + ".tla")),
                  config_sha256=hashlib.sha256(config_bytes(case, HERE / "tla")).hexdigest())
    if (model_hash, config_hash) != (record["model_sha256"], record["config_sha256"]):
        record["passed"] = False
        record["error"] = "Model/configuration changed during verification"
    print(f"{'PASS' if record['passed'] else 'FAIL'} {case['config']}: "
          f"{record['distinct']} states, expected {case['expected']}, {record['seconds']}s", flush=True)
    if not record["passed"]:
        print(output[-6000:], file=sys.stderr)
    return record


def run_cases(cases, java, jar, results, timeout, jobs):
    # executor.map preserves manifest order even if controls finish early.
    run = partial(run_model, java=java, jar=jar, results=results, timeout=timeout)
    with ThreadPoolExecutor(max_workers=jobs) as pool:
        return list(pool.map(run, cases))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--only", help="Run configs whose name contains this text")
    parser.add_argument("--results", type=Path, default=HERE / "results")
    parser.add_argument("--timeout", type=int, default=180)
    parser.add_argument("--jobs", type=int, choices=range(1, 5), default=2,
                        help="concurrent single-worker TLC processes, up to 2 GiB heap each")
    args = parser.parse_args()
    args.results.mkdir(parents=True, exist_ok=True)
    (args.results / "report.json").unlink(missing_ok=True)
    sources = check_source_map()
    cases = json.loads((HERE / "models.json").read_text())
    check_inventory(cases, sources)
    inputs = {path: sha256(path) for path in (
        HERE / "models.json", HERE / "check.py",
        *((HERE / "tla").glob("*.tla")), *((HERE / "tla").glob("*.cfg")),
    )}
    if args.only:
        cases = [case for case in cases if args.only in case["config"]]
    if not cases:
        raise RuntimeError("No models selected")
    java = os.environ.get("JAVA", "java")
    if not shutil.which(java):
        raise RuntimeError("Install Java 11+ or set JAVA to its executable")
    version = subprocess.run([java, "-version"], capture_output=True, text=True, check=True)
    jar = tlc_jar()
    started = time.monotonic()
    records = run_cases(cases, java, jar, args.results, args.timeout, args.jobs)
    if check_source_map() != sources:
        raise RuntimeError("Modeled source map changed during verification")
    check_inventory(json.loads((HERE / "models.json").read_text()), sources)
    if any(sha256(path) != digest for path, digest in inputs.items()):
        raise RuntimeError("Formal inputs changed during verification")
    report = {"scope": "finite models; not a Rust/Redis refinement proof",
              "tlc_version": TLC_VERSION, "tlc_sha256": TLC_SHA256,
              "java": version.stderr.strip(), "sources": sources, "jobs": args.jobs,
              "wall_seconds": round(time.monotonic() - started, 3),
              "cases": records, "passed": all(r["passed"] for r in records)}
    (args.results / "report.json").write_text(json.dumps(report, indent=2) + "\n")
    return 0 if report["passed"] else 1


if __name__ == "__main__":
    try:
        sys.exit(main())
    except (RuntimeError, ValueError, OSError, subprocess.SubprocessError) as exc:
        print(f"Verification failed: {exc}", file=sys.stderr)
        sys.exit(1)
