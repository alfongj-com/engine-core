#!/usr/bin/env python3
"""Replay journal, receipt and public status observations through the Rust implementation."""
from collections import defaultdict, deque
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile

import check
from check import HERE, ROOT

sys.path.insert(0, str(ROOT / "scripts"))
import local_redis_tests

# Keep the observer honest about omissions, including changes that happen to
# preserve the number of states or edges. Review the difference before updating.
PROJECTION_SHA256 = "358e2f4ec0142edc09b93bf0b57c9d9a2f052b3d02473b98ab0cd2b75f36c59f"
INPUTS = ("formal/tla/PooledExecution.tla", "formal/tla/PooledExecution.cfg",
          "formal/JournalEdges.tla", "formal/replay.py", "core/tests/journal_replay.rs",
          "formal/tla/Finality.tla", "formal/tla/Finality.cfg", "formal/FinalityObservations.tla",
          "formal/finality-observations.json", "executors/src/finality_observations.rs",
          "executors/src/finality_tests.rs",
          "formal/tla/DepthPoll.tla", "formal/tla/DepthPoll.cfg",
          "formal/DepthPollObservations.tla", "formal/depth-observations.json",
          "formal/tla/SolanaRecovery.tla", "formal/tla/SolanaRecoveryRounds.cfg",
          "formal/SolanaObservations.tla", "formal/solana-observations.json",
          "executors/src/solana_executor/observations.rs", "executors/src/solana_executor/recovery_tests.rs",
          "formal/tla/PoolStatus.tla", "formal/tla/PoolStatus.cfg", "formal/PoolStatusObservations.tla",
          "formal/pool-status-observations.json", "server/src/http/routes/pools/status_observations.rs",
          "server/src/http/routes/pools/status.rs", "server/src/http/routes/pools.rs",
          "server/src/http/extractors.rs", "core/src/recovery/inventory.rs",
          "scripts/local_redis_tests.py", "formal/source-map.json", "Cargo.lock")


def inputs():
    check.check_source_map()
    return {name: check.sha256(ROOT / name) for name in INPUTS}


def observe(directory, model, observer, expected_states, config=None):
    """Instrument the real positive config without maintaining a second copy of its rules."""
    shutil.copy(HERE / f"tla/{model}.tla", directory)
    shutil.copy(HERE / f"{observer}.tla", directory)
    cfg = (HERE / f"tla/{config or model}.cfg").read_text()
    (directory / f"{observer}.cfg").write_text(cfg + "\nPROPERTY Capture\n")
    emitted = directory / f"{observer}.log"
    command = [os.environ.get("JAVA", "java"), "-XX:+UseParallelGC", "-Xmx1g",
               "-cp", str(check.tlc_jar()), "tlc2.TLC", "-workers", "1", "-seed", "1",
               "-fp", "0", "-userFile", emitted.name, observer]
    result = subprocess.run(command, cwd=directory, timeout=180, text=True,
                            stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    if not check.classify_output(result.stdout, result.returncode, "pass"):
        raise RuntimeError(result.stdout[-6000:])
    match = re.search(r"([\d,]+) distinct states found", result.stdout)
    if not match or int(match[1].replace(",", "")) != expected_states:
        raise RuntimeError(f"Review the changed {model} state space")
    # The observer emits only nested tuples, fixed strings and small integers.
    # Use a strict JSON decoder. No expression from TLC is executed as code.
    with emitted.open() as log:
        for line in log:
            yield json.loads(line.replace("<<", "[").replace(">>", "]"))


def capture(directory):
    return {(json.dumps(origin), json.dumps(target)) for origin, target in
            observe(directory, "PooledExecution", "JournalEdges", 37_040)}


def check_projection(rows, name, file, count):
    """Rust embeds the reviewed tuples. Reject missing, changed or new cases."""
    actual = sorted(set(map(tuple, rows)))
    expected = json.loads((HERE / file).read_text())
    if len(actual) != count or list(map(list, actual)) != expected:
        raise RuntimeError(f"Review the changed {name} projection: {actual}")
    return count


def check_polls(rows):
    return check_projection(rows, "Finality", "finality-observations.json", 13)


DEPTH_POLL_STATES = 98


def check_depth(rows):
    return check_projection(rows, "DepthPoll", "depth-observations.json", 73)


POOL_STATUS_STATES = 3832


def check_pool_status(rows):
    return check_projection(rows, "PoolStatus", "pool-status-observations.json", 64)


def replay_pool_status(directory, binary):
    count = check_pool_status(observe(directory, "PoolStatus", "PoolStatusObservations", POOL_STATUS_STATES))
    os.environ["ENGINE_TLC_STATUS_RESULTS"] = str(directory)
    os.environ.pop("ENGINE_TEST_POOL_REPLIES", None)
    local_redis_tests.run(binary, [
        ["cargo", "test", "--locked", "-p", "thirdweb-engine", "--lib",
         "http::routes::pools::status::observations::projected_replies", "--", "--exact", "--ignored"]
    ])
    if (directory / "replies").read_text() != str(count):
        raise RuntimeError("Rust did not confirm every public status reply")
    return count


def replay_polls(directory, binary):
    count = check_polls(observe(directory, "Finality", "FinalityObservations", 752))
    depth = check_depth(observe(directory, "DepthPoll", "DepthPollObservations", DEPTH_POLL_STATES))
    os.environ["ENGINE_TLC_POLL_RESULTS"] = str(directory)
    os.environ.pop("ENGINE_TEST_FINALITY_OBSERVATION", None)
    local_redis_tests.run(binary, [
        ["cargo", "test", "--locked", "-p", "engine-executors", "--lib",
         "finality::tests::observations::projected_polls", "--", "--exact", "--ignored"]
    ])
    if (directory / "polls").read_text() != str(count + depth):
        raise RuntimeError("Rust did not confirm every finality poll")
    return count, depth


SOLANA_ROUND_STATES = 683


def check_rounds(rows):
    return check_projection(rows, "SolanaRecovery", "solana-observations.json", 32)


def replay_rounds(directory, binary):
    count = check_rounds(observe(directory, "SolanaRecovery", "SolanaObservations",
                                 SOLANA_ROUND_STATES, "SolanaRecoveryRounds"))
    os.environ["ENGINE_TLC_ROUND_RESULTS"] = str(directory)
    local_redis_tests.run(binary, [
        ["cargo", "test", "--locked", "-p", "engine-executors", "--lib",
         "solana_executor::worker::recovery_tests::observations::projected_rounds",
         "--", "--exact", "--ignored"]
    ])
    if (directory / "rounds").read_text() != str(count):
        raise RuntimeError("Rust did not confirm every Solana reconciliation round")
    return count


def paths(edges):
    """Reach each source by a shortest projected path, then exercise each outgoing edge."""
    graph = defaultdict(list)
    for source, target in sorted(edges):
        graph[source].append(target)
    ready = ["ready", 0, 0, 0, 0]
    starts = [json.dumps([chain, payer, 0, [ready, ready]])
              for chain in ("evm", "solana") for payer in (1, 2)]
    todo = deque(starts)
    routes = {start: (start,) for start in starts}
    traces = set()
    while todo:
        source = todo.popleft()
        for target in graph[source]:
            path = routes[source] + (target,)
            traces.add(path)
            if target not in routes:
                routes[target] = path
                todo.append(target)
    # A prefix is already checked on the way to a longer path.
    traces -= {path[:-1] for path in traces}
    covered = {edge for path in traces for edge in zip(path, path[1:])}
    if not edges or covered != edges:
        raise RuntimeError("Missing or unreachable journal transitions")
    return [[json.loads(state) for state in path] for path in sorted(traces)]


def main():
    report = HERE / "results/replay.json"
    report.unlink(missing_ok=True)
    sources = inputs()
    binary = shutil.which(os.environ.get("REDIS_SERVER_BIN", "redis-server"))
    if not binary:
        raise SystemExit("Install redis-server on PATH or set REDIS_SERVER_BIN")
    with tempfile.TemporaryDirectory(prefix="engine-conformance-") as tmp:
        directory = Path(tmp)
        replies = replay_pool_status(directory, binary)
        print(f"{replies} public pool replies matched through HTTP, Redis and SQLite", flush=True)
        polls, depth = replay_polls(directory, binary)
        print(f"{polls} finalized and {depth} depth observations matched in both stores", flush=True)
        rounds = replay_rounds(directory, binary)
        print(f"{rounds} Solana reconciliation rounds matched in the worker and Redis", flush=True)
        edges = capture(directory)
        states = {state for edge in edges for state in edge}
        digest = hashlib.sha256(json.dumps(sorted(edges)).encode()).hexdigest()
        if (len(edges), len(states), digest) != (2514, 1576, PROJECTION_SHA256):
            raise RuntimeError(f"Review the changed projection ({len(edges)} edges, {len(states)} states, {digest})")
        traces = paths(edges)
        steps = sum(len(p) - 1 for p in traces)
        path = directory / "traces.json"
        path.write_text(json.dumps(traces))
        print(f"{len(states)} journal states, {len(edges)} distinct writes, "
              f"{len(traces)} traces, {steps} steps", flush=True)
        os.environ["ENGINE_TLC_TRACES"] = str(path)
        local_redis_tests.run(binary, [
            ["cargo", "test", "--locked", "-p", "engine-core", "--test", "journal_replay",
             "--", "--ignored", "--nocapture"]
        ])
        if (directory / "replayed").read_text() != str(len(traces)):
            raise RuntimeError("Rust did not confirm every trace")
    if sources != inputs():
        raise RuntimeError("Sources changed during replay")
    result = dict(model="PooledExecution", tlc_version=check.TLC_VERSION, tlc_sha256=check.TLC_SHA256,
                  states=len(states), edges=len(edges), traces=len(traces), steps=steps,
                  projection_sha256=digest, source_sha256=sources, passed=True,
                  pool_status={"model": "PoolStatus", "states": POOL_STATUS_STATES, "observations": replies},
                  solana={"model": "SolanaRecovery", "config": "SolanaRecoveryRounds",
                          "states": SOLANA_ROUND_STATES, "observations": rounds},
                  depth={"model": "DepthPoll", "states": DEPTH_POLL_STATES, "observations": depth},
                  finality={"model": "Finality", "states": 752, "observations": polls})
    report.parent.mkdir(exist_ok=True)
    report.write_text(json.dumps(result, indent=2) + "\n")


if __name__ == "__main__":
    main()
