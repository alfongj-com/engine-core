#!/usr/bin/env python3
"""Replay journal, restart, receipt and public status observations in Rust."""
from collections import defaultdict, deque
from itertools import combinations
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile

import check
import checkpoints
from check import HERE, ROOT

sys.path.insert(0, str(ROOT / "scripts"))
import local_redis_tests

# Keep the observer honest about omissions, including changes that happen to
# preserve the number of states or edges. Review the difference before updating.
PROJECTION_SHA256 = "358e2f4ec0142edc09b93bf0b57c9d9a2f052b3d02473b98ab0cd2b75f36c59f"
INPUTS = ("formal/tla/PooledExecution.tla", "formal/tla/PooledExecution.cfg",
          "formal/JournalEdges.tla", "formal/replay.py", "core/tests/journal_replay.rs",
          "formal/tla/CheckpointRace.tla", "formal/tla/CheckpointRace.cfg",
          "formal/CheckpointObservations.tla", "formal/checkpoints.py", "core/tests/checkpoint_replay.rs",
          "formal/tla/Finality.tla", "formal/tla/Finality.cfg", "formal/FinalityObservations.tla",
          "formal/finality-observations.json", "executors/src/finality_observations.rs",
          "executors/src/finality_tests.rs",
          "formal/tla/DepthPoll.tla", "formal/tla/DepthPoll.cfg",
          "formal/DepthPollObservations.tla", "formal/depth-observations.json",
          "formal/tla/SolanaRecovery.tla", "formal/tla/SolanaRecoveryRounds.cfg",
          "formal/SolanaObservations.tla", "formal/solana-observations.json",
          "executors/src/solana_executor/observations.rs", "executors/src/solana_executor/recovery_tests.rs",
          "formal/tla/PoolViews.tla", "formal/tla/PoolViews.cfg", "formal/PoolViewsObservations.tla",
          "formal/custody-observations.json",
          "formal/tla/PoolStatusPage.tla", "formal/tla/PoolStatusPage.cfg",
          "formal/PoolStatusPageObservations.tla", "formal/page-observations.json",
          "server/src/http/routes/pools/page_observations.rs", "core/src/recovery/policy.rs",
          "formal/tla/PoolRetry.tla", "formal/tla/PoolRetry.cfg",
          "formal/PoolRetryObservations.tla", "formal/retry-observations.json",
          "server/tests/pool_retries/mod.rs", "server/tests/api_safety.rs",
          "server/src/recovery.rs", "server/src/execution_router/mod.rs",
          "core/src/recovery.rs", "core/src/recovery/cancellation_tests.rs",
          "formal/tla/PoolStatus.tla", "formal/tla/PoolStatus.cfg", "formal/PoolStatusObservations.tla",
          "formal/pool-status-observations.json", "server/src/http/routes/pools/status_observations.rs",
          "server/src/http/routes/pools/status.rs", "server/src/http/routes/pools.rs",
          "server/src/http/extractors.rs", "core/src/recovery/inventory.rs",
          "formal/tla/PoolRotation.tla", "formal/tla/PoolRotation.cfg",
          "formal/PoolRotationObservations.tla", "formal/rotation-observations.json",
          "core/src/recovery/rotation_observations.rs", "core/src/pools/file.rs",
          "core/src/recovery/activity.rs",
          "formal/tla/QueueDeadline.tla", "formal/tla/QueueDeadline.cfg",
          "formal/QueueDeadlineObservations.tla", "twmq/src/deadline_observations.rs",
          "twmq/src/deadline.rs", "twmq/src/requeue.rs", "twmq/src/multilane_lease_tests.rs",
          "formal/tla/LaneOrder.tla", "formal/tla/LaneOrder.cfg", "formal/LaneOrderObservations.tla",
          "twmq/src/multilane.rs", "twmq/src/enqueue.rs", "twmq/tests/redis/multilane_batch_pop.rs",
          "twmq/tests/redis/main.rs", "twmq/tests/redis/fixtures.rs",
          "formal/tla/WorkerGeneration.tla", "formal/tla/WorkerGeneration.cfg",
          "formal/WorkerGenerationObservations.tla", "formal/generation-observations.json",
          "twmq/src/generation.rs", "twmq/src/generation_tests.rs", "twmq/src/lib.rs",
          "twmq/src/queue.rs", "twmq/src/lease_tests.rs", "core/src/recovery/worker_session.rs",
          "server/src/main.rs", "server/src/queue/manager.rs",
          "formal/tla/EoaDispatch.tla", "formal/tla/EoaDispatch.cfg",
          "formal/EoaDispatchObservations.tla", "formal/dispatch-observations.json",
          "executors/src/eoa/worker/dispatch_observations.rs", "executors/src/eoa/worker/dispatch.rs",
          "executors/src/eoa/worker/send_dispatch_tests.rs", "executors/src/eoa/worker/send.rs",
          "executors/src/eoa/worker/error.rs",
          "formal/tla/StatusFanout.tla", "formal/tla/StatusFanout.cfg",
          "formal/StatusFanoutObservations.tla", "formal/fanout-observations.json",
          "executors/src/solana_executor/status_batcher.rs", "executors/src/solana_executor/rpc_cache.rs",
          "executors/src/solana_executor/status_batcher_tests.rs",
          "executors/src/solana_executor/fanout_observations.rs",
          "formal/tla/EoaPoll.tla", "formal/tla/EoaPoll.cfg",
          "formal/EoaPollObservations.tla", "formal/receipt-observations.json",
          "executors/src/receipt_poll_tests.rs", "executors/src/eoa/worker/confirm.rs",
          "executors/src/eoa/store/atomic.rs", "executors/src/eoa/worker/mod.rs",
          "formal/tla/EoaWake.tla", "formal/tla/EoaWake.cfg",
          "formal/EoaWakeObservations.tla", "formal/wake-observations.json",
          "executors/src/eoa/store/wake_observations.rs", "executors/src/eoa/store/admission.rs",
          "formal/tla/EoaHydration.tla", "formal/tla/EoaHydration.cfg",
          "formal/EoaHydrationObservations.tla", "formal/hydration-observations.json",
          "executors/src/eoa/store/hydration_observations.rs", "executors/src/eoa/store/tests.rs",
          "executors/src/eoa/store/hydrate.rs", "executors/src/eoa/store/mod.rs",
          "executors/src/eoa/store/submitted.rs",
          "scripts/pool_benchmark.py", "scripts/pool_fixture.py",
          "scripts/local_redis_tests.py", "formal/source-map.json", "Cargo.lock")


def inputs():
    check.check_source_map()
    return {name: check.sha256(ROOT / name) for name in INPUTS}


def observe(directory, model, observer, expected_states, config=None, *, imports=()):
    """Instrument the real positive config without maintaining a second copy of its rules."""
    for module in (model, *imports):
        shutil.copy(HERE / f"tla/{module}.tla", directory)
    shutil.copy(HERE / f"{observer}.tla", directory)
    cfg = (HERE / f"tla/{config or model}.cfg").read_text()
    (directory / f"{observer}.cfg").write_text(cfg + "\nPROPERTY Capture\n")
    emitted = directory / f"{observer}.log"
    java_tmp = directory / "jdk"
    java_tmp.mkdir(exist_ok=True)
    command = [os.environ.get("JAVA", "java"), f"-Djava.io.tmpdir={java_tmp.resolve()}",
               "-XX:+UseParallelGC", "-Xmx1g",
               "-cp", str(check.tlc_jar()), "tlc2.TLC", "-workers", "1", "-seed", "1",
               "-fp", "0", "-userFile", emitted.name, observer]
    result = subprocess.run(command, cwd=directory, timeout=180, text=True,
                            stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    if not check.classify_output(result.stdout, result.returncode, "pass"):
        raise RuntimeError(result.stdout[-6000:])
    distinct = check.state_counts(result.stdout)[1]
    if distinct != expected_states:
        raise RuntimeError(f"Review the changed {model} state space ({distinct} vs {expected_states})")
    # The observer emits only nested tuples, fixed strings and small integers.
    # Use a strict JSON decoder. No expression from TLC is executed as code.
    with emitted.open() as log:
        for line in log:
            yield json.loads(line.replace("<<", "[").replace(">>", "]"))


def capture(directory):
    return {(json.dumps(origin), json.dumps(target)) for origin, target in
            observe(directory, "PooledExecution", "JournalEdges", 37_040)}


def replay_checkpoints(directory, binary):
    rows = observe(directory, "CheckpointRace", "CheckpointObservations", checkpoints.STATES)
    table = checkpoints.graph(rows)
    paths, pairs = checkpoints.cases(table)
    (directory / "checkpoints.json").write_text(json.dumps((paths, pairs)))
    os.environ["ENGINE_TLC_CHECKPOINTS"] = str(directory)
    local_redis_tests.run(binary, [
        ["cargo", "test", "--locked", "-p", "engine-core", "--test", "checkpoint_replay",
         "--", "--ignored"]
    ])
    if (directory / "checkpoints-replayed").read_text() != f"{len(paths)} {len(pairs)}":
        raise RuntimeError("Rust did not confirm every checkpoint trace and race")
    return dict(model="CheckpointRace", states=checkpoints.STATES, views=len(table),
                edges=len(paths), steps=sum(map(len, paths)), pairs=len(pairs),
                projection_sha256=checkpoints.DIGEST)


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


DEADLINE_STATES = 24_174
DEADLINE_DIGEST = "29d06d300610b04a7919cc280a35e8c3b1189133596f9b51da0f4c8f220bb89a"


def check_deadlines(rows):
    """Collapse repeated polls from different previous readers."""
    table = [list(row) for row in sorted(set(map(tuple, rows)))]
    digest = hashlib.sha256(json.dumps(table, separators=(",", ":")).encode()).hexdigest()
    if len(table) != 13_760 or digest != DEADLINE_DIGEST:
        raise RuntimeError(f"Review the changed queue deadlines ({len(table)} rows, {digest})")
    return table


def replay_deadlines(directory, binary):
    expected = check_deadlines(observe(directory, "QueueDeadline", "QueueDeadlineObservations",
                                       DEADLINE_STATES))
    os.environ["ENGINE_TLC_DEADLINES"] = str(directory)
    local_redis_tests.run(binary, [
        ["cargo", "test", "--locked", "-p", "twmq", "--lib",
         "multilane::lease_tests::deadlines::projected_deadlines", "--", "--exact", "--ignored"]
    ])
    if json.loads((directory / "deadlines.json").read_text()) != expected:
        raise RuntimeError("Real queue clocks disagree with the modeled polls")
    return dict(model="QueueDeadline", states=DEADLINE_STATES, observations=len(expected),
                executions=4 * len(expected), projection_sha256=DEADLINE_DIGEST)


LANE_STATES = 6_264
LANE_DIGEST = "8f123509e124f5850fdf9714e060c57a32c9b677130dda905620942f69847b26"


def check_lane_order(rows):
    """Include both the current batch and its effect on the next caller."""
    ordered = sorted(rows)
    payload = json.dumps(ordered, separators=(",", ":")).encode()
    digest = hashlib.sha256(payload).hexdigest()
    if len(ordered) != 1_134 or digest != LANE_DIGEST:
        raise RuntimeError(f"Review the changed lane schedules ({len(ordered)} rows, {digest})")
    return ordered


def replay_lane_order(directory, binary):
    expected = check_lane_order(observe(directory, "LaneOrder", "LaneOrderObservations", LANE_STATES))
    os.environ["ENGINE_TLC_LANES"] = str(directory)
    local_redis_tests.run(binary, [
        ["cargo", "test", "--locked", "-p", "twmq", "--test", "redis",
         "multilane_batch_pop::projected_lane_turns", "--", "--exact", "--ignored"]
    ])
    if json.loads((directory / "lanes.json").read_text()) != expected:
        raise RuntimeError("Redis disagrees with the modeled loan sequence or next lane order")
    return dict(model="LaneOrder", states=LANE_STATES, observations=len(expected),
                projection_sha256=LANE_DIGEST)


GENERATION_STATES = 374


def check_generation(rows):
    return check_projection(rows, "WorkerGeneration", "generation-observations.json", 60)


def replay_generation(directory, binary):
    rows = observe(directory, "WorkerGeneration", "WorkerGenerationObservations", GENERATION_STATES)
    count = check_generation(rows)
    os.environ["ENGINE_TLC_GENERATION"] = str(directory)
    local_redis_tests.run(binary, [
        ["cargo", "test", "--locked", "-p", "twmq", "--lib",
         "generation::tests::projected_lease_decisions", "--", "--exact", "--ignored"]
    ])
    if (directory / "generation").read_text() != "60 7":
        raise RuntimeError("Rust did not confirm every scheduling lease decision")
    return count


DISPATCH_STATES = 22_479


def check_dispatch(rows):
    return check_projection(rows, "EoaDispatch", "dispatch-observations.json", 243)


def replay_dispatch(directory, binary):
    rows = observe(directory, "EoaDispatch", "EoaDispatchObservations", DISPATCH_STATES)
    count = check_dispatch(rows)
    os.environ["ENGINE_TLC_DISPATCH"] = str(directory)
    local_redis_tests.run(binary, [
        ["cargo", "test", "--locked", "-p", "engine-executors", "--lib",
         "eoa::worker::send::dispatch_tests::dispatch_observations::projected_groups",
         "--", "--exact", "--ignored"]
    ])
    if (directory / "dispatch").read_text() != "550 2430 1940":
        raise RuntimeError("Rust did not confirm every EOA send and receipt set")
    return count


FANOUT_STATES = 2814


def check_fanout(rows):
    return check_projection(rows, "StatusFanout", "fanout-observations.json", 216)


def replay_fanout(directory):
    rows = observe(directory, "StatusFanout", "StatusFanoutObservations", FANOUT_STATES)
    count = check_fanout(rows)
    target = directory / "fanout"
    target.unlink(missing_ok=True)
    subprocess.run(["cargo", "test", "--locked", "-p", "engine-executors", "--lib",
                    "solana_executor::status_batcher::tests::observations::projected_responses",
                    "--", "--exact"], check=True, cwd=ROOT,
                   env=dict(os.environ, ENGINE_TLC_FANOUT=str(directory)))
    if target.read_text() != "1944 42696":
        raise RuntimeError("Rust did not confirm every Solana status position")
    return dict(model="StatusFanout", states=FANOUT_STATES, observations=count,
                executions=1944, positions=42696)


RECEIPT_STATES = 5_184


def check_receipts(rows):
    return check_projection(rows, "EoaPoll", "receipt-observations.json", 48)


def replay_receipts(directory, binary):
    rows = observe(directory, "EoaPoll", "EoaPollObservations", RECEIPT_STATES)
    count = check_receipts(rows)
    target = directory / "receipts"
    target.unlink(missing_ok=True)
    os.environ["ENGINE_TLC_RECEIPTS"] = str(directory)
    local_redis_tests.run(binary, [
        ["cargo", "test", "--locked", "-p", "engine-executors", "--lib",
         "finality::tests::receipt_poll::projected_poll_decisions", "--", "--exact", "--ignored"]
    ])
    if target.read_text() != str(count):
        raise RuntimeError("Rust did not confirm every wallet receipt schedule")
    return dict(model="EoaPoll", states=RECEIPT_STATES, observations=count, executions=count)


WAKE_STATES = 605


def check_wake(rows):
    return check_projection(rows, "EoaWake", "wake-observations.json", 258)


def replay_wake(directory, binary):
    rows = observe(directory, "EoaWake", "EoaWakeObservations", WAKE_STATES)
    count = check_wake(rows)
    os.environ["ENGINE_TLC_WAKE"] = str(directory)
    local_redis_tests.run(binary, [
        ["cargo", "test", "--locked", "-p", "engine-executors", "--lib",
         "eoa::store::atomic::tests::wake_observations::projected_admissions",
         "--", "--exact", "--ignored"]
    ])
    if (directory / "wake").read_text() != "357":
        raise RuntimeError("Rust did not confirm every wallet admission")
    return dict(model="EoaWake", states=WAKE_STATES, observations=count, executions=357)


HYDRATION_STATES = 278


def check_hydration(rows):
    return check_projection(rows, "EoaHydration", "hydration-observations.json", 136)


def replay_hydration(directory, binary):
    rows = observe(directory, "EoaHydration", "EoaHydrationObservations", HYDRATION_STATES)
    count = check_hydration(rows)
    os.environ["ENGINE_TLC_HYDRATION"] = str(directory)
    local_redis_tests.run(binary, [
        ["cargo", "test", "--locked", "-p", "engine-executors", "--lib",
         "eoa::store::atomic::tests::hydration_observations::projected_reads", "--", "--exact", "--ignored"]
    ])
    if (directory / "hydrations").read_text() != f"{count} 269":
        raise RuntimeError("Rust did not confirm every EOA request read and repair")
    return count


ROTATION_STATES = 37_062


def check_rotation(rows):
    return check_projection(rows, "PoolRotation", "rotation-observations.json", 225)


def replay_rotation(directory, binary):
    count = check_rotation(observe(directory, "PoolRotation", "PoolRotationObservations", ROTATION_STATES))
    os.environ["ENGINE_TLC_ROTATION"] = str(directory)
    local_redis_tests.run(binary, [
        ["cargo", "test", "--locked", "-p", "engine-core", "--lib",
         "recovery::rotation_observations::projected_restarts", "--", "--exact", "--ignored"]
    ])
    if (directory / "restarts").read_text() != f"{count} {count}":
        raise RuntimeError("Rust did not confirm every EVM and Solana restart decision")
    return count


POOL_STATUS_STATES = 3832
PAGE_STATES = 15_616
VIEW_STATES = 87_312


RETRY_STATES = 7_954


def check_retries(rows):
    """Correlate every retry with the public row, roster and queue capacity."""
    cases = set(map(tuple, rows))
    count = check_projection(cases, "PoolRetry", "retry-observations.json", 244)
    visible = json.loads((HERE / "pool-status-observations.json").read_text())
    decisions = {(a, x): allowed for a, b, x, y, allowed in
                 json.loads((HERE / "rotation-observations.json").read_text()) if b == 0 and y == 2}
    expected = set()
    for family, row, _, own, state, *_ in visible:
        if not own or state == "missing":
            continue
        closed = state in {"terminal", "quarantined"}
        for code, mode in enumerate(("absent", "draining", "eligible")):
            if not decisions[(3 if closed else 1, code)]:
                continue
            for full in range(2 if family == "evm" else 1):
                exact = {"terminal": "archived", "quarantined": "held"}.get(
                    state, "pending" if full else "resume")
                for request in ("same", "changed", "otherPool", "otherFamily"):
                    expected.add((family, row, mode, request, full, exact if request == "same" else "conflict"))
    if cases != expected:
        raise RuntimeError("Retry, roster and public status decisions disagree")
    return count


def replay_retries(directory, binary):
    rows = observe(directory, "PoolRetry", "PoolRetryObservations", RETRY_STATES,
                   imports=("PoolStatus", "PoolRotation"))
    count = check_retries(rows)
    os.environ["ENGINE_TLC_RETRY_RESULTS"] = str(directory)
    os.environ.pop("ENGINE_TEST_RETRY_OWNER", None)
    local_redis_tests.run(binary, [
        ["cargo", "test", "--locked", "-p", "thirdweb-engine", "--test", "api_safety",
         "pool_retries::projected_retries", "--", "--exact", "--ignored"],
        ["cargo", "test", "--locked", "-p", "engine-core", "--lib",
         "recovery::cancellation_tests::full_queue_retry_checks_continuity_after_reading_terminal_metadata",
         "--", "--ignored", "--exact"],
    ])
    if (directory / "retries").read_text() != f"37 {count}":
        raise RuntimeError("Rust did not confirm every PoolRetry decision")
    return dict(model="PoolRetry", states=RETRY_STATES, intents=37, observations=count)


def check_status_views(rows):
    """All coexisting row pairs inferred independently from the single-ID model."""
    visible = defaultdict(set)
    for family, row, _, own, state, *_ in json.loads((HERE / "pool-status-observations.json").read_text()):
        if own and state != "missing":
            visible[family].add(row)
    expected = {(family, a, b) for family, values in visible.items() for a in values for b in values}
    if len(expected) != 106 or set(map(tuple, rows)) != expected:
        raise RuntimeError("Review the execution to status row projection")
    return len(expected)


def check_custody(rows):
    """Relate each (family, second payer, phase pair) to the stopped-owner model."""
    decisions = {(a, b, x, y): allowed for a, b, x, y, allowed in
                 json.loads((HERE / "rotation-observations.json").read_text())}
    cases = set(map(tuple, rows))
    count = check_projection(cases, "PoolViews custody", "custody-observations.json", 100)
    for _, payer, a, b, key1, key2 in cases:
        # Rotation represents a closed assignment by its payer plus two.
        # That projection is used only for the roster check, never for retry.
        left, right = 1 + 2 * (a >= 2), payer + 2 * (b >= 2)
        for x in range(3):
            for y in range(3):
                usable = (x != 0 or not key1) and (y != 0 or not key2)
                if decisions.get((left, right, x, y)) != usable:
                    raise RuntimeError("Rotation and execution disagree on a required key")
    return count


def check_page_status(rows):
    return check_projection(rows, "PoolStatusPage", "page-observations.json", 256)


def check_pool_status(rows):
    return check_projection(rows, "PoolStatus", "pool-status-observations.json", 64)


def replay_pool_status(directory, binary):
    count = check_pool_status(observe(directory, "PoolStatus", "PoolStatusObservations", POOL_STATUS_STATES))
    pages = check_page_status(observe(directory, "PoolStatusPage", "PoolStatusPageObservations", PAGE_STATES))
    rows = set(map(tuple, observe(directory, "PoolViews", "PoolViewsObservations", VIEW_STATES,
                                  imports=("PooledExecution", "PoolStatus", "PoolStatusPage", "PoolRotation"))))
    views = check_status_views(r[:3] for r in rows)
    histories = check_custody((int(r[0] == "solana"), *r[3:]) for r in rows)
    os.environ["ENGINE_TLC_STATUS_RESULTS"] = str(directory)
    os.environ.pop("ENGINE_TEST_POOL_REPLIES", None)
    local_redis_tests.run(binary, [
        ["cargo", "test", "--locked", "-p", "thirdweb-engine", "--lib",
         "http::routes::pools::status::observations::projected_replies", "--", "--exact", "--ignored"],
        ["cargo", "test", "--locked", "-p", "engine-core", "--lib",
         "recovery::rotation_observations::projected_custody", "--", "--exact", "--ignored"]
    ])
    if (directory / "replies").read_text() != f"{count} {pages} {views} 784":
        raise RuntimeError("Rust did not confirm every public status reply")
    if (directory / "custody").read_text() != "450 450":
        raise RuntimeError("Rust did not confirm every roster and activity decision")
    return count, pages, dict(model="PoolViews", states=VIEW_STATES, observations=views, executions=784,
                              histories=histories, restarts=histories * 9)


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


def check_progress(traces):
    """Relate the benchmark's append-only observations to the model's durable steps."""
    from pool_benchmark import JournalProgress

    # Derive the bits from the projected journal independently of the reader.
    # Quarantine preserves prior attempts. A halt is outside a healthy trial.
    def mask(row):
        return 1 + 2 * bool(row[2] or row[3]) + 4 * (row[0] in ("rejected", "settled"))

    allowed = set()
    states = rows = probes = 0
    for trace in traces:
        family = trace[0][0]
        reader = JournalProgress([family], 2)
        previous = None
        for chain, _, _, current in trace:
            if chain != family:
                raise RuntimeError("A journal trace changed network")
            for i, row in enumerate(current):
                if previous is None:
                    if row[0] != "ready":
                        raise RuntimeError("Expected initial admissions")
                    column = 0
                elif previous[i] == row or row[0] == "quarantined":
                    continue
                elif row[0] == "bound":
                    column = 1
                elif row[0] in ("settled", "rejected"):
                    column = 2
                else:
                    raise RuntimeError("Unexpected journal write")
                allowed.add((family, 0 if previous is None else mask(previous[i]), column))
                reader.record(family, i, column)
                rows += 1
            masks = [mask(row) for row in current]
            totals = [sum(bool(value & bit) for value in masks) for bit in (1, 2, 4)]
            if (list(reader.seen[family]) != masks or reader.counts[family] != totals
                    or reader.invalid[family]):
                raise RuntimeError("Progress reader disagrees with a modeled journal prefix")
            states += 1
            previous = current

    # Also reject every unobserved input, including damaged starting masks.
    for family in ("evm", "solana"):
        for before in range(8):
            for column in range(3):
                reader = JournalProgress([family], 1)
                reader.seen[family][0] = before
                reader.record(family, 0, column)
                expected_error = (family, before, column) not in allowed
                if reader.rows[family] != 1 or reader.invalid[family] != int(expected_error):
                    raise RuntimeError(f"Wrong progress verdict for {family} mask {before}, column {column}")
                probes += 1
    return dict(states=states, rows=rows, probes=probes, allowed=len(allowed))


def action(source, target):
    """Identify the *request* that changed one row, independent of the starting phase."""
    before, after = json.loads(source), json.loads(target)
    if after[2]:
        return None  # global halt
    pair = [(i, a, b) for i, (a, b) in enumerate(zip(before[3], after[3])) if a != b]
    if pair and all(b[0] == "quarantined" for _, _, b in pair):
        return None  # requires exclusive offline ownership
    (i, a, b), = pair
    if b[0] == "bound":
        wire, = [n - 1 for n in (2, 3) if b[n] and not a[n]]
        return i, "authorize", b[1], wire
    if b[0] == "rejected":
        return i, "reject", 0, 0
    if b[0] == "settled":
        return i, "settle", b[1], b[4]
    raise RuntimeError(f"Unrecognized durable change {a} -> {b}")


def races(edges, traces):
    """Enumerate competing distinct writes and both possible serial histories."""
    prefixes = {}
    for trace in traces:
        for k, state in enumerate(trace):
            key = json.dumps(state)
            if key not in prefixes or len(prefixes[key]) > k + 1:
                prefixes[key] = trace[:k + 1]
    graph = defaultdict(dict)
    for source, target in sorted(edges):
        op = action(source, target)
        if op is not None:
            if op in graph[source]:
                raise RuntimeError(f"Ambiguous write {op} from {source}")
            graph[source][op] = target
    cases = []
    for source, choices in list(graph.items()):
        # The graph collapses stutters. Independently require idempotence
        # of an exact duplicate, even when both calls overlap.
        for a in sorted(choices):
            target = json.loads(choices[a])
            cases.append([prefixes[source], [[target, target], [[True, True, target]] * 2]])
        for a, b in combinations(sorted(choices), 2):
            if a[:2] == b[:2] and a[1] == "settle":
                # Two different winners of one nonce require contradictory
                # evidence. Handled by the separate halt transitions.
                continue
            outcomes = []
            for first, second in [(a, b), (b, a)]:
                middle = choices[first]
                end = graph.get(middle, {}).get(second)
                # The rejected request must leave the winning write intact.
                outcomes.append([first == a or end is not None, first == b or end is not None,
                                 json.loads(end or middle)])
            if outcomes[0][:2] == outcomes[1][:2] and outcomes[0] != outcomes[1]:
                raise RuntimeError("Ambiguous state for the same pair of replies")
            candidates = [json.loads(choices[a]), json.loads(choices[b])]
            cases.append([prefixes[source], [candidates, outcomes]])
    return cases


RACES_SHA256 = "bc61135d65b8bec3c1af0cf7efcc89404ce162ef95440188a3c734919f158692"


def write_races(directory, edges, traces):
    cases = races(edges, traces)
    duplicates = sum(1 for _, (targets, _) in cases if targets[0] == targets[1])
    branches = len(cases) - duplicates
    body = json.dumps(cases).encode()
    digest = hashlib.sha256(body).hexdigest()
    if (branches, duplicates, digest) != (1668, 1488, RACES_SHA256):
        raise RuntimeError(f"Review the changed races ({branches} distinct, {duplicates} duplicates, {digest})")
    (directory / "races.json").write_bytes(body)
    print(f"{branches} competing and {duplicates} duplicate writes", flush=True)
    return dict(competing=branches, duplicates=duplicates, sha256=digest)


def main():
    report = HERE / "results/replay.json"
    report.unlink(missing_ok=True)
    sources = inputs()
    binary = shutil.which(os.environ.get("REDIS_SERVER_BIN", "redis-server"))
    if not binary:
        raise SystemExit("Install redis-server on PATH or set REDIS_SERVER_BIN")
    with tempfile.TemporaryDirectory(prefix="engine-conformance-") as tmp:
        directory = Path(tmp)
        deadlines = replay_deadlines(directory, binary)
        print(f"{deadlines['executions']} Redis deadline decisions matched", flush=True)
        lanes = replay_lane_order(directory, binary)
        print(f"{lanes['observations']} lane schedules matched Redis", flush=True)
        leases = replay_generation(directory, binary)
        print(f"{leases} lease decisions matched Redis across worker generations", flush=True)
        sent = replay_dispatch(directory, binary)
        print(f"{sent} EOA dispatch projections matched through HTTP and both stores", flush=True)
        fanout = replay_fanout(directory)
        print(f"{fanout['positions']} Solana status positions matched over HTTP", flush=True)
        receipts = replay_receipts(directory, binary)
        print(f"{receipts['executions']} receipt schedules matched HTTP and Redis", flush=True)
        wake = replay_wake(directory, binary)
        print(f"{wake['executions']} wallet admissions matched Redis", flush=True)
        hydrated = replay_hydration(directory, binary)
        print(f"{hydrated} EOA request observations and all repaired reads matched Redis", flush=True)
        restarts = replay_rotation(directory, binary)
        print(f"{restarts} restart decisions matched for each family", flush=True)
        retries = replay_retries(directory, binary)
        print(f"{retries['observations']} HTTP retries matched after roster change and recovery", flush=True)
        replies, pages, views = replay_pool_status(directory, binary)
        print(f"{replies} pool replies, {pages} pages and {views['executions']} ordered pairs "
              f"matched through HTTP, Redis and SQLite, plus {views['restarts']} roster checks", flush=True)
        fences = replay_checkpoints(directory, binary)
        print(f"{fences['edges']} checkpoint edges and {fences['pairs']} races matched", flush=True)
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
        progress = check_progress(traces)
        print(f"{progress['rows']} benchmark journal rows and {progress['probes']} transition probes matched", flush=True)
        concurrency = write_races(directory, edges, traces)
        pairs = concurrency["competing"] + concurrency["duplicates"]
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
        if (directory / "replayed").read_text() != f"{len(traces)} {pairs}":
            raise RuntimeError("Rust did not confirm every trace and pair")
    if sources != inputs():
        raise RuntimeError("Sources changed during replay")
    result = dict(model="PooledExecution", tlc_version=check.TLC_VERSION, tlc_sha256=check.TLC_SHA256,
                  states=len(states), edges=len(edges), traces=len(traces), steps=steps,
                  progress=progress, concurrency=concurrency, projection_sha256=digest, source_sha256=sources, passed=True,
                  receipts=receipts,
                  checkpoints=fences, deadlines=deadlines, lanes=lanes, wake=wake, fanout=fanout,
                  generation={"model": "WorkerGeneration", "states": GENERATION_STATES,
                              "observations": leases, "replaced": 7},
                  dispatch={"model": "EoaDispatch", "states": DISPATCH_STATES, "observations": sent,
                            "executions": 550, "probes": 2430, "sends": 1940},
                  hydration={"model": "EoaHydration", "states": HYDRATION_STATES,
                             "observations": hydrated, "executions": 269},
                  rotation={"model": "PoolRotation", "states": ROTATION_STATES,
                            "observations": restarts, "executions": restarts * 2},
                  retries=retries, views=views, pages={"model": "PoolStatusPage", "states": PAGE_STATES, "observations": pages},
                  pool_status={"model": "PoolStatus", "states": POOL_STATUS_STATES, "observations": replies},
                  solana={"model": "SolanaRecovery", "config": "SolanaRecoveryRounds",
                          "states": SOLANA_ROUND_STATES, "observations": rounds},
                  depth={"model": "DepthPoll", "states": DEPTH_POLL_STATES, "observations": depth},
                  finality={"model": "Finality", "states": 752, "observations": polls})
    report.parent.mkdir(exist_ok=True)
    report.write_text(json.dumps(result, indent=2) + "\n")


if __name__ == "__main__":
    main()
