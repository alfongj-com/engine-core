"""Two-worker EVM checkpoint and terminal races from TLC's reachable graph."""
from collections import defaultdict, deque
from itertools import combinations
import hashlib
import json

STATES = 3884
DIGEST = "918ec8aebbda43279b1081958941ed333d91da61331c5e9409003b3e361cf46f"


def graph(rows):
    edges = sorted({tuple(map(tuple, row)) for row in rows})
    if hashlib.sha256(json.dumps(edges).encode()).hexdigest() != DIGEST:
        raise RuntimeError("Review the changed checkpoint projection")
    table = defaultdict(dict)
    for source, command, target in edges:
        if command in table[source]:
            raise RuntimeError("A command has multiple results from the same view")
        table[source][command] = target
    return table


def prefixes(table):
    """Reach each source by actual API calls, never by installing a database snapshot."""
    start = (0, 0, 0, 0)
    traces, pending = {start: []}, deque([start])
    while pending:
        state = pending.popleft()
        for command, target in table[state].items():
            if target not in traces:
                traces[target] = traces[state] + [(command, target)]
                pending.append(target)
    if set(traces) != set(table):
        raise RuntimeError("Cannot reach every checkpoint view")
    return traces


def outcome(table, source, command):
    """A halted chain denies a waiting command without changing the durable view."""
    op, worker, _ = command
    if command not in table[source]:
        if source[1] and op == "detect":
            # halt_chain acknowledges another report of the same halt.
            return "ok", source
        if not source[1] or op not in ("compare", "settle"):
            raise RuntimeError(f"Unexplained missing command {source} {command}")
        return "blocked", source
    target = table[source][command]
    if op == "compare":
        if target[1]:
            return "conflict", target
        if not target[worker + 1]:
            return "retry", target
    return "ok", target


def cases(table):
    """Cover each edge. Race two writes when they belong to distinct workers."""
    traces = prefixes(table)
    paths, races = [], []
    for state, options in table.items():
        writes = []
        for action, target in options.items():
            paths.append(traces[state] + [(action, target)])
            if action[0] in ("compare", "settle", "detect"):
                writes.append(action)
        for a, b in combinations(writes, 2):
            if a[1] == b[1]:
                continue  # a single worker can only submit one candidate
            orders = []
            for x, y in [(a, b), (b, a)]:
                first, partial = outcome(table, state, x)
                second, final = outcome(table, partial, y)
                orders.append((first, second, final) if x == a else (second, first, final))
            races.append((traces[state], (a, b), orders))
    return paths, races
