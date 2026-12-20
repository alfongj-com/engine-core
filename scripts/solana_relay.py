"""Loopback-only delivery faults for the Solana landing benchmark.

The relay sees Engine RPC traffic, never the competing load, status auditor or
QUIC traffic. A drop means the simulated RPC accepts the first copy *after a
real signed preflight* but does not enqueue it for forwarding. A retry always
passes through. The simulated acknowledgement earns no benchmark credit.
"""
import time

from capacity_faults import RpcFaultProxy, decode_solana_wire, require


class SolanaRelay(RpcFaultProxy):
    def __init__(self, upstream, *, mode, every, delay_ms, adaptive, work_bytes):
        require(mode in ("clean", "delay", "drop", "blocked") and 1 <= every <= 1024 and 1 <= delay_ms <= 2000,
                "Invalid relay bounds")
        self.mode = mode
        self.every = every
        self.delay_ms = delay_ms
        self.adaptive = adaptive
        self.work_bytes = work_bytes
        self.seen = {}
        self.injected = set()
        self.relayed = set()
        self.before = {}
        super().__init__(upstream)

    def _decode_solana(self, encoded):
        return decode_solana_wire(encoded, decode_budget=True, adaptive=self.adaptive, work_bytes=self.work_bytes)

    def _forward(self, call):
        if self.mode == "blocked" and call.get("method") == "getClusterNodes":
            return {"jsonrpc": "2.0", "id": call["id"],
                    "error": {"code": -32601, "message": "contact lookup unavailable"}}, False
        if call.get("method") != "sendTransaction":
            return super()._forward(call)
        self._wire(call)
        encoded, config = call["params"]
        require(config.get("skipPreflight") is False, "Delivery must retain signed preflight")
        decoded = self._decode_solana(encoded)
        index = int(decoded["id"].removeprefix("solana-"))
        require(decoded["id"] == f"solana-{index:07d}" and 0 <= index < 51_200, "Unexpected transfer ID")
        with self.condition:
            first = index not in self.seen
            require(self.seen.setdefault(index, decoded["wire_digest"]) == decoded["wire_digest"],
                    "RPC retry changed the signed transaction")
            inject = first and self.mode in ("drop", "delay") and index % self.every == 0
            if inject:
                self.injected.add(index)
        if inject and self.mode == "drop":
            result, _ = super()._forward({**call, "method": "simulateTransaction", "params": [encoded, {
                "sigVerify": True, "replaceRecentBlockhash": False, "encoding": "base64",
                "commitment": config["preflightCommitment"]}]})
            require(result["result"]["value"]["err"] is None, "Injected drop failed actual validator preflight")
            return {"jsonrpc": "2.0", "id": call["id"], "result": decoded["signature"]}, False
        if inject:
            time.sleep(self.delay_ms / 1000)
            # Check before the first RPC forward. A locally finished QUIC
            # stream alone cannot establish that a validator saw this wire.
            result, _ = super()._forward({**call, "method": "getSignatureStatuses",
                                          "params": [[decoded["signature"]]]})
            status, = result["result"]["value"]
            if status is not None:
                require(type(status["slot"]) is int and "err" in status, "Invalid pre-forward status")
        with self.condition:
            if inject:
                require(index not in self.relayed, "A retry overtook the delayed forward")
                self.before[index] = None if status is None else (status["slot"], status["err"] is None)
            self.relayed.add(index)
        return super()._forward(call)

    def audit_delivery(self, rows, enabled):
        """Tie every relay observation to the wire in a real finalized receipt."""
        with self.condition:
            require(not self.failures and not self.overloads,
                    f"Relay errors {self.failures[:3]} or overloads {self.overloads} in measured run")
            expected = set(range(0, len(rows), self.every)) if self.mode in ("drop", "delay") else set()
            require(self.injected == expected, "Incorrect set of affected first sends")
            require(len(self.seen) == len(rows) and self.seen == {r["index"]: r["wire_digest"] for r in rows},
                    "RPC path and finalized wires differ")
            direct = set(self.seen) - self.relayed
            require(not direct or (enabled and self.mode == "drop" and direct <= expected),
                    "Finalized transaction without an eligible path")
            totals = {"affected": len(expected), "direct_only": len(direct)}
            if self.mode == "delay":
                require(self.before.keys() == expected, "Missing pre-forward status")
                totals["before_forward"] = sum(value is not None for value in self.before.values())
            for row in rows:
                index = row["index"]
                row["affected"] = index in expected
                row["direct_only"] = index in direct
                if index in self.before:
                    observed = self.before[index]
                    require(observed is None or (enabled and observed == (row["start"] + row["slots"], row["success"])),
                            "Pre-forward status differs from the finalized receipt")
                    row["before_forward_slot"] = observed[0] if observed else None
            return totals
