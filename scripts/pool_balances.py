#!/usr/bin/env python3
"""Read public addresses from engine-pool inspect and check each native balance.

Set ENGINE_POOL_RPC_URL in the environment. No signing token or private key is
required. Amounts are integer wei or lamports. Exit 0 if every balance reaches
the minimum, 1 for a shortfall and 2 for an invalid input or incomplete check.
"""
import argparse
import http.client
import json
import os
import re
import sys
from contextlib import closing
from urllib.parse import urlsplit

# Match executors/src/solana_executor/rpc_cache.rs.
GENESIS = {
    "solana:mainnet": "5eykt4UsFv8P8NJdTREpY1vzqKqZKvdpKuc147dw2N9d",
    "solana:devnet": "EtWTRABZaYq6iMfeYKouRu166VU2xqa1wcaWoxPkrZBG",
}
BASE58 = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"
LOOPBACK = ("127.0.0.1", "::1")
EVM_BATCH = 64
READ_METHODS = {"eth_chainId", "eth_blockNumber", "eth_getBlockByNumber", "eth_getBalance",
                "getGenesisHash", "getSlot", "getMultipleAccounts"}
MAX_PUBLIC_BYTES = 4 * 1024 * 1024
MAX_RESPONSE = 8 * 1024 * 1024


class Invalid(Exception):
    """Safe to display. Never include input, URLs, credentials or RPC responses."""


def require(condition, message):
    if not condition:
        raise Invalid(message)


def unique(pairs):
    result = dict(pairs)
    require(len(result) == len(pairs), "Duplicate JSON field")
    return result


def solana_key(value):
    if not isinstance(value, str) or not 32 <= len(value) <= 44:
        return False
    number = 0
    for c in value:
        digit = BASE58.find(c)
        if digit < 0:
            return False
        number = number * 58 + digit
    zeros = len(value) - len(value.lstrip("1"))
    return zeros + (number.bit_length() + 7) // 8 == 32


def members(raw, name, family):
    error = "Pipe the public JSON array from engine-pool inspect to standard input"
    require(len(raw) <= MAX_PUBLIC_BYTES, error)
    pools = json.loads(raw, object_pairs_hook=unique)
    require(isinstance(pools, list) and 1 <= len(pools) <= 32, error)
    names, evm, solana = set(), set(), set()
    selected = []
    for pool in pools:
        require(isinstance(pool, dict) and set(pool) - {"draining"} == {"name", "evm", "solana"}, error)
        key = pool["name"]
        require(isinstance(key, str) and re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_-]{0,63}", key)
                and key not in names, error)
        names.add(key)
        require(all(isinstance(pool[f], list) and len(pool[f]) <= 256 for f in ("evm", "solana"))
                and (pool["evm"] or pool["solana"]), error)
        for address in pool["evm"]:
            require(isinstance(address, str) and re.fullmatch(r"0x[a-fA-F0-9]{40}", address)
                    and address.lower() not in evm, error)
            evm.add(address.lower())
        for address in pool["solana"]:
            require(solana_key(address) and address not in solana, error)
            solana.add(address)
        draining = pool.get("draining", [])
        installed = set(pool["evm"] + pool["solana"])
        require(isinstance(draining, list) and len(draining) <= len(installed)
                and all(isinstance(a, str) and a in installed for a in draining)
                and len(set(draining)) == len(draining), error)
        if key == name:
            # Old assignments can still need funding after a drain.
            selected = pool[family]
    require(selected, "No members for that pool and chain family")
    return selected


class Rpc:
    """Direct, read-only RPC with one reconnect if the peer closes the socket."""
    def __init__(self, url, chain, *, reconnect=True):
        self.reconnect = reconnect
        endpoint = urlsplit(url)
        local = endpoint.hostname in LOOPBACK
        require(endpoint.hostname and endpoint.username is None and endpoint.password is None
                and not endpoint.fragment
                and (endpoint.scheme == "https" or (local and endpoint.scheme == "http")),
                "Set ENGINE_POOL_RPC_URL to an HTTPS or loopback HTTP endpoint")
        require(chain != "solana:local" or local, "solana:local requires a loopback RPC endpoint")
        transport = http.client.HTTPSConnection if endpoint.scheme == "https" else http.client.HTTPConnection
        self.conn = transport(endpoint.hostname, endpoint.port, timeout=15)
        self.path = (endpoint.path or "/") + ("?" + endpoint.query if endpoint.query else "")
        self.serial = 0

    def _request(self, method, params):
        require(method in READ_METHODS, "Only read-only RPC methods are supported")
        self.serial += 1
        return {"jsonrpc": "2.0", "id": self.serial, "method": method, "params": params}

    def _post(self, payload):
        body = json.dumps(payload)
        for attempt in range(2):
            try:
                self.conn.request("POST", self.path, body, {"Content-Type": "application/json"})
                with self.conn.getresponse() as response:
                    require(response.status == 200, "RPC transport failed")
                    raw = response.read(MAX_RESPONSE + 1)
                break
            except (ConnectionResetError, BrokenPipeError):
                # RemoteDisconnected is a ConnectionResetError. Reuse the same
                # read IDs and block tag on a fresh connection, at most once.
                self.conn.close()
                if attempt or not self.reconnect:
                    raise
        require(len(raw) <= MAX_RESPONSE, "Oversized RPC response")
        return json.loads(raw, object_pairs_hook=unique)

    @staticmethod
    def _result(reply, pending):
        require(isinstance(reply, dict) and reply.get("jsonrpc") == "2.0"
                and type(reply.get("id")) is int and reply["id"] in pending
                and "error" not in reply and "result" in reply, "RPC error or mismatched reply")
        pending.remove(reply["id"])
        return reply["result"]

    def __call__(self, method, params):
        request = self._request(method, params)
        return self._result(self._post(request), {request["id"]})

    def balances(self, addresses, tag):
        if len(addresses) == 1:
            return [self("eth_getBalance", [addresses[0], tag])]
        requests = [self._request("eth_getBalance", [a, tag]) for a in addresses]
        replies = self._post(requests)
        require(isinstance(replies, list) and len(replies) == len(requests),
                "Incomplete RPC batch. Try --evm-batch-size 1 for a provider without batch support")
        pending = {request["id"] for request in requests}
        results = {}
        for reply in replies:
            value = self._result(reply, pending)
            results[reply["id"]] = value
        return [results[request["id"]] for request in requests]

    def close(self):
        self.conn.close()


def quantity(text):
    require(isinstance(text, str) and re.fullmatch(r"0x(0|[1-9a-fA-F][a-fA-F0-9]{0,63})", text),
            "Invalid EVM quantity")
    return int(text, 16)


def evm_balances(rpc, chain, addresses, batch_size=EVM_BATCH):
    require(1 <= batch_size <= EVM_BATCH, "Use --evm-batch-size between 1 and 64")

    def check_network():
        require(f"evm:{quantity(rpc('eth_chainId', []))}" == chain, "EVM chain ID mismatch")

    def header(tag):
        block = rpc("eth_getBlockByNumber", [tag, False])
        require(isinstance(block, dict) and isinstance(block.get("hash"), str)
                and re.fullmatch(r"0x[a-fA-F0-9]{64}", block["hash"]), "Missing EVM block")
        return quantity(block.get("number")), block["hash"]

    check_network()
    number, block_hash = header("latest")
    tag = hex(number)
    amounts = []
    for start in range(0, len(addresses), batch_size):
        amounts.extend(quantity(value) for value in rpc.balances(addresses[start:start + batch_size], tag))
    require(header(tag) == (number, block_hash), "EVM block changed during balance check")
    check_network()
    return amounts, {"blockNumber": str(number), "blockHash": block_hash}


def u64(number):
    require(type(number) is int and 0 <= number < 2**64, "Invalid Solana quantity")
    return number


def solana_balances(rpc, chain, addresses):
    genesis = rpc("getGenesisHash", [])
    require(solana_key(genesis) and (genesis == GENESIS[chain] if chain in GENESIS
            else chain == "solana:local" and genesis not in GENESIS.values()), "Solana genesis mismatch")
    amounts, slots = [], []
    for start in range(0, len(addresses), 100):
        keys = addresses[start:start + 100]
        config = {"commitment": "finalized", "encoding": "base64", "dataSlice": {"offset": 0, "length": 0}}
        if slots:
            config["minContextSlot"] = slots[-1]
        batch = rpc("getMultipleAccounts", [keys, config])
        slot = u64(batch["context"]["slot"])
        require(not slots or slot >= slots[-1], "Solana context moved backwards")
        slots.append(slot)
        entries = batch["value"]
        require(isinstance(entries, list) and len(entries) == len(keys), "Incomplete Solana balances")
        for account in entries:
            if account is None:
                amounts.append(0)
                continue
            require(account["owner"] == "1" * 32 and account["executable"] is False,
                    "A payer is not a system account")
            amounts.append(u64(account["lamports"]))
    require(rpc("getGenesisHash", []) == genesis, "Solana genesis changed during balance check")
    return amounts, {"genesisHash": genesis, "finalizedSlots": [str(slot) for slot in slots]}


def check(args, raw, url):
    evm = re.fullmatch(r"evm:([1-9][0-9]{0,19})", args.chain)
    require((evm and int(evm[1]) < 2**64) or args.chain in (*GENESIS, "solana:local"),
            "Use evm:<chain ID>, solana:local, solana:devnet or solana:mainnet")
    require(re.fullmatch(r"[1-9][0-9]{0,77}", args.minimum)
            and int(args.minimum) < 2**(256 if evm else 64), "Provide a positive minimum in wei or lamports")
    addresses = members(raw, args.pool, "evm" if evm else "solana")
    with closing(Rpc(url, args.chain)) as rpc:
        if evm:
            amounts, context = evm_balances(rpc, args.chain, addresses, args.evm_batch_size)
        else:
            amounts, context = solana_balances(rpc, args.chain, addresses)
    minimum = int(args.minimum)
    return {"pool": args.pool, "chain": args.chain, "unit": "wei" if evm else "lamports",
            "minimum": args.minimum, "belowMinimum": sum(amount < minimum for amount in amounts),
            **context, "members": [{"address": address, "balance": str(amount),
                                    "shortfall": str(max(0, minimum - amount))}
                                   for address, amount in zip(addresses, amounts)]}


def main():
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--pool", required=True)
    parser.add_argument("--chain", required=True, help="evm:<ID> or solana:local, solana:devnet, solana:mainnet")
    parser.add_argument("--evm-batch-size", type=int, default=EVM_BATCH,
                        help="EVM balances per POST, 1 to 64 (default 64, use 1 to disable batches)")
    parser.add_argument("--minimum", required=True, help="positive decimal wei or lamports per address")
    try:
        report = check(parser.parse_args(), sys.stdin.buffer.read(MAX_PUBLIC_BYTES + 1),
                       os.environ.get("ENGINE_POOL_RPC_URL", ""))
    except Invalid as error:
        print(error, file=sys.stderr)
        return 2
    except (OSError, http.client.HTTPException, ValueError, KeyError, TypeError, RecursionError, OverflowError):
        print("Could not verify the complete roster. Check the input, network and RPC.", file=sys.stderr)
        return 2
    print(json.dumps(report, indent=2))
    return int(report["belowMinimum"] > 0)


if __name__ == "__main__":
    sys.exit(main())
