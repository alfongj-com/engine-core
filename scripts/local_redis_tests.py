#!/usr/bin/env python3
"""Run Engine's Redis regressions on a verified private child, ignoring any TEST_REDIS_URL."""
import argparse
import os
from pathlib import Path
import shutil
import socket
import subprocess
import tempfile
import time

from local_solana_recovery import ROOT, port, stop


def child_ready(number, pid):
    """Accept only INFO from the process we spawned. A successful PING is insufficient."""
    with socket.create_connection(("127.0.0.1", number), timeout=1) as conn:
        conn.sendall(b"*2\r\n$4\r\nINFO\r\n$6\r\nserver\r\n")
        with conn.makefile("rb") as reply:
            header = reply.readline(32)
            if not header.startswith(b"$") or not header.endswith(b"\r\n") or not header[1:-2].isdigit():
                return False
            length = int(header[1:-2])
            if not 0 < length <= 65536:
                return False
            body = reply.read(length)
            return (len(body) == length and reply.read(2) == b"\r\n"
                    and f"process_id:{pid}".encode() in body.splitlines())


def run(binary, commands):
    with tempfile.TemporaryDirectory(prefix="engine-redis-") as directory:
        number = port()
        with Path(directory, "redis.log").open("wb") as log:
            # Redis selects its mode by argv[0]. Ubuntu links redis-server to redis-check-rdb.
            child = subprocess.Popen(
                [str(Path(binary).absolute()), "--bind", "127.0.0.1", "--port", str(number),
                 "--dir", directory, "--save", "", "--appendonly", "yes", "--appendfsync", "always"],
                cwd=directory, stdout=log, stderr=subprocess.STDOUT)
        try:
            deadline = time.monotonic() + 15
            while time.monotonic() < deadline:
                if child.poll() is not None:
                    raise RuntimeError(f"Disposable Redis exited before startup (status {child.returncode})")
                try:
                    if child_ready(number, child.pid):
                        break
                except OSError:
                    pass
                time.sleep(.05)
            else:
                raise TimeoutError("Could not verify the disposable Redis child")
            env = dict(os.environ, TEST_REDIS_URL=f"redis://127.0.0.1:{number}/")
            for cmd in commands:
                if child.poll() is not None or not child_ready(number, child.pid):
                    raise RuntimeError("Lost the disposable Redis child")
                subprocess.run(cmd, cwd=ROOT, env=env, check=True)
        finally:
            stop(child)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--suite", choices=["all", "workspace", "redis"], default="all",
                        help="run ordinary tests, ignored Redis regressions, or both (default)")
    args = parser.parse_args()
    binary = shutil.which(os.environ.get("REDIS_SERVER_BIN", "redis-server"))
    if args.suite != "workspace" and not binary:
        raise SystemExit("Install redis-server on PATH or set REDIS_SERVER_BIN")
    suites = [
        ("engine-core", "--lib", "recovery"),
        ("engine-executors", "--lib"),
        ("twmq", "--tests"),
        ("thirdweb-engine", "--lib"),
        ("thirdweb-engine", "--test", "api_safety"),
        ("thirdweb-engine", "--bin", "thirdweb-engine", "queue_rebuild::tests"),
    ]

    if args.suite in {"workspace", "all"}:
        env = os.environ.copy()
        env.pop("TEST_REDIS_URL", None)
        subprocess.run(["cargo", "test", "--locked", "--workspace", "--", "--test-threads=1"],
                       cwd=ROOT, env=env, check=True)
    if args.suite in {"redis", "all"}:
        commands = []
        for package, *options in suites:
            cmd = ["cargo", "test", "--locked", "-p", package, *options, "--",
                   "--ignored", "--test-threads=1"]
            if package == "thirdweb-engine" and options == ["--lib"]:
                cmd.extend(["--skip", "solana_admission::bench::initialized_admission_backlog_regression"])
            commands.append(cmd)
        run(binary, commands)


if __name__ == "__main__":
    main()
