"""Check the manual demo without starting a node or handling real keys."""
import contextlib
import io
import json
from pathlib import Path
import shlex
import signal
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import local_pool


class PoolDemo(unittest.TestCase):
    def fixture(self):
        directory = tempfile.TemporaryDirectory(prefix="demo's $(unused) ")
        self.addCleanup(directory.cleanup)
        return SimpleNamespace(
            dir=Path(directory.name), token="mock-secret", members=4, http=SimpleNamespace(number=12345),
            families=("evm", "solana"), body=lambda family, key: {"family": family, "idempotencyKey": key},
        )

    def test_commands_keep_token_private_and_quote_paths(self):
        f = self.fixture()
        lines = local_pool.demo_commands(f)
        self.assertNotIn(f.token, "\n".join(lines))
        self.assertEqual(lines[0], "DEMO_URL=http://127.0.0.1:12345")
        self.assertEqual(len(lines), 7)
        path = f.dir / "demo.headers"
        self.assertEqual(shlex.split(lines[1]), [f"DEMO_HEADERS={path}"])
        self.assertEqual(path.stat().st_mode & 0o777, 0o600)
        self.assertEqual(path.read_text().splitlines(),
                         [f"{local_pool.TOKEN_HEADER}: {f.token}", "Content-Type: application/json"])
        for line in lines[2:]:
            argv = shlex.split(line)
            self.assertEqual(argv[:7], ["curl", "-q", "--noproxy", "127.0.0.1", "-sS", "-H", "@$DEMO_HEADERS"])
        self.assertEqual(shlex.split(lines[2])[-1], "$DEMO_URL/v1/pools")
        for family, post, get in zip(f.families, lines[3::2], lines[4::2]):
            key = f"{family}-1"
            self.assertEqual(json.loads(shlex.split(post)[-2]), f.body(family, key))
            self.assertTrue(post.endswith(f'"$DEMO_URL{local_pool.PREFIX}/{family}"'))
            self.assertTrue(get.endswith(f'"$DEMO_URL{local_pool.PREFIX}/transactions/{key}"'))
        with self.assertRaises(FileExistsError):
            local_pool.demo_commands(f)

    def test_exit_on_lost_child_restores_signal_handler(self):
        f = self.fixture()
        f.children = [("redis", SimpleNamespace(poll=lambda: 5, returncode=5))]
        previous = signal.getsignal(signal.SIGTERM)
        output = io.StringIO()
        with contextlib.redirect_stdout(output), self.assertRaisesRegex(RuntimeError, "redis exited"):
            local_pool.serve(f)
        self.assertNotIn(f.token, output.getvalue())
        self.assertEqual(signal.getsignal(signal.SIGTERM), previous)

    def test_rejects_incompatible_options_before_build_or_start(self):
        for extra in [["--check-restart"], ["--check-rebuild"], ["--count", "32"], ["--members", "257"]]:
            with self.subTest(extra=extra), patch("sys.argv", ["local_pool", "--serve", *extra]), \
                    patch.object(local_pool, "preflight") as preflight, \
                    contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit) as error:
                local_pool.main()
            self.assertEqual(error.exception.code, 2)
            preflight.assert_not_called()
