"""The inventory must fail before a missing or weakened model can be reported as passing."""
from pathlib import Path
import tempfile
import unittest

from check import PROTOCOL_ROOTS, check_inventory, config_bytes


class InventoryGuards(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.tla = self.root / "formal" / "tla"
        self.tla.mkdir(parents=True)
        (self.tla / "Gate.tla").touch()
        (self.tla / "Gate.cfg").write_text("INVARIANT Safe\n")
        (self.tla / "Gate_bug.cfg").write_text("INVARIANT Safe\n")
        self.cases = [dict(module="Gate", config="Gate.cfg", kind="positive", expected="pass"),
                      dict(module="Gate", config="Gate_bug.cfg", kind="fault", expected="invariant:Safe")]
        self.mapping = {"files": [dict(path=path, models=["Gate"]) for path in sorted(PROTOCOL_ROOTS)]}
        self.check()

    def check(self):
        check_inventory(self.cases, self.mapping, self.root)

    def test_unregistered_protocol_source_needs_review(self):
        file = self.root / "core/src/recovery/new.rs"
        file.parent.mkdir(parents=True)
        file.touch()
        with self.assertRaisesRegex(RuntimeError, "new.rs"):
            self.check()
        self.mapping["files"].append(dict(path="core/src/recovery/new.rs", models=["Gate"]))
        self.check()

    def test_removing_external_review_roots_cannot_narrow_the_inventory(self):
        for path in ("server/src/config.rs", "server/src/http/extractors.rs", "server/src/queue/manager.rs",
                     "scripts/pool_fixture.py", "executors/src/recovery.rs", "executors/src/clock.rs"):
            with self.subTest(path=path):
                reduced = {"files": [f for f in self.mapping["files"] if f["path"] != path]}
                with self.assertRaisesRegex(RuntimeError, path):
                    check_inventory(self.cases, reduced, self.root)

    def test_new_map_entries_also_require_an_independent_guard(self):
        self.mapping["files"].append(dict(path="outside.rs", models=["Gate"]))
        with self.assertRaisesRegex(RuntimeError, "independent inventory guard"):
            self.check()

    def test_cli_and_embedded_lua_sources_require_review(self):
        for path in ("server/src/bin/engine-pool.rs", "twmq/src/transaction.lua"):
            file = self.root / path
            file.parent.mkdir(parents=True, exist_ok=True)
            file.touch()
            with self.assertRaisesRegex(RuntimeError, file.name):
                self.check()
            self.mapping["files"].append(dict(path=path, models=["Gate"]))
            self.check()

    def test_new_bundler_helpers_must_have_review_links(self):
        file = self.root / "executors/src/external_bundler/new_receipt.rs"
        file.parent.mkdir(parents=True)
        file.touch()
        with self.assertRaisesRegex(RuntimeError, "new_receipt.rs"):
            self.check()

    def test_orphan_module_is_not_hidden_by_complete_config_inventory(self):
        (self.tla / "Other.tla").touch()
        with self.assertRaisesRegex(RuntimeError, "module"):
            self.check()

    def test_suffix_styles_do_not_change_ownership(self):
        (self.tla / "Gate_bug.cfg").rename(self.tla / "GateBug.cfg")
        self.cases[-1]["config"] = "GateBug.cfg"
        self.check()
        (self.tla / "GateBug.cfg").rename(self.tla / "Another.cfg")
        self.cases[-1]["config"] = "Another.cfg"
        with self.assertRaisesRegex(RuntimeError, "another module"):
            self.check()

    def test_lost_fault_cannot_be_replaced_by_a_witness(self):
        self.cases[-1]["kind"] = "witness"
        with self.assertRaisesRegex(RuntimeError, "fault counterexample"):
            self.check()

    def test_classification_cannot_turn_a_lost_fault_into_a_pass(self):
        self.cases[-1]["expected"] = "pass"
        with self.assertRaisesRegex(RuntimeError, "classification"):
            self.check()

    def test_generated_controls_check_the_exact_declared_properties(self):
        path = self.tla / "Gate_bug.cfg"
        self.cases[-1].update(fault="other", invariants=["TypeOK", "Safe"])
        with self.assertRaisesRegex(RuntimeError, "exactly once"):
            self.check()  # Ambiguous standalone and generated inputs.
        path.unlink()
        self.check()
        self.assertEqual(config_bytes(self.cases[-1], self.tla),
                         b'SPECIFICATION Spec\nCONSTANT Fault = "other"\n'
                         b'INVARIANT TypeOK\nINVARIANT Safe\nCHECK_DEADLOCK FALSE\n')
        self.assertFalse(path.exists())
        for patch in (dict(fault='x"\nCHECK_DEADLOCK TRUE'), dict(fault=None),
                      dict(invariants=["Other"]), dict(invariants=["Safe", "Safe"]),
                      dict(invariants=["Safe", "X\nPROPERTY Skip"]),
                      dict(config="Gate_../shadow.cfg"), dict(kind="positive", expected="pass")):
            with self.subTest(patch=patch), self.assertRaises(RuntimeError):
                check_inventory([self.cases[0], dict(self.cases[-1], **patch)], self.mapping, self.root)

    def test_empty_positive_case(self):
        (self.tla / "Gate.cfg").write_text("SPECIFICATION Spec\n")
        with self.assertRaisesRegex(RuntimeError, "No property"):
            self.check()

    def test_misspelled_review_link(self):
        self.mapping["files"][0]["models"] = ["Gte"]
        with self.assertRaisesRegex(RuntimeError, "unknown model"):
            self.check()

    def test_duplicate_paths_and_configurations(self):
        self.mapping["files"].append(self.mapping["files"][0])
        with self.assertRaisesRegex(RuntimeError, "Duplicate path"):
            self.check()
        self.mapping["files"].pop()
        self.cases.append(self.cases[0])
        with self.assertRaisesRegex(RuntimeError, "exactly once"):
            self.check()


if __name__ == "__main__":
    unittest.main()
