#!/usr/bin/env python3
"""Fixtures for `debt.py` and the pass records it reads: ledger text, ranking, draining and Lean digests.

This file is the same in Bijection, RTDB and Logkeeper. It runs no prover and asks S3 nothing.
"""

import contextlib
import http.server
import io
import os
from pathlib import Path
import sys
import tarfile
import tempfile
import threading
from types import SimpleNamespace
import unittest
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent))
import debt
import proof_cache

ESTATE = SimpleNamespace(LEAN_PREFIX="Pkg", LEAN_DEFAULT=("Pkg",))
NAMES = {
    "lean": {"Pkg", "Pkg.Base", "Pkg.Laws.Time"},
    "verus": {"read", "read/shape", "read/order", "wal_rules", "both"},
    "link": {"read", "lake", "both"},
    "crate": {"value", "pkg-writer"},
}


def owed(text):
    return debt.read_owed(text, NAMES, ESTATE)


def drain(text, passed):
    lines = text.split("\n")
    entries = debt.read_entries(lines)
    return debt.rewrite(lines, entries, [owed(entry.text) for entry in entries], passed)


class Reading(unittest.TestCase):
    def test_a_sentence_says_what_kind_a_name_is(self):
        for text, checks in {
            "- Run the Link areas `read` and `lake` with their controls.": ["link/read", "link/lake"],
            "- Run the Verus units `read/shape` and `read/order`.": ["verus/read/shape", "verus/read/order"],
            "- Compile and test `value`. Run the Link area `read`.": ["crate/value", "link/read"],
            "- Owes Verus and link area `both`.": ["verus/both", "link/both"],
            "Run area `wal_rules` with its two controls.": ["verus/wal_rules"],
            "- Build `Laws.Time`.": ["lean/Pkg.Laws.Time"],
            "- `link/lake`": ["link/lake"],
            "- [ ] **Run the Link area `lake`.**": ["link/lake"],
            "| `pkg-writer` | default |": ["crate/pkg-writer"],
        }.items():
            with self.subTest(text):
                self.assertEqual(owed(text).checks, checks)

    def test_an_ordinary_word_and_a_report_owe_nothing(self):
        for text in ("- The answer of `value` changed.", "- Not covered: the Link area `read`.", "- `read` or `both`."):
            with self.subTest(text):
                self.assertEqual(owed(text).checks, [])

    def test_a_command_names_what_it_runs(self):
        for command, checks in {
            "cargo test --locked -p value -p pkg-writer name": ["crate/value", "crate/pkg-writer"],
            "lake build": ["lean/Pkg"],
            "lake build +Pkg.Base Pkg.Laws.Time": ["lean/Pkg.Base", "lean/Pkg.Laws.Time"],
            "GUARD=yes python3 -B verification/verus/run.py read/shape": ["verus/read/shape"],
            "cd a && python3 link/run.py --area read --area lake": ["link/read", "link/lake"],
            "python3 gate/gate.py lean/Pkg.Base": ["lean/Pkg.Base"],
        }.items():
            with self.subTest(command):
                self.assertEqual(owed(f"- Run `{command}`.").checks, checks)
        # What names no known check, or does not judge the areas it names, stands for itself.
        for command in ("cargo test --workspace", "lake build Pkg.Gone", "python3 verus/run.py read --mutants",
                        "python3 link/run.py --area <area>", "python3 gate.py --selftest"):
            with self.subTest(command):
                self.assertEqual(owed(f"- Run `{command}`.").checks, [f"run/{command}"])

    def test_entries_are_items_rows_and_paragraphs(self):
        lines = ["# T", "intro", "", "## A", "- one", "  more", "", "  still one", "- two", "", "text", "```", "# no", "```"]
        self.assertEqual([(entry.start, entry.end, entry.heading) for entry in debt.read_entries(lines)],
                         [(1, 2, 0), (4, 8, 3), (8, 9, 3), (10, 14, 3)])


class Draining(unittest.TestCase):
    def test_only_an_entry_of_nothing_but_passed_checks_goes(self):
        text = "# T\n\n## A\n\n- Run the Link area `lake`.\n- Run the Link area `read` and set its floor.\n"
        self.assertEqual(
            drain(text, {"link/lake", "link/read"}),
            "# T\n\n## A\n\n- Run the Link area `read` and set its floor.\n"
            f"  {debt.NOTE}`link/read`.\n",
        )

    def test_a_note_follows_the_records(self):
        text = "# T\n\n- Run the Link areas `lake` and `read`.\n"
        noted = drain(text, {"link/lake"})
        self.assertIn(f"{debt.NOTE}`link/lake`.", noted)
        self.assertEqual(drain(noted, {"link/lake"}), noted)
        self.assertEqual(drain(noted, set()), text)

    def test_a_repeated_entry_goes_only_in_the_same_words(self):
        text = "# T\n\n- Run `cargo test -p value`.\n- Run `cargo test -p value`.\n- Run `cargo test -p value --features x`.\n"
        self.assertEqual(drain(text, set()),
                         "# T\n\n- Run `cargo test -p value`.\n- Run `cargo test -p value --features x`.\n")

    def test_a_lean_build_does_not_pass_the_controls_of_a_module(self):
        text = "# T\n\n- Build the Lean module `Laws.Time` with its controls.\n"
        self.assertIn("with its controls", drain(text, {"lean/Pkg.Laws.Time"}))

    def test_an_emptied_section_goes_unless_something_links_to_it(self):
        body = "## Old one\n\nBy reading only. Nothing was compiled.\n\n- Run the Link area `lake`.\n\n## Next\n\n- Keep me.\n"
        self.assertEqual(drain(f"# T\n\n{body}", {"link/lake"}), "# T\n\n## Next\n\n- Keep me.\n")
        linked = drain(f"# T\n\nSee [it](#old-one).\n\n{body}", {"link/lake"})
        self.assertIn("## Old one", linked)
        self.assertNotIn("`lake`", linked)

    def test_a_ledger_without_a_pass_stays_as_it_is(self):
        text = "# T\n\n\n## A\n\n- Run the Link area `lake`.\n\n\n- Text.\n"
        self.assertEqual(drain(text, set()), text)


class Ranking(unittest.TestCase):
    NEEDS = {"lean/b": {"lean/a"}, "lean/c": {"lean/b"}, "link/x": {"lean/c"}, "verus/v/two": {"verus/v/one"}}

    def test_what_blocks_the_most_owed_checks_comes_first(self):
        rows = debt.rank({"link/x": [9], "lean/a": [3], "lean/c": [5]}, self.NEEDS, {})
        self.assertEqual([(row["check"], row["unblocks_owed"], row["unblocks"]) for row in rows],
                         [("lean/a", 2, 3), ("lean/c", 1, 1), ("link/x", 0, 0)])

    def test_an_area_is_blocked_through_its_units(self):
        needs = {"verus/w/one": {"verus/v/one"}}
        rows = debt.rank({"verus/v/one": [1], "verus/w": [2]}, needs, {"verus/w": {"verus/w/one"}})
        self.assertEqual(rows[0]["check"], "verus/v/one")
        self.assertEqual(rows[0]["unblocks_owed"], 1)

    def test_a_whole_passes_with_its_parts(self):
        parts = {"verus/v": {"verus/v/one", "verus/v/two"}}
        wanted = {"verus/v", "verus/v/one", "verus/v/two"}
        self.assertEqual(debt.all_passed(wanted, parts, {"verus/v"}), wanted)
        self.assertEqual(debt.all_passed(wanted, parts, {"verus/v/one", "verus/v/two"}), wanted)
        self.assertEqual(debt.all_passed(wanted, parts, {"verus/v/one"}), {"verus/v/one"})


class LeanRecords(unittest.TestCase):
    def setUp(self):
        scratch = tempfile.TemporaryDirectory()
        self.addCleanup(scratch.cleanup)
        self.lean = Path(scratch.name) / "lean"
        (self.lean / "Pkg").mkdir(parents=True)
        (self.lean / "lean-toolchain").write_text("leanprover/lean4:v1\n")
        (self.lean / "Pkg/A.lean").write_text("def a := 1\n")
        (self.lean / "Pkg/B.lean").write_text("import Pkg.A\n")
        (self.lean / "Pkg/C.lean").write_text("def c := 1\n")
        environment = mock.patch.dict(os.environ, {
            "BIJECTION_PROOF_CACHE_DIR": str(Path(scratch.name) / "cache"),
            "BIJECTION_PROOF_CACHE_LOCAL_ONLY": "1", "BIJECTION_PROOF_CACHE_DISABLE": "0",
        })
        environment.start()
        self.addCleanup(environment.stop)

    def passed(self):
        return debt.passed_lean_modules(self.lean, "pkg", ["Pkg.B", "Pkg.C"])

    def test_a_build_covers_what_it_reached_until_that_changes(self):
        self.assertEqual(self.passed(), set())
        proof_cache.record_lean_pass(self.lean, "pkg", ["Pkg.B"])
        self.assertEqual(self.passed(), {"Pkg.A", "Pkg.B"})
        (self.lean / "Pkg/B.lean").write_text("import Pkg.A\ndef b := 1\n")
        self.assertEqual(self.passed(), {"Pkg.A"})
        (self.lean / "lean-toolchain").write_text("leanprover/lean4:v2\n")
        self.assertEqual(self.passed(), set())

    def test_the_place_of_a_checkout_is_not_in_a_digest(self):
        before = proof_cache.lean_digests(self.lean, ["Pkg.B"])
        moved = self.lean.rename(self.lean.with_name("moved"))
        self.assertEqual(proof_cache.lean_digests(moved, ["Pkg.B"]), before)

    def test_another_machines_record_is_read_from_the_mirror(self):
        path = proof_cache.local_tier() / "mirror/verus-v1/read/key.json"
        path.parent.mkdir(parents=True)
        path.write_text('{"status": "PASS"}\n')
        self.assertEqual(list(proof_cache.recorded("verus-v1", "read")), [{"status": "PASS"}])


class SharedResults(unittest.TestCase):
    """The S3 client against a server of this process."""

    def setUp(self):
        case = self
        case.objects, case.refuse, case.asked = {}, False, 0

        class Bucket(http.server.BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def answer(self, status, body=b""):
                case.asked += 1
                self.send_response(status)
                self.send_header("content-length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def do_GET(self):
                body = case.objects.get(self.path)
                self.answer(*((404,) if body is None else (200, body)))

            def do_PUT(self):
                body = self.rfile.read(int(self.headers["content-length"]))
                if case.refuse or "Credential=id/" not in self.headers["authorization"]:
                    return self.answer(403, b"<Error><Code>AccessDenied</Code></Error>")
                case.objects[self.path] = body
                self.answer(200)

            def log_message(self, *_):
                pass

        server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Bucket)
        server.daemon_threads = True
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        self.scratch = tempfile.TemporaryDirectory()
        self.addCleanup(self.scratch.cleanup)
        self.machine("one", {
            "BIJECTION_PROOF_CACHE_ENDPOINT": f"http://127.0.0.1:{server.server_port}", "BIJECTION_PROOF_CACHE_BUCKET": "b",
            "BIJECTION_PROOF_CACHE_LOCAL_ONLY": "0", "BIJECTION_PROOF_CACHE_DISABLE": "0", "BIJECTION_PROOF_CACHE_RW_MODE": "READ_WRITE",
            "AWS_SHARED_CREDENTIALS_FILE": "/nonexistent", "AWS_CONFIG_FILE": "/nonexistent",
            "AWS_ACCESS_KEY_ID": "id", "AWS_SECRET_ACCESS_KEY": "key", "AWS_SESSION_TOKEN": "",
        })
        for name, value in {"_CREDENTIALS": {}, "_CONNECTIONS": threading.local(), "_WARNED": set(), "_FAILURES": 0, "_ASK_AGAIN": 0.0}.items():
            patch = mock.patch.object(proof_cache, name, value)
            patch.start()
            self.addCleanup(patch.stop)
        self.addCleanup(lambda: (connection := getattr(proof_cache._CONNECTIONS, "open", None)) and connection.close())

    def machine(self, name, more=()):
        environment = mock.patch.dict(os.environ, {**dict(more), "BIJECTION_PROOF_CACHE_DIR": f"{self.scratch.name}/{name}"})
        environment.start()
        self.addCleanup(environment.stop)

    PASS = {"status": "PASS", "exit_code": 0, "input_digests": {"a": "1"}}

    def test_another_machine_gets_the_result(self):
        self.assertTrue(proof_cache.put_cached_result("p-v1", "area", "key", self.PASS))
        self.machine("two")
        self.assertEqual(proof_cache.get_cached_result("p-v1", "area", "key", {"a": "1"}), self.PASS)
        self.assertIsNone(proof_cache.get_cached_result("p-v1", "area", "other", {"a": "1"}))

    def test_a_refused_upload_is_reported_and_made_up_for(self):
        self.refuse = True
        with contextlib.redirect_stderr(io.StringIO()) as errors:
            self.assertFalse(proof_cache.put_cached_result("p-v1", "area", "key", self.PASS))
            record = proof_cache.CaseRecord("c-v1", "unit", "key").load({"x"})
            record.pass_case("x", {"ok": 1})
            self.assertFalse(record.publish())
        self.assertEqual(errors.getvalue().count("WARNING"), 1)
        self.assertIn("403 AccessDenied", errors.getvalue())
        self.refuse = False
        proof_cache.get_cached_result("p-v1", "area", "key", {"a": "1"})
        self.assertTrue(proof_cache.CaseRecord("c-v1", "unit", "key").load({"x"}).publish())
        self.assertEqual(len(self.objects), 2)
        self.assertFalse(proof_cache.CaseRecord("c-v1", "unit", "key").load({"x"}).publish())

    def test_a_shared_lean_build_arrives_whole_or_not_at_all(self):
        lean = Path(self.scratch.name) / "lean"
        (lean / ".lake").mkdir(parents=True)
        (lean / "lean-toolchain").write_text("v1\n")
        os.symlink("../../target/lean", lean / ".lake/build")
        source = Path(self.scratch.name) / "source"
        (source / "build/lib/lean").mkdir(parents=True)
        (source / "build/lib/lean/A.olean").write_text("a")
        warm = f"/lean-v1/warm/{proof_cache.host_platform_id()}/v1/r/main.tar.gz"

        def pack(path):
            with io.BytesIO() as data:
                with tarfile.open(fileobj=data, mode="w:gz") as archive:
                    archive.add(path, "build")
                return data.getvalue()

        with mock.patch.dict(os.environ, {"ELAN_HOME": self.scratch.name}), contextlib.redirect_stderr(io.StringIO()) as errors:
            self.objects[warm] = pack(lean / ".lake/build")
            self.assertIsNone(proof_cache.restore_lean_build(lean, "v1", "r"))
            self.assertIn("holds no build", errors.getvalue())
            self.objects[warm] = pack(source / "build")
            self.assertEqual(proof_cache.restore_lean_build(lean, "v1", "r"), "warm")
        self.assertTrue((lean / ".lake/build").is_symlink())
        self.assertEqual((lean / ".lake/build/lib/lean/A.olean").read_text(), "a")

    def test_a_bucket_that_refuses_is_not_asked_for_each_result(self):
        self.refuse = True
        with contextlib.redirect_stderr(io.StringIO()):
            for number in range(20):
                proof_cache.put_cached_result("p-v1", "area", str(number), self.PASS)
        self.assertLess(self.asked, 10)


class SharedLeanBuild(unittest.TestCase):
    """What a checkout takes from its siblings, and what the store of the toolchain keeps."""

    def setUp(self):
        scratch = tempfile.TemporaryDirectory()
        self.addCleanup(scratch.cleanup)
        self.root = Path(scratch.name).resolve()

    def test_only_old_artifacts_without_a_checkout_go(self):
        lean = self.root / "lean"
        lean.mkdir()
        (lean / "lean-toolchain").write_text("leanprover/lean4:v1\n")
        with mock.patch.dict(os.environ, {"ELAN_HOME": str(self.root / "elan")}):
            cache = proof_cache._lake_cache(lean)
            self.assertEqual(cache, self.root / "elan/toolchains/leanprover--lean4---v1/lake/cache")
            (cache / "artifacts").mkdir(parents=True)
            for name in ("used", "unused"):
                (cache / "artifacts" / name).write_text(name)
            os.link(cache / "artifacts/used", lean / "used.olean")
            proof_cache._trim_lake_cache(lean)
            self.assertTrue((cache / "artifacts/unused").exists(), "it is new")
            (cache / "trimmed").unlink()
            later = proof_cache.time.time() + proof_cache.UNUSED_ARTIFACT_LASTS + 60
            with mock.patch.object(proof_cache.time, "time", return_value=later):
                proof_cache._trim_lake_cache(lean)
        self.assertEqual([path.name for path in (cache / "artifacts").iterdir()], ["used"])

    def test_a_new_worktree_copies_packages_with_the_same_pins(self):
        git = ["git", "-c", "user.name=t", "-c", "user.email=t@localhost", "-c", "commit.gpgsign=false", "-C", str(self.root / "one")]
        run = lambda *args: proof_cache.subprocess.run([*git, *args], check=True, capture_output=True)
        lean = self.root / "one/lean"
        lean.mkdir(parents=True)
        (lean / "lake-manifest.json").write_text('{"packages": []}')
        run("init", "-q")
        run("add", ".")
        run("commit", "-qm", "one")
        (lean / ".lake/packages/mathlib").mkdir(parents=True)
        (lean / ".lake/packages/mathlib/file").write_text("x")
        for name in ("same", "other"):
            run("worktree", "add", "-q", "--detach", str(self.root / name))
        (self.root / "other/lean/lake-manifest.json").write_text('{"packages": [1]}')
        with mock.patch.dict(os.environ, {"ELAN_HOME": str(self.root)}), contextlib.redirect_stdout(io.StringIO()):
            (self.root / "bin").mkdir()
            (self.root / "bin/lake").write_text("#!/bin/sh\ntouch asked-lake\n")
            (self.root / "bin/lake").chmod(0o755)
            for name in ("same", "other"):
                proof_cache._seed_packages(self.root / name / "lean")
        self.assertEqual((self.root / "same/lean/.lake/packages/mathlib/file").read_text(), "x")
        self.assertFalse((self.root / "same/lean/asked-lake").exists())
        self.assertTrue((self.root / "other/lean/asked-lake").exists())


if __name__ == "__main__":
    unittest.main()
