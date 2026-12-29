#!/usr/bin/env python3
"""Plant each mistake that the rules of `preflight_estate.py` look for beside a correct twin.

    python3 verification/preflight_estate_selftest.py

The checkers that own the rules know one checkout, so this copies them into a small one. Nothing is compiled.
"""

import json
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

sys.dont_write_bytecode = True
HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
from preflight import concerning, scan  # noqa: E402
from preflight_estate import ENCODER, FOLD, Repository  # noqa: E402

AREA = "verification/verus/sample"
SHELLS = "verification/rtdb/shells"
STEP = "rust/crates/demo/src/step.rs"
FIELDS = "path\tarea\ttool\tverdict\towner\ttarget\tbasis\tstate\n"


def row(path, area="-", tool="lean", state="active"):
    return "\t".join((path, area, tool, "keep", "r-w0-infra", "a law", "design", state)) + "\n"


class Rules(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        folder = tempfile.TemporaryDirectory()
        cls.addClassCleanup(folder.cleanup)
        cls.root = Path(folder.name).resolve()
        for source in ("verification", "verification/rtdb", "tools/crate-graph", "rust/release"):
            for path in (HERE.parent / source).glob("*.py"):
                (cls.root / source).mkdir(parents=True, exist_ok=True)
                shutil.copy(path, cls.root / source / path.name)
        subprocess.run(["git", "init", "-q"], cwd=cls.root, check=True)
        cls.write(STEP, "pub fn decide(x: u8) -> bool { x > 1 }\n")
        cls.write(f"{AREA}/proof.rs", '#[path = "../../../rust/crates/demo/src/step.rs"]\nmod step;\nmod laws;\n#[path = "gone.rs"]\nmod gone;\n')
        cls.write(f"{AREA}/area.json", json.dumps({"required_functions": {"proof::step::decide": STEP, "proof::step::choose": STEP}}, indent=1))
        cls.write("verification/rtdb/RTDB.lean", "import RTDB.System.Run\n")
        cls.write("verification/rtdb/RTDB/System/Run.lean", "def run := 1\n")
        cls.write("verification/rtdb/RTDB/Between.lean", "-- no import\nimport RTDB.System.Run\n")
        cls.write("verification/rtdb/RTDB/Read.lean", "import RTDB.Between\n")
        cls.write(f"{SHELLS}/alone.json", json.dumps({"requires": ["below"], "checks": [
            {"paths": [STEP], "require": {"it decides": r"fn decide\(", "it chooses": r"fn choose\("}}]}, indent=1))
        cls.write(f"{SHELLS}/below.json", json.dumps({"checks": [
            {"paths": ["rust/crates/gone/src/a.rs"], "require": {"a moved file": "x"}}]}, indent=1))
        cls.estate = Repository(cls.root)

    @classmethod
    def write(cls, file, text):
        (cls.root / file).parent.mkdir(parents=True, exist_ok=True)
        (cls.root / file).write_text(text, encoding="utf-8")

    def find(self, rule):
        files = subprocess.check_output(["git", "ls-files", "-z", "--others"], cwd=self.root, text=True).split("\0")[:-1]
        return sorted(getattr(self.estate, rule)(files))

    def test_fences_name_the_module_and_what_joins_it(self):
        between, read = self.find("fences")
        self.assertEqual((between.file, between.line), ("verification/rtdb/RTDB/Between.lean", 2))
        self.assertEqual((read.file, read.message), ("verification/rtdb/RTDB/Read.lean", "forbidden import RTDB.System.Run"))
        self.assertIn(between.file, read.also)

    def test_layers_name_the_import_that_leaves_the_order(self):
        low, high = (f"verification/rtdb/RTDB/{name}.lean" for name in ("Core/Low", "Log/High"))
        self.addCleanup(lambda: [(self.root / file).unlink() for file in (low, high)])
        self.write(high, "import RTDB.Core.Low\n")
        self.write(low, "import Std\n")
        self.assertEqual(self.estate.layers([low, high]), [])
        self.write(low, "import Std\nimport RTDB.Log.High\n")
        found = {(item.file, item.line): item.message for item in self.estate.layers([low, high])}
        self.assertEqual(found[low, 2], "Core lies below Log and imports RTDB.Log.High")
        self.assertIn("import each other", found[low, 1])

    def test_shells_report_a_law_once_with_the_source_that_can_break_it(self):
        chooses, moved = self.find("shells")
        self.assertEqual((chooses.file, chooses.line, chooses.also), (f"{SHELLS}/alone.json", 12, (STEP,)))
        self.assertIn("missing it chooses", chooses.message)
        self.assertEqual((moved.file, moved.also), (f"{SHELLS}/below.json", ("rust/crates/gone/src/a.rs",)))

    def test_areas_report_a_missing_module_and_a_missing_function(self):
        found = self.find("areas")
        self.assertEqual(len(found), 3)
        self.assertTrue(any("includes missing gone.rs" in item.message for item in found))
        self.assertTrue(any("declares `mod laws;` with no file" in item.message for item in found))
        self.assertEqual([(item.line, item.also) for item in found if "`proof::step::choose`" in item.message], [(4, (STEP,))])

    def test_geometry_pin_controls_the_area_link_and_shell_even_with_a_local_copy(self):
        source = "datum/geometry/src/step.rs"
        area = "verification/verus/geometry/area.json"
        link = "verification/rtdb/link/areas/geometry/controls.json"
        shell = f"{SHELLS}/geometry.json"
        files = {
            source: "fn stale() {}",
            area: {"required_functions": {"proof::current": source, "proof::stale": source},
                   "controls": {"wrong_target": {"mutate": [{"file": source, "find": "current", "replace": "other"}],
                                                 "expect": [{"file": source, "function": "proof::stale"}]}}},
            link: [{"name": name, "file": source, "find": name, "replace": "other"} for name in ("current", "stale")],
            shell: {"checks": [{"paths": [source], "require": {"old": "fn stale", "new": "fn current"}}]},
        }
        for file, value in files.items():
            self.write(file, value if isinstance(value, str) else json.dumps(value))
            self.addCleanup((self.root / file).unlink)
        estate = Repository(self.root)
        estate.rules = ("areas", "shells")
        with mock.patch.object(estate.owner("datum_sources"), "geometry", return_value={Path(source): b"fn current() {}"}):
            for pin in ("Cargo.toml", "Cargo.lock"):
                found = concerning(self.root, "HEAD", {pin}, scan(estate, workers=1, changed={pin}))
                self.assertCountEqual([(item.file, item.check) for item in found],
                                      [(area, "area"), (area, "control"), (link, "control"), (shell, "shell")])
                self.assertTrue(any("expects a failure in `proof::stale`" in item.message for item in found))
                self.assertTrue(any("stale: find matches 0 times" in item.message for item in found))
                self.assertTrue(any("missing old " in item.message for item in found))
            unrelated = concerning(self.root, "HEAD", {STEP}, scan(estate, workers=1, changed={STEP}))
            self.assertFalse(any(item.file in files for item in unrelated))
        with mock.patch.object(estate.owner("datum_sources"), "geometry", return_value={}):
            found = scan(estate, workers=1)
            self.assertEqual({item.message for item in found if item.file == link},
                             {f"{name}: {source} does not exist" for name in ("current", "stale")})

    def test_datum_markers_need_a_locked_declaration_and_a_reachable_import(self):
        estate = Repository(self.root)
        estate.rules = ()
        manifest, lakefile = estate.marker_pins["Datum"]
        revision = "a" * 40
        url = "https://github.com/bijectionhq/datum.git"
        marker = "rust/crates/demo/src/budget.rs"
        area = estate.link_file("budget")
        bridge = "verification/rtdb/RTDB/Core/Charge.lean"
        files = {
            manifest: json.dumps({"packages": [{"name": "datum", "url": url, "subDir": "verification/lean", "rev": revision}]}),
            lakefile: f'require datum from git "{url}" @\n  "{revision}" / "verification/lean"\n',
            marker: "// lean-link: budget = Datum.Budget.slots\nfn slots() {}\n"
                    "// lean-link: budget = Datum.Budget.stale\nfn stale() {}\n"
                    "// lean-link: budget = Datum.Other.hidden\nfn hidden() {}\n",
            area: "import RTDB.Core.Charge\n",
            bridge: "import Datum.Budget\n",
        }
        for file, text in files.items():
            self.write(file, text)
            self.addCleanup((self.root / file).unlink)
        sources = {
            Path("datum/verification/lean/Datum/Budget.lean"): b"namespace Datum.Budget\ndef slots := 1\n",
            Path("datum/verification/lean/Datum/Other.lean"): b"namespace Datum.Other\ndef hidden := 2\n",
        }
        with mock.patch.object(estate.owner("datum_sources"), "archive_sources", return_value=sources) as archive:
            for pin in (manifest, lakefile):
                found = concerning(self.root, "HEAD", {pin}, scan(estate, workers=1, changed={pin}))
                self.assertEqual([(item.file, item.line, item.check) for item in found], [(marker, 3, "marker"), (marker, 5, "marker")])
                self.assertIn("Lean declares no `Datum.Budget.stale`", found[0].message)
                self.assertIn("does not import", found[1].message)
                archive.assert_called_with(self.root, revision, "verification/lean")
            self.write(bridge, "import Std\n")
            found = concerning(self.root, "HEAD", {bridge}, scan(estate, workers=1, changed={bridge}))
            self.assertTrue(any(item.line == 1 and "Datum.Budget.slots" in item.message for item in found))
            self.write(lakefile, f"/- {files[lakefile]} -/\n" + files[lakefile].replace(revision, "b" * 40))
            found = scan(estate, workers=1, changed={lakefile})
            self.assertTrue(any(item.file == marker and "disagree on Datum" in item.message for item in found))

    def test_inventory_compares_rows_with_files(self):
        table = "verification/rtdb/inventory.tsv"
        self.write(f"{AREA}/gone.rs", "")
        self.addCleanup((self.root / AREA / "gone.rs").unlink)
        lean = [f"verification/rtdb/{name}.lean" for name in ("RTDB", "RTDB/System/Run", "RTDB/Between", "RTDB/Read")]
        own = [f"{AREA}/{name}" for name in ("area.json", "gone.rs", "proof.rs")]
        rows = [*map(row, (*lean, *own, f"{SHELLS}/alone.json", f"{SHELLS}/below.json")),
                *(row(path, "sample", "verus") for path in (*own, STEP))]
        self.write(table, FIELDS + "".join(rows))
        self.assertEqual(self.find("inventory"), [])
        self.write(table, FIELDS + "".join(rows[:-1]) + row("rust/old.rs", "sample", "verus"))
        found = {item.message: item for item in self.find("inventory")}
        self.assertEqual(set(found), {f"`{STEP}` (area sample) has no active row", "`rust/old.rs` (area sample) has an active row, but nothing reads it"})
        self.assertEqual(found["`rust/old.rs` (area sample) has an active row, but nothing reads it"].line, len(rows) + 1)
        self.assertTrue({STEP, f"{AREA}/proof.rs"} <= set(found[f"`{STEP}` (area sample) has no active row"].also))
        for broken, reason in ((rows[0], "duplicate"), ("a\tb\n", "invalid row"), (rows[0].replace("keep", "kept"), "invalid row")):
            self.write(table, FIELDS + rows[0] + broken)
            (item,) = self.find("inventory")
            self.assertEqual(item.line, 3)
            self.assertIn(reason, item.message)

    def test_an_area_that_mounts_a_missing_file_hides_no_other_finding(self):
        table = "verification/rtdb/inventory.tsv"
        self.write(table, FIELDS + row("rust/old.rs", "sample", "verus") + row("rust/old.rs"))
        found = {item.message: item for item in self.find("inventory")}
        mount = found[f"area sample mounts {AREA}/gone.rs, which does not exist"]
        self.assertEqual((mount.file, mount.line), (f"{AREA}/area.json", 1))
        self.assertTrue({f"{AREA}/gone.rs", f"{AREA}/proof.rs"} <= set(mount.also))
        self.assertIn("`rust/old.rs` (area -) has an active row, but nothing reads it", found)
        self.assertFalse(any("(area sample)" in message for message in found))

    def test_plan_rules_pair_each_rewrite_with_a_contract_and_a_law(self):
        table, rules = "verification/rtdb/plan_rules.tsv", "rust/crates/plan/src/rules.rs"
        area, lean = "verification/verus/shapes/area.json", "verification/rtdb/RTDB/Query/Plan.lean"
        files = [table, rules, area, lean]
        self.addCleanup(lambda: [(self.root / file).unlink(missing_ok=True) for file in files])
        find = lambda: sorted((item.file, item.line, item.message) for item in self.estate.plan_rules([rules, area]))
        self.write(rules, "impl Rewrite {\n    fn same() -> Self { Self }\n}\npub(crate) fn swap(query: &Q) -> Option<Rewrite> {\n    shapes::swap(query)\n}\n"
                   "fn merge(query: &Q) -> Option<Rewrite> { asked(query) }\nfn asked(query: &Q) -> Option<Q> { if !is_steady(query) { return None; } None }\nfn order(test: &T) -> usize { 0 }\n")
        self.write(area, json.dumps({"required_functions": {"proof::shapes::swap": "x.rs", "proof::shapes::merge": "x.rs"}}))
        self.write(lean, "inductive Rule where\n  | swapped (q : Q) : Rule q\ntheorem merged : True := trivial\n")
        self.assertEqual([item[:2] for item in find()], [(rules, 4), (rules, 7)])
        head = "rule\tcontract\tlaw\tvolatile\n"
        self.write(table, head + "swap\tshapes::swap\tPlan.Rule.swapped\tstays\nmerge\topen\tPlan.merged\tis_steady\n")
        self.assertEqual(find(), [])
        self.write(table, head + "swap\tshapes::gone\tPlan.Rule.swapped Plan.gone\tstays\nmerge\tshapes::merge\tPlan.merged\tstays\norder\topen\tPlan.merged\tstays\n")
        self.assertEqual([item[1:] for item in find()], [(2, "no area requires `shapes::gone`"), (2, "there is no law `Plan.gone`"),
                                                        (3, "`merge` does not call `shapes::merge`"), (4, "`order` is no rule")])
        self.write(table, head + "swap\tshapes::swap\tPlan.Rule.swapped\tis_steady\n")
        self.assertEqual(find(), [(rules, 7, f"`merge` has no row in {table}"), (table, 2, "`swap` does not ask `is_steady`")])



class Fold(unittest.TestCase):
    """The rule on the fold encoder, in a repository of its own whose first commit is pushed."""

    STEP = f"{FOLD[0]}/step.rs"
    CODE = 'fn step(x: u8) -> u8 { name("a // b"); x + 1 }\n'

    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.root = Path(folder.name).resolve()
        self.git("init", "-q")
        self.write(self.STEP, self.CODE)
        self.write(ENCODER, "pub const FOLD_ENCODER: u64 = 14;\n")
        self.commit("first")
        self.git("update-ref", "refs/remotes/origin/main", "HEAD")

    def git(self, *arguments):
        subprocess.run(["git", "-c", "user.name=t", "-c", "user.email=t@example.invalid", *arguments], cwd=self.root, check=True)

    def write(self, file, text):
        (self.root / file).parent.mkdir(parents=True, exist_ok=True)
        (self.root / file).write_text(text, encoding="utf-8")

    def commit(self, message):
        self.git("add", "-A")
        self.git("commit", "-q", "-m", message)

    def found(self):
        return [item.file for item in Repository(self.root).fold([])]

    def test_a_change_of_the_fold_is_told_before_and_after_its_commit(self):
        self.write(self.STEP, self.CODE.replace("+ 1", "+ 2"))
        self.assertEqual(self.found(), [self.STEP])
        self.commit("step\n\nFold: unchanged,")
        self.assertEqual(self.found(), [self.STEP], "a line without a reason says nothing")
        self.git("commit", "-q", "--amend", "-m", "step\n\nFold: unchanged, no log holds this step")
        self.assertEqual(self.found(), [])

    def test_a_new_file_and_a_changed_string_do_not_escape(self):
        new = f"{FOLD[-1]}/deep/new.rs"
        self.write(new, "fn new() {}\n")
        self.write(self.STEP, self.CODE.replace("a // b", "a // c"))
        self.assertEqual(self.found(), [self.STEP, new])
        self.commit("new")
        self.assertEqual(sorted(self.found()), [self.STEP, new])

    def test_a_higher_encoder_covers_what_is_not_pushed_and_a_lower_one_nothing(self):
        self.write(self.STEP, "")
        self.write(ENCODER, "pub const FOLD_ENCODER: u64 = 13;\n")
        self.assertIn(self.STEP, self.found())
        self.commit("down")
        self.write(ENCODER, "pub const FOLD_ENCODER: u64 = 14;\n")
        self.commit("up")
        self.write(ENCODER, "pub const FOLD_ENCODER: u64 = 15;\n")
        self.commit("higher")
        self.assertEqual(self.found(), [])

    def test_comments_contracts_and_tests_are_no_change(self):
        self.write(self.STEP, "// Why.\n#[cfg(verus_keep_ghost)]\nverus! { spec fn s() {} }\n"
                   "#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out > x))]\n" + self.CODE
                   + "#[cfg(all(test, not(verus_keep_ghost)))]\nmod tests { fn t() {} }\n")
        self.write(f"{FOLD[0]}/tests.rs", "fn t() {}\n")
        self.assertEqual(self.found(), [])


if __name__ == "__main__":
    unittest.main()
