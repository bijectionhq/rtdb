"""Cases of what the scaffolder writes in RTDB. `python3 -B verification/test_scaffold_estate.py` runs them; they compile nothing.

`scaffold_selftest.py` has the cases of the shared part.
"""

import csv
import json
from pathlib import Path
import re
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parent))
import scaffold_link as scaffold
import scaffold_estate as estate
import check_inventory
import check_verus_bindings
import registry

ROW = "\t".join
# The paths are joined from segments so that they are not read as references into this repository.
CRATE = "/".join(("rust", "crates", "demo", "src"))
STEP, SECOND = f"{CRATE}/pick_step.rs", f"{CRATE}/other_step.rs"
VERUS, LINK = "/".join(('verification', 'verus', 'pick')), "/".join(('verification', 'rtdb', 'link', 'areas', 'pick'))
LEAN = "/".join(('verification', 'rtdb', 'RTDB', 'Writer', 'Pick.lean'))

MODULE = '''//! What a pick decides.

/// What becomes of it.
#[derive(Clone, Copy)]
pub enum Pick { Take, Leave { until: u64 } }

pub struct Facts {
    pub at: u64,
    pub picks: Vec<Pick>,
}

/// Whether the pick is late.
pub fn late(facts: &Facts, now: u64) -> bool {
    now >= facts.at
}

impl Facts {
    /// Whether the facts cover `place`.
    pub fn covers(&self, place: u64) -> bool {
        place <= self.at
    }

    pub fn advance(&mut self) { self.at = 0; }
}
'''
OTHER = '''//! Another decision, with its contract.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub enum Side { Left, Right }

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn above_spec(a: u64, b: u64) -> bool { a > b }

/// The side of a place.
pub open spec fn side_spec(a: u64, b: u64) -> Option<Side> {
    if a < b { Some(Side::Left) } else { None }
}

pub open spec fn odd_spec(a: &'static str) -> bool { a == a }

} // verus!

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == side_spec(a, b)))]
pub fn side(a: u64, b: u64) -> Option<Side> {
    if a < b { Some(Side::Left) } else { None }
}
'''


class Tree(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name).resolve()
        lean = "verification/rtdb/RTDB/Writer/Base.lean"
        self.files({
            STEP: MODULE,
            SECOND: OTHER,
            f"{CRATE}/lib.rs": "mod pick_step;\nfn run() { pick_step::late(facts, 1); }\n",
            f"{CRATE}/tests.rs": "fn t() { pick_step::late(facts, 1); }\n",
            f"{CRATE}/base.rs": "// lean-link: base = RTDB.Writer.Base.held\npub open spec fn held(a: u64) -> bool { a > 0 }\n",
            lean: "namespace RTDB.Writer.Base\n\ndef held (a : Nat) : Prop := 0 < a\n\nend RTDB.Writer.Base\n",
            "verification/rtdb/RTDB.lean": "import RTDB.Writer.Base\nimport RTDB.Log.Port\n",
            "verification/rtdb/link/specs.json": "{}\n",
            "verification/rtdb/link/areas/base/Equivalences.lean": "import RTDB.Link.Generated\n",
            "verification/rtdb/link/inventory.md":
                "# Links\n\n| Verus area | Lean reference and spec surface | Emitter | Foreign |\n| --- | --- | --- | --- |\n"
                "| `base` | `Writer.Base.held` | - | - |\n\nMore text.\n",
            "verification/rtdb/inventory.tsv": "\n".join((
                ROW(check_inventory.FIELDS),
                ROW((lean, "-", "lean", "keep", "r-w6-tenure", "RTDB.Writer.Base (held)", "design", "active")),
                ROW((f"{CRATE}/base.rs", "base", "verus", "keep", "r-w2-fold", "The base (base)", "design", "active")),
                ROW(("verification/verus/base/proof.rs", "-", "verus", "keep", "r-w2-fold", "The base (base)", "design", "active")),
                ROW(("spec/last", "-", "verus", "keep", "r-w1-core", "The last", "design", "active")))) + "\n",
        })

    def files(self, texts):
        for name, text in texts.items():
            path = self.root / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(text, encoding="utf-8")

    def text(self, name):
        return (self.root / name).read_text(encoding="utf-8")

    def scaffold(self, *arguments):
        options = scaffold.parser().parse_args(["--root", str(self.root), *arguments])
        changes = scaffold.plan(self.root, options)
        changes.write()
        return changes

    def pick(self):
        return self.scaffold("--file", STEP, "--area", "pick")

    def inventory(self):
        return list(csv.DictReader(self.text("verification/rtdb/inventory.tsv").splitlines(), delimiter="\t"))

    def assert_complete(self, area):
        """The rows are those that check_inventory.py asks for, and the bindings resolve."""
        rows = [(row["path"], row["area"]) for row in self.inventory()]
        self.assertEqual(len(rows), len(set(rows)))
        directory = f"verification/verus/{area}"
        manifest = json.loads(self.text(f"{directory}/area.json"))
        changes = scaffold.Changes(self.root)
        wanted = {(path, area) for path in (*estate.captured(changes, area), *manifest["caller_sources"], f"{directory}/area.json")}
        wanted |= {(path.relative_to(self.root).as_posix(), "-") for path in (self.root / directory).iterdir()}
        self.assertEqual(set(), wanted - set(rows))
        self.assertEqual([], check_verus_bindings.check(self.root))


class NewArea(Tree):
    def test_the_contract_seeds_stay_behind_the_ghost_cfg(self):
        changes = self.pick()
        text = self.text(STEP)
        self.assertIn("#![allow(unexpected_cfgs)]\n\n#[cfg(verus_keep_ghost)]\nuse vstd::prelude::*;\n\n/// What becomes", text)
        self.assertIn("#[cfg(verus_keep_ghost)]\nverus! {\n\n/// TODO: what `late` answers.\n// lean-link: pick = RTDB.Writer.Pick.late\n"
                      "pub open spec fn late_spec(facts: Facts, now: u64) -> bool {\n    arbitrary()\n}\n", text)
        self.assertIn("} // verus!\n\n/// Whether the pick is late.\n#[cfg_attr(verus_keep_ghost, verus_spec(out =>\n"
                      "    ensures out == late_spec(*facts, now),\n))]\npub fn late", text)
        self.assertIn("#[cfg_attr(verus_keep_ghost, verus_verify)]\nimpl Facts {\n    /// Whether", text)
        self.assertIn("        ensures out == self.covers_spec(place),\n", text)
        self.assertTrue(any("`Facts::advance` has no contract" in note for note in changes.notes), changes.notes)
        # Without what it added, the file is the one that was there.
        ghost = re.sub(r"#\[cfg\(verus_keep_ghost\)\]\n(?:verus! \{.*?\n\} // verus!|use [^\n]*)\n\n", "", text, flags=re.S)
        ghost = re.sub(r"[ ]*#\[cfg_attr\(verus_keep_ghost, (?:verus_verify\)\]|verus_spec\(.*?\n[ ]*\)\)\])\n", "", ghost, flags=re.S)
        ghost = re.sub(r"// lean-link:.*\n", "", ghost).replace("#![allow(unexpected_cfgs)]\n\n", "")
        self.assertEqual(MODULE, ghost)

    def test_the_link_is_registered_and_open(self):
        self.pick()
        specs = registry.load_specs(self.root)
        self.assertEqual({STEP: {"late_spec": "RTDB.Writer.Pick.late"}, "types": {STEP: ["Pick", "Facts"]}}, specs["pick"])
        lean = self.text(LEAN)
        self.assertLess(lean.index("inductive Pick where"), lean.index("structure Facts where"))
        self.assertIn("def late (facts : Facts) (now : Nat) : Prop :=\n  sorry\n", lean)
        proofs = self.text(f"{LINK}/Equivalences.lean")
        self.assertTrue(proofs.startswith("import RTDB.Link.Generated\nimport RTDB.Writer.Pick\n"))
        self.assertIn("def pickOf : Pick → RTDB.Writer.Pick.Pick\n  | .Take => .take\n  | .Leave until => .leave until\n", proofs)
        self.assertIn("  | ⟨«at», picks⟩ => ⟨«at», (picks.map pickOf)⟩\n", proofs)
        self.assertIn("    late_spec facts now ↔ RTDB.Writer.Pick.late (factsOf facts) now := by\n  sorry\n", proofs)
        self.assertEqual("import RTDB.Writer.Base\nimport RTDB.Writer.Pick\nimport RTDB.Log.Port\n", self.text("verification/rtdb/RTDB.lean"))
        self.assertIn("| `base` | `Writer.Base.held` | - | - |\n| `pick` | `Writer.Pick.late` over `demo/src/pick_step.rs` | TODO",
                      self.text("verification/rtdb/link/inventory.md"))

    def test_the_generator_refuses_a_seed(self):
        self.pick()
        specs = {"pick": registry.load_specs(self.root)["pick"]}
        with self.assertRaisesRegex(ValueError, "arbitrary"):
            estate.link_runner().generate(specs, {STEP: self.text(STEP)})

    def test_the_verus_area_is_whole(self):
        self.pick()
        self.assert_complete("pick")
        manifest = json.loads(self.text(f"{VERUS}/area.json"))
        self.assertEqual([f"{CRATE}/lib.rs"], manifest["caller_sources"])
        self.assertEqual(["proof::pick_step::late", "proof::pick_step::Facts::covers", "proof::laws::todo_law"],
                         list(manifest["required_functions"]))
        self.assertEqual(("now >= facts.at", "now > facts.at"), tuple(
            manifest["controls"]["todo_late"]["mutate"][0][side] for side in ("find", "replace")))
        self.assertIn(f'#[path = "../../../{STEP}"]\nmod pick_step;\n\nmod laws;\n', self.text(f"{VERUS}/proof.rs"))
        self.assertIn("ensures arbitrary::<bool>(),", self.text(f"{VERUS}/laws.rs"))

    def test_the_rows_stand_below_the_last_area_of_the_crate(self):
        self.pick()
        rows = self.inventory()
        self.assertEqual((LEAN, "-", "lean", "r-w6-tenure"), tuple(rows[1][name] for name in ("path", "area", "tool", "owner")))
        self.assertIn("RTDB.Writer.Pick (Pick, Facts, late) [", rows[1]["target"])
        self.assertEqual((STEP, "pick", "r-w2-fold"), tuple(rows[4][name] for name in ("path", "area", "owner")))
        self.assertEqual("spec/last", rows[-1]["path"])

    def test_a_second_run_changes_nothing(self):
        self.pick()
        self.assertEqual([], self.pick().changed())

    def test_a_written_specification_gets_its_control(self):
        self.pick()
        self.files({STEP: self.text(STEP).replace("now: u64) -> bool {\n    arbitrary()", "now: u64) -> bool {\n    facts.at <= now", 1)})
        self.assertEqual([f"{LINK}/controls.json"], self.pick().changed())
        control, = json.loads(self.text(f"{LINK}/controls.json"))
        self.assertEqual(("facts.at <= now", "facts.at < now", "link_late_spec"), tuple(control[name] for name in ("find", "replace", "theorem")))
        estate.link_runner().generate({"pick": registry.load_specs(self.root)["pick"]}, {STEP: self.text(STEP)})


class ExistingArea(Tree):
    def setUp(self):
        super().setUp()
        self.pick()

    def second(self):
        return self.scaffold("--file", SECOND, "--area", "pick", "--lean", "RTDB.Writer.Pick")

    def test_a_module_joins_the_area(self):
        changes = self.second()
        self.assert_complete("pick")
        self.assertIn(f'mod pick_step;\n#[path = "../../../{SECOND}"]\nmod other_step;\n\nmod laws;\n', self.text(f"{VERUS}/proof.rs"))
        self.assertIn("proof::other_step::side", json.loads(self.text(f"{VERUS}/area.json"))["required_functions"])
        specs = registry.load_specs(self.root)["pick"]
        self.assertEqual({"above_spec": "RTDB.Writer.Pick.above", "side_spec": "RTDB.Writer.Pick.side"}, specs[SECOND])
        self.assertTrue(any(note.startswith("`odd_spec` has no link: the generator says") for note in changes.notes), changes.notes)
        lean, proofs = self.text(LEAN), self.text(f"{LINK}/Equivalences.lean")
        self.assertEqual(1, lean.count("namespace RTDB.Writer.Pick"))
        self.assertIn("def side (a : Nat) (b : Nat) : Option Side :=\n  sorry\n\nend RTDB.Writer.Pick\n", lean)
        self.assertIn("    (side_spec a b).map sideOf = RTDB.Writer.Pick.side a b := by\n", proofs)
        self.assertTrue(proofs.endswith("#print axioms link_late_spec\n#print axioms link_above_spec\n#print axioms link_side_spec\n"
                                        "\nend RTDB.Link.pick\n"), proofs[-300:])
        self.assertEqual(1, self.text("verification/rtdb/link/inventory.md").count("| `pick` |"))
        self.assertEqual([], self.second().changed())

    def test_a_named_carrier_is_not_mirrored(self):
        self.scaffold("--file", SECOND, "--area", "pick", "--lean", "RTDB.Writer.Pick", "--carrier", "Side=RTDB.Writer.Base.Half")
        self.assertNotIn("inductive Side", self.text(LEAN))
        self.assertIn("def sideOf : Side → RTDB.Writer.Base.Half\n", self.text(f"{LINK}/Equivalences.lean"))

    def test_an_area_that_selects_modules_selects_the_new_one(self):
        path = f"{VERUS}/area.json"
        self.files({path: self.text(path).replace('"--no-external-by-default"', '"--no-external-by-default",\n    "--verify-module",\n    "laws"')})
        self.second()
        self.assertEqual(["--no-external-by-default", "--verify-module", "laws", "--verify-module", "other_step"],
                         json.loads(self.text(path))["flags"])


class Refusals(Tree):
    def refuse(self, reason, *arguments):
        with self.assertRaisesRegex(scaffold.ScaffoldError, reason):
            self.scaffold(*arguments)

    def test_requests_that_cannot_be_right(self):
        self.files({"verification/rtdb/dependencies/cut/area.json": "{}", "verification/tool.rs": MODULE,
                    f"{CRATE}/plain.rs": "fn hidden(a: u64) -> u64 { a }\n"})
        self.files({SECOND: OTHER.replace("pub open spec fn above", "// lean-link: gone\npub open spec fn above")})
        self.refuse("no Link area", "--file", STEP, "--area", "pick")
        self.files({SECOND: OTHER})
        self.refuse("pinned Logkeeper", "--file", STEP, "--area", "cut")
        self.refuse("not the source of a crate", "--file", "verification/tool.rs", "--area", "pick")
        self.refuse("no function with a contract", "--file", f"{CRATE}/plain.rs", "--area", "pick")
        self.refuse("expected RTDB", "--file", STEP, "--area", "pick", "--lean", "Laws.Pick")
        self.refuse("expected a type of the file", "--file", STEP, "--area", "pick", "--carrier", "Foreign=RTDB.X")
        self.files({LEAN: "namespace RTDB.Writer\n\nend RTDB.Writer\n"})
        self.refuse("has no section", "--file", STEP, "--area", "pick")
        self.assertEqual(MODULE, self.text(STEP))


class Repository(unittest.TestCase):
    """One plan over the files of this repository, which writes nothing."""

    MODULE = "rust/crates/writer/src/pipeline/log_pressure/relief_step.rs"

    def test_a_new_area_over_a_shipped_module(self):
        options = scaffold.parser().parse_args(["--file", self.MODULE, "--area", "scaffold_probe"])
        changes = scaffold.plan(estate.ROOT, options)
        created = {path for path in changes.changed() if changes.before[path] is None}
        self.assertEqual({f"verification/verus/scaffold_probe/{name}" for name in ("area.json", "proof.rs", "laws.rs")}, created)
        with tempfile.TemporaryDirectory() as directory:
            table = Path(directory, "inventory.tsv")
            table.write_text(changes.after[estate.INVENTORY], encoding="utf-8")
            here, check_inventory.HERE = check_inventory.HERE, Path(directory)
            try:
                rows = check_inventory.inventory()
            finally:
                check_inventory.HERE = here
        self.assertIn((self.MODULE, "scaffold_probe"), rows)
        for path in created:
            self.assertIn((path, "-"), rows)
        manifest = json.loads(changes.after["verification/verus/scaffold_probe/area.json"])
        real = json.loads((estate.ROOT / "verification/verus/log_relief/area.json").read_text(encoding="utf-8"))
        self.assertEqual(set(real), set(manifest))
        self.assertTrue({name for name in real["required_functions"] if "::laws::" not in name} <= set(manifest["required_functions"]))

    def test_the_markers_of_a_plan_are_read_by_the_registry(self):
        text = (estate.ROOT / self.MODULE).read_text(encoding="utf-8")
        want = list(registry.file_registrations(self.MODULE, text))
        plain = re.sub(r"^// lean-link:.*\n", "", text, flags=re.M)
        options = scaffold.parser().parse_args(["--file", self.MODULE, "--area", "log_relief", "--lean", "RTDB.Writer.LogRelief"])
        changes = scaffold.Changes(estate.ROOT)
        changes.before[self.MODULE] = plain
        estate.plan(scaffold.Target(self.MODULE, "log_relief", scaffold.read_rust(plain), options), changes)
        found = list(registry.file_registrations(self.MODULE, changes.after[self.MODULE]))
        self.assertEqual([entry[1:4] for entry in want], [entry[1:4] for entry in found])
        self.assertNotIn("def pressed", changes.after.get("verification/rtdb/RTDB/Writer/LogRelief.lean", "").split("namespace", 1)[0])


if __name__ == "__main__":
    unittest.main()
