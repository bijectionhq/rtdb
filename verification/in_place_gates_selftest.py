"""Files with contracts that each lack one line, beside their completed twins. It starts no tool."""

import json
from pathlib import Path
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parent))
import in_place_gates as gates  # noqa: E402

CRATE = "crates/small"
LIB = f"{CRATE}/src/lib.rs"
RULE = f"{CRATE}/src/rule.rs"
STEP = f"{CRATE}/src/rule/step.rs"
TYPE = f'#[cfg_attr({gates.CARGO}, vstd::prelude::verus_verify)]'
WHOLE = f"""
#[cfg_attr({gates.OPEN}, derive(Debug, PartialEq))]
{TYPE}
pub struct Room(u8);

impl Room {{
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (n < 8)))]
    pub fn small(n: u8) -> bool {{ n < 8 }}

    pub fn other() {{}}
}}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {{
    #[derive(Debug)]
    struct Local;
}}
"""


class Gates(unittest.TestCase):
    def setUp(self):
        scratch = tempfile.TemporaryDirectory()
        self.addCleanup(scratch.cleanup)
        self.root = Path(scratch.name)
        self.entry = {"required": {"small::rule::Room::small": RULE}}
        self.write(LIB, f"{gates.MODULE}\npub mod rule;\n")
        self.write(RULE, WHOLE)

    def write(self, file, text):
        (self.root / file).parent.mkdir(parents=True, exist_ok=True)
        (self.root / file).write_text(text)

    def gaps(self):
        return gates.gaps(self.root, CRATE, "small", self.entry)

    def completed(self):
        self.write(gates.REGISTRY, json.dumps({"crates": {CRATE: self.entry}}))
        rest = gates.write(self.root, CRATE, self.gaps())
        self.entry = json.loads((self.root / gates.REGISTRY).read_text())["crates"][CRATE]
        self.assertEqual(self.gaps(), rest)
        return rest

    def test_a_complete_file_lacks_nothing(self):
        self.assertEqual(self.gaps(), [])

    def test_path_on_mod_rs_names_its_descendants(self):
        self.write(LIB, f'#[path = "physical/mod.rs"]\n{gates.MODULE}\npub mod logical;\n')
        self.write(f"{CRATE}/src/physical/mod.rs", "mod nested;\n")
        self.write(f"{CRATE}/src/physical/nested.rs", "mod step;\n")
        step = f"{CRATE}/src/physical/nested/step.rs"
        self.write(step, WHOLE.replace("Room", "Seat"))
        self.write(RULE, "")
        self.entry["required"] = {}
        (gap,) = self.gaps()
        self.assertEqual(gap.name, "small::logical::nested::step::Seat::small")
        self.assertEqual(self.completed(), [])
        self.assertEqual(self.entry["required"], {gap.name: step})

    def test_each_missing_line_is_named_and_written(self):
        self.write(LIB, "pub mod rule;\n")
        self.write(RULE, WHOLE.replace(f"{TYPE}\n", "").replace(gates.OPEN, "not(verus_keep_ghost)"))
        self.entry["required"] = {}
        self.assertEqual([str(gap) for gap in self.gaps()], [
            f"{LIB}:1: add above: {gates.MODULE}",
            f"{RULE}:2: write: #[cfg_attr({gates.OPEN}, derive(Debug, PartialEq))]",
            f"{RULE}:3: add above: {TYPE}",
            f'{gates.REGISTRY}: add "small::rule::Room::small": "{RULE}"'])
        self.assertEqual(self.completed(), [])
        self.assertEqual((self.root / RULE).read_text(), WHOLE)
        self.assertEqual((self.root / LIB).read_text(), f"{gates.MODULE}\npub mod rule;\n")

    def test_the_derives_of_serde_are_told(self):
        bare = WHOLE.replace("PartialEq", "serde::Serialize")
        self.write(RULE, bare)
        (gap,) = self.gaps()
        self.assertIn("external_derive(Serialize)", gap.text)
        self.write(RULE, bare.replace(f"{TYPE}\n", ""))
        self.assertEqual(self.completed(), [])

    def test_primitive_impls_require_separate_solver_evidence(self):
        self.write(RULE, "".join(f"""
impl Field for {ty} {{
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self))]
    fn read(self) -> Self {{ self }}
}}
""" for ty in ("u32", "u64")))
        self.entry = {"impl_owners": {RULE: {"u32::read": "impl&%0", "u64::read": "impl&%1"}},
                      "required": {"small::rule::impl&%0::read": RULE}}
        (missing,) = self.gaps()
        self.assertEqual(missing.name, "small::rule::impl&%1::read")
        self.assertEqual(self.completed(), [])

        bindings = self.entry["impl_owners"][RULE]
        bindings["u64::read"] = "impl&%0"
        with self.assertRaisesRegex(ValueError, "duplicate solver name"):
            self.gaps()
        bindings["u64::read"] = "impl&%1"
        bindings["bool::read"] = "impl&%2"
        with self.assertRaisesRegex(ValueError, "invalid impl binding"):
            self.gaps()

    def test_inline_modules_distinguish_free_functions_with_the_same_name(self):
        step = "#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out))] fn step() -> bool { true }"
        self.write(RULE, f"{step}\nmod outer {{ pub mod inner {{ {step} }} }}\n")
        self.entry["required"] = {"small::rule::step": RULE}
        (gap,) = self.gaps()
        self.assertEqual((gap.name, gap.text), ("small::rule::outer::inner::step", RULE))
        self.assertEqual(self.completed(), [])

    def test_a_method_stands_under_the_module_of_its_type(self):
        self.write(RULE, WHOLE + f"{gates.MODULE}\nmod step;\n")
        self.write(STEP, "impl Room {\n    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out))]\n    fn yes() -> bool { true }\n}\n")
        (gap,) = self.gaps()
        self.assertEqual((gap.name, gap.text), ("small::rule::Room::yes", STEP))

    def test_of_two_types_of_one_name_the_one_beside_the_method_is_meant(self):
        beside, above = f"{CRATE}/src/rule/room.rs", f"{CRATE}/src/other.rs"
        self.write(STEP, WHOLE.replace(f"{TYPE}\npub struct Room(u8);", "use super::room::Room;"))
        self.write(RULE, "mod room;\nmod step;\n")
        self.write(LIB, f"{gates.MODULE}\npub mod rule;\nmod other;\n")
        for file in (beside, above):
            self.write(file, f"{TYPE}\npub struct Room(u8);\n")
        self.entry = {"required": {"small::rule::room::Room::small": STEP}}
        self.assertEqual(self.gaps(), [])
        self.write(f"{CRATE}/src/rule/hall.rs", f"{TYPE}\npub struct Room(u8);\n")
        self.assertIn("several files or none define Room", str(self.gaps()[0]))

    def test_a_module_below_one_that_opted_in_needs_no_line(self):
        self.write(RULE, WHOLE + "mod step;\n")
        self.write(STEP, "#[derive(Debug)]\nstruct Bare;\n")
        (gap,) = self.gaps()
        self.assertEqual((gap.file, gap.line), (STEP, 2))

    def test_an_item_that_cargo_verus_misses_is_named_unless_it_is_counted(self):
        self.write(RULE, WHOLE + "#[cfg(not(verus_keep_ghost))]\nfn hidden() {}\n")
        (gap,) = self.gaps()
        self.assertFalse(gap.written)
        self.assertEqual(self.completed(), [gap])
        self.entry["left_out"] = {RULE: 1}
        self.assertEqual(self.gaps(), [])

    def test_the_exceptions_of_the_registry_hold(self):
        self.write(LIB, "pub mod rule;\n")
        self.write(RULE, WHOLE.replace(f"{TYPE}\n", ""))
        self.entry["in_part"] = [RULE]
        self.assertEqual(self.gaps(), [])
        self.entry = {"areas_only": [RULE]}
        self.assertEqual(self.gaps(), [])

    def test_what_an_area_requires_is_registered(self):
        self.write("verification/verus/rule/area.json", json.dumps({"required_functions": {"proof::rule::a_law": RULE}}))
        (gap,) = self.gaps()
        self.assertEqual(gap.name, "small::rule::a_law")


if __name__ == "__main__":
    unittest.main()
