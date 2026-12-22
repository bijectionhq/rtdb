"""Cases for the readers of RTDB's proof index. Bijection's test_proof_index.py covers index_regions.py."""

import json
from pathlib import Path
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parent))

from index_regions import IndexFault
import proof_index

SPEC = """guarantee ExactCut {
    -- Words.
    -- premises: StoredObject.ReadableUntilRetired, StablePrincipal; Host reads also ClockInterval.RateBounded.
    -- class: safety.
    body
}

guarantee BoundedResources {
    -- premises: none; availability enters only ServiceProgress.
    -- class: safety.
}
"""


class ProofIndexTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.write(proof_index.SPEC, SPEC)

    def write(self, path, text):
        file = self.root / path
        file.parent.mkdir(parents=True, exist_ok=True)
        file.write_text(text if isinstance(text, str) else json.dumps(text), encoding="utf-8")

    def test_premises(self):
        self.assertEqual(proof_index.guarantee_premises(self.root)[2:], [
            "| `ExactCut` | `StoredObject.ReadableUntilRetired`, `StablePrincipal`; Host reads also "
            "`ClockInterval.RateBounded` | safety |",
            "| `BoundedResources` | none; availability enters only `ServiceProgress` | safety |",
        ])

    def test_a_guarantee_states_its_premises_once(self):
        for text in (SPEC.replace("    -- class: safety.\n    body\n", ""),
                     SPEC.replace("    -- Words.\n", "    -- premises: none.\n")):
            self.write(proof_index.SPEC, text)
            with self.assertRaisesRegex(IndexFault, "ExactCut has [02]"):
                proof_index.guarantees(self.root)

    def test_guarantee_rows(self):
        table = "| Guarantee | Owning specs |\n| --- | --- |\n| `ExactCut` | read |\n"
        self.write(proof_index.TRACE, table + "| `BoundedResources` | sql |\n")
        self.assertEqual(list(proof_index.guarantee_rows(self.root)), [])
        self.write(proof_index.TRACE, table + "| `ExactCut` | log |\n| `Gone` | log |\n")
        self.assertEqual([problem.split(": ")[1] for problem in proof_index.guarantee_rows(self.root)], [
            "ExactCut has more than one row", "no row for guarantee BoundedResources",
            "Gone is no guarantee of spec/rtdb.allium",
        ])

    def test_areas(self):
        self.write("verification/verus/fold/area.json", {
            "required_functions": {"a::b": "rust/crates/log/src/ends.rs", "laws::c": "verification/verus/fold/laws.rs"},
            "controls": {"x": {}},
        })
        self.write("verification/rtdb/dependencies/packet/area.json", {"required_functions": {}, "controls": {}})
        self.assertEqual(proof_index.verus_areas(self.root)[2:], [
            "| [`packet`](dependencies/packet/area.json) | 0 | 0 | - |",
            "| [`fold`](../verus/fold/area.json) | 2 | 1 | `rust/crates/log/src/ends.rs` |",
        ])

    def test_shells(self):
        self.write("verification/rtdb/shells/gate.json", {"checks": [
            {"paths": ["rust/crates/log/src/a.rs", "rust/crates/*/src/**/*.rs"], "require": {"one": "x", "two": "y"}},
            {"paths": ["aws/terraform/cell/main.tf"], "forbid": {"three": "z"}, "cargo_aws_https": True, "note": "n"},
        ]})
        self.assertEqual(proof_index.live_shells(self.root)[2:], [
            "| [`gate`](shells/gate.json) | 2 | 1 | `cargo_aws_https` | `aws/terraform`, `log`, every crate |"])


if __name__ == "__main__":
    unittest.main()
