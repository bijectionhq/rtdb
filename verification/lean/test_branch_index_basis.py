"""Exercise the Basis source anchor used by the retained BranchIndex projections."""

import unittest

import branch_index_store_put_delete as point
import branch_index_table_generation as generation


LEGACY = '''#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct Basis {
    incarnation: [u8; 16],
    position: u64,
}

impl Basis {
    pub fn position(self) -> u64 { self.position }
}
'''
REEXPORT = 'pub use crate::kernel::{LabelScope, WireBasis as Basis};\n'
MOVED = (LEGACY.replace('pub struct Basis', '#[serde(rename = "Basis")]\npub struct WireBasis')
         .replace('impl Basis', 'impl WireBasis')
         .replace('{ self.position }', '{\n        self.position\n    }'))


class BranchIndexBasisTests(unittest.TestCase):
    def test_move_preserves_both_projections_and_controls(self):
        for projection in (point, generation):
            inputs = {path: (projection.ROOT / path).read_text() for path in projection.INPUTS}
            variants = {'baseline': inputs}
            for name, (path, old, new, _) in projection.CONTROLS.items():
                self.assertEqual(inputs[path].count(old), 1)
                variants[name] = {**inputs, path: inputs[path].replace(old, new)}

            for name, inputs in variants.items():
                with self.subTest(projection=projection.__name__, variant=name):
                    before = {**inputs, point.BASIS: LEGACY}
                    after = {**inputs, point.BASIS: REEXPORT, point.KERNEL_BASIS: MOVED}
                    self.assertEqual(projection.lower(before), projection.lower(after))

    def test_wrong_reexport_is_rejected(self):
        with self.assertRaisesRegex(ValueError, 'must re-export kernel::WireBasis'):
            point.require_wire_basis({point.BASIS: REEXPORT.replace('WireBasis as Basis', 'Basis'),
                                      point.KERNEL_BASIS: MOVED})

    def test_changed_order_or_position_is_rejected(self):
        changes = (
            ('PartialOrd, Ord, ', ''),
            ('    incarnation: [u8; 16],\n    position: u64,', '    position: u64,\n    incarnation: [u8; 16],'),
            ('self.position', '0'),
        )
        for name, source in ((point.BASIS, LEGACY), (point.KERNEL_BASIS, MOVED)):
            for old, new in changes:
                with self.subTest(path=name, fragment=old), self.assertRaises(ValueError):
                    point.require_wire_basis({point.BASIS: REEXPORT, name: source.replace(old, new)})
