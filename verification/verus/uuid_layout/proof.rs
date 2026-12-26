#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/effects/src/entropy/layout.rs"]
mod layout;

use vstd::prelude::*;

verus! {

fn stamps_only_the_reserved_bits(draw: [u8; 16]) {
    let output = layout::uuid_v4(draw);
    let version = draw[6];
    let variant = draw[8];
    assert(((version & 0x0fu8) | 0x40u8) >> 4u8 == 4u8) by (bit_vector);
    assert(((variant & 0x3fu8) | 0x80u8) >> 6u8 == 2u8) by (bit_vector);
    assert(((version & 0x0fu8) | 0x40u8) & 15u8 == version & 15u8) by (bit_vector);
    assert(((variant & 0x3fu8) | 0x80u8) & 63u8 == variant & 63u8) by (bit_vector);
    assert(output@[6] >> 4u8 == 4u8 && output@[8] >> 6u8 == 2u8);
    assert(output@[6] & 15u8 == version & 15u8 && output@[8] & 63u8 == variant & 63u8);
    assert forall|i: int| 0 <= i < 16 && i != 6 && i != 8 implies #[trigger] output@[i] == draw@[i] by {}
}

}

fn main() {}
