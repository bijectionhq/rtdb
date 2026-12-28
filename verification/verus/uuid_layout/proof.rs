#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/effects/src/entropy/layout.rs"]
mod layout;
#[path = "../../../rust/crates/storage-encoding/src/coord/coord_step.rs"]
mod coord_step;
#[path = "../../../rust/crates/storage-encoding/src/object_step.rs"]
mod object_step;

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
    let space = coord_step::producer_name(output);
    let recovered = object_step::producer_allocation(&space);
    assert forall|i: int| 0 <= i < 16 implies #[trigger] space@[i] == 0 by {
        assert(space@[i] == coord_step::unnamed()[i]);
    }
    assert(space@.subrange(16, 32) =~= output@);
    assert(recovered is Some && recovered->Some_0@ == output@);
}

/// No other namespace or allocation can publish an object under the recovered name.
fn published_names_reconstruct_the_space(space: [u8; 32]) {
    if let Some(allocation) = object_step::producer_allocation(&space) {
        let reconstructed = coord_step::producer_name(allocation);
        assert(space@.take(16) =~= coord_step::unnamed());
        assert(space@ =~= space@.take(16) + space@.subrange(16, 32));
        assert(reconstructed@ == space@);
    }
}

}

fn main() {}
