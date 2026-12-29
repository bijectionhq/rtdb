#![feature(proc_macro_hygiene)]

// The mounted sources name the crate that owns limbs and powers of ten.
extern crate self as rtdb_value;
extern crate self as rtdb_read;

extern crate self as rtdb_scalar;

#[path = "../../../rust/crates/scalar/src/limbs.rs"]
pub mod limbs;

#[path = "../../../rust/crates/scalar/src/tens.rs"]
pub mod tens;

#[path = "../../../rust/crates/scalar/src/truth.rs"]
pub mod truth;

#[path = "../../../rust/crates/scalar/src/float_bits.rs"]
pub mod float_bits;

#[path = "../../../rust/crates/scalar/src/scalar_order.rs"]
pub mod scalar_order;

#[path = "../../../rust/crates/scalar/src/sum_total.rs"]
pub mod sum_total;

#[path = "../../../rust/crates/read/src/query/group_total/counts.rs"]
pub mod counts;

#[path = "../../../rust/crates/storage-encoding/src/exact_sum.rs"]
pub mod exact_sum;

use vstd::prelude::*;

verus! {

fn a_refused_change_leaves_room_for_a_valid_retry(held: &counts::HeldRows, weight: i64, retry: i64)
    requires 0 <= held.live() + retry <= held.max(),
{
    let mut candidate = *held;
    if let Err(_) = candidate.take_row(weight) {
        let accepted = candidate.take_row(retry);
        assert(accepted is Ok);
        assert(candidate.live() == held.live() + retry);
    }
}

}

fn main() {}
