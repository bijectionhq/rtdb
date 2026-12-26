#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/value/src/big_endian.rs"]
pub mod big_endian;
#[path = "../../../rust/crates/value/src/signed_bytes.rs"]
pub mod signed_bytes;

#[path = "../../../rust/crates/fold-persisted/src/history/owner_counters/step.rs"]
mod step;

use vstd::prelude::*;

verus! {

/// M59: every positive counter total survives a snapshot, including totals with the high bit set.
fn total_round_trip(total: u128) -> (out: Option<u128>)
    ensures out == if total == 0 { None } else { Some(total) },
{
    let bytes = step::write_total(total);
    let read = step::read_total(&bytes);
    proof {
        assert((total as i128) as u128 == total) by (bit_vector);
        if bytes@ == signed_bytes::bytes(0i128) {
            signed_bytes::one_number(total as i128, 0i128);
        }
        if let Some(value) = read {
            signed_bytes::one_number(total as i128, value as i128);
            assert((value as i128) as u128 == value) by (bit_vector);
        }
    }
    read
}

/// The reader accepts no alternate encoding of an amount.
fn total_canonical(data: &[u8]) {
    if let Some(total) = step::read_total(data) {
        let written = step::write_total(total);
        assert(written@ == data@);
    }
}

}

fn main() {}
