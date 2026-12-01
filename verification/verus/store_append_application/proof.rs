//! End-to-end provider refinement for `rtdb.store.v1.Append`:
//! Transport decode (`flight-sql/src/v1/store/append_decode.rs`)
//! -> Store scope (`auth/src/store_scope/prefix.rs`)
//! -> KeyRange validity (`index/src/branches/store/range.rs`)
//! -> Blind writer fence (`index/src/branches/store/writer_fence.rs`)
//! -> Exclusive order clock judge (`tx/src/transact/store_clock.rs` + vendored `judge.rs`)
//! -> Atomic resolution & application (`tx/src/transact/store_apply.rs`)
//! -> 16-byte Stamp encode & fill (`index/src/branches/store/stamp.rs`)
//! -> Wire reply mapping (`append_decode::classify_append_reply`).
//!
//! Directly mounts all 8 shipped RTDB production modules by `#[path]` (zero
//! copied Store models) and proves refinement to one legal Root history step
//! across both distinct histories (Applied vs. Receipt-Only Fixed-Key Refusal)
//! plus the H2 postcondition (receipt, commit witness, checkpoint/suffix).
#![feature(proc_macro_hygiene)]

use vstd::prelude::*;

extern crate self as store_read;
extern crate self as store_judge;

pub mod order {
    use vstd::prelude::*;

    verus! {

    pub uninterp spec fn at_most(a: Seq<u8>, b: Seq<u8>) -> bool;

    #[verifier::external_body]
    pub fn le_bytes(a: &[u8], b: &[u8]) -> (out: bool)
        ensures out == at_most(a@, b@),
    {
        a <= b
    }

    } // verus!
}

#[path = "../../../rust/vendor/bijection-store-judge/src/judge.rs"]
mod judge;
pub use judge::{admit, admitted, Admitted, Side};

#[path = "../../../rust/crates/tx/src/transact/store_clock.rs"]
mod store_clock;

#[path = "../../../rust/crates/tx/src/transact/store_apply.rs"]
mod store_apply;

#[path = "../../../rust/crates/flight-sql/src/v1/store/append_decode.rs"]
mod append_decode;

#[path = "../../../rust/crates/auth/src/store_scope/prefix.rs"]
mod prefix;

#[path = "../../../rust/crates/index/src/branches/store/writer_fence.rs"]
mod writer_fence;

#[path = "../../../rust/crates/index/src/branches/store/stamp.rs"]
mod stamp;

#[path = "../../../rust/crates/index/src/branches/store/range.rs"]
mod range;

mod laws;

fn main() {}
