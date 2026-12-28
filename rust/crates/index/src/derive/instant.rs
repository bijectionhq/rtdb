//! Whether slices of valid time hold an instant.
//!
//! A total that folds expiry takes a row out only where the ended slices hold the time of the write, so an instant judged
//! wrongly leaves a row in the total for good. The Verus area is `slice_instant`.

#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::algebra::cut;
#[cfg(verus_keep_ghost)]
use rtdb_storage_encoding::valid_coverage::{held, inside, separate};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out => requires separate(slices@), ensures out == held(slices@, at as int)))]
pub(super) fn contains_instant(slices: &[(i64, i64)], at: i64) -> bool {
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost started = |slice: (i64, i64)| slice.0 <= at; }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|i: int, j: int| 0 <= i < j < slices@.len() && started(#[trigger] slices@[j])
            implies started(#[trigger] slices@[i]) by { assert(slices@[i].0 < slices@[i].1 && slices@[i].1 < slices@[j].0); }
    }
    let starts = {
        #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (slice.0 <= at)))]
        |slice: &(i64, i64)| -> bool { slice.0 <= at }
    };
    #[cfg(verus_keep_ghost)]
    proof_with! { Ghost(started) }
    let next = cut::partition_point(slices, starts);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|i: int| 0 <= i < slices@.len() && #[trigger] inside(slices@[i], at as int) implies i == next - 1 by {
            assert(started(slices@[i]));
            if i + 1 < next {
                assert(started(slices@[next - 1]));
                assert(slices@[i].1 < slices@[next - 1].0);
            }
        }
        if next > 0 {
            assert(started(slices@[next - 1]));
            if at < slices@[next - 1].1 { assert(inside(slices@[next - 1], at as int)); }
        }
    }
    next > 0 && at < slices[next - 1].1
}
