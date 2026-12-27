//! Which witnesses ask too much to be judged, which end at once, and which generation a census reads.
//!
//! `verification/verus/w34_c09_steps` mounts this file and `rust/crates/tx` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a predicate over every place cannot be judged. Only an answer that is a series over all of them can, and `series` is
/// `None` where no answer is judged.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        !every_place ==> !out,
        every_place ==> (out <==> series != Some(true)),
))]
pub(super) fn asks_every_place(every_place: bool, series: Option<bool>) -> bool {
    match series {
        Some(true) => false,
        Some(false) | None => every_place,
    }
}

/// Whether a witness ends at the judged head: a guard ends with any cause, and a feed goes on to find the earliest one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !guard ==> !out, guard ==> out == caused,
))]
pub(super) fn guard_ends(guard: bool, caused: bool) -> bool {
    guard && caused
}

/// The generation of a table as a census reads it. A table that was `dropped` has none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is None <==> dropped, out matches Some(of) ==> of == generation,
))]
pub(super) fn live_generation(dropped: bool, generation: u64) -> Option<u64> {
    if dropped { None } else { Some(generation) }
}
