//! When prepared evidence still stands for a decision, and what a group or a wave leaves to the ordinary path.
//!
//! `verification/verus/w30_c07_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether an interest can be kept: its deadline needs an index and a timer, and that index a seat. The interests of a placed
/// database have no one owner that sees each change.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> store && timer && seat && !placed))]
pub(super) fn may_keep_interests(store: bool, timer: bool, seat: bool, placed: bool) -> bool {
    store && timer && seat && !placed
}

/// Whether the witness of a serial decision still stands: the seat has the `same` opening as before the round, and the witness
/// `covers` the policy floor.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> same == Some(true) && covers))]
pub(super) fn opening_stands(same: Option<bool>, covers: bool) -> bool {
    match same {
        Some(same) => same && covers,
        None => false,
    }
}

/// Whether a member may take the decision that was prepared for it: neither a turn nor an enriched request changes its premises.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !turn && !enriched))]
pub(super) fn takes_prepared(turn: bool, enriched: bool) -> bool {
    !(turn || enriched)
}

/// Whether the reads of a wave member are of the generation and of the durable cut of the wave.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> generation && cut))]
pub(super) fn shares_basis(generation: bool, cut: bool) -> bool {
    generation && cut
}

/// Whether a prepared resolution goes into a wave: it was made at the mark of its reads, and it is `eligible`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> mark && eligible))]
pub(super) fn joins_wave(mark: bool, eligible: bool) -> bool {
    mark && eligible
}

/// Whether a request has to be rewritten at the head before it is decided, for an erase or for the claims of a fence.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> !erases && !fenced))]
pub(super) fn needs_rewrite(erases: bool, fenced: bool) -> bool {
    erases || fenced
}

/// The room that staging has left after the charge of the evidence.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        charge <= room ==> out == room - charge,
        charge > room ==> out == 0,
))]
pub(super) fn room_after(room: u64, charge: u64) -> u64 {
    if charge <= room { room - charge } else { 0 }
}

/// Whether an answer needs the seat to be live still. A validation and a replay write nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !validates && !replayed))]
pub(super) fn needs_live_seat(validates: bool, replayed: bool) -> bool {
    !(validates || replayed)
}
