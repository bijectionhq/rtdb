//! Which copy can supply the answer of an exact read.
#![allow(unexpected_cfgs)]
#![forbid(unsafe_code)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// One of the two exchanges of a hedged read.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Copied {
    First,
    Second,
}

/// What an exchange came back with.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Answer {
    Served,
    /// The replica was unavailable or behind the cut.
    Transient,
    /// Every other refusal, and every failure.
    Final,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn waits_for_copy_spec(answer: Answer) -> bool {
    match answer {
        Answer::Transient => true,
        Answer::Served | Answer::Final => false,
    }
}

pub(super) open spec fn other_copy_spec(racer: Copied) -> Copied {
    match racer {
        Copied::First => Copied::Second,
        Copied::Second => Copied::First,
    }
}

pub(super) open spec fn hedge_won_spec(racer: Copied, answer: Answer) -> bool {
    match (racer, answer) {
        (Copied::Second, Answer::Served) => true,
        _ => false,
    }
}

} // verus!

/// Whether the first answer leaves the read to the other copy. A fence, a change of authority, a
/// malformed reply or a refusal with observed work is never masked by a racing copy.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == waits_for_copy_spec(answer),
    answer is Final ==> !out,
    answer is Served ==> !out,
))]
pub(super) fn waits_for_copy(answer: Answer) -> bool {
    match answer {
        Answer::Transient => true,
        Answer::Served | Answer::Final => false,
    }
}

/// The copy that `racer` runs against.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == other_copy_spec(racer),
    out != racer,
))]
pub(super) fn other_copy(racer: Copied) -> Copied {
    match racer {
        Copied::First => Copied::Second,
        Copied::Second => Copied::First,
    }
}

/// Whether the hedge served the read: the answer that is returned is its own, and not a refusal.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == hedge_won_spec(racer, answer),
    racer is First ==> !out,
    out ==> answer is Served,
))]
pub(super) fn hedge_won(racer: Copied, answer: Answer) -> bool {
    matches!(racer, Copied::Second) && matches!(answer, Answer::Served)
}

/// A single completed read can add at most one share, up to the burst limit.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <= limit, out as int <= held as int + earned as int,
))]
pub(super) fn credit(held: u32, earned: u32, limit: u32) -> u32 {
    if held >= limit || earned >= limit - held { limit } else { held + earned }
}

/// An additional copy needs both a free slot and the full price of a copy.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> (active < limit && credit >= price),
        out matches Some(remaining) ==> remaining as int + price as int == credit as int,
))]
pub(super) fn spend(active: u32, limit: u32, credit: u32, price: u32) -> Option<u32> {
    if active < limit && credit >= price { Some(credit - price) } else { None }
}
