//! How an attach of a reserved fork takes its name, and how it ends.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the disposition of a fork says of its attach.
#[derive(Clone, Copy)]
pub(super) enum Standing {
    Claimed,
    Attaching,
    Attached,
    Ended,
    /// The expiry or a discard took the fork, so it has no attach.
    Without,
}

/// What a caller that ends the attach does with the record that it read.
#[derive(Clone, Copy)]
pub(super) enum EndMove {
    /// The attach ended before, and what it had bound is the answer.
    Answer,
    Write,
    /// No attach is there to end.
    Nothing,
}

/// What a claim that asked for its name learned.
#[derive(Clone, Copy)]
pub(super) enum Named {
    Taken,
    Overtaken,
}

#[cfg(verus_keep_ghost)]
verus! {

/// An attach that has begun and has not ended.
pub(super) open spec fn runs(standing: Standing) -> bool {
    standing is Claimed || standing is Attaching
}

/// An attach whose binding stands and may still get an end.
pub(super) open spec fn endable(standing: Standing) -> bool {
    runs(standing) || standing is Attached
}

}

/// Whether the attach has not ended, so that no move of the fork may begin.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> runs(standing)))]
pub(super) fn is_open(standing: Standing) -> bool {
    match standing {
        Standing::Claimed | Standing::Attaching => true,
        Standing::Attached | Standing::Ended | Standing::Without => false,
    }
}

/// Whether an attach may ask for its name, which it does once its claim stands and before anything else of it moved.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> runs(standing) && !(standing is Attaching)))]
pub(super) fn asks_name(standing: Standing) -> bool {
    match standing {
        Standing::Claimed => true,
        Standing::Attaching | Standing::Attached | Standing::Ended | Standing::Without => false,
    }
}

/// Whether the binding that stands is of the attach that asks. None says that nothing is bound.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> owned == Some(true)))]
pub(super) fn is_own(owned: Option<bool>) -> bool {
    match owned {
        Some(own) => own,
        None => false,
    }
}

/// Whether the loss of a fork ends its attach. One that was published keeps its record, which says who may read the fork.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !(standing is Attached)))]
pub(super) fn loss_ends(standing: Standing) -> bool {
    match standing {
        Standing::Attached => false,
        Standing::Claimed | Standing::Attaching | Standing::Ended | Standing::Without => true,
    }
}

/// What a caller does that ends the attach where it `takes` what stands.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Answer <==> standing is Ended,
        out is Write <==> endable(standing) && takes,
))]
pub(super) fn end_move(standing: Standing, takes: bool) -> EndMove {
    match standing {
        Standing::Ended => EndMove::Answer,
        Standing::Claimed | Standing::Attaching | Standing::Attached => {
            if takes { EndMove::Write } else { EndMove::Nothing }
        }
        Standing::Without => EndMove::Nothing,
    }
}

/// Whether a record that says `held` takes the time `next` at which its end was first seen.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> held == Some(false) && next == Some(true)))]
pub(super) fn is_first_look(held: Option<bool>, next: Option<bool>) -> bool {
    match (held, next) {
        (Some(before), Some(after)) => !before && after,
        _ => false,
    }
}

/// Whether a discard that is over is the one that began.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> order && target))]
pub(super) fn is_same_discard(order: bool, target: bool) -> bool {
    order && target
}

/// Whether a claim ends for the reason that it cannot go on. Any other error says nothing of the claim.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> pool_closed || name_taken))]
pub(super) fn withdraws(pool_closed: bool, name_taken: bool) -> bool {
    pool_closed || name_taken
}

/// What a claim that asked for its name learned from the register.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out is Taken <==> applied))]
pub(super) fn named(applied: bool) -> Named {
    if applied { Named::Taken } else { Named::Overtaken }
}

/// The attempt after `made` of them, or none where all `most` are spent.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Some <==> made < most, out matches Some(next) ==> next == made + 1,
))]
pub(super) fn next_attempt(made: usize, most: usize) -> Option<usize> {
    if made < most { Some(made + 1) } else { None }
}
