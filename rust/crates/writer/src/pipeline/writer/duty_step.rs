//! What the writer's desk does after a page of upkeep, and how long an offer, a delay and a seat stand.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// One page of work over stored rows. Each kind has a source of its own.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum PageUpkeep {
    /// A seeding page that goes ahead of fresh writes.
    SeedTurn,
    Expiry,
    Seeding,
    Reclaim,
}

/// What follows one page of upkeep.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Swept {
    /// The page appended, so a flush cut begins.
    Cut,
    Rest,
    RetryExpiry,
    RetrySeed,
    RetryReclaim,
}

/// Which status a reader of a writer is told.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Told {
    /// The one that the actor published last.
    Published,
    /// That no writer holds the seat, after an end that was asked for.
    Vacated,
    /// The same, with a failure: a panic ended the actor.
    Failed,
}

/// A failed page defers its own sweep. Only the priority seed turn resets its clock, even on failure.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0 is Cut <==> result == Ok::<bool, E>(true),
    out.0 is Rest <==> result == Ok::<bool, E>(false),
    out.0 is RetryExpiry <==> (result is Err && page is Expiry),
    out.0 is RetrySeed <==> (result is Err && (page is SeedTurn || page is Seeding)),
    out.0 is RetryReclaim <==> (result is Err && page is Reclaim),
    out.1 <==> page is SeedTurn,
))]
pub(super) fn page_step<E>(page: PageUpkeep, result: Result<bool, E>) -> (Swept, bool) {
    let action = match result {
        Ok(appended) => if appended { Swept::Cut } else { Swept::Rest },
        Err(_) => match page {
            PageUpkeep::Expiry => Swept::RetryExpiry,
            PageUpkeep::SeedTurn | PageUpkeep::Seeding => Swept::RetrySeed,
            PageUpkeep::Reclaim => Swept::RetryReclaim,
        },
    };
    (action, matches!(page, PageUpkeep::SeedTurn))
}

/// Whether a duty is due at once. One without a delay is not planned at all.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> nanos == Some(0u128)))]
pub(super) fn is_due(nanos: Option<u128>) -> bool {
    match nanos {
        Some(nanos) => nanos == 0,
        None => false,
    }
}

/// What a reader is told. `gone` says that the actor is gone, and `ended` that it was asked to end.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Published <==> !gone,
    out is Failed <==> gone && !ended,
))]
pub(super) fn told(gone: bool, ended: bool) -> Told {
    if !gone {
        Told::Published
    } else if ended {
        Told::Vacated
    } else {
        Told::Failed
    }
}

/// Whether a publication may be offered once more. After one whole lease its uploads can be gone.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> lease <= waited))]
pub(super) fn offers_again(waited: u128, lease: u128) -> bool {
    waited < lease
}

#[cfg(test)]
mod tests {
    use super::{PageUpkeep, Swept, page_step};

    #[test]
    fn only_a_priority_seed_resets_the_turn_and_failures_defer_their_own_sweep() {
        for (page, retry, reset) in [
            (PageUpkeep::SeedTurn, Swept::RetrySeed, true),
            (PageUpkeep::Seeding, Swept::RetrySeed, false),
            (PageUpkeep::Expiry, Swept::RetryExpiry, false),
            (PageUpkeep::Reclaim, Swept::RetryReclaim, false),
        ] {
            assert_eq!(page_step(page, Err(())), (retry, reset));
            assert_eq!(page_step::<()>(page, Ok(false)), (Swept::Rest, reset));
            assert_eq!(page_step::<()>(page, Ok(true)), (Swept::Cut, reset));
        }
    }
}
