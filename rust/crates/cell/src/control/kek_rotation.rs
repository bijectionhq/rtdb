//! What a request to replace a KEK generation may do, and which answer settles its order. Verus area `kek_rotation`.
//!
//! The generations of a pool only rise, by one for each rotation. A later generation than `replaces` therefore proves that
//! the successor of `replaces` exists, and only that proof settles an order.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the newest generation says of a request to replace `replaces`, before anything is recorded.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Asked {
    /// The generation is the newest one, or its successor is and a repeat finishes that rotation.
    Runs,
    /// A rotation after the asked one took place, so an order for the asked one took effect.
    Passed,
    /// The pool has no such generation yet.
    Ahead,
}

/// What a node said of the order that it was asked to run.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Told {
    /// Both key buckets hold generation `by`.
    Replaced { by: u32 },
    /// The newest generation is neither the named one nor its successor.
    Other { newest: u32 },
    /// The answer belongs to another request.
    Unasked,
}

/// How a request ends whose order is recorded.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Ending {
    /// The successor stands, which settles the order.
    Stands,
    /// A later rotation than the ordered one took place, up to `newest`. That settles the order too, but this request does
    /// not know whether it caused the rotation: an earlier node can have run it and lost its answer.
    Passed { newest: u32 },
    /// The answer proves nothing, so the order stays unsettled.
    Unknown,
}

/// A request runs only for a generation that the pool has, and only if nothing follows its successor.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Runs ==> replaces <= newest && newest <= replaces + 1,
    out is Passed <==> newest > replaces + 1,
    out is Ahead <==> newest < replaces,
))]
pub(super) fn asked(newest: u32, replaces: u32) -> Asked {
    if newest < replaces {
        Asked::Ahead
    } else if newest - replaces <= 1 {
        Asked::Runs
    } else {
        Asked::Passed
    }
}

/// An order is settled only by an answer that proves its successor. An answer that contradicts the request is no proof.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Stands <==> (told matches Told::Replaced { by } && by as int == replaces + 1),
    out is Passed <==> (told matches Told::Other { newest } && newest > replaces + 1),
    out matches Ending::Passed { newest } ==> told == (Told::Other { newest }),
))]
pub(super) fn ending(told: Told, replaces: u32) -> Ending {
    match told {
        Told::Replaced { by } => if by > replaces && by - replaces == 1 { Ending::Stands } else { Ending::Unknown },
        Told::Other { newest } => match asked(newest, replaces) {
            Asked::Passed => Ending::Passed { newest },
            Asked::Runs | Asked::Ahead => Ending::Unknown,
        },
        Told::Unasked => Ending::Unknown,
    }
}

/// The generation whose replacement created `generation`. Nobody ordered the first one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
    Some(replaced) => replaced + 1 == generation as int,
    None => generation == 0,
}))]
pub(super) fn replaced_by(generation: u32) -> Option<u32> {
    if generation == 0 { None } else { Some(generation - 1) }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_request_runs_for_the_newest_generation_and_the_one_just_replaced() {
        assert_eq!([4, 5, 6, 7].map(|newest| asked(newest, 5)), [Asked::Ahead, Asked::Runs, Asked::Runs, Asked::Passed]);
        assert_eq!(asked(u32::MAX, u32::MAX), Asked::Runs);
    }

    #[test]
    fn an_answer_that_does_not_prove_the_successor_settles_nothing() {
        assert_eq!(ending(Told::Replaced { by: 6 }, 5), Ending::Stands);
        assert_eq!(ending(Told::Other { newest: 7 }, 5), Ending::Passed { newest: 7 });
        for told in [
            Told::Replaced { by: 5 }, Told::Replaced { by: 7 }, Told::Other { newest: 4 }, Told::Other { newest: 5 },
            Told::Other { newest: 6 }, Told::Unasked,
        ] {
            assert_eq!(ending(told, 5), Ending::Unknown, "{told:?}");
        }
        assert_eq!(ending(Told::Replaced { by: 0 }, u32::MAX), Ending::Unknown);
    }
}
