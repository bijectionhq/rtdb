//! What a raise of the stale work bound does to the signed founder register.
//!
//! `verification/verus/founder_raise` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What becomes of a raise.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Raise {
    /// The register holds this bound already.
    Same,
    /// The register holds a higher bound, which work was admitted under.
    Lower,
    /// The register takes the bound at this revision.
    To { revision: u64 },
    /// No later revision exists.
    Exhausted,
}

/// The raise of the bound `held` to `requested`, over the register at `revision`. The bound is in microseconds.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Same <==> held == Some(requested),
        out is Lower <==> held is Some && requested < held->0,
        out matches Raise::To { revision: next } ==> next == revision + 1 && (held is Some ==> held->0 < requested),
        out is Exhausted ==> revision == u64::MAX,
))]
pub(super) fn raise(held: Option<u64>, requested: u64, revision: u64) -> Raise {
    if let Some(held) = held {
        if requested == held { return Raise::Same; }
        if requested < held { return Raise::Lower; }
    }
    if revision == u64::MAX { Raise::Exhausted } else { Raise::To { revision: revision + 1 } }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_bound_only_grows_and_takes_one_revision() {
        assert_eq!((raise(None, 0, 1), raise(Some(4), 5, 7)), (Raise::To { revision: 2 }, Raise::To { revision: 8 }));
        assert_eq!((raise(Some(5), 5, 7), raise(Some(6), 5, 7)), (Raise::Same, Raise::Lower));
        assert_eq!((raise(None, 1, u64::MAX), raise(Some(1), 1, u64::MAX)), (Raise::Exhausted, Raise::Same));
    }
}
