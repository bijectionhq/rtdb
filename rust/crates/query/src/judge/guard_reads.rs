//! What the judge reads of the predecessor for a guard over a predicate: which selection, and which part of its history.
//!
//! A guard that reads fewer places than it claims, or that starts to read after its basis, lets a write through that its caller
//! would have decided otherwise. What the judge concludes from what it read is in `unchanged`.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a guard claims of the rows that its predicate selects.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: unchanged_guard
pub(super) enum Claim {
    /// The commit finds none.
    Absent,
    /// The commit finds the answer of this position.
    Unchanged { since: u64 },
}

/// The places that a guard names.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Places<'a, P> {
    /// Those of its own predicate.
    Own(&'a P),
    /// Those that a registry gave, `None` where it gave none.
    Registry(Option<&'a P>),
}

/// What is read of the predecessor.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Reads<'a, P> {
    pub(super) of: &'a P,
    /// Every change after this position, up to the predecessor.
    pub(super) after: Option<u64>,
    /// The rows that stand at the predecessor.
    pub(super) standing: bool,
}

#[cfg(verus_keep_ghost)]
verus! {
/// The change at `at` is read.
pub(super) open spec fn hears<P>(reads: Reads<P>, at: u64) -> bool { reads.after matches Some(after) && after < at }

/// The selection that the places come from.
pub(super) open spec fn named<P>(places: Places<P>) -> Option<P> {
    match places {
        Places::Own(own) => Some(*own),
        Places::Registry(given) => match given { Some(given) => Some(*given), None => None },
    }
}

/// A change at `at` can make the claim false though no row that stands tells of it.
pub(super) open spec fn concerns(claim: Claim, at: u64) -> bool { claim matches Claim::Unchanged { since } && since < at }

// lean-link: unchanged_guard = RTDB.Transaction.UnchangedAnswer.registryBasis
pub(super) open spec fn registry_at_spec(claim: Claim) -> Option<u64> {
    match claim {
        Claim::Absent => None,
        Claim::Unchanged { since: basis } => Some(basis),
    }
}
}

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: unchanged_guard = RTDB.Transaction.UnchangedAnswer.GenerationHolds
pub(super) open spec fn generation_holds_spec(current: Option<u64>, expected: u64) -> bool {
    current == Some(expected)
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == generation_holds_spec(current, expected)))]
pub(super) fn generation_holds(current: Option<u64>, expected: u64) -> bool {
    match current { Some(found) => found == expected, None => false }
}

/// The position at which the registry's members are read, `None` for the predecessor. They are the members that the caller read.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == registry_at_spec(claim)))]
pub(super) fn registry_at(claim: Claim) -> Option<u64> {
    match claim {
        Claim::Absent => None,
        Claim::Unchanged { since } => Some(since),
    }
}

/// `present` says that the predicate selects the present, which time alone can change. `None` where no place is named.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
    None => named(places) is None,
    Some(reads) => {
        &&& named(places) == Some(*reads.of)
        &&& reads.after == registry_at_spec(claim)
        &&& forall|at: u64| concerns(claim, at) == #[trigger] hears(reads, at)
        &&& reads.standing == (claim is Absent || present)
    },
}))]
pub(super) fn reads<P>(claim: Claim, present: bool, places: Places<'_, P>) -> Option<Reads<'_, P>> {
    let of = match places {
        Places::Own(own) => own,
        Places::Registry(given) => match given { Some(given) => given, None => return None },
    };
    Some(match claim {
        Claim::Absent => Reads { of, after: None, standing: true },
        Claim::Unchanged { since } => Reads { of, after: Some(since), standing: present },
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_missing_generation_does_not_match_even_zero() {
        assert!(!generation_holds(None, 0));
        assert!(!generation_holds(Some(1), 0));
        assert!(generation_holds(Some(u64::MAX), u64::MAX));
    }

    #[test]
    fn a_guard_reads_the_places_of_its_registry_from_its_basis_on() {
        let since = Claim::Unchanged { since: 4 };
        assert_eq!(reads(since, false, Places::Registry(Some(&"theirs"))), Some(Reads { of: &"theirs", after: Some(4), standing: false }));
        assert_eq!(reads(since, true, Places::Own(&"own")), Some(Reads { of: &"own", after: Some(4), standing: true }));
        assert_eq!(reads(Claim::Absent, false, Places::Own(&"own")), Some(Reads { of: &"own", after: None, standing: true }));
        assert_eq!(reads::<&str>(since, true, Places::Registry(None)), None);
        assert_eq!((registry_at(since), registry_at(Claim::Absent)), (Some(4), None));
        let last = Claim::Unchanged { since: u64::MAX };
        assert_eq!(reads(last, false, Places::Own(&"own")), Some(Reads { of: &"own", after: Some(u64::MAX), standing: false }));
    }
}
