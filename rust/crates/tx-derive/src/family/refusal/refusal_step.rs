//! What a stored refusal may state of its ordinals, of a held stage and of a refused bound.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a stored capacity refusal states of the bound that it ran into.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Disclosure {
    /// The bound, and whether it was full.
    Stated { full: bool },
    /// Nothing: the caller may not know the bound.
    Withheld,
    /// Neither: a bound with parts left out, or contributors out of order.
    Malformed,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(crate) open spec fn rising(indices: Seq<u32>) -> bool {
    forall|i: int, j: int| 0 <= i < j < indices.len() ==> #[trigger] indices[i] < #[trigger] indices[j]
}

pub(crate) open spec fn disclosed(full: Option<bool>, ordered: bool, bare: bool) -> Disclosure {
    match full {
        Some(full) => if ordered { Disclosure::Stated { full } } else { Disclosure::Malformed },
        None => if bare { Disclosure::Withheld } else { Disclosure::Malformed },
    }
}

} // verus!

/// The stored form of the ordinal of a guard or a mutation.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == index as int,
))]
pub(crate) fn ordinal(index: usize) -> u64 {
    index as u64
}

/// The stored form of an ordinal that a refusal may leave out.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        Some(stored) => index matches Some(index) && stored as int == index as int,
        None => index is None,
    },
))]
pub(crate) fn optional_ordinal(index: Option<usize>) -> Option<u64> {
    match index {
        Some(index) => Some(ordinal(index)),
        None => None,
    }
}

/// Whether the owner of a held stage is short enough for a lease to name it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> bytes <= limit,
))]
pub(crate) fn owner_fits(bytes: usize, limit: usize) -> bool {
    bytes <= limit
}

/// Whether each index is greater than the one before it, so that none is stated twice.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> rising(indices@),
))]
pub(crate) fn indices_rise(indices: &[u32]) -> bool {
    let mut at = 1usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            1 <= at, at == 1 || at <= indices@.len(),
            forall|i: int, j: int| 0 <= i < j < at && j < indices@.len()
                ==> #[trigger] indices@[i] < #[trigger] indices@[j],
        decreases indices@.len() - at,
    ))]
    while at < indices.len() {
        if indices[at - 1] >= indices[at] {
            #[cfg(verus_keep_ghost)]
            proof! { assert(indices@[at - 1] >= indices@[at as int]); }
            return false;
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|i: int, j: int| 0 <= i < j < at + 1 && j < indices@.len()
                implies #[trigger] indices@[i] < #[trigger] indices@[j] by {
                if j == at && i < at - 1 { assert(indices@[i] < indices@[at - 1]); }
            }
        }
        at += 1;
    }
    true
}

/// Which of the three a stored capacity refusal is. `ordered` says that the indices of its contributors rise, and `bare` that
/// it states nothing at all.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == disclosed(full, ordered, bare),
))]
pub(crate) fn disclosure(full: Option<bool>, ordered: bool, bare: bool) -> Disclosure {
    match full {
        None => if bare { Disclosure::Withheld } else { Disclosure::Malformed },
        Some(full) => if ordered { Disclosure::Stated { full } } else { Disclosure::Malformed },
    }
}
