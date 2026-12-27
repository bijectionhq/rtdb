//! What the answer to an arm tells of rows that its request does not give.
//!
//! An arm that tells of such a row needs the right to read. The Verus area is `arm_row_support`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the answer to one operation rests on.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum RestsOn {
    /// The request alone.
    Request,
    /// A stored row.
    Stored,
    /// Whether the row is there. `given` says that the arm puts it there itself.
    Presence { given: bool },
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn stored(part: RestsOn) -> bool { part == RestsOn::Stored || part == RestsOn::Presence { given: false } }

pub(super) open spec fn tells(arm: Seq<RestsOn>) -> bool {
    exists|i: int| 0 <= i < arm.len() && stored(#[trigger] arm[i])
}

}

/// Whether the answer to `arm` tells of a stored row.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == tells(arm@)))]
pub(super) fn tells_of_rows(arm: &[RestsOn]) -> bool {
    let mut next: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            next <= arm@.len(),
            forall|i: int| 0 <= i < next ==> !stored(#[trigger] arm@[i]),
        decreases arm@.len() - next,
    ))]
    while next < arm.len() {
        match arm[next] {
            RestsOn::Stored | RestsOn::Presence { given: false } => {
                #[cfg(verus_keep_ghost)]
                proof! { assert(stored(arm@[next as int])); }
                return true;
            }
            RestsOn::Request | RestsOn::Presence { given: true } => {}
        }
        next += 1;
    }
    false
}
