//! What the rows that a flush moves into files do to the column sketches of their table.

#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::coord::Version;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum TailSketches {
    /// The tail's sketches join the table's.
    Join,
    /// The tail can hold a row from before an erase, and that row may be the erased one, so its sketches are left out.
    Withhold,
    /// The tail holds an erase that the catalog has no event of, so the table's sketches go with the tail's.
    Drop,
}

#[cfg(verus_keep_ghost)]
verus! {

/// Every row of a tail above `lo` was written after `at`.
pub(crate) open spec fn settled(at: Option<Version>, lo: Version) -> bool {
    at matches Some(at) ==> at.0 <= lo.0
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == settled(at, lo)))]
fn before_tail(at: Option<Version>, lo: Version) -> bool {
    match at { Some(at) => at.0 <= lo.0, None => true }
}

/// `last_erase` is the last erase that the catalog folded for the table, and `dropped` the last drop of its sketches for an
/// inherited erase. The tail holds rows above `lo`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Drop == holds_erase,
        out is Join == (!holds_erase && settled(last_erase, lo) && settled(dropped, lo)),
))]
pub(super) fn tail_sketches(lo: Version, last_erase: Option<Version>, dropped: Option<Version>, holds_erase: bool) -> TailSketches {
    if holds_erase { return TailSketches::Drop; }
    if before_tail(last_erase, lo) && before_tail(dropped, lo) { TailSketches::Join } else { TailSketches::Withhold }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn only_a_tail_after_every_erase_adds_its_sketches() {
        let judged = |last_erase: Option<u64>, dropped: Option<u64>, holds| {
            tail_sketches(Version(5), last_erase.map(Version), dropped.map(Version), holds)
        };
        assert_eq!(judged(None, None, false), TailSketches::Join);
        assert_eq!(judged(Some(5), Some(5), false), TailSketches::Join);
        assert_eq!(judged(Some(6), None, false), TailSketches::Withhold);
        assert_eq!(judged(None, Some(6), false), TailSketches::Withhold);
        assert_eq!(judged(None, None, true), TailSketches::Drop);
        assert_eq!(judged(Some(6), Some(6), true), TailSketches::Drop);
    }
}
