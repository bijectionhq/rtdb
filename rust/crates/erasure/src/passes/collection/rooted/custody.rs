//! A root can keep an object without taking over its upload claim.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A live reader can take custody through its birth or a pinned edge.
/// An ordinary publication counts only under its own database.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (birth || pinned || (owner == reader && published)),
))]
// lean-link: unrooted_upload = RTDB.Erase.Unrooted.readerTakes
pub(super) fn reader_takes(birth: bool, pinned: bool, owner: u128, reader: u128, published: bool) -> bool {
    birth || pinned || (owner == reader && published)
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Standing {
    CheckPublication,
    Hold,
    Unheld,
}

/// Decide from the name first, then again with the identity decoded from the stored object.
/// Publication permits an image check. A provisional reader only prevents deletion.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is CheckPublication) == published,
        (out is Hold) == (!published && (live || pinned || birth)),
        (out is Unheld) == (!published && !live && !pinned && !birth),
))]
pub(super) fn standing(published: bool, live: bool, pinned: bool, birth: bool) -> Standing {
    if published { Standing::CheckPublication }
    else if live || pinned || birth { Standing::Hold }
    else { Standing::Unheld }
}

/// A missing object's replacement must come from the same publication epoch.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (observed == registered && published),
))]
// lean-link: unrooted_upload = RTDB.Erase.Unrooted.stillPublished
pub(super) fn still_published(observed: u64, registered: u64, published: bool) -> bool {
    observed == registered && published
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_birth_or_pin_transfers_custody_across_owners() {
        assert!(!reader_takes(false, false, 1, 2, true));
        assert!(reader_takes(false, false, 1, 1, true));
        assert!(reader_takes(true, false, 1, 2, false));
        assert!(reader_takes(false, true, 1, 2, false));
    }

    #[test]
    fn a_provisional_reader_holds_the_object_without_releasing_its_claim() {
        assert!(!reader_takes(false, false, 1, 1, false));
        assert_eq!(standing(false, true, false, false), Standing::Hold);
        assert_eq!(standing(false, false, true, false), Standing::Hold);
        assert_eq!(standing(false, false, false, true), Standing::Hold);
        assert_eq!(standing(false, false, false, false), Standing::Unheld);
        assert_eq!(standing(true, true, true, true), Standing::CheckPublication);
        assert!(!still_published(10, 9, true));
        assert!(!still_published(9, 9, false));
        assert!(still_published(9, 9, true));
    }
}
