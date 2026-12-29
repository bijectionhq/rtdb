//! What a mask makes of a stored row of the live index. The Verus area `masked_row` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use rtdb_fold_core::erasure::EventMask;

/// What stands in the place of a row under a mask.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum MaskedRow {
    /// The row as it is.
    Kept,
    /// An erase marker over all valid time.
    Erased,
    /// The slice of the row without its content: a redacted assertion, or else a delete.
    Tombstone { redacted: bool },
    /// The delete that the row is, without what it carried. `changed` says that it carried something.
    Stripped { changed: bool },
}

/// `deletes` says that the row is a delete, and `carries` that it holds an admission or unit names. A delete never becomes an
/// assertion, and only a row that was none counts as a new tombstone.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Kept <==> mask is Retain || (mask is Redact && deletes),
    out is Erased <==> mask is Erase,
    out is Tombstone <==> !deletes && (mask is Delete || mask is Redact),
    out matches MaskedRow::Tombstone { redacted } ==> redacted == (mask is Redact),
    out matches MaskedRow::Stripped { changed } ==> changed == carries,
))]
pub(super) fn masked_row(mask: EventMask, deletes: bool, carries: bool) -> MaskedRow {
    match mask {
        EventMask::Retain => MaskedRow::Kept,
        EventMask::Erase => MaskedRow::Erased,
        EventMask::Delete => if deletes { MaskedRow::Stripped { changed: carries } } else { MaskedRow::Tombstone { redacted: false } },
        EventMask::Redact => if deletes { MaskedRow::Kept } else { MaskedRow::Tombstone { redacted: true } },
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_delete_stays_a_delete_and_loses_only_what_it_carried() {
        assert_eq!(masked_row(EventMask::Delete, true, true), MaskedRow::Stripped { changed: true });
        assert_eq!(masked_row(EventMask::Delete, true, false), MaskedRow::Stripped { changed: false });
        assert_eq!(masked_row(EventMask::Redact, true, true), MaskedRow::Kept);
        assert_eq!(masked_row(EventMask::Delete, false, true), MaskedRow::Tombstone { redacted: false });
        assert_eq!(masked_row(EventMask::Redact, false, false), MaskedRow::Tombstone { redacted: true });
        assert_eq!(masked_row(EventMask::Erase, true, false), MaskedRow::Erased);
        assert_eq!(masked_row(EventMask::Retain, false, true), MaskedRow::Kept);
    }
}
