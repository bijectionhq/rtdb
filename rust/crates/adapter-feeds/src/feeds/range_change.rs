//! What a feed page tells of a range of keys: which keys the range holds, who tells of an erase in it, and what an edit of a
//! series is told as.
//!
//! An erase can leave no key of its row. No row history then tells of it, so the page ends the whole range at that erase and puts
//! again what the range still holds. Verus area `range_change`.

#![allow(unexpected_cfgs)]

use rtdb_typed_model::changes::{names_series, RemovalSeen};
use rtdb_scalar::key_bounds::KeyBounds;
#[cfg(verus_keep_ghost)]
use rtdb_scalar::key_bounds::below;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The keys of a requested range. An absent end and an empty one both leave it open.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.low@ == low@,
    forall|key: Seq<u8>| #[trigger] below(key, out.high) <==> (end matches Some(end) ==> end@.len() == 0 || below(key, Some(end))),
))]
pub(super) fn requested<'a>(low: &'a [u8], end: Option<&'a [u8]>) -> KeyBounds<'a> {
    let high = match end { Some(end) if end.len() > 0 => Some(end), _ => None };
    KeyBounds { low, high }
}

/// An erase of a row whose id lies in a requested range.
#[derive(Clone, Copy)]
pub(crate) struct RowErase {
    /// A stored version still shows the key of the row, so the history of the row tells of the erase.
    pub(crate) named: bool,
    pub(crate) in_page: bool,
    /// The lane of the page holds the cell of the row.
    pub(crate) in_lane: bool,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl RowErase {
    /// Whether the page ends the range at the erase.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> self.in_page && self.in_lane && !self.named))]
    pub(super) fn ends_range(self) -> bool { !self.named && self.in_page && self.in_lane }
}

/// Whether the rows of a range go again after the erase that ended it. A range of one row that shows no key holds nothing more.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> visible && !one_row))]
pub(super) fn puts_range_again(one_row: bool, visible: bool) -> bool { visible && !one_row }

/// An edit of a series, as the page finds it.
#[derive(Clone, Copy)]
pub(crate) enum SeriesEdit {
    Put {
        /// An erase took the sample.
        erased: bool,
    },
    Removal {
        /// An erase took the key of the edit.
        lost_key: bool,
    },
}

/// What is known of the samples that an edit removed.
#[derive(Clone, Copy)]
pub(crate) struct Removed {
    pub(crate) erased: bool,
    pub(crate) stands: bool,
}

/// Whether the page tells of the edit with its series. Otherwise it says that something in the table was erased.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match edit {
    SeriesEdit::Put { erased } => out == !erased,
    SeriesEdit::Removal { lost_key } => out <==> !lost_key && (removed.stands || !removed.erased),
}))]
pub(super) fn tells_series(edit: SeriesEdit, removed: Removed) -> bool {
    let Removed { erased, stands } = removed;
    match edit {
        SeriesEdit::Put { erased: false } => true,
        SeriesEdit::Put { erased: true } => names_series(RemovalSeen { altered: true, erased, stands }),
        SeriesEdit::Removal { lost_key } => names_series(RemovalSeen { altered: lost_key, erased, stands }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_empty_end_leaves_a_range_open() {
        for end in [None, Some(&b""[..])] {
            let range = requested(b"b", end);
            assert!(range.is_proper() && range.contains(b"zz") && !range.contains(b"a"));
        }
        let range = requested(b"b", Some(b"c"));
        assert!(range.contains(b"b") && range.contains(b"bz") && !range.contains(b"c"));
        assert!(!requested(b"c", Some(b"c")).is_proper() && !requested(b"d", Some(b"c")).is_proper());
    }

    #[test]
    fn an_erased_put_never_names_its_series() {
        let stands = Removed { erased: false, stands: true };
        assert!(tells_series(SeriesEdit::Put { erased: false }, Removed { erased: true, stands: false }));
        assert!(!tells_series(SeriesEdit::Put { erased: true }, stands));
        assert!(tells_series(SeriesEdit::Removal { lost_key: false }, stands) && !tells_series(SeriesEdit::Removal { lost_key: true }, stands));
    }
}
