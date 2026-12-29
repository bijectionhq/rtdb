//! Which writes above a snapshot may have changed what a decision read there.
//!
//! A decision commits on reads of an older head only if no write since then reached them. One write answers from its
//! footprint, and an index answers for every write from the newest position of each kind. Verus area `read_conflict`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What one write did to a table that it names, as one read of the table sees it.
#[derive(Clone, Copy)]
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub(super) struct Reach {
    /// It may have changed any row.
    pub(super) whole: bool,
    /// It put a row whose key has no byte order.
    pub(super) unordered: bool,
    /// It names a row that the read asks for.
    pub(super) named: bool,
}

/// The newest position that a kind of write was recorded at. Zero before the first.
#[derive(Clone, Copy)]
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub(super) struct Newest(pub(super) u64);

/// The newest writes of one table.
#[derive(Clone, Copy)]
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub(super) struct Marks {
    /// The newest write that reached any row or key of the table.
    pub(super) any: Newest,
    /// The newest write that may have changed every row.
    pub(super) whole: Newest,
}

#[cfg(verus_keep_ghost)]
verus! {

impl Reach {
    pub(super) open spec fn reaches_row(self) -> bool { self.whole || self.named }

    pub(super) open spec fn reaches_keys(self) -> bool { self.whole || self.unordered || self.named }
}

pub(super) open spec fn newer(left: u64, right: u64) -> u64 { if left < right { right } else { left } }

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Reach {
    /// Whether the write may have changed the one row that the read asks for.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.reaches_row()))]
    pub(super) fn row(self) -> bool { self.whole || self.named }

    /// Whether the write may have changed which rows a range of the table holds, or one of them.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.reaches_keys()))]
    pub(super) fn keys(self) -> bool { self.whole || self.unordered || self.named }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Default for Newest {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.0 == 0))]
    fn default() -> Self { Newest(0) }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Default for Marks {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.any.0 == 0, out.whole.0 == 0))]
    fn default() -> Self { Self { any: Newest::default(), whole: Newest::default() } }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Newest {
    #[cfg_attr(verus_keep_ghost, verus_spec(ensures final(self).0 == newer(old(self).0, position)))]
    pub(super) fn record(&mut self, position: u64) {
        if self.0 < position { self.0 = position; }
    }

    /// Whether such a write lies above `snapshot`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (snapshot < self.0)))]
    pub(super) fn after(self, snapshot: u64) -> bool { snapshot < self.0 }

    /// Whether the record is still needed when `oldest` is the oldest write that a snapshot is compared with.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (oldest <= self.0)))]
    pub(super) fn kept_from(self, oldest: u64) -> bool { oldest <= self.0 }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Marks {
    #[cfg_attr(verus_keep_ghost, verus_spec(ensures
        final(self).any.0 == if reach.reaches_keys() { newer(old(self).any.0, position) } else { old(self).any.0 },
        final(self).whole.0 == if reach.whole { newer(old(self).whole.0, position) } else { old(self).whole.0 },
    ))]
    pub(super) fn record(&mut self, reach: Reach, position: u64) {
        if reach.keys() { self.any.record(position); }
        if reach.whole { self.whole.record(position); }
    }

    /// Whether a write above `snapshot` reached the row whose own newest write is `row`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (snapshot < self.whole.0 || snapshot < row.0)))]
    pub(super) fn row_after(self, row: Newest, snapshot: u64) -> bool {
        self.whole.after(snapshot) || row.after(snapshot)
    }
}

/// What an index holds of one row of a table: the newest writes of the table, and the newest that names the row.
#[derive(Clone, Copy)]
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub(super) struct OfRow {
    pub(super) table: Marks,
    pub(super) row: Option<Newest>,
}

/// Whether a write above `snapshot` may have reached what `own` records, where `everything` is the newest write that may have
/// changed every read. Without a record nothing else reached it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (snapshot < everything.0 || (own matches Some(newest) && snapshot < newest.0)),
))]
pub(super) fn touched_after(everything: Newest, own: Option<Newest>, snapshot: u64) -> bool {
    everything.after(snapshot) || match own {
        Some(newest) => newest.after(snapshot),
        None => false,
    }
}

/// Whether a write above `snapshot` may have reached a row that stands among the receipts, in a table or in neither.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    snapshot < everything.0 ==> out,
    receipt matches Some(newest) ==> snapshot < newest.0 ==> out,
    held matches Some(held) ==> snapshot < held.table.whole.0 ==> out,
    held matches Some(held) ==> (held.row matches Some(newest) ==> snapshot < newest.0 ==> out),
    out ==> snapshot < everything.0 || (receipt matches Some(newest) && snapshot < newest.0)
        || (held matches Some(held) && (snapshot < held.table.whole.0 || (held.row matches Some(newest) && snapshot < newest.0))),
))]
pub(super) fn row_touched_after(everything: Newest, receipt: Option<Newest>, held: Option<OfRow>, snapshot: u64) -> bool {
    touched_after(everything, receipt, snapshot) || match held {
        Some(held) => held.table.row_after(match held.row { Some(newest) => newest, None => Newest(0) }, snapshot),
        None => false,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    const NOTHING: Reach = Reach { whole: false, unordered: false, named: false };

    #[test]
    fn the_first_named_write_reaches_only_its_row_and_the_table_at_snapshot_zero() {
        let mut marks = Marks::default();
        let mut row = Newest::default();
        assert!(!marks.any.after(0));
        assert!(!marks.row_after(row, 0));

        marks.record(Reach { named: true, ..NOTHING }, 1);
        row.record(1);
        assert!(marks.any.after(0));
        assert!(marks.row_after(row, 0));
        assert!(!marks.row_after(Newest::default(), 0));
        assert!(!marks.row_after(row, 1));
    }

    #[test]
    fn a_key_without_an_order_reaches_every_range_and_no_other_row() {
        let unordered = Reach { unordered: true, ..NOTHING };
        assert!(unordered.keys() && !unordered.row());
        assert!(!NOTHING.keys() && !NOTHING.row());
        for reach in [Reach { whole: true, ..NOTHING }, Reach { named: true, ..NOTHING }] {
            assert!(reach.keys() && reach.row());
        }
    }

    #[test]
    fn an_older_write_does_not_hide_a_newer_one() {
        let mut marks = Marks::default();
        marks.record(Reach { named: true, ..NOTHING }, 9);
        marks.record(Reach { whole: true, ..NOTHING }, 4);
        assert!(marks.any.after(8) && !marks.any.after(9));
        assert!(marks.row_after(Newest::default(), 3) && !marks.row_after(Newest::default(), 4));
        assert!(marks.row_after(Newest(9), 8));
    }

    #[test]
    fn a_row_is_reached_by_a_write_of_each_kind() {
        let quiet = OfRow { table: Marks::default(), row: None };
        let none = Newest::default();
        assert!(!row_touched_after(none, None, None, 4) && !row_touched_after(none, Some(Newest(4)), Some(quiet), 4));
        assert!(row_touched_after(Newest(5), None, None, 4));
        assert!(row_touched_after(none, Some(Newest(5)), None, 4));
        assert!(row_touched_after(none, None, Some(OfRow { row: Some(Newest(5)), ..quiet }), 4));
        assert!(row_touched_after(none, None, Some(OfRow { table: Marks { whole: Newest(5), ..quiet.table }, row: None }), 4));
        assert!(!row_touched_after(none, None, Some(OfRow { table: Marks { any: Newest(5), ..quiet.table }, row: None }), 4));
    }

    #[test]
    fn a_pruned_request_query_witnesses_no_snapshot_that_is_still_compared() {
        let mut row = Newest::default();
        row.record(6);
        assert!(row.kept_from(6) && !row.kept_from(7));
        assert!(!row.after(6));
    }
}
