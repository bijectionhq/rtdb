//! What a record does to the text counts of one place that it writes, for the typed and the SQL indexes.
//!
//! The author decides this and the record carries it, so a replay with the same counts takes the same step. The Verus area is
//! `text_place_step`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The counts that the head holds of a place before the record, under the visibility of the table.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Held {
    Nothing,
    /// Sums that do not say which rows they come from.
    Sums,
    /// Counts that take changes of single rows. A typed index has no others.
    Rows,
}

#[derive(Clone, Copy)]
pub(crate) struct Written {
    pub held: Held,
    /// Several owners hold partial counts of the place.
    pub shared: bool,
    /// An erase of the same decision takes the changes of the place under this index.
    pub joins: bool,
    /// An erase of the same decision corrects the place under some index of the table.
    pub retiring: bool,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum PlaceStep {
    /// Records nothing. A later write counts the rows that the erase left.
    Leave,
    /// Gives the changes to the erase, which corrects and moves the counts at once.
    Join,
    /// Folds the changes into this owner's partial counts.
    Partial,
    /// Moves the held counts of rows.
    Advance,
    /// Moves the held sums, and makes those of a due label again from every row.
    Reconcile,
    /// Counts every row of the place.
    Count,
}

/// A change of the counts of one place, as a record carries it.
#[derive(Clone, Copy)]
pub(crate) enum Edit { Advance, Count }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Join <==> at.joins,
    out is Partial <==> (!at.joins && at.shared),
    out is Advance <==> (!at.joins && !at.shared && at.held is Rows),
    out is Reconcile <==> (!at.joins && !at.shared && at.held is Sums),
    out is Count <==> (!at.joins && !at.shared && !at.retiring && at.held is Nothing),
))]
pub(crate) fn step(at: Written) -> PlaceStep {
    if at.joins { return PlaceStep::Join; }
    // Rows that moved here are still in the giver's partial, so counting the rows of this owner would count them twice
    // (SHARD-v2 R57 §3.1).
    if at.shared { return PlaceStep::Partial; }
    match at.held {
        Held::Rows => PlaceStep::Advance,
        Held::Sums => PlaceStep::Reconcile,
        Held::Nothing => if at.retiring { PlaceStep::Leave } else { PlaceStep::Count },
    }
}

/// Whether the step at a place needs every row of the table. `due` says that a valid-time boundary of a counted row passed.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (held is Nothing || (held is Sums && due)),
))]
pub(crate) fn needs_every_row(held: Held, due: bool) -> bool {
    match held {
        Held::Nothing => true,
        Held::Sums => due,
        Held::Rows => false,
    }
}

/// What a prefetch knows of one text index at a place that a record writes, before the record is applied.
#[derive(Clone, Copy)]
pub(crate) struct Asked {
    pub held: Held,
    /// A valid-time boundary of a counted row passed.
    pub due: bool,
    /// The record forgets what is held, because it begins to maintain the index or because another build moved the counts last.
    pub forgets: bool,
    /// The record carries what it does to the counts: its writes or its erase name the index here, or it is of another build.
    pub told: bool,
    /// As [`Written::retiring`], for the erase that the record carries.
    pub retiring: bool,
}

/// The stored rows that a record needs at a place beside those that it writes.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Rows {
    Written,
    /// The counted rows whose boundary passed.
    Due,
    All,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is All <==> (!at.told && !at.retiring && (at.forgets || at.held is Nothing || (at.held is Sums && at.due))),
    out is Due <==> (!at.told && !at.retiring && !at.forgets && at.held is Rows && at.due),
))]
pub(crate) fn rows_to_read(at: Asked) -> Rows {
    if at.told || at.retiring { return Rows::Written; }
    if at.forgets || needs_every_row(at.held, at.due) { return Rows::All; }
    if at.due { Rows::Due } else { Rows::Written }
}

/// Whether a head with the counts `held` can take the recorded `edit`. Any other record does not belong to it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match edit { Edit::Advance => held is Rows, Edit::Count => held is Nothing },
))]
pub(crate) fn fits(edit: Edit, held: Held) -> bool {
    match (edit, held) {
        (Edit::Advance, Held::Rows) | (Edit::Count, Held::Nothing) => true,
        (Edit::Advance, Held::Nothing | Held::Sums) | (Edit::Count, Held::Sums | Held::Rows) => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_place_whose_counts_are_forgotten_needs_all_its_rows_unless_the_record_tells_them() {
        let at = Asked { held: Held::Rows, due: false, forgets: true, told: false, retiring: false };
        assert_eq!(rows_to_read(at), Rows::All);
        assert_eq!(rows_to_read(Asked { told: true, ..at }), Rows::Written);
        assert_eq!(rows_to_read(Asked { forgets: false, due: true, ..at }), Rows::Due);
        assert_eq!(rows_to_read(Asked { forgets: false, ..at }), Rows::Written);
    }

    #[test]
    fn a_place_that_an_erase_corrects_is_neither_counted_nor_moved_beside_it() {
        for held in [Held::Nothing, Held::Sums, Held::Rows] {
            for shared in [false, true] {
                assert_eq!(step(Written { held, shared, joins: true, retiring: true }), PlaceStep::Join);
            }
        }
        assert_eq!(step(Written { held: Held::Nothing, shared: false, joins: false, retiring: true }), PlaceStep::Leave);
    }

    #[test]
    fn only_a_place_of_one_owner_without_counts_is_counted_from_its_rows() {
        let at = |held, shared| step(Written { held, shared, joins: false, retiring: false });
        assert_eq!(at(Held::Nothing, false), PlaceStep::Count);
        assert_eq!(at(Held::Sums, false), PlaceStep::Reconcile);
        assert_eq!(at(Held::Rows, false), PlaceStep::Advance);
        for held in [Held::Nothing, Held::Sums, Held::Rows] { assert_eq!(at(held, true), PlaceStep::Partial); }
    }
}
