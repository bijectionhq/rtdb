//! Which writes and effects of a recorded decision belong to what the record says beside them.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a stored seed is where its page read to. `whole`: the seed counts every row. `ended`: the page read to the end.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (same_seed && (whole <==> ended) && same_reach)))]
pub(super) fn seed_fits(same_seed: bool, whole: bool, ended: bool, same_reach: bool) -> bool {
    same_seed && whole == ended && same_reach
}

/// Whether a table holds the ledger of a bound. The table of `seeds` belongs to a bound and to no ledger.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (bound && !seeds)))]
pub(super) fn is_ledger(bound: bool, seeds: bool) -> bool {
    bound && !seeds
}

/// Whether a delete ends the row of an entry, and rests on no erasure unit that the entry does not name.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (!bare || !same_table || !same_key)))]
pub(super) fn ends_row(bare: bool, same_table: bool, same_key: bool) -> bool {
    bare && same_table && same_key
}

/// Whether a stored delete is the one that a write asks for. `readdressed`: it stands at another physical row.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (same_row && !readdressed && same_span && same_units),
))]
pub(super) fn delete_fits(same_row: bool, readdressed: bool, same_span: bool, same_units: bool) -> bool {
    same_row && !readdressed && same_span && same_units
}

/// Whether a record may leave rows to later ones: its erase closes a unit, and it names only rows that it changes in another way.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (closes_unit && only_changed)))]
pub(super) fn may_owe_rows(closes_unit: bool, only_changed: bool) -> bool {
    closes_unit && only_changed
}

/// Whether a cancelled deadline has its ground in the frame: the table was dropped, or the row removed or written.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (!dropped && !removed)))]
pub(super) fn deadline_grounded(dropped: bool, removed: bool) -> bool {
    dropped || removed
}

/// Whether the edit of a counter is of the owner that settles it, in the database of the record.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (same_owner && same_database)))]
pub(super) fn tenure_fits(same_owner: bool, same_database: bool) -> bool {
    same_database && same_owner
}
