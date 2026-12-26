//! What an upload reserves for its frame, its command and its names, which argument batches it keeps and what it acknowledges.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn fits(bytes: int) -> Option<usize> {
    if 0 <= bytes <= usize::MAX { Some(bytes as usize) } else { None }
}

pub open spec fn transport(encoded: int) -> int { encoded + 8192 }

pub open spec fn decoded(command: int) -> int { command * 32 + 8192 }

/// What stays of a command when only its text or its names are kept.
pub open spec fn kept(text: int) -> int { text + 128 }

pub open spec fn names(schema: int, table: int) -> int { kept((schema + table) * 2) }

}

/// The bytes to reserve for one frame as the transport holds it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == fits(transport(encoded as int))))]
pub(super) fn transport_charge(encoded: usize) -> Option<usize> {
    encoded.checked_add(8192)
}

/// The bytes to reserve before a command of `length` bytes is decoded.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == fits(decoded(length as int))))]
pub(super) fn command_charge(length: usize) -> Option<usize> {
    match length.checked_mul(32) {
        Some(bytes) => bytes.checked_add(8192),
        None => None,
    }
}

/// The bytes that an update keeps for the text of its statement.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == fits(kept(query as int))))]
pub(super) fn query_charge(query: usize) -> Option<usize> {
    query.checked_add(128)
}

/// The bytes that a bulk load keeps for the names of its target.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == fits(names(schema as int, table as int))))]
pub(super) fn names_charge(schema: usize, table: usize) -> Option<usize> {
    let length = match schema.checked_add(table) {
        Some(length) => length,
        None => return None,
    };
    match length.checked_mul(2) {
        Some(bytes) => bytes.checked_add(128),
        None => None,
    }
}

/// The bytes to hold while a transaction ID may still share the backing of the whole command.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == fits(retained + if shares { command as int } else { 0 }),
))]
pub(super) fn shared_charge(retained: usize, shares: bool, command: usize) -> Option<usize> {
    if shares { retained.checked_add(command) } else { Some(retained) }
}

/// Whether a batch says that the statement takes no arguments.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> columns == 0))]
pub(super) fn binds_nothing(columns: usize) -> bool {
    columns == 0
}

/// Whether a write would lose arguments, since only the first batch that has rows is kept.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (writes && held > 0 && more > 0),
))]
pub(super) fn loses_arguments(writes: bool, held: usize, more: usize) -> bool {
    writes && held != 0 && more != 0
}

/// The rows of arguments that a read must be admitted with, or none where nothing is to be judged. A sum that no length
/// holds is as long as the longest.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> (!writes && more > 0),
        out matches Some(rows) ==> rows as int == if held + more <= usize::MAX { held + more } else { usize::MAX as int },
))]
pub(super) fn rows_to_admit(writes: bool, held: usize, more: usize) -> Option<usize> {
    if writes || more == 0 {
        None
    } else if more <= usize::MAX - held {
        Some(held + more)
    } else {
        Some(usize::MAX)
    }
}

/// Whether a batch takes the place of the kept one, which has no row to lose.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> held == 0))]
pub(super) fn replaces_kept(held: usize) -> bool {
    held == 0
}

/// The rows of a bulk load with one more batch, or none where no count holds them.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if rows + batch <= u64::MAX { Some((rows + batch) as u64) } else { None },
))]
pub(super) fn total_rows(rows: u64, batch: u64) -> Option<u64> {
    rows.checked_add(batch)
}

/// The count to acknowledge. -1 is a count that is not known, which is also what one past the range of the field becomes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == if rows <= i64::MAX { rows as int } else { -1 },
))]
pub(super) fn acknowledged(rows: u64) -> i64 {
    if rows <= i64::MAX as u64 { rows as i64 } else { -1 }
}

/// Whether a command names a catalog that is not the one of its connection. An empty name is none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !(empty || same)))]
pub(super) fn is_foreign_catalog(empty: bool, same: bool) -> bool {
    !empty && !same
}
