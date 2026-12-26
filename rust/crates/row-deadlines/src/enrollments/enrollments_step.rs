//! What the registry of reaction enrollments holds: its keys, its rows and the stock that each enrollment takes.
//!
//! `verification/verus/w17_c03_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether the registry may hold one more row: the row stands under its own key, and `held` rows are within the stock.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (own_key && held < stock)))]
pub(super) fn takes_row(own_key: bool, held: usize, stock: usize) -> bool {
    own_key && held < stock
}

/// How many enrollments a stock row counts. The row of an empty stock is absent.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        stored matches Some(count) ==> out == count,
        stored is None ==> out == 0,
))]
pub(super) fn counted(stored: Option<u32>) -> u32 {
    match stored {
        Some(count) => count,
        None => 0,
    }
}

/// Whether a stock of `count` has a row.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> count == 0))]
pub(super) fn has_row(count: u32) -> bool {
    count != 0
}

/// The stocks of the owner and of the database with one more enrollment.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> owner == u32::MAX || database == u32::MAX,
        out matches Some(next) ==> next.0 == owner + 1 && next.1 == database + 1,
))]
pub(super) fn charged(owner: u32, database: u32) -> Option<(u32, u32)> {
    if owner == u32::MAX || database == u32::MAX { return None; }
    Some((owner + 1, database + 1))
}

/// The stocks of the owner and of the database with one enrollment less, or none where one of them did not count it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> owner == 0 || database == 0,
        out matches Some(next) ==> next.0 == owner - 1 && next.1 == database - 1,
))]
pub(super) fn released(owner: u32, database: u32) -> Option<(u32, u32)> {
    if owner == 0 || database == 0 { return None; }
    Some((owner - 1, database - 1))
}

/// Whether an edit admits the first enrollment of the database. No older slot is then owed to one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (admits && database == 1)))]
pub(super) fn is_first(admits: bool, database: u32) -> bool {
    admits && database == 1
}

/// Whether the row under the key of `id` is of another enrollment. An absent row is of none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> stored is None || stored == Some(id)))]
pub(super) fn is_misplaced(stored: Option<u128>, id: u128) -> bool {
    match stored {
        Some(stored) => stored != id,
        None => false,
    }
}

/// Whether a slot under the prefix of `id` is not its own. An address that names no enrollment is not.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> named == Some(id)))]
pub(super) fn is_foreign(named: Option<u128>, id: u128) -> bool {
    match named {
        Some(named) => named != id,
        None => true,
    }
}

/// Whether a key range has an end. The successor of a prefix without one is empty.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> end@.len() == 0))]
pub(super) fn has_end(end: &[u8]) -> bool {
    end.len() != 0
}

/// The key of `name` in the part of the index that `space` begins.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == space@ + name@))]
pub(super) fn key_in(space: &[u8], name: &[u8]) -> Vec<u8> {
    let mut key = Vec::new();
    key.extend_from_slice(space);
    key.extend_from_slice(name);
    #[cfg(verus_keep_ghost)]
    proof! { assert(key@ =~= space@ + name@); }
    key
}
