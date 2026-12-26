//! Pure decisions for the wire form of a submission: its log, its counts, and how wide each part may be.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]
#![allow(clippy::indexing_slicing, reason = "The index stays below the length of both digests.")]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn sized(length: int, most: int) -> bool { 0 < length && length <= most }

// lean-link: submit_order = RTDB.Transaction.Submission.ticketFrame
pub(super) open spec fn open_ticket_spec(database: bool, sequence: nat, lapse: bool) -> bool {
    database && sequence > 0 && lapse
}

/// A count in a narrower word, or nothing where the word cannot hold it.
pub(crate) open spec fn narrowed(count: usize, most: int, word: Option<int>) -> bool {
    match word {
        Some(word) => word == count && count <= most,
        None => count > most,
    }
}
}

/// A lapse of zero remains a present instant.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (database, sequence, Some(lapse)),
))]
pub(super) fn ticket_fields(database: [u8; 16], sequence: u64, lapse: i64) -> ([u8; 16], u64, Option<i64>) {
    (database, sequence, Some(lapse))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> open_ticket_spec(database is Some, sequence as nat, lapse is Some),
    out matches Some(ticket) ==> database == Some(ticket.0) && ticket.1 == sequence && lapse == Some(ticket.2),
))]
pub(super) fn open_ticket(database: Option<[u8; 16]>, sequence: u64, lapse: Option<i64>) -> Option<([u8; 16], u64, i64)> {
    if sequence == 0 { return None; }
    match (database, lapse) {
        (Some(id), Some(at)) => Some((id, sequence, at)),
        _ => None,
    }
}

/// Whether a submission binds the log of the database that it is sent to.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> bound@ == routed@))]
pub(super) fn same_log(bound: &[u8; 32], routed: &[u8; 32]) -> bool {
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= 32, bound@.len() == 32, routed@.len() == 32,
            forall|i: int| 0 <= i < at ==> #[trigger] bound@[i] == routed@[i],
        decreases 32 - at,
    ))]
    while at < 32 {
        if bound[at] != routed[at] {
            #[cfg(verus_keep_ghost)]
            proof! { assert(bound@[at as int] != routed@[at as int]); }
            return false;
        }
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(bound@ =~= routed@); }
    true
}

/// Whether a named global has a key that its store can hold.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> sized(length as int, most as int)))]
pub(super) fn key_sized(length: usize, most: usize) -> bool {
    length > 0 && length <= most
}

/// Whether a list of places names none twice: as many are left when each counts once.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> kept == stated))]
pub(super) fn all_distinct(kept: usize, stated: usize) -> bool {
    kept == stated
}

/// The ordinal of the next put behind `rows` others of its table.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(ordinal) ==> narrowed(rows, u32::MAX as int, Some(ordinal as int)),
    out is None ==> narrowed(rows, u32::MAX as int, None),
))]
pub(super) fn put_ordinal(rows: usize) -> Option<u32> {
    if rows as u64 <= 0xffff_ffff { Some(rows as u32) } else { None }
}

/// The dimensions of a vector column whose first value has `components`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(dims) ==> narrowed(components, u16::MAX as int, Some(dims as int)),
    out is None ==> narrowed(components, u16::MAX as int, None),
))]
pub(super) fn vector_dims(components: usize) -> Option<u16> {
    if components <= 0xffff { Some(components as u16) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> units <= most))]
pub(super) fn units_fit(units: usize, most: usize) -> bool {
    units <= most
}

/// The conditions that a submission states: its guards and the globals that it expects.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires guards + globals <= u64::MAX,
    ensures out == guards + globals,
))]
pub(super) fn condition_count(guards: usize, globals: usize) -> u64 {
    guards as u64 + globals as u64
}

/// Whether a value can stand in a column. A null can stand in each.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (!null && !admitted)))]
pub(super) fn cell_fits(null: bool, admitted: bool) -> bool {
    null || admitted
}

/// Where the valid time of a put begins. One that states no literal is always valid, or waits for its commit.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    stated is None ==> out == always,
    stated matches Some(from) ==> out == from,
))]
pub(super) fn valid_start(stated: Option<i64>, always: i64) -> i64 {
    match stated {
        Some(from) => from,
        None => always,
    }
}

/// The position through which a scoped condition was read. One that still awaits its evidence states zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match held { Some(position) => position, None => 0 },
))]
// lean-link: submit_order = RTDB.Transaction.Submission.scopePosition
pub(super) fn held_through(held: Option<u64>) -> u64 {
    match held {
        Some(through) => through,
        None => 0,
    }
}
