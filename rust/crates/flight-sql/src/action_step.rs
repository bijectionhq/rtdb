//! What an action of a Flight SQL session charges, and what it asks of the session.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn charge(bytes: int) -> Option<usize> {
    if 0 <= bytes <= usize::MAX { Some(bytes as usize) } else { None }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == charge(left + right),
))]
#[inline]
pub(super) fn sum(left: usize, right: usize) -> Option<usize> {
    if right > usize::MAX - left { None } else { Some(left + right) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == charge(bytes * 3),
))]
#[inline]
pub(super) fn triple(bytes: usize) -> Option<usize> {
    if bytes > usize::MAX / 3 { None } else { Some(bytes * 3) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == charge(count * 1024),
))]
#[inline]
pub(super) fn kibibytes(count: usize) -> Option<usize> {
    if count > usize::MAX / 1024 { None } else { Some(count * 1024) }
}

/// A prepared statement holds its text and the name of its database.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == charge(query + database + 1024),
))]
#[inline]
pub(super) fn prepared_charge(query: usize, database: usize) -> Option<usize> {
    match sum(database, 1024) {
        Some(fixed) => sum(query, fixed),
        None => None,
    }
}

/// The schema of the parameters while its message is written.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == charge(count * 1024 + 4096),
))]
#[inline]
pub(super) fn parameters_charge(count: usize) -> Option<usize> {
    match kibibytes(count) {
        Some(fields) => sum(fields, 4096),
        None => None,
    }
}

/// The working-set ceiling admitted for an action before its final `Any` is written.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == charge(encoded * 3 + type_url + 1024),
))]
#[inline]
pub(super) fn envelope_charge(encoded: usize, type_url: usize) -> Option<usize> {
    match (triple(encoded), sum(type_url, 1024)) {
        (Some(copies), Some(named)) => sum(copies, named),
        _ => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == charge(encoded + 256),
))]
#[inline]
pub(super) fn reply_charge(encoded: usize) -> Option<usize> {
    sum(encoded, 256)
}

/// A stateless placement prepares a statement of a transaction only where the service takes writes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (stateless && in_transaction),
))]
#[inline]
pub(super) fn needs_writer(stateless: bool, in_transaction: bool) -> bool {
    stateless && in_transaction
}

/// Whether an option is a text, whether it is the value that the session has, and whether it is empty.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.0 == (text is Some),
        out.1 == (text matches Some(facts) && facts.0),
        out.2 == (text matches Some(facts) && facts.1),
))]
#[inline]
pub(super) fn option_facts(text: Option<(bool, bool)>) -> (bool, bool, bool) {
    match text {
        Some((held, empty)) => (true, held, empty),
        None => (false, false, false),
    }
}

/// A caller closes only a statement that it owns. `owned` is `None` where the handle names none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> owned == Some(true),
))]
#[inline]
pub(super) fn may_close(owned: Option<bool>) -> bool {
    match owned {
        Some(own) => own,
        None => false,
    }
}

/// A statement that answers no rows is an update.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == !answers_rows,
))]
#[inline]
pub(super) fn is_update(answers_rows: bool) -> bool {
    !answers_rows
}
