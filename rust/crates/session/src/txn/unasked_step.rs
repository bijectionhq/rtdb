//! What a transaction that ends before its commit was sent says of its key.
//!
//! `verification/verus/key_doubt` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use rtdb_value::error::Key;

/// What is known of the key while nobody has looked it up. An earlier transaction under the client's key may have been applied
/// whatever ends this one, also a right that was withdrawn since. A key that the session mints is for one commit call.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures client_key ==> out is Uncompared, !client_key ==> out is Absent))]
pub(crate) fn unasked(client_key: bool) -> Key { if client_key { Key::Uncompared } else { Key::Absent } }

/// What a lookup of a client's key found, after a statement of its transaction failed.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Found {
    /// No transaction was decided under it.
    Nothing,
    Decided { committed: bool },
    /// The lookup failed, so it says nothing of the key.
    Unread,
}

/// Whether the key is still open after the lookup: something was applied under it, or nobody knows.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    !out <==> found is Nothing || found == (Found::Decided { committed: false }),
))]
pub(crate) fn stays_open(found: Found) -> bool {
    match found {
        Found::Nothing => false,
        Found::Decided { committed } => committed,
        Found::Unread => true,
    }
}

/// Whether the end of a failed transaction is answered as a mere rollback: a statement failed, which its client was told, and
/// the transaction has no key whose earlier use that answer would seem to deny.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> told && !client_key))]
pub(crate) fn ends_as_rollback(told: bool, client_key: bool) -> bool { told && !client_key }

#[cfg(test)]
#[test]
fn a_client_key_that_nobody_looked_up_stays_open() {
    assert_eq!((unasked(true), unasked(false)), (Key::Uncompared, Key::Absent));
    for (told, client_key) in [(true, true), (false, true), (false, false)] { assert!(!ends_as_rollback(told, client_key)); }
    assert!(ends_as_rollback(true, false));
}

#[cfg(test)]
#[test]
fn only_a_lookup_that_found_nothing_applied_closes_the_key() {
    assert!(!stays_open(Found::Nothing) && !stays_open(Found::Decided { committed: false }));
    assert!(stays_open(Found::Decided { committed: true }) && stays_open(Found::Unread));
}
