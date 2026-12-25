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
