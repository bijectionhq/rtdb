//! Composition laws over the valid time of an edit and the framing of a record's fields.

use crate::{
    edit_time::always,
    filter::instants::meets,
    instant::{Instant, resolved},
    model::{ValidTime, valid_time::{holds, made}},
    rows_step::{Framing, MissingRecord, batch_fields, framing, wire_of},
    timestamp::Timestamp,
};
use vstd::prelude::*;

verus! {

fn a_redeemed_snapshot_has_the_expected_database(
    payload: crate::coord::Cut, expected: [u8; 16], history: [u8; 32],
    admitted: Option<(crate::coord::Cut, [u8; 32])>,
) {
    let authenticated = crate::named::same_database(payload.database.0, expected);
    let named = crate::named::is_named(admitted, payload, history);
    assert(authenticated && named ==> payload.database.0 == expected && admitted == Some((payload, history)));
    assert(payload.database.0 == expected && admitted == Some((payload, history)) ==> authenticated && named);
}

/// M59 at the batch boundary after Prost has framed the record.
fn batch_readback<T>(payload: Vec<u8>, objects: Vec<T>) -> (out: Result<(Vec<u8>, Vec<T>), MissingRecord>)
    ensures out matches Ok(pair) && pair.0 == payload && pair.1 == objects,
{
    batch_fields(Some(payload), objects)
}

/// Reopening a field under its emitted tag selects the very same codec.
fn reopen_field(field: Framing, wire: u8) -> (out: Framing)
    requires wire_of(field) == Some(wire),
    ensures out == field,
{
    let reopened = framing(wire);
    proof { a_kept_field_keeps_its_wire_type(field, reopened); }
    reopened
}

/// A put that names no edge is taken from by every delete that commits at its time or later.
proof fn a_later_delete_takes_from_an_open_put(put: i64, delete: i64)
    requires put <= delete < i64::MAX,
    ensures made(put, None) matches Some(valid) && holds(valid, delete) && meets(valid.from, valid.to, delete, None),
{
}

/// The one version of a table without valid time holds at each instant, so it meets each edit that covers an instant.
proof fn the_only_version_meets_every_edit(edit: ValidTime, at: i64)
    requires holds(edit, at),
    ensures holds(always(), at), meets(always().from, always().to, edit.from, edit.to),
{
}

/// An offset that is not negative starts a put no earlier than its commit, also where the sum leaves the range of time.
proof fn a_put_after_its_commit_does_not_hold_before_it(time: Timestamp, plus_micros: i64, to: Option<i64>, at: i64)
    requires plus_micros >= 0, at < time.0,
    ensures made(resolved(Instant::CommitTime { plus_micros }, time), to) matches Some(valid) ==> !holds(valid, at),
{
}

/// A framing that is not refused has one wire type, so a field is written again under the wire type that it was read with.
proof fn a_kept_field_keeps_its_wire_type(one: Framing, other: Framing)
    requires wire_of(one) is Some, wire_of(one) == wire_of(other),
    ensures one == other,
{
}

}
