//! Admission and recovery of adapter evidence.

use crate::causes_w50_step::{Cause, Class, Fallback, Key, Request, Retry, public_class, unwitnessed};
use crate::submit_refusal_w50_step::{Fault, needs_history};
use vstd::prelude::*;

verus! {

/// An unrepresentable operation ordinal leaves exactly the history or request diagnosis on the wire.
proof fn unnamed_fault_round_trip(fault: Fault, key: Key, spent: bool, at: Option<u64>)
    ensures
        unwitnessed(public_class(if needs_history(fault) { Cause::IncompleteHistory } else { Cause::InvalidRequest }),
            key, spent, at, false)
            == Some(Fallback::Request(if needs_history(fault) { Request::IncompleteHistory } else { Request::InvalidRequest })),
{
}

/// Neither a spent fork flag nor an unrelated receipt can displace an occupied key.
proof fn occupied_key_precedes_spent_fork(cause: Cause, spent: bool, at: Option<u64>, feature: bool)
    requires public_class(cause) == Class::Conflict,
    ensures unwitnessed(public_class(cause), Key::Occupied, spent, at, feature) == Some(Fallback::Retry(Retry::KeyConflict)),
{
}

proof fn unverifiable_retry_needs_its_position(at: Option<u64>)
    ensures unwitnessed(public_class(Cause::RetryUnverifiable), Key::Unverifiable, false, at, false)
        == match at {
            Some(position) => Some(Fallback::Retry(Retry::RetryUnverifiable(position))),
            None => None,
        },
{
}

/// A point erase must keep its row identity even when every statement is otherwise valid.
fn erased_event_identifies_its_row(
    table: bool, id: usize, transition: bool, replacement: bool, naming: bool,
) {
    let accepted = crate::changes_step::event_evidence(table, true, id, transition, replacement, naming);
    assert(accepted ==> table && id > 0 && transition && replacement && naming);
}

}
