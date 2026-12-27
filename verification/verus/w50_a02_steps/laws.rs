//! Admission and recovery of adapter evidence.

use crate::causes_w50_step::{Cause, Class, Fallback, Key, Request, Retry, public_class, unwitnessed};
use crate::changes_w50_step::complete;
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

/// Full erasures always retain a row identity, even with valid statements.
proof fn erased_event_identifies_its_row(
    table: bool, identified: bool, transition: bool, replacement: bool, naming: bool,
)
    requires complete(table, true, identified, transition, replacement, naming),
    ensures table && identified && transition && replacement && naming,
{
}

}
