//! SHOW admission, parameter bounds and ordered transaction operands.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn show_statement_rule(named: bool, isolation: bool, session: bool) -> bool {
    named || isolation || session
}

pub open spec fn transaction_setting_rule(snapshot: bool, clock: bool, timezone: bool) -> bool {
    snapshot || clock || timezone
}

pub open spec fn needs_read_rule(isolation: bool, setting: bool) -> bool {
    isolation || setting
}

// lean-link: plan_parameters = RTDB.Query.Parameters.combined
pub open spec fn parameter_bound_rule(bound: usize, next: usize) -> usize {
    if next > bound { next } else { bound }
}
pub open spec fn appended<T>(values: Seq<T>, operand: Option<T>) -> Seq<T> {
    match operand { Some(value) => values.push(value), None => values }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == show_statement_rule(named, isolation, session),
))]
pub(crate) fn show_statement(named: bool, isolation: bool, session: bool) -> bool {
    isolation || named || session
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == transaction_setting_rule(snapshot, clock, timezone),
))]
pub(crate) fn transaction_setting(snapshot: bool, clock: bool, timezone: bool) -> bool {
    clock || timezone || snapshot
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == needs_read_rule(isolation, setting),
))]
pub(crate) fn needs_read(isolation: bool, setting: bool) -> bool {
    setting || isolation
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == parameter_bound_rule(bound, next),
))]
pub(crate) fn parameter_bound(bound: usize, next: usize) -> usize {
    if bound < next { next } else { bound }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == seq![expr],
))]
pub(crate) fn single<T>(expr: T) -> Vec<T> {
    let mut values = Vec::new();
    values.push(expr);
    values
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == appended(values@, operand),
))]
pub(crate) fn append<T>(values: Vec<T>, operand: Option<T>) -> Vec<T> {
    let mut values = values;
    if let Some(value) = operand { values.push(value); }
    values
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == appended(appended(appended(appended(values@, token), time), clock), await_token),
))]
pub(crate) fn read_operands<T>(values: Vec<T>, token: Option<T>, time: Option<T>, clock: Option<T>, await_token: Option<T>) -> Vec<T> {
    let snapshot = append(append(values, token), time);
    append(append(snapshot, clock), await_token)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == appended(appended(appended(values@, system), metadata), asynchronous),
))]
pub(crate) fn write_operands<T>(values: Vec<T>, system: Option<T>, metadata: Option<T>, asynchronous: Option<T>) -> Vec<T> {
    let timed = append(values, system);
    append(append(timed, metadata), asynchronous)
}
