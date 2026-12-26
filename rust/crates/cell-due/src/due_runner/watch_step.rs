//! Admission, retention and age of a shard's outstanding row dues.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn standing(now: i64, until: i64) -> bool { now < until }

pub open spec fn bounded(age: int) -> i64 {
    if age > i64::MAX { i64::MAX } else if age < i64::MIN { i64::MIN } else { age as i64 }
}

pub open spec fn older(a: i64, b: i64) -> i64 { if a > b { a } else { b } }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (row && at > 0),
))]
pub(crate) fn row_due(row: bool, at: i64) -> bool {
    row && at > 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (elapsed is None || elapsed.unwrap() >= period),
))]
pub(crate) fn ask_again(elapsed: Option<u128>, period: u128) -> bool {
    match elapsed { None => true, Some(time) => time >= period }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (known is None || known.unwrap() < at),
))]
pub(crate) fn advances(known: Option<i64>, at: i64) -> bool {
    match known { None => true, Some(time) => time < at }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == standing(now, until),
))]
pub(crate) fn still_standing(now: i64, until: i64) -> bool {
    now < until
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if report is Some { report.unwrap() } else { previous },
))]
pub(crate) fn waiting(report: Option<bool>, previous: bool) -> bool {
    match report { Some(waits) => waits, None => previous }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == bounded(confirmed - deadline),
))]
pub(crate) fn age_at(confirmed: i64, deadline: i64) -> i64 {
    let age = confirmed as i128 - deadline as i128;
    if age > i64::MAX as i128 { i64::MAX }
    else if age < i64::MIN as i128 { i64::MIN }
    else { age as i64 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires window >= 0,
    ensures out == bounded(again + window),
))]
pub(crate) fn heard_until(again: i64, window: i64) -> i64 {
    if again > i64::MAX - window { i64::MAX } else { again + window }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if logs { Some(age) } else { previous },
))]
pub(crate) fn last_log(logs: bool, age: i64, previous: Option<i64>) -> Option<i64> {
    if logs { Some(age) } else { previous }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (row && deadline < at),
))]
pub(crate) fn rediscovered(row: bool, deadline: i64, at: i64) -> bool {
    row && deadline < at
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == older(held, age),
))]
pub(crate) fn oldest(held: i64, age: i64) -> i64 {
    if age > held { age } else { held }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if waits { (old.0, older(old.1, age)) } else { (older(old.0, age), old.1) },
))]
pub(crate) fn record(old: (i64, i64), waits: bool, age: i64) -> (i64, i64) {
    if waits { (old.0, oldest(old.1, age)) } else { (oldest(old.0, age), old.1) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires age >= 0,
    ensures out == age / 60_000,
))]
pub(crate) fn minutes(age: i64) -> i64 {
    age / 60_000
}
