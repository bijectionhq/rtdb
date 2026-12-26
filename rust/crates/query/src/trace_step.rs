//! Cursor span transitions, evidence routing and trace reservations.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn reserved(name: usize) -> int {
    name as int + 2048
}

pub open spec fn capped(a: usize, b: usize) -> int {
    if a as int + b > usize::MAX { usize::MAX as int } else { a as int + b }
}

pub open spec fn opening(started: bool) -> (bool, bool) {
    (true, started == false)
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out { Some(n) => n == reserved(name), None => reserved(name) > usize::MAX },
))]
pub(crate) fn cursor_bytes(name: usize) -> Option<usize> {
    if name > usize::MAX - 2048 { None } else { Some(name + 2048) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == capped(schema, table),
))]
pub(crate) fn scan_bytes(schema: usize, table: usize) -> usize {
    if schema > usize::MAX - table { usize::MAX } else { schema + table }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == capped(extra, 1024),
))]
pub(crate) fn name_bytes(extra: usize) -> usize {
    if extra > usize::MAX - 1024 { usize::MAX } else { extra + 1024 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == opening(started),
))]
pub(crate) fn start_span(started: bool) -> (bool, bool) {
    (true, !started)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == bytes as u64,
))]
pub(crate) fn peak(bytes: usize) -> u64 {
    bytes as u64
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> root is Some,
))]
pub(crate) fn operator_budget<T>(root: Option<T>) -> bool {
    root.is_some()
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if left { lhs } else { rhs },
))]
pub(crate) fn build_side<T>(left: bool, lhs: T, rhs: T) -> T {
    if left { lhs } else { rhs }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match (span, evidence) { (Some(s), Some(e)) => Some((s, e)), _ => None },
))]
pub(crate) fn attribute_target<S, E>(span: Option<S>, evidence: Option<E>) -> Option<(S, E)> {
    match (span, evidence) {
        (Some(s), Some(e)) => Some((s, e)),
        _ => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match batch { Ok(rows) => Some(rows), Err(_) => None },
))]
pub(crate) fn pull_rows<E>(batch: Result<Option<usize>, E>) -> Option<Option<usize>> {
    match batch { Ok(rows) => Some(rows), Err(_) => None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@[0] == build, out@[1] == probe,
))]
pub(crate) fn estimates(build: Option<u64>, probe: Option<u64>) -> [Option<u64>; 2] {
    [build, probe]
}
