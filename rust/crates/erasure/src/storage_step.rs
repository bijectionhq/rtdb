//! Routing for deadline copies, purge sources and unresolved ledger incidents.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn confirmed<E>(sweep: Result<bool, E>) -> bool {
    sweep == Ok(true)
}

pub open spec fn report_at(position: u64, swept: bool) -> Option<u64> {
    if swept { None } else { Some(position) }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> copies is Some,
))]
pub(crate) fn keeps_copies<T>(copies: Option<T>) -> bool {
    copies.is_some()
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match copies { Some(c) => Ok(c), None => Err(absent) },
))]
pub(crate) fn deadline_source<T, A>(copies: Option<T>, absent: A) -> Result<T, A> {
    match copies { Some(source) => Ok(source), None => Err(absent) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match marks { Some(m) => Some((m, store)), None => None },
))]
pub(crate) fn archive_inputs<M, S>(marks: Option<M>, store: S) -> Option<(M, S)> {
    match marks { Some(m) => Some((m, store)), None => None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match marks { Some(m) => Ok(m), None => Err(domain) },
))]
pub(crate) fn purge_source<M, D>(marks: Option<M>, domain: D) -> Result<M, D> {
    match marks { Some(m) => Ok(m), None => Err(domain) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (positions, false),
))]
pub(crate) fn unmarked<T>(positions: T) -> (T, bool) {
    (positions, false)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (ledger_error || lost),
))]
pub(crate) fn ledger_short(ledger_error: bool, lost: bool) -> bool {
    lost || ledger_error
}

/// What a short ledger is still told for. A sweep that may have begun explains each missing entry.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        swept ==> out is None,
        !swept ==> out == short,
))]
pub(crate) fn unexplained<T>(short: Option<T>, swept: bool) -> Option<T> {
    if swept { None } else { short }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match message { Some(m) => m, None => empty },
))]
pub(crate) fn refusal<T>(message: Option<T>, empty: T) -> T {
    match message { Some(text) => text, None => empty }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match mark { Some(position) => position, None => None },
))]
pub(crate) fn silence(mark: Option<Option<u64>>) -> Option<u64> {
    match mark { Some(position) => position, None => None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == confirmed(sweep),
))]
pub(crate) fn sweep_confirmed<E>(sweep: Result<bool, E>) -> bool {
    matches!(sweep, Ok(true))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == report_at(position, swept),
))]
pub(crate) fn silent_incident(position: u64, swept: bool) -> Option<u64> {
    if !swept { Some(position) } else { None }
}
