//! Join planning visibility, read budgets and refusal disclosure.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(crate) enum Basis { Head, Exact(u64) }

pub(crate) enum Reader { Public, Scoped, Unrestricted }

pub(crate) enum Access { Whole, Labels, Hidden }

pub(crate) struct Limits {
    pub scan: usize,
    pub page: Option<u64>,
}

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn selected(at: Option<u64>) -> Basis {
    match at { Some(version) => Basis::Exact(version), None => Basis::Head }
}

pub(crate) open spec fn visible(access: Access) -> bool {
    !(access is Hidden)
}

pub(crate) open spec fn bounded(scan: usize, ceiling: Option<u64>) -> Limits {
    Limits { scan, page: ceiling }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == selected(at),
))]
pub(crate) fn plan_basis(at: Option<u64>) -> Basis {
    match at { None => Basis::Head, Some(version) => Basis::Exact(version) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> visibility == Some(true),
))]
pub(crate) fn governed(visibility: Option<bool>) -> bool {
    match visibility { None => false, Some(governed) => governed }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == visible(access),
))]
pub(crate) fn may_describe(access: Access) -> bool {
    match access { Access::Whole | Access::Labels => true, Access::Hidden => false }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if visible(access) { Some(table) } else { None },
))]
pub(crate) fn definition_key<T>(access: Access, table: T) -> Option<T> {
    if may_describe(access) { Some(table) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match check { Ok(()) => Ok(choice), Err(error) => Err(error) },
))]
pub(crate) fn validated<T, E>(choice: T, check: Result<(), E>) -> Result<T, E> {
    match check { Err(error) => Err(error), Ok(()) => Ok(choice) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> reader is Unrestricted,
))]
pub(crate) fn disclose_work(reader: Reader) -> bool {
    match reader { Reader::Unrestricted => true, Reader::Public | Reader::Scoped => false }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == bounded(scan, page),
))]
pub(crate) fn read_limits(scan: usize, page: Option<u64>) -> Limits {
    Limits { scan, page }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == bounded(scan, None),
))]
pub(crate) fn unbounded_page(scan: usize) -> Limits {
    read_limits(scan, None)
}
