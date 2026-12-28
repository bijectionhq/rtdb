//! Page refusal disclosure and context fields.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
pub(crate) enum Page { Ceiling(u64), FirstRow { limit: u64, needed: u64 } }

#[derive(Clone, Copy)]
pub(crate) enum Field { Limit, Needed }

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn ceiling(page: Page) -> u64 {
    match page { Page::Ceiling(n) => n, Page::FirstRow { limit, .. } => limit }
}

pub(crate) open spec fn disclosed(page: Page) -> Option<u64> {
    match page { Page::Ceiling(_) => None, Page::FirstRow { needed, .. } => Some(needed) }
}

pub(crate) open spec fn decoded(field: Option<Option<u64>>) -> Option<u64> {
    match field { Some(number) => number, None => None }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == Page::Ceiling(limit),
))]
pub(crate) fn private_page(limit: u64) -> Page {
    Page::Ceiling(limit)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (Page::FirstRow { limit, needed }),
))]
pub(crate) fn first_row(limit: u64, needed: u64) -> Page {
    Page::FirstRow { limit, needed }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ceiling(page),
))]
pub(crate) fn page_limit(page: Page) -> u64 {
    match page {
        Page::Ceiling(limit) | Page::FirstRow { limit, .. } => limit,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == disclosed(page),
))]
pub(crate) fn row_bytes(page: Page) -> Option<u64> {
    match page {
        Page::Ceiling(_) => None,
        Page::FirstRow { needed, .. } => Some(needed),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (Field::Limit, ceiling(page)),
))]
pub(crate) fn limit_entry(page: Page) -> (Field, u64) {
    (Field::Limit, page_limit(page))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match disclosed(page) { Some(n) => Some((Field::Needed, n)), None => None },
))]
pub(crate) fn needed_entry(page: Page) -> Option<(Field, u64)> {
    match row_bytes(page) {
        Some(bytes) => Some((Field::Needed, bytes)),
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if field is Limit { limit } else { needed },
))]
pub(crate) fn field_name<T>(field: Field, limit: T, needed: T) -> T {
    match field { Field::Limit => limit, Field::Needed => needed }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == decoded(field),
))]
pub(crate) fn read_limit(field: Option<Option<u64>>) -> Option<u64> {
    match field { None => None, Some(value) => value }
}
