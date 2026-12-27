//! Genesis declaration identity, signed terms and pending creation.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) struct Birth {
    pub same_name: bool,
    pub mutable: bool,
    pub standalone: bool,
    pub same_access: bool,
    pub same_statement: bool,
    pub provisioned: bool,
    pub forked: bool,
    pub successor: bool,
}

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn identifies(id: bool, name: bool) -> bool {
    name && id
}

pub open spec fn terms(access: bool, statement: bool) -> bool {
    statement && access
}

pub open spec fn selected<T>(exact: bool, record: T) -> Option<T> {
    if !exact { None } else { Some(record) }
}

pub open spec fn unfinished<T>(created: bool, database: T) -> Result<T, ()> {
    if !created { Ok(database) } else { Err(()) }
}

pub(crate) open spec fn genesis(birth: Birth) -> bool {
    birth.mutable && birth.standalone && birth.same_name
        && terms(birth.same_access, birth.same_statement)
        && !(birth.provisioned || birth.forked || birth.successor)
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> genesis(birth),
))]
pub(crate) fn matches_birth(birth: Birth) -> bool {
    birth.same_name && birth.mutable && birth.standalone
        && exact_terms(birth.same_access, birth.same_statement)
        && !birth.provisioned && !birth.forked && !birth.successor
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == selected(unfinished(created, pool) is Ok, pool),
))]
pub(crate) fn awaited<T>(created: bool, pool: T) -> Option<T> {
    match pending(created, pool) {
        Ok(target) => Some(target),
        Err(()) => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (declared == requested),
))]
pub(crate) fn same_database(declared: u128, requested: u128) -> bool {
    declared == requested
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (actual@ == expected@),
))]
pub(crate) fn same_name(actual: &str, expected: &str) -> bool {
    actual == expected
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> identifies(id, name),
))]
pub(crate) fn check_access(id: bool, name: bool) -> bool {
    id && name
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> terms(access, statement),
))]
pub(crate) fn exact_terms(access: bool, statement: bool) -> bool {
    access && statement
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == selected(exact, record),
))]
pub(crate) fn declaration<T>(exact: bool, record: T) -> Option<T> {
    if exact { Some(record) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (actual@ == requested@),
))]
pub(crate) fn in_pool(actual: &str, requested: &str) -> bool {
    actual == requested
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match found { Some(record) => Ok(record), None => Err(()) },
))]
pub(crate) fn required<T>(found: Option<T>) -> Result<T, ()> {
    match found { Some(record) => Ok(record), None => Err(()) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == unfinished(created, database),
))]
pub(crate) fn pending<T>(created: bool, database: T) -> Result<T, ()> {
    if created { Err(()) } else { Ok(database) }
}
