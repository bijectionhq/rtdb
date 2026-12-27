//! A retry may reuse only the suspension plan for this database and retry key.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn same_order(database: bool, retry: bool) -> bool {
    retry && database
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> same_order(database, retry)))]
pub(super) fn reuse_plan(database: bool, retry: bool) -> bool {
    database && retry
}
