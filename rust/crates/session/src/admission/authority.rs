//! The authority that a request was admitted under, and the labels that it may read.
//!
//! `verification/verus/answer_delivery` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use rtdb_auth::{Authorized, DatabaseTarget};
use rtdb_value::labels::ReaderScope;

pub(crate) enum DatabaseAdmission {
    Configured(ReaderScope),
    Capability(Authorized<DatabaseTarget>),
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl DatabaseAdmission {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            *self matches Self::Configured(scope) ==> *out == *scope,
            *self matches Self::Capability(permit) ==> *out == permit.scope(),
    ))]
    pub(crate) fn reader_scope(&self) -> &ReaderScope {
        match self {
            Self::Configured(scope) => scope,
            Self::Capability(permit) => permit.reader_scope(),
        }
    }
}
