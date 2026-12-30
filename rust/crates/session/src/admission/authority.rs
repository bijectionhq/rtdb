//! The authority that a request was admitted under, and the labels that it may read.
//!
//! `verification/verus/answer_delivery` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use vstd::prelude::*;

use rtdb_trust::authorization::{Authorized, DatabaseTarget};
use rtdb_domain::scope::ScopeFilter;

pub(crate) enum DatabaseAdmission {
    Configured(ScopeFilter),
    Capability(Authorized<DatabaseTarget>),
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl DatabaseAdmission {
    /// A page must pass the check for its original authority, even when that check refuses.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
        requires
            self matches Self::Capability(permit) ==> call_requires(check, (permit,)),
            self is Configured ==> call_requires(configured, ()),
        ensures match self {
            Self::Capability(permit) => call_ensures(check, (permit,), out),
            Self::Configured(_) => call_ensures(configured, (), out),
        },
    ))]
    pub(super) fn check_with<E, F, G>(self, check: F, configured: G) -> Result<(), E>
    where
        F: FnOnce(Authorized<DatabaseTarget>) -> Result<(), E>,
        G: FnOnce() -> Result<(), E>,
    {
        match self {
            Self::Capability(permit) => check(permit),
            Self::Configured(_) => configured(),
        }
    }

    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
        ensures
            *self matches Self::Configured(scope) ==> *out == scope,
            *self matches Self::Capability(permit) ==> *out == permit.scope(),
    ))]
    pub(crate) fn reader_scope(&self) -> &ScopeFilter {
        match self {
            Self::Configured(scope) => scope,
            Self::Capability(permit) => permit.reader_scope(),
        }
    }

    /// This admission as it stands now. A configured scope is asked again where a page is released; the permit of a chain
    /// stands only as `advance` gives it again, and a chain that is refused is not read as an account.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
        requires *self matches Self::Capability(permit) ==> call_requires(advance, (&permit,)),
        ensures
            *self matches Self::Configured(scope) ==> out == Ok::<Self, E>(Self::Configured(scope)),
            *self matches Self::Capability(permit) ==> match out {
                Ok(Self::Capability(next)) =>
                    call_ensures(advance, (&permit,), Ok::<Authorized<DatabaseTarget>, E>(next)),
                Ok(Self::Configured(_)) => false,
                Err(error) => call_ensures(advance, (&permit,), Err::<Authorized<DatabaseTarget>, E>(error)),
            },
    ))]
    pub(crate) fn advanced_by<E, F>(&self, advance: F) -> Result<Self, E>
    where F: FnOnce(&Authorized<DatabaseTarget>) -> Result<Authorized<DatabaseTarget>, E> {
        match self {
            Self::Configured(scope) => Ok(Self::Configured(scope.clone())),
            Self::Capability(permit) => match advance(permit) {
                Ok(next) => Ok(Self::Capability(next)),
                Err(error) => Err(error),
            },
        }
    }
}
