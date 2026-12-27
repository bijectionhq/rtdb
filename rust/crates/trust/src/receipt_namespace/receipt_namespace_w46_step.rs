//! The domain and ordered fields of a receipt owner, before length framing and hashing.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Owner<T> {
    Account { name: T, incarnation: T },
    Member { cell: T, subject: T },
    Oidc { issuer: T, subject: T },
    Named { name: T },
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Domain {
    Local,
    Db,
    Oidc,
    Named,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn has_domain<T>(owner: Owner<T>, tag: Domain) -> bool {
    match tag {
        Domain::Local => owner is Account,
        Domain::Db => owner is Member,
        Domain::Oidc => owner is Oidc,
        Domain::Named => owner is Named,
    }
}

pub(super) open spec fn has_fields<T>(owner: Owner<T>, first: T, second: Option<T>) -> bool {
    match owner {
        Owner::Account { name, incarnation } => first == name && second == Some(incarnation),
        Owner::Member { cell, subject } => first == cell && second == Some(subject),
        Owner::Oidc { issuer, subject } => first == issuer && second == Some(subject),
        Owner::Named { name } => first == name && second == None,
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures has_domain(*owner, out)))]
pub(super) fn domain<T>(owner: &Owner<T>) -> Domain {
    match owner {
        Owner::Account { .. } => Domain::Local,
        Owner::Member { .. } => Domain::Db,
        Owner::Oidc { .. } => Domain::Oidc,
        Owner::Named { .. } => Domain::Named,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        has_fields(owner, out.0, out.1),
        (out.1 is None) <==> (owner is Named),
))]
pub(super) fn fields<T>(owner: Owner<T>) -> (T, Option<T>) {
    match owner {
        Owner::Account { name, incarnation } => (name, Some(incarnation)),
        Owner::Member { cell, subject } => (cell, Some(subject)),
        Owner::Oidc { issuer, subject } => (issuer, Some(subject)),
        Owner::Named { name } => (name, None),
    }
}
