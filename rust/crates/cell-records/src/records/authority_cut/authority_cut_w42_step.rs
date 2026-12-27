//! Which authenticated scan establishes emptiness for each authority family.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

use super::Family;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(crate) struct Scans<T> {
    pub(crate) issuance: T,
    pub(crate) grants: T,
    pub(crate) births: T,
    pub(crate) publications: T,
    pub(crate) revocations: T,
    pub(crate) receipts: T,
    pub(crate) born: T,
    pub(crate) hosts: T,
    pub(crate) lifecycle: T,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(crate) open spec fn evidence<T>(family: Family, scans: Scans<T>) -> T {
    match family {
        Family::Issuance | Family::Ingress | Family::Egress | Family::Relays => scans.issuance,
        Family::Grants => scans.grants,
        Family::Births => scans.births,
        Family::Publications => scans.publications,
        Family::Revocations => scans.revocations,
        Family::Receipts => scans.receipts,
        Family::Writers | Family::Homes => scans.hosts,
        Family::Lifecycle => scans.lifecycle,
        Family::RevocationFolds | Family::Staging | Family::Pins | Family::Tickets
        | Family::HeldAnswers | Family::Logs | Family::Checkpoints | Family::Backups => scans.born,
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == evidence(family, scans)))]
pub(super) fn scan_for<T>(family: Family, scans: Scans<T>) -> T {
    match family {
        Family::Issuance | Family::Ingress | Family::Egress | Family::Relays => scans.issuance,
        Family::Grants => scans.grants,
        Family::Births => scans.births,
        Family::Publications => scans.publications,
        Family::Revocations => scans.revocations,
        Family::Receipts => scans.receipts,
        Family::RevocationFolds | Family::Staging | Family::Pins | Family::Tickets
        | Family::HeldAnswers | Family::Logs | Family::Checkpoints | Family::Backups => scans.born,
        Family::Writers | Family::Homes => scans.hosts,
        Family::Lifecycle => scans.lifecycle,
    }
}
