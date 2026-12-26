//! What a disposal pass concludes from a finding, from a hold that nobody decided, and from regions that still stand.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the evidence of an uncertified range found.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Found {
    Wait,
    Incident,
    Nothing,
}

/// The wait that an operator is told of.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum WaitTold {
    /// The one that was found.
    Found,
    /// A staging that is not finished. Nothing else keeps a range that was accounted for.
    ForkStaging,
    Unknown,
}

#[cfg(verus_keep_ghost)]
verus! {

/// A range was accounted for, and the verdict still waits.
pub(super) open spec fn is_staged(found: Found, awaits: bool) -> bool { found is Incident && awaits }

}

/// Whether an admission is about this database.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> admitted == database))]
pub(super) fn same_database(admitted: u128, database: u128) -> bool {
    admitted == database
}

/// Whether a finding is the incident that the admission of an unread range is about.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (found is Incident && admitted == database),
))]
pub(super) fn is_admitted_incident(found: Found, admitted: u128, database: u128) -> bool {
    match found {
        Found::Incident => same_database(admitted, database),
        Found::Wait | Found::Nothing => false,
    }
}

/// The wait that a disposal over an uncertified range tells of. `awaits` says that the verdict was to wait.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Found <==> found is Wait,
        out is ForkStaging <==> is_staged(found, awaits),
))]
pub(super) fn wait_told(found: Found, awaits: bool) -> WaitTold {
    match found {
        Found::Wait => WaitTold::Found,
        Found::Incident => if awaits { WaitTold::ForkStaging } else { WaitTold::Unknown },
        Found::Nothing => WaitTold::Unknown,
    }
}

/// Whether a hold waits for the custodian: it is not released yet, and no decision covers it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (waits && !decided)))]
pub(super) fn needs_custodian(decided: bool, waits: bool) -> bool {
    !decided && waits
}

/// Whether a lost region has no recorded destruction.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> regions == 0))]
pub(super) fn is_outstanding(regions: usize) -> bool {
    regions != 0
}
