//! What a Clear does with the log of a quarantined database before it reads the end.
//!
//! `verification/verus/quarantine_bound` mounts this file, and its crate verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Bound {
    /// The incident is another one, or the database is not quarantined.
    Refused,
    /// This pool does not have the log.
    Unreadable,
    /// A writer may still append, so the log is taken from it first.
    Take,
    Read,
}

/// `named` says that the incident is of this database, and `marked` that its quarantine names this incident.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Refused <==> !(named && marked),
    out is Read ==> parked,
    out is Take ==> open && !parked,
    named && marked && (parked || open) ==> !(out is Unreadable),
))]
pub(super) fn bound(named: bool, marked: bool, parked: bool, open: bool) -> Bound {
    if !(named && marked) { return Bound::Refused; }
    if parked { return Bound::Read; }
    if open { Bound::Take } else { Bound::Unreadable }
}

/// The recovered reader must have applied the exact tip of the fenced log.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if applied == tip { Some(tip) } else { None },
))]
pub(super) fn verified_bound_step(applied: u64, tip: u64) -> Option<u64> {
    if applied != tip { return None; }
    Some(tip)
}

#[cfg(test)]
mod tests {
    #[test]
    fn neither_a_short_nor_a_later_read_certifies_the_tip() {
        assert_eq!(super::verified_bound_step(4, 5), None);
        assert_eq!(super::verified_bound_step(5, 5), Some(5));
        assert_eq!(super::verified_bound_step(6, 5), None);
    }
}
