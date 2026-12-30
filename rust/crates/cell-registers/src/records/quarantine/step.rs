//! Which reported equivocation the quarantine record of a database keeps.
//! Verus area `quarantine_record`.

#![allow(unexpected_cfgs)]

use std::cmp::Ordering;

use rtdb_store::register::Ruling;
use rtdb_scalar::lex;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Evidence for the first reported equivocation of a database (`ControlFamily::Quarantine`).
/// The byte strings use Logkeeper's canonical codecs.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), vstd::prelude::verus_verify)]
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(deny_unknown_fields))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct QuarantineRecord {
    pub genesis: Vec<u8>,
    pub held: Option<Vec<u8>>,
    pub sent: Vec<u8>,
    pub status: QuarantineStatus,
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), vstd::prelude::verus_verify)]
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(deny_unknown_fields))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub enum QuarantineStatus {
    Pending,
    Verified(QuarantineBound),
    Accepted { bound: QuarantineBound, successor: [u8; 16] },
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), vstd::prelude::verus_verify)]
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), serde(deny_unknown_fields))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct QuarantineBound {
    pub through: u64,
    pub seal: Vec<u8>,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl QuarantineRecord {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == !(self.status is Accepted)))]
    pub fn active(&self) -> bool {
        match self.status {
            QuarantineStatus::Accepted { .. } => false,
            QuarantineStatus::Pending | QuarantineStatus::Verified(_) => true,
        }
    }
}

/// Records `incident`, unless an incident is open, or one of the same segment was accepted.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
    Ruling::Keep => held matches Some(held) && (!(held.status is Accepted) || held.genesis@ == incident.genesis@),
    Ruling::Write(next) => {
        &&& next == incident
        &&& held matches Some(held) ==> held.status is Accepted && held.genesis@ != incident.genesis@
    },
    Ruling::Refuse(_) => false,
}))]
pub(super) fn recording<'a, R>(held: Option<&QuarantineRecord>, incident: &'a QuarantineRecord) -> Ruling<&'a QuarantineRecord, R> {
    match held {
        None => Ruling::Write(incident),
        Some(held) => {
            if held.active() { return Ruling::Keep; }
            match lex::compare(held.genesis.as_slice(), incident.genesis.as_slice()) {
                Ordering::Equal => Ruling::Keep,
                Ordering::Less | Ordering::Greater => Ruling::Write(incident),
            }
        }
    }
}
