//! What the retained log and the kept evidence leave to an append of each class. `verification/verus/log_headroom` mounts this
//! file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::log_headroom::{Rung, stock};
#[cfg(verus_keep_ghost)]
use super::log_headroom::stocked;

#[derive(Clone, Copy)]
pub(super) struct LogBudget {
    pub(super) byte_limit: Option<u64>,
    /// The charges of every record the acknowledged prefix holds above the log floor, plus the groups prepared since.
    pub(super) retained_bytes: u64,
    /// Too few keepers have space for a quorum. They refuse every append once little is left, and the writer still needs
    /// what is left to publish and roll.
    pub(super) crowded: bool,
    /// The evidence kept below the history floor is within its limit. Past it new client work waits, because the evidence
    /// answers retries and cannot go before their horizon. A retry of decided work appends nothing and is not held back.
    pub(super) evidence_has_room: bool,
    /// The erasure records appended since the evidence had room, against the reserve of `cut_evidence::spent_past_limit`.
    pub(super) erasures_past_limit: u64,
}

/// The class an append is admitted under, from the lowest ceiling to the highest.
/// Each class leaves the headroom between its ceiling and the next ones to work only those classes append.
#[derive(Clone, Copy)]
pub(super) enum LogAppend {
    /// A client's command.
    Client,
    /// Client work in which every record passes `cut_evidence::takes_reserve`: it is only erasure, or its submit also erases
    /// stored versions. It has the client's log ceiling and a reserve of its own past the evidence limit.
    Erasure { records: u64 },
    /// A setting that can be changed later: no publication, revocation or erasure waits for it.
    Deferrable,
    /// Work the writer owes that settles nothing.
    Control,
    /// Releases of fork, pin and lineage holds.
    Settlement,
    /// The publication and cut records that let the keepers trim the retained log.
    Flush,
}

/// What an append waits for.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Short {
    /// A flush that lets the keepers trim the log.
    Log,
    /// The end of kept evidence.
    Evidence,
}

#[cfg(verus_keep_ghost)]
verus! {

impl LogAppend {
    /// Whether the append can wait, because the writer does not owe it.
    pub(super) open spec fn waits(self) -> bool { self is Client || self is Erasure || self is Deferrable }

    pub(super) open spec fn on(self) -> Rung {
        match self {
            Self::Client | Self::Erasure { .. } => Rung::Client,
            Self::Deferrable | Self::Control => Rung::Control,
            Self::Settlement => Rung::Settlement,
            Self::Flush => Rung::Flush,
        }
    }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl LogAppend {
    /// The class of a group without client work, by what its first record holds. A record that lets the keepers trim the log goes
    /// under the highest ceiling whatever else it holds, and a setting waits only where the record holds nothing that is owed.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Flush == flush,
        out is Settlement == (!flush && settlement),
        out.waits() == (!flush && !settlement && deferrable),
        !(out is Client || out is Erasure),
    ))]
    pub(super) fn owed(flush: bool, settlement: bool, deferrable: bool) -> Self {
        if flush {
            Self::Flush
        } else if settlement {
            Self::Settlement
        } else if deferrable {
            Self::Deferrable
        } else {
            Self::Control
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.on()))]
    pub(super) fn rung(self) -> Rung {
        match self {
            Self::Client | Self::Erasure { .. } => Rung::Client,
            Self::Deferrable | Self::Control => Rung::Control,
            Self::Settlement => Rung::Settlement,
            Self::Flush => Rung::Flush,
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.waits()))]
    fn can_wait(self) -> bool {
        match self {
            Self::Client | Self::Erasure { .. } | Self::Deferrable => true,
            Self::Control | Self::Settlement | Self::Flush => false,
        }
    }

    /// The records that may draw on the reserve of erasures, or nothing for any other work.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Some <==> self is Erasure,
        self matches Self::Erasure { records } ==> out == Some(records),
    ))]
    pub(super) fn erasures(self) -> Option<u64> {
        match self {
            Self::Erasure { records } => Some(records),
            Self::Client | Self::Deferrable | Self::Control | Self::Settlement | Self::Flush => None,
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl LogBudget {
    /// The budget once a group of `bytes` is appended. `bytes` is nothing if their sum has no number. `past` is the count of
    /// erasures past the evidence limit that the group would leave, or nothing if the evidence has no room for it.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
        Ok(next) => {
            &&& bytes matches Some(sum) && stocked(self.byte_limit, self.retained_bytes, sum, append.on()) == Some(next.retained_bytes as int)
            &&& append.waits() ==> !self.crowded && past == Some(next.erasures_past_limit)
            &&& !append.waits() ==> next.erasures_past_limit == self.erasures_past_limit
            &&& next.byte_limit == self.byte_limit
            &&& next.crowded == self.crowded
            &&& next.evidence_has_room == self.evidence_has_room
        },
        Err(Short::Evidence) => append.waits() && !self.crowded && past is None,
        Err(Short::Log) => append.waits() && self.crowded
            || !(bytes matches Some(sum) && stocked(self.byte_limit, self.retained_bytes, sum, append.on()) is Some),
    }))]
    pub(super) fn taking(self, bytes: Option<u64>, past: Option<u64>, append: LogAppend) -> Result<Self, Short> {
        if self.crowded && append.can_wait() { return Err(Short::Log); }
        let erasures_past_limit = if append.can_wait() {
            match past {
                Some(count) => count,
                None => return Err(Short::Evidence),
            }
        } else {
            self.erasures_past_limit
        };
        let Some(bytes) = bytes else { return Err(Short::Log) };
        match stock(self.byte_limit, self.retained_bytes, bytes, append.rung()) {
            Some(retained_bytes) => Ok(Self { retained_bytes, erasures_past_limit, ..self }),
            None => Err(Short::Log),
        }
    }
}
