#![allow(unexpected_cfgs)]

//! Admission to replay and settlement of a failed refresh.

use rtdb_tx::replay::{SegmentOpening, SegmentStart};
use rtdb_storage_encoding::coord::Lsn;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a refresh does when the keepers report this writer's segment fenced.
#[derive(Clone, Copy)]
pub(super) enum Refresh {
    /// Withdraw the writer and keep the applied prefix.
    Read,
    /// A fenced prefix cannot establish receipt absence or the current masks.
    Current,
    /// An empty segment can still be named by the head when a keeper expires it.
    /// The upcoming append distinguishes expiry from a successor's pre-CAS fence.
    Write,
}

pub(super) enum AfterFailure<E, S> {
    /// Propagate the original failure without reinterpreting it as a fence.
    Stop(E),
    /// Withdraw this writer before exposing the result.
    Withdraw(Result<(), E>),
    /// Ask whether the register still names this exact seat and segment.
    Probe(S),
}

impl Refresh {
    /// A recovering writer cannot answer a current lookup. Only a writer
    /// already serving at entry can defer a fence decision to an append.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == match self {
            Refresh::Current if recovering => None,
            Refresh::Write if !serving => Some(Refresh::Read),
            _ => Some(self),
        },
    ))]
    pub(super) fn start(self, serving: bool, recovering: bool) -> Option<Self> {
        match self {
            Self::Current if recovering => None,
            Self::Write if !serving => Some(Self::Read),
            _ => Some(self),
        }
    }

    /// Only a serving writer exactly at the predecessor can still be
    /// seeing expiry on an empty segment. Carry the observed seat through
    /// to the probe so the caller cannot accidentally select a new one.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == if !fenced || applied is None {
            AfterFailure::Stop(error)
        } else if self is Current {
            AfterFailure::Withdraw(Err(error))
        } else {
            match active {
                Some((start, seat)) if self is Write && applied->Some_0 + 1 == start.genesis().0 =>
                    AfterFailure::Probe(seat),
                _ => AfterFailure::Withdraw(Ok(())),
            }
        },
    ))]
    pub(super) fn failed<E, S>(
        self, error: E, fenced: bool, applied: Option<u64>, active: Option<(SegmentStart, S)>,
    ) -> AfterFailure<E, S> {
        let Some(head) = applied else { return AfterFailure::Stop(error) };
        if !fenced { return AfterFailure::Stop(error); }
        match self {
            Self::Current => AfterFailure::Withdraw(Err(error)),
            Self::Write => match active {
                Some((start, seat)) if matches!(start.opening(Lsn(head)), Some(SegmentOpening::Boundary(_) | SegmentOpening::Beacon)) =>
                    AfterFailure::Probe(seat),
                _ => AfterFailure::Withdraw(Ok(())),
            },
            Self::Read => AfterFailure::Withdraw(Ok(())),
        }
    }
}
