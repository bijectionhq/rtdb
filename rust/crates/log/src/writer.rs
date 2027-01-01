//! The backend owns writer takeover, ordering, rotation and the outcome of an append.
use rtdb_storage_encoding::coord::{DatabaseId, Lsn, WriterEpoch};

use crate::{adapter_step::{self, Admission}, AppendBatch, CommitProof, LogCursor, MutationError, StorageRefusal, proof::portable};

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Generation {
    epoch: WriterEpoch,
    id: [u8; 24],
}

#[cfg(verus_keep_ghost)]
verus! {
    impl Generation {
        pub closed spec fn observed_epoch(self) -> WriterEpoch { self.epoch }
        pub closed spec fn generation_id(self) -> [u8; 24] { self.id }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Generation {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.observed_epoch() == WriterEpoch(epoch), out.generation_id() == id,
    ))]
    pub(crate) fn observed(epoch: u64, id: [u8; 24]) -> Self {
        Self { epoch: WriterEpoch(epoch), id }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.observed_epoch()))]
    pub fn epoch(self) -> WriterEpoch { self.epoch }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.generation_id()))]
    pub fn bytes(self) -> [u8; 24] { self.id }
}

impl Generation {
    /// The segment that this generation writes. Logkeeper lays a generation out as `version u64 ‖ segment u128`.
    pub fn segment(self) -> logkeeper_contract::SegmentId {
        let segment = adapter_step::segment_bytes(&self.id);
        logkeeper_contract::SegmentId(u128::from_be_bytes(segment))
    }
}

#[derive(Clone, Debug)]
pub struct Claim(pub(crate) logkeeper::Claim);

impl Claim {
    pub fn at(&self) -> Lsn { Lsn(self.0.at().0) }
    pub fn through(&self) -> Lsn { Lsn(self.0.last().0) }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Settlement {
    Admitted,
    Excluded,
    Undecided,
    DeclaredLoss { covered: bool },
}

impl From<logkeeper::Settled> for Settlement {
    fn from(verdict: logkeeper::Settled) -> Self {
        match verdict {
            logkeeper::Settled::Landed => Self::Admitted,
            logkeeper::Settled::NotLanded => Self::Excluded,
            logkeeper::Settled::Undecided => Self::Undecided,
            logkeeper::Settled::LogLost { kept } => Self::DeclaredLoss { covered: kept },
        }
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
pub enum RollReason {
    GenerationChanged,
    Lifetime,
    Capacity,
    Reseal,
}

#[derive(Clone, Debug)]
pub struct VerifiedAppend {
    at: Lsn,
    cursor: LogCursor,
    proof: CommitProof,
}

impl VerifiedAppend {
    pub fn at(&self) -> Lsn { self.at }
    pub fn cursor(&self) -> &LogCursor { &self.cursor }
    pub fn proof(&self) -> &CommitProof { &self.proof }
}

#[must_use]
#[derive(Debug)]
pub enum AppendOutcome {
    Committed(VerifiedAppend),
    Refused(StorageRefusal),
    Unknown(Claim),
    NeedsRoll(RollReason),
}

impl From<logkeeper::AppendOutcome> for AppendOutcome {
    fn from(reply: logkeeper::AppendOutcome) -> Self {
        match reply {
            logkeeper::AppendOutcome::Committed(verified) => Self::Committed(VerifiedAppend {
                at: Lsn(verified.at.0),
                cursor: LogCursor(verified.through_cursor),
                proof: portable(verified.proof),
            }),
            logkeeper::AppendOutcome::Refused(reason) => Self::Refused(reason.into()),
            logkeeper::AppendOutcome::Unknown(claim) => Self::Unknown(Claim(claim)),
            logkeeper::AppendOutcome::NeedsRoll(reason) => Self::NeedsRoll(roll_reason(reason)),
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    reason is GenerationChanged ==> out is GenerationChanged,
    reason is Lifetime ==> out is Lifetime,
    reason is Capacity ==> out is Capacity,
    reason is Reseal ==> out is Reseal,
))]
fn roll_reason(reason: logkeeper::Reason) -> RollReason {
    match reason {
        logkeeper::Reason::GenerationChanged => RollReason::GenerationChanged,
        logkeeper::Reason::Lifetime => RollReason::Lifetime,
        logkeeper::Reason::Capacity => RollReason::Capacity,
        logkeeper::Reason::Reseal => RollReason::Reseal,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> phase is Sealed,
    phase matches logkeeper::Phase::Sealed { through, root } ==> out == Some((through.0, root)),
))]
fn installed_seal(phase: logkeeper::Phase) -> Option<(u64, [u8; 32])> {
    match phase {
        logkeeper::Phase::Sealed { through, root } => Some((through.0, root)),
        logkeeper::Phase::Open { .. } | logkeeper::Phase::Ended { .. } => None,
    }
}

pub struct Writer(pub(crate) logkeeper::Writer);

impl Writer {
    pub fn database(&self) -> DatabaseId { DatabaseId::from_log_number(self.0.log_ref().log.0) }
    pub fn generation(&self) -> Generation {
        let held = self.0.generation();
        Generation::observed(held.seen_at().0, held.bytes())
    }
    pub fn leads(&self) -> bool { self.0.leads() }

    /// Relinquish this writer at the last acknowledged position.
    /// The caller has persisted the image and must observe its installed root before releasing history.
    pub async fn park(&self, through: Lsn, digest: [u8; 32]) -> Result<(), MutationError> {
        if !adapter_step::parkable(digest == [0; 32], through.0) {
            return Err(MutationError::Refused(StorageRefusal::Invalid));
        }
        let parked = self.0.park(logkeeper::Lsn(through.0), digest, None).await?;
        let (position, root) = installed_seal(parked.phase).ok_or(MutationError::Unknown)?;
        adapter_step::parked_as_asked(position, through.0, root == digest)
            .then_some(()).ok_or(MutationError::Unknown)
    }

    /// A generation-bound decision must be reconsidered by the caller after a roll.
    pub async fn append_on(&self, expected: Generation, batch: AppendBatch) -> AppendOutcome {
        let held = self.0.generation();
        match adapter_step::admission(
            batch.database == self.database(), batch.epoch() == expected.epoch(), held.bytes() == expected.bytes(),
        ) {
            Admission::Refused => AppendOutcome::Refused(StorageRefusal::Invalid),
            Admission::Rolled => AppendOutcome::NeedsRoll(RollReason::GenerationChanged),
            Admission::Sent => self.0.append_on(held, logkeeper::Lsn(batch.at.0), batch.payloads).await.into(),
        }
    }

    /// For frames whose meaning survives a change of generation.
    pub async fn append_payloads(&self, batch: AppendBatch) -> AppendOutcome {
        if batch.database != self.database() { return AppendOutcome::Refused(StorageRefusal::Invalid); }
        self.0.append_payloads(logkeeper::Lsn(batch.at.0), batch.payloads).await.into()
    }

    pub async fn settle(&self, claim: &Claim) -> Result<Settlement, MutationError> {
        self.0.settle(&claim.0).await.map(Into::into).map_err(Into::into)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_loss_never_decides_an_unknown_append() {
        for kept in [true, false] {
            let verdict = Settlement::from(logkeeper::Settled::LogLost { kept });
            assert_eq!(verdict, Settlement::DeclaredLoss { covered: kept });
        }
    }
}
