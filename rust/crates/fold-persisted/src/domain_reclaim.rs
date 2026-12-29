//! The port through which the writers of a storage domain ask for its collection and erase passes, and what they tell a pass
//! about a parked database.
//!
//! The writer asks and the executor of physical erasure answers. Neither names the other: both take this contract, which stands
//! below them beside [`SuccessorSource`].

use std::sync::Arc;

use rtdb_budget::memory::MemoryBudget;
use rtdb_domain::lapse::WitnessedLower;
use crate::obligations::DueReporter;
use rtdb_erase_ledger::{erase_ledger::MaskingMarks, retirement::Windows};
use rtdb_frame_evidence::frame_facts::FrameFacts;
use rtdb_keys::lineage::LineageSecrets;
use rtdb_log::{DurableRoot, RtdbLog, State};
use rtdb_reclaim_ledger::collection::DisposalEnd;
use rtdb_storage_encoding::coord::Lsn;
use rtdb_value::{error::Result, timestamp::Timestamp};
use uuid::Uuid;

use crate::{HeadExtension, catalog::roots::SuccessorSource, restorable_floor::RestorableFloor};

/// What one pass of disposing an ended database reported (SHARD-v2 R1): [`Self::Gone`] once every segment drop settled,
/// cleanup finished and its permanent disposal receipt is published with its key leases past; otherwise [`Self::Pending`],
/// which a later pass finishes (a deferred step, a lease or retention not yet past).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DisposalProgress {
    Gone,
    Pending,
}

/// A database that ended by its drop, for its disposal.
///
/// The state of the log proves where a log ended, and never why. That it was a drop, and what may still be read, is the word of
/// the standing that the caller read.
///
/// ```compile_fail
/// use rtdb_fold_persisted::domain_reclaim::EndedDatabase;
/// let ended = EndedDatabase { database: uuid::Uuid::nil(), ending: rtdb_reclaim_ledger::collection::DisposalEnd::Unborn,
///     last_masking: rtdb_storage_encoding::coord::Lsn(0), retain_until: None };
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct EndedDatabase {
    database: Uuid,
    ending: DisposalEnd,
    last_masking: Lsn,
    retain_until: Option<Timestamp>,
}

impl From<EndedDatabase> for rtdb_frame_evidence::ended::EndedIssuer {
    fn from(ended: EndedDatabase) -> Self { Self::attested(ended.database) }
}

impl EndedDatabase {
    /// `None` where `state`, the state of the log of `database`, does not show the end that `ending` names: a drop needs a log
    /// that was closed at that position, and a database that was never born has no log. A declared loss is no drop.
    pub fn checked(
        database: Uuid, state: Option<&State>, ending: DisposalEnd, last_masking: Lsn, retain_until: Option<Timestamp>,
    ) -> Option<Self> {
        use crate::obligations::disposal_step::{Claim, LogEnd, attested};

        let claim = match ending {
            DisposalEnd::Dropped { end } | DisposalEnd::UnsealedFork { end } => Claim::ClosedAt(end),
            DisposalEnd::Unborn => Claim::Unborn,
            DisposalEnd::DeclaredLoss => Claim::Loss,
        };
        let log = match state {
            Some(State::Closed { through }) => LogEnd::Closed(through.0),
            Some(State::Writing(_) | State::Parked { .. } | State::Lost { .. }) => LogEnd::Other,
            None => LogEnd::Missing,
        };
        attested(claim, log).then_some(Self { database, ending, last_masking, retain_until })
    }

    pub fn database(&self) -> Uuid { self.database }

    pub fn ending(&self) -> DisposalEnd { self.ending }

    /// The last record that hides older ones. No later record of the log does.
    pub fn last_masking(&self) -> Lsn { self.last_masking }

    pub fn retain_until(&self) -> Option<Timestamp> { self.retain_until }
}

/// What the writers of a storage domain tell its passes about a parked database, without opening a writer.
#[async_trait::async_trait]
pub trait DomainFloor: Send + Sync {
    /// The retention floor that `witnessed` permits a pass to publish for the parked `database`, whose log goes on from `root`.
    async fn retention_floor(
        &self, log: &dyn RtdbLog, database: Uuid, root: &DurableRoot, witnessed: WitnessedLower,
    ) -> Result<RestorableFloor>;

    /// Arms what a pass leaves to do, in a domain whose pool keeps timers.
    fn due_reporter(&self) -> Option<&Arc<dyn DueReporter>>;

    /// The masking register that the domain's hosted admission takes.
    fn masking_marks(&self) -> Option<&MaskingMarks>;

    fn frame_facts(&self) -> &'static dyn FrameFacts;

    fn head_codec(&self) -> &'static dyn HeadExtension;
}

/// The clocks, the memory and the secrets that a domain's passes share with its writers.
#[derive(Clone)]
pub struct PassResources {
    pub cache_bytes: u64,
    pub memory: Arc<MemoryBudget>,
    pub buffer_bytes: usize,
    pub monotonic: Arc<dyn bijection_effects::Monotonic>,
    pub wall: Arc<dyn bijection_effects::WallClock>,
    pub lineage_secrets: Arc<dyn LineageSecrets>,
}

/// The domain's collection and erase passes, as its writers ask for them, and the successors its erase jobs recorded, which every
/// database's heads and jobs read its files through. Each call names the [`DomainFloor`] that answers for a parked database, so
/// a pass never calls back into the writer that asked.
#[async_trait::async_trait]
pub trait DomainReclaim: SuccessorSource {
    /// Admits the exact catalog after its pending hold is installed.
    async fn admit_pending(&self, floor: &Arc<dyn DomainFloor>, db: Uuid, through: u64, digest: [u8; 32]) -> Result<()>;

    fn erase_retirement_windows(&self) -> Option<Windows>;

    /// Deletes what the roots of `database` retired that nothing current in its lineage still reaches. The pass reads the state
    /// of the log itself.
    async fn collect(&self, floor: &Arc<dyn DomainFloor>, log: &Arc<dyn RtdbLog>, database: Uuid) -> Result<()>;

    /// Runs the erase jobs `issuer`'s erase ledger owes, judged on `time`.
    /// [`crate::errors::ERASE_MEMBER_UNRESOLVED`] means unit postings still wait for a living family member.
    async fn run_erasures(&self, floor: &Arc<dyn DomainFloor>, time: &Arc<dyn RtdbLog>, issuer: Uuid) -> Result<()>;

    /// Records, for each erase of `issuer` past `masked` that has no receipt, that `database` is about to publish `root` over
    /// files written under masks that can lack it. The root stays unpublished on an error.
    async fn owe_root(
        &self, floor: &Arc<dyn DomainFloor>, issuer: Uuid, database: Uuid, root: (u64, [u8; 32]), masked: Option<u64>,
    ) -> Result<()>;

    /// Raises an incident where the suspended `database` keeps its records through `end` within the margin of `erase_by`.
    async fn page_kept_suspension(
        &self, floor: &Arc<dyn DomainFloor>, time: &Arc<dyn RtdbLog>, database: Uuid, end: u64, erase_by: Timestamp,
    );

    /// `database`'s physical removal against its deadlines (SHARD-v2 §5.1 K11). A domain that runs no removal job keeps no
    /// standing, so every database of it is on track and none is throttled.
    fn erasure_behind(&self, database: Uuid) -> Arc<rtdb_catalog::ErasureBehind>;

    /// Drives the disposal of `ended`, whose log ended by a drop. A domain that disposes of no database
    /// leaves the disposal pending.
    async fn dispose_ended(&self, floor: &Arc<dyn DomainFloor>, log: &Arc<dyn RtdbLog>, ended: EndedDatabase) -> Result<DisposalProgress>;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_log_closed_at_the_named_position_was_dropped_there() {
        let ended = |state: Option<State>, ending| EndedDatabase::checked(Uuid::from_u128(1), state.as_ref(), ending, Lsn(0), None).is_some();
        let dropped = DisposalEnd::Dropped { end: 7 };
        assert!(ended(Some(State::Closed { through: Lsn(7) }), dropped));
        assert!(!ended(Some(State::Closed { through: Lsn(8) }), dropped));
        assert!(!ended(Some(State::Lost { through: Lsn(7) }), dropped));
        assert!(!ended(Some(State::Parked { through: Lsn(7), digest: [1; 32] }), dropped));
        assert!(!ended(None, dropped));
        assert!(ended(None, DisposalEnd::Unborn));
        assert!(!ended(Some(State::Closed { through: Lsn(0) }), DisposalEnd::Unborn));
        assert!(!ended(Some(State::Lost { through: Lsn(7) }), DisposalEnd::DeclaredLoss));
    }
}
