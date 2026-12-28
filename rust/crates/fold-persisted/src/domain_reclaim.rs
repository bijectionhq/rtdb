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
use rtdb_log::{DatabaseLog, PoolLog, ended::LogEnded, physical::{Head, Versioned}, restorable_floor::RestorableFloor};
use rtdb_value::{error::Result, timestamp::Timestamp};
use uuid::Uuid;

use crate::{HeadExtension, catalog::roots::SuccessorSource};

/// What one pass of disposing an ended database reported (SHARD-v2 R1): [`Self::Gone`] once every segment drop settled,
/// cleanup finished and its permanent disposal receipt is published with its key leases past; otherwise [`Self::Pending`],
/// which a later pass finishes (a deferred step, a lease or retention not yet past).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DisposalProgress {
    Gone,
    Pending,
}

/// What the writers of a storage domain tell its passes about a parked database, without opening a writer.
#[async_trait::async_trait]
pub trait DomainFloor: Send + Sync {
    /// The retention floor that `witnessed` permits a pass to publish from the checked parked `head`.
    async fn retention_floor(&self, log: &DatabaseLog, head: &Versioned<Head>, witnessed: WitnessedLower) -> Result<RestorableFloor>;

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

    /// Deletes what `log`'s database's roots retired that nothing current in its lineage still reaches, as of `head`.
    async fn collect(&self, floor: &Arc<dyn DomainFloor>, log: &DatabaseLog, head: &Versioned<Head>) -> Result<()>;

    /// Runs the erase jobs `issuer`'s erase ledger owes, judged on `time`.
    async fn run_erasures(&self, floor: &Arc<dyn DomainFloor>, time: &std::sync::Arc<dyn rtdb_log::RtdbLog>, issuer: Uuid) -> Result<()>;

    /// Records, for each erase of `issuer` past `masked` that has no receipt, that `database` is about to publish `root` over
    /// files written under masks that can lack it. The root stays unpublished on an error.
    async fn owe_root(
        &self, floor: &Arc<dyn DomainFloor>, issuer: Uuid, database: Uuid, root: (u64, [u8; 32]), masked: Option<u64>,
    ) -> Result<()>;

    /// Raises an incident where the suspended `database` keeps its records through `end` within the margin of `erase_by`.
    async fn page_kept_suspension(
        &self, floor: &Arc<dyn DomainFloor>, time: &std::sync::Arc<dyn rtdb_log::RtdbLog>, database: Uuid, end: u64, erase_by: Timestamp,
    );

    /// `database`'s physical removal against its deadlines (SHARD-v2 §5.1 K11). A domain that runs no removal job keeps no
    /// standing, so every database of it is on track and none is throttled.
    fn erasure_behind(&self, database: Uuid) -> Arc<rtdb_catalog::ErasureBehind>;

    /// Drives the disposal of `ended`, a database of `pool` whose log ended by a drop. A domain that disposes of no database
    /// leaves the disposal pending.
    async fn dispose_ended(&self, floor: &Arc<dyn DomainFloor>, pool: &PoolLog, ended: LogEnded) -> Result<DisposalProgress>;
}
