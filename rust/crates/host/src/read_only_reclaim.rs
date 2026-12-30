//! The reclaim of a process that only reads its storage domain.

use std::sync::Arc;

use rtdb_catalog::Successors;
use rtdb_fold_contract::domain_reclaim::DisposalProgress;
use rtdb_fold_persisted::{
    catalog::{roots::{FollowedSuccessors, SuccessorSource}, successors::ReadOnlySuccessors},
    domain_reclaim::{DomainFloor, DomainReclaim, EndedDatabase},
};
use rtdb_unit_store::unit_store::UnitStore;
use rtdb_value::{error::Result, timestamp::Timestamp};
use uuid::Uuid;

/// The reclaim of a process that reads a storage domain and never deletes from it, a read follower: it follows a
/// database's successors as every reader does, and refuses to collect or erase, which only the writing node does.
pub(crate) struct ReadOnlyReclaim {
    reach: ReadOnlySuccessors,
}

impl ReadOnlyReclaim {
    pub(crate) fn new() -> Self {
        Self { reach: ReadOnlySuccessors }
    }
}

impl Default for ReadOnlyReclaim {
    fn default() -> Self { Self::new() }
}

#[async_trait::async_trait]
impl DomainReclaim for ReadOnlyReclaim {
    async fn admit_pending(&self, _: &Arc<dyn DomainFloor>, _: Uuid, _: u64, _: [u8; 32]) -> Result<()> {
        Err(rtdb_value::error::Anomaly::from_code(rtdb_cell_registers::errors::READ_ONLY_DOMAIN, "A read follower cannot publish roots"))
    }

    async fn collect(&self, _: &Arc<dyn DomainFloor>, _: &Arc<dyn rtdb_log::RtdbLog>, _: Uuid) -> Result<()> {
        Err(rtdb_value::error::Anomaly::from_code(rtdb_cell_registers::errors::READ_ONLY_DOMAIN, "A read follower never collects its storage domain"))
    }

    async fn run_erasures(&self, _: &Arc<dyn DomainFloor>, _: &std::sync::Arc<dyn rtdb_log::RtdbLog>, _: Uuid) -> Result<()> {
        Err(rtdb_value::error::Anomaly::from_code(rtdb_cell_registers::errors::READ_ONLY_DOMAIN, "A read follower never runs erase jobs"))
    }

    async fn owe_root(&self, _: &Arc<dyn DomainFloor>, _: Uuid, _: Uuid, _: (u64, [u8; 32]), _: Option<u64>) -> Result<()> {
        Err(rtdb_value::error::Anomaly::from_code(rtdb_cell_registers::errors::READ_ONLY_DOMAIN, "A read follower cannot publish roots"))
    }

    /// A read follower holds no writer seat, so it keeps no segment.
    async fn page_kept_suspension(&self, _: &Arc<dyn DomainFloor>, _: &std::sync::Arc<dyn rtdb_log::RtdbLog>, _: Uuid, _: u64, _: Timestamp) {}

    fn erase_retirement_windows(&self) -> Option<rtdb_domain::erase_retirement::Windows> { None }

    /// The standing only throttles writes, and a read follower admits none.
    fn erasure_behind(&self, _: Uuid) -> Arc<rtdb_catalog::ErasureBehind> { Arc::default() }

    async fn dispose_ended(&self, _: &Arc<dyn DomainFloor>, _: &Arc<dyn rtdb_log::RtdbLog>, _: EndedDatabase) -> Result<DisposalProgress> {
        Err(rtdb_value::error::Anomaly::from_code(rtdb_cell_registers::errors::READ_ONLY_DOMAIN, "A read follower disposes of no database"))
    }
}

impl SuccessorSource for ReadOnlyReclaim {
    fn followed_successors(&self, store: Arc<UnitStore>, units: UnitStore, database: Uuid) -> Arc<dyn FollowedSuccessors> {
        self.reach.followed_successors(store, units, database)
    }

    fn successors_through(&self, store: Arc<UnitStore>, units: UnitStore, database: Uuid, chain: &[Uuid]) -> Arc<dyn Successors> {
        self.reach.successors_through(store, units, database, chain)
    }
}
