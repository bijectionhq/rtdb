//! Standalone parked-database retention-floor reader independent of the writer pipeline and opener.
//!
//! Collection and erasure passes need to inspect a parked database's retention floor and domain metadata without
//! constructing a writer or calling back into the database opener.

#[path = "parked_floor_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod parked_floor_step;
use parked_floor_step as step;

use std::{sync::Arc, time::Duration};

use rtdb_budget::memory::MemoryBudget;
use bijection_effects::{Monotonic, WallClock};
use rtdb_erase_ledger::erase_ledger::{ErasureReader, MaskingMarks};
use rtdb_fold_contract::restorable_floor::RestorableFloor;
use rtdb_fold_persisted::{
    catalog::{PageCache, roots::{Catalogs, ColdHead, SuccessorSource, open_cold_head}},
    domain_reclaim::DomainFloor,
    durable_roots::{ColdImage, StoredRoots},
    meta::HeadLimits,
};
use rtdb_frame_evidence::frame_facts::FrameFacts;
use rtdb_keys::{KeyService, lineage::LineageSecrets, names::LineageId};
use rtdb_domain::storage_domain::StorageDomain;
use rtdb_domain::lapse::WitnessedLower;
use rtdb_unit_store::birth_records;
use uuid::Uuid;
use rtdb_log::{DurableRoot, RtdbLog, StorageRefusal};
use rtdb_observe::IncidentSink;
use rtdb_unit_store::cache_budget::CacheBudget;
use rtdb_unit_store::{cache::BufferPool, unit_store::UnitStore};
use crate::{retention::RetentionSnapshot, standing::{Phase, Standings}};
use rtdb_value::{
    error::{Anomaly, Result},
};

/// Inputs required to construct a standalone [`ParkedFloor`] reader without a writer or opener.
pub struct ParkedFloorParts {
    pub domain: StorageDomain,
    pub units: UnitStore,
    pub store: Arc<UnitStore>,
    pub keys: Arc<dyn KeyService>,
    pub incidents: Arc<dyn IncidentSink>,
    pub monotonic: Arc<dyn Monotonic>,
    pub wall: Arc<dyn WallClock>,
    pub memory: Arc<MemoryBudget>,
    pub cache_bytes: u64,
    pub buffer_bytes: usize,
    pub buffer_budget: Arc<CacheBudget>,
    pub page_cache: Arc<PageCache>,
    pub lineage_secrets: Arc<dyn LineageSecrets>,
    pub fold_meta_limits: HeadLimits,
    pub successors: Arc<dyn SuccessorSource>,
    pub masking_marks: Option<MaskingMarks>,
    pub due_reporter: Option<Arc<dyn rtdb_fold_contract::obligations::DueReporter>>,
    pub frame_facts: &'static dyn FrameFacts,
    pub head_codec: &'static dyn rtdb_fold_persisted::HeadExtension,
    pub standings: Arc<dyn Standings>,
}

/// Passive reader of a parked database's retention floor and storage-domain metadata,
/// constructible independently of the database opener and the writer pipeline.
#[derive(Clone)]
pub struct ParkedFloor {
    domain: StorageDomain,
    units: UnitStore,
    store: Arc<UnitStore>,
    keys: Arc<dyn KeyService>,
    incidents: Arc<dyn IncidentSink>,
    monotonic: Arc<dyn Monotonic>,
    wall: Arc<dyn WallClock>,
    memory: Arc<MemoryBudget>,
    cache_bytes: u64,
    buffer_bytes: usize,
    buffer_budget: Arc<CacheBudget>,
    page_cache: Arc<PageCache>,
    lineage_secrets: Arc<dyn LineageSecrets>,
    fold_meta_limits: HeadLimits,
    successors: Arc<dyn SuccessorSource>,
    masking_marks: Option<MaskingMarks>,
    due_reporter: Option<Arc<dyn rtdb_fold_contract::obligations::DueReporter>>,
    frame_facts: &'static dyn FrameFacts,
    head_codec: &'static dyn rtdb_fold_persisted::HeadExtension,
    standings: Arc<dyn Standings>,
}

impl ParkedFloor {
    pub fn new(parts: ParkedFloorParts) -> Self {
        let ParkedFloorParts {
            domain,
            units,
            store,
            keys,
            incidents,
            monotonic,
            wall,
            memory,
            cache_bytes,
            buffer_bytes,
            buffer_budget,
            page_cache,
            lineage_secrets,
            fold_meta_limits,
            successors,
            masking_marks,
            due_reporter,
            frame_facts,
            head_codec,
            standings,
        } = parts;
        Self {
            domain,
            units,
            store,
            keys,
            incidents,
            monotonic,
            wall,
            memory,
            cache_bytes,
            buffer_bytes,
            buffer_budget,
            page_cache,
            lineage_secrets,
            fold_meta_limits,
            successors,
            masking_marks,
            due_reporter,
            frame_facts,
            head_codec,
            standings,
        }
    }

    pub fn domain(&self) -> StorageDomain {
        self.domain.clone()
    }

    pub fn units(&self) -> &UnitStore {
        &self.units
    }

    pub fn store(&self) -> &Arc<UnitStore> {
        &self.store
    }

    pub fn keys(&self) -> &Arc<dyn KeyService> {
        &self.keys
    }

    pub fn incidents(&self) -> &Arc<dyn IncidentSink> {
        &self.incidents
    }

    pub fn monotonic(&self) -> &Arc<dyn Monotonic> {
        &self.monotonic
    }

    pub fn wall(&self) -> &Arc<dyn WallClock> {
        &self.wall
    }

    pub fn memory(&self) -> &Arc<MemoryBudget> {
        &self.memory
    }

    pub fn cache_bytes(&self) -> u64 {
        self.cache_bytes
    }

    pub fn buffer_bytes(&self) -> usize {
        self.buffer_bytes
    }

    pub fn lineage_secrets(&self) -> &Arc<dyn LineageSecrets> {
        &self.lineage_secrets
    }

    pub fn masking_marks(&self) -> Option<&MaskingMarks> {
        self.masking_marks.as_ref()
    }

    /// Computes the retention floor that a witness permits a parked collector to publish, from `root` and the standing alone,
    /// without opening a writer or seat. `root` is the image that `database` parked on.
    /// A moving database takes no floor until its move is finished, so its floor in force is the answer.
    pub async fn retention_floor(
        &self,
        database: Uuid,
        root: &DurableRoot,
        witnessed: WitnessedLower,
    ) -> Result<RestorableFloor> {
        let standing = self.standings.read(database).await.map_err(StorageRefusal::anomaly)?
            .ok_or_else(|| StorageRefusal::NotFound.anomaly())?;
        let live = match standing.phase {
            Phase::Live { suspended_at, moving } => Some((suspended_at, moving.is_some())),
            Phase::Ended(_) => None,
        };
        let (fence, floor) = step::live_floor(live, witnessed).map_err(refused)?;
        let witnessed = match floor {
            step::Floor::InForce => {
                let raised = standing.floor.map(|floor| (floor.position.0, floor.time_micros));
                let (position, time_micros) = step::in_force(raised);
                return Ok(RestorableFloor { position, time_micros });
            }
            step::Floor::Project(lower) => step::projection_witness(lower),
        };
        let (state, buffers) = self.committed(database, root).await?;
        let (through, window) = (state.head.cut().system_time, state.head.meta.readable_window());
        let snapshot = RetentionSnapshot { head: state.head, buffers, stream: state.stream, end: state.end, fence };
        let lane = snapshot.lane(snapshot.held_lane(through, window).await?).await?;
        snapshot.project(through, window, witnessed, lane).await
    }

    /// The history window that `root` declares.
    pub async fn readable_window(&self, database: Uuid, root: &DurableRoot) -> Result<Duration> {
        let (state, _) = self.committed(database, root).await?;
        Ok(state.head.meta.readable_window())
    }

    /// The state that `root` holds, and the pool that reads its files.
    async fn committed(&self, db_id: Uuid, root: &DurableRoot) -> Result<(ColdHead, Arc<BufferPool>)> {
        let root = step::admit_root(root.cursor().database().0, db_id.into_bytes(), root).map_err(refused)?;
        let image = parked_image(&StoredRoots(self.store.as_ref()), db_id, root).await?;
        let root = image.opened()?;
        let founder = birth_records::lineage_of(self.store.as_ref(), db_id).await?;
        let confined = self.units.clone().confined_to(LineageId(founder.into_bytes()));
        let store = confined.store();
        let buffers = Arc::new(BufferPool::with_budget(Arc::clone(&store), Arc::clone(&self.buffer_budget)));
        let erasure_reader = Arc::new(ErasureReader::new(
            Arc::clone(&store),
            self.domain.as_str().to_owned(),
            db_id,
            self.masking_marks.clone(),
        ).charged_to(Arc::clone(&self.memory)));
        let lineage_keys = rtdb_keys::lineage::LineageKeys::of(&*self.lineage_secrets.of(*db_id.as_bytes())).await?;
        let catalogs = Catalogs {
            head_extension: self.head_codec,
            monotonic: Arc::clone(&self.monotonic),
            store: Arc::clone(&store),
            cache: Arc::clone(&self.page_cache),
            memory: Arc::clone(&self.memory),
            head_memory: Arc::clone(&self.memory),
            erase_reader: Arc::clone(&erasure_reader),
            fold_meta_limits: self.fold_meta_limits,
            lineage_keys,
            successors: self.successors.followed_successors(Arc::clone(&store), confined.units().clone(), db_id),
        };
        let state = open_cold_head(db_id, &catalogs, &root).await?;
        Ok((state, buffers))
    }
}

/// Each answer is the floor's own: the domain's passes ask it without an opener.
#[async_trait::async_trait]
impl DomainFloor for ParkedFloor {
    async fn retention_floor(
        &self, _: &dyn RtdbLog, database: Uuid, root: &DurableRoot, witnessed: WitnessedLower,
    ) -> Result<RestorableFloor> {
        ParkedFloor::retention_floor(self, database, root, witnessed).await
    }

    fn due_reporter(&self) -> Option<&Arc<dyn rtdb_fold_contract::obligations::DueReporter>> { self.due_reporter.as_ref() }

    fn masking_marks(&self) -> Option<&MaskingMarks> { self.masking_marks.as_ref() }

    fn frame_facts(&self) -> &'static dyn FrameFacts { self.frame_facts }

    fn head_codec(&self) -> &'static dyn rtdb_fold_persisted::HeadExtension { self.head_codec }
}

async fn parked_image(roots: &StoredRoots<'_>, database: Uuid, root: &DurableRoot) -> Result<ColdImage> {
    step::cold_image(roots.image_of_root(database, root).await?).map_err(refused)
}

fn refused(reason: step::Refusal) -> Anomaly {
    match reason {
        step::Refusal::WrongDatabase => StorageRefusal::IntegrityFault.anomaly(),
        step::Refusal::NoWriter => rtdb_log::errors::no_writer(),
        step::Refusal::Gone => Anomaly::gone("The database has ended"),
    }
}
