//! Standalone parked-database retention-floor reader independent of the writer pipeline and opener.
//!
//! Collection and erasure passes need to inspect a parked (`Head::Sealed`) database's retention floor
//! and domain metadata without constructing a writer or calling back into [`crate::DatabaseOpener`].

#[path = "parked_floor_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod parked_floor_step;
use parked_floor_step as step;

use std::{sync::Arc, time::Duration};

use logkeeper_contract::{Head, Versioned};
use rtdb_budget::memory::MemoryBudget;
use bijection_effects::{Monotonic, WallClock};
use rtdb_erase_ledger::erase_ledger::{ErasureReader, MaskingMarks};
use rtdb_fold_persisted::{
    catalog::{PageCache, roots::Catalogs},
    durable_roots::{ColdImage, StoredRoots},
    head::HeadState,
    meta::HeadLimits,
};
use rtdb_history::frame_facts::FrameFacts;
use rtdb_keys::{KeyService, StorageDomain, lineage::LineageSecrets, names::LineageId};
use rtdb_lineage::lineage_secrets;
use rtdb_log::{DatabaseLog, deadline::RowDeadlineRoots, log_error, restorable_floor::RestorableFloor};
use rtdb_maintenance::jobs::SuccessorSource;
use rtdb_observe::IncidentSink;
use rtdb_read_tiers::cache::CacheBudget;
use rtdb_row_deadlines::{DeadlineStore, RowDeadlineIndex};
use rtdb_store::register::Db;
use rtdb_tx::replay::Committed;
use rtdb_unit_store::{cache::BufferPool, unit_store::UnitStore};
use crate::retention::RetentionSnapshot;
use rtdb_value::{
    coord::Version,
    error::{Anomaly, Result},
    timestamp::Timestamp,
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
    pub adapter_receipt_retention: Duration,
    pub successors: Arc<dyn SuccessorSource>,
    pub masking_marks: Option<MaskingMarks>,
    pub row_deadline_store: Option<DeadlineStore>,
    pub due_reporter: Option<Arc<dyn crate::due::DueReporter>>,
    pub frame_facts: &'static dyn FrameFacts,
    pub head_codec: &'static dyn rtdb_fold_persisted::HeadExtension,
}

/// Passive reader of a parked database's retention floor and storage-domain metadata,
/// constructible independently of [`crate::DatabaseOpener`] and the writer pipeline.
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
    adapter_receipt_retention: Duration,
    successors: Arc<dyn SuccessorSource>,
    masking_marks: Option<MaskingMarks>,
    row_deadline_store: Option<DeadlineStore>,
    due_reporter: Option<Arc<dyn crate::due::DueReporter>>,
    frame_facts: &'static dyn FrameFacts,
    head_codec: &'static dyn rtdb_fold_persisted::HeadExtension,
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
            adapter_receipt_retention,
            successors,
            masking_marks,
            row_deadline_store,
            due_reporter,
            frame_facts,
            head_codec,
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
            adapter_receipt_retention,
            successors,
            masking_marks,
            row_deadline_store,
            due_reporter,
            frame_facts,
            head_codec,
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

    pub fn due_reporter(&self) -> Option<&Arc<dyn crate::due::DueReporter>> {
        self.due_reporter.as_ref()
    }

    pub fn frame_facts(&self) -> &'static dyn FrameFacts {
        self.frame_facts
    }

    pub fn head_codec(&self) -> &'static dyn rtdb_fold_persisted::HeadExtension {
        self.head_codec
    }

    /// Computes the retention floor a keeper witness permits a parked collector to publish
    /// from the checked parked head and its root object alone, without opening a writer or seat.
    /// A moving head takes no floor until its move is finished, so its floor in force is the answer.
    pub async fn retention_floor(
        &self,
        log: &DatabaseLog,
        head: &Versioned<Head>,
        witnessed: rtdb_value::lapse::WitnessedLower,
    ) -> Result<RestorableFloor> {
        let (state, buffers) = self.committed(log, head).await?;
        let moving = log.move_control(head).await.map_err(log_error)?.is_some();
        let witnessed = match step::floor(moving, witnessed) {
            step::Floor::InForce => return RestorableFloor::from_head(head).map_err(log_error),
            step::Floor::Project(lower) => step::projection_witness(lower),
        };
        let fence = log.suspension_fence(head).await.map_err(log_error)?;
        let committed_head = state.transactions.head();
        let after = self.wakeup_history_after(log, head, committed_head).await?;
        let snapshot = RetentionSnapshot { head: committed_head.clone(), buffers, stream: state.stream, end: state.head, fence };
        let (through, window) = (committed_head.cut().system_time, committed_head.meta.readable_window());
        let lane = snapshot.lane(snapshot.held_lane(after, through, window).await?).await?;
        snapshot.project(through, window, witnessed, lane).await
    }

    /// The history window that the root of the checked parked `head` declares.
    pub async fn readable_window(&self, log: &DatabaseLog, head: &Versioned<Head>) -> Result<Duration> {
        let (state, _) = self.committed(log, head).await?;
        Ok(state.transactions.head().meta.readable_window())
    }

    /// The state that the root of the checked parked `head` holds, and the pool that reads its files.
    async fn committed(&self, log: &DatabaseLog, head: &Versioned<Head>) -> Result<(Committed, Arc<BufferPool>)> {
        rtdb_log::checked_head(log, &head.value)?;
        let image = parked_image(&StoredRoots(self.store.as_ref()), log, head).await?;
        let root = image.opened()?;
        let db_id = log.database();
        let founder = lineage_secrets::lineage_of(self.store.as_ref(), db_id).await?;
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
        let state = Committed::from_cold(db_id, &catalogs, self.adapter_receipt_retention, &root).await?;
        Ok((state, buffers))
    }

    async fn wakeup_history_after(
        &self,
        log: &DatabaseLog,
        observed: &Versioned<Head>,
        head: &HeadState,
    ) -> Result<Option<Version>> {
        let Some(objects) = step::deadline_source(head.meta.placed(), self.row_deadline_store.as_ref()) else {
            return Ok(None);
        };
        let retained = log.retained_deadline_slots(observed).await.map_err(log_error)?;
        let Some((slots, fired)) = step::retained_roots(retained) else { return Ok(None); };
        let index = RowDeadlineIndex::new(objects, &self.memory, log.db.cell.as_str(), Db(log.database()))
            .with_lineage(head.snapshot().lineage_keys());
        let (basis, floor) = step::history_versions(head.cut().basis.version(), head.meta.floor_version());
        index.wakeup_history_after(RowDeadlineRoots { slots, fired }, basis, floor).await
    }
}

async fn parked_image(roots: &StoredRoots<'_>, log: &DatabaseLog, head: &Versioned<Head>) -> Result<ColdImage> {
    let image = match rtdb_log::ended::head_end(head).map_err(log_error)? {
        Some(end) => Err(step::end_refusal(matches!(end, rtdb_log::ended::HeadEnd::Split { .. }))),
        None => step::cold_image(roots.image_of_head(&log.db, head).await?),
    };
    image.map_err(|reason| match reason {
        step::Refusal::NoWriter => rtdb_log::no_writer(),
        step::Refusal::Ended => Anomaly::ended(),
        step::Refusal::Gone => Anomaly::gone("The database has ended"),
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pipeline::test_support::{Cell as TestCell, DATABASE};
    use rtdb_tx::transact::{Cell as TxCell, Effects, GuardedWrite, Row, RowEffect, Window};
    use rtdb_value::{
        id::{EntityId, TableRef},
        ordered::StructFields,
        retry_identity::RetryIdentity,
        value::Value,
    };

    fn put(key: u8, id: i64, text: &str) -> GuardedWrite {
        GuardedWrite {
            adapter: None,
            request_digest: None,
            request_memory: None,
            client_admission_tag: None,
            write_admission: None,
            anchor: Default::default(),
            key: RetryIdentity::perpetual([key.max(1); 16]).unwrap(),
            require: vec![],
            window: Window::default(),
            guards: vec![],
            then: RowEffect::Put {
                table: TableRef::new("public", "docs"),
                rows: vec![Row {
                    id: EntityId::Integer(id),
                    valid: None,
                    cells: StructFields::from([("text".into(), TxCell::Value(Value::Utf8(text.into())))]),
                }],
                if_absent: false,
            }
            .into(),
            otherwise: Effects::default(),
            requires: vec![],
        }
    }

    #[tokio::test]
    async fn parked_floor_matches_writer_retention_floor_for_cold_head() {
        let cell = TestCell::new();
        cell.create(DATABASE).await;
        cell.at(1_000_000);
        let mut writer = cell.writer(DATABASE, 1).await;
        writer.apply_transaction(&put(1, 1, "first")).await.unwrap();
        cell.at(2_000_000);
        writer.apply_transaction(&put(2, 2, "second")).await.unwrap();
        let parked = writer.seat_lifecycle().park_cold().await.unwrap();
        let cold = writer.seat_lifecycle().seal_parked(parked).await.unwrap();
        let log = cell.logs.observer(DATABASE);

        let via_reader = cell
            .storage
            .reader_at_head(log.clone(), cold.clone(), cell.storage.store().as_ref())
            .await
            .unwrap()
            .retention_floor(Some(rtdb_value::lapse::WitnessedLower::from_persisted_widened(Timestamp(3_000_000))))
            .await
            .unwrap();
        let via_standalone = cell
            .storage
            .parked_floor()
            .retention_floor(&log, &cold, rtdb_value::lapse::WitnessedLower::from_persisted_widened(Timestamp(3_000_000)))
            .await
            .unwrap();
        assert_eq!(via_standalone, via_reader);
    }

    #[tokio::test]
    async fn parked_floor_refuses_hot_head_without_opening_a_writer() {
        let cell = TestCell::new();
        cell.create(DATABASE).await;
        let _writer = cell.writer(DATABASE, 1).await;
        let log = cell.logs.observer(DATABASE);
        let head = log.head().await.unwrap();
        assert!(matches!(head.value, Head::Open { .. }));

        let error = cell
            .storage
            .parked_floor()
            .retention_floor(&log, &head, rtdb_value::lapse::WitnessedLower::from_persisted_widened(Timestamp(1_000_000)))
            .await
            .unwrap_err();
        assert_eq!(error.code, rtdb_log::no_writer().code);
    }
}
