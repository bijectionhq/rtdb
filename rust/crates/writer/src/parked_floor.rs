//! Standalone parked-database retention-floor reader independent of the writer pipeline and opener.
//!
//! Collection and erasure passes need to inspect a parked (`Head::Cold`) database's retention floor
//! and domain metadata without constructing a writer or calling back into [`crate::DatabaseOpener`].

use std::{sync::Arc, time::Duration};

use logkeeper_contract::{Head, Lsn, Versioned};
use rtdb_budget::memory::MemoryBudget;
use logkeeper_contract::effects::{Monotonic, WallClock};
use rtdb_erase_ledger::erase_ledger::{ErasureReader, MaskingMarks};
use rtdb_fold_persisted::{
    catalog::{PageCache, roots::Catalogs},
    durable_roots::ColdImage,
    head::HeadState,
    meta::HeadLimits,
    persisted::{first_surviving_version_at_or_after, retention_version_at, surviving_data_time},
};
use rtdb_history::frame_facts::FrameFacts;
use rtdb_keys::{KeyService, StorageDomain, lineage::LineageSecrets, names::LineageId};
use rtdb_lineage::lineage_secrets;
use rtdb_log::{DatabaseLog, deadline::RowDeadlineRoots, log_error, restorable_floor::RestorableFloor};
use rtdb_maintenance::jobs::SuccessorSource;
use rtdb_observe::IncidentSink;
use rtdb_read_tiers::cache::CacheBudget;
use rtdb_row_deadlines::RowDeadlineIndex;
use rtdb_store::register::{Db, Pool, RegisterStore};
use rtdb_tx::replay::Committed;
use rtdb_unit_store::{cache::BufferPool, unit_store::UnitStore};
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
    pub erase_ledger_bytes: u64,
    pub successors: Arc<dyn SuccessorSource>,
    pub masking_marks: Option<MaskingMarks>,
    pub row_deadline_store: Option<RegisterStore>,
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
    erase_ledger_bytes: u64,
    successors: Arc<dyn SuccessorSource>,
    masking_marks: Option<MaskingMarks>,
    row_deadline_store: Option<RegisterStore>,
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
            erase_ledger_bytes,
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
            erase_ledger_bytes,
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

    pub fn erase_ledger_bytes(&self) -> u64 {
        self.erase_ledger_bytes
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
    /// from the checked cold head alone, without opening a writer or seat.
    pub async fn retention_floor(
        &self,
        log: &DatabaseLog,
        head: &Versioned<Head>,
        witnessed: Timestamp,
    ) -> Result<RestorableFloor> {
        rtdb_log::checked_head(log, &head.value)?;
        let image = match &head.value {
            Head::Cold(..) => ColdImage::of_cold_head(&head.value).ok_or_else(rtdb_log::no_writer)?,
            Head::End { cause: logkeeper_contract::EndCause::Split { .. }, .. } => return Err(Anomaly::ended()),
            Head::End { .. } => return Err(Anomaly::gone("The database has ended")),
            Head::Hot { .. } => return Err(rtdb_log::no_writer()),
        };
        let root = image.decode()?;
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
        ));
        let lineage_keys = rtdb_keys::lineage::LineageKeys::of(&*self.lineage_secrets.of(*db_id.as_bytes())).await?;
        let catalogs = Catalogs {
            head_extension: self.head_codec,
            monotonic: Arc::clone(&self.monotonic),
            store: Arc::clone(&store),
            cache: Arc::clone(&self.page_cache),
            memory: Arc::clone(&self.memory),
            erase_reader: Arc::clone(&erasure_reader),
            erase_ledger_bytes: self.erase_ledger_bytes,
            fold_meta_limits: self.fold_meta_limits,
            lineage_keys,
            successors: self.successors.followed_successors(Arc::clone(&store), confined.units().clone(), db_id),
        };
        let state = Committed::from_cold(db_id, &catalogs, self.adapter_receipt_retention, &root).await?;
        let committed_head = state.transactions.head();
        let after = self.reaction_history_after(log, head, committed_head).await?;
        let lane = match after {
            Some(after) => Some((after, surviving_data_time(committed_head, &buffers, after).await?)),
            None => None,
        };
        project_parked_floor(committed_head, &buffers, state.stream, state.head, Some(witnessed), lane).await
    }

    async fn reaction_history_after(
        &self,
        log: &DatabaseLog,
        observed: &Versioned<Head>,
        head: &HeadState,
    ) -> Result<Option<Version>> {
        if head.meta.placed() {
            return Ok(None);
        }
        let Some(objects) = &self.row_deadline_store else {
            return Ok(None);
        };
        let Some(slots) = log.retained_deadline_slots(observed).await.map_err(log_error)? else {
            return Ok(None);
        };
        let pool = Pool::new(log.db.pool.name.as_str());
        let index = RowDeadlineIndex::new(objects, &self.memory, &pool, Db(log.database()))
            .with_lineage(head.snapshot().lineage_keys());
        let roots = RowDeadlineRoots { slots: Some(slots), fired: None };
        index.reaction_history_after(roots, head.cut().basis.version()).await
    }
}

async fn project_parked_floor(
    head: &HeadState,
    buffers: &Arc<BufferPool>,
    stream: rtdb_history::frame_header::FrameCoordinates,
    end: Lsn,
    witnessed: Option<Timestamp>,
    lane: Option<(Version, Option<Timestamp>)>,
) -> Result<RestorableFloor> {
    let through = head.cut().system_time;
    let window = head.meta.readable_window();
    let lane_time = lane.map(|(_, time)| time.unwrap_or(Timestamp::MIN));
    let oldest_pin = head.meta.live_pins(witnessed).map(|(_, pin)| pin.time).chain(lane_time).min();
    let mut history = head.catalog().fold().clone();
    history.fold_publish(through, window, oldest_pin);
    let time = history.read_floor();
    let mut position = if time == Timestamp::MIN {
        0
    } else {
        first_surviving_version_at_or_after(head, buffers, time)
            .await?
            .unwrap_or(head.cut().basis.version())
            .0
    };
    if let Some((after, _)) = lane {
        position = position.min(after.0);
    }
    for (_, pin) in head.meta.live_pins(witnessed) {
        let held = match pin.after {
            Some(after) => after,
            None => retention_version_at(head, buffers, pin.time).await?.0,
        };
        position = position.min(held);
    }
    if let Some(raised) = head.meta.raised_floor() {
        position = position.max(raised.position);
    }
    if Version(position) <= stream.version(Lsn(0))?
        || head.meta.inherited_birth_version().is_some_and(|version| Version(position) <= version)
    {
        return Ok(RestorableFloor::default());
    }
    let position = head.meta.first_surviving_version(Version(position)).0;
    let head_version = stream.version(end)?;
    if Version(position) > head_version {
        return Ok(RestorableFloor::default());
    }
    let recorded = match lane {
        Some((after, time)) if after == Version(position) => time,
        _ => surviving_data_time(head, buffers, Version(position)).await?,
    };
    let time_micros = recorded.map(|time| time.0);
    Ok(RestorableFloor { position, time_micros })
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
            .retention_floor(Some(Timestamp(3_000_000)))
            .await
            .unwrap();
        let via_standalone = cell
            .storage
            .parked_floor()
            .retention_floor(&log, &cold, Timestamp(3_000_000))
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
        assert!(matches!(head.value, Head::Hot { .. }));

        let error = cell
            .storage
            .parked_floor()
            .retention_floor(&log, &head, Timestamp(1_000_000))
            .await
            .unwrap_err();
        assert_eq!(error.code, rtdb_log::no_writer().code);
    }
}
