use std::{sync::{Arc, Weak}, time::Duration};

use bytes::Bytes;
use logkeeper_contract::{DurablePoint, Head, HeadVersion, Lsn, Versioned, Writer as LogWriter};
use rtdb_fold_persisted::{persisted::history::ForkFrom, placed_roots::{ColdImage, ColdRoot, recovery::{ResealRefused, Withdrawn, Won}}};
use rtdb_unit_store::crypt::lineage::ChildBirth;
use rtdb_log::{DatabaseLog, PoolLog, log_error};
use rtdb_store::directory::{Db, Millis, Pool, registers::{named::SurvivingCut, suspension::WriterAdmission, terminal::TerminalCut}};
use rtdb_tx::external_source::SourceFactories;
use {
    rtdb_value::{error::{Anomaly, AnomalyCategory, Result}, timestamp::Timestamp, lineage::LineageDbId},
    rtdb_format::{log_record::restore::RestoreScopeChange, source::{SourceBinding, SourceCursor}},
};
use rtdb_writer::{DomainStorage, RecordedRestore, Roll};

use crate::{
    database_handle::DatabaseHandle, databases::WriterDatabases, registers::Registers,
    seam::{
        BirthStorage, ChildWindow, DisposalWriter, ForkAt, ForkPoint, ForkSelection, ForkStorage, ForkWriter, Fut,
        LossStorage, MaintenanceWriter, Owed, ParkWriter, ParkedSource, ParkedStorage, PreparedPark, ReadableFloor,
        RestorableRange, RestoreCheck, RestorePoints, RestoreStorage, RestoreWriter, RetainedForkSeals, SeatStorage,
        SeatWriter, SettledHead, SourceDeclaration, SourceWatch, SourceWriter, SuspensionWriter, WriterPorts,
    },
};

use super::residency::{Residency, handed_off, not_held};

/// Whether `db` may serve, given the parent it succeeds as a declared loss, if any (storage's
/// `MultiDatabase::lost_parent`): only once the parent's checked `End` names it as its lost successor.
pub(super) async fn loss_declared(pool_log: &PoolLog, db: Db, lost_parent: Option<uuid::Uuid>) -> Result<bool> {
    let Some(parent) = lost_parent else { return Ok(true) };
    let log = pool_log.database(db.0);
    if log.scoped_heads.is_some() {
        let observed = log.observe_head().await.map_err(log_error)?;
        return Ok(observed.checked_loss_basis(&log.db).map_err(log_error)?
            .is_some_and(|(_, proof)| proof.predecessor == parent.into_bytes()));
    }
    Ok(pool_log.lost_end(parent).await?.map(rtdb_log::lost_end::LostEnd::successor) == Some(db.0))
}

fn owed(owing: &rtdb_store::directory::obligations::Owing, now_millis: Millis) -> Vec<Owed> {
    crate::due::due(owing, now_millis).into_iter().map(|due| Owed { kind: due.kind, at: due.at }).collect()
}

fn fork_from(at: ForkAt) -> ForkFrom {
    match at {
        ForkAt::Head => ForkFrom::Head,
        ForkAt::AsOf(micros) => ForkFrom::AsOf(Timestamp(micros)),
        ForkAt::Position(position) => ForkFrom::Position(position),
        ForkAt::Exact { position, time_micros } => ForkFrom::Exact { position, time: Timestamp(time_micros) },
    }
}

async fn prepared_filtered_fork(
    storage: &rtdb_writer::DomainStorage, parent: Db, child: Db, selection: &ForkSelection,
) -> Result<Option<ForkPoint>> {
    let buffers = storage.buffers();
    let Some(cold) = rtdb_fold_persisted::placed_roots::birth_object(buffers.object_store().as_ref(), child.0).await? else { return Ok(None); };
    if let ColdRoot::Fork(fork) = cold.decode()?
        && fork.parent == parent.0
        && fork.filtered.as_ref().is_some_and(|image| image.owner == child.0 && image.position == selection.position
            && image.time.0 == selection.time_micros)
        && storage.open_staged_fork_filter(child.0, &fork).await?.as_ref() == Some(&selection.filter)
        && let logkeeper_contract::RootBasis::Fork { parent, .. } = &cold.basis
        && let Some(image) = fork.checkpoint_image(parent)?
    {
        storage.parent_roots().remember_object(parent.db.clone(), &image);
        return Ok(Some(ForkPoint { fork_root: cold.root, basis: cold.basis }));
    }
    Err(Anomaly::new(AnomalyCategory::Forbidden, crate::decide::CLAIMED_ID_TAKEN, "The child id already belongs to another birth"))
}

fn selection_cut(parent: Db, selection: &ForkSelection) -> rtdb_value::coord::TimedCut {
    rtdb_value::coord::TimedCut {
        basis: rtdb_value::coord::Cut::new(*parent.0.as_bytes(), selection.position),
        system_time: Timestamp(selection.time_micros),
    }
}

async fn publish_fork_birth(
    storage: &rtdb_writer::DomainStorage, parent: Db, child: Db, cold: ColdImage,
    selection: Option<ForkSelection>,
) -> Result<ForkPoint> {
    let buffers = storage.buffers();
    match rtdb_fold_persisted::placed_roots::put_birth_root(buffers.object_store().as_ref(), child.0, &cold).await {
        Ok(()) => Ok(ForkPoint { fork_root: cold.root, basis: cold.basis }),
        Err(error) => {
            if let Some(selection) = selection
                && let Some(point) = prepared_filtered_fork(storage, parent, child, &selection).await?
            {
                return Ok(point);
            }
            Err(error)
        }
    }
}

pub(super) struct NodeStorage {
    pub(super) registers: Registers,
    pub(super) pool: Pool,
    pub(super) log: PoolLog,
    pub(super) databases: Arc<dyn WriterDatabases>,
    pub(super) sources: SourceFactories,
}

impl BirthStorage for NodeStorage {
    fn empty_root(&self, db: Db, window: Duration, history: Option<uuid::Uuid>, census: rtdb_format::census::CensusRegister) -> Fut<'_, Bytes> {
        Box::pin(async move {
            let cold = ColdImage::empty_birth(window, history, census)?;
            // Before `Log::create`: a failover finds the birth window only in this object.
            let buffers = self.databases.storage().buffers();
            rtdb_fold_persisted::placed_roots::put_birth_root(buffers.object_store().as_ref(), db.0, &cold).await?;
            Ok(cold.root)
        })
    }

    fn born(&self, db: Db) -> Fut<'_, bool> {
        Box::pin(async move { Ok(self.databases.storage().newest_root(db.0).await?.is_some()) })
    }

    fn birth_origin(&self, db: Db) -> Fut<'_, Option<rtdb_log::scoped_head::BirthOrigin>> {
        Box::pin(async move {
            use rtdb_unit_store::crypt::lineage::{Birth, lineage};
            use rtdb_log::scoped_head::BirthOrigin;

            let buffers = self.databases.storage().buffers();
            let manifest = lineage(buffers.object_store().as_ref(), db.0).await?;
            Ok(manifest.born_of.map(|parent| match parent.birth {
                Birth::Fork { .. } => BirthOrigin::Fork(parent.database),
                Birth::DeclaredLoss => BirthOrigin::DeclaredLoss(parent.database),
            }))
        })
    }

    fn birth_cut(&self, db: Db) -> Fut<'_, SurvivingCut> {
        Box::pin(async move {
            let mut database = self.databases.reader_database(LineageDbId(db.0)).await?;
            database.forks().load_birth_root().await?;
            let cut = database.head().cut();
            let position = cut.basis.position();
            Ok(SurvivingCut { position, time_micros: (position > 0).then_some(cut.system_time.0) })
        })
    }
}

impl ParkedStorage for NodeStorage {
    fn cold_cut_time(&self, db: Db, position: u64) -> Fut<'_, Option<i64>> {
        Box::pin(async move {
            let mut database = self.databases.reader_database(LineageDbId(db.0)).await?;
            database.forks().load_newest_root().await?;
            Ok(database.fork_history().restore_cap_time(position).await?.map(|time| time.0))
        })
    }

    fn puncture_parked_records<'a>(
        &'a self, log: &'a DatabaseLog, segment: &'a logkeeper_contract::SegmentRef, coverage: &'a logkeeper_contract::Checkpoint,
    ) -> Fut<'a, ()> {
        Box::pin(async move {
            let database = self.databases.reader_database(LineageDbId(log.database())).await?;
            database.write_view().puncture_parked_records(log, segment, coverage).await
        })
    }

    fn needs_lineage_mask_advance<'a>(
        &'a self, db: Db, head: &'a Versioned<Head>,
    ) -> Fut<'a, bool> {
        Box::pin(async move {
            if head.value.recorded().0 == 0
                && let Some(image) = rtdb_fold_persisted::placed_roots::ColdImage::of_cold_head(&head.value)
                && matches!(image.decode()?, ColdRoot::Empty { .. })
            {
                return Ok(false);
            }
            let log = self.log.database(db.0);
            let mut reader = self.databases.storage().recorded_reader_at_head(log, head.clone()).await?;
            reader.pending_lineage_masks().await
        })
    }

    fn lineage_descendants(&self, db: Db) -> Fut<'_, Vec<Db>> {
        Box::pin(async move {
            let store = self.databases.storage().store();
            let descendants = rtdb_unit_store::crypt::lineage::descendants(store.as_ref(), db.0).await?;
            Ok(descendants.into_iter().map(Db).collect())
        })
    }
}

impl ForkStorage for NodeStorage {
    fn staging(&self, child: Db) -> Result<rtdb_store::directory::registers::fork_staging::ForkStaging> {
        self.databases.storage().fork_staging(child)
    }

    fn drain_staging(&self, child: Db, attempt: uuid::Uuid) -> Fut<'_, ()> {
        Box::pin(async move {
            let storage = self.databases.storage();
            storage.fork_staging(child)?.drain(attempt, storage.store().as_ref()).await
        })
    }

    fn cold_fork_root(&self, parent: Db, child: Db, at: ForkAt, window: ChildWindow, selection: Option<ForkSelection>) -> Fut<'_, ForkPoint> {
        Box::pin(async move {
            let mut database = self.databases.reader_database(LineageDbId(parent.0)).await?;
            let birth_time = rtdb_log::signed_time::fresh(&rtdb_log::KeeperWitness::new(&self.log.database(parent.0))).await?.upper;
            let origin = database.forks().cold_fork_point(child.0, fork_from(at)).await?.with_birth_time(birth_time);
            let window = window.of(origin.point.window);
            let cold = match &selection {
                Some(selection) => database.forks().filtered_birth(child.0, &origin, window, &selection.filter, selection_cut(parent, selection)).await?,
                None => database.forks().shared_birth(child.0, &origin, window).await?,
            };
            publish_fork_birth(self.databases.storage(), parent, child, cold, selection).await
        })
    }

    fn prepared_filtered_fork<'a>(&'a self, parent: Db, child: Db, selection: &'a ForkSelection) -> Fut<'a, Option<ForkPoint>> {
        Box::pin(async move {
            prepared_filtered_fork(self.databases.storage(), parent, child, selection).await
        })
    }

    fn child_birth(&self, parent: Db, child: Db) -> Fut<'_, ChildBirth> {
        Box::pin(async move {
            let buffers = self.databases.storage().buffers();
            rtdb_unit_store::crypt::lineage::child_birth(buffers.object_store().as_ref(), parent.0, child.0).await
        })
    }

    /// From the parent's lineage manifest alone, whether the parent is awake here, elsewhere or parked.
    fn close_fork_edge(&self, parent: Db, child: Db) -> Fut<'_, ()> {
        Box::pin(async move {
            self.databases.storage().close_fork_edge(&self.log.database(parent.0), child.0).await
        })
    }
}

impl RestoreStorage for NodeStorage {
    fn resolve_restore_time(&self, log: DatabaseLog, head: Versioned<Head>, as_of_micros: i64) -> Fut<'_, TerminalCut> {
        Box::pin(async move {
            let storage = self.databases.storage();
            let buffers = storage.buffers();
            let database = storage.reader_at_head(log.clone(), head, buffers.object_store().as_ref(), None).await?;
            database.fork_history().resolve_restore_time(&log, Timestamp(as_of_micros)).await
        })
    }

    fn recorded_restore(&self, db: Db, retry: [u8; 32]) -> Fut<'_, Option<RecordedRestore>> {
        Box::pin(async move {
            let database = self.databases.reader_database(LineageDbId(db.0)).await?;
            database.fork_history().recorded_restore(retry).await
        })
    }

    fn check_restore(&self, log: DatabaseLog, head: Versioned<Head>, to: TerminalCut) -> Fut<'_, RestoreCheck> {
        Box::pin(async move {
            let storage = self.databases.storage();
            let buffers = storage.buffers();
            let database = storage.reader_at_head(log.clone(), head, buffers.object_store().as_ref(), None).await?;
            let history = database.fork_history();
            history.exact_restore_cut(&log, to).await?;
            Ok(if history.at_restore_head(to.position) { RestoreCheck::AtHead } else { RestoreCheck::Rewind })
        })
    }

    fn cold_restore(
        &self, db: Db, log: DatabaseLog, to: TerminalCut, expected: HeadVersion, scope_change: RestoreScopeChange,
    ) -> Fut<'_, Option<RecordedRestore>> {
        Box::pin(async move {
            let mut database = self.databases.reader_database(LineageDbId(db.0)).await?;
            let (_, restored) = database.forks().restore_cold_cut(&log, to, expected, scope_change).await?;
            Ok(restored)
        })
    }
}

impl LossStorage for NodeStorage {
    /// The parent a `Cold` root's fold would name (`MultiDatabase::lost_parent`) is its `ForkRoot`'s, when the cut is
    /// a declared loss; [`Residency::open_won`] checks the opened fold again.
    fn may_serve(&self, db: Db, root: &Bytes) -> Fut<'_, bool> {
        let root = ColdRoot::decode(root);
        Box::pin(async move {
            let root = root?;
            loss_declared(&self.log, db, root.lost()).await
        })
    }

    fn durable(&self, db: Db) -> Fut<'_, Option<crate::seam::Durable>> {
        Box::pin(async move {
            let buffers = self.databases.storage().buffers();
            let store = buffers.object_store();
            Ok(rtdb_fold_persisted::placed_roots::durable_point(store.as_ref(), db.0).await?.map(|(point, root)| crate::seam::Durable { point, root }))
        })
    }

    fn loss_successor_root(&self, lost: Db, durable: DurablePoint, successor: Db) -> Fut<'_, ForkPoint> {
        Box::pin(async move {
            let birth_time = rtdb_log::signed_time::fresh(&rtdb_log::KeeperWitness::new(&self.log.database(lost.0))).await?.upper;
            let (cold, basis) = match &durable {
                DurablePoint::Checkpoint(checkpoint) => {
                    self.databases.reader_database(LineageDbId(lost.0)).await?.forks().fork_lost(checkpoint, successor.0, birth_time).await?
                }
                DurablePoint::Fork { .. } | DurablePoint::Empty => {
                    let buffers = self.databases.storage().buffers();
                    let store = buffers.object_store();
                    rtdb_fold_persisted::placed_roots::put_unflushed_loss_successor(store.as_ref(), lost.0, successor.0, birth_time).await?
                }
            };
            if let logkeeper_contract::RootBasis::Fork { parent, .. } = &basis
                && let ColdRoot::Fork(fork) = cold.decode()?
                && let Some(image) = fork.checkpoint_image(parent)?
            {
                self.databases.storage().parent_roots().remember_object(parent.db.clone(), &image);
            }
            Ok(ForkPoint { fork_root: cold.root, basis })
        })
    }
}

impl SourceWatch for NodeStorage {
    fn watch_source(&self, db: Db, epoch: u64, binding: SourceBinding, cursor: Option<SourceCursor>) -> Fut<'_, ()> {
        Box::pin(async move {
            crate::source_watch::subscribe(&self.registers, &self.pool, &self.sources, db, epoch, &binding, cursor.as_ref()).await
        })
    }

    fn restore_source_watch(&self, db: Db, epoch: u64) -> Fut<'_, ()> {
        Box::pin(async move {
            let database = self.databases.reader_database(LineageDbId(db.0)).await?;
            let handle = crate::database_handle::DatabaseHandle::open(database);
            if let Some((binding, cursor)) = handle.source_at_newest_root().await? {
                self.watch_source(db, epoch, binding, cursor).await?;
            }
            Ok(())
        })
    }
}

impl RetainedForkSeals for NodeStorage {
    fn kept_fork_seal(&self, db: Db, at: logkeeper_contract::Lsn) -> Fut<'_, Option<rtdb_log::writer_seal::WriterSeal>> {
        Box::pin(async move {
            let storage = self.databases.storage();
            let kept = rtdb_writer::read_kept_cut(storage.buffers().object_store().as_ref(), storage.domain_name(), db.0, at).await?;
            Ok(kept.map(|(_, seal)| seal))
        })
    }
}

pub(super) struct NodeSeat {
    pub(super) residency: Weak<Residency>,
    pub(super) storage: DomainStorage,
}

impl NodeSeat {
    fn residency(&self) -> Result<Arc<Residency>> {
        self.residency.upgrade().ok_or_else(|| Anomaly::new(AnomalyCategory::Interrupted, "rtdb.multi/stopping", "The node is stopping"))
    }
}

impl SeatStorage for NodeSeat {
    fn open_writer(
        &self, db: Db, log: DatabaseLog, won: Versioned<Head>, writer: Box<dyn LogWriter>, previous: Head, admission: WriterAdmission,
    ) -> Fut<'_, Arc<WriterPorts>> {
        Box::pin(async move { self.residency()?.open(db, log, won, writer, previous, admission).await })
    }

    /// The self-seal of the writer `withdrawn` took out of its database ([`SeatWriter::withdraw`]): its capability seals
    /// the segment onto fresh members ([`Withdrawn::reseal`]) and a fresh database opens on the `Won` it returns. When
    /// Logkeeper refused before it sent any fence, the capability comes back and the old segment is still writable:
    /// the writer reopens on it and the next tick reseals again. Otherwise the reseal's refusal stands, the capability is
    /// gone, and the head stays `Hot{me}` with no writer here, which the next request or the `awake` timer seals onward.
    fn reseal_writer(&self, db: Db, withdrawn: Withdrawn, admission: WriterAdmission) -> Fut<'_, (HeadVersion, Arc<WriterPorts>)> {
        Box::pin(async move {
            let residency = self.residency()?;
            let buffers = self.storage.buffers();
            let store = buffers.object_store();
            let won = match withdrawn.reseal(store.as_ref()).await {
                Ok(won) => won,
                Err(ResealRefused { anomaly, withdrawn: Some(kept) }) => {
                    tracing::warn!(%db, code = %anomaly.code, "A self-seal was refused before any fence; the writer reopens on its segment");
                    let head = kept.log.head().await.map_err(log_error)?;
                    Won::failover(kept.log, kept.writer, store.as_ref(), head).await?
                }
                Err(ResealRefused { anomaly, withdrawn: None }) => return Err(anomaly),
            };
            let version = won.version;
            Ok((version, residency.open_won(db, won, admission).await?))
        })
    }
}

/// One database this node writes, as the cell lifecycle acts on it.
pub(super) struct NodeWriter {
    residency: Weak<Residency>,
    storage: DomainStorage,
    sources: SourceFactories,
    db_id: LineageDbId,
    serving: Arc<DatabaseHandle>,
}

impl NodeWriter {
    pub(super) fn ports(
        residency: Weak<Residency>, db_id: LineageDbId, serving: Arc<DatabaseHandle>, storage: DomainStorage,
        sources: SourceFactories,
    ) -> Arc<WriterPorts> {
        let writer = Arc::new(Self { residency, storage, sources, db_id, serving });
        Arc::new(WriterPorts {
            seat: writer.clone(), park: writer.clone(), forks: writer.clone(), restore: writer.clone(),
            disposal: writer.clone(), source: writer.clone(), suspension: writer.clone(),
            maintenance: Some(writer.clone()), parked_source: Some(writer),
        })
    }

    fn residency(&self) -> Result<Arc<Residency>> { self.residency.upgrade().ok_or_else(not_held) }

    fn settled_head(&self) -> Fut<'_, Option<SettledHead>> {
        Box::pin(async move {
            Ok(self.serving.writer().settled_head().await?.map(|(position, frame, sealed)| SettledHead { position, frame, sealed }))
        })
    }
}

impl SeatWriter for NodeWriter {
    fn fence_for_move(&self) -> Fut<'_, Lsn> {
        Box::pin(async move {
            self.residency()?.close_view(self.db_id).await;
            self.serving.fence_for_move().await
        })
    }

    fn needs_reseal(&self) -> bool {
        self.serving.writer().status().needs_reseal
    }

    fn roll(&self) -> Fut<'_, Roll> {
        Box::pin(async move { self.serving.writer().roll().await })
    }

    /// Storage's adapter handoff fenced and withdrew this writer (`SeatStatus::handed_off`).
    fn withdrawn(&self) -> bool { handed_off(&self.serving) }

    /// Takes the capability to write the segment out of the database for its self-seal, once every append and
    /// checkpoint in flight returned (`SeatLifecycle::withdraw`): the database writes nothing more. `None` when it
    /// holds none, as after an adapter handoff or an earlier withdrawal.
    fn withdraw(&self) -> Fut<'_, Option<Withdrawn>> {
        Box::pin(async move { self.serving.writer().withdraw().await })
    }

    fn owed(&self) -> Fut<'_, Vec<Owed>> {
        Box::pin(async move {
            let now = self.storage.options().runtime_clock.unix_millis();
            Ok(owed(&self.serving.writer().owing().await?, now))
        })
    }

    fn unflushed_bytes(&self) -> u64 {
        self.serving.writer().status().unflushed_bytes
    }

    fn close(&self) -> Fut<'_, ()> {
        Box::pin(async move {
            self.residency()?.retire(self.db_id).await;
            Ok(())
        })
    }
}

impl ParkWriter for NodeWriter {
    fn prepare_park(&self) -> Fut<'_, PreparedPark<'_>> {
        Box::pin(async move {
            let parked = self.serving.writer().park_cold().await?;
            let now = self.storage.options().runtime_clock.unix_millis();
            Ok(PreparedPark {
                owed: owed(&parked.owing, now),
                settled_head: self.settled_head(),
                seal: Box::pin(async move {
                    self.serving.writer().seal_parked(parked).await
                }),
            })
        })
    }
}

impl ForkWriter for NodeWriter {
    fn fork_root(&self, child: Db, at: ForkAt, window: ChildWindow, selection: Option<ForkSelection>) -> Fut<'_, ForkPoint> {
        Box::pin(async move {
            let filter = selection.as_ref().map(|selection| (selection.filter.clone(), selection_cut(Db(self.db_id.0), selection)));
            let cold = self.serving.writer().fork_image(child.0, fork_from(at), window.asked, window.cap, filter).await?;
            publish_fork_birth(&self.storage, Db(self.db_id.0), child, cold, selection).await
        })
    }
}

impl RestoreWriter for NodeWriter {
    fn cut_time(&self, position: u64) -> Fut<'_, Option<i64>> {
        Box::pin(async move {
            Ok(self.serving.writer().restore_cap_time(position).await?.map(|time| time.0))
        })
    }

    fn set_history_window(&self, window: Duration) -> Fut<'_, ()> {
        Box::pin(self.serving.writer().set_history_window(window))
    }

    fn edit_census_register(&self, declaration: rtdb_format::census::CensusRegister) -> Fut<'_, ()> {
        Box::pin(self.serving.writer().edit_census_register(declaration))
    }

    fn restore_points(&self) -> Fut<'_, RestorePoints> {
        Box::pin(async move {
            let (floor, window, range) = self.serving.writer().restore_points().await?;
            Ok(RestorePoints {
                readable_floor: ReadableFloor { system_time_micros: floor.0, history_window_secs: window.as_secs() },
                restorable: RestorableRange { from_micros: range.from.0, through_micros: range.through.0 },
            })
        })
    }
}

impl DisposalWriter for NodeWriter {
    fn reclaim(&self) -> Fut<'_, ()> {
        Box::pin(async move { self.serving.writer().reclaim_keys().await.map(drop) })
    }

    fn reclaim_due(&self) -> bool {
        self.serving.writer().status().revocation_owed
    }
}

impl SourceWriter for NodeWriter {
    /// The binding is owned by this database, so it runs here and on no fork child.
    fn bind_source(&self, retry_key: Vec<u8>, source: SourceDeclaration, cursor: Option<SourceCursor>) -> Fut<'_, u64> {
        Box::pin(async move {
            let SourceDeclaration { kind, settings, credential } = source;
            let binding = SourceBinding {
                owner: self.db_id.0.into_bytes(), kind, settings, credential, rewound: false, bound_at: 0, snapshot_until: None,
            };
            self.serving.bind_source(&self.sources, retry_key, binding, cursor).await
        })
    }

    fn unbind_source(&self, retry_key: Vec<u8>) -> Fut<'_, ()> {
        Box::pin(async move { self.serving.unbind_source(retry_key).await })
    }
}

impl SuspensionWriter for NodeWriter {
    fn read_suspended(&self, to: rtdb_writer::ReadTo, retry_from: Option<u64>) -> Fut<'_, Option<rtdb_writer::SegmentReading>> {
        Box::pin(async move {
            let reading = self.serving.writer().read_suspended(to, retry_from).await?;
            if let Some(rtdb_writer::SegmentReading::Unread { end, erase_by: Some(erase_by), .. }) = reading {
                self.storage.page_unread_suspension(self.db_id.0, end, erase_by).await;
            }
            Ok(reading)
        })
    }

    fn release_segments(&self, through: u64) -> Fut<'_, ()> {
        Box::pin(self.serving.writer().release_segments(through))
    }

    fn apply_lineage_masks(&self) -> Fut<'_, bool> {
        Box::pin(self.serving.writer().apply_lineage_masks())
    }
}

impl MaintenanceWriter for NodeWriter {
    fn witness_beacon_due(&self, beta: Duration) -> bool {
        self.serving.writer().witness_beacon_due(beta)
    }

    fn witness_beacon(&self) -> Fut<'_, ()> {
        Box::pin(async move { self.serving.writer().witness_beacon().await })
    }

    fn scan_store_closure(&self) -> Fut<'_, bool> {
        Box::pin(async move { self.serving.scan_store_closure().await })
    }
}

impl ParkedSource for NodeWriter {
    fn parked_source(&self) -> Fut<'_, Option<(SourceBinding, Option<SourceCursor>)>> {
        Box::pin(async move { Ok(self.serving.source_at_head().await) })
    }
}
