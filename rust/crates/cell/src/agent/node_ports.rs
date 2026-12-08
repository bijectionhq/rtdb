use std::{sync::{Arc, Weak}, time::Duration};

use bytes::Bytes;
use logkeeper_contract::{DurablePoint, Head, HeadVersion, Lsn, Versioned, Writer as LogWriter};
use rtdb_fold_persisted::{persisted::history::ForkFrom, placed_roots::{ColdImage, ColdRoot, recovery::{ResealRefused, Withdrawn, Won}}};
use rtdb_unit_store::crypt::lineage::ChildBirth;
use rtdb_log::{DatabaseLog, PoolLog, log_error};
use rtdb_store::{register::{Db, Millis, Pool}, directory::registers::terminal::TerminalCut};
use crate::records::{SurvivingCut, WriterAdmission};
use rtdb_tx::ingest::SourceRuntime;
use {
    rtdb_value::{coord::DatabaseId, error::{Anomaly, AnomalyCategory, Result}, timestamp::Timestamp},
    rtdb_history::lineage::restore::RestoreScopeChange,
    rtdb_source_state::Cursor,
};
use rtdb_writer::{DomainStorage, RecordedRestore, Roll};

use crate::{
    database_handle::DatabaseHandle, databases::WriterDatabases, registers::Registers,
    seam::{
        BirthStorage, ChildWindow, DisposalWriter, ForkAt, ForkPoint, ForkSelection, ForkStorage, ForkWriter, Fut,
        LossStorage, Owed, ParkWriter, ParkedStorage, PreparedPark, RestoreCheck, RestoreStorage, RestoreWriter,
        RetainedForkSeals, SeatStorage, SeatWriter, SettledHead, SourceWriter, SuspensionWriter, WriterPorts,
    },
    lifecycle::{restore_points::{ReadableFloor, RestorableRange, RestorePoints}, source_declaration::SourceDeclaration},
};

use super::residency::{Residency, handed_off, not_held};

fn owed(set: &rtdb_writer::due::DueSet, now_millis: Millis) -> Vec<Owed> {
    crate::due::due(set, now_millis).into_iter().map(|due| Owed { kind: due.kind, at: due.at }).collect()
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
        && storage.open_staged_fork_filter(child.0, &fork).await?.as_ref().map(|opening| &opening.filter) == Some(&selection.filter)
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
    staging: Option<rtdb_store::fork_upload::staging::WritingForkStaging>,
) -> Result<ForkPoint> {
    let buffers = storage.buffers();
    let objects = match staging {
        Some(staging) => rtdb_unit_store::ForkStagedObjectStore::new(Arc::clone(buffers.object_store()), staging),
        None => Arc::clone(buffers.object_store()),
    };
    match rtdb_fold_persisted::placed_roots::put_birth_root(objects.as_ref(), child.0, &cold).await {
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
}

impl BirthStorage for NodeStorage {
    fn empty_root(&self, db: Db, window: Duration, census: rtdb_format::census::CensusRegister) -> Fut<'_, Bytes> {
        Box::pin(async move {
            let cold = ColdImage::empty_birth(window, census)?;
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
            let database = self.databases.reader_database(DatabaseId::from(db.0)).await?;
            database.load_birth_root().await?;
            let cut = database.applied_head().await?.cut();
            let position = cut.basis.position();
            Ok(SurvivingCut { position, time_micros: (position > 0).then_some(cut.system_time.0) })
        })
    }
}

impl ParkedStorage for NodeStorage {
    fn cold_cut_time(&self, db: Db, position: u64) -> Fut<'_, Option<i64>> {
        Box::pin(async move {
            let database = self.databases.reader_database(DatabaseId::from(db.0)).await?;
            database.load_newest_root().await?;
            Ok(database.restore_cap_time(position).await?.map(|time| time.0))
        })
    }

    fn puncture_parked_records<'a>(
        &'a self, log: &'a DatabaseLog, segment: &'a logkeeper_contract::SegmentRef, coverage: &'a logkeeper_contract::Checkpoint,
    ) -> Fut<'a, ()> {
        Box::pin(async move {
            let database = self.databases.reader_database(DatabaseId::from(log.database())).await?;
            database.puncture_parked_records(log, segment, coverage).await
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
            let reader = self.databases.storage().recorded_reader_at_head(log, head.clone()).await?;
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
    fn staging(&self, child: Db) -> Result<rtdb_store::fork_upload::staging::ForkStaging> {
        self.databases.storage().fork_staging(child)
    }

    fn drain_staging(&self, child: Db, attempt: uuid::Uuid) -> Fut<'_, ()> {
        Box::pin(async move {
            let storage = self.databases.storage();
            storage.fork_staging(child)?.drain(attempt, storage.store().as_ref()).await
        })
    }

    fn cold_fork_root(
        &self, parent: Db, child: Db, at: ForkAt, window: ChildWindow, selection: Option<ForkSelection>,
        staging: Option<rtdb_store::fork_upload::staging::WritingForkStaging>,
    ) -> Fut<'_, ForkPoint> {
        Box::pin(async move {
            let database = self.databases.reader_database(DatabaseId::from(parent.0)).await?;
            let birth_time = rtdb_log::KeeperTime::new(&self.log.database(parent.0)).witness(crate::timers::fresh_nonce()).await?.upper();
            let origin = database.cold_fork_point(child.0, fork_from(at)).await?.with_birth_time(birth_time);
            let window = window.of(origin.point.window);
            let cold = match &selection {
                Some(selection) => database.filtered_birth(child.0, &origin, window, &selection.filter, selection_cut(parent, selection), staging.clone()).await?,
                None => database.shared_birth(child.0, &origin, window, staging.clone()).await?,
            };
            publish_fork_birth(self.databases.storage(), parent, child, cold, selection, staging).await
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
            database.resolve_restore_time(&log, Timestamp(as_of_micros)).await
        })
    }

    fn recorded_restore(&self, db: Db, retry: [u8; 32]) -> Fut<'_, Option<RecordedRestore>> {
        Box::pin(async move {
            let database = self.databases.reader_database(DatabaseId::from(db.0)).await?;
            database.recorded_restore(retry).await
        })
    }

    fn check_restore(&self, log: DatabaseLog, head: Versioned<Head>, to: TerminalCut) -> Fut<'_, RestoreCheck> {
        Box::pin(async move {
            let storage = self.databases.storage();
            let buffers = storage.buffers();
            let database = storage.reader_at_head(log.clone(), head, buffers.object_store().as_ref(), None).await?;
            let at_head = database.check_restore_at_head(&log, to).await?;
            Ok(if at_head { RestoreCheck::AtHead } else { RestoreCheck::Rewind })
        })
    }

    fn cold_restore(
        &self, db: Db, log: DatabaseLog, to: TerminalCut, expected: HeadVersion, scope_change: RestoreScopeChange,
    ) -> Fut<'_, Option<RecordedRestore>> {
        Box::pin(async move {
            let database = self.databases.reader_database(DatabaseId::from(db.0)).await?;
            let (_, restored) = database.restore_cold_cut(&log, to, expected, scope_change).await?;
            Ok(restored)
        })
    }
}

impl LossStorage for NodeStorage {
    fn loss_birth(&self, db: Db, image: &logkeeper_contract::ColdImage) -> Result<Option<rtdb_history::lineage::ForkedBirth>> {
        use rtdb_fold_persisted::placed_roots::ForkCut;
        use rtdb_history::lineage::{ForkOrigin, ForkPoint as HistoryForkPoint, ForkedBirth, LossStart};
        use rtdb_value::coord::{Cut, TimedCut};

        match ColdRoot::decode(&image.root)? {
            ColdRoot::Empty { lost: Some(lost), .. } => Ok(Some(ForkedBirth::new(
                db.0.into(),
                ForkOrigin::SucceedsLoss { lost: lost.into(), start: LossStart::Empty },
            )?)),
            ColdRoot::Fork(fork) => match fork.cut {
                ForkCut::DeclaredLoss { lost } => {
                    let point = HistoryForkPoint {
                        cut: TimedCut {
                            basis: Cut::new(fork.parent.into_bytes(), fork.at),
                            system_time: fork.as_of().unwrap_or(Timestamp::MIN),
                        },
                        filter: None,
                    };
                    Ok(Some(ForkedBirth::new(
                        db.0.into(),
                        ForkOrigin::SucceedsLoss { lost: lost.into(), start: LossStart::At(point) },
                    )?))
                }
                _ => Ok(None),
            },
            ColdRoot::Empty { lost: None, .. } | ColdRoot::Root(_) => Ok(None),
        }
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
            let birth_time = rtdb_log::KeeperTime::new(&self.log.database(lost.0)).witness(crate::timers::fresh_nonce()).await?.upper();
            let (cold, basis) = match &durable {
                DurablePoint::Checkpoint(checkpoint) => {
                    self.databases.reader_database(DatabaseId::from(lost.0)).await?.fork_lost(checkpoint, successor.0, birth_time).await?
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
    sources: Arc<dyn SourceRuntime>,
    db_id: DatabaseId,
    serving: Arc<DatabaseHandle>,
    keeper_time: rtdb_log::KeeperTime,
}

impl NodeWriter {
    pub(super) fn ports(
        residency: Weak<Residency>, db_id: DatabaseId, serving: Arc<DatabaseHandle>, storage: DomainStorage,
        sources: Arc<dyn SourceRuntime>, keeper_time: rtdb_log::KeeperTime,
    ) -> Arc<WriterPorts> {
        let writer = Arc::new(Self { residency, storage, sources, db_id, serving, keeper_time });
        Arc::new(WriterPorts {
            seat: writer.clone(), park: writer.clone(), forks: writer.clone(), restore: writer.clone(),
            disposal: writer.clone(), source: writer.clone(), suspension: writer,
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
            let now = self.storage.options().wall.now().as_millis().max(0);
            let (_, set) = self.serving.writer().due_report(rtdb_writer::due::Disposition::Parked).await?;
            Ok(owed(&set, now))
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
            let now = self.storage.options().wall.now().as_millis().max(0);
            Ok(PreparedPark {
                owed: owed(&parked.due, now),
                settled_head: self.settled_head(),
                seal: Box::pin(async move {
                    self.serving.writer().seal_parked(parked).await
                }),
            })
        })
    }
}

impl ForkWriter for NodeWriter {
    fn fork_root(
        &self, child: Db, at: ForkAt, window: ChildWindow, selection: Option<ForkSelection>,
        staging: Option<rtdb_store::fork_upload::staging::WritingForkStaging>,
    ) -> Fut<'_, ForkPoint> {
        Box::pin(async move {
            let filter = selection.as_ref().map(|selection| (selection.filter.clone(), selection_cut(Db(self.db_id.uuid()), selection)));
            let cold = self.serving.writer().fork_image(child.0, fork_from(at), window.asked, window.cap, filter, staging.clone()).await?;
            publish_fork_birth(&self.storage, Db(self.db_id.uuid()), child, cold, selection, staging).await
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
        Box::pin(self.serving.writer().reclaim_keys())
    }
}

impl SourceWriter for NodeWriter {
    /// The binding is owned by this database, so it runs here and on no fork child.
    fn bind_source(&self, retry_key: Vec<u8>, source: SourceDeclaration, cursor: Option<Cursor>) -> Fut<'_, u64> {
        Box::pin(async move {
            let SourceDeclaration { kind, settings, credential, decode_env, mapper, refusal_policy } = source;
            let from_start = cursor.is_none();
            let upstream = cursor.as_ref().map(|c| c.upstream.clone());
            let request = rtdb_writer::BindSourceRequest {
                owner: self.db_id.0,
                kind,
                settings,
                credential,
                decode_env,
                mapper,
                refusal_policy,
                cursor,
                frontier: None,
                upstream,
                from_start,
            };
            self.serving.bind_source(&self.sources, retry_key, request).await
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
                self.storage.page_unread_suspension(&self.keeper_time, self.db_id.uuid(), end, erase_by).await;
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
