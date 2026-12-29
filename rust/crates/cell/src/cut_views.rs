//! The pool's one opener of cut views (`spec/read.allium` `CutView`): every one-off read of a database at a cut.
//!
//! Object roles (per `rtdb-object-boundaries`):
//! - [`CutViews`]: **Passive Object** opening a read-only seat at the observation a [`HeadSelector`] names,
//!   admitting it once under the floor in force and the committed family masks read after the replay (CV1, CV5, CV6),
//!   and counting it against one bound of open views (CV4). It runs no task and takes no writer tenure, no
//!   write seat of the log and no history pin (CV2).
//! - [`CutView`], [`ViewPermit`]: values a read holds until its last delivery; their fields are private, so a
//!   one-off read-only seat is obtained only from [`CutViews::open_cut_view`].

#[path = "cut_views_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod cut_views_step;

use std::sync::Arc;

use rtdb_budget::memory::MemoryBudget;
use rtdb_database::{DatabaseHandle, ScopeFilter as ViewScope, read_progress::InflightBasis, serving::HostedDatabase};
use rtdb_adapter_feeds::{read::ReadAdmission, read_capture::StatelessAnalyticalReader};
use rtdb_cell_registers::{pool_logs::ScopedLog, records::ControlRecords};
use rtdb_log::StorageRefusal;
use rtdb_served::claims::ClaimKeeper;
use rtdb_fold_persisted::restorable_floor::RestorableFloor;
use rtdb_store::register::{Db, Pool};
use {rtdb_storage_encoding::coord::{DatabaseId, TimedCut}, rtdb_value::error::{Anomaly, Result}, rtdb_domain::scope::ScopeFilter};
use rtdb_writer::{DatabaseOpener, WriterHandle};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use crate::followers::{CheckedReader, StandingScope, checked_reader};
use crate::observed::Observed;

/// A terminally sealed database under a confirmed, witnessed retention hold.
pub struct SealedHold {
    observed: Observed,
    pub pinned_floor: RestorableFloor,
}

impl SealedHold {
    pub(crate) fn new(observed: Observed, pinned_floor: RestorableFloor) -> Self {
        Self { observed, pinned_floor }
    }

    /// The ended database the hold was confirmed at, which a cut view opens (`HeadSelector::Sealed`).
    pub(crate) fn into_observed(self) -> Observed { self.observed }
}

/// Which observation of a database, and which prefix of its log, a cut view opens at. Every selector is admitted the same
/// way and counts against the same bound: the selector only chooses the observation and the seat's replay.
pub enum HeadSelector {
    /// The live database, read now by the opener, after the one pool, scope and standing check (CV6).
    Latest,
    /// A live database that the caller already observed and derived its read from, under the same check as `Latest`.
    Observed(Observed),
    /// A checked database that the caller observed, cold or awake: the seat replays its recorded prefix.
    Recorded(Observed),
    /// A terminally sealed database under a confirmed, witnessed retention hold.
    Sealed(SealedHold),
    /// An ended family member that the caller checked: the seat replays its final prefix.
    Ended(Observed),
}

/// One permit of the opener's bound of open views (CV4). Dropping it returns the permit.
pub struct ViewPermit(#[allow(dead_code)] OwnedSemaphorePermit);

/// One read of a database at a fixed cut: a read-only seat replayed once to the head its observation names, its
/// handle, the admission read after the replay, and the permit that counts it against the opener's bound until the
/// read drops it.
pub struct CutView {
    handle: Arc<DatabaseHandle>,
    admission: ReadAdmission,
    permit: ViewPermit,
}

impl CutView {
    pub fn handle(&self) -> &DatabaseHandle { &self.handle }

    /// The floor in force and family masks read after the seat replayed (CV1, CV5, N12-03a).
    pub fn admission(&self) -> &ReadAdmission { &self.admission }

    async fn head_for_basis(
        &self, basis: Option<rtdb_storage_encoding::coord::Cut>,
    ) -> Result<(rtdb_adapter_feeds::read_capture::UnopenedHead, rtdb_history::attachment::read_selector::ReadSelector)> {
        let handle = self.handle();
        // Retired before ahead: a cut below the floor in force refuses `cut-retired` even when it is also above the
        // view's head (`select`, `F > h`), so the floor is checked before the head admits the cut.
        if let Some(cut) = basis {
            self.admission().require_cut(cut.position())?;
        }
        Ok(match basis {
            Some(cut) => (
                handle.admitted_head(cut.position(), handle.monotonic().now()).await?,
                rtdb_history::attachment::read_selector::ReadSelector::exact(cut),
            ),
            None => (handle.applied_head().await?, rtdb_history::attachment::read_selector::ReadSelector::latest()),
        })
    }

    /// Serves the view as a hosted read-only database under `memory`, with the permit the caller holds until its reply
    /// is delivered.
    pub fn into_hosted(self, memory: Arc<MemoryBudget>) -> (HostedDatabase, ViewPermit) {
        (HostedDatabase::new(self.handle, memory), self.permit)
    }
}

/// A read pinned at one cut of a view ([`CutViews::open_at_basis`]).
pub struct BasisRead {
    pub reader: StatelessAnalyticalReader,
    pub read: rtdb_database::held_read::HeldRead,
    /// The view the read was captured from and the position and family masks it was captured under. The reader is fixed,
    /// so an erase that follows the capture is judged here before each delivery
    /// ([`DatabaseHandle::check_erased_since`]).
    pub source: Arc<DatabaseHandle>,
    pub inflight: InflightBasis,
    pub permit: ViewPermit,
}

/// Passive Object opening every one-off read of a pool database at a cut as a cut view: a read-only seat opened at
/// one observation from shared sealed storage (`UnitStore` + `rtdb-read-tiers`), with no writer tenure, no write seat of the
/// log and no replica task (CV2, R05-1).
///
/// At most `max_views` views are open at once across clones and across every [`HeadSelector`] (CV4): a view past the
/// bound is refused `ANALYTICAL_VIEWS_FULL` rather than queued, and its permit is released when the read drops it.
#[derive(Clone)]
pub struct CutViews {
    pool: Pool,
    log: ScopedLog,
    records: ControlRecords,
    opener: DatabaseOpener,
    /// Keeps a claim on every position that a view of a live database shows.
    claims: ClaimKeeper,
    analytical_memory: Arc<MemoryBudget>,
    cache_bytes: usize,
    views: Arc<Semaphore>,
}

impl CutViews {
    pub fn new(
        pool: Pool,
        log: ScopedLog,
        records: ControlRecords,
        opener: DatabaseOpener,
        claims: ClaimKeeper,
        analytical_memory: Arc<MemoryBudget>,
        cache_bytes: usize,
        max_views: usize,
    ) -> Self {
        let (cache_bytes, permits) = cut_views_step::limits(cache_bytes, max_views, Semaphore::MAX_PERMITS);
        Self {
            pool,
            log,
            records,
            opener,
            claims,
            analytical_memory,
            cache_bytes,
            views: Arc::new(Semaphore::new(permits)),
        }
    }

    pub fn pool(&self) -> &Pool { &self.pool }

    /// The same opener over another pool's log, for a read the caller authorized there (an owner archive whose Home
    /// pool is not this node's): it shares this opener's seats, its keeper of claims and its one bound of open views (CV4).
    pub fn in_pool(&self, pool: Pool, log: ScopedLog) -> Self {
        Self { pool, log, ..self.clone() }
    }

    pub fn log(&self) -> &ScopedLog { &self.log }

    pub fn opener(&self) -> &DatabaseOpener { &self.opener }

    pub fn claims(&self) -> &ClaimKeeper { &self.claims }

    pub fn memory(&self) -> &Arc<MemoryBudget> { &self.analytical_memory }

    /// The one opener (CV0): takes a permit or refuses `rtdb.analytical/views-full` at once (CV4), opens the read-only
    /// seat `selector` names, captures its replayed head once (CV2), and admits it under the floor in force and the
    /// committed family masks read after the replay (CV1, CV5, CV6).
    pub async fn open_cut_view(&self, db_id: DatabaseId, selector: HeadSelector) -> Result<CutView> {
        let attempt = Arc::clone(&self.views).try_acquire_owned();
        let permit = cut_views_step::acquired(attempt).ok_or_else(|| Anomaly::from_code(
            rtdb_cell_registers::errors::ANALYTICAL_VIEWS_FULL,
            "The node holds its bound of open cut views",
        ))?;
        let log = self.log.clone();
        let (seat, scope): (WriterHandle, Option<Arc<dyn ViewScope>>) = match selector {
            HeadSelector::Latest => self.live_seat(db_id, None).await?,
            HeadSelector::Observed(observed) => self.live_seat(db_id, cut_views_step::observed(observed)).await?,
            HeadSelector::Recorded(observed) => {
                let seat = self.opener.recorded_reader_at_head(log, observed).await?;
                self.claim(&seat, db_id).await?;
                (seat, None)
            }
            HeadSelector::Sealed(hold) => (self.opener.sealed_reader_at_head(log, hold.into_observed()).await?, None),
            HeadSelector::Ended(observed) => (self.opener.ended_member_reader(log, observed).await?, None),
        };
        let handle = DatabaseHandle::view(Arc::new(seat), scope).await?;
        let admission = handle.admit_replica_read(&handle.applied_head().await?, None).await?;
        Ok(CutView { handle: Arc::new(handle), admission, permit: ViewPermit(permit) })
    }

    /// A live selector's seat after the one pool, scope and standing check, with the scope the view keeps (CV6).
    async fn live_seat(
        &self, db_id: DatabaseId, observed: Option<Observed>,
    ) -> Result<(WriterHandle, Option<Arc<dyn ViewScope>>)> {
        let scope = StandingScope {
            pool: self.pool.clone(), log: self.log.clone(), records: self.records.clone(), db: Db(db_id.uuid()),
        };
        let CheckedReader { seat, scope, .. } = checked_reader(scope, &self.opener, observed).await?;
        self.claim(&seat, db_id).await?;
        Ok(cut_views_step::live_seat(seat, scope as Arc<dyn ViewScope>))
    }

    /// Has the claim kept on what the open `seat` shows. The seat replayed its prefix before, so the end of the log now covers it.
    async fn claim(&self, seat: &WriterHandle, db_id: DatabaseId) -> Result<()> {
        let end = self.log.log.tip(db_id).await.map_err(StorageRefusal::anomaly)?;
        self.claims.serve(seat.monotonic().as_ref(), db_id, end).await.map(drop)
    }

    /// Opens a cut view of `db_id` at its latest head and captures from it a cut-pinned [`StatelessAnalyticalReader`]
    /// and its admitted [`rtdb_database::held_read::HeldRead`] under this opener's isolated analytical
    /// [`MemoryBudget`] and `cache_bytes`, enforcing the floor in force (CV1), live family erasure masks (CV5) and the
    /// caller's explicit [`ScopeFilter`]. The caller holds the view and its permit until the statement's last batch
    /// (CV4), and judges each delivery against the erases that followed the capture.
    ///
    /// When `basis` is `Some(cut)`, reads exactly that cut, which must be at or below the view's head (CV3: refused
    /// `rtdb/basis-ahead` at once otherwise); when `basis` is `None`, reads at the view's head.
    pub async fn open_at_basis(
        &self,
        db_id: DatabaseId,
        basis: Option<rtdb_storage_encoding::coord::Cut>,
        reader_scope: ScopeFilter,
    ) -> Result<BasisRead> {
        basis.map_or(Ok(()), |cut| rtdb_fold_persisted::history::require_database(db_id.0, cut))?;
        let view = self.open_cut_view(db_id, HeadSelector::Latest).await?;
        let handle = view.handle();
        let (head, selector) = view.head_for_basis(basis).await?;
        let masked = view.admission().mask(&head);
        let inflight = InflightBasis::of(&masked);
        let isolated = handle.files().isolated_for_analytics(self.cache_bytes);
        let admitted = rtdb_adapter_feeds::read_capture::admit(&masked, &isolated, selector).await?;
        view.admission().require_cut(admitted.cut().basis.position())?;
        let reader = match basis {
            Some(_) => {
                let read_cut = admitted.cut();
                let timed_cut = TimedCut {
                    basis: read_cut.basis,
                    system_time: cut_views_step::basis_time(read_cut.recorded_time, masked.cut().system_time),
                };
                StatelessAnalyticalReader::open_at_cut(
                    masked,
                    isolated,
                    timed_cut,
                    Arc::clone(&self.analytical_memory),
                    reader_scope,
                )
                .await?
            }
            None => StatelessAnalyticalReader::from_head_cut(
                masked,
                isolated,
                Arc::clone(&self.analytical_memory),
                reader_scope,
            ),
        };
        let CutView { handle: source, permit, .. } = view;
        Ok(BasisRead { reader, read: rtdb_database::held_read::HeldRead::from(admitted), source, inflight, permit })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_support::{cell_logs::CellLogs, claims::{self, ClaimNodes}, hosted_cell::HostedCell};
    use rtdb_served::served::{Revocations, journal_id};
    use rtdb_value::timestamp::Timestamp;
    use uuid::Uuid;

    #[tokio::test]
    async fn an_answer_read_from_a_parked_database_does_not_leave_after_its_drop() {
        let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
        let id = Uuid::from_u128(0x702);
        cell.create(id).await;
        let writer = cell.writer(id, 1).await;
        cell.park(id, &writer).await;

        let memory = MemoryBudget::new(4 << 20);
        let pool = Pool::new(CellLogs::scope().pool.name.as_str());
        let views = CutViews::new(pool, cell.logs().observer_pool(), cell.records(), cell.storage().clone(), claims::kept(), memory, 2 << 20, 1);
        let BasisRead { source, inflight, permit: _permit, .. } =
            views.open_at_basis(DatabaseId::from(id), None, ScopeFilter::Database).await.unwrap();
        for _ in 0..3 {
            source.check_erased_since(&inflight).await.expect("each delivery of a parked database is served");
        }

        cell.logs().end(id).await.unwrap();
        let refused = source.check_erased_since(&inflight).await.expect_err("the drop ends every answer of the view");
        assert!(refused.is_gone(), "{refused:?}");
    }

    #[tokio::test]
    async fn a_view_whose_claim_no_node_keeps_is_refused() {
        let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
        let id = Uuid::from_u128(0x703);
        cell.create(id).await;
        let _writer = cell.writer(id, 1).await;
        let nodes = Arc::<ClaimNodes>::default();
        nodes.refuse();
        let views = CutViews::new(
            Pool::new(CellLogs::scope().pool.name.as_str()), cell.logs().observer_pool(), cell.records(), cell.storage().clone(),
            nodes.keeper(), MemoryBudget::new(4 << 20), 2 << 20, 1,
        );
        let refused = views.open_cut_view(DatabaseId::from(id), HeadSelector::Latest).await.err().expect("no node keeps the claim");
        assert_eq!(refused.code, rtdb_cell_registers::errors::SERVED_CLAIMS);
    }

    /// The journal of a pool member confirms the position in the log itself, and the end of the log settles the claim.
    #[tokio::test]
    async fn a_pool_member_journals_what_a_view_shows_until_the_log_parks_over_it() {
        let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
        let id = Uuid::from_u128(0x704);
        let db_id = DatabaseId::from(id);
        cell.create(id).await;
        let writer = cell.writer(id, 1).await;
        let journal = Arc::new(Revocations::new(journal_id(&CellLogs::scope().cell, Uuid::from_u128(9)), cell.logs().pool_log(9).log));
        journal.open().await.unwrap();
        let views = CutViews::new(
            Pool::new(CellLogs::scope().pool.name.as_str()), cell.logs().observer_pool(), cell.records(), cell.storage().clone(),
            ClaimKeeper::Own(Arc::clone(&journal)), MemoryBudget::new(4 << 20), 2 << 20, 1,
        );
        views.open_cut_view(db_id, HeadSelector::Latest).await.unwrap();
        assert_eq!(journal.open_databases(), [id]);

        let end = cell.logs().committed(id).await.unwrap();
        journal.serve_position(db_id, end.next().unwrap()).await.expect_err("the log committed nothing there");

        cell.park(id, &writer).await;
        journal.settle_owed().await.unwrap();
        assert!(journal.open_databases().is_empty());
        assert!(journal.raised().is_empty());
    }

    #[tokio::test]
    async fn cut_views_open_without_a_writer_seat_or_replica_and_refuse_writes() {
        use crate::test_support::{cell_logs::CellLogs, hosted_cell::HostedCell};
        use rtdb_tx::transact::{Cell as TxCell, Effects, GuardedWrite, Row, RowEffect, Window};
        use rtdb_storage_encoding::{id::{EntityId, TableRef}, value::Value};

        let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
        let id = Uuid::from_u128(0x701);
        let db_id = DatabaseId::from(id);
        cell.create(id).await;
        let writer = cell.writer(id, 1).await;

        let write = GuardedWrite {
            adapter: None,
            request_digest: None,
            request_memory: None,
            anchor: Default::default(),
            key: rtdb_domain::retry_identity::RetryIdentity::perpetual([7; 16]).unwrap(),
            require: vec![],
            window: Window::default(),
            guards: vec![],
            otherwise: Effects::default(),
            requires: vec![],
            then: RowEffect::Put {
                table: TableRef::new("public", "analytics_t"),
                rows: vec![Row {
                    id: EntityId::Integer(1),
                    valid: None,
                    cells: [("k".into(), TxCell::Value(Value::Utf8("v".into())))].into(),
                }],
                if_absent: false,
            }
            .into(),
        };
        let committed = writer.transact(write.clone()).await.unwrap();
        let cut = TimedCut {
            basis: committed.basis,
            system_time: committed.system_time,
        };

        let scope = CellLogs::scope();
        let analytical_memory = MemoryBudget::new(4 << 20);
        let views = CutViews::new(
            Pool::new(scope.pool.name.as_str()),
            cell.logs().observer_pool(),
            cell.records(),
            cell.storage().clone(),
            claims::kept(),
            Arc::clone(&analytical_memory),
            2 << 20,
            2,
        );

        let (hosted, view) = views.open_cut_view(db_id, HeadSelector::Latest).await.unwrap().into_hosted(Arc::clone(&analytical_memory));
        let hosted = hosted.with_serving_role(rtdb_database::serving::ServingRole::StatelessAnalytical);
        assert!(hosted.is_stateless_analytical());
        assert_eq!(hosted.require_writable().unwrap_err().code, rtdb_adapter_feeds::errors::FOLLOWER_SOURCE);
        assert_eq!(hosted.local_writer_epoch().await, None);
        assert!(!hosted.handle().follows() && !hosted.handle().is_seat());
        assert!(hosted.handle().follower_runtime().unwrap().is_none());
        let second = views.open_cut_view(db_id, HeadSelector::Latest).await.unwrap();
        let refused = views.open_cut_view(db_id, HeadSelector::Latest).await.err().expect("a third concurrent view is refused");
        assert_eq!(refused.code, rtdb_cell_registers::errors::ANALYTICAL_VIEWS_FULL);
        drop(second);

        let fixed = hosted.handle().applied_head().await.unwrap();
        assert_eq!(fixed.cut().basis, cut.basis);
        assert!(fixed.contains_table(&TableRef::new("public", "analytics_t")));
        let later = writer.transact(GuardedWrite {
            key: rtdb_domain::retry_identity::RetryIdentity::perpetual([8; 16]).unwrap(), ..write.clone()
        }).await.unwrap();
        assert_eq!(hosted.handle().applied_head().await.unwrap().cut().basis, cut.basis);
        let ahead = hosted.handle().admitted_head(later.basis.position(), hosted.handle().monotonic().now()).await.unwrap_err();
        assert_eq!(ahead.code, rtdb_value::errors::BASIS_AHEAD);
        drop((hosted, view));

        let BasisRead { reader, permit, .. } = views
            .open_at_basis(db_id, Some(cut.basis), ScopeFilter::Database)
            .await
            .unwrap();
        let (held, _) = views.open_cut_view(db_id, HeadSelector::Latest).await.unwrap().into_hosted(Arc::clone(&analytical_memory));
        let refused = views.open_cut_view(db_id, HeadSelector::Latest).await.err().expect("a Flight read holds its permit");
        assert_eq!(refused.code, rtdb_cell_registers::errors::ANALYTICAL_VIEWS_FULL);
        drop((held, permit));
        assert_eq!(reader.database_id(), db_id.0);
        assert_eq!(reader.cut().basis, cut.basis);
        assert!(reader.head().contains_table(&TableRef::new("public", "analytics_t")));

        let BasisRead { reader: basis_reader, read: basis_read, .. } = views
            .open_at_basis(db_id, Some(committed.basis), ScopeFilter::Denied)
            .await
            .unwrap();
        assert_eq!(basis_reader.cut().basis, committed.basis);
        assert_eq!(basis_read.cut().basis, committed.basis);
        assert_eq!(basis_reader.reader_scope(), &ScopeFilter::Denied);

        let BasisRead { reader: latest_reader, read: latest_read, source, inflight, .. } = views
            .open_at_basis(db_id, None, ScopeFilter::Database)
            .await
            .unwrap();
        assert_eq!(latest_reader.database_id(), db_id.0);
        assert_eq!(latest_read.cut().basis, later.basis);
        source.check_erased_since(&inflight).await.expect("nothing was erased after the capture");
        cell.pass_writes();
        let erased = writer.transact(GuardedWrite {
            key: rtdb_domain::retry_identity::RetryIdentity::perpetual([9; 16]).unwrap(),
            then: RowEffect::Erase {
                table: TableRef::new("public", "analytics_t"), ids: vec![EntityId::Integer(1)],
            }.into(),
            ..write.clone()
        }).await.unwrap();
        cell.past_lease();
        let past_deadline = erased.system_time.0 + 86_400_000_000;
        cell.set_time(past_deadline);
        let refused = source.check_erased_since(&inflight).await.expect_err("a fixed view judges an erase its head never folded");
        assert_eq!(refused.code, rtdb_fold_core::errors::ERASED_SINCE_BASIS);
        assert!(erased.basis.position() > latest_read.cut().basis.position());

        let foreign_cut = rtdb_storage_encoding::coord::Cut::new([0xff; 16], committed.basis.position());
        let foreign_err = views
            .open_at_basis(db_id, Some(foreign_cut), ScopeFilter::Database)
            .await
            .err()
            .expect("foreign database id must be refused");
        assert_eq!(foreign_err.code, rtdb_database::errors::FOREIGN_BASIS);
    }

    /// Another writer took the seat after the commit was acknowledged, and it wrote nothing itself.
    #[tokio::test]
    async fn a_view_under_the_next_writer_misses_no_commit_of_the_last_one() {
        use rtdb_tx::transact::{Cell as TxCell, Effects, GuardedWrite, Row, RowEffect, Window};
        use rtdb_storage_encoding::{id::{EntityId, TableRef}, value::Value};

        let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
        let id = Uuid::from_u128(0x702);
        let db_id = DatabaseId::from(id);
        cell.create(id).await;
        let writer = cell.writer(id, 1).await;
        let acknowledged = writer.transact(GuardedWrite {
            adapter: None,
            request_digest: None,
            request_memory: None,
            anchor: Default::default(),
            key: rtdb_domain::retry_identity::RetryIdentity::perpetual([7; 16]).unwrap(),
            require: vec![],
            window: Window::default(),
            guards: vec![],
            otherwise: Effects::default(),
            requires: vec![],
            then: RowEffect::Put {
                table: TableRef::new("public", "analytics_t"),
                rows: vec![Row {
                    id: EntityId::Integer(1),
                    valid: None,
                    cells: [("k".into(), TxCell::Value(Value::Utf8("v".into())))].into(),
                }],
                if_absent: false,
            }
            .into(),
        }).await.unwrap();
        let _successor = cell.writer(id, 2).await;

        let memory = MemoryBudget::new(4 << 20);
        let views = CutViews::new(
            Pool::new(CellLogs::scope().pool.name.as_str()), cell.logs().observer_pool(), cell.records(), cell.storage().clone(),
            claims::kept(), Arc::clone(&memory), 2 << 20, 2,
        );
        let (hosted, _view) = views.open_cut_view(db_id, HeadSelector::Latest).await.unwrap().into_hosted(memory);
        assert!(hosted.handle().applied_head().await.unwrap().cut().basis.position() >= acknowledged.basis.position());
    }
}
