//! Raising a database's history floor (wave 46 R1, spec/history.allium `RaiseFloor`): one act that moves the head
//! catalog's read floor, the head annex's restorable floor and the next root's `writer_history_floor` together, so the
//! history below the raised floor is refused to every read and left to collection.

use futures::StreamExt;
use rtdb_fold_persisted::{durable_roots::retained::RegisteredRetainedRoot, sections::{HistoryFloorRaised, RootPublish}};
use rtdb_log::segment_log::next;
use rtdb_tx::log_entry::RecordLog;
use rtdb_log::restorable_floor::RestorableFloor;
use rtdb_tx::floor::{FloorClamp, FloorHolder, FloorRaise};
use rtdb_unit_store::crypt::lineage::{self, Birth, Parent};
use rtdb_value::{coord::Version, timestamp::Timestamp};

use super::*;

impl WriterCore {
    /// Raises this database's history floor to the batch at `requested` (spec/history.allium `RaiseFloor`).
    /// The raise is clamped to the lowest cut a live hold, a scoped hold, a pinned read or a fork child's birth still
    /// reads; a clamped raise goes as far as the clamp and says what held it.
    /// Above the floor in force it logs a `HistoryFloorRaised`, whose fold refuses every read below it from the record
    /// on, raises the head annex's restorable floor, and publishes a root at the head that records it as its
    /// `writer_history_floor`; the roots, files and log below it are then collectable. At or below the floor in force it
    /// changes nothing. A repeat after an interrupted raise finishes it.
    /// Admitted as erasure, so a suspended database is still purged. Refuses `rtdb.multi/floor-past-head` for a cut past
    /// the head.
    ///
    /// A database of more than one shard raises through [`Plane::raise_floor`](super::plane::Plane::raise_floor), under one guarantee
    /// (SHARD-v2 A13, A21, V6'): the raise is one global `HistoryFloorRaised` on home's stream at the version `vg` it
    /// takes, stamped at `vg` on every shard, and **it is visible-class**: no shard other than home is granted above `vg`
    /// before it folded it. It is answered only once home and **every** shard acknowledged folding it, so after the
    /// answer no shard serves a read below the floor, an idle shard with no grant included. Each shard clamps the
    /// requested floor by its own pins, the minimum across shards is where it goes, and the reply names the shard whose
    /// hold clamped it. The wait is bounded by one detection interval: a shard silent that long is failed over (§7), its
    /// successor folds the raise from home's log before it serves, and the call is refused Busy `rtdb.shard/floor-unacked`
    /// (a repeat finishes the raise). A database of one shard is unchanged.
    pub async fn raise_floor(&mut self, requested: u64) -> Result<FloorRaise> {
        self.require_admitted(rtdb_tx::request::RequestKind::Erasure)?;
        if self.is_sharded() {
            return self.order_raise_floor(Version(requested)).await;
        }
        self.refresh().await?;
        let writer_epoch = self.authority()?;
        let head = self.state().transactions.head().clone();
        if requested > head.cut().basis.position() {
            return Err(Anomaly::from_code(crate::errors::FLOOR_PAST_HEAD, "A history floor is raised to a batch at or below the head"));
        }
        let clamp = self.floor_clamp(&head).await?.filter(|clamp| clamp.at < requested);
        let raised_to = clamp.map_or(requested, |clamp| clamp.at);
        let in_force = super::flush::history_floor_in_force(&self.db_log.seat().ok_or_else(no_writer)?.log).await?;
        if raised_to > in_force && head.meta.raised_floor().is_none_or(|raised| raised_to > raised.position) {
            let time = rtdb_fold_persisted::persisted::batch_time(&head, &self.buffers, Version(raised_to)).await?;
            let section = rtdb_value::schema::Framed::encode(&HistoryFloorRaised { position: Version(raised_to), time: time.0 })?
                .into_untyped();
            head.meta.fold_control(&section, head.meta.head().basis.position())?;
            self.writes().append_sections(writer_epoch, rtdb_history::Entry::new(vec![section])?).await?;
        }
        let _ = self.flush_writer().finish_raised_floor(writer_epoch).await?;
        let log = &self.db_log.seat().ok_or_else(no_writer)?.log;
        let observed = log.observe_head().await.map_err(rtdb_log::log_error)?;
        let history = rtdb_log::restorable_floor::RetainedHistory::from_head(&observed.head).map_err(rtdb_log::log_error)?;
        let floor = history.in_force;
        if history.collected_before < raised_to.min(floor.position) {
            self.flush_read().report_collection().await?;
        }
        rtdb_unit_store::held_answers::HeldAnswers::new(Arc::clone(&self.store), self.options.database)
            .retire_before(floor.position).await?;
        Ok(FloorRaise { requested, raised_to, floor, clamp })
    }

    /// Whether the last raise this head folded is not yet in force: the head annex's floor, or the newest root's
    /// `writer_history_floor`, still lies below the first batch at the raised time.
    pub(super) async fn floor_raise_pending(&self) -> Result<bool> {
        let head = self.state().transactions.head().clone();
        let Some(raised) = head.meta.raised_floor() else { return Ok(false) };
        let expected = rtdb_fold_persisted::persisted::batch_written_at(&head, &self.buffers, raised.time).await?.0;
        let in_force = super::flush::history_floor_in_force(&self.db_log.seat().ok_or_else(no_writer)?.log).await?;
        let recorded = self.state().newest_root().map(|root| root.root_publish.writer_history_floor);
        Ok(in_force < expected || recorded.is_none_or(|recorded| recorded < expected))
    }

    /// Reads the lane hold from the keeper deadline root, including the parked reader's registered head.
    pub(super) async fn reaction_history_after(&self) -> Result<Option<Version>> {
        if self.options.row_deadline_store.is_none() || self.state().transactions.head().meta.placed() {
            return Ok(None);
        }
        let log = self.db_log.seat().map(|seat| &seat.log).or_else(|| self.seat.fresh.as_ref().map(|fresh| fresh.log()));
        let Some(log) = log else { return Ok(None); };
        let observed = log.head().await.map_err(rtdb_log::log_error)?;
        self.reaction_history_at(log, &observed, None).await
    }

    pub(super) async fn reaction_history_at(
        &self, log: &rtdb_log::DatabaseLog, observed: &logkeeper_contract::Versioned<logkeeper_contract::Head>,
        cap: Option<Version>,
    ) -> Result<Option<Version>> {
        use rtdb_fold_persisted::row_deadlines::RowDeadlineIndex;
        use rtdb_log::deadline::RowDeadlineRoots;
        use rtdb_store::register::{Db, Pool};

        let head = self.state().transactions.head();
        if head.meta.placed() { return Ok(None); }
        let Some(objects) = &self.options.row_deadline_store else { return Ok(None); };
        let Some(slots) = log.retained_deadline_slots(observed).await.map_err(rtdb_log::log_error)? else { return Ok(None); };
        let pool = Pool::new(log.db.pool.name.as_str());
        let index = RowDeadlineIndex::new(objects, &self.options.memory, &pool, Db(log.database()));
        let roots = RowDeadlineRoots { slots: Some(slots), fired: None };
        match cap {
            None => index.reaction_history_after(roots, head.cut().basis.version()).await,
            Some(cap) => match index.reaction_cut(roots, cap).await? {
                Some((_, checkpoint)) => index.reaction_history_after(checkpoint, cap).await,
                None => Ok(None),
            },
        }
    }

    /// The lowest cut of this database something still reads, which no raise passes: a live pin from its cursor (or
    /// its batch), a live scoped hold from its floor's batch, a pinned read from its batch, and the birth cut of every
    /// fork child, pending (its fork pin) or linked (its lineage manifest). A disposed, unlinked child holds nothing.
    pub async fn floor_clamp(&self, head: &HeadState) -> Result<Option<FloorClamp>> {
        self.floor_clamp_with_pin(head, self.pinned_floor_time()).await
    }

    pub(super) async fn floor_clamp_with_pin(
        &self, head: &HeadState, pinned_floor_time: Option<Timestamp>,
    ) -> Result<Option<FloorClamp>> {
        let mut lowest = None::<FloorClamp>;
        let mut hold = |holder, at: u64| {
            if lowest.is_none_or(|clamp| at < clamp.at) {
                lowest = Some(FloorClamp { holder, at, shard: None });
            }
        };
        if let Some(after) = self.reaction_history_after().await? {
            hold(FloorHolder::Hold, after.0);
        }
        for (_, pin) in head.meta.live_pins(None) {
            let at = match pin.after {
                Some(after) => after,
                None => rtdb_fold_persisted::persisted::batch_at(head, &self.buffers, pin.time).await?.0,
            };
            hold(FloorHolder::Hold, at);
        }
        if let Some(floor) = head.meta.live_scoped_hold_floor(None) {
            hold(FloorHolder::ScopedHold, rtdb_fold_persisted::persisted::batch_at(head, &self.buffers, floor).await?.0);
        }
        if let Some(time) = pinned_floor_time {
            hold(FloorHolder::PinnedCut, rtdb_fold_persisted::persisted::batch_at(head, &self.buffers, time).await?.0);
        }
        for (_, pinned) in head.meta.fork_pins() {
            let registered = RegisteredRetainedRoot::require(
                self.store.as_ref(), self.options.database, logkeeper_contract::Lsn(pinned.at.0), pinned.root,
            ).await?;
            let selected = self.fork_pin_version(registered).await?;
            hold(FloorHolder::ForkBirth, selected.0);
        }
        for child in lineage::children(self.store.as_ref(), self.options.database).await? {
            if let Some(Parent { birth: Birth::Fork { at, .. }, .. }) = lineage::lineage(self.store.as_ref(), child).await?.born_of {
                hold(FloorHolder::ForkBirth, at);
            }
        }
        Ok(lowest)
    }
    /// The registered catalog's publication selects the pin's version.
    /// A live placed Home publication can be pinned after the log append and before its checkpoint object is written.
    async fn fork_pin_version(&self, registered: RegisteredRetainedRoot) -> Result<Version> {
        match registered.image(self.store.as_ref()).await {
            Ok((_, root)) => return Ok(root.root_publish.frontier),
            Err(error) if self.is_sharded() && error.code == rtdb_blob::error::MISSING_OBJECT => {}
            Err(error) => return Err(error),
        }
        let (root_lsn, digest) = registered.identity();
        let publish_at = next(logkeeper_contract::Lsn(root_lsn.0))?;
        let log = self.segment_log();
        let mut records = log.records(publish_at..=publish_at);
        if let Some(record) = records.next().await {
            let (at, bytes) = record.map_err(super::flush::flush_chain_scan_error)?;
            let entry = log.decode(at, &bytes)?;
            if let Some(RootPublish(publish)) = entry.sections.decode_section::<RootPublish>()?
                && (publish.through, publish.root) == (root_lsn, digest)
            {
                return Ok(publish.frontier);
            }
        }
        Err(Anomaly::from_code(rtdb_fold_persisted::errors::BASIS_RETIRED, "The pinned catalog's exact publication is unavailable"))
    }
}
