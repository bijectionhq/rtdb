//! Raising a database's history floor (wave 46 R1, spec/history.allium `RaiseFloor`): one act that moves the head
//! catalog's read floor, the head annex's restorable floor and the next root's `writer_history_floor` together, so the
//! history below the raised floor is refused to every read and left to collection.

use rtdb_fold_persisted::{
    durable_roots::retained::RegisteredRetainedRoot, persisted::{first_surviving_version_at_or_after, retention_version_at},
    sections::HistoryFloorRaised,
};
use rtdb_history::history_pin::{HistoryPinState, HoldingPins};
use rtdb_log::restorable_floor::RestorableFloor;
use rtdb_history::history_pin::{FloorClamp, FloorHolder};
use rtdb_tx::floor::FloorRaise;
use rtdb_lineage::lineage;
use rtdb_value::{coord::Version, error::Remedy, timestamp::Timestamp};

use super::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod raise_step;
use raise_step::{PinReport, ReactionWindow, clamps_further, needs_record, raise_end, unfinished};

impl WriterCore {
    /// Raises this database's history floor to the batch at `requested` (spec/history.allium `RaiseFloor`).
    /// The raise is clamped to the lowest cut a live hold, a scoped hold, a pinned read or a fork child's birth still
    /// reads; a clamped raise goes as far as the clamp and says what held it.
    /// Above the floor in force it logs a `HistoryFloorRaised`, whose fold refuses every read below it from the record
    /// on, raises the head annex's restorable floor, and publishes a root at the head that records it as its
    /// `writer_history_floor`; the roots, files and log below it are then collectable. At or below the floor in force it
    /// changes nothing. A repeat after an interrupted raise finishes it.
    /// No ordered raise passes the fence of a standing suspension, so a suspended writer refuses every raise and the caller
    /// resumes first. What an erase has to remove goes at its deadline without one. Refuses `rtdb.multi/floor-past-head` for a
    /// cut past the head.
    pub async fn raise_floor(&mut self, requested: u64) -> Result<FloorRaise> {
        self.require_admitted(rtdb_tx::request::RequestKind::Write)?;
        self.refresh().await?;
        let writer_epoch = self.authority()?;
        let head = self.require_prefix()?.transactions.head().clone();
        if !raise_step::within_head(requested, head.cut().basis.position()) {
            return Err(Anomaly::from_code(crate::errors::FLOOR_PAST_HEAD, "A history floor is raised to a batch at or below the head")
                .with_remedy(Remedy::CutPastHead { greatest: Some(head.cut().basis.position()) }));
        }
        let clamp = self.floor_clamp(&head).await?.filter(|clamp| raise_step::limits_raise(clamp.at, requested));
        let pins = match clamp {
            Some(FloorClamp { holder: FloorHolder::Hold, at }) => self.pins_that_clamp(&head, at, requested).await?,
            _ => None,
        };
        let raised_to = raise_end(requested, clamp.map(|clamp| clamp.at));
        let in_force = super::flush::history_floor_in_force(&self.db_log.seat().ok_or_else(no_writer)?.log).await?;
        if needs_record(raised_to, in_force, head.meta.raised_floor().map(|raised| raised.position)) {
            let time = rtdb_fold_persisted::persisted::batch_time(&head, &self.buffers, Version(raised_to)).await?;
            let section = rtdb_value::schema::Framed::encode(&HistoryFloorRaised { position: Version(raised_to), time: time.0 })?;
            head.meta.fold_control(&section, head.meta.head().basis.position())?;
            self.writes().append_sections(writer_epoch, rtdb_history::Entry::new(vec![section])?).await?;
        }
        // The raise is recorded, here or earlier. A later writer or a repeat finishes it, so an error does not undo it.
        let floor = self.finish_ordered_raise(writer_epoch, raised_to).await.map_err(Anomaly::with_prior_use_unknown)?;
        Ok(FloorRaise { requested, raised_to, floor, clamp, pins })
    }

    /// Puts the recorded raise to `raised_to` in force and ends what it passed. Returns the floor in force.
    async fn finish_ordered_raise(&mut self, writer_epoch: AppendAuthority, raised_to: u64) -> Result<RestorableFloor> {
        if let Err(refused) = self.flush_writer().finish_raised_floor(writer_epoch).await {
            if refused.code != rtdb_fold_persisted::errors::ROOT_PAGE_UNREADABLE { return Err(refused); }
            let state = self.require_prefix()?;
            let raised = state.transactions.head().meta.raised_floor().map(|raised| raised.position);
            let cut = state.cut.as_ref().map(|cut| cut.meta.raised_floor().map(|raised| raised.position));
            if !raise_step::roll_past_cut(cut, raised) { return Err(refused); }
            // A database that stores no root takes no write in the end, and the raise is its way back.
            if !matches!(self.seat_lifecycle().roll_past_cut().await?, Roll::InPlace(_)) { return Err(refused); }
            let _ = self.flush_writer().finish_raised_floor(writer_epoch).await?;
        }
        let log = &self.db_log.seat().ok_or_else(no_writer)?.log;
        let observed = log.observe_head().await.map_err(rtdb_log::log_error)?;
        let history = rtdb_log::restorable_floor::RetainedHistory::from_head(&observed.head).map_err(rtdb_log::log_error)?;
        let floor = history.in_force;
        self.end_passed_answers(floor.position).await?;
        if raise_step::collection_owed(history.collected_before, raised_to, floor.position) {
            // The next root or the park reports the collection again.
            self.flush_read().arm_collect().await;
        }
        Ok(floor)
    }

    /// Whether the last raise this head folded is not yet in force: the head annex's floor, or the newest root's
    /// `writer_history_floor`, still lies below the first batch at the raised time.
    pub(super) async fn floor_raise_pending(&self) -> Result<bool> {
        let head = self.require_prefix()?.transactions.head().clone();
        let Some(raised) = head.meta.raised_floor() else { return Ok(false) };
        let expected = first_surviving_version_at_or_after(&head, &self.buffers, raised.time).await?
            .unwrap_or(head.cut().basis.version()).0;
        let in_force = super::flush::history_floor_in_force(&self.db_log.seat().ok_or_else(no_writer)?.log).await?;
        let recorded = self.require_prefix()?.newest_root().map(|root| root.root_publish.writer_history_floor);
        Ok(unfinished(expected, in_force, recorded))
    }

    /// Reads the lane hold from the keeper deadline root, including the parked reader's registered head.
    pub(super) async fn reaction_history_after(&self) -> Result<Option<Version>> {
        if self.options.row_deadline_store.is_none() { return Ok(None); }
        let placed = self.require_prefix()?.transactions.head().meta.placed();
        let Some(log) = raise_step::reaction_log(
            placed, self.db_log.seat().map(|seat| &seat.log), self.seat.fresh.as_ref().map(|fresh| fresh.log()),
        ) else { return Ok(None); };
        let observed = log.head().await.map_err(rtdb_log::log_error)?;
        self.reaction_history_at(log, &observed, None).await
    }

    /// The lowest version whose history something outside the pins still needs, for a floor through `through` under `window`:
    /// the reaction lane's, the fence of a standing suspension, or the birth cut of a linked child ([`crate::retention::RetentionSnapshot::held_lane`]).
    pub(super) async fn history_lane(&self, through: Timestamp, window: Duration) -> Result<Option<Version>> {
        let after = self.reaction_history_after().await?;
        self.fork_history().retention_snapshot()?.held_lane(after, through, window).await
    }

    pub(super) async fn reaction_history_at(
        &self, log: &rtdb_log::DatabaseLog, observed: &logkeeper_contract::Versioned<logkeeper_contract::Head>,
        cap: Option<Version>,
    ) -> Result<Option<Version>> {
        use rtdb_row_deadlines::RowDeadlineIndex;
        use rtdb_log::deadline::RowDeadlineRoots;
        use rtdb_store::register::Db;

        let head = self.require_prefix()?.transactions.head();
        if head.meta.placed() { return Ok(None); }
        let Some(objects) = &self.options.row_deadline_store else { return Ok(None); };
        let Some(slots) = log.retained_deadline_slots(observed).await.map_err(rtdb_log::log_error)? else { return Ok(None); };
        let index = RowDeadlineIndex::new(objects, &self.options.memory, log.db.cell.as_str(), Db(log.database()))
            .with_lineage(head.snapshot().lineage_keys());
        let roots = RowDeadlineRoots { slots: Some(slots), fired: None };
        match raise_step::reaction_window(head.cut().basis.version().0, head.meta.floor_version().0, cap.map(|v| v.0)) {
            ReactionWindow::Live(at, floor) => index.reaction_history_after(roots, Version(at), Version(floor)).await,
            ReactionWindow::Checkpoint(end) => match index.reaction_cut(roots, Version(end)).await? {
                Some((_, checkpoint)) => index.reaction_history_after(checkpoint, Version(end), Version(0)).await,
                None => Ok(None),
            },
        }
    }

    /// The lowest cut still held by a live history pin, a scoped hold, a pinned read or a fork child.
    /// A time-based hold uses the surviving history, holding the cap when its time falls in an undone interval.
    /// A pending fork holds its pinned cut and a linked child holds its birth cut.
    pub async fn floor_clamp(&self, head: &HeadState) -> Result<Option<FloorClamp>> {
        self.floor_clamp_with_pin(head, self.pinned_floor_time()).await
    }

    pub(super) async fn floor_clamp_with_pin(
        &self, head: &HeadState, pinned_floor_time: Option<Timestamp>,
    ) -> Result<Option<FloorClamp>> {
        let mut lowest = None::<FloorClamp>;
        let mut hold = |holder, at: u64| {
            if clamps_further(lowest.map(|clamp| clamp.at), at) {
                lowest = Some(FloorClamp { holder, at });
            }
        };
        if let Some(after) = self.reaction_history_after().await? {
            hold(FloorHolder::Hold, after.0);
        }
        for (_, pin) in head.meta.live_pins(None) {
            hold(FloorHolder::Hold, self.held_at(head, pin).await?);
        }
        if let Some(floor) = head.meta.live_scoped_hold_floor(None) {
            hold(FloorHolder::ScopedHold, retention_version_at(head, &self.buffers, floor).await?.0);
        }
        if let Some(time) = pinned_floor_time {
            hold(FloorHolder::PinnedCut, retention_version_at(head, &self.buffers, time).await?.0);
        }
        for (_, pinned) in head.meta.fork_pins() {
            let registered = RegisteredRetainedRoot::require(
                self.store.as_ref(), self.options.database, logkeeper_contract::Lsn(pinned.at.0), pinned.root,
            ).await?;
            let (_, root) = registered.image(self.store.as_ref()).await?;
            hold(FloorHolder::ForkBirth, root.root_publish.frontier.0);
        }
        for at in lineage::birth_cuts(self.store.as_ref(), self.options.database).await? {
            hold(FloorHolder::ForkBirth, at);
        }
        Ok(lowest)
    }

    /// The version that a live pin keeps readable.
    async fn held_at(&self, head: &HeadState, pin: HistoryPinState) -> Result<u64> {
        Ok(match pin.after {
            Some(after) => after,
            None => retention_version_at(head, &self.buffers, pin.time).await?.0,
        })
    }

    /// The live pins that hold below `requested`, if one of them holds at `clamp`, where the raise ended.
    async fn pins_that_clamp(&self, head: &HeadState, clamp: u64, requested: u64) -> Result<Option<HoldingPins>> {
        let mut below = Vec::new();
        let mut witnessed = false;
        for (name, pin) in head.meta.live_pins(None) {
            let at = self.held_at(head, pin).await?;
            match raise_step::pin_report(at, requested, clamp) {
                PinReport::Outside => continue,
                PinReport::Below => {}
                PinReport::Witness => witnessed = true,
            }
            below.push((at, name, pin));
        }
        if !witnessed { return Ok(None); }
        Ok(HoldingPins::of(below))
    }
}
