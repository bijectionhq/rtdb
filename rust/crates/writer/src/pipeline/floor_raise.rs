//! Raising a database's history floor (wave 46 R1, spec/history.allium `RaiseFloor`): one act that moves the head
//! catalog's read floor, the restorable floor that the cell records and the next root's `writer_history_floor` together, so the
//! history below the raised floor is refused to every read and left to collection.

use rtdb_fold_persisted::{
    persisted::{first_surviving_version_at_or_after, retention_version_at},
    sections::HistoryFloorRaised,
};
use rtdb_history::history_pin::{HistoryPinState, HoldingPins};
use rtdb_fold_contract::restorable_floor::RestorableFloor;
use rtdb_history::history_pin::{FloorClamp, FloorHolder};
use rtdb_tx::floor::FloorRaise;
use rtdb_unit_store::lineage;
use rtdb_storage_encoding::coord::Version;
use rtdb_value::{error::Remedy, timestamp::Timestamp};

use super::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod raise_step;
use raise_step::{PinReport, clamps_further, needs_record, unfinished};

impl WriterCore {
    /// Raises this database's history floor to the batch at `requested` (spec/history.allium `RaiseFloor`).
    /// The raise is clamped to the lowest cut a live hold, a scoped hold, a pinned read or a fork child's birth still
    /// reads; a clamped raise goes as far as the clamp and says what held it.
    /// Above the floor in force it logs a `HistoryFloorRaised`, whose fold refuses every read below it from the record
    /// on, has the cell raise the restorable floor, and publishes a root at the head that records it as its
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
        require_within_head(requested, head.cut().basis)?;
        let candidate = self.floor_clamp(&head).await?;
        let (clamp, raised_to) = raise_step::clamp_step(requested, candidate.map(|held| (held.at, held)));
        let pins = match clamp {
            Some(FloorClamp { holder: FloorHolder::Hold, at }) => self.pins_that_clamp(&head, at, requested).await?,
            _ => None,
        };
        let in_force = self.floor_in_force().await?.position;
        if needs_record(raised_to, in_force, head.meta.raised_floor().map(|raised| raised.position)) {
            self.order_raise(writer_epoch, &head, raised_to).await?;
        }
        // The raise is recorded, here or earlier. A later writer or a repeat finishes it, so an error does not undo it.
        let floor = self.finish_ordered_raise(writer_epoch, raised_to).await.map_err(Anomaly::with_prior_use_unknown)?;
        Ok(FloorRaise { requested, raised_to, floor, clamp, pins })
    }

    /// Records the raise to `raised_to`, once the head can fold it.
    async fn order_raise(&mut self, writer_epoch: AppendAuthority, head: &HeadState, raised_to: u64) -> Result<()> {
        let time = rtdb_fold_persisted::persisted::batch_time(head, &self.buffers, Version(raised_to)).await?;
        let section = rtdb_storage_encoding::schema::Framed::encode(&HistoryFloorRaised { position: Version(raised_to), time: time.0 })?;
        head.meta.fold_control(&section, head.meta.head().basis.position())?;
        self.writes().append_sections(writer_epoch, rtdb_history::Entry::new(vec![section])?).await?;
        Ok(())
    }

    /// Supersedes an unpublished cut that was made before the raise, whose root the floor makes unreadable.
    async fn cut_for_raise(&mut self, writer_epoch: AppendAuthority, refused: Anomaly) -> Result<()> {
        if refused.code != rtdb_fold_persisted::errors::ROOT_PAGE_UNREADABLE { return Err(refused); }
        let state = self.require_prefix()?;
        let raised = state.transactions.head().meta.raised_floor().map(|raised| raised.position);
        let cut = state.cut.as_ref().map(|cut| cut.meta.raised_floor().map(|raised| raised.position));
        // A database that stores no root takes no write in the end, and the raise is its way back.
        if raise_step::cuts_again(cut, raised) && self.flush_writer().append_cut(writer_epoch).await? { Ok(()) } else { Err(refused) }
    }

    /// Puts the recorded raise to `raised_to` in force and ends what it passed. Returns the floor in force.
    async fn finish_ordered_raise(&mut self, writer_epoch: AppendAuthority, raised_to: u64) -> Result<RestorableFloor> {
        if let Err(refused) = self.flush_writer().finish_raised_floor(writer_epoch).await {
            self.cut_for_raise(writer_epoch, refused).await?;
            self.flush_writer().finish_raised_floor(writer_epoch).await?;
        }
        let standing = self.standing().await?;
        let floor = super::floor_of(&standing);
        self.end_passed_answers(floor.position).await?;
        if raise_step::collection_owed(standing.collected_before.0, raised_to, floor.position) {
            // The next root or the park reports the collection again.
            self.flush_read().arm_collect().await;
        }
        Ok(floor)
    }

    /// Whether the last raise this head folded is not yet in force: the floor that the cell records, or the newest root's
    /// `writer_history_floor`, still lies below the first batch at the raised time.
    pub(super) async fn floor_raise_pending(&self) -> Result<bool> {
        let head = self.require_prefix()?.transactions.head().clone();
        let Some(raised) = head.meta.raised_floor() else { return Ok(false) };
        let expected = first_surviving_version_at_or_after(&head, &self.buffers, raised.time).await?
            .unwrap_or(head.cut().basis.version()).0;
        let in_force = self.floor_in_force().await?.position;
        let recorded = self.require_prefix()?.newest_root().map(|root| root.root_publish.writer_history_floor);
        Ok(unfinished(expected, in_force, recorded))
    }

    /// The lowest version whose history something outside the pins still needs, for a floor through `through` under `window`:
    /// the fence of a standing suspension, or the birth cut of a linked child ([`rtdb_writer_retention::retention::RetentionSnapshot::held_lane`]).
    pub(super) async fn history_lane(&self, through: Timestamp, window: Duration) -> Result<Option<Version>> {
        self.fork_history().retention_snapshot()?.held_lane(through, window).await
    }

    /// The lowest cut still held by a live history pin, a scoped hold, a pinned read or a fork child.
    /// A time-based hold uses the surviving history, holding the cap when its time falls in an undone interval.
    /// A linked child holds its birth cut.
    pub async fn floor_clamp(&self, head: &HeadState) -> Result<Option<FloorClamp>> {
        self.floor_clamp_with_pin(head, self.pinned_floor_time()).await
    }

    pub(super) async fn floor_clamp_with_pin(
        &self, head: &HeadState, pinned_floor_time: Option<Timestamp>,
    ) -> Result<Option<FloorClamp>> {
        let mut lowest = self.hold_clamp(head).await?;
        if let Some(time) = pinned_floor_time {
            clamp_to(&mut lowest, FloorHolder::PinnedCut, retention_version_at(head, &self.buffers, time).await?.0);
        }
        for at in lineage::birth_cuts(self.store.as_ref(), self.options.database).await? {
            clamp_to(&mut lowest, FloorHolder::ForkBirth, at);
        }
        Ok(lowest)
    }

    /// The lowest cut that a live pin or a scoped hold of `head` keeps.
    async fn hold_clamp(&self, head: &HeadState) -> Result<Option<FloorClamp>> {
        let mut lowest = None;
        for (_, pin) in head.meta.live_pins(None) {
            clamp_to(&mut lowest, FloorHolder::Hold, self.held_at(head, pin).await?);
        }
        if let Some(floor) = head.meta.live_scoped_hold_floor(None) {
            clamp_to(&mut lowest, FloorHolder::ScopedHold, retention_version_at(head, &self.buffers, floor).await?.0);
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
        let (below, witnessed) = self.pins_below(head, clamp, requested).await?;
        Ok(if witnessed { HoldingPins::of(below) } else { None })
    }

    /// The live pins that hold below `requested`, and whether one of them holds at `clamp`.
    async fn pins_below<'h>(
        &self, head: &'h HeadState, clamp: u64, requested: u64,
    ) -> Result<(Vec<(u64, &'h String, HistoryPinState)>, bool)> {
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
        Ok((below, witnessed))
    }
}

/// Refuses a raise past the head.
fn require_within_head(requested: u64, head: rtdb_storage_encoding::coord::Cut) -> Result<()> {
    let head = head.position();
    if raise_step::within_head(requested, head) { return Ok(()); }
    Err(Anomaly::from_code(crate::errors::FLOOR_PAST_HEAD, "A history floor is raised to a batch at or below the head")
        .with_remedy(Remedy::CutPastHead { greatest: Some(head) }))
}

/// Takes `holder` as the one that clamps the raise, where it holds below `lowest`.
fn clamp_to(lowest: &mut Option<FloorClamp>, holder: FloorHolder, at: u64) {
    if clamps_further(lowest.map(|clamp| clamp.at), at) { *lowest = Some(FloorClamp { holder, at }); }
}
