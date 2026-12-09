//! Raising a database's history floor (wave 46 R1, spec/history.allium `RaiseFloor`): one act that moves the head
//! catalog's read floor, the head annex's restorable floor and the next root's `writer_history_floor` together, so the
//! history below the raised floor is refused to every read and left to collection.

use rtdb_fold_persisted::sections::HistoryFloorRaised;
use rtdb_log::restorable_floor::RestorableFloor;
use rtdb_unit_store::crypt::lineage::{self, Birth, Parent};
use rtdb_value::coord::Version;

use super::*;

/// What kept a raise below the cut it asked for: the floor never passes a cut something still reads.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FloorHolder {
    /// A live history pin, a feed hold among them, holding from its batch.
    Hold,
    /// A live scoped hold, holding from its floor's batch.
    ScopedHold,
    /// A read pinned at a cut of this database.
    PinnedCut,
    /// A fork child's birth cut, its own or a pending fork's, which a restore may promote in its place.
    ForkBirth,
}

/// The lowest cut a holder keeps readable, which a raise clamps to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FloorClamp {
    pub holder: FloorHolder,
    pub at: u64,
}

/// What a raise left in force.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FloorRaise {
    /// The cut the raise asked for.
    pub requested: u64,
    /// The cut the raise went to: `requested`, or the clamp below it.
    pub raised_to: u64,
    /// The restorable floor in force once the raise's root is published, which that root records as its
    /// `writer_history_floor`. It never falls; a raise to or below it changes nothing and logs nothing.
    pub floor: RestorableFloor,
    /// What held the raise below `requested`, if anything did.
    pub clamp: Option<FloorClamp>,
}

impl WriterCore {
    /// Raises this database's history floor to the batch at `requested` (spec/history.allium `RaiseFloor`).
    /// The raise is clamped to the lowest cut a live hold, a scoped hold, a pinned read or a fork child's birth still
    /// reads; a clamped raise goes as far as the clamp and says what held it.
    /// Above the floor in force it logs a `HistoryFloorRaised`, whose fold refuses every read below it from the record
    /// on, raises the head annex's restorable floor, and publishes a root at the head that records it as its
    /// `writer_history_floor`; the roots, files and log below it are then collectable. At or below the floor in force it
    /// changes nothing. A repeat after an interrupted raise finishes it.
    /// Admitted as erasure, so a suspended database is still purged. Refuses `rtdb.multi/floor-past-head` for a cut past
    /// the head, and `rtdb.shard/floor-raise` while the database runs more than one shard: home's roots record each
    /// shard's floor, and the shard runtime raises none yet.
    pub async fn raise_floor(&mut self, requested: u64) -> Result<FloorRaise> {
        self.require_admitted(rtdb_tx::request::RequestKind::Erasure)?;
        if self.sharded.is_some() {
            return Err(Anomaly::from_code(crate::errors::FLOOR_RAISE_SHARDED,
                "A database of more than one shard raises no history floor until its shard runtime does"));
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
            let time = rtdb_fold_persisted::persisted::batch_time(&head, &self.buffers, raised_to).await?;
            let section = rtdb_format::schema::Framed::encode(&HistoryFloorRaised { position: Version(raised_to), time: time.0 })?
                .into_untyped();
            head.meta.fold_control(&section, head.meta.head().basis.position())?;
            self.writes().append_sections(writer_epoch, rtdb_history::Entry::new(vec![section])?).await?;
        }
        if self.floor_raise_pending().await? {
            self.flush_read().advance_history_floor(writer_epoch).await?;
            self.flush_writer().publish_raised_floor(writer_epoch).await?;
        }
        let log = &self.db_log.seat().ok_or_else(no_writer)?.log;
        let observed = log.observe_head().await.map_err(rtdb_log::log_error)?;
        let floor = RestorableFloor::from_head(&observed.head).map_err(rtdb_log::log_error)?;
        Ok(FloorRaise { requested, raised_to, floor, clamp })
    }

    /// Whether the last raise this head folded is not yet in force: the head annex's floor, or the newest root's
    /// `writer_history_floor`, still lies below the first batch at the raised time.
    async fn floor_raise_pending(&self) -> Result<bool> {
        let head = self.state().transactions.head().clone();
        let Some(raised) = head.meta.raised_floor() else { return Ok(false) };
        let expected = rtdb_fold_persisted::persisted::batch_written_at(&head, &self.buffers, raised.time).await?;
        let in_force = super::flush::history_floor_in_force(&self.db_log.seat().ok_or_else(no_writer)?.log).await?;
        let recorded = self.state().newest_root().map(|root| root.root_publish.writer_history_floor);
        Ok(in_force < expected || recorded.is_none_or(|recorded| recorded < expected))
    }

    /// The lowest cut of this database something still reads, which no raise passes: a live pin from its cursor (or
    /// its batch), a live scoped hold from its floor's batch, a pinned read from its batch, and the birth cut of every
    /// fork child, pending (its fork pin) or linked (its lineage manifest). A disposed, unlinked child holds nothing.
    async fn floor_clamp(&self, head: &HeadState) -> Result<Option<FloorClamp>> {
        let mut lowest = None::<FloorClamp>;
        let mut hold = |holder, at: u64| {
            if lowest.is_none_or(|clamp| at < clamp.at) {
                lowest = Some(FloorClamp { holder, at });
            }
        };
        for (_, pin) in head.meta.live_pins(None) {
            let at = match pin.after {
                Some(after) => after,
                None => rtdb_fold_persisted::persisted::batch_at(head, &self.buffers, pin.time).await?,
            };
            hold(FloorHolder::Hold, at);
        }
        if let Some(floor) = head.meta.live_scoped_hold_floor(None) {
            hold(FloorHolder::ScopedHold, rtdb_fold_persisted::persisted::batch_at(head, &self.buffers, floor).await?);
        }
        if let Some(time) = self.pinned_floor_time() {
            hold(FloorHolder::PinnedCut, rtdb_fold_persisted::persisted::batch_at(head, &self.buffers, time).await?);
        }
        for (_, pinned) in head.meta.fork_pins() {
            hold(FloorHolder::ForkBirth, pinned.at);
        }
        for child in lineage::children(self.store.as_ref(), self.options.database).await? {
            if let Some(Parent { birth: Birth::Fork { at, .. }, .. }) = lineage::lineage(self.store.as_ref(), child).await?.born_of {
                hold(FloorHolder::ForkBirth, at);
            }
        }
        Ok(lowest)
    }
}
