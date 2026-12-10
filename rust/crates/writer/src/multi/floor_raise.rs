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
    /// The shard whose hold clamped the raise, `None` for a database of one shard and for a hold of home's own
    /// (SHARD-v2 A21).
    pub shard: Option<u32>,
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
    /// the head.
    ///
    /// A database of more than one shard raises through [`WriterCore::raise_floor_sharded`], under one guarantee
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
        if self.sharded.is_some() {
            return self.raise_floor_sharded(requested).await;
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
        let _ = self.flush_writer().finish_raised_floor(writer_epoch).await?;
        let log = &self.db_log.seat().ok_or_else(no_writer)?.log;
        let observed = log.observe_head().await.map_err(rtdb_log::log_error)?;
        let history = rtdb_log::restorable_floor::RetainedHistory::from_head(&observed.head).map_err(rtdb_log::log_error)?;
        let floor = history.in_force;
        if history.collected_before < raised_to.min(floor.position) {
            self.flush_read().report_collection().await?;
        }
        Ok(FloorRaise { requested, raised_to, floor, clamp })
    }

    /// [`WriterCore::raise_floor`] of a database of more than one shard. Over writers at rest: clamps `requested` by every
    /// shard's pins and home's holds; logs one global `HistoryFloorRaised` and waits for every shard's acknowledgement
    /// ([`Sharded::raise_floor_global`]); raises home's and each shard database's restorable floor; and publishes home's
    /// flush root and each shard's trim root, which record the floor as their `writer_history_floor`.
    async fn raise_floor_sharded(&mut self, requested: u64) -> Result<FloorRaise> {
        let writer_epoch = self.authority()?;
        self.sharded_or_refuse()?.rest().await?;
        let head = self.sharded().and_then(shard::Sharded::home_head).ok_or_else(no_writer)?;
        if requested > head.cut().basis.position() {
            return Err(Anomaly::from_code(crate::errors::FLOOR_PAST_HEAD, "A history floor is raised to a batch at or below the head"));
        }
        // Each shard clamps by its own holds: home by its pins, scoped holds, pinned cuts and fork pins, every other shard
        // by its read pins. One version line, so the clamps compare as they are, and the lowest is where the raise goes.
        let mut clamp = self.floor_clamp(&head).await?;
        for (shard, at) in self.sharded().map(shard::Sharded::shard_pins).unwrap_or_default() {
            if clamp.is_none_or(|held| at.0 < held.at) {
                clamp = Some(FloorClamp { holder: FloorHolder::PinnedCut, at: at.0, shard: Some(shard.0) });
            }
        }
        let clamp = clamp.filter(|clamp| clamp.at < requested);
        let raised_to = clamp.map_or(requested, |clamp| clamp.at);
        let in_force = super::flush::history_floor_in_force(&self.db_log.seat().ok_or_else(no_writer)?.log).await?;
        let time = rtdb_fold_persisted::persisted::batch_time(&head, &self.buffers, raised_to).await?;
        if raised_to > in_force && head.meta.raised_floor().is_none_or(|raised| raised_to > raised.position) {
            let section = rtdb_format::schema::Framed::encode(&HistoryFloorRaised { position: Version(raised_to), time: time.0 })?
                .into_untyped();
            self.sharded_or_refuse()?.raise_floor_global(rtdb_history::Entry::new(vec![section])?).await?;
        } else {
            // A repeat after an interrupted raise: the record is logged, so it is acknowledged and published again.
            self.sharded_or_refuse()?.acknowledge_globals().await?;
        }
        let head = self.sharded().and_then(shard::Sharded::home_head).ok_or_else(no_writer)?;
        if let Some(raised) = head.meta.raised_floor() {
            let position = rtdb_fold_persisted::persisted::batch_written_at(&head, &self.buffers, raised.time).await?;
            let floor = RestorableFloor { position, time_micros: Some(raised.time.0) };
            let home_rose = self.flush_read().raise_restorable_floor_to(writer_epoch, floor).await?;
            let shards_rose = self.sharded_or_refuse()?.raise_shard_floors(Version(raised.position)).await?;
            if home_rose || shards_rose {
                // Home's flush root and each shard's trim root are published the way a database of one shard publishes a
                // raise (`publish_raised_floor`): their next roots record the floors just raised.
                self.sharded_or_refuse()?.flush_all().await?;
            }
        }
        let log = &self.db_log.seat().ok_or_else(no_writer)?.log;
        let observed = log.observe_head().await.map_err(rtdb_log::log_error)?;
        let history = rtdb_log::restorable_floor::RetainedHistory::from_head(&observed.head).map_err(rtdb_log::log_error)?;
        let floor = history.in_force;
        if history.collected_before < floor.position {
            self.flush_read().report_collection().await?;
        }
        Ok(FloorRaise { requested, raised_to, floor, clamp })
    }

    /// Whether the last raise this head folded is not yet in force: the head annex's floor, or the newest root's
    /// `writer_history_floor`, still lies below the first batch at the raised time.
    pub(super) async fn floor_raise_pending(&self) -> Result<bool> {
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
                lowest = Some(FloorClamp { holder, at, shard: None });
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
