//! A shard writer's side of the stage-1 topology (SHARD-v1 §8, §9, V8): taking over another stream's tail, appending
//! the `Adopted` record once per `Place`, re-admitting a merging shard's files, and ending.

use std::sync::Arc;

use rtdb_format::log_record::{Record, shard::{AdoptedTail, PlaceRange, ShardId, ShardRecord}};

use rtdb_value::schema::{Framed, Schema};
use rtdb_fold_persisted::{catalog::BoundedCatalog, head::HeadState, history::{PlacedRange, edep_cover::EdepCoverSection}};
use rtdb_tx::{system_time::TimeReq, transact::{OwnedBy, Owns, RowCell, TransactState, TransactionRecord}, typed::placer::Locator};
use rtdb_value::{error::{Anomaly, Result}, id::Place, coord::Version, timestamp::Timestamp};

use super::{ShardWriter, holds_transaction};
use crate::owner::home::log::HomeLog;
use crate::multi::topology::handoff::MovedPlaces;
use rtdb_writer::writer::row_deadlines::AutomaticExpiryEdits;
use crate::{Ask, Bound, CommittedFrame, FrameBatch, GlobalRecord, GrantAsk, ShardFrame, ShardPort};

/// The code of the refusal of a tail holding a transaction at or below the adopting shard's head. The shard's live
/// index is keyed by version and only grows at its head, so the giver flushes that tail into its own catalog first,
/// and the merge re-admits it as files.
pub const SHARD_TAIL_BELOW_HEAD: &str = "rtdb.shard/tail-below-head";

/// What a receiver keeps of the tail it adopts: the cells the handoff moves to it and those it owned already (V8).
struct OwnedOrMoved<'a> {
    moved: &'a [PlacedRange],
    owned: OwnedBy<'a>,
}

impl Owns for OwnedOrMoved<'_> {
    fn cell(&self, cell: RowCell) -> bool { self.moved.iter().any(|range| range.holds(cell)) || self.owned.cell(cell) }

    /// The receiver keeps a copy of a place's router generations when the handoff moves any cell of it (it owns one now) or
    /// it owned one already (SHARD-v2 R57 §3: a router is per owner).
    fn copy(&self, place: Place) -> bool {
        let moved = match place.cells() {
            Some(window) => self.moved.iter().filter_map(PlacedRange::cells).any(|range| range.overlaps(&window)),
            None => self.moved.contains(&PlacedRange::Home),
        };
        moved || self.owned.copy(place)
    }

    /// A giver's aggregate deltas never replay from its tail (SHARD-v2 R57 §3.1): a partial moves whole, with the giver's last
    /// cell of the place, by its carry ([`ShardWriter::carry_kept_totals`]), and a giver that keeps a cell keeps its partial.
    fn partial_place(&self, _: Place) -> bool { false }

    fn partial(&self, _: RowCell) -> bool { false }

    /// A receiver keeps its own blocks of escrowed bounds; the giver's block moves to it only by the handoff's fold (SHARD-v2 R59).
    fn shard_local(&self, shard: ShardId) -> bool { self.owned.shard_local(shard) }
}

/// What a merge's `Adopted` composes into home (SHARD-v2 R60 P1 §3): the giver's root the record names, which home's root
/// of roots lists, and the giver's head as the merge read it, whose census joins home's.
pub(crate) struct MergeRoot<'a> {
    pub(crate) root: &'a rtdb_fold_persisted::catalog::ShardRoot,
    pub(crate) census: &'a HeadState,
}

impl MergeRoot<'_> {
    fn final_cover(&self) -> Result<Option<Framed>> {
        self.census.meta.index().edep_cover_at(Version(u64::MAX)).map(|stamp| {
            Ok(Framed::encode(&EdepCoverSection(stamp.clone()))?.into_untyped())
        }).transpose()
    }
}

/// How many snapshots of the giver's slots a handoff takes before it is refused retryably ([`ShardWriter::carry_slots`]).
const SNAPSHOT_ATTEMPTS: usize = 4;

impl ShardWriter {
    /// Whether this shard has adopted the tail the `Place` at `place` moved to it.
    pub fn adopted(&self, place: Version) -> bool { self.adopted.contains(&place) }

    /// Notes that this shard's durable stream holds the `Adopted` of the `Place` at `place`, and tells its readers (SHARD-v2
    /// R63): a deadline holder is answered for the place from now on.
    pub(crate) fn note_adopted(&mut self, place: Version) {
        self.adopted.insert(place);
        self.progress.note_adopted(place);
    }

    /// Notes that a root of this shard's own above `frontier` is listed in home's root of roots: every `Place` below it was
    /// adopted before that root was written (`ShardProgress::note_rooted`).
    pub(crate) fn note_rooted(&self, frontier: Version) { self.progress.note_rooted(frontier); }

    /// The highest version of the line this shard's state has applied.
    pub fn applied_through(&self) -> Version { Version(self.pipeline.durable().cut().basis.position()) }

    /// The highest global record this shard has applied.
    pub fn globals_through(&self) -> Version { self.globals_through }

    /// Takes over `frames`, committed frames of another stream in version order, and `globals`, home's global records
    /// over the same versions, interleaved by version, through `through` (SHARD-v1 §9 step 2). A frame's transaction is
    /// applied restricted to the places this shard owns once the handoff lands, `moved` and those it owned already
    /// (V8), as a replay of its `Adopted` restricts it ([`rtdb_tx::transact::ResolvedTransact::retaining_places`]); a
    /// `Place` among the frames folds as the global record it is. Every global record at or below `through` is then
    /// applied, since the tail carries each one. Refuses [`SHARD_TAIL_BELOW_HEAD`], applying nothing, when a
    /// transaction lies at or below this shard's head.
    pub(crate) async fn apply_tail(
        &mut self, frames: &[CommittedFrame], globals: Vec<GlobalRecord>, through: Version, moved: &[PlaceRange],
    ) -> Result<()> {
        let applied = self.applied_through();
        if frames.iter().any(|frame| frame.version <= applied && holds_transaction(&frame.sections)) {
            return Err(Anomaly::from_code(crate::errors::SHARD_TAIL_BELOW_HEAD,
                "The adopted tail holds a transaction at or below this shard's head; flush the giver and merge again"));
        }
        self.pipeline.withdraw();
        // A place's router generations move with it (SHARD-v2 ix-routers): the receiver owns now what the giver calibrated, or
        // was about to, so its calibration pass runs again.
        self.calibration_due = true;
        let mut globals = globals.into_iter().peekable();
        for frame in frames {
            while let Some(global) = globals.next_if(|global| global.version < frame.fold_version()) {
                self.apply_global(&global).await?;
            }
            if !frame.sections.is_empty() && !holds_transaction(&frame.sections) {
                self.apply_global(&GlobalRecord {
                    version: frame.version, record: frame.record.clone(), sections: frame.sections.clone(),
                }).await?;
                continue;
            }
            match &frame.record {
                // A transaction (its `TxBatch` section, Pass B) folds at its version, and a cross-shard share at its
                // slot's, restricted to the places this shard owns (SHARD-v1 §6).
                record if holds_transaction(&frame.sections) || matches!(record, Record::Shard(ShardRecord::Xact { .. } | ShardRecord::Copy { .. })) => {
                    let Some((at, record)) = super::stream_record(frame.version, &frame.record, &frame.sections, self.head(), self.shard)? else { continue };
                    let TransactionRecord::Tx(tx) = record;
                    let head = self.pipeline.durable().head().clone();
                    rtdb_tx::typed::bound_places::check_replay_bounds(&head, &tx)?;
                    let placement = head.meta.shard_placement().clone();
                    let moved: Vec<PlacedRange> = moved.iter().map(PlacedRange::from).collect();
                    let tx = tx.without_copied_edep_cover();
                    let owns = OwnedOrMoved { moved: &moved, owned: OwnedBy { placement: &placement, shard: self.shard } };
                    let record = TransactionRecord::Tx(tx.retaining_places_and_routers(&head, &owns, self.typed_places)?);
                    self.pipeline.durable_mut().apply_prefetched(&self.buffers, at.0, record).await?;
                }
                Record::Shard(ShardRecord::Place { .. }) => {
                    self.apply_global(&GlobalRecord::record(frame.version, frame.record.clone())).await?;
                }
                _ => {}
            }
        }
        for global in globals {
            self.apply_global(&global).await?;
        }
        self.globals_through = self.globals_through.max(through);
        self.pipeline.withdraw();
        self.settle_live();
        Ok(())
    }

    /// Replays `frames`, this shard's own committed frames above the root its state opened from, in version order, read
    /// from the logs its stream lives in, interleaved by version with `globals`, home's global records over the same
    /// versions, as a replay of its stream folds them: the wake of a shard whose stream lives in its own database
    /// (SHARD-v1 §8, §9 stage 2), whose frames home's log does not hold. Every global record at or below
    /// `globals_through` counts as applied afterwards, as home's log holds them all. An `Adopted` folds the frames its
    /// copied tail carries, as a replay of it does; a referenced tail lies in home's log, below the receiver's first root.
    pub(crate) async fn replay_stream(&mut self, frames: &[CommittedFrame], globals: Vec<GlobalRecord>, globals_through: Version) -> Result<()> {
        self.replay_stream_bounded(frames, globals, globals_through, None).await
    }

    /// Replays frames already selected for the D′ cut by fold version when `cut` is set.
    pub(crate) async fn replay_stream_bounded(
        &mut self, frames: &[CommittedFrame], globals: Vec<GlobalRecord>, globals_through: Version, cut: Option<Version>,
    ) -> Result<()> {
        rtdb_tx::typed::bound_places::check_opening_bounds(self.head(), &self.buffers, self.pipeline.durable().memory()).await?;
        self.pipeline.withdraw();
        let mut globals = globals.into_iter().peekable();
        for frame in frames {
            while let Some(global) = globals.next_if(|global| global.version < frame.fold_version()) {
                self.apply_global(&global).await?;
            }
            if let Some(cut) = cut.filter(|cut| frame.version > *cut) {
                self.note_at_cut(cut, frame.lsn);
            } else {
                self.note_frame(frame.version, frame.lsn);
            }
            if self.fold_flushed_adoption(frame).await? {
                continue;
            }
            if let Record::Shard(ShardRecord::Adopted { place, from, root, tail, giver_cover }) = &frame.record {
                // The cells it holds changed: its expiry timer reads its index's minimum again (SHARD-v2 R69).
                self.reopen_row_expiry();
                if let AdoptedTail::Copied(copied) = tail {
                    for bytes in copied {
                        let (held, record, sections) = rtdb_tx::log_entry::decode_copied(bytes)?;
                        if held.0 <= *place {
                            self.fold_copied(held, &record, &sections).await?;
                        }
                    }
                }
                self.fold_merge_cover(frame.version, giver_cover.as_ref())?;
                self.note_adopted(Version(*place));
                if *from != self.shard && root.is_none() {
                    self.restore_received_clearance(Version(*place)).await?;
                }
                let is_split = root.is_none() && self.shard != ShardId::HOME
                    && (*from == ShardId::HOME || !self.pipeline.durable().head().meta.shard_placement().ranges_of(*from).is_empty());
                if is_split {
                    let head = self.pipeline.durable().head().with_zero_census_moments();
                    self.pipeline.durable_mut().rebase(head)?;
                }
                continue;
            }
            let Some((at, record)) = super::stream_record(frame.version, &frame.record, &frame.sections, self.head(), self.shard)? else {
                self.fold_own_controls(frame.version, &frame.sections)?;
                continue;
            };
            let TransactionRecord::Tx(tx) = &record;
            rtdb_tx::typed::bound_places::check_replay_bounds(self.head(), tx)?;
            // A copy whose delta a crash kept from the index is derived again here; a delta staged already changes nothing
            // staged again, in version order (SHARD-v2 R69). So are the rows a closure it carries ends (R73).
            self.note_closure(at, &record).await?;
            let applied = self.pipeline.durable_mut().apply_prefetched_staged(&self.buffers, at.0, record).await?;
            self.note_folded(&applied);
            self.arm_applied_scope_jobs(&applied).await;
        }
        for global in globals {
            self.apply_global(&global).await?;
        }
        self.globals_through = self.globals_through.max(globals_through);
        self.pipeline.withdraw();
        self.settle_live();
        self.publish_folded_expiries().await
    }

    /// An above-cut frame folded into D′ advances the root's replay position through its LSN at the cut (R87 X0-1).
    fn note_at_cut(&mut self, cut: Version, lsn: logkeeper_contract::Lsn) {
        if self.last_frame.is_none_or(|last| (cut, lsn) > last) {
            self.last_frame = Some((cut, lsn));
        }
    }

    /// A fenced survivor's stream holds no further frame through `cut`, so its next root covers `cut` at the noted LSN.
    pub(crate) fn close_through(&mut self, cut: Version) {
        if let Some((last, lsn)) = self.last_frame
            && last < cut
        {
            self.last_frame = Some((cut, lsn));
        }
    }

    /// Folds one frame of a copied adopted tail, the giver's `record` at `held`, restricted to the places this shard owns
    /// by the placement map it applied, as a replay of the `Adopted` folds it: a transaction at its own version, a
    /// cross-shard share at its slot's, and nothing for any other record or for one this state already holds.
    async fn fold_copied(&mut self, held: Version, record: &Record, sections: &rtdb_history::Entry) -> Result<()> {
        let (at, transaction) = match (rtdb_tx::transact::TransactionRecord::from_entry(sections)?, record) {
            (Some(transaction), _) => (held, transaction),
            (None, Record::Shard(record)) => match record.share_of() {
                Some((v, share)) => (Version(v), rtdb_tx::log_entry::share_transaction(share)?),
                None => return Ok(()),
            },
            _ => return Ok(()),
        };
        if at.0 <= self.pipeline.durable().cut().basis.position() {
            return Ok(());
        }
        let TransactionRecord::Tx(tx) = transaction;
        let head = self.pipeline.durable().head().clone();
        rtdb_tx::typed::bound_places::check_replay_bounds(&head, &tx)?;
        let placement = head.meta.shard_placement().clone();
        let tx = tx.without_copied_edep_cover();
        let own = self.shard;
        let retained = tx.retaining_places_and_routers(&head, &OwnedBy { placement: &placement, shard: own }, self.typed_places)?;
        self.pipeline.durable_mut().apply_prefetched(&self.buffers, at.0, TransactionRecord::Tx(retained)).await?;
        Ok(())
    }

    pub(crate) async fn fold_flushed_adoption(&mut self, frame: &CommittedFrame) -> Result<bool> {
        let Record::Shard(ShardRecord::AdoptedRoots { place, givers }) = &frame.record else { return Ok(false) };
        let place = Version(*place);
        let head = self.head().adopt_flushed_roots(place, frame.version, self.shard, givers).await?;
        let head = rtdb_tx::typed::derive::TypedProjections.restore_adopted_total_clearance(
            &head, &self.buffers, self.pipeline.durable().memory(), self.shard, place,
        ).await?;
        self.rebase(head)?;
        self.note_adopted(place);
        self.calibration_due = true;
        self.reopen_row_expiry();
        Ok(true)
    }

    pub(crate) fn pending_flushed_adoption(&self) -> Option<(Version, Vec<rtdb_format::log_record::shard::FlushedGiver>)> {
        self.head().meta.shard_placement().flushed_places()
            .find(|(place, receiver, _)| *receiver == self.shard && !self.adopted(*place) && !self.composed(*place))
            .map(|(place, _, givers)| (place, givers.to_vec()))
    }

    /// Carries the existing range-scoped side state before the receiver seals its one adoption.
    pub(crate) async fn stage_flushed_adoption(
        &mut self, databases: &dyn crate::ShardDatabases, database: uuid::Uuid,
        place: Version, givers: &[rtdb_format::log_record::shard::FlushedGiver],
    ) -> Result<bool> {
        let head = self.head().clone();
        let placement = head.meta.shard_placement().with_flushed_predecessor(place)?;
        placement.require_flushed_place(place, self.shard, givers)?;
        let meta = head.meta.with_shard_placement(placement);
        self.rebase(head.with_meta(Arc::new(meta)))?;
        let mut carried = false;
        for giver in givers {
            let giver_head = self.head().flushed_giver_head(giver).await?;
            let database = if giver.shard == ShardId::HOME { database } else {
                self.head().meta.shard_placement().database_at(giver.shard, place.0.saturating_sub(1))
                    .ok_or_else(|| Anomaly::from_code(crate::errors::TOPOLOGY_INVALID, "A flushed giver must have its own stream"))?
            };
            let log = databases.reader(database).await?;
            self.carry_slots(log.as_ref(), place, &giver.places).await?;
            carried |= self.carry_kept_totals(&giver_head, place, &giver.places)?;
            carried |= self.carry_staged_parts(&giver_head, place, &giver.places).await?;
        }
        Ok(carried)
    }

    /// The one durable receiver record. A retry first catches up so an uncertain append can be folded, not repeated.
    pub(crate) async fn append_flushed_adoption(
        &mut self, place: Version, givers: Vec<rtdb_format::log_record::shard::FlushedGiver>,
    ) -> Result<()> {
        self.catch_up().await?;
        if self.adopted(place) || self.composed(place) {
            return Ok(());
        }
        let record = Record::Shard(ShardRecord::AdoptedRoots { place: place.0, givers });
        let Some(bound) = self.submit_adoption(record.clone(), Some(place)).await? else {
            return Err(Anomaly::from_code(crate::errors::PLACE_DRAINING, "The closing Place is still awaiting its durable Adopted"));
        };
        let landed = CommittedFrame::record(bound.through, bound.lsn, record);
        self.fold_flushed_adoption(&landed).await?;
        self.note_frame(bound.through, bound.lsn);
        Ok(())
    }

    /// Appends `Adopted{place, from, root, tail}` at a version home grants this shard (SHARD-v1 §8 step 2, §9 step 5),
    /// unless this shard has adopted the `Place` at `place` already: the record is idempotent, keyed by `place`, and a
    /// second call appends nothing and answers `None`.
    pub(crate) async fn append_adopted(
        &mut self, place: Version, from: ShardId, root: Option<[u8; 32]>, tail: AdoptedTail,
    ) -> Result<Option<Bound>> {
        self.append_adopted_composing(place, from, root, tail, None).await
    }

    /// The giver's final fold over the root we name, through the end installed by takeover.
    pub(crate) async fn fold_merge_giver_end(
        &self, home_log: &dyn crate::multi::topology::StreamTail, log: &dyn HomeLog,
        giver: ShardId, root: &rtdb_fold_persisted::catalog::ShardRoot,
    ) -> Result<HeadState> {
        let (head, _, _) = crate::multi::remote::peers::fold_participant(
            self.head(), home_log, log, giver, root, Version(u64::MAX),
            self.pipeline.durable().memory(), &self.buffers,
        ).await?;
        Ok(head)
    }

    /// Appends a merge's `Adopted{place, from, root, tail}` into home, naming the giver's root `merge` holds, and composes
    /// the merge at the record's version before any reader of the moved cells at or above the `Place` is released (SHARD-v2
    /// R60 P1 §3): home's head never serves them uncomposed. Once the record is durable it is never appended again; a
    /// composition refused after it is owed, and the merge repeated composes it ([`ShardWriter::compose_owed`]).
    pub(crate) async fn append_merge_adopted(
        &mut self, place: Version, from: ShardId, merge: &MergeRoot<'_>, tail: AdoptedTail,
    ) -> Result<Option<Bound>> {
        self.append_adopted_composing(place, from, Some(merge.root.root.digest), tail, Some(merge)).await
    }

    pub(crate) async fn append_lost_merge_adopted(
        &mut self, home: &Arc<crate::Home>, place: Version, from: ShardId, merge: &MergeRoot<'_>, copied: Vec<Vec<u8>>,
    ) -> Result<Bound> {
        let giver_cover = merge.final_cover()?;
        self.arm_folded_scope_jobs().await?;
        let bound = home.adopt_lost_merge(from, place, merge.root.root.digest, copied, giver_cover.clone()).await?;
        self.fold_merge_cover(bound.through, giver_cover.as_ref())?;
        self.note_frame(bound.through, bound.lsn);
        self.adopted.insert(place);
        self.owed_compositions.insert(place, bound.through);
        self.compose_owed(place, merge).await?;
        self.reopen_row_expiry();
        Ok(bound)
    }

    async fn append_adopted_composing(
        &mut self, place: Version, from: ShardId, root: Option<[u8; 32]>, tail: AdoptedTail, merge: Option<&MergeRoot<'_>>,
    ) -> Result<Option<Bound>> {
        if self.adopted(place) {
            return Ok(None);
        }
        let giver_cover = merge.map(MergeRoot::final_cover).transpose()?.flatten();
        let record = Record::Shard(ShardRecord::Adopted { place: place.0, from, root, tail, giver_cover: giver_cover.clone() });
        let bound = self.submit_adoption(record, None).await?;
        if let Some(bound) = &bound {
            self.fold_merge_cover(bound.through, giver_cover.as_ref())?;
            self.note_frame(bound.through, bound.lsn);
            match merge {
                Some(merge) => {
                    // Durable: never appended again. Its readers wait for the composition, owed until it folds.
                    self.adopted.insert(place);
                    self.owed_compositions.insert(place, bound.through);
                    self.compose_owed(place, merge).await?;
                }
                None => self.note_adopted(place),
            }
            // The cells it holds changed: its expiry timer reads its index's minimum again (SHARD-v2 R69).
            self.reopen_row_expiry();
        }
        Ok(bound)
    }

    pub(crate) fn fold_merge_cover(&mut self, at: Version, giver_cover: Option<&Framed>) -> Result<()> {
        self.pipeline.fold_control(|head| head.with_merge_edep_cover(at, giver_cover))?;
        Ok(())
    }

    pub(crate) fn carry_split_edep_cover(&mut self, giver: &HeadState, place: Version) -> Result<bool> {
        if giver.meta.index().edep_cover_at(place).is_none() {
            return Ok(false);
        }
        let head = self.head().clone();
        let carried = head.meta.with_split_edep_cover(giver.meta.index(), place)?;
        self.rebase(head.with_meta(Arc::new(carried)))?;
        Ok(true)
    }

    async fn submit_adoption(&mut self, record: Record, adopt_place: Option<Version>) -> Result<Option<Bound>> {
        self.require_placed()?;
        self.arm_folded_scope_jobs().await?;
        let floor = (self.clock)();
        let ask = GrantAsk {
            adopt_place,
            vector_seen: 0,
            shard: self.shard, epoch: self.epoch, home_epoch: self.home_epoch, globals_through: self.globals_through,
            applied_through: self.stream_applied(),
            asks: vec![Ask { floor, time: TimeReq::Observed(floor.0), window: rtdb_tx::time_window::TimeWindow::OPEN, global: false }],
        };
        let _requested = self.progress.request();
        let granted = self.port.grant(ask).await?;
        self.take_granted(&granted).await?;
        let grant = granted.grants.first().copied()
            .ok_or_else(|| Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, "A grant answers every ask"))?;
        self.check_grant(&grant)?;
        let batch = FrameBatch { terms: Default::default(),
            shard: self.shard, epoch: self.epoch, home_epoch: self.home_epoch,
            frames: vec![ShardFrame::record(grant.version, record)], released: Vec::new(),
        };
        self.port.submit(batch).await
    }

    /// Carries the deadline slots of the `places` a handoff moves to this shard from the giver's database, read through
    /// `giver`, into the database this shard's port appends to (SHARD-v2 R12, R63, SHARD-v1 V8): the receiver's state for the
    /// moved places equals the giver's, deadline slots included, so a row's deadline fires at its new owner and is
    /// enforced there. Run before [`Self::append_adopted`], once per `Place` (the handoff skips it once adopted, so a replay
    /// never overwrites what the receiver fired, cancelled or re-armed since), and idempotent: a handoff repeated after a
    /// crash between the two finds the same slots and changes nothing.
    ///
    /// The snapshot is bound to the handoff: the giver's slots are read again once the receiver holds them, and only a
    /// snapshot the giver still shows is the handoff's. A fire in flight on the giver (its head-annex edit) therefore either
    /// precedes the snapshot the receiver holds, or changes the giver's slots after it, and the snapshot is taken again;
    /// a fire after the last read finds the place moved and retries at its receiver (`ShardReads::deadline_owner`). A giver
    /// that kept changing through [`SNAPSHOT_ATTEMPTS`] snapshots is refused retryably.
    ///
    /// The moved rows' automatic expiries travel in the same snapshot, by the cell each row lies at (SHARD-v2 R69, R57 §1):
    /// the receiver adds them to its own index, and once the snapshot holds, the giver releases them, since its sweep reads
    /// its index by time and owns none of them from the `Place` on. The receiver's adoption only adds, so a handoff repeated
    /// after the giver's release keeps what the first adopted.
    ///
    /// Reaction custody travels in the same step (SHARD-v2 R73): the giver's enrollments, which every custody owner holds
    /// with their stock, join the receiver's first, so a frame the receiver appends from its `Adopted` on observes for them;
    /// a reaction custody slot moves only with the giver's last cell of its place, decided under the `Place` at `place`
    /// ([`MovedPlaces::holds_reaction`]), and the receiver reconciles it with its own, keeping the firing generation and the
    /// maximum observed position of both (`HomeLog::adopt_slots`).
    pub(crate) async fn carry_slots(&self, giver: &dyn HomeLog, place: Version, places: &[PlaceRange]) -> Result<()> {
        self.require_placed()?;
        let head = self.pipeline.durable().head();
        let moved = MovedPlaces::new(places, Locator::new(head, self.typed_places)).with_custody(head.meta.shard_placement(), place);
        self.port.adopt_reaction_enrollments(giver.reaction_enrollments().await?).await?;
        for _ in 0..SNAPSHOT_ATTEMPTS {
            let lanes = giver.moved_reaction_lanes(&|address| moved.touches_reaction(address)).await?;
            let slots = giver.moved_slots(&moved).await?;
            let expiries = giver.moved_expiries(&moved).await?;
            self.port.adopt_slots(&moved, slots.clone(), lanes.clone()).await?;
            self.port.adopt_expiries(&moved, expiries.clone()).await?;
            if giver.moved_slots(&moved).await? == slots && giver.moved_expiries(&moved).await? == expiries
                && giver.moved_reaction_lanes(&|address| moved.touches_reaction(address)).await? == lanes {
                giver.stage_automatic_expiries(vec![AutomaticExpiryEdits::retiring(expiries)]).await?;
                return Ok(());
            }
        }
        Err(Anomaly::from_code(crate::errors::HANDOFF_SLOTS_RACED,
            "The giver's deadline slots kept changing under the handoff's snapshot"))
    }

    /// Carries the kept-total counts of the `places` a handoff moves to this shard from `giver`, the giver's head as its
    /// root and its tail hold it (SHARD-v2 ix-guard, R28, SHARD-v1 V8): the receiver's carries for the moved places equal
    /// the giver's, whether the erase that counted them lies in the log tail the receiver replayed or was trimmed below the
    /// giver's root, where no replay finds it. Run before [`Self::append_adopted`] and keyed by the `Place` at `place`: once
    /// that `Place` is adopted it does nothing, and run again before it, it finds the same counts and changes none. The
    /// receiver holds nothing before its `Place` ([`Self::require_placed`]). The counts reach the receiver's own root with
    /// its next flush, as the census it rebases at the split does.
    ///
    /// The moved places' text statistics partials travel in the same step (SHARD-v2 ix-stats, R27, R57 §3.1), so the same
    /// flush-before-`Adopted` makes both durable. Answers whether the handoff carried a kept count or a text partial, which is
    /// what its caller flushes for.
    ///
    /// The giver's generation floors travel in the same step too (R80, [`Self::carry_generation_floors`]).
    ///
    /// So do the exact Total clearance contributions of the moved entities (SHARD-v2 R85, [`Self::receive_total_clearance`]).
    pub(crate) fn carry_kept_totals(&mut self, giver: &HeadState, place: Version, places: &[PlaceRange]) -> Result<bool> {
        let floors = self.carry_generation_floors(giver, place)?;
        let edep = if !places.is_empty() && giver.meta.index().edep_at(place).is_some() {
            let head = self.head().clone();
            let meta = head.meta.with_handed_edep(giver.meta.index(), place)?;
            self.rebase(head.with_meta(Arc::new(meta)))?;
            true
        } else {
            false
        };
        self.receive_total_clearance(giver, place)?;
        // An open receiver can repeat this carry after a failed publication. Its signed sections still need that checkpoint.
        let clearance = !self.adopted(place) && self.head().meta.total_clearance().keys().next().is_some();
        Ok(self.carry_moved_state(giver, place, places)? || floors || clearance || edep)
    }

    /// Installs at this receiver, before the `Adopted` of the `Place` at `place`, the exact Total clearance contributions
    /// `giver` handed under it of the entities this owner now owns (SHARD-v2 R85), so the owner image answers again with each
    /// moved contribution counted once, here, with its expiry instant and its row-version and unit-mask dependencies. Where the
    /// giver held no handed image under the `Place`, the receiver opens its signed base and tail. Keyed by the `Place`: a repeat
    /// finds no reception owed.
    fn receive_total_clearance(&mut self, giver: &HeadState, place: Version) -> Result<bool> {
        let head = self.pipeline.durable().head().clone();
        let placement = head.meta.shard_placement().clone();
        let owns = OwnedBy { placement: &placement, shard: self.shard };
        let mut meta = head.meta.as_ref().clone();
        let given = giver.meta.handed_total_clearance(place.0);
        if !meta.receive_total_clearance(place.0, given, |key, iid| owns.cell(entity_cell(head.snapshot(), key, iid)))? {
            return Ok(false);
        }
        self.rebase(head.with_meta(Arc::new(meta)))?;
        Ok(true)
    }

    /// Rebuilds the reception from the receiver's signed base and applied tail when no live giver image is available.
    pub(crate) async fn restore_received_clearance(&mut self, place: Version) -> Result<bool> {
        if !self.head().meta.owes_total_clearance(place.0) {
            return Ok(false);
        }
        let head = rtdb_tx::typed::derive::TypedProjections.restore_adopted_total_clearance(
            self.head(), &self.buffers, self.pipeline.durable().memory(), self.shard, place,
        ).await?;
        let carried = head.meta.maintained_total_clearance().keys().next().is_some();
        self.rebase(head)?;
        Ok(carried)
    }

    /// Releases the Total clearance contributions this giver handed under the `Place` at `place`, once home's `Adoption`
    /// records the receiver's `Adopted` durable (SHARD-v2 R85).
    pub(crate) fn release_handed_clearance(&mut self, place: u64) -> Result<()> {
        let head = self.pipeline.durable().head().clone();
        if head.meta.handed_total_clearance(place).is_none() {
            return Ok(());
        }
        let mut meta = head.meta.as_ref().clone();
        meta.release_handed_total_clearance(place);
        self.rebase(head.with_meta(Arc::new(meta)))
    }

    /// The per-place part of [`Self::carry_kept_totals`]: the moved places' kept counts, text epochs and unit scopes.
    fn carry_moved_state(&mut self, giver: &HeadState, place: Version, places: &[PlaceRange]) -> Result<bool> {
        let counts = self.carry_kept_counts(giver, place, places)?;
        let epochs = self.carry_text_epochs(giver, place, places)?;
        let scopes = self.carry_scopes(giver, place, places)?;
        Ok(counts || epochs || scopes)
    }

    /// Joins the giver's generation floor register into this receiver's (R80) under the `Place` at `place`, before its
    /// `Adopted`, in the same flush-before-`Adopted` step as the kept totals: an owner that takes cells never admits a wrapping
    /// generation below a floor the giver held for them, whether a global raise or the closure of an exact purge set it, and
    /// whether the record lies in the tail the receiver replayed or below the giver's root. The register is per owner, not
    /// per place, and joins by maximum, so the whole of it travels. Keyed by the `Place`: adopted, it does nothing, and run
    /// again before the `Adopted` it joins the same floors and changes nothing. Inert where the giver's floors raise none of
    /// this receiver's, as at N = 1 and in a database that never raised a floor.
    fn carry_generation_floors(&mut self, giver: &HeadState, place: Version) -> Result<bool> {
        if self.adopted(place) {
            return Ok(false);
        }
        let head = self.pipeline.durable().head().clone();
        let joined = head.meta.with_generation_floors(giver.meta.generation_floors());
        if joined.generation_floors() == head.meta.generation_floors() {
            return Ok(false);
        }
        self.require_placed()?;
        self.rebase(head.with_meta(Arc::new(joined)))?;
        Ok(true)
    }

    /// Carries the giver's unit scopes a `Place` moves (SHARD-v2 §5.1 K13): the anchors of the cells it moves, with any freeze
    /// standing on them, every marker of a place a moved range meets, and every closure the giver folded, joined into this
    /// receiver's head under the `Place` before its `Adopted`, in the same flush-before-`Adopted` step as the kept totals, so a
    /// replay that finds the `Adopted` finds them. A closure the receiver folded first keeps its own version. Keyed by the
    /// `Place` like the counts: adopted, it does nothing, and repeated before the `Adopted` it joins the same scopes again.
    /// Nothing moves where the giver holds no scope: a database that never registered carries nothing.
    fn carry_scopes(&mut self, giver: &HeadState, place: Version, places: &[PlaceRange]) -> Result<bool> {
        if self.adopted(place) {
            return Ok(false);
        }
        // A gated database folds every closure from home's global erase at every shard, and registers nothing (§6).
        if !giver.meta.shard_placement().registers_units() {
            return Ok(false);
        }
        self.require_placed()?;
        let moved: Vec<PlacedRange> = places.iter().map(PlacedRange::from).collect();
        let carried = giver.meta.shard_placement().moved_scopes(&moved);
        if carried.is_empty() {
            return Ok(false);
        }
        let head = self.pipeline.durable().head().clone();
        let meta = head.meta.with_carried_scopes(&carried);
        self.rebase(head.with_meta(Arc::new(meta)))?;
        Ok(true)
    }

    /// Carries the staged publication parts whose cells the handoff moves from `giver`'s sealed staging root into this shard's
    /// (SHARD-v2 R37, R57 §7 step 3), with their stock and their unit custody, before the `Adopted` that makes this shard the
    /// owner of the cells. Answers whether the staging root changed, which is what its caller flushes for.
    ///
    /// Each part is authenticated by the receiver against the giver's sealed leaf (digest, unit custody and cell span under
    /// this shard's catalog) before it is charged, and keeps its address and digest, so the manifest a publisher holds still
    /// names it and a Publish resolves it here. A part that straddles the boundary is held by both sides, whole. Keyed by the
    /// `Place` like the carries beside it: once adopted it does nothing, and run again before the `Adopted` it finds the parts
    /// installed and edits nothing. A giver that holds no staging root needs no ground, as at N = 1.
    pub(crate) async fn carry_staged_parts(&mut self, giver: &HeadState, place: Version, places: &[PlaceRange]) -> Result<bool> {
        let giving = giver.meta.staging_root();
        if self.adopted(place) || giving == &rtdb_fold_persisted::history::StagingRoot::EMPTY {
            return Ok(false);
        }
        self.require_placed()?;
        let ground = self.staging_ground()?;
        let moved: Vec<PlacedRange> = places.iter().map(PlacedRange::from).collect();
        let head = self.pipeline.durable().head().clone();
        let held = head.meta.staging_root().clone();
        let directory = ground.directory();
        let Some(edit) = directory.adopt_moved(&held, giving, &moved, head.snapshot(), ground.limit).await? else {
            return Ok(false);
        };
        // The pages the edit allocated are opened by the root that names them: their keyring is published first.
        ground.pages.finish().await?;
        let meta = head.meta.with_handed_staging(&edit.predecessor, edit.next)?;
        self.rebase(head.with_meta(Arc::new(meta)))?;
        Ok(true)
    }

    /// Retires the staged parts wholly inside the cells a handoff gave away, once the receiver's `Adopted` is durable (SHARD-v2
    /// R57 §7 step 7): their stock returns to this shard, and a part that straddles the boundary stays until its publication
    /// settles. Answers whether the staging root changed. Repeated, it finds none left.
    pub(crate) async fn retire_staged_parts(&mut self, places: &[PlaceRange]) -> Result<bool> {
        let head = self.pipeline.durable().head().clone();
        let held = head.meta.staging_root().clone();
        if held == rtdb_fold_persisted::history::StagingRoot::EMPTY {
            return Ok(false);
        }
        let ground = self.staging_ground()?;
        let moved: Vec<PlacedRange> = places.iter().map(PlacedRange::from).collect();
        let directory = ground.directory();
        let Some(edit) = directory.retire_moved(&held, &moved).await? else { return Ok(false) };
        // The pages the edit allocated are opened by the root that names them: their keyring is published first.
        ground.pages.finish().await?;
        let meta = head.meta.with_handed_staging(&edit.predecessor, edit.next)?;
        self.rebase(head.with_meta(Arc::new(meta)))?;
        Ok(true)
    }

    /// Carries the moved places' text statistics, per (key, place), opaquely and whole: no label is picked, merged or summed
    /// here, and nothing is recounted (SHARD-v2 ix-stats, R27, R36, R57 §3.1).
    ///
    /// - A place the giver held whole and gives whole to a receiver that held none of it, which no shard shares after the
    ///   handoff, moves as its one set, as at N = 1.
    /// - A shared place's partial moves only with the giver's last cell of it ([`MovedPlaces::partials`]): a receiver that held
    ///   no cell of the place takes the giver's own partial as its own and each one the giver absorbed under its origin,
    ///   dropping any stale copy; one that did keeps its own and absorbs the giver's beside it under (giver shard, `Place`
    ///   version). A giver that keeps a cell keeps its partial, which still counts the rows it handed off; the moved rows'
    ///   later changes come to the receiver's partial as signed deltas.
    /// - A shared place's published history moves with its anchor cell (`Place::anchor_cell`), whatever else the handoff
    ///   moves: the receiver that now owns the anchor cell is **set** the giver's history, as published, and only it
    ///   samples the place from then on.
    ///
    /// Keyed by the `Place` like the counts: adopted, it does nothing, and repeated before the `Adopted` it sets the same
    /// values again.
    fn carry_text_epochs(&mut self, giver: &HeadState, place: Version, places: &[PlaceRange]) -> Result<bool> {
        if self.adopted(place) {
            return Ok(false);
        }
        self.require_placed()?;
        let head = self.pipeline.durable().head().clone();
        let moved = MovedPlaces::new(places, Locator::new(&head, self.typed_places));
        let placement = head.meta.shard_placement().clone();
        let handoff = moved.partials(&placement, self.shard, place)?;
        // A place is shared at this handoff where several shards own its cells after it, or either side keeps it as partials.
        let shared = |table: &rtdb_value::id::TableRef, at: &[u8]| {
            placement.is_split(moved.place_of(table, at))
                || giver.meta.holds_text_place_partials(table, at) || head.meta.holds_text_place_partials(table, at)
        };
        let whole = |table: &rtdb_value::id::TableRef, at: &[u8]| handoff.replaces(table, at) && !shared(table, at);
        let replace = |table: &rtdb_value::id::TableRef, at: &[u8]| handoff.replaces(table, at) && shared(table, at);
        let absorb = |table: &rtdb_value::id::TableRef, at: &[u8]| handoff.absorbs(table, at);
        let anchor = |table: &rtdb_value::id::TableRef, at: &[u8]| moved.holds_anchor(table, at) && shared(table, at);
        let sets = giver.meta.moved_text_epochs(whole);
        let replaced = giver.meta.moved_owner_partials(replace)?;
        let absorbed = giver.meta.moved_owner_partials(absorb)?;
        let histories = giver.meta.moved_text_histories(anchor);
        // What the owners owe the anchor and what the anchor settled move with every place the handoff touches, joined to the
        // receiver's: a correction is the same (decision, owner) wherever it is shown, and a settled one is settled at the place.
        let touched = |table: &rtdb_value::id::TableRef, at: &[u8]| moved.touches_place(table, at);
        let corrections = giver.meta.moved_text_corrections(touched);
        let stale = |at: &dyn Fn(&rtdb_value::id::TableRef, &[u8]) -> bool| {
            !head.meta.moved_text_epochs(at).is_empty() || !head.meta.moved_text_partials(at).is_empty()
        };
        let stale = stale(&whole) || stale(&replace) || !head.meta.moved_text_epochs(anchor).is_empty();
        handoff.finish()?;
        let carried = !sets.is_empty() || !replaced.is_empty() || !absorbed.is_empty() || !histories.is_empty() || !corrections.is_empty();
        if !carried && !stale {
            return Ok(false);
        }
        let mut meta = head.meta.with_handed_text_epochs(whole, &sets, &Vec::new())
            .with_handed_text_epochs(replace, &Vec::new(), &replaced);
        if let Some((giver, placement)) = handoff.origin() {
            let origin = (giver.0, placement.0);
            meta = meta.with_absorbed_text_epochs(absorb, origin, &absorbed);
        }
        meta = meta.with_text_histories(anchor, &histories)?;
        meta = meta.with_carried_text_corrections(touched, &corrections);
        handoff.finish()?;
        self.rebase(head.with_meta(Arc::new(meta)))?;
        Ok(carried)
    }

    /// Releases the published text histories this shard held of the places whose anchor cell the handoff of the `Place` at `place`
    /// moved from it to `receiver`, once the receiver adopted it (SHARD-v2 R57 §3.1): the receiver was **set** the history at its
    /// carry and is the only one that samples the place from then on, so the copy left here is never read nor advanced. A giver
    /// that kept other cells of the place keeps its share as its partial ([`DbHead::with_released_histories`]). A handoff this
    /// shard gave no cell in, or that moved no anchor cell, releases nothing; so does a repeat of the record.
    pub(crate) fn release_handed_histories(&mut self, place: u64, receiver: ShardId) -> Result<()> {
        let head = self.pipeline.durable().head().clone();
        let placement = head.meta.shard_placement().clone();
        let handoffs: Vec<_> = placement.changes(place.saturating_sub(1), place).into_iter()
            .filter(|change| change.to.shard == receiver && change.from.contains(&self.shard)).collect();
        if handoffs.is_empty() {
            return Ok(());
        }
        let locator = Locator::new(&head, self.typed_places);
        let (shard, at) = (self.shard, placement.version());
        let meta = head.meta.with_released_histories(|table, name| {
            let place = locator.place(table, name);
            let anchor = place.anchor_cell();
            if !handoffs.iter().any(|change| change.places.iter().any(|range| range.holds(anchor))) {
                return Ok(None);
            }
            Ok(Some(if placement.owner_at(anchor, at)?.shard == shard {
                rtdb_fold_persisted::history::TextSeat::Anchor
            } else if placement.owner_shards_at(place, at)?.contains(&shard) {
                rtdb_fold_persisted::history::TextSeat::Share
            } else {
                rtdb_fold_persisted::history::TextSeat::Gone
            }))
        })?;
        self.pipeline.fold_control(|_| Ok(meta.clone()))
    }

    /// Carries the kept-total counts of the places a handoff moves, as the giver's partial of each (SHARD-v2 R57 §3.1): a
    /// giver's partial moves only with its last cell of the place. A receiver that held no cell of the place takes it as its
    /// own; one that did absorbs it beside its own under (giver shard, `Place` version), so a replayed handoff sets the same
    /// entries and a later handoff of the same shards never overwrites this one. The grouped residues of a placed table (R44:
    /// each projection's ordered group, admission coordinate and wide coefficients) travel the same way with the scalar
    /// counts, and the settle-once ledger with both.
    fn carry_kept_counts(&mut self, giver: &HeadState, place: Version, places: &[PlaceRange]) -> Result<bool> {
        if self.adopted(place) {
            return Ok(false);
        }
        self.require_placed()?;
        let moved = MovedPlaces::new(places, Locator::new(self.pipeline.durable().head(), self.typed_places));
        let head = self.pipeline.durable().head().clone();
        let placement = head.meta.shard_placement().clone();
        let handoff = moved.partials(&placement, self.shard, place)?;
        let replace = |table: &rtdb_value::id::TableRef, at: &[u8]| handoff.replaces(table, at);
        let absorb = |table: &rtdb_value::id::TableRef, at: &[u8]| handoff.absorbs(table, at);
        let both = |table: &rtdb_value::id::TableRef, at: &[u8]| handoff.replaces(table, at) || handoff.absorbs(table, at);
        let replaced = giver.meta.moved_carries(replace);
        let absorbed = giver.meta.moved_carries(absorb);
        let grouped_replaced = giver.meta.moved_grouped_carries(replace)?;
        let grouped_absorbed = giver.meta.moved_grouped_carries(absorb)?;
        handoff.finish()?;
        // The settle-once ledger of every place the handoff touches moves with it (SHARD-v2 R44), joined to the receiver's: an
        // event the giver settled is settled at the place, so the receiver, now owning its row's cell, never settles it again,
        // whether or not the giver's partial moves with it.
        let touched = |table: &rtdb_value::id::TableRef, at: &[u8]| moved.touches_place(table, at);
        let settled = giver.meta.moved_settlements(touched);
        let carried = !replaced.is_empty() || !absorbed.is_empty() || !settled.is_empty()
            || !grouped_replaced.is_empty() || !grouped_absorbed.is_empty();
        let mut meta = head.meta.with_handed_grouped_carries(replace, &grouped_replaced)?;
        // A handoff with no giver moves no partial: neither `replace` nor `absorb` holds a place then. A replace is versioned
        // under the giver's origin, as an absorb is, so the receiver's partial as of a version below the `Place` stays exact
        // (SHARD-v2 R60 P1 K2).
        if let Some((giver, placement)) = handoff.origin() {
            let origin = (giver.0, placement.0);
            meta = meta.with_handed_carries(replace, origin, &replaced)?;
            meta = meta.with_absorbed_carries(absorb, origin, &absorbed);
            meta = meta.with_absorbed_grouped_carries(absorb, origin, &grouped_absorbed);
        }
        meta = meta.with_carried_settlements(touched, &settled);
        handoff.finish()?;
        if meta.moved_carries(both) == head.meta.moved_carries(both) && meta.moved_settlements(touched) == head.meta.moved_settlements(touched)
            && meta.moved_grouped_carries(both)? == head.meta.moved_grouped_carries(both)?
        {
            return Ok(carried);
        }
        self.rebase(head.with_meta(Arc::new(meta)))?;
        Ok(carried)
    }

    /// Makes the carries [`Self::carry_kept_totals`] folded into this writer's head durable before its `Adopted` (SHARD-v2
    /// ix-guard, R28): the writer flushes, so its root holds the folded counts, and the caller lists that root in the root of
    /// roots, so a replay that finds the `Adopted` finds the carries with it. A handoff that carried nothing, or a caller
    /// that holds no flush (an in-memory database, whose state is no more durable than its head), publishes nothing. A
    /// repeat flushes the same head and publishes the same root. Answers whether the carries are durable.
    pub(crate) async fn publish_carries(&mut self, flush: Option<&dyn super::super::flush::ShardFlush>, carried: bool) -> Result<bool> {
        let due = carried || self.unrooted_base;
        let Some(flush) = flush.filter(|_| due) else { return Ok(true) };
        let through = self.applied_through();
        flush.flush(self, through).await?;
        self.unrooted_base = false;
        Ok(true)
    }

    /// Notes that this shard started from the base its giver's flushed image gave it (SHARD-v1 §9 step 6), which no root of
    /// its own lists yet: the root published before its `Adopted` lists it, so the giver's files are reachable through this
    /// shard's root before the giver can be disposed of.
    pub(crate) fn adopt_base(&mut self) { self.unrooted_base = true; }

    /// Whether the base is still unlisted, taking the note: a start that found the `Adopted` publishes the root itself.
    pub(crate) fn take_unrooted_base(&mut self) -> bool { std::mem::take(&mut self.unrooted_base) }

    /// Refuses [`TOPOLOGY_INVALID`](crate::errors::TOPOLOGY_INVALID) unless the `Place` that names this shard
    /// is durable in home's stream and folded into the placement map this shard applied (SHARD-v2 §2, SHARD-v1 §9): the
    /// shard's epoch there is its own and it owns a place. Nothing is written into the shard's database before that, so a
    /// receiver whose split crashed before its `Place` holds nothing but its empty genesis and its disposal loses no
    /// history. Home's own database is its stream and is never a receiver of a `Place`.
    fn require_placed(&self) -> Result<()> {
        if self.shard == ShardId::HOME || (self.head().meta.shard_placement().epoch(self.shard) == Some(self.epoch) && !self.places().is_empty()) {
            return Ok(());
        }
        Err(Anomaly::from_code(crate::errors::TOPOLOGY_INVALID,
            "Nothing is written into a shard's database before the Place that names it is durable"))
    }

    /// Zeroes this shard's census moments after adopting a split tail that the giver already folded into its moments.
    pub(crate) fn zero_census_moments(&mut self) -> Result<()> {
        let head = self.pipeline.durable().head().with_zero_census_moments();
        self.rebase(head)
    }

    /// Whether this shard's catalog holds the merge whose `Place` is at `place` composed (SHARD-v2 R60 P1 §3): durable in the
    /// catalog, so a writer rebuilt by a replay that folded the `Adopted` answers it as the one that appended it.
    pub fn composed(&self, place: Version) -> bool { self.head().catalog().merge_composed(place) }

    /// The giver's blocks enter home with the durable adoption of its root and tail (R87 §2.7.3).
    pub(crate) async fn fold_merged_blocks(&mut self, place: Version, giver: ShardId) -> Result<()> {
        if !self.composed(place) {
            return Err(Anomaly::from_code(crate::errors::TOPOLOGY_INVALID,
                "Home folds the giver's escrow blocks after composing its durable Adopted"));
        }
        let bounds = self.held_blocks().await?.into_iter()
            .filter(|held| held.owner == u64::from(giver.0)).map(|held| held.bound).collect();
        self.fold_blocks_of(giver, bounds).await
    }

    /// Notes the census this shard holds before it applies the tail of the `Place` at `place`, the first time only: a merge
    /// that crashed between the tail and the re-admission is repeated over a census that already counts the tail.
    pub(crate) fn note_census_before(&mut self, place: Version) {
        let census = self.pipeline.durable().head().meta.census_fold().clone();
        self.census_before_merge.entry(place).or_insert(census);
    }

    /// Composes the merge whose `Adopted` of the `Place` at `place` this writer appended and has not composed yet (SHARD-v2
    /// R60 P1 §3): the one fold a replay of the `Adopted` folds ([`HeadState::composed_with_census`]), at the `Adopted`'s
    /// version, from the giver's root `merge` names, and only then are the readers of the moved cells at or above the
    /// `Place` released. A merge composed already, or none owed, changes nothing, so a merge repeated after a refusal here
    /// composes once. The merged census is the one noted before the tail ([`ShardWriter::note_census_before`]) and the
    /// giver's; with none noted, this writer was rebuilt by a replay that composed from the `Adopted`, and its census stands.
    pub(crate) async fn compose_owed(&mut self, place: Version, merge: &MergeRoot<'_>) -> Result<()> {
        let Some(&at) = self.owed_compositions.get(&place) else { return Ok(()) };
        if !self.composed(place) {
            let head = self.pipeline.durable().head().clone();
            let giver = head.shard_root_head(merge.root).await?;
            // R80: the merged owner admits no wrapping generation below the giver's floors, read off the giver's root the merge
            // composes and joined by maximum into this owner's register, which the composition keeps as its metadata.
            let head = head.clone().with_meta(Arc::new(head.meta.with_generation_floors(giver.meta.generation_floors())));
            let census = match self.census_before_merge.get(&place) {
                Some(before) => {
                    let mut merged = before.clone();
                    merged.readmit(merge.census.meta.census_fold())?;
                    merged
                }
                None => head.meta.census_fold().clone(),
            };
            let composed = head.composed_with_census(place, at, &giver, census).await?;
            let composed = rtdb_tx::typed::derive::TypedProjections.restore_adopted_total_clearance(
                &composed, &self.buffers, self.pipeline.durable().memory(), self.shard, place,
            ).await?;
            self.rebase(composed)?;
        }
        self.census_before_merge.remove(&place);
        self.owed_compositions.remove(&place);
        self.progress.note_adopted(place);
        Ok(())
    }

    /// This shard's head over `catalog`, which records the same cut: home's catalog after the root of roots changed.
    pub(crate) fn rebase_catalog(&mut self, catalog: BoundedCatalog) -> Result<()> {
        let head = self.pipeline.durable().head().clone().with_catalog(Arc::new(catalog));
        self.rebase(head)
    }

    /// This shard's state over `head`, which records the same cut: its catalog after a flush or a merge.
    pub(crate) fn rebase(&mut self, head: HeadState) -> Result<()> {
        self.pipeline.withdraw();
        self.pipeline.durable_mut().rebase(head)?;
        self.pipeline.withdraw();
        self.settle_live();
        Ok(())
    }

    /// Applies home's global `Restored` at `version` (SHARD-v1 §8 "Restore", V6), before any later version
    /// ([`HeadState::restored_shard`]): the shard's batches in `(position, version)` read as never written, and every
    /// file it admitted before the record reads under the cap, as at N = 1. The restore point is the shard's own last
    /// batch at or below the record's, since the record's batch may be another stream's. A shard that wrote nothing
    /// after the cap has no row to undo, but its global replica, the definitions and custody it applied from home's
    /// global records after the cap, goes back to the cap whatever its own head. A shard with rows after the cap must
    /// have an empty live index: the restore flushes it first.
    pub(super) async fn apply_restored(&mut self, version: Version, sections: &rtdb_history::Entry) -> Result<()> {
        let Some(section) = sections.section(<rtdb_history::lineage::Restored as Schema>::NAME) else { return Ok(()) };
        let rtdb_history::lineage::Restored { cap, position, at, root, kept, scope_change, previous_marker } = section.decode()?;
        self.check_restorable(position)?;
        // The ledger is outside the rewound history. Install its committed mask before this owner acknowledges the marker.
        self.read_committed_masks().await?;
        // SHARD-v2 R73 at N > 1, R60 §4, R63: the shard's reaction custody adopts its exact checkpoint at the cut, under the
        // record's marker, before its head is rebased, as the single owner's restore stages it in the `Restored` frame's own
        // append. Once per marker, so a writer that applies the record again, here or on another node, changes nothing.
        self.port.restore_reactions(position, Timestamp(cap), version, self.shard).await?;
        let snapshot: rtdb_fold_persisted::sections::CensusSnapshot = sections
            .section(<rtdb_fold_persisted::sections::CensusSnapshot as Schema>::NAME)
            .ok_or_else(|| Anomaly::from_code(rtdb_fold_persisted::errors::MISSING_SNAPSHOT, "The restore entry carries no persisted census snapshot"))?
            .decode()?;
        let restore = rtdb_fold_persisted::history::Restore {
            position: position.0, cap: Timestamp(cap), at: version.0, through: at.0, root,
            kept: kept.map(|kept| rtdb_fold_persisted::history::KeptFork { child: kept.child.0, name: kept.name }),
            scope_change,
            previous_marker: previous_marker.map(|marker| marker.0),
        };
        let durable = self.pipeline.durable();
        let restored = durable.head().restored_shard(restore.clone())?;
        let restored = restored.with_restored_edep_cover(version, sections)?;
        let census = restored.load_restore_census(&restore, &snapshot.entries, Some(self.shard)).await?;
        self.restore_row_deadlines(position, Timestamp(cap), version).await?;
        self.rebase(restored.with_census(census))?;
        self.restored_fold_due = true;
        Ok(())
    }

    pub(crate) async fn restore_row_deadlines(&self, position: Version, cap: Timestamp, marker: Version) -> Result<()> {
        let head = self.head();
        if head.meta.shard_placement().is_absent() {
            return Ok(());
        }
        self.port.restore_row_deadlines(&crate::RowRestore {
            head, buffers: &self.buffers, position, cap, marker, shard: self.shard, typed_places: self.typed_places,
        }).await
    }

    /// Runs the escrow fold a `Restored` this shard applied left due (SHARD-v2 R60 §3, R59): its own headroom folds back into each
    /// parent, and home folds the blocks of every owner the restored placement no longer names. A writer here runs it right after
    /// the restore; a seat on another node after the grant that shipped the record. Each fold is a system `Xact`, so it runs outside
    /// the application of the record, once.
    pub async fn fold_after_restore(&mut self) -> Result<()> {
        if !self.restored_fold_due {
            return Ok(());
        }
        self.fold_absent_owners().await?;
        self.fold_own_headroom().await?;
        self.restored_fold_due = false;
        Ok(())
    }

    /// What an exact restore of this shard's own reaction custody adopts at `cut` (SHARD-v2 R73 at N > 1, R60 §4): its port's
    /// custody root's checkpoint at the cut, `None` where it holds no reaction custody of its own.
    /// The handoff of `ranges` the `Place` at `place` of this writer's placement map made, located by its placer and deciding
    /// reaction custody under that `Place`, as [`Self::carry_slots`] runs it (SHARD-v2 R73): what a restore that rebuilds the
    /// custody a handoff moved carries.
    pub(crate) fn moved_places(&self, ranges: Vec<rtdb_fold_persisted::history::PlacedRange>, place: Version) -> MovedPlaces {
        let head = self.pipeline.durable().head();
        MovedPlaces::of_placed(ranges, Locator::new(head, self.typed_places)).with_custody(head.meta.shard_placement(), place)
    }

    /// This writer's port to home.
    pub(crate) fn port(&self) -> &Arc<dyn ShardPort> { &self.port }

    pub(crate) async fn reaction_restore_basis(&self, cut: Version) -> Result<Option<rtdb_fold_persisted::row_deadlines::ReactionBasis>> {
        self.port.reaction_restore_basis(cut).await
    }

    /// SHARD-v2 R60 A2: a restore to `position` reads this shard's undone rows out of files only, so a shard that wrote above the cut
    /// must hold no row in its live index: the restore flushed it before its record. One whose head is at or below the cut keeps
    /// every row it holds, live or not. Refuses `rtdb/restore-unflushed`.
    pub(crate) fn check_restorable(&self, position: Version) -> Result<()> {
        let head = self.pipeline.durable().head();
        if head.cut().basis.position() > position.0 && head.live().row_count() != 0 {
            return Err(Anomaly::from_code(rtdb_writer::errors::RESTORE_UNFLUSHED,
                "A shard holds rows above the restore's cut in its live index; it flushes before the record"));
        }
        Ok(())
    }

    /// Ends this shard once it has merged into another (SHARD-v1 §8 step 4): its writer stops, and its state is handed
    /// back for disposal. In stage 1 its frames stay in home's log, read where they lie.
    pub fn end(self) -> TransactState { self.pipeline.into_durable() }
}

/// The cell of the row an index entry of `key`'s table at `iid` stands for (SHARD-v2 R85): `Home` for a table placed at `Home`,
/// otherwise the cell its iid starts with, whose one owner holds the row and the entry with it.
fn entity_cell(snapshot: &rtdb_fold_persisted::snapshot::Snapshot, key: &rtdb_index::section::SectionKey, iid: [u8; 16]) -> RowCell {
    if snapshot.placement(&key.table).is_home() { RowCell::Home } else { RowCell::At(rtdb_value::id::Iid(iid).cell()) }
}
