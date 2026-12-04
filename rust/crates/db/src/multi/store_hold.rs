use std::{collections::BTreeSet, sync::{Arc, Weak}, time::{Duration, Instant, SystemTime}};

use rtdb_crypt::store_watch_drain::Proof as WatchDrainProof;
use rtdb_format::db_log::{OrderedStoreHold, OrderedStoreWatchTurn, Record, StoreHoldChange, StoreWatchReceiver};
use rtdb_index::fold_meta::{FoldMeta, FoldMetaEffect, StoreHeld};
use rtdb_storage::sealing::{DeliveryDeadline, keyrings::L_KEY};
use rtdb_tx::transact::{Lookup, ReadKey};
use rtdb_types::{
    Anomaly, AnomalyCategory, AnomalyKind, Result, Timestamp, rtdb_v1::{At, Basis},
};

use super::{Lsn, MultiDatabase, Uuid, erasure_pending};

mod admission;
use admission::HeldReadMode;

const MAX_DATABASE_HOLDS: usize = 256;
const MAX_READER_HOLDS: usize = 32;
const MAX_HOLD_MICROS: i64 = 3_600_000_000;

pub(super) fn stale_read_turn() -> Anomaly {
    Anomaly::new(AnomalyCategory::Unavailable, "rtdb.store/stale-read-turn",
        "The Store read requires its exact live writer turn")
}

/// A local writer read keeps its basis through materialization and encoding.
/// The original attachment still needs its final delivery check.
pub struct StoreReadTurn {
    basis: Basis,
    retained_from: Basis,
    change_history: bool,
    deadline: Option<StoreWatchDeadline>,
    epoch: u64,
    writer_fence_position: Option<u64>,
    owner: Arc<()>,
    watch: Option<(StoreVersionHoldKey, OrderedStoreWatchTurn)>,
    drain: Option<StoreWatchDrain>,
}

struct StoreWatchDeadline {
    expires_at: Timestamp,
    transport: DeliveryDeadline,
}

pub(super) struct StoreWatchDrain(Option<Box<dyn FnOnce() + Send + Sync>>);

impl StoreWatchDrain {
    pub(super) fn new(finish: impl FnOnce() + Send + Sync + 'static) -> Self {
        Self(Some(Box::new(finish)))
    }
}

impl Drop for StoreWatchDrain {
    fn drop(&mut self) {
        if let Some(finish) = self.0.take() {
            finish();
        }
    }
}

impl StoreReadTurn {
    pub fn basis(&self) -> Basis { self.basis }

    pub(super) fn retained_from(&self) -> Basis { self.retained_from }

    pub(super) fn settle_watch_on_drop(&mut self, drain: StoreWatchDrain) {
        self.drain = Some(drain);
    }

    pub fn delivery_deadline(&self) -> Option<DeliveryDeadline> {
        self.deadline.as_ref().map(|deadline| deadline.transport)
    }

    pub(super) fn require_unexpired(&self, upper: i64) -> Result<()> {
        if self.deadline.as_ref().is_some_and(|deadline| upper >= deadline.expires_at.0) {
            return Err(watch_gap());
        }
        Ok(())
    }

    pub fn same_writer(&self, other: &Self) -> bool {
        self.basis.database_id() == other.basis.database_id()
            && self.epoch == other.epoch
            && self.writer_fence_position == other.writer_fence_position
    }
}

struct InFlightStoreRead {
    retained_from: Basis,
    owner: Weak<()>,
    change_history: bool,
    /// The keeper time its hold expires at, past which it retains no change history.
    expires_at: Option<i64>,
}

#[derive(Default)]
pub(super) struct StoreReads(Vec<InFlightStoreRead>);

impl StoreReads {
    fn add(&mut self, turn: &StoreReadTurn) {
        self.reap();
        self.0.push(InFlightStoreRead {
            retained_from: turn.retained_from,
            owner: Arc::downgrade(&turn.owner),
            change_history: turn.change_history,
            expires_at: turn.deadline.as_ref().map(|deadline| deadline.expires_at.0),
        });
    }

    fn reap(&mut self) {
        self.0.retain(|read| read.owner.strong_count() > 0);
    }

    fn retains_changes_before(&self, through: u64, lower: i64, lapse: i64) -> bool {
        self.0.iter().any(|read| read.change_history
            && read.retained_from.position() < through && read.owner.strong_count() > 0
            && lower < read.expires_at.unwrap_or(i64::MAX).min(lapse))
    }

    pub(super) fn check_floor(&mut self, keep_from: u64) -> Result<()> {
        self.reap();
        if self.0.iter().any(|read| read.retained_from.position() < keep_from) {
            return Err(Anomaly::new(AnomalyCategory::Conflict, "rtdb.store/purge-retention",
                "An active Store read still retains history"));
        }
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StoreVersionHoldKey {
    pub basis: Basis,
    pub id: [u8; 16],
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StoreVersionHold {
    pub key: StoreVersionHoldKey,
    pub expires_at: Timestamp,
    pub change_history: bool,
}

#[derive(Clone, Copy, Debug)]
pub enum StoreVersionHoldRequest {
    Retain { basis: Basis, expires_at: Timestamp, change_history: bool },
    Reopen(StoreVersionHoldKey),
    Release(StoreVersionHoldKey),
    DrainWatch { key: StoreVersionHoldKey, proof: WatchDrainProof },
}

impl StoreVersionHoldRequest {
    fn basis(self) -> Basis {
        match self {
            Self::Retain { basis, .. } => basis,
            Self::Reopen(key) | Self::Release(key) | Self::DrainWatch { key, .. } => key.basis,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StoreVersionHoldReply {
    Held(StoreVersionHold),
    Released(StoreVersionHoldKey),
    WatchDrained { key: StoreVersionHoldKey, receiver: [u8; 16] },
}

/// Passive: a view of the Store holds folded into the head's fold metadata, which a root carries, so that a residence
/// opened from a root holds every hold admitted before it.
pub(crate) struct StoreHolds<'a>(&'a FoldMeta);

fn retains(hold: &OrderedStoreHold, lower: i64) -> bool {
    hold.watch_turn.is_some() || lower < hold.expires_at_micros
}

fn valid_read_admission(hold: &OrderedStoreHold) -> bool {
    hold.watch_turn.is_none_or(|turn| turn.receipt != [0; 16]
        && turn.receipt != hold.id && turn.receiver.session != [0; 16] && turn.receiver.drain_key != [0; 32])
}

impl<'a> StoreHolds<'a> {
    pub(crate) fn of(meta: &'a FoldMeta) -> Self { Self(meta) }

    fn holds(&self) -> impl Iterator<Item = &'a OrderedStoreHold> + 'a {
        self.0.store_holds().map(|held| &held.hold)
    }

    fn held(&self, id: &[u8; 16]) -> Option<&'a OrderedStoreHold> {
        self.0.store_hold(id).map(|held| &held.hold)
    }

    pub(crate) fn check_floor(&self, keep_from: u64, lower: i64) -> Result<()> {
        if self.holds().any(|hold| retains(hold, lower) && hold.basis.position() < keep_from) {
            return Err(Anomaly::new(AnomalyCategory::Conflict, "rtdb.store/purge-retention",
                "An admitted Store reader still retains history"));
        }
        Ok(())
    }

    /// A hold's change history is retained until its expiry or `lapse`, whichever is first, even while a watch turn
    /// is open on it: an undrained watch keeps no segment past either.
    fn retains_changes_before(&self, through: u64, lower: i64, lapse: i64) -> bool {
        self.holds().any(|hold| hold.change_history
            && hold.basis.position() < through && lower < hold.expires_at_micros.min(lapse))
    }

    fn count_for(&self, reader: [u8; 32], lower: i64) -> usize {
        self.holds().filter(|hold| hold.reader == reader && retains(hold, lower)).count()
    }

    fn check_new(&self, hold: OrderedStoreHold, lower: i64) -> Result<()> {
        if hold.id == [0; 16] || hold.reader == [0; 32] || self.held(&hold.id).is_some() || hold.expires_at_micros <= lower
            || !valid_read_admission(&hold)
        {
            return Err(invalid_hold("A Store hold must be new, live and bound to its reader"));
        }
        if let Some(turn) = hold.watch_turn {
            let key = StoreVersionHoldKey { basis: hold.basis, id: turn.receipt };
            let receipt = self.find(key, hold.reader, lower)?;
            if (hold.change_history && !receipt.change_history) || receipt.expires_at_micros != hold.expires_at_micros {
                return Err(invalid_hold("A Store read turn must match its exact live receipt"));
            }
        }
        if self.holds().filter(|hold| retains(hold, lower)).count() >= MAX_DATABASE_HOLDS
            || self.count_for(hold.reader, lower) >= MAX_READER_HOLDS
        {
            return Err(Anomaly::new(AnomalyCategory::Busy, "rtdb.store/hold-quota",
                "The Store retention quota is full"));
        }
        Ok(())
    }

    /// The fold-metadata effect of `change`, checked against the folded holds; `floor` is the history floor where it
    /// applies.
    pub(crate) fn effect(&self, change: StoreHoldChange, lower: i64, floor: Timestamp) -> Result<FoldMetaEffect> {
        match change {
            StoreHoldChange::Retain(hold) => {
                self.check_new(hold, lower)?;
                Ok(FoldMetaEffect::RetainStoreHold { held: StoreHeld { hold, floor }, lower })
            },
            StoreHoldChange::Release(hold) => self.release(hold, lower),
            StoreHoldChange::DrainedWatch { turn, signature } => {
                let watch = turn.watch_turn.ok_or_else(|| invalid_hold("A Store watch drain needs an ordered turn"))?;
                let proof = WatchDrainProof { receiver: watch.receiver.session, signature };
                proof.verify(&watch.receiver.drain_key)?;
                self.release(turn, lower)
            },
        }
    }

    fn release(&self, hold: OrderedStoreHold, lower: i64) -> Result<FoldMetaEffect> {
        if self.held(&hold.id) != Some(&hold) || !retains(&hold, lower) {
            return Err(invalid_hold("A Store hold release must name its exact ordered admission"));
        }
        Ok(FoldMetaEffect::ReleaseStoreHold { id: hold.id, lower })
    }

    fn plan(
        &self, request: StoreVersionHoldRequest, reader: [u8; 32], lower: i64, upper: i64,
    ) -> Result<(StoreVersionHoldReply, Vec<StoreHoldChange>)> {
        match request {
            StoreVersionHoldRequest::Retain { basis, expires_at, change_history } => {
                if !(1..=MAX_HOLD_MICROS).contains(&expires_at.0.saturating_sub(upper)) {
                    return Err(Anomaly::incorrect("rtdb.store/hold-deadline",
                        "A Store hold needs a live deadline within its maximum lifetime"));
                }
                let id = *Uuid::new_v4().as_bytes();
                let ordered = OrderedStoreHold {
                    id, reader, basis, expires_at_micros: expires_at.0, change_history, watch_turn: None,
                };
                self.check_new(ordered, lower)?;
                let held = StoreVersionHold { key: StoreVersionHoldKey { basis, id }, expires_at, change_history };
                Ok((StoreVersionHoldReply::Held(held), vec![StoreHoldChange::Retain(ordered)]))
            },
            StoreVersionHoldRequest::Reopen(key) => {
                let hold = self.find(key, reader, upper)?;
                Ok((StoreVersionHoldReply::Held(StoreVersionHold {
                    key, expires_at: Timestamp(hold.expires_at_micros), change_history: hold.change_history,
                }), Vec::new()))
            },
            StoreVersionHoldRequest::Release(key) => {
                let hold = self.find(key, reader, lower)?;
                Ok((StoreVersionHoldReply::Released(key), vec![StoreHoldChange::Release(hold)]))
            },
            StoreVersionHoldRequest::DrainWatch { key, proof } => {
                let mut changes = Vec::new();
                for hold in self.holds().filter(|hold| hold.reader == reader && hold.basis == key.basis) {
                    let Some(watch) = hold.watch_turn.filter(|turn|
                        turn.receipt == key.id && turn.receiver.session == proof.receiver)
                    else { continue; };
                    proof.verify(&watch.receiver.drain_key)?;
                    changes.push(StoreHoldChange::DrainedWatch { turn: *hold, signature: proof.signature });
                }
                Ok((StoreVersionHoldReply::WatchDrained { key, receiver: proof.receiver }, changes))
            },
        }
    }

    fn in_flight(&self, key: StoreVersionHoldKey) -> Option<OrderedStoreHold> {
        self.held(&key.id).filter(|hold| hold.watch_turn.is_some() && hold.basis == key.basis).copied()
    }

    fn find(&self, key: StoreVersionHoldKey, reader: [u8; 32], now: i64) -> Result<OrderedStoreHold> {
        self.held(&key.id)
            .filter(|hold| hold.watch_turn.is_none() && hold.reader == reader && hold.basis == key.basis && now < hold.expires_at_micros)
            .copied().ok_or_else(unavailable)
    }
}

fn invalid_hold(message: &str) -> Anomaly {
    Anomaly::fault("rtdb.store/hold-record", message)
}

/// An open erase's deadline passed under a watch, so its change history below the log's floor is gone: resume from a
/// fresh basis.
fn watch_lapsed() -> Anomaly {
    Anomaly::new(AnomalyCategory::Unavailable, "rtdb.store/watch-lapsed",
        "An erase's deadline ended this watch's change history; resume from a fresh basis")
}

fn watch_gap() -> Anomaly {
    Anomaly::new(AnomalyCategory::NotFound, "rtdb/cursor-expired",
        "The exact Store watch has no current retention receipt")
}

#[derive(Clone, Copy)]
pub(super) enum StoreReadPoint {
    Read(At),
    ReadWindow(At),
    Watch(Basis),
}

fn require_plain_store(meta: &FoldMeta) -> Result<()> {
    if meta.has_custody_groups() || meta.has_visibility_history() {
        return Err(Anomaly::unsupported("rtdb.store/unsupported",
            "The ordered-bytes store serves only an unlabelled database"));
    }
    Ok(())
}

impl MultiDatabase {
    /// Refuses `rtdb/cursor-expired` for a Store read of this database at `basis` below the admitted Store floor.
    pub fn require_store_basis_retained(&self, basis: Basis) -> Result<()> {
        let state = self.state();
        let floor = state.store_purge_floor.max(state.transactions.head().meta.store_history_floor());
        if basis.database_id() == self.database_id() && basis.position() < floor {
            return Err(Anomaly::new(AnomalyCategory::NotFound, "rtdb/cursor-expired", "The requested basis precedes the admitted Store floor"));
        }
        Ok(())
    }

    pub async fn enter_local_store_read(&mut self, at: At) -> Result<StoreReadTurn> {
        self.refresh().await?;
        self.admit_store_turn(StoreReadPoint::Read(at), None).await
    }

    pub async fn enter_local_store_watch(&mut self, after: Basis) -> Result<StoreReadTurn> {
        self.refresh().await?;
        self.admit_store_turn(StoreReadPoint::Watch(after), None).await
    }

    /// The receipt lookup and the in-flight byte turn share the writer lock
    /// with hold release and floor publication.
    #[cfg(test)]
    pub(super) async fn enter_held_store_watch(
        &mut self, after: Basis, reader: [u8; 32], hold: StoreVersionHoldKey, id: [u8; 16], receiver: StoreWatchReceiver,
    ) -> Result<StoreReadTurn> {
        self.enter_held_store_turn(StoreReadPoint::Watch(after), reader, hold, id, receiver).await
    }

    pub(super) async fn enter_held_store_turn(
        &mut self, point: StoreReadPoint, reader: [u8; 32], hold: StoreVersionHoldKey, id: [u8; 16], receiver: StoreWatchReceiver,
    ) -> Result<StoreReadTurn> {
        let (mode, requested) = match point {
            StoreReadPoint::Read(At::Exactly(basis)) => (HeldReadMode::Exact, Some(basis)),
            StoreReadPoint::ReadWindow(At::Latest) => (HeldReadMode::Window, None),
            StoreReadPoint::ReadWindow(At::Exactly(basis)) => (HeldReadMode::Window, Some(basis)),
            StoreReadPoint::Watch(after) => (HeldReadMode::Watch, Some(after)),
            _ => return Err(watch_gap()),
        };
        let same_database_id = requested.is_none_or(|basis| basis.database_id() == hold.basis.database_id());
        if hold.basis.database_id() != self.database_id()
            || !admission::admits_request(mode, hold.basis.position(), requested.map(Basis::position), same_database_id)
        {
            return Err(watch_gap());
        }
        let change_history = matches!(point, StoreReadPoint::Watch(_));
        self.refresh().await?;
        let tenure = self.settled_store_writer()?;
        if self.state().transactions.pending_erasure().is_some() {
            return Err(erasure_pending());
        }
        let time = self.keeper_time().await?;
        let retained = self.state().store_holds().find(hold, reader, time.upper.0).map_err(|_| watch_gap())?;
        if change_history && time.lower.0 >= self.watch_history_lapse() {
            return Err(watch_lapsed());
        }
        if change_history && (!retained.change_history || hold.basis.position() < self.state().retained_changes_after()?) {
            return Err(watch_gap());
        }
        let mut turn = self.admit_store_turn(point, Some(retained)).await?;
        let lower = time.lower.0;
        let admission = OrderedStoreWatchTurn { receipt: hold.id, receiver };
        let use_record = OrderedStoreHold { id, change_history, watch_turn: Some(admission), ..retained };
        self.state().store_holds().check_new(use_record, lower)?;
        self.append_control(tenure, Record::StoreHold {
            change: StoreHoldChange::Retain(use_record), lower_bound_micros: lower,
        }).await?;
        turn.require_unexpired(self.keeper_time().await?.upper.0)?;
        turn.watch = Some((StoreVersionHoldKey { basis: hold.basis, id }, admission));
        Ok(turn)
    }

    pub(super) async fn finish_held_store_watch(
        &mut self, key: StoreVersionHoldKey, reader: [u8; 32], receiver: StoreWatchReceiver,
    ) -> Result<()> {
        self.refresh().await?;
        let Some(hold) = self.state().store_holds().in_flight(key) else { return Ok(()); };
        if hold.reader != reader || hold.watch_turn.is_none_or(|turn| turn.receiver != receiver) {
            return Err(stale_read_turn());
        }
        let tenure = self.settled_store_writer()?;
        if self.state().transactions.pending_erasure().is_some() {
            return Err(erasure_pending());
        }
        let lower = self.keeper_time().await?.lower.0;
        self.append_control(tenure, Record::StoreHold {
            change: StoreHoldChange::Release(hold), lower_bound_micros: lower,
        }).await
    }

    async fn admit_store_turn(&mut self, point: StoreReadPoint, retained: Option<OrderedStoreHold>) -> Result<StoreReadTurn> {
        let writer = self.authority()?;
        let state = self.state();
        let head = self.durable_transactions().head();
        require_plain_store(&head.meta)?;
        let floor = state.store_purge_floor.max(head.meta.store_history_floor());
        let expired = || Anomaly::new(AnomalyCategory::NotFound, "rtdb/cursor-expired",
            "The requested basis precedes the admitted Store floor");
        let basis = match point {
            StoreReadPoint::Read(at) | StoreReadPoint::ReadWindow(at) => {
                if matches!(at, At::Exactly(basis) if basis.database_id() == self.database_id() && basis.position() < floor) {
                    return Err(expired());
                }
                let basis = self.store_read_basis(at, floor).await?;
                if basis.position() < floor {
                    return Err(expired());
                }
                basis
            }
            StoreReadPoint::Watch(after) => {
                if after.database_id() != head.cut().basis.database_id() {
                    return Err(Anomaly::incorrect("rtdb/foreign-basis", "The watch cursor belongs to another database id"));
                }
                if after.position() < floor.max(state.retained_changes_after()?) {
                    return Err(expired());
                }
                // A completed page can end on a control record. A watch
                // selects an inspected prefix, while a read selects a cut.
                if after.position() > state.coordinates.position(state.head)? {
                    return Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb/change-basis-ahead",
                        "The requested basis has not applied"));
                }
                after
            }
        };
        let retained_from = retained.map_or(basis, |hold| hold.basis);
        if !admission::admits_retained_span(floor, retained_from.position(), basis.position(),
            retained_from.database_id() == basis.database_id())
        {
            return Err(watch_gap());
        }
        let deadline = match retained {
            Some(hold) => {
                let upper = self.keeper_time().await?.upper.0;
                // Time spent admitting and materializing the reply consumes this allowance. The local samples only
                // carry it to the transport: the keepers' `upper` decided it.
                let instant = Instant::now();
                let wall = SystemTime::now();
                let expires_at = Timestamp(hold.expires_at_micros);
                let remaining = u64::try_from(expires_at.0.saturating_sub(upper)).map_err(|_| watch_gap())?;
                if remaining == 0 {
                    return Err(watch_gap());
                }
                let transport = DeliveryDeadline::from_clock_sample(instant, wall, Duration::from_micros(remaining))
                    .ok_or_else(watch_gap)?;
                Some(StoreWatchDeadline { expires_at, transport })
            }
            None => None,
        };
        let turn = StoreReadTurn {
            basis,
            retained_from,
            change_history: matches!(point, StoreReadPoint::Watch(_)) && retained.is_some(),
            deadline,
            epoch: writer.epoch.0,
            writer_fence_position: head.meta.store_writer_fence_position(),
            owner: Arc::new(()),
            watch: None,
            drain: None,
        };
        self.store_reads.add(&turn);
        Ok(turn)
    }

    async fn store_read_basis(&self, at: At, floor: u64) -> Result<Basis> {
        let current = self.durable_transactions().cut();
        match at {
            At::Latest => Ok(current.basis),
            At::Linearizable => Err(Anomaly::unsupported(
                "rtdb/linearizable-barrier",
                "The mode driver must capture a fresh prefix before opening the view",
            )),
            At::Exactly(basis) | At::AtLeast(basis)
                if basis.database_id() != current.basis.database_id() =>
            {
                Err(Anomaly::incorrect(
                    "rtdb/foreign-basis",
                    "The basis belongs to another database id",
                ))
            }
            At::Exactly(basis) => {
                let position = basis.position();
                if basis <= current.basis
                    && (basis == current.basis
                        || position == 0
                        || self.store_batch_time(position).await?
                            > self.store_batch_time(position - 1).await?)
                {
                    return Ok(basis);
                }
                Err(Anomaly::new(
                    AnomalyCategory::NotFound,
                    "rtdb/unknown-basis",
                    "The database has no transaction at this basis",
                )
                .with_kind(AnomalyKind::UnknownBasis))
            }
            At::AtLeast(basis) if basis > current.basis => Err(Anomaly::new(
                AnomalyCategory::Busy,
                "rtdb/basis-ahead",
                "The requested basis has not applied",
            )
            .with_kind(AnomalyKind::BasisAhead)),
            At::AtLeast(_) => Ok(current.basis),
            At::AsOf(time) if time >= current.system_time => Ok(current.basis),
            At::AsOf(time) => {
                if floor > current.basis.position()
                    || floor != 0 && self.store_batch_time(floor).await? > time
                {
                    return Err(Anomaly::new(
                        AnomalyCategory::NotFound,
                        "rtdb/cursor-expired",
                        "The requested time precedes the admitted Store floor",
                    ));
                }
                let (mut low, mut high) = (floor, current.basis.position());
                while low < high {
                    let middle = low + (high - low).div_ceil(2);
                    if self.store_batch_time(middle).await? <= time {
                        low = middle;
                    } else {
                        high = middle - 1;
                    }
                }
                let selected_time = self.store_batch_time(low).await?;
                // Control records share the preceding batch time, so select its first position.
                high = low;
                low = floor;
                while low < high {
                    let middle = low + (high - low) / 2;
                    if self.store_batch_time(middle).await? < selected_time {
                        low = middle + 1;
                    } else {
                        high = middle;
                    }
                }
                Ok(Basis::new(current.basis.database_id(), low))
            }
        }
    }

    async fn store_batch_time(&self, pos: u64) -> Result<Timestamp> {
        if pos == 0 {
            return Ok(Timestamp::MIN);
        }
        let (time, _) = self
            .durable_lookup(BTreeSet::from([ReadKey::BatchTime { pos }]), |_, reads| {
                Ok(Lookup::Found(reads.batch_time(pos)?))
            })
            .await?;
        Ok(time.unwrap_or(Timestamp::MIN))
    }

    pub(super) async fn require_local_store_turn(&mut self, basis: Basis, turn: &StoreReadTurn) -> Result<()> {
        let writer = self.authority()?;
        let owner = Arc::downgrade(&turn.owner);
        let meta = &self.durable_transactions().head().meta;
        require_plain_store(meta)?;
        let ordered = turn.watch.is_none_or(|(key, admission)| self.state().store_holds().in_flight(key)
            .is_some_and(|hold| hold.watch_turn == Some(admission)));
        let registered = self.store_reads.0.iter().any(|read| read.retained_from == turn.retained_from && read.owner.ptr_eq(&owner));
        if !admission::admits_delivery(basis == turn.basis, writer.epoch.0, turn.epoch,
            meta.store_writer_fence_position(),
            turn.writer_fence_position, ordered, registered)
        {
            return Err(stale_read_turn());
        }
        let head = self.state().head;
        self.require_store_writer_prefix(writer, head).await
    }

    /// Whether a Store watch still needs the log records through `through`: an exact watch's change history below it.
    pub(super) async fn store_watch_retains(&self, through: Lsn) -> Result<bool> {
        let lower = self.keeper_time().await?.lower.0;
        Ok(!self.preserves_store_watch_history(through, lower)?)
    }

    pub(super) fn preserves_store_watch_history(&self, through: Lsn, lower: i64) -> Result<bool> {
        let state = self.state();
        let through = state.changes_lost_through(through)?;
        let lapse = self.watch_history_lapse();
        Ok(!state.store_holds().retains_changes_before(through, lower, lapse)
            && !self.store_reads.retains_changes_before(through, lower, lapse))
    }

    /// The keeper time at which no watch's change history retains log records any longer: an open erase's
    /// `erase_by − L_KEY`, by which every copy of what it erased, the log's too, must be gone.
    fn watch_history_lapse(&self) -> i64 {
        let l_key = i64::try_from(L_KEY.as_micros()).unwrap_or(i64::MAX);
        self.state().transactions.head().meta.earliest_erase_by(u64::MAX)
            .map_or(i64::MAX, |erase_by| erase_by.0.saturating_sub(l_key))
    }

    pub(super) async fn store_version_hold(
        &mut self, reader: [u8; 32], request: StoreVersionHoldRequest,
    ) -> Result<StoreVersionHoldReply> {
        let basis = request.basis();
        if basis.database_id() != self.database_id() {
            return Err(Anomaly::incorrect("rtdb/foreign-basis", "The basis belongs to another database id"));
        }
        self.refresh().await?;
        let tenure = self.settled_store_writer()?;
        let state = self.state();
        if state.transactions.pending_erasure().is_some() {
            return Err(erasure_pending());
        }
        let head = state.head;

        self.require_store_writer_prefix(tenure, head).await?;
        let time = self.keeper_time().await?;
        let (lower, upper) = (time.lower.0, time.upper.0);

        if matches!(request, StoreVersionHoldRequest::Retain { .. } | StoreVersionHoldRequest::Reopen(_)) {
            let state = self.state();
            let head = state.transactions.head();
            require_plain_store(&head.meta)?;
            if basis.position() < state.store_purge_floor.max(head.meta.store_history_floor()) {
                return Err(Anomaly::new(AnomalyCategory::NotFound, "rtdb/cursor-expired",
                    "The requested basis precedes the admitted Store floor"));
            }
            self.store_read_basis(At::Exactly(basis), 0).await?;
        }
        let (reply, changes) = self.state().store_holds().plan(request, reader, lower, upper)?;
        if matches!(reply, StoreVersionHoldReply::Held(hold) if hold.change_history)
            && basis.position() < self.state().retained_changes_after()?
        {
            return Err(watch_gap());
        }
        for change in changes {
            self.append_control(tenure, Record::StoreHold { change, lower_bound_micros: lower }).await?;
        }
        let upper = self.keeper_time().await?.upper.0;
        if matches!(reply, StoreVersionHoldReply::Held(hold) if upper >= hold.expires_at.0) {
            return Err(unavailable());
        }
        Ok(reply)
    }
}

fn unavailable() -> Anomaly {
    Anomaly::new(AnomalyCategory::NotFound, "rtdb.store/hold-unavailable",
        "The Store Version hold is unavailable")
}
