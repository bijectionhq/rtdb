use rtdb_fold_persisted::meta::FoldMetaView;
use std::{collections::BTreeSet, sync::Arc, time::{Duration, SystemTime}};

use rtdb_store::hold::{StoreVersionHold, StoreVersionHoldKey, StoreVersionHoldReply, StoreVersionHoldRequest, StoreWatchReceiver};
use rtdb_fold_persisted::meta::FoldMeta;
use rtdb_unit_store::sealing::DeliveryDeadline;
use rtdb_tx::transact::Lookup;
use rtdb_log::SignedTime;
use rtdb_fold_persisted::persisted::ReadKey;
use {
    rtdb_value::{error::{Anomaly, AnomalyCategory, AnomalyKind, Result}, timestamp::Timestamp, position::WireBasis as Basis},
    rtdb_budget::runtime::HostClock,
    rtdb_log::selection::At,
};

use super::{MultiDatabase, erasure_pending};

mod admission;
use admission::HeldReadMode;

mod leases;
pub(super) use leases::ReaderLeases;
use leases::{LeaseGuard, MAX_LEASE_MICROS, WatchBinding, hold_unavailable};

pub(super) fn stale_read_turn() -> Anomaly {
    Anomaly::new(AnomalyCategory::Unavailable, "rtdb.store/stale-read-turn",
        "The Store read requires its exact live writer turn")
}

/// A local writer read keeps its basis through materialization and encoding.
/// The original attachment still needs its final delivery check.
#[derive(Clone)]
pub struct StoreReadTurn {
    basis: Basis,
    retained_from: Basis,
    expires_at: Timestamp,
    deadline: DeliveryDeadline,
    retained_transport: bool,
    epoch: u64,
    writer_fence_position: Option<u64>,
    lease: Arc<LeaseGuard>,
}

impl StoreReadTurn {
    pub fn basis(&self) -> Basis { self.basis }

    pub(super) fn retained_from(&self) -> Basis { self.retained_from }

    pub fn delivery_deadline(&self) -> Option<DeliveryDeadline> {
        self.retained_transport.then_some(self.deadline)
    }

    pub fn bound_watch_deadline(&self, deadline: tokio::time::Instant) -> Result<tokio::time::Instant> {
        match self.delivery_deadline() {
            Some(cutoff) if cutoff.is_live() => Ok(deadline.min(cutoff.instant())),
            Some(_) => Err(watch_gap()),
            None => Ok(deadline),
        }
    }

    pub(super) fn require_unexpired(&self, upper: i64) -> Result<()> {
        if upper >= self.expires_at.0 || !self.deadline.is_live() {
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

struct LeaseClock {
    time: SignedTime,
    instant: tokio::time::Instant,
    wall: SystemTime,
    clock: &'static dyn HostClock,
}

impl LeaseClock {
    fn deadline(&self, expires: Timestamp) -> Option<DeliveryDeadline> {
        if expires <= self.time.upper { return None; }
        let remaining = u64::try_from(expires.0.saturating_sub(self.time.upper.0)).ok()?;
        DeliveryDeadline::from_clock_sample(self.instant, self.wall, Duration::from_micros(remaining), self.clock)
            .filter(|deadline| deadline.is_live())
    }
}

struct HeldTurn {
    receipt: StoreVersionHold,
    floor: Timestamp,
    watch: WatchBinding,
    clock: LeaseClock,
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

pub struct StoreRetention<'a> {
    pub(super) database: &'a mut MultiDatabase,
}

impl MultiDatabase {
    pub fn store_retention(&mut self) -> StoreRetention<'_> {
        StoreRetention { database: self }
    }
}

impl StoreRetention<'_> {
    async fn witness_lease(&self) -> Result<LeaseClock> {
        let clock = self.database.runtime_clock();
        let instant = clock.runtime_now().into();
        let wall = clock.wall_now();
        let time = self.database.keeper_time().await?;
        self.database.reader_leases.observe(time);
        Ok(LeaseClock { time, instant, wall, clock })
    }

    /// Refuses `rtdb/cursor-expired` for a Store read of this database at `basis` below the admitted Store floor.
    pub fn require_store_basis_retained(&self, basis: Basis) -> Result<()> {
        let state = self.database.state();
        let floor = state.store_purge_floor.max(state.transactions.head().meta.store_history_floor());
        if basis.database_id() == self.database.database_id() && basis.position() < floor {
            return Err(Anomaly::new(AnomalyCategory::NotFound, "rtdb/cursor-expired", "The requested basis precedes the admitted Store floor"));
        }
        Ok(())
    }

    pub async fn enter_local_store_read(&mut self, at: At) -> Result<StoreReadTurn> {
        self.database.refresh().await?;
        self.admit_store_turn(StoreReadPoint::Read(at), None).await
    }

    pub async fn enter_local_store_watch(&mut self, after: Basis) -> Result<StoreReadTurn> {
        self.database.refresh().await?;
        self.admit_store_turn(StoreReadPoint::Watch(after), None).await
    }

    pub(super) async fn enter_held_store_turn(
        &mut self, point: StoreReadPoint, reader: [u8; 32], hold: StoreVersionHoldKey, receiver: StoreWatchReceiver,
    ) -> Result<StoreReadTurn> {
        let (mode, requested) = match point {
            StoreReadPoint::Read(At::Exactly(basis)) => (HeldReadMode::Exact, Some(basis)),
            StoreReadPoint::ReadWindow(At::Latest) => (HeldReadMode::Window, None),
            StoreReadPoint::ReadWindow(At::Exactly(basis)) => (HeldReadMode::Window, Some(basis)),
            StoreReadPoint::Watch(after) => (HeldReadMode::Watch, Some(after)),
            _ => return Err(watch_gap()),
        };
        let same_database_id = requested.is_none_or(|basis| basis.database_id() == hold.basis.database_id());
        if hold.basis.database_id() != self.database.database_id()
            || !admission::admits_request(mode, hold.basis.position(), requested.map(Basis::position), same_database_id)
        {
            return Err(watch_gap());
        }
        let change_history = matches!(point, StoreReadPoint::Watch(_));
        self.database.refresh().await?;
        let writer_epoch = self.settled_store_writer()?;
        if self.database.state().transactions.pending_erasure().is_some() {
            return Err(erasure_pending());
        }
        let clock = self.witness_lease().await?;
        let (receipt, floor) = self.database.reader_leases.find(hold, reader, clock.time.upper).map_err(|_| watch_gap())?;
        if change_history && (!receipt.change_history || hold.basis.position() < self.database.state().retained_changes_after()?) {
            return Err(watch_gap());
        }
        if receiver.session == [0; 16] || receiver.drain_key == [0; 32] { return Err(watch_gap()); }
        let watch = WatchBinding { reader, receipt: hold.id, receiver };
        let head = self.database.state().head;
        self.require_store_writer_prefix(writer_epoch, head).await?;
        self.admit_store_turn(point, Some(HeldTurn { receipt, floor, watch, clock })).await
    }

    async fn admit_store_turn(&mut self, point: StoreReadPoint, retained: Option<HeldTurn>) -> Result<StoreReadTurn> {
        let writer = self.database.authority()?;
        let state = self.database.state();
        let head = self.database.durable_transactions().head();
        require_plain_store(&head.meta)?;
        let floor = state.store_purge_floor.max(head.meta.store_history_floor());
        let expired = || Anomaly::new(AnomalyCategory::NotFound, "rtdb/cursor-expired",
            "The requested basis precedes the admitted Store floor");
        let basis = match point {
            StoreReadPoint::Read(at) | StoreReadPoint::ReadWindow(at) => {
                if matches!(at, At::Exactly(basis) if basis.database_id() == self.database.database_id() && basis.position() < floor) {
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
                if after.position() > state.stream.version(state.head)?.0 {
                    return Err(Anomaly::new(AnomalyCategory::Unavailable, "rtdb/change-basis-ahead",
                        "The requested basis has not applied"));
                }
                after
            }
        };
        let retained_from = retained.as_ref().map_or(basis, |held| held.receipt.key.basis);
        if !admission::admits_retained_span(floor, retained_from.position(), basis.position(),
            retained_from.database_id() == basis.database_id())
        {
            return Err(watch_gap());
        }
        let (expires_at, watch, lease_floor, clock) = match retained {
            Some(held) => (held.receipt.expires_at, Some(held.watch), held.floor, held.clock),
            None => {
                let lease_floor = head.catalog.fold().read_floor();
                let clock = self.witness_lease().await?;
                let expires_at = Timestamp(clock.time.lower.0.saturating_add(MAX_LEASE_MICROS));
                let head = self.database.state().head;
                self.require_store_writer_prefix(writer, head).await?;
                (expires_at, None, lease_floor, clock)
            }
        };
        let deadline = clock.deadline(expires_at).ok_or_else(watch_gap)?;
        let head = self.database.durable_transactions().head();
        let lease = self.database.reader_leases.turn(retained_from, expires_at, lease_floor, watch);
        Ok(StoreReadTurn {
            basis, retained_from, expires_at, deadline, retained_transport: watch.is_some(), epoch: writer.epoch.0,
            writer_fence_position: head.meta.writer_fence_position(), lease: Arc::new(lease),
        })
    }

    async fn store_read_basis(&self, at: At, floor: u64) -> Result<Basis> {
        let current = self.database.durable_transactions().cut();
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
                self.database.state().transactions.head().meta.check_not_undone(position)?;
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
                let meta = &self.database.state().transactions.head().meta;
                let low = meta.surviving_position_at(low, time);
                meta.check_not_undone(low)?;
                Ok(Basis::new(current.basis.database_id(), low))
            }
        }
    }

    async fn store_batch_time(&self, pos: u64) -> Result<Timestamp> {
        if pos == 0 {
            return Ok(Timestamp::MIN);
        }
        let (time, _) = self.database
            .write_view().durable_lookup(BTreeSet::from([ReadKey::BatchTime { pos }]), |_, reads| {
                Ok(Lookup::Found(reads.batch_time(pos)?))
            })
            .await?;
        Ok(time.unwrap_or(Timestamp::MIN))
    }

    pub(super) async fn require_local_store_turn(&mut self, basis: Basis, turn: &StoreReadTurn) -> Result<()> {
        let writer = self.database.authority()?;
        let meta = &self.database.durable_transactions().head().meta;
        require_plain_store(meta)?;
        let registered = self.database.reader_leases.contains(&turn.lease);
        if !admission::admits_delivery(basis == turn.basis, writer.epoch.0, turn.epoch,
            meta.writer_fence_position(),
            turn.writer_fence_position, turn.deadline.is_live(), registered)
        {
            return Err(stale_read_turn());
        }
        let head = self.database.state().head;
        self.require_store_writer_prefix(writer, head).await
    }

    pub(super) async fn store_version_hold(
        &mut self, reader: [u8; 32], request: StoreVersionHoldRequest,
    ) -> Result<StoreVersionHoldReply> {
        let basis = request.basis();
        if basis.database_id() != self.database.database_id() {
            return Err(Anomaly::incorrect("rtdb/foreign-basis", "The basis belongs to another database id"));
        }
        self.database.refresh().await?;
        let writer_epoch = self.settled_store_writer()?;
        let state = self.database.state();
        if state.transactions.pending_erasure().is_some() {
            return Err(erasure_pending());
        }
        let head = state.head;

        let clock = self.witness_lease().await?;
        self.require_store_writer_prefix(writer_epoch, head).await?;

        if matches!(request, StoreVersionHoldRequest::Retain { .. } | StoreVersionHoldRequest::Reopen(_)) {
            let state = self.database.state();
            let head = state.transactions.head();
            require_plain_store(&head.meta)?;
            if basis.position() < state.store_purge_floor.max(head.meta.store_history_floor()) {
                return Err(Anomaly::new(AnomalyCategory::NotFound, "rtdb/cursor-expired",
                    "The requested basis precedes the admitted Store floor"));
            }
            self.store_read_basis(At::Exactly(basis), 0).await?;
        }
        let leases = &self.database.reader_leases;
        let require_changes = |change_history| {
            if change_history && basis.position() < self.database.state().retained_changes_after()? {
                return Err(watch_gap());
            }
            Ok(())
        };
        match request {
            StoreVersionHoldRequest::Retain { expires_at, change_history, .. } => {
                if expires_at.0 > clock.time.lower.0.saturating_add(MAX_LEASE_MICROS) || clock.deadline(expires_at).is_none() {
                    return Err(Anomaly::incorrect("rtdb.store/hold-deadline",
                        "A Store hold needs a live deadline within its maximum lifetime"));
                }
                if reader == [0; 32] {
                    return Err(Anomaly::incorrect("rtdb.store/hold-reader", "A Store hold needs a reader identity"));
                }
                require_changes(change_history)?;
                let floor = self.database.state().transactions.head().catalog.fold().read_floor();
                Ok(StoreVersionHoldReply::Held(leases.retain(basis, reader, expires_at, change_history, floor)))
            }
            StoreVersionHoldRequest::Reopen(key) => {
                let (hold, _) = leases.find(key, reader, clock.time.upper)?;
                clock.deadline(hold.expires_at).ok_or_else(hold_unavailable)?;
                require_changes(hold.change_history)?;
                Ok(StoreVersionHoldReply::Held(hold))
            }
            StoreVersionHoldRequest::Release(key) => {
                leases.release(key, reader)?;
                Ok(StoreVersionHoldReply::Released(key))
            }
            StoreVersionHoldRequest::DrainWatch { key, proof } => {
                leases.drain(key, reader, proof)?;
                Ok(StoreVersionHoldReply::WatchDrained { key, receiver: proof.receiver })
            }
        }
    }
}
