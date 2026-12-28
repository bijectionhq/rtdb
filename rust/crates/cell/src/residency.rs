//! Node residency monitor for lifecycle turns and serving attachments.

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod admission_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod entry_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod left_step;
mod held_driver;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod held_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod residency_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod visit_step;

use std::{collections::BTreeMap, ops::Bound::{Excluded, Unbounded}, time::Duration};
use std::sync::{Arc, Weak};

use parking_lot::Mutex;
use rtdb_database::attached::LocalAttachments;
use rtdb_maintenance::jobs::JobRoot;
use rtdb_storage_encoding::coord::DatabaseId;
use tokio::{sync::Notify, time::Instant};

use crate::maintenance::due_runner::Deadlines;
use crate::databases::catalog_name;
use rtdb_store::register::Db;
use rtdb_value::error::{Anomaly, Overload, Result};
use rtdb_writer::{EquivocationReport, SeatGrant};

use crate::lifecycle::tenure::Tenure;
use crate::seat::{Seat, SeatKind};

pub use admission_step::ResidencyOverload;

impl ResidencyOverload {
    pub const fn dimension(self) -> &'static str {
        match self {
            Self::AwakeState => "awake-state",
            Self::WakesInFlight => "wakes-in-flight",
        }
    }

    pub const fn overload(self) -> Overload {
        match self {
            Self::AwakeState => Overload::AwakeState,
            Self::WakesInFlight => Overload::WakesInFlight,
        }
    }

    pub fn into_anomaly(self) -> Anomaly {
        match self {
            Self::AwakeState => self.into_anomaly_with("This node's awake database residency limit is reached; retry"),
            Self::WakesInFlight => self.into_anomaly_with("This node's concurrent wake limit is reached; retry"),
        }
    }

    pub fn into_anomaly_with(self, message: impl rtdb_value::error::Wording) -> Anomaly {
        Anomaly::overloaded(self.overload(), message)
    }
}

/// What a seat opened its writer on: the feed key of the segment its seal installed, and whether fenced segments lie
/// below it (a roll, a failover or a move), which its first flush covers.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Opened {
    pub feed_key: Vec<u8>,
    pub rolled: bool,
}

/// A writer seated on this node: the tenure it appends under, the grant it opened under, what it
/// opened on, and what the seat is for.
#[derive(Clone)]
pub struct Seated {
    /// The writer epoch of this seat's tenure. The node's writer key outlives a tenure: the same node can release a
    /// database and win it again, so a head that names this node is this seat's only at this epoch. A self-seal keeps
    /// it, and with it the placement of every session on the database.
    pub tenure: Tenure,
    pub grant: SeatGrant,
    pub seat: Arc<Seat>,
    pub opened: Opened,
    /// [`SeatKind::Erasure`] only for a transient erase-only seat while `Suspended` (Amendment 8).
    pub kind: SeatKind,
}

impl Seated {
    pub fn writer_epoch(&self) -> u64 { self.tenure.epoch() }

    pub fn transient_erase(&self) -> bool { matches!(self.kind, SeatKind::Erasure) }
}

/// A snapshot of the database's lifecycle state.
#[derive(Clone)]
pub enum TenancyState {
    Waking {
        expected_version: u64,
    },
    Held(Seated),
    Parking {
        seat_version: u64,
    },
    Released,
}

impl std::fmt::Debug for TenancyState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Waking { expected_version } => f.debug_struct("Waking").field("expected_version", expected_version).finish(),
            Self::Held(Seated { tenure, grant, opened, kind, .. }) => f
                .debug_struct("Held")
                .field("writer_epoch", &tenure.epoch())
                .field("grant", grant)
                .field("opened", opened)
                .field("kind", kind)
                .finish(),
            Self::Parking { seat_version } => f.debug_struct("Parking").field("seat_version", seat_version).finish(),
            Self::Released => f.write_str("Released"),
        }
    }
}

/// A handle to an entry, keeping its turn stable until the last caller leaves.
///
/// Whoever seats a writer keeps a handle until the writer is served or parked. A writer that nothing serves and that no
/// handle names was left behind, and [`Residency::left`] finds it.
pub struct Tenancy {
    db: Db,
    holdings: Arc<Mutex<Holdings>>,
    turn: Option<Arc<tokio::sync::Mutex<()>>>,
}

impl Tenancy {
    pub const fn db(&self) -> Db { self.db }

    #[allow(clippy::expect_used, reason = "Only `drop` takes the turn.")]
    pub async fn lock_turn(&self) -> tokio::sync::MutexGuard<'_, ()> {
        let wait = rtdb_effects::act::waits_for_turn();
        let turn = self.turn.as_ref().expect("live tenancy owns its turn").lock().await;
        wait.taken();
        crate::lifecycle::begun();
        turn
    }

    /// Whether the writer here is one that an act left: nothing serves it, and nobody but this handle uses the entry.
    pub(crate) fn is_left(&self) -> bool { self.holdings.lock().entry(&self.db).is_left(1) }

    pub fn swap_state(&self, next: TenancyState) -> TenancyState {
        self.holdings.lock().swap_state(self.db, next)
    }

    pub fn state(&self) -> TenancyState {
        self.holdings.lock().entry(&self.db).state.clone()
    }

    pub fn held(&self) -> Option<Seated> {
        match self.state() {
            TenancyState::Held(seated) => Some(seated),
            _ => None,
        }
    }

    /// Keeps the equivocation a closed writer reported until [`Self::settle_incident`]. The first report stands.
    pub(crate) fn owe_incident(&self, report: EquivocationReport) {
        self.holdings.lock().entry_mut(&self.db).incident.get_or_insert(report);
    }

    /// The equivocation this database's closed writer reported and nobody recorded yet.
    pub(crate) fn owed_incident(&self) -> Option<EquivocationReport> {
        self.holdings.lock().entry(&self.db).incident.clone()
    }

    pub(crate) fn settle_incident(&self) {
        self.holdings.lock().entry_mut(&self.db).incident = None;
    }
}

impl Drop for Tenancy {
    fn drop(&mut self) {
        let mut holdings = self.holdings.lock();
        drop(self.turn.take());
        let entry = holdings.entry(&self.db);
        if residency_step::tenancy_drop_reclaims_entry(
            matches!(entry.state, TenancyState::Released),
            entry.incident.is_some(),
            Arc::strong_count(&entry.turn),
        ) {
            holdings.entries.remove(&self.db);
        }
    }
}

struct Entry {
    state: TenancyState,
    turn: Arc<tokio::sync::Mutex<()>>,
    attachment: Option<ServingAttachment>,
    wakes: usize,
    /// An equivocation the last writer reported, until an act records it. No writer is seated over it.
    incident: Option<EquivocationReport>,
}

impl Entry {
    fn occupies_slot(&self) -> bool {
        residency_step::entry_occupies_slot(self.wakes, matches!(self.state, TenancyState::Released))
    }

    /// Whether a writer is held that nothing serves and no [`Tenancy`] beyond `handles` works on. The entry holds its turn
    /// once itself.
    fn is_left(&self, handles: usize) -> bool {
        left_step::is_left(
            matches!(self.state, TenancyState::Held(_)), self.attachment.is_some(), Arc::strong_count(&self.turn), 1 + handles,
        )
    }
}

impl Default for Entry {
    fn default() -> Self {
        Self { state: TenancyState::Released, turn: Arc::default(), attachment: None, wakes: 0, incident: None }
    }
}

pub(crate) struct ServingAttachment {
    pub(crate) erase_only: Option<Anomaly>,
    pub(crate) usage: Usage,
    pub(crate) due: Option<Instant>,
    pub(crate) appended: Option<Instant>,
    pub(crate) idle_since: Option<Instant>,
    /// When this seat next reads whether another node quarantined its head.
    pub(crate) standing_due: Instant,
    /// When the last read of this seat's head that found it still here began.
    pub(crate) standing_read: Instant,
    pub(crate) jobs: JobPlan,
}

pub(crate) fn needs_reseal(seated: &Seated, attached: &ServingAttachment) -> bool {
    attached.erase_only.is_none() && seated.seat.writer().status().needs_reseal
}

/// What `serving`'s writer seat holds: the writer's own seat lifecycle, which every residency verdict reads
/// (`spec/writer.allium` `SeatOccupancy`). A recovering writer still occupies its seat.
pub(crate) fn occupancy(serving: &Seat) -> rtdb_writer::SeatOccupancy {
    serving.writer().status().occupancy
}

#[derive(PartialEq, Eq)]
pub(crate) struct JobInputs {
    pub(crate) home: Option<JobRoot>,
    pub(crate) owners: Vec<JobRoot>,
    pub(crate) appended: Option<Instant>,
}

pub(crate) enum JobPlan {
    Deferred { recovering: bool },
    Reported(JobInputs),
}

impl JobPlan {
    pub(crate) fn wants_root(&self, wrote: bool) -> bool {
        !matches!(self, Self::Deferred { recovering: false }) || wrote
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Usage {
    Serving(usize),
    Parking,
}

impl Usage {
    fn requests(self) -> usize {
        match self {
            Self::Serving(requests) => residency_step::usage_request_count(true, requests),
            Self::Parking => residency_step::usage_request_count(false, 0),
        }
    }
}

#[derive(Default)]
pub(crate) struct Holdings {
    entries: BTreeMap<Db, Entry>,
    deadlines: Deadlines<DatabaseId>,
    pub(crate) requests: usize,
    attached: usize,
    occupied: usize,
    wakes_in_flight: usize,
}

impl Holdings {
    /// The entry of a database that a [`Tenancy`] names.
    #[allow(clippy::expect_used, reason = "The last handle alone removes an entry, and it is gone then. An entry made up here would let a second writer be seated.")]
    fn entry(&self, db: &Db) -> &Entry { self.entries.get(db).expect("tenancy handle owns the entry") }

    /// The entry of a database that a [`Tenancy`] names.
    #[allow(clippy::expect_used, reason = "The last handle alone removes an entry, and it is gone then. An entry made up here would let a second writer be seated.")]
    fn entry_mut(&mut self, db: &Db) -> &mut Entry { self.entries.get_mut(db).expect("tenancy handle owns the entry") }

    fn swap_state(&mut self, db: Db, next: TenancyState) -> TenancyState {
        self.remove_attachment(DatabaseId::from(db.0));
        let entry = self.entry_mut(&db);
        let occupied = entry.occupies_slot();
        let previous = std::mem::replace(&mut entry.state, next);
        let now_occupied = entry.occupies_slot();
        self.occupied = residency_step::occupied_after_swap(occupied, now_occupied, self.occupied);
        previous
    }

    pub(crate) fn get(&self, id: &DatabaseId) -> Option<(&Seated, &ServingAttachment)> {
        let entry = self.entries.get(&Db(id.uuid()))?;
        let TenancyState::Held(seated) = &entry.state else { return None };
        Some((seated, entry.attachment.as_ref()?))
    }

    pub(crate) fn get_mut(&mut self, id: &DatabaseId) -> Option<(&Seated, &mut ServingAttachment)> {
        let entry = self.entries.get_mut(&Db(id.uuid()))?;
        let TenancyState::Held(seated) = &entry.state else { return None };
        Some((seated, entry.attachment.as_mut()?))
    }

    pub(crate) fn len(&self) -> usize { self.attached }

    pub(crate) fn after(&self, cursor: Option<DatabaseId>) -> impl Iterator<Item = (DatabaseId, &Seated)> {
        self.entries.range((cursor.map_or(Unbounded, |id| Excluded(Db(id.uuid()))), Unbounded))
            .filter_map(|(&db, entry)| match (&entry.state, &entry.attachment) {
                (TenancyState::Held(seated), Some(_)) => Some((DatabaseId::from(db.0), seated)),
                _ => None,
            })
    }

    pub(crate) fn attach(
        &mut self, id: DatabaseId, seat: &Arc<Seat>, mut attachment: ServingAttachment, first_visit: Instant,
    ) -> bool {
        let Some(entry) = self.entries.get_mut(&Db(id.uuid())) else { return false };
        if !matches!(&entry.state, TenancyState::Held(seated) if Arc::ptr_eq(&seated.seat, seat)) || entry.attachment.is_some() {
            return false;
        }
        self.deadlines.schedule(id, &mut attachment.due, first_visit);
        self.requests += attachment.usage.requests();
        self.attached += 1;
        entry.attachment = Some(attachment);
        true
    }

    fn remove_attachment(&mut self, id: DatabaseId) {
        if let Some(mut attachment) = self.entries.get_mut(&Db(id.uuid())).and_then(|entry| entry.attachment.take()) {
            self.deadlines.unschedule(id, &mut attachment.due);
            self.requests -= attachment.usage.requests();
            self.attached -= 1;
        }
    }

    pub(crate) fn enter(&mut self, id: DatabaseId, erasure: bool) -> Option<Result<Weak<Seat>>> {
        let (seated, attachment) = self.get_mut(&id)?;
        let handed_off = occupancy(&seated.seat) == rtdb_writer::SeatOccupancy::HandedOff;
        let serving = matches!(attachment.usage, Usage::Serving(_));
        match entry_step::judge_entry(attachment.erase_only.is_some(), erasure, handed_off, serving) {
            entry_step::Entry::NotHeld => return None,
            entry_step::Entry::Suspended => return attachment.erase_only.clone().map(Err),
            entry_step::Entry::Entered => {}
        }
        let Usage::Serving(requests) = &mut attachment.usage else { return None };
        *requests += 1;
        attachment.idle_since = None;
        let seat = Arc::downgrade(&seated.seat);
        self.requests += 1;
        Some(Ok(seat))
    }

    pub(crate) fn leave(&mut self, id: DatabaseId, seat: &Weak<Seat>, now: Instant) -> bool {
        let Some((seated, attachment)) = self.get_mut(&id) else { return false };
        if !seat.ptr_eq(&Arc::downgrade(&seated.seat)) { return false; }
        let Usage::Serving(requests) = &mut attachment.usage else { return false };
        *requests -= 1;
        if *requests == 0 {
            attachment.idle_since = Some(now);
        }
        let visit = *requests == 0 || needs_reseal(seated, attachment);
        self.requests -= 1;
        visit && self.schedule(id, now)
    }

    pub(crate) fn record_progress(&mut self, id: DatabaseId, seat: &Weak<Seat>, now: Instant, tick: Duration) -> bool {
        let Some((seated, attachment)) = self.get_mut(&id) else { return false };
        if !seat.ptr_eq(&Arc::downgrade(&seated.seat)) { return false; }
        attachment.appended = Some(now);
        let delay = if seated.seat.writer().status().compaction_backlog { Duration::ZERO } else { tick };
        self.schedule(id, now + delay)
    }

    pub(crate) fn schedule(&mut self, id: DatabaseId, at: Instant) -> bool {
        let Some(attachment) = self.entries.get_mut(&Db(id.uuid())).and_then(|entry| entry.attachment.as_mut()) else {
            return false;
        };
        self.deadlines.schedule(id, &mut attachment.due, at)
    }

    pub(crate) fn take_due(&mut self, now: Instant) -> Vec<DatabaseId> {
        let due = self.deadlines.take_due(now);
        for id in &due {
            if let Some((_, attachment)) = self.get_mut(id) { attachment.due = None; }
        }
        due
    }

    /// Whether a visit of `seat` reads its head now: when that read is due, or when no writer holds the seat any more, so
    /// that the visit releases it. A park vacates its own seat and settles it itself.
    pub(crate) fn reads_standing(&self, id: DatabaseId, seat: &Arc<Seat>, now: Instant) -> bool {
        self.get(&id).is_some_and(|(seated, attachment)| {
            residency_step::reads_standing_now(
                Arc::ptr_eq(&seated.seat, seat),
                attachment.standing_due <= now,
                attachment.usage == Usage::Parking,
                occupancy(seat).releases(seated.writer_epoch()),
            )
        })
    }

    /// The seats whose head no read has found here since `before`.
    pub(crate) fn unread_since(&self, before: Instant) -> Vec<(DatabaseId, Arc<Seat>)> {
        self.entries.iter().filter_map(|(&db, entry)| match (&entry.state, &entry.attachment) {
            (TenancyState::Held(seated), Some(attachment))
                if residency_step::unread_standing_stale(true, true, attachment.standing_read <= before) =>
            {
                Some((DatabaseId::from(db.0), Arc::clone(&seated.seat)))
            }
            _ => None,
        }).collect()
    }

    /// The seats whose segment key this node may be unable to read, each with its writer epoch and that segment
    /// (`rtdb_writer::WriterStatus::key_in_doubt`).
    pub(crate) fn in_key_doubt(&self) -> Vec<(DatabaseId, u64, logkeeper_contract::SegmentId)> {
        self.entries.iter().filter_map(|(&db, entry)| match (&entry.state, &entry.attachment) {
            (TenancyState::Held(seated), Some(attachment))
                if residency_step::key_doubt_eligible(true, true, attachment.erase_only.is_some()) =>
            {
                let segment = seated.seat.writer().status().key_in_doubt()?;
                Some((DatabaseId::from(db.0), seated.writer_epoch(), segment))
            }
            _ => None,
        }).collect()
    }

    pub(crate) fn next_due(&self) -> Option<Instant> { self.deadlines.next() }

    /// Idle serving databases (`Usage::Serving(0)`) eligible for pressure eviction, ordered oldest `idle_since` first.
    pub(crate) fn lru_idle_victims(&self) -> Vec<DatabaseId> {
        let mut victims: Vec<(Option<Instant>, DatabaseId)> = self.entries.iter()
            .filter_map(|(&db, entry)| {
                let TenancyState::Held(seated) = &entry.state else { return None };
                let attachment = entry.attachment.as_ref()?;
                if !residency_step::idle_victim_eligible(
                    true,
                    true,
                    attachment.usage == Usage::Serving(0),
                    needs_reseal(seated, attachment),
                    occupancy(&seated.seat) == rtdb_writer::SeatOccupancy::HandedOff,
                ) {
                    return None;
                }
                Some((attachment.idle_since, DatabaseId::from(db.0)))
            })
            .collect();
        victims.sort_by_key(|&(idle_since, id)| (idle_since, id));
        victims.into_iter().map(|(_, id)| id).collect()
    }

    fn idle_tighten_target(entry: &Entry, effective_idle_park: Duration, now: Instant) -> Option<Instant> {
        let attachment = entry.attachment.as_ref()?;
        let is_held = matches!(entry.state, TenancyState::Held(_));
        if !residency_step::idle_deadline_eligible(
            is_held, true, attachment.usage == Usage::Serving(0), attachment.erase_only.is_some(),
        ) {
            return None;
        }
        let target = (attachment.idle_since? + effective_idle_park).max(now);
        let pulls = residency_step::deadline_pulls_forward(
            attachment.due.is_some(),
            attachment.due.is_some_and(|due| target < due),
        );
        pulls.then_some(target)
    }

    /// Pulls forward the park deadline of idle serving databases when adaptive `idle_park` tightens under high utilization.
    pub(crate) fn tighten_idle_deadlines(&mut self, effective_idle_park: Duration, now: Instant) -> bool {
        let mut changed = false;
        let candidates: Vec<(DatabaseId, Instant)> = self.entries.iter()
            .filter_map(|(&db, entry)| {
                Self::idle_tighten_target(entry, effective_idle_park, now).map(|target| (DatabaseId::from(db.0), target))
            })
            .collect();
        for (id, target) in candidates {
            if self.schedule(id, target) {
                changed = true;
            }
        }
        changed
    }
}

/// RAII permit accounting for one concurrent wake in flight.
pub struct WakePermit {
    tenancy: Tenancy,
}

impl Drop for WakePermit {
    fn drop(&mut self) {
        let mut holdings = self.tenancy.holdings.lock();
        let entry = holdings.entry_mut(&self.tenancy.db);
        entry.wakes -= 1;
        let still_occupied = entry.occupies_slot();
        holdings.occupied = residency_step::occupied_after_wake_drop(still_occupied, holdings.occupied);
        holdings.wakes_in_flight -= 1;
    }
}

pub struct Residency {
    pub(crate) holdings: Arc<Mutex<Holdings>>,
    pub(crate) rescheduled: Notify,
    pub(crate) parking_finished: Notify,
    attachments: Option<Arc<dyn LocalAttachments>>,
    max_held: usize,
    max_wakes_in_flight: usize,
}

impl Residency {
    pub fn new(max_held: usize, max_wakes_in_flight: usize) -> Self {
        Self {
            holdings: Arc::default(),
            rescheduled: Notify::new(),
            parking_finished: Notify::new(),
            attachments: None,
            max_held: residency_step::clamp_capacity_limit(max_held),
            max_wakes_in_flight: residency_step::clamp_capacity_limit(max_wakes_in_flight),
        }
    }

    pub(crate) fn with_attachments(mut self, attachments: Arc<dyn LocalAttachments>) -> Self {
        self.attachments = Some(attachments);
        self
    }

    pub fn tenancy(&self, db: Db) -> Tenancy {
        let turn = Arc::clone(&self.holdings.lock().entries.entry(db).or_default().turn);
        Tenancy { db, holdings: Arc::clone(&self.holdings), turn: Some(turn) }
    }

    pub fn get(&self, db: Db) -> Option<Tenancy> {
        let turn = Arc::clone(&self.holdings.lock().entries.get(&db)?.turn);
        Some(Tenancy { db, holdings: Arc::clone(&self.holdings), turn: Some(turn) })
    }

    /// Withdraws request admission before closing the local view.
    pub(crate) async fn stop_serving(&self, db: Db) {
        let id = DatabaseId::from(db.0);
        self.holdings.lock().remove_attachment(id);
        if let Some(attachments) = &self.attachments {
            let name = catalog_name(id);
            if attachments.attached(&name) && let Err(error) = attachments.detach(name).await {
                tracing::warn!(db_id = %id, code = %error.code.name, "The local detach failed");
            }
        }
    }

    pub fn admit_wake(&self, db: Db) -> Result<WakePermit> {
        let tenancy = self.tenancy(db);
        let mut holdings = self.holdings.lock();
        let occupied = holdings.entry(&db).occupies_slot();
        if let Some(short) = admission_step::refused_wake(
            occupied, holdings.occupied, self.max_held, holdings.wakes_in_flight, self.max_wakes_in_flight,
        ) {
            return Err(short.into_anomaly());
        }
        holdings.entry_mut(&db).wakes += 1;
        holdings.occupied = residency_step::occupied_after_wake_admit(occupied, holdings.occupied);
        holdings.wakes_in_flight += 1;
        Ok(WakePermit { tenancy })
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn held_databases(&self) -> Vec<Db> {
        self.holdings.lock().entries.iter()
            .filter_map(|(&db, entry)| (!matches!(entry.state, TenancyState::Released)).then_some(db))
            .collect()
    }

    pub fn held_count(&self) -> usize {
        self.holdings.lock().entries.values().filter(|entry| !matches!(entry.state, TenancyState::Released)).count()
    }

    /// The databases with a writer here that an act left: nothing serves it, nobody works on it, and no visit would park it.
    pub(crate) fn left(&self) -> Vec<Db> {
        self.holdings.lock().entries.iter().filter(|(_, entry)| entry.is_left(0)).map(|(&db, _)| db).collect()
    }

    /// Whether `db` holds a seated writer with no attached serving region (transient wake or post-roll gap).
    pub fn has_unserved_seat(&self, db: Db) -> bool {
        self.holdings.lock().entries.get(&db).is_some_and(|entry| {
            residency_step::entry_is_unserved_seat(matches!(entry.state, TenancyState::Held(_)), entry.attachment.is_some())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use uuid::Uuid;

    #[test]
    fn wake_permits_reserve_a_slot_until_the_last_attempt_finishes() {
        let residency = Residency::new(1, 2);
        let db = Db(Uuid::from_u128(1));
        let other = Db(Uuid::from_u128(2));
        let first = residency.admit_wake(db).unwrap();
        let second = residency.admit_wake(db).unwrap();
        assert_eq!(residency.admit_wake(db).err().unwrap().code.name, "rtdb/overloaded-wakes-in-flight");
        assert_eq!(residency.admit_wake(other).err().unwrap().code.name, "rtdb/overloaded-awake-state");
        drop(first);
        assert!(residency.admit_wake(other).is_err());
        drop(second);
        assert!(residency.get(db).is_none());
        assert!(residency.admit_wake(other).is_ok());
    }

    #[tokio::test]
    async fn releasing_a_tenancy_preserves_its_turn_for_waiting_callers() {
        let residency = Residency::new(2, 1);
        let db = Db(Uuid::from_u128(1));
        let tenancy = residency.tenancy(db);
        let waiting = residency.tenancy(db);
        let turn = tenancy.lock_turn().await;
        tenancy.swap_state(TenancyState::Waking { expected_version: 1 });
        assert_eq!(residency.held_databases(), [db]);
        tenancy.swap_state(TenancyState::Released);
        let arriving = residency.tenancy(db);
        assert!(waiting.turn.as_ref().unwrap().try_lock().is_err());
        assert!(arriving.turn.as_ref().unwrap().try_lock().is_err());
        drop(turn);
        drop((tenancy, arriving));
        waiting.swap_state(TenancyState::Waking { expected_version: 2 });
        assert_eq!(residency.held_count(), 1);
        waiting.swap_state(TenancyState::Released);
        drop(waiting);
        assert!(residency.get(db).is_none());
    }
}
