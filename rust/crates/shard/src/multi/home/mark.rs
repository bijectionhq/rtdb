//! Home's Mark (SHARD-v2 §3): the record home writes into its own stream so that a reader that sees only logs can prove
//! a shard complete. `Mark{w, lease_v, lease_t, last_grant}` replaces the idle markers shard writers used to append and
//! SHARD-v1's `VersionLease`: its lease is the bound below which home grants to shards writing their own databases (V7),
//! and its `last_grant` lists, for each shard, the last version granted to it that is not a hole.
//!
//! **What it lists.** A delta lists the shards whose last grant changed since the previous Mark, and, for each
//! cross-shard transaction (X1) not listed yet, each predicted participant at the transaction's version `v` with the
//! coordinator named (`MarkGrant::owed`): a participant that is idle otherwise cannot then look complete before its copy
//! of `Xact(v)` lands. Every K-th Mark is full, the first is, and so is the Mark folded into each home root checkpoint
//! (the placement map keeps the vector, [`ShardPlacement::last_grants`]), so a reader that starts at a root never
//! scans back to genesis. A reseated home reads its open transactions from the owed entries of the Marks in its log.
//!
//! **When it is written.** Home folds a Mark into its own batch, one at a time (a Mark in flight answers every trigger
//! that falls inside it): on demand, when a reader or a feed asks ([`Home::mark_through`]); at lease extension
//! ([`Home::renew_lease`]); and as a backstop every `mark_backstop` while a follower or feed registration is live and
//! some grant is unaccounted for ([`Home::attach`]). A reader or a feed asks, and registers, through the shard port
//! ([`ShardPort::mark`](crate::ShardPort::mark), [`ShardPort::register`](crate::ShardPort::register)), so
//! both reach home wherever the port does; a registration is a lease that a renewal extends without an append. Never while home is idle, and never at N = 1, where no Home runs.
//!
//! **What it commits to (R79 §3.1).** Every Mark carries the writer epoch of the home that wrote it and the digest of the
//! [`MarkFold`](rtdb_history::mark_fold::MarkFold) of home's log at it, which its frame's `HEADER_CONTROL` commitment
//! carries and every replay of home's log recomputes (`ShardPlacement::compose_mark_fold`, refused
//! `rtdb.shard/fold-mismatch` where it differs). The fold is a function
//! of home's log prefix (CR6), so a Mark is composed only once every global record of home's below it has folded
//! ([`Home::begin_mark`]). A home writes a Mark that opens its tenure before its first grant to an owner other than home
//! once the database is placed, and a resumed home before its first grant ([`Home::open_tenure`]).
//!
//! **Which Mark judges a cut (R79 §3.4, lemma L-V5).** Any durable Mark with `w ≥ v` certifies `v`, the earliest being the
//! tightest: a later Mark may list a lower last grant after a release, a retraction of home's owed entry, a `Void` copy or
//! a succession, and the lemma shows every one of those versions never lands.
//!
//! A Mark is a control frame of home's own stream, which folds nothing and names no state, so a reader never counts it
//! as home's frame when it asks whether home's copy of a transaction landed (`StreamRead::reached`): the Mark that lists
//! home at `v` would otherwise stand in for the copy it waits for. A Mark also settles home's log end after an append of
//! its own whose outcome was lost ([`Home::settle_log_end`]): home is the one appender of its log, so once a later append
//! commits, the lost one has landed or never will.

use std::{collections::{BTreeMap, BTreeSet}, sync::{Arc, Weak, atomic::Ordering}, time::{Duration, Instant}};

use rtdb_format::log_record::{Record, shard::{LastGrant, MarkGrant, ShardId, ShardRecord}};
use rtdb_value::{error::{Anomaly, Result}, coord::Version, timestamp::Timestamp};

use rtdb_writer::sequencer::{GlobalGate, GrantRequest, Seat};
use crate::Registration;
use super::super::xacts::XactLedger;
use super::{Bound, Home, HomeState, PendingGlobal, own::Lease};

/// K: every K-th Mark is full, and the first is.
pub const MARK_FULL_EVERY: u32 = 16;

/// `mark_backstop`'s default: how often a Mark is written while a follower or feed is attached and a grant is
/// unaccounted for. Tunable per home ([`Home::set_mark_backstop`]).
pub const MARK_BACKSTOP: Duration = Duration::from_millis(100);

/// How long a follower's or feed's registration lives without being renewed ([`Attached::touch`]): it expires like a
/// lease, so a node that went away stops costing home appends.
pub const ATTACH_TTL: Duration = Duration::from_secs(2);

/// What a Mark in flight listed, applied once it lands.
struct Composed {
    w: Version,
    /// The vector of last grants it listed.
    listed: BTreeMap<ShardId, Version>,
    /// The transactions whose owed participants it listed.
    xacts: BTreeSet<Version>,
    full: bool,
    /// Whether the Mark leaves home listed as owing a copy (the vector then holds an `owed` entry for home).
    home_owed: bool,
}

/// Home's ledger of the Marks it wrote (SHARD-v2 §3), under home's lock.
#[derive(Default)]
pub(super) struct MarkLedger {
    /// The vector the newest landed Mark listed.
    listed: BTreeMap<ShardId, Version>,
    /// The transactions whose owed participants the newest landed Mark listed.
    listed_xacts: BTreeSet<Version>,
    /// How many Marks followed the newest full one; `None` until a Mark landed, and after one whose outcome was lost:
    /// the next Mark is full.
    since_full: Option<u32>,
    /// The `w` of the newest durable Mark.
    durable_w: Version,
    inflight: Option<Composed>,
    /// Whether the vector the newest landed Mark left stands lists home as owing a copy: home's own stream decides home's
    /// completeness, so the Mark that follows the copy lists home at version 0 and the vector owes nothing (see `compose`).
    home_owed: bool,
    /// The live registrations of followers and feeds, by id, and when each expires.
    attached: BTreeMap<u64, Instant>,
    next_attached: u64,
    /// Whether the backstop task runs.
    backstopping: bool,
    /// The `w` of the newest durable full Mark (SHARD-v2 R60 F2).
    full_w: Option<Version>,
    /// The `w` of the full Mark before the newest, once a newer full Mark landed and its age-bounded flush is not yet posted.
    age_due: Option<Version>,
    /// Whether a Mark this home composed is durable (R79 §3.1): its tenure is open in the fold, so its grants to owners
    /// other than home may follow.
    tenure_marked: bool,
    /// Whether this home resumed over a log that holds frames: it writes its tenure's Mark before its first grant.
    resumed: bool,
}

impl MarkLedger {
    /// Whether a Mark is in flight.
    pub(super) fn in_flight(&self) -> bool { self.inflight.is_some() }

    /// The ledger of a home resumed over a log whose newest Mark has `w`.
    pub(super) fn resumed(w: Version) -> Self { Self { durable_w: w, resumed: true, ..Self::default() } }

    /// Whether a Mark of this home's tenure is due before a grant, `to_owner` where it is to an owner other than home, once
    /// the database is placed (R79 §3.1): before the first grant to an owner other than home, and before a resumed home's
    /// first grant.
    fn tenure_due(&self, to_owner: bool) -> bool { !self.tenure_marked && (to_owner || self.resumed) }

    /// The `w` of the newest durable Mark.
    pub(super) fn durable_w(&self) -> Version { self.durable_w }

    /// The Mark's `last_grant`, for a Mark written at `w` over the vector `vector` and the transactions `xacts` holds
    /// open: full when it is the first, the K-th, or follows a lost one, else the delta of what changed.
    fn compose(&mut self, w: Version, vector: BTreeMap<ShardId, Version>, xacts: &XactLedger) -> LastGrant {
        let full = self.since_full.is_none_or(|since| since + 1 >= MARK_FULL_EVERY);
        let entries = xacts.owed_entries(&self.listed_xacts, full);
        let listing: BTreeSet<Version> = entries.iter().map(|(v, _)| *v).collect();
        let lists_home = entries.iter().any(|(_, grant)| grant.shard == ShardId::HOME);
        let mut grants: Vec<MarkGrant> = entries.into_iter().map(|(_, grant)| grant).collect();
        for (&shard, &version) in &vector {
            if full || self.listed.get(&shard) != Some(&version) {
                grants.push(MarkGrant { shard, version: version.0, owed: None });
            }
        }
        // A shard no grant of which is left, since the Mark before (each was released, and its stream holds no frame),
        // owes nothing: the vector it was listed in would otherwise hold a reader back until the next full Mark. Release
        // is definite (see [`last_grants`]), so the listing falls to version 0, which no reader waits on.
        if !full {
            grants.extend(self.listed.keys().filter(|shard| !vector.contains_key(shard))
                .map(|&shard| MarkGrant { shard, version: 0, owed: None }));
        }
        // Home's own stream decides home's completeness: its frames, its Mark and its copies. A vector that lists home
        // as owing a copy that has landed since would hold a reader that starts at a trimmed root until home writes a
        // frame that is no Mark, so the Mark after the copy retracts the entry: home at version 0 owes nothing. A full
        // Mark replaces the vector and needs no retraction.
        let retract = !full && self.home_owed && !xacts.lists_owed(ShardId::HOME);
        if retract {
            grants.push(MarkGrant { shard: ShardId::HOME, version: 0, owed: None });
        }
        let home_owed = lists_home || (!full && self.home_owed && !retract);
        let mut seen = if full { BTreeSet::new() } else { self.listed_xacts.clone() };
        seen.extend(listing);
        self.inflight = Some(Composed { w, listed: vector, xacts: seen, full, home_owed });
        if full { LastGrant::Full(grants) } else { LastGrant::Delta(grants) }
    }

    /// Records that a Mark with `w` is durable in home's log, whoever composed it: the one in flight, if it is that one,
    /// becomes the vector later deltas are taken against.
    pub(super) fn landed(&mut self, w: Version) {
        self.durable_w = self.durable_w.max(w);
        if self.inflight.as_ref().is_some_and(|inflight| inflight.w == w)
            && let Some(Composed { listed, xacts, full, home_owed, .. }) = self.inflight.take()
        {
            self.tenure_marked = true;
            self.home_owed = home_owed;
            self.listed = listed;
            self.listed_xacts = xacts;
            self.since_full = Some(if full { 0 } else { self.since_full.map_or(0, |since| since + 1) });
            // SHARD-v2 R60 F2: a full Mark landed; the one before it bounds every owner's lag.
            if full {
                self.age_due = self.full_w.or(self.age_due);
                self.full_w = Some(w);
            }
        }
    }

    /// The previous full Mark's `w`, once a newer full Mark landed (SHARD-v2 R60 F2): taken once, by the flush it makes due.
    pub(super) fn take_age_due(&mut self) -> Option<Version> { self.age_due.take() }

    /// Records that the Mark in flight did not land, or its outcome is unknown: the next one is full.
    fn failed(&mut self) {
        self.inflight = None;
        self.since_full = None;
        self.home_owed = false;
    }

    /// Whether a grant is unaccounted for: the vector differs from the one the newest Mark listed, or a transaction's
    /// participants were not listed yet.
    fn unaccounted(&self, vector: &BTreeMap<ShardId, Version>, xacts: &XactLedger) -> bool {
        *vector != self.listed || !xacts.owed_entries(&self.listed_xacts, false).is_empty()
            || (self.home_owed && !xacts.lists_owed(ShardId::HOME))
    }

    /// The registrations still live at `now`.
    fn live(&mut self, now: Instant) -> usize {
        self.attached.retain(|_, expires| *expires > now);
        self.attached.len()
    }
}

/// The last version granted to each shard other than home that is not a hole (SHARD-v2 §3): the last it holds a frame
/// at, or was granted and has neither written nor released. Home's own stream is read in order from its log, so home
/// is listed only where it owes the copy of a transaction.
///
/// **Releases lower a listing, and may.** A later Mark may list a lower last grant than an earlier one once a grant was
/// released, so the vector is not monotone. That is sound because a released version can never land: every way a
/// version leaves `outstanding` without a frame is final for it, and `admit_batch` admits a frame only at a version still
/// in `outstanding` and above its stream's last (V1), so a slow writer's, a zombie's or a re-sent frame at a released
/// version is refused stale whatever the reply it lost.
///   - A refused batch releases its versions at once: nothing of it was appended or ever will be.
///   - A version a writer declares unwritten (`FrameBatch::released`) is released when its batch is admitted, under
///     the shard's current epoch; the writer is the stream's one appender.
///   - A lost append keeps its versions listed (the stream's head moves to them) until the shard's log end is fixed by
///     a takeover or a fence, and only then are they resolved: landed, or holes.
///   - A fence (`Place` bumping the epoch) drops what the old epoch was granted: nothing of it lands after the fence (V9).
/// A reader at `v` may take any durable Mark with `w ≥ v` (R79 §3.4, lemma L-V5): a lowered listing names only versions
/// that never land, and across a failover V9′'s registration round bars an old home's grants.
fn last_grants(state: &HomeState) -> BTreeMap<ShardId, Version> {
    let mut vector: BTreeMap<ShardId, Version> = BTreeMap::new();
    for (&shard, &head) in &state.streams {
        if shard != ShardId::HOME {
            vector.insert(shard, head);
        }
    }
    // V7: a shard whose stream the old home may have granted above what this one reads has a last grant at the old
    // lease's bound, which only its beacon, a frame above it, reaches.
    for (&shard, &floor) in &state.own.unknown_through {
        let held = vector.entry(shard).or_insert(floor);
        *held = (*held).max(floor);
    }
    for (&shard, outstanding) in &state.outstanding {
        if shard == ShardId::HOME {
            continue;
        }
        if let Some(&last) = outstanding.last() {
            let held = vector.entry(shard).or_insert(last);
            *held = (*held).max(last);
        }
    }
    vector
}

/// A follower's or a feed's registration with home (SHARD-v2 §3): while one is live, home writes the backstop Mark.
/// It expires like a lease unless [`Self::touch`]ed, and ends when dropped.
pub struct Attached {
    home: Weak<Home>,
    id: u64,
}

impl Attached {
    /// Extends the registration by [`ATTACH_TTL`].
    pub fn touch(&self) {
        if let Some(home) = self.home.upgrade() {
            let mut state = home.lock();
            if let Some(expires) = state.marks.attached.get_mut(&self.id) {
                *expires = Instant::now() + ATTACH_TTL;
            }
        }
    }
}

impl Drop for Attached {
    fn drop(&mut self) {
        if let Some(home) = self.home.upgrade() {
            home.lock().marks.attached.remove(&self.id);
        }
    }
}

fn mark_in_flight() -> Anomaly {
    Anomaly::from_code(rtdb_writer::errors::MARK_IN_FLIGHT, "A Mark of home's is in flight")
}

fn stopped(message: &str) -> Anomaly {
    Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, message.to_owned())
}

impl Home {
    /// Takes the version of the next Mark and composes it under home's lock, so that `w` and the vector are one
    /// instant of the sequencer: `w` is the highest version granted, and every grant at or below it is accounted for
    /// (SHARD-v2 §3). Its lease is `lease`, or the one home holds. Refused [`MARK_IN_FLIGHT`]
    /// (rtdb_writer::errors::MARK_IN_FLIGHT) while another Mark is in flight.
    fn begin_mark(self: &Arc<Self>, lease: Option<Lease>, cover: Option<Version>) -> Result<Option<PendingGlobal>> {
        let mut guard = self.lock();
        let state = &mut *guard;
        if cover.is_some_and(|target| state.marks.durable_w() >= target) {
            return Ok(None);
        }
        if state.marks.in_flight() {
            return Err(mark_in_flight());
        }
        // R79 §3.1, CR6: the fold is a function of home's log prefix, so every global record of home's below the Mark has
        // folded into the map it is composed over: a Mark waits while one is begun and not landed or released.
        if !state.begun.is_empty() || !state.lost_globals.is_empty() {
            return Err(Anomaly::from_code(rtdb_writer::errors::MARK_IN_FLIGHT, "A global record of home's below the Mark has not folded"));
        }
        let epoch = state.sequencer.home_epoch();
        let seat = Seat { shard: ShardId::HOME, epoch: epoch.0 };
        let ask = [GrantRequest::observed(state.previous.unwrap_or(Timestamp::MIN), false)];
        // A control record takes a version but no time (SHARD-v1 §5), and gates no grant.
        let version = self.take(state, seat, GlobalGate::Owner, &ask, false, &[])?[0].version;
        state.begun.insert(version);
        let w = state.sequencer.last();
        let (lease_v, lease_t, lease_r) = lease.or(state.own.lease).map_or((0, 0, 0), |lease| (lease.through.0, lease.time.0, lease.reservation));
        let vector = last_grants(state);
        let last_grant = state.marks.compose(w, vector, &state.xacts);
        // SHARD-v2 R60 §1 F1: the issued bounds asked raised, each riding a renewal's lease, and every one in a full Mark.
        let issued = state.issued_listing(last_grant.is_full(), lease);
        // R79 §3.1: the Mark commits to the fold of home's log at it, under this home's epoch.
        let fold = match state.meta.shard_placement().compose_mark_fold(w.0, lease_v, lease_t, lease_r, &last_grant, &issued, epoch.0, version.0) {
            Ok(fold) => fold,
            Err(error) => {
                state.marks.failed();
                state.settle_home([version]);
                return Err(error);
            }
        };
        let time_floor = state.times.at(w).map(|time| time.0);
        let record = Record::Shard(ShardRecord::Mark {
            w: w.0, lease_v, lease_t, lease_r, last_grant, issued, home_epoch: epoch.0, fold, time_floor, tenure_from: None,
        });
        drop(guard);
        Ok(Some(PendingGlobal::of(Arc::clone(self), version, record)))
    }

    /// R79 §3.1: writes this home's tenure Mark before a grant, `to_owner` where it is to an owner other than home, where one
    /// is due ([`MarkLedger::tenure_due`]) and the database is placed: the Mark opens the tenure's row, so every grant of the
    /// tenure lies in it (CR4).
    pub(super) async fn open_tenure(&self, to_owner: bool) -> Result<()> {
        let due = {
            let state = self.lock();
            state.marks.tenure_due(to_owner) && state.meta.shard_placement().mark_fold_state().placed_from() > 0
        };
        if !due {
            return if to_owner { self.retain_placement_mark().await } else { Ok(()) };
        }
        let home = self.this.upgrade().ok_or_else(|| stopped("Home stopped while its tenure's Mark was due"))?;
        home.write_mark(None).await.map(|_| ())
    }

    async fn retain_placement_mark(&self) -> Result<()> {
        let first = self.lock().meta.shard_placement().mark_fold_state().first_judge().cloned();
        if let Some(first) = first {
            self.log.publish_first_placement_mark(&first).await?;
        }
        Ok(())
    }

    /// Writes one Mark, waiting while another is in flight, and returns where it landed. `lease` extends the lease it
    /// carries (V7: the lease is durable before any grant above it).
    pub(super) async fn write_mark(self: &Arc<Self>, lease: Option<Lease>) -> Result<Bound> {
        Ok(self.write_mark_covering(lease, None).await?.expect("an unconditional Mark appends"))
    }

    async fn write_mark_covering(self: &Arc<Self>, lease: Option<Lease>, cover: Option<Version>) -> Result<Option<Bound>> {
        let mut committed = self.globals_committed.subscribe();
        loop {
            match self.begin_mark(lease, cover) {
                Ok(None) => {
                    self.retain_placement_mark().await?;
                    return Ok(None);
                }
                Ok(Some(pending)) => {
                    let landed = pending.commit().await;
                    if landed.is_err() {
                        self.lock().marks.failed();
                    }
                    self.globals_committed.send_modify(|count| *count = count.wrapping_add(1));
                    self.age_flush();
                    let landed = landed?;
                    self.retain_placement_mark().await?;
                    return Ok(Some(landed));
                }
                Err(error) if error.code == rtdb_writer::errors::MARK_IN_FLIGHT => {
                    if committed.changed().await.is_err() {
                        return Err(stopped("Home stopped while a Mark waited"));
                    }
                }
                Err(error) => return Err(error),
            }
        }
    }

    /// Waits until a Mark with `w` at or above `through` is durable (SHARD-v2 §3, on demand), writing one if none is
    /// in flight that covers it; the reader or feed that asked then finds every grant at or below `through` accounted
    /// for. `through` above every version granted asks for the Mark that covers the last grant. Returns the `w` of the
    /// newest durable Mark.
    pub async fn mark_through(self: &Arc<Self>, through: Version) -> Result<Version> {
        let target = through.min(self.lock().sequencer.last());
        self.write_mark_covering(None, Some(target)).await?;
        Ok(self.lock().marks.durable_w())
    }

    /// Registers a follower or a feed with home (SHARD-v2 §3): while any registration is live and some grant is
    /// unaccounted for, home writes a backstop Mark every `mark_backstop`. The registration is a lease of [`ATTACH_TTL`]:
    /// `held`, the id of one this caller holds, is renewed by it, which costs a map entry and no append; with `None`, or
    /// an id home does not hold (it expired, or home was reseated), a new registration is taken and its id answered.
    /// This is what [`ShardPort::register`](crate::ShardPort::register) answers in process and over the wire.
    pub(super) fn register_lease(self: &Arc<Self>, held: Option<u64>) -> Registration { self.register_at(held, Instant::now()) }

    /// [`Self::register_lease`] as of `now`: the lease clock is an argument, so a test ticks it without sleeping. Only
    /// liveness reads it (which registrations still cost home a backstop Mark); no safety decision does.
    pub fn register_at(self: &Arc<Self>, held: Option<u64>, now: Instant) -> Registration {
        let id = {
            let mut state = self.lock();
            state.marks.live(now);
            let renewed = held.filter(|id| state.marks.attached.contains_key(id));
            let id = renewed.unwrap_or_else(|| {
                state.marks.next_attached += 1;
                state.marks.next_attached
            });
            state.marks.attached.insert(id, now + ATTACH_TTL);
            id
        };
        self.start_backstop();
        Registration { id, ttl: ATTACH_TTL }
    }

    /// Registers a follower or a feed that runs in home's process: the lease of [`Self::register_lease`], renewed by
    /// [`Attached::touch`] and ended when the handle drops.
    pub fn attach(self: &Arc<Self>) -> Attached {
        let Registration { id, .. } = self.register_lease(None);
        Attached { home: Arc::downgrade(self), id }
    }

    /// Sets `mark_backstop`, how often the backstop Mark is written while a registration is live.
    pub fn set_mark_backstop(&self, period: Duration) {
        self.backstop_micros.store(u64::try_from(period.as_micros()).unwrap_or(u64::MAX).max(1), Ordering::Relaxed);
    }

    fn mark_backstop(&self) -> Duration { Duration::from_micros(self.backstop_micros.load(Ordering::Relaxed)) }

    /// Starts the backstop task unless it runs. Outside a runtime none starts: a registration then costs nothing.
    fn start_backstop(self: &Arc<Self>) {
        let Ok(runtime) = tokio::runtime::Handle::try_current() else { return };
        {
            let mut state = self.lock();
            if std::mem::replace(&mut state.marks.backstopping, true) {
                return;
            }
        }
        let home = Arc::downgrade(self);
        drop(runtime.spawn(async move {
            loop {
                let Some(strong) = home.upgrade() else { return };
                let period = strong.mark_backstop();
                drop(strong);
                tokio::time::sleep(period).await;
                let Some(home) = home.upgrade() else { return };
                let due = {
                    let mut guard = home.lock();
                    let state = &mut *guard;
                    if state.marks.live(Instant::now()) == 0 {
                        state.marks.backstopping = false;
                        return;
                    }
                    let vector = last_grants(state);
                    state.marks.unaccounted(&vector, &state.xacts)
                };
                if due && let Err(error) = home.write_mark(None).await {
                    tracing::debug!(%error, "Home's backstop Mark failed");
                }
            }
        }));
    }

    /// Whether some grant is unaccounted for in the Marks home wrote (the backstop's condition).
    pub fn unaccounted(&self) -> bool {
        let state = self.lock();
        state.marks.unaccounted(&last_grants(&state), &state.xacts)
    }

    /// The `w` of the newest durable Mark, `Version(0)` before the first.
    pub fn marked_through(&self) -> Version { self.lock().marks.durable_w() }

    /// Writes the Mark that settles home's log end after an append of its own whose outcome was lost (SHARD-v1 §6.3
    /// step 6): home is the one appender of its log, so once this append commits, the lost one has landed or never will.
    pub(super) async fn settle_log_end(self: &Arc<Self>) -> Result<Bound> { self.write_mark(None).await }
}
