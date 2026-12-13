//! Home's Mark (SHARD-v2 §3 and R87 §2.10.7) lets a reader prove a shard complete from its log.
//! `last_grant` lists each shard's last non-hole grant. The fold commits to the preceding durable Control Lease.
//!
//! **What it lists.** A delta lists the shards whose last grant changed since the previous Mark, and, for each
//! cross-shard transaction (X1) not listed yet, each predicted participant at the transaction's version `v` with the
//! coordinator named (`MarkGrant::owed`): a participant that is idle otherwise cannot then look complete before its copy
//! of `Xact(v)` lands. Every K-th Mark is full, the first is, and so is the Mark folded into each home root checkpoint
//! (the placement map keeps the vector, [`ShardPlacement::last_grants`]), so a reader that starts at a root never
//! scans back to genesis. A reseated home reads its open transactions from the owed entries of the Marks in its log.
//!
//! **When it is written.** Home folds a Mark into its own batch, one at a time (a Mark in flight answers every trigger
//! that falls inside it): on demand, when a reader or a feed asks ([`Home::mark_through`]); and as a backstop every `mark_backstop` while a follower or feed registration is live and
//! some grant is unaccounted for ([`Home::attach`]). A reader or a feed asks, and registers, through the shard port
//! ([`ShardPort::mark`](crate::ShardPort::mark), [`ShardPort::register`](crate::ShardPort::register)), so
//! both reach home wherever the port does; a registration is a lease that a renewal extends without an append.
//! R96 also uses that registration to refresh the keeper-witnessed floor at the same version while placed Home is idle.
//!
//! **What it commits to (R79 §3.1).** Every Mark carries the writer epoch of the home that wrote it and the digest of the
//! [`MarkFold`](rtdb_history::mark_fold::MarkFold) of home's log at it, which its frame's `HEADER_CONTROL` commitment
//! carries and every replay of home's log recomputes (`ShardPlacement::compose_mark_fold`, refused
//! `rtdb.shard/fold-mismatch` where it differs). The fold is a function
//! of home's log prefix (CR6), so a Mark is composed only once every global record of home's below it has folded
//! (HC2). The first Lease or Mark opens the tenure ([`Home::open_tenure`]).
//!
//! **Which Mark judges a cut (R79 §3.4, lemma L-V5).** Any durable Mark with `w ≥ v` certifies `v`, the earliest being the
//! tightest: a later Mark may list a lower last grant after a release, a retraction of home's owed entry, a `Void` copy or
//! a succession, and the lemma shows every one of those versions never lands.
//!
//! Control has its own stream. A Mark cannot stand in for the home copy it lists as owed.

use crate::HeadPlacement as _;
use crate::write::placement::{grant_bounds, grant_listing};
use std::{collections::{BTreeMap, BTreeSet}, sync::{Arc, Weak, atomic::Ordering}, time::{Duration, Instant}};

use rtdb_format::log_record::shard::ShardId;
use rtdb_shard_proof::record::{LastGrant, MarkGrant, MarkIssued, ShardRecord};
use rtdb_value::{error::{Anomaly, Result}, coord::Version, timestamp::Timestamp};

use crate::Registration;
use super::super::xacts::XactLedger;
use super::{Bound, DbHead, Home, HomeState, control::{Control, MarkPurpose}};

/// K: every K-th Mark is full, and the first is.
pub const MARK_FULL_EVERY: u32 = 16;

/// `mark_backstop`'s default: how often a Mark is written while a follower or feed is attached and a grant is
/// unaccounted for. Tunable per home ([`Home::set_mark_backstop`]).
pub const MARK_BACKSTOP: Duration = Duration::from_millis(100);

/// How often the backstop samples the keeper clock for R96 when there is no grant to account for.
const TIME_FLOOR_INTERVAL: Duration = Duration::from_secs(1);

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
}

impl MarkLedger {
    /// The ledger of a home resumed over a log whose newest Mark has `w`.
    pub(super) fn resumed(w: Version) -> Self { Self { durable_w: w, ..Self::default() } }

    /// The `w` of the newest durable Mark.
    pub(super) fn durable_w(&self) -> Version { self.durable_w }

    /// The Mark's `last_grant`, for a Mark written at `w` over the vector `vector` and the transactions `xacts` holds
    /// open: full when it is the first, the K-th, or follows a lost one, else the delta of what changed.
    fn compose(&mut self, w: Version, vector: BTreeMap<ShardId, Version>, xacts: &XactLedger, force_full: bool) -> LastGrant {
        let full = force_full || self.since_full.is_none_or(|since| since + 1 >= MARK_FULL_EVERY);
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
    pub(super) fn failed(&mut self) {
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

fn stopped(message: &str) -> Anomaly {
    Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, message.to_owned())
}

impl Home {
    /// Opens tenure before the first placed grant, without waiting behind a Mark blocked by CR6.
    pub(super) async fn open_tenure(&self, to_owner: bool) -> Result<()> {
        let due = {
            let state = self.lock();
            state.meta.shard_placement().mark_fold_state().placed_from() > 0
                && state.control_tenure_from(&state.meta).is_some()
        };
        if due {
            let home = self.this.upgrade().ok_or_else(|| stopped("Home stopped while its tenure was due"))?;
            home.ensure_lease().await?;
        }
        if to_owner || due {
            self.retain_placement_mark().await?;
        }
        Ok(())
    }

    async fn retain_placement_mark(&self) -> Result<()> {
        let first = self.lock().meta.shard_placement().mark_fold_state().first_judge().cloned();
        if let Some(first) = first {
            self.log.publish_first_placement_mark(&first).await?;
        }
        Ok(())
    }

    pub(super) async fn write_mark(self: &Arc<Self>) -> Result<Bound> {
        self.write_unconditional_mark(MarkPurpose::Refresh).await
    }

    pub(crate) async fn publish_owner_counter_advance(self: &Arc<Self>, receipt: &rtdb_tx::transact::Receipt) -> Result<()> {
        if matches!(receipt.adapter, Some(rtdb_typed::submit::Evidence::Applied { .. })) {
            self.write_mark().await.map_err(|error| {
                Anomaly::from_code(
                    rtdb_value::error::Kind::Interrupted(rtdb_value::error::InterruptedKind::CompletionUnknown).code(),
                    format!("The counter commit landed before its feed advance was witnessed: {error}"),
                )
            })?;
        }
        Ok(())
    }

    pub(crate) async fn witness_owner_counters(self: &Arc<Self>) -> Result<()> {
        self.request_mark(MarkPurpose::TimeFloor).await?;
        Ok(())
    }

    /// Writes a full covering Mark after the placed runtime has stopped its owner lanes and merged them into Home.
    pub(crate) async fn write_park_mark(self: &Arc<Self>) -> Result<Bound> {
        self.request_mark(MarkPurpose::Park).await?
            .ok_or_else(|| stopped("Home's park Mark had no frame"))
    }

    /// Once the owners have merged, let Home's running lane settle the work a park Mark needs.
    pub(crate) async fn await_park_settled(&self, patience: Duration) -> Result<()> {
        let blocking = || {
            let state = self.lock();
            if state.park_grants_settled(state.sequencer.last()) {
                return None;
            }
            state.xacts.waiting_on().first().map(|(shard, _)| *shard)
                .or_else(|| state.outstanding.iter().find(|(_, versions)| !versions.is_empty()).map(|(&shard, _)| shard))
                .or(Some(ShardId::HOME))
        };
        let mut changed = self.globals_committed.subscribe();
        let wait = async {
            while blocking().is_some() {
                if changed.changed().await.is_err() {
                    return Err(stopped("Home stopped while settling its park"));
                }
            }
            Ok(())
        };
        match tokio::time::timeout(patience, wait).await {
            Ok(settled) => settled,
            Err(_) => match blocking() {
                None => Ok(()),
                Some(shard) => Err(Anomaly::from_code(crate::errors::OWNER_UNREACHABLE,
                    "An owner did not settle the work Home's park Mark needs within the detection interval")
                    .with_context("shard", shard.0.into())),
            },
        }
    }

    async fn write_unconditional_mark(self: &Arc<Self>, purpose: MarkPurpose) -> Result<Bound> {
        let landed = self.request_mark(purpose).await?
            .ok_or_else(|| stopped("Home's unconditional Mark had no frame"))?;
        self.retain_placement_mark().await?;
        Ok(landed)
    }

    /// Waits until a Mark covering `through` is durable, clamped to the last granted version.
    pub async fn mark_through(self: &Arc<Self>, through: Version) -> Result<Version> {
        let target = through.min(self.lock().sequencer.last());
        if self.marked_through() < target {
            self.request_mark(MarkPurpose::Cover(target)).await?;
        }
        self.retain_placement_mark().await?;
        Ok(self.lock().marks.durable_w())
    }

    /// R87 X.36: waits until a durable Mark certifies `through`, clamped to the last granted version. A Mark composed while a
    /// holder's terminal is outstanding certifies below that terminal's slot ([`HomeState::mark_cut`]), so this asks again as
    /// terminals land, release or are condemned; each is bounded by X8 and the fence, so the wait is too. A caller that must answer
    /// a cut no prior acknowledgement lies above (R49) waits here; a reader that can refuse `SHARD_INCOMPLETE` asks
    /// [`Self::mark_through`] instead.
    pub(crate) async fn mark_reaching(self: &Arc<Self>, through: Version) -> Result<Version> {
        let mut changed = self.globals_committed.subscribe();
        loop {
            drop(changed.borrow_and_update());
            let marked = self.mark_through(through).await?;
            if marked >= through.min(self.lock().sequencer.last()) {
                return Ok(marked);
            }
            if let Ok(Err(_)) = tokio::time::timeout(self.mark_backstop(), changed.changed()).await {
                return Err(stopped("Home stopped while a Mark waited on a holder's terminal"));
            }
        }
    }

    async fn request_mark(self: &Arc<Self>, purpose: MarkPurpose) -> Result<Option<Bound>> {
        // Witness before joining the control queue, so a clock round cannot hold up an independent Lease.
        let (witnessed, _) = self.log.commit_window(Timestamp::MAX).await?;
        self.append_control(Control::Mark { purpose, witnessed }).await
    }

    /// Registers a follower or a feed with home (SHARD-v2 §3 and R96) for the grant and time-floor backstop.
    /// The registration is a lease of [`ATTACH_TTL`]:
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
            let mut next_time_floor = tokio::time::Instant::now() + TIME_FLOOR_INTERVAL;
            loop {
                let Some(strong) = home.upgrade() else { return };
                let period = strong.mark_backstop();
                drop(strong);
                tokio::time::sleep(period.min(next_time_floor.saturating_duration_since(tokio::time::Instant::now()))).await;
                let Some(home) = home.upgrade() else { return };
                let time_floor_due = tokio::time::Instant::now() >= next_time_floor;
                let (unaccounted, placed) = {
                    let mut guard = home.lock();
                    let state = &mut *guard;
                    if state.marks.live(Instant::now()) == 0 {
                        state.marks.backstopping = false;
                        return;
                    }
                    let vector = last_grants(state);
                    (state.marks.unaccounted(&vector, &state.xacts), state.meta.shard_placement().mark_fold_state().placed_from() > 0)
                };
                let written = if unaccounted {
                    home.write_mark().await.map(|_| ())
                } else if placed && time_floor_due {
                    home.request_mark(MarkPurpose::TimeFloor).await.map(|_| ())
                } else {
                    Ok(())
                };
                if let Err(error) = written {
                    tracing::debug!(%error, "Home's backstop Mark failed");
                }
                if time_floor_due {
                    next_time_floor = tokio::time::Instant::now() + TIME_FLOOR_INTERVAL;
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

}

impl HomeState {
    pub(super) fn park_grants_settled(&self, top: Version) -> bool {
        self.outstanding.values().all(BTreeSet::is_empty)
            && !self.xacts.undecided_through(top)
            && self.xacts.owed_entries(&BTreeSet::new(), true).is_empty()
            && Home::complete_in(self, ShardId::HOME, top)
    }

    /// R87 X.36, X.36.1: the cut a Mark stamped at the Control position `top` certifies. It lies below every holder's unfilled
    /// reserved terminal slot ([`XactLedger::certifiable_through`]), live or fenced, so no certificate at or above a holder's
    /// missing terminal is ever judged complete. It never falls below the newest durable Mark's cut: that Mark was composed
    /// under the same cap when every slot still unfilled had not yet been granted, so the cut stays monotone for readers and
    /// clients that keep the highest cut they verified.
    pub(super) fn mark_cut(&self, top: Version) -> Version {
        let capped = self.xacts.certifiable_through().map_or(top, |cap| cap.min(top));
        capped.max(self.marks.durable_w().min(top))
    }

    pub(super) fn compose_mark(&mut self, prefix: &DbHead, top: Version, witnessed: Timestamp, force_full: bool) -> Result<ShardRecord> {
        let epoch = self.sequencer.home_epoch().0;
        let tenure_from = self.control_tenure_from(prefix).map(|version| version.0);
        // X.36.1: the frame stays at its Control position `top`; its record and fold carry the certified cut `w ≤ top`.
        let w = self.mark_cut(top);
        let vector = last_grants(self);
        let last_grant = self.marks.compose(w, vector, &self.xacts, force_full);
        let fold = prefix.shard_placement().compose_control_mark_fold(w.0, grant_listing(&last_grant, &grant_bounds(&last_grant)), epoch, tenure_from)?;
        // The Control slot holds the sequencer lock from capturing w through reserving this time floor. A Mark that certifies
        // below its position knows no line time at its cut, since versions above the cut may share it: it carries none and
        // reserves none.
        let time = if w == top {
            let time = self.times.at(w).into_iter().chain(self.previous)
                .chain((witnessed != Timestamp::MIN).then_some(witnessed)).max();
            self.previous = time;
            time
        } else {
            None
        };
        let time_floor = time.map(|time| time.0);
        let issued = if last_grant.is_full() {
            prefix.shard_placement().issued_bounds().map(|(shard, version)| MarkIssued { shard, version }).collect()
        } else {
            Vec::new()
        };
        Ok(ShardRecord::Mark {
            w: w.0, lease_v: 0, lease_t: 0, lease_r: 0, last_grant, issued, home_epoch: epoch,
            fold, time_floor, tenure_from,
        })
    }
}
