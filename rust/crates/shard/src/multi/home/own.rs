//! Home's side of stage 2 (SHARD-v1 §0, §9 "Moving a shard to stage 2", V7, §6.8): the shards whose streams live in
//! their own Logkeeper databases.
//!
//! Such a shard's writer appends its frames to its own log through its port ([`crate::OwnLogPort`]); home never
//! sees them in its log. Home stays the sequencer and the authority of completeness: the port asks home to admit each
//! batch before it appends ([`Home::admit_own`]), which checks the epochs (V9), the grants and the stream order (V1) as
//! home checks its own appends in stage 1, and reports what landed ([`Home::landed_own`]).
//!
//! **The version lease (V7).** A version or a time home grants such a shard is in no log home reads back, so a home
//! that takes over could not resume above it. Home therefore grants such a shard only below the newest
//! lease (`lease_v`, `lease_t`) of the newest `Mark` durable in its own log (SHARD-v2 §3), renews the lease ahead of need, a window of
//! [`LEASE_VERSIONS`] versions and [`LEASE_MICROS`] of time at a time, and a grant that would pass it waits for the
//! renewal ([`SHARD_LEASE_DUE`]). A grant to home or to a shard whose stream is in home's log needs no lease: home's
//! resume reads those versions and times back from its log. A new home resumes above both bounds of the newest lease
//! its log holds ([`Home::resuming`]): every version and time the old home granted is below them, so none is granted
//! twice and `t` never goes backwards. It writes a Mark of its own, carrying a lease, before its first such grant, and owes each such
//! shard one **beacon**: a marker frame at a fresh version above the old lease, which the shard's writer appends to its
//! own log. Once it lands, the stream holds a frame above every version of the old lease, so each one the stream does
//! not hold is a hole (V5) — the lease's void — and until then home does not take that shard as complete through any
//! version of the old lease. A shard that never appends its beacon is failed over (V9), which fixes its log's end.
//!
//! **Frames home owes (SHARD-v2 §4 X1, X4).** In stage 1 home appends a cross-shard participant's copy on the
//! participant's behalf. In stage 2 the participant's log is its own, which only its writer appends: home builds the
//! same copies at the same versions, in the same order, and delivers them to the participant's port instead (its
//! grant channel), which appends them before anything else and reports them landed. Home delivers the hold of a
//! transaction the same way: the port acknowledges it ([`Home::ack_holds`]) before home grants the participant
//! anything above `v`. A participant's grant that would wait on what it owes returns to its port instead, which
//! delivers it and asks again ([`Home::grant_for`]).

use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use rtdb_value::coord::Lsn;
use rtdb_fold_persisted::catalog::ShardRoot;
use rtdb_format::log_record::{Record, shard::{ShardId, ShardRecord}};
use rtdb_value::{error::{Anomaly, Result}, coord::Version, timestamp::Timestamp};

use crate::owner::home::log::HomeLog;
use crate::{CommittedFrame, FrameBatch};
use super::{Home, HomeState, control::Control};

/// The code of home's answer to a grant that would pass the version lease (V7) while its renewal is in flight; home's
/// own grant loops wait on it, and no shard writer sees it.
pub const SHARD_LEASE_DUE: &str = "rtdb.shard/lease-due";

/// How many versions one lease renewal leases ahead.
pub const LEASE_VERSIONS: u64 = 1 << 16;

/// How far one lease renewal leases system time ahead, in microseconds.
pub const LEASE_MICROS: i64 = 2_000_000;

/// How many reservation sequences one lease renewal leases ahead (SHARD-v2 R40).
pub const LEASE_RESERVATIONS: u64 = 1 << 12;

/// The lease home holds: no version above `through` and no time above `time` goes to a shard writing its own log.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Lease {
    pub(super) through: Version,
    pub(super) time: Timestamp,
    /// No reservation sequence above it is issued (SHARD-v2 R40).
    pub(super) reservation: u64,
}

/// Home's state for the shards that write their own logs, under home's lock.
#[derive(Default)]
pub(super) struct OwnStreams {
    /// The newest lease durable in home's log under this home's epoch; `None` until the first lands, so a new home
    /// grants such a shard nothing before it wrote a lease of its own.
    pub(super) lease: Option<Lease>,
    /// Largest recent round cost in granted versions and witnessed microseconds, used only to trigger renewal.
    pub(super) control_cost: Option<(u64, i64)>,
    /// Whether a renewal is in flight.
    pub(super) renewing: bool,
    /// The version ceiling this home raised on its database's head, or read there at its raise (R60 RV2, RV3): no lease
    /// above it is written. `None` until home's first renewal reads and raises it, so a home resumed under V9′ grants
    /// nothing above the ceiling its predecessor left until it has raised it over its own lease.
    pub(super) ceiling: Option<Version>,
    /// The highest version and time a grant asked beyond the lease, which the next renewal covers.
    pub(super) wanted: Option<(Version, Timestamp)>,
    /// The frames home owes each such shard, in version order, which its writer appends to its own log.
    pub(super) mail: BTreeMap<ShardId, Vec<FrameBatch>>,
    /// For each such shard after home took over, the old lease's version bound: home does not take the shard as
    /// complete through a version at or below it until the shard's stream holds a frame above it.
    pub(super) unknown_through: BTreeMap<ShardId, Version>,
    /// The read side of each such shard's own log, which home reads a coordinator's installed end from (§6.6).
    pub(super) readers: BTreeMap<ShardId, Arc<dyn HomeLog>>,
    /// For each such shard, the versions of appends to its own log whose outcome was lost and is not yet resolved: until
    /// a takeover of its database or a fence of its epoch fixes its log's end, each may still land, so home takes the
    /// shard as complete through none of them (V5, V9).
    pub(super) lost: BTreeMap<ShardId, BTreeSet<Version>>,
    /// The batches home owed such a shard whose append was lost, in order: once the log's end is fixed, each frame the
    /// log holds landed, and each it does not hold is owed again.
    pub(super) lost_mail: BTreeMap<ShardId, Vec<FrameBatch>>,
    /// The newest root each shard seated on another node published to home ([`Home::publish_shard_root`], SHARD-v2 R4): the
    /// root of roots lists it at home's next publish, as it lists the root of a shard that runs in home's process.
    pub(super) published: BTreeMap<ShardId, ShardRoot>,
    /// What home's newest root of roots lists of each such shard, as `(frontier, through)`: a published root at or below it
    /// is durable in the root of roots ([`Home::roots_listed`]).
    pub(super) listed: BTreeMap<ShardId, (Version, Lsn)>,
}

impl OwnStreams {
    /// Whether home owes `shard` a frame its own writer appends.
    pub(super) fn owes(&self, shard: ShardId) -> bool { self.mail.get(&shard).is_some_and(|mail| !mail.is_empty()) }

    /// Whether an append to `shard`'s own log at or below `v` was lost and is not yet resolved: it may still land.
    pub(super) fn lost_through(&self, shard: ShardId, v: Version) -> bool {
        self.lost.get(&shard).is_some_and(|lost| lost.range(..=v).next().is_some())
    }

    /// Raises the lease to the one a `Lease` durable in home's log names.
    pub(super) fn leased(&mut self, through: Version, time: Timestamp, reservation: u64) {
        self.lease = Some(match self.lease {
            Some(lease) => Lease { through: lease.through.max(through), time: lease.time.max(time), reservation: lease.reservation.max(reservation) },
            None => Lease { through, time, reservation },
        });
        if self.wanted.is_some_and(|(version, at)| version <= through && at <= time) {
            self.wanted = None;
        }
    }
}

/// Whether `error` is home's [`SHARD_LEASE_DUE`].
pub(super) fn is_lease_due(error: &Anomaly) -> bool { error.code == crate::errors::SHARD_LEASE_DUE }

pub(super) fn lease_due() -> Anomaly {
    Anomaly::from_code(crate::errors::SHARD_LEASE_DUE, "The grant waits for home to renew its version lease")
}

/// The next lease: a window above the highest of the current lease, every version taken and every version or time a
/// grant asked beyond it. The Control Lease is durable before any grant exceeds the preceding lease (R87 V7).
pub(super) fn next_lease(state: &HomeState) -> Lease {
    let (lease_through, lease_time) = state.own.lease.map_or((Version(0), Timestamp::MIN), |lease| (lease.through, lease.time));
    // SHARD-v2 R40: the reservation sequence is leased with the versions, above every sequence issued.
    let reservation = state.own.lease.map_or(0, |lease| lease.reservation).max(state.reservations.sequence()).saturating_add(LEASE_RESERVATIONS);
    let (wanted_version, wanted_time) = state.own.wanted.unwrap_or((Version(0), Timestamp::MIN));
    let through = lease_through.max(wanted_version).max(state.sequencer.last()).0.saturating_add(LEASE_VERSIONS);
    let from = lease_time.max(wanted_time).max(state.previous.unwrap_or(Timestamp::MIN)).0.max(0);
    Lease { through: Version(through), time: Timestamp(from.saturating_add(LEASE_MICROS)), reservation }
}

impl Home {
    /// Records `root`, the newest root of `shard`'s own catalog that its writer, seated on another node, flushed (SHARD-v2 R4):
    /// home's next root of roots lists it, as it lists the root of a shard that runs in home's process, so followers,
    /// completeness and collection evidence see it. Accepted only from the shard's writer at the epoch the placement map
    /// holds for it now, under a seat the `Place` recorded: any other epoch is refused `stale` (V9), as a grant of an old
    /// epoch is. Keyed by the root and monotone: a root no newer than the one held changes nothing, so a repeat after a lost
    /// reply is the same answer. Answers whether home's root of roots lists a root at least as new already ([`Home::roots_listed`]);
    /// the caller asks again until it does when it needs the root durable there.
    pub async fn publish_shard_root(&self, shard: ShardId, epoch: u64, root: ShardRoot) -> Result<bool> {
        if shard == ShardId::HOME || root.shard != shard || root.places.is_empty() {
            return Err(Anomaly::from_code(crate::errors::TOPOLOGY_INVALID, "A published root is a root of a shard other than home that owns a place"));
        }
        self.require_seat(shard, epoch)?;
        let first_open = self.root_open_fold(shard, Some(logkeeper_contract::Lsn(root.through.0))).await?;
        crate::catalog_flush::check_root_frontier(root.frontier, first_open)?;
        let mut state = self.lock();
        let placement = state.meta.shard_placement();
        if placement.epoch(shard) != Some(epoch) || placement.seat_of(shard).is_none() {
            return Err(crate::stale("Home's placement no longer seats the shard's writer under this epoch"));
        }
        if placement.flushed_places().any(|(_, _, givers)| givers.iter().any(|giver| giver.shard == shard && giver.root != root.root)) {
            return Err(Anomaly::from_code(crate::errors::PLACE_DRAINING, "The closing Place still references the listed giver root"));
        }
        let first_open = state.xacts.first_open_fold(shard, placement.mark_fold_state().undone());
        crate::catalog_flush::check_root_frontier(root.frontier, first_open)?;
        let key = (root.frontier, root.through);
        let newer = state.own.published.get(&shard).is_none_or(|held| (held.frontier, held.through) < key);
        let listed = state.own.listed.get(&shard).is_some_and(|listed| *listed >= key);
        if newer {
            state.own.published.insert(shard, root);
            if !listed {
                self.roots_due.notify_one();
            }
        }
        Ok(listed)
    }

    /// The roots shards seated on other nodes published, newest of each, which the next root of roots lists.
    pub fn published_roots(&self) -> Vec<ShardRoot> { self.lock().own.published.values().cloned().collect() }

    /// Whether a published root is newer than what home's root of roots lists of its shard: a publish is due.
    pub fn roots_unlisted(&self) -> bool {
        let state = self.lock();
        state.own.published.iter().any(|(shard, root)| state.own.listed.get(shard).is_none_or(|listed| *listed < (root.frontier, root.through)))
    }

    /// Records that home's root of roots, durable now, lists `roots`: a published root at or below one of them is listed, and a
    /// flush home owes an owner is settled once its listed root covers the due ([`Home::flush_owed`], SHARD-v2 R60 S3).
    pub fn roots_listed(&self, roots: &[ShardRoot]) {
        {
            let mut state = self.lock();
            for root in roots {
                let key = (root.frontier, root.through);
                let entry = state.own.listed.entry(root.shard).or_insert(key);
                *entry = (*entry).max(key);
            }
        }
        self.flush_mail.rooted();
    }

    /// Forgets `shard`'s published root: its root left the root of roots with the shard (a merge).
    pub fn forget_published_root(&self, shard: ShardId) {
        let mut state = self.lock();
        state.own.published.remove(&shard);
        state.own.listed.remove(&shard);
    }

    /// What wakes the sharded runtime's flush pipeline when a published root is due to be listed.
    pub(crate) fn roots_due(&self) -> Arc<tokio::sync::Notify> { Arc::clone(&self.roots_due) }

    /// V7: checks `grants`, computed for a shard writing its own log and not yet taken, against the lease. Within it,
    /// renewal starts with room for two Control appends and a reseal. Past the lease, or before the first, the grant is
    /// refused [`SHARD_LEASE_DUE`] and a renewal covering it starts.
    pub(super) fn check_lease(&self, state: &mut HomeState, grants: &[rtdb_writer::sequencer::Grant]) -> Result<()> {
        let Some(last) = grants.iter().map(|grant| grant.last()).max() else { return Ok(()) };
        let time = grants.iter().filter_map(|grant| grant.time.ok()).max()
            .unwrap_or(Timestamp::MIN);
        self.check_lease_through(state, last, time)
    }

    pub(super) fn check_lease_through(&self, state: &mut HomeState, last: Version, time: Timestamp) -> Result<()> {
        // R60 RV3: no grant above the version ceiling, whatever lease home holds.
        let ceiled = state.own.ceiling.is_some_and(|ceiling| last <= ceiling);
        match state.own.lease {
            Some(lease) if last <= lease.through && time <= lease.time && ceiled => {
                let versions_left = lease.through.0 - last.0;
                let time_left = lease.time.0.saturating_sub(time.0);
                let (round_versions, round_time) = state.own.control_cost.unwrap_or((LEASE_VERSIONS / 6, LEASE_MICROS / 6));
                // The in-flight group, the renewal itself, and a reseal can each cost one round.
                let margin_versions = round_versions.max(1).saturating_mul(3);
                let margin_time = round_time.max(1).saturating_mul(3);
                if versions_left <= margin_versions || time_left <= margin_time {
                    self.start_renewal(state);
                }
                Ok(())
            }
            _ => {
                let (version, at) = state.own.wanted.unwrap_or((last, time));
                state.own.wanted = Some((version.max(last), at.max(time)));
                self.start_renewal(state);
                Err(lease_due())
            }
        }
    }

    /// Starts a lease renewal unless one is in flight. Outside a runtime none starts, and the grant waits for one that
    /// a later grant starts.
    pub(super) fn start_renewal(&self, state: &mut HomeState) {
        if state.own.renewing {
            return;
        }
        if let (Some(home), Ok(runtime)) = (self.this.upgrade(), tokio::runtime::Handle::try_current()) {
            state.own.renewing = true;
            drop(runtime.spawn(home.renew_lease()));
        }
    }

    /// Makes the version ceiling durable before the fold-free Control Lease (V7, R87 §2.10.7).
    /// A failed renewal keeps the old bound. A grant that still needs a lease wakes and recomposes the renewal.
    pub(super) async fn renew_lease(self: Arc<Self>) {
        let renewed = loop {
            let lease = next_lease(&self.lock());
            if let Err(error) = self.cover_lease(lease.through).await {
                break Err(error);
            }
            match self.append_control(Control::Lease(lease)).await {
                Err(error) if error.code == rtdb_log::errors::LOG_UNKNOWN => continue,
                result => break result.map(drop),
            }
        };
        if let Err(error) = renewed {
            tracing::warn!(%error, "Home could not renew its version lease");
        }
        self.lock().own.renewing = false;
        self.globals_committed.send_modify(|count| *count = count.wrapping_add(1));
    }

    /// Raises the version ceiling on home's database head over `through` before a lease through it is written (R60 RV2):
    /// to the next multiple of [`rtdb_log::version_ceiling::VERSION_CEILING_STRIDE`], so steady state costs one head CAS
    /// per stride. A ceiling home knows covers `through` already needs no write. A home that knows none, as one resumed
    /// under V9′ does (RV3), reads it in the raise, which answers the ceiling in force when it covers `through` already.
    /// A failure leaves the lease where it was, and the renewal is retried as a failed Lease is.
    pub(super) async fn cover_lease(&self, through: Version) -> Result<()> {
        if self.lock().own.ceiling.is_some_and(|ceiling| ceiling >= through) {
            return Ok(());
        }
        let ceiling = self.log.raise_version_ceiling(rtdb_log::version_ceiling::stride_over(through)).await?;
        if ceiling < through {
            return Err(Anomaly::from_code(crate::errors::VERSION_CEILING_SHORT, format!(
                "Home's log raised the version ceiling to {}, below the lease through {}", ceiling.0, through.0,
            )));
        }
        let mut state = self.lock();
        state.own.ceiling = Some(state.own.ceiling.map_or(ceiling, |known| known.max(ceiling)));
        Ok(())
    }

    /// The version ceiling home knows durable on its database's head (R60 RV2): `None` before its first lease.
    pub fn version_ceiling(&self) -> Option<Version> { self.lock().own.ceiling }

    /// The lease home holds: `(through_v, through_t)`, `None` before its first.
    pub fn version_lease(&self) -> Option<(Version, Timestamp)> {
        self.lock().own.lease.map(|lease| (lease.through, lease.time))
    }

    /// Appends a lease now unless home holds one, and waits until home holds one (V7). A database moving its first
    /// shard to stage 2 takes one before that shard's first grant, which would otherwise wait for it.
    pub async fn ensure_lease(self: &Arc<Self>) -> Result<(Version, Timestamp)> {
        if self.placement().is_absent() {
            return Err(Anomaly::from_code(crate::errors::TOPOLOGY_INVALID, "Home's first Control Lease follows Prepare"));
        }
        let mut committed = self.globals_committed.subscribe();
        loop {
            {
                let mut state = self.lock();
                if let Some(lease) = state.own.lease {
                    return Ok((lease.through, lease.time));
                }
                self.start_renewal(&mut state);
            }
            if committed.changed().await.is_err() {
                return Err(Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, "Home stopped while it renewed its version lease"));
            }
        }
    }

    /// Registers `log`, the read side of `shard`'s own database's log: home reads the installed end of a coordinator
    /// of that shard from it (§6.6), and its stream's frames after a failover.
    ///
    /// A shard attached after a restart may hold an `Adopted` home never recorded (SHARD-v2 R63): home repairs that in the
    /// background ([`Self::reconcile_adoptions`]), so the evidence the placement map holds catches up with the streams.
    pub fn read_own_log(self: &Arc<Self>, shard: ShardId, log: Arc<dyn HomeLog>) {
        self.lock().own.readers.insert(shard, log);
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            let home = Arc::clone(self);
            drop(runtime.spawn(async move {
                if let Err(error) = home.reconcile_adoptions().await {
                    tracing::warn!(%error, "Home could not reconcile the adoptions its receivers hold");
                }
            }));
        }
    }

    /// The log `shard`'s stream lives in: its own database's, once registered, or home's.
    pub(super) fn stream_log(&self, shard: ShardId) -> Arc<dyn HomeLog> {
        self.lock().own.readers.get(&shard).cloned().unwrap_or_else(|| Arc::clone(&self.log))
    }

    /// Owes every shard writing its own log one beacon (V7): a bare `Beacon` frame at a fresh version, taken under a lease
    /// of this home's, which the shard's writer appends to its own log. A new home does this once, after it resumed,
    /// and first decides the transactions its log leaves open ([`Home::resolve_resumed`]).
    pub async fn beacon(self: &Arc<Self>) -> Result<()> {
        if self.placement().is_absent() { return Ok(()); }
        self.resolve_resumed().await?;
        self.ensure_lease().await?;
        // SHARD-v2 §7 condition 4, A21: a gating global the old home began and the installed end does not hold keeps its
        // gate shut until home reads its stream back.
        Arc::clone(self).recover_lost().await;
        let mut state = self.lock();
        let placement = state.meta.shard_placement();
        let shards: Vec<ShardId> = placement.own_streams().filter_map(|(shard, _)| {
            placement.epoch(shard).filter(|epoch| !placement.has_fence_intent(shard, *epoch)).map(|_| shard)
        }).collect();
        for shard in shards {
            self.owe_beacon(&mut state, shard)?;
        }
        drop(state);
        self.pushed.send_modify(|count| *count = count.wrapping_add(1));
        Ok(())
    }

    /// Owes `shard` one beacon at a fresh version, under its current epoch and this home's epoch: what a successor of a
    /// shard that never appended its beacon is owed again ([`Home::successor_registered`]).
    pub(super) fn owe_beacon(&self, state: &mut HomeState, shard: ShardId) -> Result<()> {
        let home_epoch = state.sequencer.home_epoch();
        let Some(epoch) = state.meta.shard_placement().epoch(shard) else { return Ok(()) };
        let seat = super::Seat { shard, epoch };
        let ask = [super::GrantRequest::observed(state.previous.unwrap_or(Timestamp::MIN), false)];
        let version = self.take(state, seat, super::GlobalGate::Owner, &ask, false, &[])?[0].version;
        state.own.mail.entry(shard).or_default().push(FrameBatch {
            terms: Default::default(), shard, epoch, home_epoch,
            frames: vec![super::ShardFrame::record(version, Record::Beacon)], released: Vec::new(),
        });
        Ok(())
    }

    /// An actual owner frame lets an idle owner publish an exact root above the checked marker.
    pub(crate) async fn cutover_root_beacon(self: &Arc<Self>, shard: ShardId, marker: Version) -> Result<Version> {
        self.ensure_lease().await?;
        let version = {
            let mut state = self.lock();
            if let Some(head) = state.streams.get(&shard).copied().filter(|head| *head >= marker) {
                return Ok(head);
            }
            self.owe_beacon(&mut state, shard)?;
            state.sequencer.last()
        };
        self.pushed.send_modify(|count| *count = count.wrapping_add(1));
        Ok(version)
    }

    /// Records, at the wake of a database whose `shard` writes its own log, that the stream holds its frames through
    /// `last`, as the shard's replay of its own log found them (SHARD-v1 §8, V5): home's resume reads only its own log,
    /// so it learns the stream's head here. Its next frame lies above it (V1), and the stream is complete through it.
    pub(crate) fn resumed_own(&self, shard: ShardId, last: Version) {
        if last == Version(0) {
            return;
        }
        let mut state = self.lock();
        let head = state.streams.entry(shard).or_insert(last);
        *head = (*head).max(last);
    }

    /// Whether home owes `shard` a frame its own writer appends, or a hold it acknowledges: its lane folds what home
    /// owes it while idle.
    pub fn owes(&self, shard: ShardId) -> bool { Self::owes_frames(&self.lock(), shard) }

    /// The frames home owes `shard`, taken: its port appends each to the shard's own log, in order, and reports it
    /// landed ([`Home::landed_own`]) or refused ([`Home::refused_own`]).
    pub(crate) fn take_mail(&self, shard: ShardId) -> Vec<FrameBatch> {
        self.lock().own.mail.remove(&shard).unwrap_or_default()
    }

    /// Owes `shard` `batches` again, ahead of anything owed since: a port whose seat was fenced appended none of them,
    /// and the shard's next port appends them in order.
    pub(crate) fn remail(&self, shard: ShardId, batches: Vec<FrameBatch>) {
        let mut state = self.lock();
        let mail = state.own.mail.entry(shard).or_default();
        let later = std::mem::replace(mail, batches);
        mail.extend(later);
        drop(state);
        self.pushed.send_modify(|count| *count = count.wrapping_add(1));
    }

    /// Checks `batch` before `shard`'s writer appends it to its own log (V9, V1; §6.3 step 5 for a coordinator's
    /// `Xact`), as home checks a batch it appends itself: the epochs are current, every frame holds a version the
    /// shard was granted and has not written, above the last one its stream holds. `on_behalf` is a frame home owes
    /// the shard, which no writer may submit itself. A refusal is definite: the port releases the batch's versions
    /// ([`Home::refused_own`]). While home is *Restoring* (SHARD-v2 R60), a client's frame above the held cut is refused
    /// [`RESTORING`](crate::errors::RESTORING).
    pub(crate) async fn admit_own(&self, batch: &FrameBatch, on_behalf: bool) -> Result<()> {
        // SHARD-v2 R60 L1, A1: the acknowledgement hold of a restore or a declared loss holds a client's batch above the cut before
        // its append until the cut is fixed, then answers it: admitted at or below the cut, otherwise refused, which is the
        // definite not-applied answer its client gets.
        self.await_acknowledgement_hold(batch, on_behalf).await?;
        let state = self.lock();
        Self::admit_batch(&state, &state.meta, batch)?;
        if !on_behalf {
            for frame in &batch.frames {
                state.check_not_naming_declared(&frame.record)?;
            }
        }
        if !on_behalf {
            for frame in &batch.frames {
                state.xacts.admit(batch.shard, batch.epoch, frame.version, &frame.record)?;
            }
        }
        Ok(())
    }

    /// Records that `frames` landed on `shard`'s own log (V5), and that the versions `released` will never be
    /// written: as a group home appended, each frame passes every lower version the shard holds, and a cross-shard
    /// record moves its slot. `on_behalf` frames are ones home owed the shard. Wakes every waiter, and owes whatever
    /// the landing made due.
    pub(crate) fn landed_own(self: &Arc<Self>, shard: ShardId, frames: &[CommittedFrame], released: &[Version]) {
        let lead = {
            let mut state = self.lock();
            if let Some(outstanding) = state.outstanding.get_mut(&shard) {
                for version in released {
                    outstanding.remove(version);
                }
            }
            for frame in frames {
                state.appended = state.appended.max(frame.version);
                let head = state.streams.entry(shard).or_insert(frame.version);
                *head = (*head).max(frame.version);
                state.passed(shard, frame.version);
                if state.own.unknown_through.get(&shard).is_some_and(|floor| frame.version > *floor) {
                    state.own.unknown_through.remove(&shard);
                }
                if let Record::Shard(ShardRecord::Xact { .. } | ShardRecord::Copy { .. } | ShardRecord::Held { .. }) = &frame.record {
                    state.land_xact(shard, &frame.record);
                }
                // What home forwards the shard, as for a frame home appended itself: an `Xact`'s original, and the
                // frames owed on its behalf that its next grant ships. A frame read back after a lost append may be
                // reported twice, by its port's own recovery and by its writer's reopen: it is forwarded once.
                let forwarded = state.forwarded.entry(shard).or_default();
                if !forwarded.iter().any(|held| held.version == frame.version) {
                    forwarded.push(frame.clone());
                }
            }
            self.queue_due(&mut state) && !std::mem::replace(&mut state.appending, true)
        };
        self.globals_committed.send_modify(|count| *count = count.wrapping_add(1));
        // The receiver's `Adopted` is durable in its own log: home records the adoption (SHARD-v2 R63).
        self.adopted_landed(shard, frames.iter().map(|frame| &frame.record));
        self.lead_detached(lead);
    }

    /// Records that `batch`, which home owed `shard`, was refused, or its port read back that it did not land: a
    /// copy is owed again, under the shard's epoch then; a beacon's version is a hole.
    pub(crate) fn refused_own(self: &Arc<Self>, batch: &FrameBatch) {
        let versions: Vec<Version> = {
            let mut state = self.lock();
            let mut released = Vec::new();
            let mut reslotted = None;
            for frame in &batch.frames {
                state.xacts.refused(batch.shard, &frame.record, None);
                // R87 X.19, SL′, X.25.2: a reserved Held or terminal keeps its slot and is owed again at it.
                if state.xacts.reslot(batch.shard, batch.epoch, frame.version, &frame.record) {
                    state.outstanding.entry(batch.shard).or_default().insert(frame.version);
                    reslotted = Some(reslotted.map_or(frame.version, |lowest: Version| lowest.min(frame.version)));
                } else {
                    released.push(frame.version);
                }
            }
            // Nothing of the holder's lies above an unlanded reserved slot (V1-H), so its stream ends below it.
            if let Some(lowest) = reslotted
                && let Some(head) = state.streams.get_mut(&batch.shard)
                && *head >= lowest
            {
                *head = Version(lowest.0.saturating_sub(1));
            }
            released
        };
        self.release(batch.shard, &versions);
    }

    /// Releases versions `shard` was granted and will never write to its own log: its port refused the batch before
    /// appending it.
    pub(crate) fn release_own(self: &Arc<Self>, shard: ShardId, versions: &[Version]) { self.release(shard, versions); }

    /// Records that an append to `shard`'s own log holding `versions` failed with its outcome unknown: the stream goes
    /// on above them, as home's own lost group does, but home takes the shard as complete through none of them until
    /// the log's end is fixed and they are resolved ([`Home::resolve_lost_own`]): by a takeover of the shard's database,
    /// its writer's reopen or its port's own recovery, or by its failover's fence (V9).
    pub(crate) fn lost_own(&self, shard: ShardId, versions: &[Version]) {
        let mut state = self.lock();
        state.own.lost.entry(shard).or_default().extend(versions.iter().copied());
        for version in versions {
            let head = state.streams.entry(shard).or_insert(*version);
            *head = (*head).max(*version);
            state.appended = state.appended.max(*version);
            if let Some(outstanding) = state.outstanding.get_mut(&shard) {
                outstanding.remove(version);
            }
        }
    }

    /// Records that `batches`, frames home owed `shard`, were lost in its port's append, in order: their versions are
    /// lost ([`Home::lost_own`]) and the batches are resolved with them.
    pub(crate) fn lost_mail_own(&self, shard: ShardId, batches: Vec<FrameBatch>) {
        let versions: Vec<Version> = batches.iter().flat_map(|batch| batch.frames.iter().map(|frame| frame.version)).collect();
        self.lost_own(shard, &versions);
        self.lock().own.lost_mail.entry(shard).or_default().extend(batches);
    }

    /// The version below the lowest unresolved lost append to `shard`'s own log: the stream is read back above it to
    /// resolve them all. `None` with none lost.
    pub fn lost_floor(&self, shard: ShardId) -> Option<Version> {
        self.lock().own.lost.get(&shard).and_then(|lost| lost.first()).map(|first| Version(first.0.saturating_sub(1)))
    }

    /// Resolves every lost append to `shard`'s own log (SHARD-v1 §3, V5, V9) from `read`, the stream's frames above
    /// [`Home::lost_floor`] read back once the log's end is fixed: by a takeover of the database, which fences every
    /// earlier seat, or after a fence of the shard's epoch. Nothing lost lands after that, so each lost frame `read`
    /// holds landed and each it does not hold never will: a lost frame home owed that did not land is owed again, and a
    /// writer's lost version that did not land is a hole. Frames above `reported_above` were reported landed already.
    pub(crate) fn resolve_lost_own(self: &Arc<Self>, shard: ShardId, read: &[CommittedFrame], reported_above: Option<Version>) {
        let (lost, mail) = {
            let mut state = self.lock();
            (state.own.lost.remove(&shard).unwrap_or_default(), state.own.lost_mail.remove(&shard).unwrap_or_default())
        };
        let unreported = |frame: &&CommittedFrame| reported_above.is_none_or(|above| frame.version <= above);
        let landed: Vec<CommittedFrame> = read.iter().filter(|frame| lost.contains(&frame.version)).filter(unreported).cloned().collect();
        if !landed.is_empty() {
            self.landed_own(shard, &landed, &[]);
        }
        for batch in mail {
            let missing: Vec<super::ShardFrame> = batch.frames.iter()
                .filter(|frame| !read.iter().any(|held| held.version == frame.version)).cloned().collect();
            if !missing.is_empty() {
                self.refused_own(&FrameBatch { frames: missing, ..batch });
            }
        }
        // Completeness waits on nothing lost any more.
        self.globals_committed.send_modify(|count| *count = count.wrapping_add(1));
    }

    /// Records what `shard`'s writer read back from its own log after a lost append (SHARD-v1 §3, as today's writer
    /// re-reads its log after an `Unknown`): `landed`, its frames above the version it named, and `owed`, the versions
    /// it is granted again that did not land. Refused [`SHARD_STALE`](crate::SHARD_STALE) once `(shard,
    /// epoch)` or the home epoch is no longer current.
    pub(crate) fn reopened_own(
        self: &Arc<Self>, shard: ShardId, epoch: u64, home_epoch: rtdb_value::coord::WriterEpoch, after: Version,
        landed: &[CommittedFrame], owed: Vec<Version>,
    ) -> Result<()> {
        {
            let mut state = self.lock();
            if !Self::current(&state, &state.meta, shard, epoch, home_epoch) {
                return Err(super::stale("The reopened stream's shard epoch or home epoch is no longer current"));
            }
            let last = landed.last().map_or(after, |frame| frame.version.max(after));
            if !landed.is_empty() || state.streams.contains_key(&shard) {
                state.streams.insert(shard, last);
            }
            let outstanding = state.outstanding.entry(shard).or_default();
            for version in owed.into_iter().filter(|version| *version > last) {
                outstanding.insert(version);
            }
        }
        self.landed_own(shard, landed, &[]);
        Ok(())
    }

    /// Leads the queue on the runtime when `lead` says this caller took the lead outside an `async` context.
    pub(super) fn lead_detached(self: &Arc<Self>, lead: bool) {
        if !lead {
            return;
        }
        match tokio::runtime::Handle::try_current() {
            Ok(runtime) => {
                let home = Arc::clone(self);
                drop(runtime.spawn(async move { home.lead().await }));
            }
            Err(_) => self.lock().appending = false,
        }
    }
}
