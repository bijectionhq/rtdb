//! `due/` timers (SPEC r4 §5.5): create-only markers that never seal and never act outside their pool.
//!
//! **The deadline property.** An obligation that has a deadline (an erasure's puncture by `erase_by − L_key`, and the
//! rest of `DueKind`) reaches a marker by one of three routes, so no crash loses it:
//! 1. **At commit, before the acknowledgement.** Storage hands a commit's full obligation set to the
//!    [`TimerSink`] (`rtdb_db::ObligationSink`) once the commit is durable and before it replies; the sink creates the
//!    markers and returns only once they are durable. An erase is therefore never acknowledged without its marker.
//! 2. **On every open and before every park**, the writer's folded obligations are re-armed ([`arm_owed`] from
//!    `CellLifecycle::install` and `CellLifecycle::park`). This is the crash cover: a crash between the durable commit
//!    and the sink's put leaves the obligation in the fold, and the next open re-creates its marker.
//! 3. **The `awake` timer** makes that next open happen. It is created before every wake's CAS; if the writer dies,
//!    it fires, finds the head `Hot` with a silent writer, and asks a pool node to fail it over, whose open is route 2.
//!
//! Markers are create-only and keyed by `(pool, hh, at, kind, id)`, so re-arming is idempotent and no arm displaces
//! another. That is why the P4 table's fold-position rank (`owed_rank`) is gone: it ordered overwrites of one mutable
//! item per `(db_id, reason)`, and here nothing is overwritten. A stale or duplicate marker only wakes a database whose
//! fold then says it owes nothing.
//!
//! **The runner.** Each pool node runs [`Runner::pass`]: for each of the 256 hashed prefixes it is `rank(hh)[0]` of,
//! decided from its own ring neighbourhood ([`Neighbourhood`]), it lists the markers due and fires each one by re-reading the head and sending the act into the pool
//! ([`Requests`]). A marker is deleted only after its act ran, or its subject showed nothing is owed.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use rtdb_directory::registers::DUE_PREFIXES;
use rtdb_directory::{Db, DueKind, DueMarker, MemberKey, Millis, Pool, Registers, SegmentSubject, SubjectMember};
use rtdb_logkeeper::log::{Head, KeeperId, Log, LogError, Member, RootBasis, SegmentGenesis, SegmentId, WriterKey};
use rtdb_types::Result;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use super::lifecycle::{CellLifecycle, Outcome, checked, log_error, millis};
use super::rank::{self, K, Neighbourhood};
use super::seam::{Fut, Owed};
use super::db_id;
use rtdb_directory::now_ms;

/// Creates one marker per owed `(kind, at)` of `db` in `pool`, each create-only. Returns once every marker is
/// durable; a failure leaves the ones before it, and the caller does not proceed to its decision or acknowledgement.
pub async fn arm_owed(registers: &Registers, pool: &Pool, db: Db, owed: &[Owed], armed_by: &str) -> Result<()> {
    for owed in owed {
        registers.arm(&DueMarker::of_db(pool.clone(), owed.at, owed.kind, db), armed_by).await?;
    }
    Ok(())
}

/// The `awake` timer of `db` armed at `now`: due one `cover` after `now`, rounded up to a multiple of `cover`, so every
/// arm within one window (a wake's before its CAS, the runner's re-arm for a live writer) is the same create-only key
/// and a long-lived writer accumulates one marker per window, not one per arm.
pub fn awake_marker(pool: &Pool, db: Db, now: Millis, cover: Duration) -> DueMarker {
    let cover = millis(cover).max(1);
    let at = now.saturating_add(cover).div_euclid(cover).saturating_add(1).saturating_mul(cover);
    DueMarker::of_db(pool.clone(), at, DueKind::Awake, db)
}

/// The `dispose` marker of `db` once a drop's `End` is sealed: due at once, under one key per database, so every arm of
/// it (`CellLifecycle::end` after its seal, `CellLifecycle::end_unbound`, a runner's backstop) is the same create-only
/// marker. It is never armed beside a head that is not `End`, so a runner that clears it never clears a later drop's.
pub fn disposal_marker(pool: &Pool, db: Db) -> DueMarker { DueMarker::of_db(pool.clone(), 0, DueKind::Dispose, db) }

/// The subject a segment timer of `db`'s segment `genesis` carries: the members a runner asks for the genesis.
pub fn segment_subject(db: Db, genesis: &SegmentGenesis) -> SegmentSubject {
    SegmentSubject {
        db,
        members: genesis.members.iter().map(|member| SubjectMember {
            keeper: format!("{:x}", member.keeper.0), zone: member.zone.clone(),
        }).collect(),
    }
}

/// A segment timer's members, as `Log::genesis` takes them.
fn subject_members(marker: &DueMarker, subject: &SegmentSubject) -> Result<Vec<Member>> {
    subject.members.iter().map(|member| {
        let keeper = u128::from_str_radix(&member.keeper, 16).map_err(|_| {
            rtdb_types::Anomaly::incorrect("rtdb.multi/timer", format!("{} names a malformed keeper", marker.key()))
        })?;
        Ok(Member { keeper: KeeperId(keeper), zone: member.zone.clone() })
    }).collect()
}

/// An `orphan` timer for the segment `genesis` names, due one `after` from `now`. Armed before a CAS that fences the
/// segment (a failover, a planned move's takeover): if the sealer dies before its CAS, the timer fences the segment,
/// and a head that still names it fails over.
pub fn orphan_marker(pool: &Pool, genesis: &SegmentGenesis, now: Millis, after: Duration) -> DueMarker {
    DueMarker::of_segment(pool.clone(), now.saturating_add(millis(after)), DueKind::Orphan, genesis.id().0)
}

/// Storage's commit-time hook (route 1 above): arms a commit's obligations before the commit is acknowledged.
/// `Collect` is a `Collect` timer and `Erase` an `Erasure` timer. Erasure reaches descendants through the shared keyrings,
/// not by waking them.
pub struct TimerSink {
    registers: Registers,
    pool: Pool,
    armed_by: String,
}

impl TimerSink {
    pub fn new(registers: Registers, pool: Pool, armed_by: impl Into<String>) -> Arc<Self> {
        Arc::new(Self { registers, pool, armed_by: armed_by.into() })
    }

    /// The timers an obligation set needs, in milliseconds.
    pub fn owed(set: &rtdb_db::ObligationSet) -> Vec<Owed> {
        let mut owed: Vec<Owed> = set.obligations.iter().map(|obligation| {
            let at = obligation.at.0.div_euclid(1_000);
            match obligation.reason {
                rtdb_db::ObligationReason::Collect => Owed { kind: DueKind::Collect, at },
                // A sweep reaches the writer, and a writer's start destroys every revoked key still readable.
                rtdb_db::ObligationReason::Revoke => Owed { kind: DueKind::Sweep, at },
                rtdb_db::ObligationReason::Erase => Owed { kind: DueKind::Erasure, at },
            }
        }).collect();
        owed.sort();
        owed.dedup();
        owed
    }
}

impl std::fmt::Debug for TimerSink {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { formatter.write_str("TimerSink") }
}

impl rtdb_db::ObligationSink for TimerSink {
    fn arm(&self, database: Uuid, set: &rtdb_db::ObligationSet) -> Fut<'_, ()> {
        let owed = Self::owed(set);
        Box::pin(async move { arm_owed(&self.registers, &self.pool, Db(database), &owed, &self.armed_by).await })
    }
}

/// The acts a fired timer sends into its pool. A node of the pool does each under the seal rules; the timer itself
/// never seals.
pub trait Requests: Send + Sync {
    /// Wake `db`, or with `failover`, take it over from a writer silent for `q`.
    fn wake(&self, db: Db, failover: bool) -> Fut<'_, Outcome>;
    /// `unbound` or `fork`: end `db`'s head unless `name` binds it.
    fn end_unbound(&self, db: Db, name: Option<String>) -> Fut<'_, Outcome>;
    /// `dispose`: storage's disposal by reachability. `Some(at)`: files remain, fire again at `at`.
    fn dispose(&self, db: Db) -> Fut<'_, Option<Millis>>;
    /// `erasure`: `db`'s erase job over itself and every descendant, touching only domain storage and keyrings.
    fn erase(&self, db: Db) -> Fut<'_, ()>;
    /// `fork_edge`: close the edge `parent → child` and release the hold it took.
    fn close_fork_edge(&self, parent: Db, child: Db) -> Fut<'_, ()>;
    /// Whether storage has tombstoned `db` (`Storage::disposed`).
    fn disposed(&self, db: Db) -> Fut<'_, bool>;
    /// `collect`: storage's collection pass for `db` (IDEAL §5), without waking it.
    fn collect(&self, db: Db) -> Fut<'_, ()>;
    /// Whether this node is `writer` and writes `db` now: its own live segment, which a segment timer must not fence
    /// (a writer's own fence always passes, S1).
    fn writes(&self, _db: Db, _writer: WriterKey) -> bool { false }
}

/// The node's own lifecycle as the act's executor: the runner is a node of the pool, and the act re-reads the head.
pub struct LocalRequests {
    pub lifecycle: Arc<CellLifecycle>,
    pub storage: Arc<dyn super::seam::Storage>,
}

impl Requests for LocalRequests {
    fn wake(&self, db: Db, failover: bool) -> Fut<'_, Outcome> { Box::pin(self.lifecycle.wake(db, failover)) }

    fn end_unbound(&self, db: Db, name: Option<String>) -> Fut<'_, Outcome> {
        Box::pin(async move { self.lifecycle.end_unbound(db, name.as_deref()).await })
    }

    fn dispose(&self, db: Db) -> Fut<'_, Option<Millis>> { self.storage.dispose(db) }

    fn collect(&self, db: Db) -> Fut<'_, ()> { self.storage.collect(db) }

    fn writes(&self, db: Db, writer: WriterKey) -> bool { writer == self.lifecycle.me() && self.lifecycle.writer(db).is_some() }

    fn erase(&self, db: Db) -> Fut<'_, ()> { self.storage.erase(db) }

    fn disposed(&self, db: Db) -> Fut<'_, bool> { self.storage.disposed(db) }

    /// Storage closes the edge from the parent's lineage manifest alone, so a parked parent is never woken for it.
    fn close_fork_edge(&self, parent: Db, child: Db) -> Fut<'_, ()> { self.storage.close_fork_edge(parent, child) }
}

/// The name prefix a re-armed pin expiry marker carries the pin's expiry under, in ms since the Unix epoch.
const PIN_EXPIRES: &str = "pin-expires:";

/// How many times an `awake` timer re-arms itself for a floor signature the keepers answered `Unavailable`.
pub const SEAL_FLOOR_RETRIES: u32 = 3;

/// The name prefix a floor signature's retry marker carries its count under.
const SEAL_FLOOR_TRY: &str = "seal-floor:";

static SEAL_FLOOR_FAILURES: AtomicU64 = AtomicU64::new(0);

/// How many floor signatures an `awake` timer attempted and the log refused, since the process started. Published as
/// [`crate::metrics::SEAL_FLOOR_FAILURES`].
pub fn seal_floor_failures() -> u64 { SEAL_FLOOR_FAILURES.load(Ordering::Relaxed) }

/// One pool node's timer runner.
pub struct Runner {
    pub registers: Registers,
    pub pool: Pool,
    /// This node's place on the ring, as its member record advertises it.
    pub me: MemberKey,
    pub log: Arc<dyn Log>,
    pub requests: Arc<dyn Requests>,
    /// How far ahead a live writer's `awake` timer is re-armed.
    pub awake: Duration,
    /// Markers fired per prefix per pass.
    pub batch: usize,
}

impl Runner {
    /// Runs passes every `every` until cancelled.
    pub async fn run(self: Arc<Self>, every: Duration, cancellation: CancellationToken) {
        loop {
            if let Err(error) = self.pass(now_ms()).await {
                tracing::warn!(target: "rtdb_multi::timers", code = %error.code, "A timer pass failed; the next pass retries");
            }
            tokio::select! {
                _ = cancellation.cancelled() => return,
                _ = tokio::time::sleep(every) => {}
            }
        }
    }

    /// One pass over the prefixes this node runs, those it is first for by `rank` over the bounded ring; returns how
    /// many markers it fired. Which prefixes it runs is decided from its own neighbourhood on the ring, read once per
    /// pass, so a pass reads O(k) member records and lists only the prefixes it owns.
    pub async fn pass(&self, now: Millis) -> Result<usize> {
        let around = Neighbourhood::of(&self.registers, &self.pool, &self.me, K).await?;
        let mut fired = 0;
        for prefix in 0..DUE_PREFIXES {
            let prefix = prefix as u8;
            if !around.ranks_first(&self.me, &rank::prefix_key(&self.pool, prefix), K, now) { continue; }
            fired += self.pass_prefix(prefix, now).await?;
        }
        Ok(fired)
    }

    /// Fires every marker of one prefix due by `now`, regardless of who runs it: the runner choice is load only.
    pub async fn pass_prefix(&self, prefix: u8, now: Millis) -> Result<usize> {
        let due = self.registers.due(&self.pool, prefix, now, self.batch).await?;
        let mut fired = 0;
        for marker in due {
            match self.fire(&marker, now).await {
                Ok(()) => fired += 1,
                Err(error) => tracing::warn!(target: "rtdb_multi::timers", key = %marker.key(), code = %error.code,
                    "A timer's act failed; it fires again next pass"),
            }
        }
        Ok(fired)
    }

    /// The head of the database a marker is about; `None` when it has none. Checked ([`checked`]) before the marker
    /// settles on it: an `End` whose certificate is forged would otherwise clear a sweep or `awake` marker unrun, or have
    /// a `dispose` marker dispose its database. A refusal leaves the marker to fire again.
    async fn head(&self, db: Db) -> Result<Option<Head>> {
        match self.log.head(db_id(db)).await {
            Ok(head) => {
                checked(self.log.as_ref(), &head.head)?;
                Ok(Some(head.head))
            }
            Err(LogError::NotFound) => Ok(None),
            Err(error) => Err(log_error(error)),
        }
    }

    /// Fires one marker, then deletes it. An act that fails leaves the marker to fire again.
    pub async fn fire(&self, marker: &DueMarker, now: Millis) -> Result<()> {
        let subject = || marker.db().ok_or_else(|| {
            rtdb_types::Anomaly::incorrect("rtdb.multi/timer", format!("{} names no database", marker.key()))
        });
        match marker.kind {
            DueKind::Awake => {
                let db = subject()?;
                match self.head(db).await? {
                    Some(Head::Hot { .. }) => match self.requests.wake(db, true).await? {
                        // A writer is alive (the old one, which refused the fence, or this or another node after a
                        // failover): cover it again under a new key; this one goes. A second cover is harmless.
                        Outcome::Redirect { .. } | Outcome::Writing { .. } => {
                            let later = awake_marker(&self.pool, db, now, self.awake);
                            self.registers.arm(&later, self.me.node.as_str()).await?;
                        }
                        _ => {}
                    },
                    // Ended: nothing is awake to cover; a drop's `End` gets its disposal backstop. Parked or never
                    // created: nothing to do. A parked or ended head's sealed floor is signed first, best effort.
                    head => {
                        self.sign_floor(marker, db, head.as_ref(), now).await;
                        self.backstop_disposal(db, head.as_ref()).await?;
                    }
                }
            }
            DueKind::Unbound | DueKind::Fork => {
                let db = subject()?;
                let name = self.registers.marker_name(marker).await?;
                self.requests.end_unbound(db, name).await?;
            }
            DueKind::ForkEdge => {
                let child = subject()?;
                let parent = self.registers.marker_name(marker).await?
                    .and_then(|parent| uuid::Uuid::try_parse(&parent).ok()).map(Db)
                    .ok_or_else(|| rtdb_types::Anomaly::incorrect("rtdb.multi/timer", format!("{} names no parent", marker.key())))?;
                // Past the bind bound the child is absent or ended, so nothing reads through the edge; or it is
                // bound, and the parent's `Fork` pin keeps its basis, as when a settled fork closes its own edge.
                self.requests.close_fork_edge(parent, child).await?;
            }
            DueKind::Dispose => {
                let db = subject()?;
                // Disposal cannot be undone: only a checked `End` of a drop disposes. A refused head leaves the marker.
                match self.head(db).await? {
                    Some(Head::End { successor: None, lost: false, .. }) => {
                        if let Some(at) = self.requests.dispose(db).await? {
                            self.registers.arm(&DueMarker::of_db(self.pool.clone(), at, DueKind::Dispose, db), self.me.node.as_str()).await?;
                        }
                    }
                    // Not ended: the drop that armed this before its seal is still running or never sealed. A timer
                    // never seals, and only the writer may end a `Hot` head; a drop that seals arms a marker of its own
                    // after the seal (`CellLifecycle::end`). So this one goes without acting.
                    Some(Head::Hot { .. } | Head::Cold { .. }) => {}
                    // A pool move's `End`: the database lives on under the same id in the successor pool, and
                    // disposal is by id in the shared domain, so nothing here is disposed. A declared loss's: its
                    // successor forks from its roots and erasure follows the link; it is not a drop.
                    Some(Head::End { .. }) => {}
                    // No head: nothing a checked `End` backs.
                    None => {}
                }
            }
            // Its root objects are storage's alone, so an idle database is not woken to retire them.
            DueKind::Collect => self.requests.collect(subject()?).await?,
            DueKind::Erasure => {
                let db = subject()?;
                // The erase job: storage only, on this pool node, waking no database.
                self.requests.erase(db).await?;
            }
            // An expired pin is inert: collection treats it as absent once keeper-witnessed time is past its expiry.
            // The timer judges that from a fresh witness, never the node's clock, and never wakes or writes.
            DueKind::PinExpiry => self.fire_pin_expiry(marker, subject()?, now).await?,
            // A sweep reaches the writer: waking a parked database runs what is owed at its open.
            DueKind::Sweep => match self.head(subject()?).await? {
                // Wake it, or reach its writer: the open re-folds what is owed and runs it.
                Some(Head::Hot { .. } | Head::Cold { .. }) => {
                    self.requests.wake(subject()?, false).await?;
                }
                // Ended: its disposal timer owns what is left, and the backstop makes sure a drop's has one.
                head => self.backstop_disposal(subject()?, head.as_ref()).await?,
            },
            DueKind::Orphan | DueKind::Fence => self.fire_segment(marker).await?,
        }
        self.registers.clear(marker).await
    }

    /// A pin expiry of `db`: from a fresh keeper witness of the segment its parked head sealed, a collection pass once
    /// the witness's `lo` is past the expiry, and otherwise one marker re-armed for when it should be.
    ///
    /// The witness is a fence round on that already fenced segment: the keepers re-sign its recovered end, each with
    /// its own clock (`SignedFenced::at_ms`), and nothing is written to the head. A `Hot` head's writer folds witnessed
    /// time and drops the pin itself; an ended head's disposal timer owns what is left. A parked head with no sealed
    /// segment (born empty, or a declared loss's minority) has nothing to witness, and no write since that could have
    /// pinned it: the marker settles.
    async fn fire_pin_expiry(&self, marker: &DueMarker, db: Db, now: Millis) -> Result<()> {
        let (segment, members) = match self.head(db).await? {
            head @ Some(Head::End { .. }) => return self.backstop_disposal(db, head.as_ref()).await,
            Some(Head::Cold { basis: RootBasis::Segment { segment, members, .. }, .. }) => (segment, members),
            _ => return Ok(()),
        };
        // A re-armed marker carries the pin's expiry in its name; the first one is due at it.
        let expires = match self.registers.marker_name(marker).await? {
            Some(name) => name.strip_prefix(PIN_EXPIRES).and_then(|at| at.parse::<Millis>().ok()).unwrap_or(marker.at),
            None => marker.at,
        };
        let sealed = match self.log.genesis(segment, &members).await {
            Ok(sealed) => sealed,
            // Dropped: no keeper holds the segment to witness by. A later fold of the database drops the pin.
            Err(LogError::NotFound) => return Ok(()),
            Err(error) => return Err(log_error(error)),
        };
        let certificate = self.log.fence(&sealed).await.map_err(log_error)?;
        let times = certificate.replies.iter().map(|reply| Millis::try_from(reply.at_ms).unwrap_or(Millis::MAX));
        let (Some(lo), Some(hi)) = (times.clone().min(), times.max()) else { return Ok(()) };
        if lo > expires {
            // TODO(storage): pass the witness (`WitnessedInterval { lo, hi }`) to the collection helper, whose pin
            // filter drops a pin expired by it; `collect` alone keeps the pinned root until then.
            return self.requests.collect(db).await;
        }
        // Not yet: one marker for when the slowest witnessing clock should be past the expiry.
        let later = DueMarker::of_db(self.pool.clone(), now.saturating_add(expires - lo).saturating_add(1), DueKind::PinExpiry, db);
        tracing::debug!(target: "rtdb_multi::timers", %db, expires, lo, hi, at = later.at, "A pin is not yet expired by witnessed time");
        self.registers.arm_named(&later, self.me.node.as_str(), Some(&format!("{PIN_EXPIRES}{expires}"))).await
    }

    /// Signs the floor of the segment a parked or ended head's basis sealed (`Log::seal_floor`), so keepers may forget
    /// the days a writer held there if it died between its parking CAS and signing its own floor. Best effort: it never
    /// fails or blocks the timer. An error is logged and counted ([`seal_floor_failures`]); `Unavailable` re-arms this
    /// `awake` timer for its next window (create-only, so once per window), at most [`SEAL_FLOOR_RETRIES`] times, the
    /// count carried in the marker's name. Production handles sign with the node's identity (`set_identity` at connect).
    async fn sign_floor(&self, marker: &DueMarker, db: Db, head: Option<&Head>, now: Millis) {
        let sealed = match head {
            Some(Head::Cold { .. }) => true,
            Some(Head::End { root: Some(_), basis, .. }) => matches!(basis, RootBasis::Segment { .. } | RootBasis::Lost { .. }),
            _ => false,
        };
        if !sealed { return; }
        let error = match self.log.seal_floor(db_id(db)).await {
            Ok(()) => return,
            Err(error) => error,
        };
        SEAL_FLOOR_FAILURES.fetch_add(1, Ordering::Relaxed);
        let tries = match self.registers.marker_name(marker).await {
            Ok(name) => name.as_deref().and_then(|name| name.strip_prefix(SEAL_FLOOR_TRY)).and_then(|tries| tries.parse::<u32>().ok()).unwrap_or(0),
            Err(_) => SEAL_FLOOR_RETRIES,
        };
        let retry = error == LogError::Unavailable && tries < SEAL_FLOOR_RETRIES;
        tracing::warn!(target: "rtdb_multi::timers", %db, error = ?error, tries, retry, metric = "seal_floor_failures",
            "A parked or ended head's floor was not signed; the keepers keep its days a while longer");
        if !retry { return; }
        let later = awake_marker(&self.pool, db, now, self.awake);
        let name = format!("{SEAL_FLOOR_TRY}{}", tries + 1);
        if let Err(error) = self.registers.arm_named(&later, self.me.node.as_str(), Some(&name)).await {
            tracing::warn!(target: "rtdb_multi::timers", %db, code = %error.code, "A floor signature's retry was not armed");
        }
    }

    /// The disposal backstop: a checked drop `End` (no successor, no loss) of a database storage has not tombstoned gets
    /// its [`disposal_marker`], create-only, so a repeat arms nothing new. It covers a drop that crashed between its
    /// seal and its marker after a runner cleared the one before it, and any `End` sealed without a marker. A pool
    /// move's or a declared loss's `End`, and a disposed database, arm nothing. While storage cannot answer
    /// ([`super::seam::DISPOSED_UNKNOWN`]), it arms nothing and the marker that fired settles.
    async fn backstop_disposal(&self, db: Db, head: Option<&Head>) -> Result<()> {
        if !matches!(head, Some(Head::End { successor: None, lost: false, .. })) { return Ok(()); }
        match self.requests.disposed(db).await {
            Ok(true) => Ok(()),
            Ok(false) => self.registers.arm(&disposal_marker(&self.pool, db), self.me.node.as_str()).await,
            Err(error) if error.code == super::seam::DISPOSED_UNKNOWN => {
                tracing::warn!(target: "rtdb_multi::timers", %db, "Storage cannot say whether an ended database is disposed; no backstop marker");
                Ok(())
            }
            Err(error) => Err(error),
        }
    }

    /// A segment timer: fence the segment through the log, addressed by the genesis its members return, then re-read
    /// the head. A head that still names the segment has a writer the keepers found silent (the fence passed) that can
    /// append nothing more: ask a pool node to fail it over, whose open goes through `Won::failover`.
    ///
    /// - `orphan`: a fence refused `NotSilent` means the writer is alive, so the segment is not orphaned: settle.
    /// - `fence` (a declared loss): any refusal retries next pass, until the fence lands.
    async fn fire_segment(&self, marker: &DueMarker) -> Result<()> {
        let id = u128::from_str_radix(&marker.id, 16).map(SegmentId).map_err(|_| {
            rtdb_types::Anomaly::incorrect("rtdb.multi/timer", format!("{} names no segment", marker.key()))
        })?;
        let Some(subject) = self.registers.marker_segment(marker).await? else {
            // Only a marker armed before segment subjects existed has none: nothing addresses its fence.
            tracing::warn!(target: "rtdb_multi::timers", key = %marker.key(), "A segment timer without its subject settles unfenced");
            return Ok(());
        };
        let members = subject_members(marker, &subject)?;
        let segment = match self.log.genesis(id, &members).await {
            Ok(segment) => segment,
            // Dropped: its keepers keep a fenced tombstone, so nothing is left to fence.
            Err(LogError::NotFound) => return Ok(()),
            Err(error) => return Err(log_error(error)),
        };
        // This node writing the segment is alive: its own key's fence would pass, so never fence it from here.
        if marker.kind == DueKind::Orphan && self.requests.writes(subject.db, WriterKey(segment.genesis.writer)) {
            return Ok(());
        }
        match self.log.fence(&segment).await {
            Ok(_) | Err(LogError::NotFound) => {}
            Err(LogError::NotSilent { .. } | LogError::NotWriter) if marker.kind == DueKind::Orphan => return Ok(()),
            Err(error) => return Err(log_error(error)),
        }
        if let Some(Head::Hot { segment: named, .. }) = self.head(subject.db).await?
            && named == id
        {
            self.requests.wake(subject.db, true).await?;
        }
        Ok(())
    }
}
