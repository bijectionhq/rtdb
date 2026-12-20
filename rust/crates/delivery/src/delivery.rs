//! Plaintext delivery deadlines, release checks, and transport handoff enforcement (Pass L §3.3, §4, X13).
//!
//! Gateways carry the delivery deadline to the network handoff.

use std::{
    collections::BTreeMap,
    future::{Future, poll_fn},
    io::{self, IoSlice},
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
    time::Duration,
};

use parking_lot::Mutex;
use rtdb_blob::{error::Error, key::ObjectKey, error::Result};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use logkeeper_contract::effects::{Monotonic, RelayAnchor, SuspendSample, Tick, WallClock, WallTime};
use rtdb_value::relay::RelayWitness;
use rtdb_observe::CertifiedRead;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

use rtdb_blob::{HeldView, ReadContext, ReadLease};

/// Sample before consulting the key owner. An issuer cannot extend this window
/// by delaying its reply or by reusing a successful earlier read.
const GRANT_WINDOW: Duration = Duration::from_secs(30);

pub const PLAINTEXT_DELIVERY_WINDOW: Duration = GRANT_WINDOW;

/// The authority that still owns plaintext at delivery (moved from `rtdb-keys::plaintext_delivery`).
pub trait PlaintextReleaseCheck: Send + Sync {
    fn require_current(&self) -> Pin<Box<dyn Future<Output = rtdb_value::error::Result<()>> + Send + '_>>;
}

/// Holds an admitted read through the next transport handoff (moved from `rtdb-keys::plaintext_delivery`).
/// It is a consistency hold, not authority: it can only bring a delivery's deadline earlier and keep its guard alive.
pub struct ReleaseHold {
    deadline: Tick,
    hold: Arc<dyn Send + Sync>,
    monotonic: Arc<dyn Monotonic>,
}

impl ReleaseHold {
    pub fn new(
        deadline: Tick,
        hold: impl Send + Sync + 'static,
        monotonic: Arc<dyn Monotonic>,
    ) -> Self {
        Self { deadline, hold: Arc::new(hold), monotonic }
    }

    pub fn into_parts(self) -> (Tick, Arc<dyn Send + Sync>, Arc<dyn Monotonic>) {
        (self.deadline, self.hold, self.monotonic)
    }
}

/// A fixed transport cutoff checked by the scheduling clock, the wall clock when the host gave one, and the scheduling
/// port's clock that counts a host suspend ([`Monotonic::through_suspend`]) when it has one.
///
/// The scheduling clock stops while the host is suspended, so it alone would let plaintext outlive its window in real
/// time; the wall clock counts the suspend but may be stepped back; the suspend-counting arm needs no wall clock.
#[derive(Clone)]
pub struct DeliveryDeadline {
    sampled: Tick,
    instant: Tick,
    wall: Option<(WallTime, Arc<dyn WallClock>)>,
    /// An empty interval closes the grant permanently on sampling failure.
    through_suspend: std::ops::Range<Duration>,
    monotonic: Arc<dyn Monotonic>,
}

impl DeliveryDeadline {
    pub fn monotonic(&self) -> &Arc<dyn Monotonic> {
        &self.monotonic
    }

    /// The cutoff `remaining` from now on the port's suspend-counting clock.
    fn suspend_cutoff(monotonic: &dyn Monotonic, remaining: Duration) -> Option<std::ops::Range<Duration>> {
        let now = monotonic.through_suspend()?;
        Some(now..now.checked_add(remaining)?)
    }

    fn sampled(
        now: Tick,
        wall: Option<(WallTime, Arc<dyn WallClock>)>,
        until: Tick,
        monotonic: Arc<dyn Monotonic>,
    ) -> Self {
        let delta = until.saturating_duration_since(now);
        // A wall step can mask suspension. Without a representable boot
        // deadline the holder starts expired, even if the probe recovers.
        let through_suspend = Self::suspend_cutoff(monotonic.as_ref(), delta);
        Self {
            sampled: now,
            instant: if through_suspend.is_some() { until } else { now },
            wall: wall.map(|(w, clock)| (w.saturating_add(delta), clock)),
            through_suspend: through_suspend.unwrap_or(Duration::ZERO..Duration::ZERO),
            monotonic,
        }
    }

    /// The grant check may have suspended. Shorten every original arm
    /// without sampling a new boot origin. Round a wall trim outwards.
    fn after_check(mut self, until: Option<Tick>) -> Option<Self> {
        if let Some(until) = until.filter(|end| *end < self.instant) {
            let trim = self.instant.checked_duration_since(until)?;
            self.instant = until;
            self.through_suspend.end = self.through_suspend.end.checked_sub(trim)?;
            if let Some((end, _)) = &mut self.wall {
                let micros = u64::try_from(trim.as_nanos().div_ceil(1_000)).ok()?;
                *end = end.checked_sub(Duration::from_micros(micros))?;
            }
        }
        self.is_live().then_some(self)
    }

    /// Bound a transport by the allowance at one original clock sample.
    pub fn from_clock_sample(
        instant: Tick,
        wall: WallTime,
        allowance: Duration,
        monotonic: Arc<dyn Monotonic>,
        wall_clock: Arc<dyn WallClock>,
    ) -> Option<Self> {
        let until = instant.checked_add(allowance)?;
        Some(Self {
            sampled: instant,
            instant: until,
            wall: Some((wall.checked_add(allowance)?, wall_clock)),
            through_suspend: Self::suspend_cutoff(monotonic.as_ref(), until.saturating_duration_since(monotonic.now()))?,
            monotonic,
        })
    }

    /// Bound a transport by the allowance at one monotonic-only sample: the scheduling tick and the port's
    /// suspend-counting clock read beside it. No wall clock reads this cutoff, and the suspend-counting arm, which
    /// takes the place of the wall arm as the arm that counts a host suspend, is always present.
    pub fn from_suspend_sample(
        instant: Tick,
        through_suspend: Duration,
        allowance: Duration,
        monotonic: Arc<dyn Monotonic>,
    ) -> Option<Self> {
        Some(Self {
            sampled: instant,
            instant: instant.checked_add(allowance)?,
            wall: None,
            through_suspend: through_suspend..through_suspend.checked_add(allowance)?,
            monotonic,
        })
    }

    /// Bound a transport by the allowance at one sample of either kind ([`SuspendSample`]); a wall sample needs the
    /// wall clock it was read on.
    pub fn from_sample(
        instant: Tick,
        sample: SuspendSample,
        allowance: Duration,
        monotonic: Arc<dyn Monotonic>,
        wall_clock: Option<&Arc<dyn WallClock>>,
    ) -> Option<Self> {
        match sample {
            SuspendSample::Wall(wall) => {
                Self::from_clock_sample(instant, wall, allowance, monotonic, Arc::clone(wall_clock?))
            }
            SuspendSample::ThroughSuspend(through_suspend) => {
                Self::from_suspend_sample(instant, through_suspend, allowance, monotonic)
            }
        }
    }

    /// Tightens this deadline by a window sampled on the same port.
    pub fn limited_to(&self, sampled: Tick, sample: SuspendSample, allowance: Duration) -> Option<Self> {
        let clock = self.wall.as_ref().map(|(_, clock)| clock);
        let limit = Self::from_sample(sampled, sample, allowance, Arc::clone(&self.monotonic), clock)?;
        Some(self.earlier(&limit))
    }

    pub fn answer_window(monotonic: Arc<dyn Monotonic>, wall_clock: Arc<dyn WallClock>) -> Self {
        let now = monotonic.now();
        let wall = wall_clock.now();
        Self::sampled(now, Some((wall, wall_clock)), now.saturating_add(GRANT_WINDOW), monotonic)
    }

    fn shares_clocks(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.monotonic, &other.monotonic) && match (&self.wall, &other.wall) {
            (Some((_, a)), Some((_, b))) => Arc::ptr_eq(a, b),
            _ => true,
        }
    }

    pub fn earlier(&self, other: &Self) -> Self {
        if !self.shares_clocks(other) {
            // No common ordering. The zero boot fence is closed even at boot.
            return Self { through_suspend: Duration::ZERO..Duration::ZERO, ..self.clone() };
        }
        let wall = match (&self.wall, &other.wall) {
            (Some((a, clock)), Some((b, _))) => Some(((*a).min(*b), Arc::clone(clock))),
            (Some((a, clock)), None) => Some((*a, Arc::clone(clock))),
            (None, Some((b, clock))) => Some((*b, Arc::clone(clock))),
            (None, None) => None,
        };
        let through_suspend = self.through_suspend.start.max(other.through_suspend.start)
            ..self.through_suspend.end.min(other.through_suspend.end);
        Self {
            sampled: self.sampled.max(other.sampled),
            instant: self.instant.min(other.instant),
            wall,
            through_suspend,
            monotonic: Arc::clone(&self.monotonic),
        }
    }

    /// Compare upper cutoffs only. Egress retains and rechecks the grant
    /// itself as well as the proposal, including both lower endpoints.
    pub fn covers(&self, other: &Self) -> bool {
        if !self.shares_clocks(other) {
            return false;
        }
        let wall_ok = match (&self.wall, &other.wall) {
            (Some((a, _)), Some((b, _))) => a >= b,
            (None, _) => true,
            (Some(_), None) => false,
        };
        self.instant >= other.instant && wall_ok && self.through_suspend.end >= other.through_suspend.end
    }

    /// Check the exact same intervals for local delivery and wire export.
    /// Sample boot last so a blocking wall read also spends the window.
    fn remaining(&self) -> Option<Duration> {
        let tick = self.monotonic.now();
        tick.checked_duration_since(self.sampled)?;
        let mut left = self.instant.checked_duration_since(tick)?;
        if let Some((deadline, clock)) = &self.wall {
            left = left.min(deadline.duration_since(clock.now())?);
        }
        let boot = self.monotonic.through_suspend()?;
        if !self.through_suspend.contains(&boot) {
            return None;
        }
        left = left.min(self.through_suspend.end.checked_sub(boot)?);
        (!left.is_zero()).then_some(left)
    }

    pub fn is_live(&self) -> bool {
        self.remaining().is_some()
    }

    pub fn instant(&self) -> Tick {
        self.instant
    }

    /// The witness a routed answer carries (Lean `Logkeeper.WitnessedTime.Relay.cap`): the origin's keeper witness
    /// `(floor_us, ceiling_us)` of a round that began after the request arrived and ended before this call, with the
    /// deadline the time this cutoff still leaves, on every arm, after that floor. Capping from the floor never
    /// lengthens the window (`Relay.cap_le`). `None` once the cutoff has passed or past the timestamp range.
    pub fn relay_witness(&self, floor_us: i64, ceiling_us: i64) -> Option<RelayWitness> {
        let remaining = self.remaining()?;
        RelayWitness::capped(floor_us, ceiling_us, u64::try_from(remaining.as_micros()).ok()?)
    }

    /// A relayed cutoff (Lean `Logkeeper.WitnessedTime.Relay`): the origin's `witness` carried forward by the true time
    /// this host's count since its `anchor` can stand for, judged by Logkeeper's rule, and the time left counted out on
    /// this host's monotonic clocks at the slowest rate X-5 admits ([`rtdb_value::relay::hop_allowance`]), no longer
    /// than one answer window. Monotonic-only ([`Self::from_suspend_sample`]): no host wall clock judges or bounds a
    /// relayed answer. `None` unless the verdict is "not yet", and on a port with no suspend-counting clock: a hop with
    /// no witness has nothing to deliver, and absent evidence of a suspend never extends a window.
    pub fn relayed(witness: &RelayWitness, anchor: &RelayAnchor, monotonic: Arc<dyn Monotonic>) -> Option<Self> {
        let (sampled, through_suspend, counted) = anchor.observe(&monotonic)?;
        let allowance = rtdb_value::relay::hop_allowance(witness, counted)?.min(GRANT_WINDOW);
        Self::from_suspend_sample(sampled, through_suspend, allowance, monotonic)
    }

    /// One answer window from now on this port's monotonic clocks only: the local bound of a relayed answer, which
    /// its witness and its peer's credential then shorten. `None` on a port with no suspend-counting clock.
    pub fn relayed_window(monotonic: Arc<dyn Monotonic>) -> Option<Self> {
        let (sampled, through_suspend) = (monotonic.now(), monotonic.through_suspend()?);
        Self::from_suspend_sample(sampled, through_suspend, GRANT_WINDOW, monotonic)
    }

    pub async fn writing<T>(
        &self,
        handoff: &AnswerHandoff,
        work: impl Future<Output = io::Result<T>>,
    ) -> io::Result<T> {
        if rtdb_effects::buggify!("delivery::delay_socket_write") {
            rtdb_effects::yield_now().await;
        }
        if !self.is_live() {
            return Err(handoff_expired());
        }
        let _guard = handoff.enter(Handoff { deadline: self.clone(), lease: None });
        let result = tokio::select! {
            biased;
            res = work => res?,
            () = self.monotonic.sleep_until(self.instant) => return Err(handoff_expired()),
        };
        if !self.is_live() {
            return Err(handoff_expired());
        }
        Ok(result)
    }
}

/// Passive key-grant port checked at plaintext answer delivery time.
#[async_trait::async_trait]
pub trait KeyGrantCheck: Send + Sync {
    async fn check_grant(
        &self,
        key: &ObjectKey,
        ctx: &ReadContext,
    ) -> Result<(Option<Tick>, Option<Arc<dyn Send + Sync>>)>;
    fn delivery_deadline(&self) -> Option<Tick> {
        None
    }
}

struct TrackedUnit {
    grant: Arc<dyn KeyGrantCheck>,
    name: ObjectKey,
    expires: Mutex<Option<DeliveryDeadline>>,
    read_lease: Mutex<Option<Arc<ReadLease>>>,
    _allocation: Arc<MemoryReservation>,
}

/// A conservative inventory of the exact keys and checks for an execution's answer.
pub struct PlaintextView {
    monotonic: Arc<dyn Monotonic>,
    wall: Option<Arc<dyn WallClock>>,
    memory: Arc<MemoryBudget>,
    units: Mutex<BTreeMap<(usize, ObjectKey), Arc<TrackedUnit>>>,
    certified_reads: Mutex<BTreeMap<[u8; 16], (Arc<CertifiedRead>, Arc<MemoryReservation>)>>,
    protected_cuts: Mutex<Vec<ProtectedCut>>,
    release_checks: Mutex<BTreeMap<[u8; 32], Arc<CheckedRelease>>>,
}

struct CheckedRelease {
    owner: Arc<dyn PlaintextReleaseCheck>,
    cutoff: DeliveryDeadline,
    _allocation: Arc<MemoryReservation>,
}

struct ProtectedCut {
    view: Arc<HeldView>,
    lease: Arc<ReadLease>,
    _allocation: Arc<MemoryReservation>,
}

impl PlaintextView {
    pub fn new(
        memory: Arc<MemoryBudget>,
        monotonic: Arc<dyn Monotonic>,
        wall: Option<Arc<dyn WallClock>>,
    ) -> Arc<Self> {
        Arc::new(Self {
            monotonic,
            wall,
            memory,
            units: Mutex::new(BTreeMap::new()),
            certified_reads: Mutex::new(BTreeMap::new()),
            protected_cuts: Mutex::new(Vec::new()),
            release_checks: Mutex::new(BTreeMap::new()),
        })
    }

    /// Preserve the first cutoff for this subject through response handoff.
    pub fn track_release_check(
        &self,
        key: [u8; 32],
        owner: Arc<dyn PlaintextReleaseCheck>,
        monotonic: Arc<dyn Monotonic>,
        wall: Arc<dyn WallClock>,
    ) -> rtdb_value::error::Result<()> {
        self.track_release_check_until(key, owner, DeliveryDeadline::answer_window(monotonic, wall))
    }

    pub fn track_release_check_until(
        &self,
        key: [u8; 32],
        owner: Arc<dyn PlaintextReleaseCheck>,
        cutoff: DeliveryDeadline,
    ) -> rtdb_value::error::Result<()> {
        let mut checks = self.release_checks.lock();
        if let std::collections::btree_map::Entry::Vacant(entry) = checks.entry(key) {
            let allocation = self.memory.reserve(512)?;
            entry.insert(Arc::new(CheckedRelease {
                owner,
                cutoff,
                _allocation: allocation,
            }));
        }
        Ok(())
    }

    pub fn track_certified_read(&self, read: &Arc<CertifiedRead>) -> rtdb_value::error::Result<()> {
        let mut reads = self.certified_reads.lock();
        if let std::collections::btree_map::Entry::Vacant(entry) = reads.entry(read.invocation) {
            let charge = self.memory.reserve(256)?;
            entry.insert((read.clone(), charge));
        }
        Ok(())
    }

    /// Keep the exact selected catalog and its deadline with a bounded action reply.
    pub fn track_protected_cut(
        &self,
        view: Arc<HeldView>,
        lease: Arc<ReadLease>,
    ) -> rtdb_value::error::Result<()> {
        let allocation = self.memory.reserve(std::mem::size_of::<ProtectedCut>())?;
        self.protected_cuts.lock().push(ProtectedCut {
            view,
            lease,
            _allocation: allocation,
        });
        Ok(())
    }

    pub fn track(
        &self,
        grant: &Arc<dyn KeyGrantCheck>,
        name: &ObjectKey,
        ctx: &ReadContext,
    ) -> Result<()> {
        self.track_at(grant, name, ctx.lease().cloned())
    }

    fn track_at(
        &self,
        grant: &Arc<dyn KeyGrantCheck>,
        name: &ObjectKey,
        lease: Option<Arc<ReadLease>>,
    ) -> Result<()> {
        let key = (Arc::as_ptr(grant) as *const () as usize, name.clone());
        let mut units = self.units.lock();
        if let Some(unit) = units.get(&key) {
            if let Some(lease) = &lease {
                let mut original = unit.read_lease.lock();
                *original = Some(
                    original
                        .take()
                        .map_or_else(|| lease.clone(), |prior| prior.earlier(lease.clone())),
                );
            }
        } else {
            let bytes = name.as_str().len().saturating_mul(2).saturating_add(512);
            let allocation = self.memory.reserve(bytes).map_err(|_| Error::MemoryLimit {
                requested: bytes,
                limit: self.memory.limit_bytes(),
                retained: self.memory.used_bytes(),
            })?;
            units.insert(
                key,
                Arc::new(TrackedUnit {
                    grant: Arc::clone(grant),
                    name: name.clone(),
                    expires: Mutex::new(None),
                    read_lease: Mutex::new(lease),
                    _allocation: allocation,
                }),
            );
        }
        Ok(())
    }

    pub async fn grant(&self) -> rtdb_value::error::Result<PlaintextDelivery> {
        let (allocation, units) = {
            let units = self.units.lock();
            let element = std::mem::size_of::<Arc<TrackedUnit>>() + std::mem::size_of::<Arc<dyn Send + Sync>>();
            let bytes = units
                .len()
                .saturating_mul(element)
                .saturating_add(std::mem::size_of::<PlaintextDelivery>());
            (self.memory.reserve(bytes)?, units.values().cloned().collect::<Vec<_>>())
        };
        let mut deadline = None;
        let mut holds = Vec::new();
        for unit in units {
            if rtdb_effects::buggify!("delivery::delay_unit_grant") {
                rtdb_effects::yield_now().await;
            }
            let now = self.monotonic.now();
            let wall = self.wall.as_ref().map(|clock| (clock.now(), Arc::clone(clock)));
            let mut cutoff = now.saturating_add(GRANT_WINDOW);
            let read_lease = unit.read_lease.lock().clone();
            if let Some(lease) = &read_lease {
                lease.check()?;
                if let Some(read_cutoff) = now.checked_add(lease.remaining()) {
                    cutoff = cutoff.min(read_cutoff);
                }
            }
            if let Some(provider) = unit.grant.delivery_deadline() {
                cutoff = cutoff.min(provider);
            }
            if cutoff <= now {
                return Err(expired());
            }
            let sampled = DeliveryDeadline::sampled(now, wall, cutoff, Arc::clone(&self.monotonic));
            if !sampled.is_live() { return Err(expired()); }
            let cached = if rtdb_effects::buggify!("delivery::renew_cached_grant") {
                None
            } else {
                unit.expires.lock().clone()
            };
            let expires = match cached
                .filter(|expires| expires.is_live() && expires.instant > now.saturating_add(Duration::from_secs(1)))
            {
                Some(expires) => expires.earlier(&sampled),
                None => {
                    let ctx = ReadContext::foreground().with_lease(read_lease);
                    let check = unit.grant.check_grant(&unit.name, &ctx);
                    let (until, held) = tokio::select! {
                        biased;
                        res = check => res?,
                        () = self.monotonic.sleep_until(cutoff) => return Err(expired()),
                    };
                    let cutoff = sampled.after_check(until).ok_or_else(expired)?;
                    if let Some(held) = held {
                        holds.push(held);
                    } else {
                        *unit.expires.lock() = Some(cutoff.clone());
                    }
                    cutoff
                }
            };
            deadline = Some(deadline.map_or(expires.clone(), |prior: DeliveryDeadline| prior.earlier(&expires)));
        }
        let (_check_charge, checks) = {
            let checks = self.release_checks.lock();
            let charge = self
                .memory
                .reserve(checks.len().saturating_mul(std::mem::size_of::<Arc<CheckedRelease>>()))?;
            (charge, checks.values().cloned().collect::<Vec<_>>())
        };
        for check in checks {
            if !check.cutoff.is_live() {
                return Err(expired());
            }
            tokio::select! {
                biased;
                res = check.owner.require_current() => res?,
                () = self.monotonic.sleep_until(check.cutoff.instant) => return Err(expired()),
            };
            deadline = Some(deadline.map_or_else(|| check.cutoff.clone(), |prior| prior.earlier(&check.cutoff)));
        }
        let certified_reads = self.certified_reads.lock();
        let trace_bytes = self
            .memory
            .reserve(certified_reads.len().saturating_mul(std::mem::size_of::<Arc<CertifiedRead>>()))?;
        let mut delivery = PlaintextDelivery {
            monotonic: Arc::clone(&self.monotonic),
            wall: self.wall.clone(),
            certified_reads: certified_reads.values().map(|(read, _)| read.clone()).collect(),
            _trace_bytes: trace_bytes,
            deadline,
            views: Vec::new(),
            lease: None,
            _holds: holds,
            _allocation: allocation,
        };
        for cut in self.protected_cuts.lock().iter() {
            let charge = self.memory.reserve(std::mem::size_of::<Arc<HeldView>>())?;
            delivery._holds.push(charge);
            delivery = delivery.holding(Arc::clone(&cut.view), Some(Arc::clone(&cut.lease)));
        }
        delivery.check()?;
        Ok(delivery)
    }
}

/// The original object keys needed by a replayed in-memory snapshot.
pub struct PlaintextDependencies {
    units: Vec<Arc<TrackedUnit>>,
    _allocation: Arc<MemoryReservation>,
}

impl PlaintextDependencies {
    pub fn capture(
        view: &PlaintextView,
        memory: &Arc<MemoryBudget>,
    ) -> rtdb_value::error::Result<Self> {
        let units = view.units.lock();
        let bytes = units
            .len()
            .saturating_mul(std::mem::size_of::<Arc<TrackedUnit>>());
        let allocation = memory.reserve(bytes)?;
        let units = units.values().cloned().collect();
        Ok(Self { units, _allocation: allocation })
    }

    pub fn admit(&self, view: &PlaintextView) -> Result<()> {
        for unit in &self.units {
            let lease = unit.read_lease.lock().clone();
            view.track_at(&unit.grant, &unit.name, lease)?;
        }
        Ok(())
    }
}

fn expired() -> rtdb_value::error::Anomaly {
    rtdb_value::error::Anomaly::from_code(
        crate::errors::PLAINTEXT_DELIVERY_EXPIRED,
        "The live unit-key grant expired during answer delivery",
    )
}

pub struct PlaintextDelivery {
    monotonic: Arc<dyn Monotonic>,
    wall: Option<Arc<dyn WallClock>>,
    certified_reads: Vec<Arc<CertifiedRead>>,
    _trace_bytes: Arc<MemoryReservation>,
    deadline: Option<DeliveryDeadline>,
    views: Vec<Arc<HeldView>>,
    lease: Option<Arc<ReadLease>>,
    _holds: Vec<Arc<dyn Send + Sync>>,
    _allocation: Arc<MemoryReservation>,
}

impl PlaintextDelivery {
    pub fn monotonic(&self) -> &Arc<dyn Monotonic> {
        &self.monotonic
    }

    pub fn observe_answer(&self) {
        for read in &self.certified_reads {
            tracing::trace!(stream = %read.stream, epoch = read.epoch, through = read.through, "certified-answer");
        }
    }

    pub fn holding(mut self, view: Arc<HeldView>, lease: Option<Arc<ReadLease>>) -> Self {
        if let Some(lease) = lease {
            self.limit(lease);
        }
        self.views.push(view);
        self
    }

    /// Bounds delivery by the source read's original cutoff after its view has drained.
    pub fn with_read_cutoff(mut self, cutoff: Arc<ReadLease>) -> Self {
        self.limit(cutoff);
        self
    }

    pub fn with_release_hold(mut self, permit: ReleaseHold) -> Self {
        let (deadline, hold, monotonic) = permit.into_parts();
        self.limit(Arc::new(ReadLease::until(deadline, monotonic)));
        self._holds.push(hold);
        self
    }

    fn limit(&mut self, lease: Arc<ReadLease>) {
        let sampled = self.monotonic.now();
        let wall = self.wall.as_ref().map(|clock| (clock.now(), Arc::clone(clock)));
        let cutoff = sampled.checked_add(lease.remaining()).unwrap_or(sampled);
        let cutoff = DeliveryDeadline::sampled(sampled, wall, cutoff, Arc::clone(&self.monotonic));
        self.deadline = Some(self.deadline.take().map_or(cutoff.clone(), |prior| prior.earlier(&cutoff)));
        self.lease = Some(
            self.lease
                .take()
                .map_or_else(|| lease.clone(), |prior| prior.earlier(lease.clone())),
        );
    }

    pub fn is_bounded(&self) -> bool {
        self.deadline.is_some()
    }

    /// The transport deadline a release authority sets: `allowance` from its own clock sample, on this delivery's
    /// clocks. None when this delivery has no wall clock to bound a wall-clock sample by.
    pub fn release_deadline(&self, sampled: Tick, sample: SuspendSample, allowance: Duration) -> Option<DeliveryDeadline> {
        DeliveryDeadline::from_sample(sampled, sample, allowance, Arc::clone(&self.monotonic), self.wall.as_ref())
    }

    pub fn transport_deadline(&self) -> Option<DeliveryDeadline> {
        self.deadline.clone()
    }

    pub fn check(&self) -> rtdb_value::error::Result<()> {
        if let Some(lease) = &self.lease {
            lease.check()?;
        }
        if self.deadline.as_ref().is_some_and(|deadline| !deadline.is_live()) {
            return Err(expired());
        }
        Ok(())
    }

    /// Keeps delivery holds through the final flush. The transport checks the same
    /// original cutoff on every socket handoff while polling this future.
    pub async fn deliver<T>(
        &self,
        release: Option<DeliveryDeadline>,
        handoff_slot: &AnswerHandoff,
        work: impl Future<Output = rtdb_value::error::Result<T>>,
    ) -> rtdb_value::error::Result<T> {
        if rtdb_effects::buggify!("delivery::delay_handoff") {
            rtdb_effects::yield_now().await;
        }
        self.check()?;
        if release.as_ref().is_some_and(|release| !release.is_live()) {
            return Err(expired());
        }
        let deadline = match (self.deadline.clone(), release) {
            (Some(own), Some(release)) => Some(own.earlier(&release)),
            (own, release) => own.or(release),
        };
        let Some(deadline) = deadline else {
            return work.await;
        };
        let instant = deadline.instant;
        let _guard = handoff_slot.enter(Handoff { deadline: deadline.clone(), lease: self.lease.clone() });
        let mut work = std::pin::pin!(work);
        let result = tokio::select! {
            biased;
            res = poll_fn(|cx| {
                if let Err(error) = self.check() {
                    return Poll::Ready(Err(error));
                }
                if !deadline.is_live() {
                    return Poll::Ready(Err(expired()));
                }
                work.as_mut().poll(cx)
            }) => res?,
            () = self.monotonic.sleep_until(instant) => return Err(expired()),
        };
        self.check()?;
        if !deadline.is_live() {
            return Err(expired());
        }
        Ok(result)
    }
}

struct Handoff {
    deadline: DeliveryDeadline,
    lease: Option<Arc<ReadLease>>,
}

/// Explicit per-connection handoff slot connecting a [`DeliveryIo`] socket to active
/// [`PlaintextDelivery::deliver`] / [`DeliveryDeadline::writing`] calls (Pass G §3.2).
#[derive(Clone, Default)]
pub struct AnswerHandoff(Arc<Mutex<Option<Handoff>>>);

impl AnswerHandoff {
    pub fn new() -> Self {
        Self::default()
    }

    #[cfg(test)]
    fn current_deadline(&self) -> Option<DeliveryDeadline> {
        self.0.lock().as_ref().map(|handoff| handoff.deadline.clone())
    }

    fn check(&self) -> io::Result<()> {
        let guard = self.0.lock();
        if let Some(handoff) = guard.as_ref()
            && (!handoff.deadline.is_live()
                || handoff.lease.as_ref().is_some_and(|lease| lease.check().is_err()))
        {
            return Err(handoff_expired());
        }
        Ok(())
    }

    fn enter(&self, handoff: Handoff) -> HandoffGuard<'_> {
        let previous = self.0.lock().replace(handoff);
        HandoffGuard { slot: self, previous }
    }
}

struct HandoffGuard<'a> {
    slot: &'a AnswerHandoff,
    previous: Option<Handoff>,
}

impl Drop for HandoffGuard<'_> {
    fn drop(&mut self) {
        *self.slot.0.lock() = self.previous.take();
    }
}

fn handoff_expired() -> io::Error {
    io::Error::new(io::ErrorKind::TimedOut, "The plaintext delivery grant expired at the socket")
}

/// Checks an explicit answer handoff grant on each write, including writes resumed inside a buffered protocol or TLS flush.
pub struct DeliveryIo<W> {
    io: W,
    handoff: AnswerHandoff,
}

impl<W> DeliveryIo<W> {
    pub fn new(io: W, handoff: AnswerHandoff) -> Self {
        Self { io, handoff }
    }
    pub fn get_ref(&self) -> &W {
        &self.io
    }
    pub fn handoff(&self) -> &AnswerHandoff {
        &self.handoff
    }
}

impl<W: AsyncRead + Unpin> AsyncRead for DeliveryIo<W> {
    fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, bytes: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_read(cx, bytes)
    }
}

impl<W: AsyncWrite + Unpin> AsyncWrite for DeliveryIo<W> {
    fn poll_write(mut self: Pin<&mut Self>, cx: &mut Context<'_>, bytes: &[u8]) -> Poll<io::Result<usize>> {
        self.handoff.check()?;
        Pin::new(&mut self.io).poll_write(cx, bytes)
    }

    fn is_write_vectored(&self) -> bool {
        self.io.is_write_vectored()
    }

    fn poll_write_vectored(mut self: Pin<&mut Self>, cx: &mut Context<'_>, bytes: &[IoSlice<'_>]) -> Poll<io::Result<usize>> {
        self.handoff.check()?;
        Pin::new(&mut self.io).poll_write_vectored(cx, bytes)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.handoff.check()?;
        Pin::new(&mut self.io).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.handoff.check()?;
        Pin::new(&mut self.io).poll_shutdown(cx)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};

    use super::*;

    struct AvailableKey;

    #[async_trait::async_trait]
    impl KeyGrantCheck for AvailableKey {
        async fn check_grant(&self, _: &ObjectKey, _: &ReadContext) -> Result<(Option<Tick>, Option<Arc<dyn Send + Sync>>)> {
            Ok((None, None))
        }
    }

    #[test]
    fn the_release_hold_preserves_the_original_deadline_and_retains_its_hold() {
        struct PanicMonotonic;
        impl Monotonic for PanicMonotonic {
            fn now(&self) -> Tick { panic!("a permit carries the admitted cutoff") }
            fn sleep_until(&self, _: Tick) -> logkeeper_contract::effects::Pause<'_> { panic!("a permit carries the admitted cutoff") }
            fn yield_now(&self) -> logkeeper_contract::effects::Pause<'_> { panic!("a permit carries the admitted cutoff") }
            fn cooperate(&self) -> logkeeper_contract::effects::Pause<'_> { panic!("a permit carries the admitted cutoff") }
        }

        let hold = Arc::new(());
        let retained = Arc::downgrade(&hold);
        let deadline = rtdb_effects::system::monotonic().now();
        let permit = ReleaseHold::new(deadline, hold, Arc::new(PanicMonotonic));
        let (observed, held, _) = permit.into_parts();
        assert_eq!(observed, deadline);
        assert!(retained.upgrade().is_some());
        drop(held);
        assert!(retained.upgrade().is_none());
    }

    #[test]
    fn an_answer_window_closes_on_the_runtime_clock() {
        let det = rtdb_effects::deterministic::DeterministicEffects::new(
            rtdb_effects::deterministic::Seed(1),
            rtdb_effects::deterministic::FaultPlan::empty(),
        ).unwrap();
        let monotonic = Arc::clone(det.effects().monotonic());
        let wall = Arc::clone(det.effects().wall());
        det.block_on(async move {
            let window = DeliveryDeadline::answer_window(Arc::clone(&monotonic), wall);
            let mut fewer = window.clone();
            fewer.wall = None;
            assert!(fewer.covers(&window));
            assert!(!window.covers(&fewer));
            let mut other = window.clone();
            other.through_suspend.end = Duration::MAX;
            assert!(!other.covers(&fewer) && !fewer.covers(&other));
            assert!(window.covers(&other.earlier(&fewer)));
            let almost = monotonic.now().saturating_add(GRANT_WINDOW - Duration::from_millis(1));
            monotonic.sleep_until(almost).await;
            assert!(window.is_live());
            monotonic.sleep_until(almost.saturating_add(Duration::from_millis(1))).await;
            assert!(!window.is_live(), "the wall half cannot keep a window open past its runtime half");
            let handoff = AnswerHandoff::new();
            assert!(window.writing(&handoff, async { Ok(()) }).await.is_err());
        });
    }

    /// A view with no wall clock (a resolver's or a detached statement's) is still bounded in real time: a host suspend
    /// stops the scheduling clock but moves the port's suspend-counting clock past the window. Control: without the
    /// suspend the window stays open.
    #[test]
    fn a_window_without_a_wall_clock_closes_across_a_host_suspend() {
        struct Suspending {
            ticks: Arc<dyn Monotonic>,
            suspended_ms: AtomicU64,
        }
        impl Monotonic for Suspending {
            fn now(&self) -> Tick { self.ticks.now() }
            fn sleep_until(&self, deadline: Tick) -> logkeeper_contract::effects::Pause<'_> { self.ticks.sleep_until(deadline) }
            fn yield_now(&self) -> logkeeper_contract::effects::Pause<'_> { self.ticks.yield_now() }
            fn cooperate(&self) -> logkeeper_contract::effects::Pause<'_> { self.ticks.cooperate() }
            fn through_suspend(&self) -> Option<Duration> {
                Some(Duration::from_millis(self.suspended_ms.load(Ordering::SeqCst)))
            }
        }

        let ticks = rtdb_effects::system::monotonic();
        let suspending = Arc::new(Suspending { ticks: Arc::clone(&ticks), suspended_ms: AtomicU64::new(0) });
        let monotonic: Arc<dyn Monotonic> = suspending.clone();
        let now = monotonic.now();
        let window = DeliveryDeadline::sampled(now, None, now.saturating_add(GRANT_WINDOW), Arc::clone(&monotonic));
        assert!(window.is_live());
        suspending.suspended_ms.store(5_000, Ordering::SeqCst);
        assert!(window.clone().after_check(Some(now.saturating_add(Duration::from_secs(5)))).is_none());
        assert!(window.clone().after_check(Some(now.saturating_add(Duration::from_secs(6)))).is_some());
        suspending.suspended_ms.store(u64::try_from(GRANT_WINDOW.as_millis()).unwrap(), Ordering::SeqCst);
        assert!(monotonic.now() < window.instant(), "the scheduling clock did not move");
        assert!(!window.is_live(), "the suspend closed the window");
    }

    /// Scenario 2 (Phase 20): the origin's keeper witness already places the deadline in the past. The hop judges the
    /// carried witness and refuses; it reads no wall clock at all. A hop whose witness lost its ceiling to the timestamp
    /// range is refused too (`Relay.dropped_witness_refused`).
    #[test]
    fn a_relayed_answer_past_its_keeper_deadline_is_refused_whatever_the_wall_clock_says() {
        let det = rtdb_effects::deterministic::DeterministicEffects::new(
            rtdb_effects::deterministic::Seed(2),
            rtdb_effects::deterministic::FaultPlan::empty(),
        ).unwrap();
        let monotonic = Arc::clone(det.effects().monotonic());
        let anchor = RelayAnchor::sample(&monotonic);
        let late = RelayWitness { floor_us: 40_000_000, ceiling_us: 41_000_000, deadline_us: 35_000_000 };
        assert!(DeliveryDeadline::relayed(&late, &anchor, Arc::clone(&monotonic)).is_none());
        let unbounded = RelayWitness { floor_us: 0, ceiling_us: i64::MAX, deadline_us: i64::MAX };
        assert!(DeliveryDeadline::relayed(&unbounded, &anchor, Arc::clone(&monotonic)).is_none());
        let fresh = RelayWitness { floor_us: 0, ceiling_us: 0, deadline_us: 3_000_000 };
        let cutoff = DeliveryDeadline::relayed(&fresh, &anchor, monotonic).unwrap();
        assert!(cutoff.wall.is_none() && !cutoff.through_suspend.is_empty(), "a relayed cutoff is monotonic-only");
    }

    /// History 3: a relayed cutoff has no wall arm, so it keeps the suspend-counting arm in its place. A host suspend
    /// that stops the scheduling clock still closes it, and a port that cannot count a suspend relays nothing (the
    /// wall arm it replaces counted one). Control: without the suspend the cutoff stays open.
    #[tokio::test]
    async fn a_relayed_cutoff_is_monotonic_only_and_closes_across_a_host_suspend() {
        struct Suspending {
            ticks: Arc<dyn Monotonic>,
            suspended_ms: AtomicU64,
            counts_suspend: bool,
        }
        impl Monotonic for Suspending {
            fn now(&self) -> Tick { self.ticks.now() }
            fn sleep_until(&self, deadline: Tick) -> logkeeper_contract::effects::Pause<'_> { self.ticks.sleep_until(deadline) }
            fn yield_now(&self) -> logkeeper_contract::effects::Pause<'_> { self.ticks.yield_now() }
            fn cooperate(&self) -> logkeeper_contract::effects::Pause<'_> { self.ticks.cooperate() }
            fn through_suspend(&self) -> Option<Duration> {
                self.counts_suspend.then(|| Duration::from_millis(self.suspended_ms.load(Ordering::SeqCst)))
            }
        }

        let ticks = rtdb_effects::system::monotonic();
        let wire = RelayWitness { floor_us: 0, ceiling_us: 0, deadline_us: i64::MAX };
        let suspending = Arc::new(Suspending { ticks: Arc::clone(&ticks), suspended_ms: AtomicU64::new(0), counts_suspend: true });
        let monotonic: Arc<dyn Monotonic> = suspending.clone();
        let anchor = RelayAnchor::sample(&monotonic);
        let cutoff = DeliveryDeadline::relayed(&wire, &anchor, Arc::clone(&monotonic)).unwrap();
        let replacement: Arc<dyn Monotonic> =
            Arc::new(Suspending { ticks: Arc::clone(&ticks), suspended_ms: AtomicU64::new(0), counts_suspend: true });
        assert!(DeliveryDeadline::relayed(&wire, &anchor, Arc::clone(&replacement)).is_none());
        let foreign = DeliveryDeadline::relayed_window(replacement).unwrap();
        assert!(!cutoff.covers(&foreign));
        assert!(!cutoff.earlier(&foreign).is_live());
        suspending.suspended_ms.store(5, Ordering::SeqCst);
        let later = DeliveryDeadline::relayed(&wire, &anchor, Arc::clone(&monotonic)).unwrap();
        suspending.suspended_ms.store(4, Ordering::SeqCst);
        assert!(cutoff.is_live());
        for regressed in [later.clone(), cutoff.earlier(&later), later.earlier(&cutoff)] {
            assert!(!regressed.is_live());
            assert!(regressed.relay_witness(0, 0).is_none());
        }
        let window = DeliveryDeadline::relayed_window(Arc::clone(&monotonic)).unwrap();
        assert!(cutoff.is_live() && window.is_live());
        assert!(cutoff.wall.is_none() && window.wall.is_none());
        let view = PlaintextView::new(MemoryBudget::new(64 << 10), Arc::clone(&monotonic), None);
        let grant = view.grant().await.unwrap();
        let handoff = AnswerHandoff::new();
        let result = grant.deliver(Some(cutoff.clone()), &handoff, async {
            suspending.suspended_ms.store(4 + u64::try_from(GRANT_WINDOW.as_millis()).unwrap(), Ordering::SeqCst);
            Ok(())
        }).await;
        assert!(result.is_err());
        assert!(handoff.current_deadline().is_none());
        assert!(monotonic.now() < cutoff.instant(), "the scheduling clock did not move");
        assert!(!cutoff.is_live() && !window.is_live(), "the suspend closed both relayed cutoffs");

        let blind: Arc<dyn Monotonic> =
            Arc::new(Suspending { ticks, suspended_ms: AtomicU64::new(0), counts_suspend: false });
        assert!(DeliveryDeadline::relayed(&wire, &RelayAnchor::sample(&blind), Arc::clone(&blind)).is_none());
        let missing = RelayAnchor::sample(&blind);
        assert!(DeliveryDeadline::relayed(&wire, &missing, Arc::clone(&monotonic)).is_none());
        let tick = blind.now();
        assert!(!DeliveryDeadline::sampled(tick, None, tick.saturating_add(GRANT_WINDOW), Arc::clone(&blind)).is_live());
        let wall = rtdb_effects::system::wall();
        assert!(DeliveryDeadline::from_clock_sample(tick, wall.now(), GRANT_WINDOW, Arc::clone(&blind), wall).is_none());
        assert!(DeliveryDeadline::relayed_window(blind).is_none());
    }

    #[test]
    fn a_relayed_cutoff_counts_the_carried_window_at_the_slowest_clock_rate() {
        let det = rtdb_effects::deterministic::DeterministicEffects::new(
            rtdb_effects::deterministic::Seed(3),
            rtdb_effects::deterministic::FaultPlan::empty(),
        ).unwrap();
        let monotonic = Arc::clone(det.effects().monotonic());
        det.block_on(async move {
            let before = monotonic.now();
            let anchor = RelayAnchor::sample(&monotonic);
            let wire = RelayWitness { floor_us: 0, ceiling_us: 0, deadline_us: 3_000_000 };
            let window = DeliveryDeadline::relayed(&wire, &anchor, Arc::clone(&monotonic)).unwrap();
            assert!(window.instant() <= before.saturating_add(Duration::from_secs(2)));
            assert!(window.instant() > before.saturating_add(Duration::from_secs(1)));
            monotonic.sleep(Duration::from_secs(1)).await;
            let later = DeliveryDeadline::relayed(&wire, &anchor, Arc::clone(&monotonic)).unwrap();
            assert!(later.instant() <= before.saturating_add(Duration::from_secs(2)), "the hop's elapsed count is carried");
            monotonic.sleep(Duration::from_secs(1)).await;
            assert!(DeliveryDeadline::relayed(&wire, &anchor, Arc::clone(&monotonic)).is_none());
            let open = RelayWitness { floor_us: 0, ceiling_us: 0, deadline_us: i64::MAX };
            let capped = DeliveryDeadline::relayed(&open, &RelayAnchor::sample(&monotonic), Arc::clone(&monotonic)).unwrap();
            assert!(capped.instant() <= monotonic.now().saturating_add(GRANT_WINDOW));
        });
    }

    #[test]
    fn an_origin_caps_its_wire_deadline_from_the_keeper_floor_within_its_own_window() {
        let det = rtdb_effects::deterministic::DeterministicEffects::new(
            rtdb_effects::deterministic::Seed(4),
            rtdb_effects::deterministic::FaultPlan::empty(),
        ).unwrap();
        let monotonic = Arc::clone(det.effects().monotonic());
        let wall = Arc::clone(det.effects().wall());
        let window = DeliveryDeadline::answer_window(Arc::clone(&monotonic), wall);
        let wire = window.relay_witness(10, 12).unwrap();
        let anchor = RelayAnchor::sample(&monotonic);
        assert!(DeliveryDeadline::relayed(&wire, &anchor, Arc::clone(&monotonic)).is_some());
        let consumed = window.relay_witness(10, wire.deadline_us).unwrap();
        assert_eq!(consumed.deadline_us, wire.deadline_us);
        assert!(DeliveryDeadline::relayed(&consumed, &anchor, monotonic).is_none());
        assert_eq!((wire.floor_us, wire.ceiling_us), (10, 12));
        assert!(wire.deadline_us > 10 && wire.deadline_us <= 10 + i64::try_from(GRANT_WINDOW.as_micros()).unwrap());
    }

    #[tokio::test]
    async fn detached_reply_spends_dependencies_of_the_replayed_snapshot() {
        let memory = MemoryBudget::new(64 << 10);
        let original = PlaintextView::new(memory.clone(), rtdb_effects::system::monotonic(), Some(rtdb_effects::system::wall()));
        let key: Arc<dyn KeyGrantCheck> = Arc::new(AvailableKey);
        let name = ObjectKey::new("tables/data").unwrap();
        let ctx = ReadContext::foreground();
        original.track(&key, &name, &ctx).unwrap();
        let dependencies = PlaintextDependencies::capture(&original, &memory).unwrap();

        let reply = PlaintextView::new(memory.clone(), rtdb_effects::system::monotonic(), Some(rtdb_effects::system::wall()));
        let reply_for_task = Arc::clone(&reply);
        tokio::spawn(async move { dependencies.admit(&reply_for_task).unwrap() })
            .await
            .unwrap();
        assert!(reply.grant().await.unwrap().is_bounded());
    }

    #[tokio::test]
    async fn socket_write_checks_again_after_work_runs_in_the_same_poll() {
        use tokio::io::AsyncWriteExt;

        let view = PlaintextView::new(MemoryBudget::new(64 << 10), rtdb_effects::system::monotonic(), Some(rtdb_effects::system::wall()));
        let now = Arc::new(AtomicI64::new(0));
        let clock: Arc<dyn Fn() -> i64 + Send + Sync> = {
            let now = now.clone();
            Arc::new(move || now.load(Ordering::Relaxed))
        };
        let lease = Arc::new(ReadLease::new(10_000_000, clock));
        let grant = view.grant().await.unwrap().holding(HeldView::new(Arc::new(())), Some(lease));
        let handoff = AnswerHandoff::new();
        let mut bytes = Vec::new();
        let error = grant
            .deliver(None, &handoff, async {
                now.store(10_000_000, Ordering::Relaxed);
                let error = DeliveryIo::new(&mut bytes, handoff.clone()).write_all(b"plaintext").await.unwrap_err();
                assert_eq!(error.kind(), io::ErrorKind::TimedOut);
                Err::<(), _>(expired())
            })
            .await
            .unwrap_err();
        assert_eq!(error.code.name, "rtdb.storage/plaintext-delivery-expired");
        assert!(bytes.is_empty());
        assert!(handoff.current_deadline().is_none(), "dropping delivery guard clears the handoff slot");
    }

    #[tokio::test]
    async fn buffered_plaintext_cannot_renew_past_its_read_lease() {
        let memory = MemoryBudget::new(64 << 10);
        let view = PlaintextView::new(memory, rtdb_effects::system::monotonic(), Some(rtdb_effects::system::wall()));
        let key: Arc<dyn KeyGrantCheck> = Arc::new(AvailableKey);
        let name = ObjectKey::new("table/data").unwrap();
        let now = Arc::new(AtomicI64::new(0));
        let clock = {
            let now = Arc::clone(&now);
            Arc::new(move || now.load(Ordering::Relaxed))
        };
        let lease = Arc::new(ReadLease::new(5_000_000, clock));
        let ctx = ReadContext::foreground().with_lease(Some(lease));
        view.track(&key, &name, &ctx).unwrap();
        assert!(view.grant().await.unwrap().is_bounded());

        now.store(5_000_000, Ordering::Relaxed);
        assert!(view.grant().await.is_err());
    }
}
