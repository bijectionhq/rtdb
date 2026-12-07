//! Plaintext delivery deadlines, release checks, and transport handoff enforcement (Pass L §3.3, §4, X13).
//!
//! Absorbs `rtdb-keys::plaintext_delivery` and `rtdb-unit-store::sealing::delivery` into the unit crate's
//! single delivery module. Pass N relays [`DeliveryDeadline`] to gateways as `AnswerDeadline`.

use std::{
    collections::BTreeMap,
    future::{Future, poll_fn},
    io::{self, IoSlice},
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use parking_lot::Mutex;
use rtdb_blob::{error::Error, key::ObjectKey, error::Result};
use rtdb_budget::{
    memory::{MemoryBudget, MemoryReservation},
    runtime::HostClock,
};
use rtdb_observe::storage_trace::CertifiedRead;
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    time::Instant,
};

use crate::{HeldView, IoRegion, ReadLease};

/// Sample before consulting the key owner. An issuer cannot extend this window
/// by delaying its reply or by reusing a successful earlier read.
const GRANT_WINDOW: Duration = Duration::from_secs(30);

pub const PLAINTEXT_DELIVERY_WINDOW: Duration = GRANT_WINDOW;

/// The authority that still owns plaintext at delivery (moved from `rtdb-keys::plaintext_delivery`).
pub trait PlaintextReleaseCheck: Send + Sync {
    fn require_current(&self) -> Pin<Box<dyn Future<Output = rtdb_value::error::Result<()>> + Send + '_>>;
}

/// Holds an admitted read through the next transport handoff (moved from `rtdb-keys::plaintext_delivery`).
pub struct ReleasePermit {
    deadline: std::time::Instant,
    hold: Arc<dyn Send + Sync>,
    clock: &'static dyn HostClock,
}

impl ReleasePermit {
    pub fn new(
        deadline: std::time::Instant,
        hold: impl Send + Sync + 'static,
        clock: &'static dyn HostClock,
    ) -> Self {
        Self { deadline, hold: Arc::new(hold), clock }
    }

    pub fn into_parts(self) -> (std::time::Instant, Arc<dyn Send + Sync>, &'static dyn HostClock) {
        (self.deadline, self.hold, self.clock)
    }
}

pub fn erased_under_view() -> rtdb_value::error::Anomaly {
    rtdb_value::error::Anomaly::new(
        rtdb_value::error::AnomalyCategory::NotFound,
        "rtdb/erased-under-view",
        "The view requires an erased key generation",
    )
}

/// A fixed transport cutoff checked by both the scheduling and wall clocks on this host.
#[derive(Clone, Copy)]
pub struct DeliveryDeadline {
    instant: Instant,
    wall: SystemTime,
    clock: &'static dyn HostClock,
}

impl DeliveryDeadline {
    fn sampled(now: Instant, wall: SystemTime, until: Instant, clock: &'static dyn HostClock) -> Self {
        Self {
            instant: until,
            wall: wall.checked_add(until.saturating_duration_since(now)).unwrap_or(wall),
            clock,
        }
    }

    /// Bound a transport by the allowance at one original clock sample.
    pub fn from_clock_sample(
        instant: Instant,
        wall: SystemTime,
        allowance: Duration,
        clock: &'static dyn HostClock,
    ) -> Option<Self> {
        Some(Self {
            instant: instant.checked_add(allowance)?,
            wall: wall.checked_add(allowance)?,
            clock,
        })
    }

    pub fn answer_window(clock: &'static dyn HostClock) -> Self {
        let now = Instant::from_std(clock.runtime_now());
        Self::sampled(now, clock.wall_now(), now + GRANT_WINDOW, clock)
    }

    pub fn earlier(self, other: Self) -> Self {
        Self {
            instant: self.instant.min(other.instant),
            wall: self.wall.min(other.wall),
            clock: self.clock,
        }
    }

    pub fn covers(self, other: Self) -> bool {
        self.instant >= other.instant && self.wall >= other.wall
    }

    pub fn is_live(self) -> bool {
        Instant::from_std(self.clock.runtime_now()) < self.instant && self.clock.wall_now() < self.wall
    }

    pub fn instant(self) -> Instant {
        self.instant
    }

    pub fn wire_nanos(self) -> Option<u64> {
        self.wall.duration_since(UNIX_EPOCH).ok()?.as_nanos().try_into().ok()
    }

    pub fn from_wire_nanos(until: u64, clock: &'static dyn HostClock) -> Option<Self> {
        let now = Instant::from_std(clock.runtime_now());
        let wall = UNIX_EPOCH.checked_add(Duration::from_nanos(until))?;
        let remaining = wall.duration_since(clock.wall_now()).ok()?.min(GRANT_WINDOW);
        if remaining.is_zero() {
            return None;
        }
        Some(Self { instant: now.checked_add(remaining)?, wall, clock })
    }

    pub async fn writing<T>(self, work: impl Future<Output = io::Result<T>>) -> io::Result<T> {
        if !self.is_live() {
            return Err(handoff_expired());
        }
        let handoff = Handoff { deadline: self, lease: None };
        let result = tokio::time::timeout_at(self.instant, ANSWER_HANDOFF.scope(handoff, work))
            .await
            .map_err(|_| handoff_expired())??;
        if !self.is_live() {
            return Err(handoff_expired());
        }
        Ok(result)
    }
}

tokio::task_local! {
    static PLAINTEXT_VIEWS: Arc<[Arc<PlaintextView>]>;
    static ANSWER_HANDOFF: Handoff;
}

/// Passive key-grant port checked at plaintext answer delivery time.
#[async_trait::async_trait]
pub trait KeyGrantCheck: Send + Sync {
    async fn check_grant(&self, key: &ObjectKey) -> Result<(Option<Instant>, Option<Arc<dyn Send + Sync>>)>;
    fn delivery_deadline(&self) -> Option<Instant> {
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
    clock: &'static dyn HostClock,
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
    pub fn new(memory: Arc<MemoryBudget>, clock: &'static dyn HostClock) -> Arc<Self> {
        Arc::new(Self {
            clock,
            memory,
            units: Mutex::new(BTreeMap::new()),
            certified_reads: Mutex::new(BTreeMap::new()),
            protected_cuts: Mutex::new(Vec::new()),
            release_checks: Mutex::new(BTreeMap::new()),
        })
    }

    pub async fn reading<F: Future>(self: &Arc<Self>, work: F) -> F::Output {
        let work = Box::pin(work);
        let mut views = PLAINTEXT_VIEWS
            .try_with(|views| views.to_vec())
            .unwrap_or_default();
        if views.iter().any(|view| Arc::ptr_eq(self, view)) {
            return work.await;
        }
        views.push(Arc::clone(self));
        PLAINTEXT_VIEWS.scope(views.into(), work).await
    }

    pub(crate) fn inherit<F: Future>(work: F) -> impl Future<Output = F::Output> {
        let views = PLAINTEXT_VIEWS.try_with(Arc::clone).ok();
        async move {
            match views {
                Some(views) => PLAINTEXT_VIEWS.scope(views, work).await,
                None => work.await,
            }
        }
    }

    /// Preserve the first cutoff for this subject through response handoff.
    pub fn track_release_check(
        key: [u8; 32],
        owner: Arc<dyn PlaintextReleaseCheck>,
        clock: &'static dyn HostClock,
    ) -> rtdb_value::error::Result<()> {
        Self::track_release_check_until(key, owner, DeliveryDeadline::answer_window(clock))
    }

    pub fn track_release_check_until(
        key: [u8; 32],
        owner: Arc<dyn PlaintextReleaseCheck>,
        cutoff: DeliveryDeadline,
    ) -> rtdb_value::error::Result<()> {
        PLAINTEXT_VIEWS
            .try_with(|views| {
                for view in views.iter() {
                    let mut checks = view.release_checks.lock();
                    if let std::collections::btree_map::Entry::Vacant(entry) = checks.entry(key) {
                        let allocation = view.memory.reserve(512)?;
                        entry.insert(Arc::new(CheckedRelease {
                            owner: Arc::clone(&owner),
                            cutoff,
                            _allocation: allocation,
                        }));
                    }
                }
                Ok(())
            })
            .unwrap_or(Ok(()))
    }

    pub fn has_delivery_scope() -> bool {
        PLAINTEXT_VIEWS.try_with(|views| !views.is_empty()).unwrap_or(false)
    }

    pub fn track_certified_read(read: &Arc<CertifiedRead>) -> rtdb_value::error::Result<()> {
        PLAINTEXT_VIEWS
            .try_with(|views| {
                for view in views.iter() {
                    let mut reads = view.certified_reads.lock();
                    if let std::collections::btree_map::Entry::Vacant(entry) = reads.entry(read.invocation) {
                        let charge = view.memory.reserve(256)?;
                        entry.insert((read.clone(), charge));
                    }
                }
                Ok(())
            })
            .unwrap_or(Ok(()))
    }

    /// Keep the exact selected catalog and its deadline with a bounded action reply.
    pub fn track_protected_cut(view: Arc<HeldView>, lease: Arc<ReadLease>) -> rtdb_value::error::Result<()> {
        PLAINTEXT_VIEWS
            .try_with(|views| {
                for owner in views.iter() {
                    let allocation = owner.memory.reserve(std::mem::size_of::<ProtectedCut>())?;
                    owner.protected_cuts.lock().push(ProtectedCut {
                        view: Arc::clone(&view),
                        lease: Arc::clone(&lease),
                        _allocation: allocation,
                    });
                }
                Ok(())
            })
            .unwrap_or(Ok(()))
    }

    pub fn track(grant: &Arc<dyn KeyGrantCheck>, name: &ObjectKey) -> Result<()> {
        Self::track_at(grant, name, IoRegion::current_read_lease())
    }

    fn track_at(grant: &Arc<dyn KeyGrantCheck>, name: &ObjectKey, lease: Option<Arc<ReadLease>>) -> Result<()> {
        let tracked = PLAINTEXT_VIEWS.try_with(|views| {
            for view in views.iter() {
                let key = (Arc::as_ptr(grant) as *const () as usize, name.clone());
                let mut units = view.units.lock();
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
                    let allocation = view.memory.reserve(bytes).map_err(|_| Error::MemoryLimit {
                        requested: bytes,
                        limit: view.memory.limit_bytes(),
                        retained: view.memory.used_bytes(),
                    })?;
                    units.insert(
                        key,
                        Arc::new(TrackedUnit {
                            grant: Arc::clone(grant),
                            name: name.clone(),
                            expires: Mutex::new(None),
                            read_lease: Mutex::new(lease.clone()),
                            _allocation: allocation,
                        }),
                    );
                }
            }
            Ok(())
        });
        tracked.unwrap_or(Ok(()))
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
            let now = Instant::from_std(self.clock.runtime_now());
            let wall = self.clock.wall_now();
            let mut cutoff = now + GRANT_WINDOW;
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
            let sampled = DeliveryDeadline::sampled(now, wall, cutoff, self.clock);
            let cached = *unit.expires.lock();
            let expires = match cached
                .filter(|expires| expires.is_live() && expires.instant > now + Duration::from_secs(1))
            {
                Some(expires) => expires.earlier(sampled),
                None => {
                    let check = IoRegion::leased(read_lease, unit.grant.check_grant(&unit.name));
                    let (until, held) = tokio::time::timeout_at(cutoff, check)
                        .await
                        .map_err(|_| expired())??;
                    let cutoff = until.map_or(sampled, |until| {
                        DeliveryDeadline::sampled(now, wall, until.min(cutoff), self.clock)
                    });
                    if let Some(held) = held {
                        holds.push(held);
                    } else {
                        *unit.expires.lock() = Some(cutoff);
                    }
                    cutoff
                }
            };
            deadline = Some(deadline.map_or(expires, |prior: DeliveryDeadline| prior.earlier(expires)));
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
            tokio::time::timeout_at(check.cutoff.instant, check.owner.require_current())
                .await
                .map_err(|_| expired())??;
            deadline = Some(deadline.map_or(check.cutoff, |prior| prior.earlier(check.cutoff)));
        }
        let certified_reads = self.certified_reads.lock();
        let trace_bytes = self
            .memory
            .reserve(certified_reads.len().saturating_mul(std::mem::size_of::<Arc<CertifiedRead>>()))?;
        let mut delivery = PlaintextDelivery {
            clock: self.clock,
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

/// The caller's delivery scopes travel with an asynchronous read request.
pub struct PlaintextScopes(Arc<[Arc<PlaintextView>]>);

impl PlaintextScopes {
    pub fn capture() -> Self {
        Self(PLAINTEXT_VIEWS.try_with(Arc::clone).unwrap_or_default())
    }

    pub async fn reading<F: Future>(self, work: F) -> F::Output {
        PLAINTEXT_VIEWS.scope(self.0, work).await
    }
}

/// The original object keys needed by a replayed in-memory snapshot.
pub struct PlaintextDependencies {
    units: Vec<Arc<TrackedUnit>>,
    _allocation: Arc<MemoryReservation>,
}

impl PlaintextDependencies {
    pub fn capture(memory: &Arc<MemoryBudget>) -> rtdb_value::error::Result<Self> {
        let view = PLAINTEXT_VIEWS.try_with(|views| views.last().cloned()).ok().flatten();
        let units = view.as_ref().map(|view| view.units.lock());
        let bytes = units
            .as_ref()
            .map_or(0, |units| units.len())
            .saturating_mul(std::mem::size_of::<Arc<TrackedUnit>>());
        let allocation = memory.reserve(bytes)?;
        let units = units.map_or_else(Vec::new, |units| units.values().cloned().collect());
        Ok(Self { units, _allocation: allocation })
    }

    pub fn admit(&self) -> Result<()> {
        for unit in &self.units {
            let lease = unit.read_lease.lock().clone();
            PlaintextView::track_at(&unit.grant, &unit.name, lease)?;
        }
        Ok(())
    }
}

fn expired() -> rtdb_value::error::Anomaly {
    rtdb_value::error::Anomaly::new(
        rtdb_value::error::AnomalyCategory::Unavailable,
        "rtdb.storage/plaintext-delivery-expired",
        "The live unit-key grant expired during answer delivery",
    )
    .with_kind(rtdb_value::error::AnomalyKind::ReadExpired)
}

pub struct PlaintextDelivery {
    clock: &'static dyn HostClock,
    certified_reads: Vec<Arc<CertifiedRead>>,
    _trace_bytes: Arc<MemoryReservation>,
    deadline: Option<DeliveryDeadline>,
    views: Vec<Arc<HeldView>>,
    lease: Option<Arc<ReadLease>>,
    _holds: Vec<Arc<dyn Send + Sync>>,
    _allocation: Arc<MemoryReservation>,
}

impl PlaintextDelivery {
    pub fn observe_answer(&self) {
        let Some(trace) = rtdb_observe::storage_trace::trace() else { return };
        for read in &self.certified_reads {
            trace.certified_answer(read);
        }
    }

    pub fn holding(mut self, view: Arc<HeldView>, lease: Option<Arc<ReadLease>>) -> Self {
        if let Some(lease) = lease {
            self.limit(lease);
        }
        self.views.push(view);
        self
    }

    pub fn with_release_permit(mut self, permit: ReleasePermit) -> Self {
        let (deadline, hold, clock) = permit.into_parts();
        self.limit(Arc::new(ReadLease::until(deadline, clock)));
        self._holds.push(hold);
        self
    }

    fn limit(&mut self, lease: Arc<ReadLease>) {
        let sampled = Instant::from_std(self.clock.runtime_now());
        let wall = self.clock.wall_now();
        let cutoff = sampled.checked_add(lease.remaining()).unwrap_or(sampled);
        let cutoff = DeliveryDeadline::sampled(sampled, wall, cutoff, self.clock);
        self.deadline = Some(self.deadline.map_or(cutoff, |prior| prior.earlier(cutoff)));
        self.lease = Some(
            self.lease
                .take()
                .map_or_else(|| lease.clone(), |prior| prior.earlier(lease.clone())),
        );
    }

    pub fn is_bounded(&self) -> bool {
        self.deadline.is_some()
    }

    pub fn transport_deadline(&self) -> Option<DeliveryDeadline> {
        self.deadline
    }

    pub fn check(&self) -> rtdb_value::error::Result<()> {
        if let Some(lease) = &self.lease {
            lease.check()?;
        }
        if self.deadline.is_some_and(|deadline| !deadline.is_live()) {
            return Err(expired());
        }
        Ok(())
    }

    /// Keeps delivery holds through the final flush. The transport checks the same
    /// original cutoff on every socket handoff while polling this future.
    pub async fn deliver<T>(
        &self,
        work: impl Future<Output = rtdb_value::error::Result<T>>,
    ) -> rtdb_value::error::Result<T> {
        self.check()?;
        let Some(deadline) = self.deadline else {
            return work.await;
        };
        let handoff = Handoff { deadline, lease: self.lease.clone() };
        let mut work = std::pin::pin!(work);
        let result = tokio::time::timeout_at(
            deadline.instant,
            ANSWER_HANDOFF.scope(
                handoff,
                poll_fn(|cx| {
                    if let Err(error) = self.check() {
                        return Poll::Ready(Err(error));
                    }
                    work.as_mut().poll(cx)
                }),
            ),
        )
        .await
        .map_err(|_| expired())??;
        self.check()?;
        Ok(result)
    }
}

struct Handoff {
    deadline: DeliveryDeadline,
    lease: Option<Arc<ReadLease>>,
}

pub fn current_delivery_deadline() -> Option<DeliveryDeadline> {
    ANSWER_HANDOFF.try_with(|handoff| handoff.deadline).ok()
}

fn handoff_expired() -> io::Error {
    io::Error::new(io::ErrorKind::TimedOut, "The plaintext delivery grant expired at the socket")
}

fn check_handoff() -> io::Result<()> {
    ANSWER_HANDOFF
        .try_with(|handoff| {
            if !handoff.deadline.is_live()
                || handoff.lease.as_ref().is_some_and(|lease| lease.check().is_err())
            {
                return Err(handoff_expired());
            }
            Ok(())
        })
        .unwrap_or(Ok(()))
}

/// Checks a scoped answer grant on each write, including writes resumed inside a buffered protocol or TLS flush.
pub struct DeliveryIo<W>(W);

impl<W> DeliveryIo<W> {
    pub fn new(io: W) -> Self {
        Self(io)
    }
    pub fn get_ref(&self) -> &W {
        &self.0
    }
}

impl<W: AsyncRead + Unpin> AsyncRead for DeliveryIo<W> {
    fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, bytes: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_read(cx, bytes)
    }
}

impl<W: AsyncWrite + Unpin> AsyncWrite for DeliveryIo<W> {
    fn poll_write(mut self: Pin<&mut Self>, cx: &mut Context<'_>, bytes: &[u8]) -> Poll<io::Result<usize>> {
        check_handoff()?;
        Pin::new(&mut self.0).poll_write(cx, bytes)
    }

    fn is_write_vectored(&self) -> bool {
        self.0.is_write_vectored()
    }

    fn poll_write_vectored(mut self: Pin<&mut Self>, cx: &mut Context<'_>, bytes: &[IoSlice<'_>]) -> Poll<io::Result<usize>> {
        check_handoff()?;
        Pin::new(&mut self.0).poll_write_vectored(cx, bytes)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        check_handoff()?;
        Pin::new(&mut self.0).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        check_handoff()?;
        Pin::new(&mut self.0).poll_shutdown(cx)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicI64, Ordering};

    use super::*;

    struct AvailableKey;

    #[async_trait::async_trait]
    impl KeyGrantCheck for AvailableKey {
        async fn check_grant(&self, _: &ObjectKey) -> Result<(Option<Instant>, Option<Arc<dyn Send + Sync>>)> {
            Ok((None, None))
        }
    }

    #[test]
    fn the_release_permit_preserves_the_original_deadline_and_retains_its_hold() {
        struct Clock;
        impl HostClock for Clock {
            fn runtime_now(&self) -> std::time::Instant { panic!("a permit carries the admitted cutoff") }
            fn steady_now(&self) -> std::time::Instant { panic!("a permit carries the admitted cutoff") }
            fn wall_now(&self) -> SystemTime { panic!("a permit carries the admitted cutoff") }
        }

        let hold = Arc::new(());
        let retained = Arc::downgrade(&hold);
        let deadline = std::time::Instant::now();
        let permit = ReleasePermit::new(deadline, hold, &Clock);
        let (observed, held, _) = permit.into_parts();
        assert_eq!(observed, deadline);
        assert!(retained.upgrade().is_some());
        drop(held);
        assert!(retained.upgrade().is_none());
    }

    #[tokio::test(start_paused = true)]
    async fn an_answer_window_closes_on_the_runtime_clock() {
        let window = DeliveryDeadline::answer_window(&rtdb_testkit::TestHostClock);
        tokio::time::advance(GRANT_WINDOW - Duration::from_millis(1)).await;
        assert!(window.is_live());
        tokio::time::advance(Duration::from_millis(1)).await;
        assert!(!window.is_live(), "the wall half cannot keep a window open past its runtime half");
        assert!(window.writing(async { Ok(()) }).await.is_err());
    }

    #[tokio::test(start_paused = true)]
    async fn a_relayed_answer_window_can_expire_on_wall_time_alone() {
        struct WallClock(AtomicI64);

        impl HostClock for WallClock {
            fn runtime_now(&self) -> std::time::Instant { Instant::now().into_std() }
            fn steady_now(&self) -> std::time::Instant { self.runtime_now() }
            fn wall_now(&self) -> SystemTime {
                UNIX_EPOCH + Duration::from_secs(self.0.load(Ordering::SeqCst) as u64)
            }
        }

        static CLOCK: WallClock = WallClock(AtomicI64::new(0));
        let window = DeliveryDeadline::from_wire_nanos(Duration::from_secs(1).as_nanos() as u64, &CLOCK).unwrap();
        assert!(window.is_live());
        CLOCK.0.store(1, Ordering::SeqCst);
        assert!(Instant::now() < window.instant());
        assert!(!window.is_live());
    }

    #[tokio::test]
    async fn detached_reply_spends_dependencies_of_the_replayed_snapshot() {
        let memory = MemoryBudget::new(64 << 10);
        let original = PlaintextView::new(memory.clone(), &rtdb_testkit::TestHostClock);
        let key: Arc<dyn KeyGrantCheck> = Arc::new(AvailableKey);
        let name = ObjectKey::new("tables/data").unwrap();
        let dependencies = original
            .reading(async {
                PlaintextView::track(&key, &name).unwrap();
                PlaintextDependencies::capture(&memory).unwrap()
            })
            .await;

        let reply = PlaintextView::new(memory.clone(), &rtdb_testkit::TestHostClock);
        reply
            .reading(async {
                let caller = PlaintextScopes::capture();
                tokio::spawn(caller.reading(async move { dependencies.admit().unwrap() }))
                    .await
                    .unwrap();
            })
            .await;
        assert!(reply.grant().await.unwrap().is_bounded());
    }

    #[tokio::test]
    async fn socket_write_checks_again_after_work_runs_in_the_same_poll() {
        use tokio::io::AsyncWriteExt;

        let view = PlaintextView::new(MemoryBudget::new(64 << 10), &rtdb_testkit::TestHostClock);
        let now = Arc::new(AtomicI64::new(0));
        let clock: Arc<dyn Fn() -> i64 + Send + Sync> = {
            let now = now.clone();
            Arc::new(move || now.load(Ordering::Relaxed))
        };
        let lease = Arc::new(ReadLease::new(10_000_000, clock));
        let grant = view.grant().await.unwrap().holding(HeldView::new(Arc::new(())), Some(lease));
        let mut bytes = Vec::new();
        let error = grant
            .deliver(async {
                now.store(10_000_000, Ordering::Relaxed);
                let error = DeliveryIo::new(&mut bytes).write_all(b"plaintext").await.unwrap_err();
                assert_eq!(error.kind(), io::ErrorKind::TimedOut);
                Err::<(), _>(expired())
            })
            .await
            .unwrap_err();
        assert_eq!(error.code, "rtdb.storage/plaintext-delivery-expired");
        assert!(bytes.is_empty());
    }

    #[tokio::test]
    async fn buffered_plaintext_cannot_renew_past_its_read_lease() {
        let memory = MemoryBudget::new(64 << 10);
        let view = PlaintextView::new(memory, &rtdb_testkit::TestHostClock);
        let key: Arc<dyn KeyGrantCheck> = Arc::new(AvailableKey);
        let name = ObjectKey::new("table/data").unwrap();
        let now = Arc::new(AtomicI64::new(0));
        let clock = {
            let now = Arc::clone(&now);
            Arc::new(move || now.load(Ordering::Relaxed))
        };
        let lease = Arc::new(ReadLease::new(5_000_000, clock));
        IoRegion::leased(
            Some(lease),
            view.reading(async {
                PlaintextView::track(&key, &name).unwrap();
            }),
        )
        .await;
        assert!(view.grant().await.unwrap().is_bounded());

        now.store(5_000_000, Ordering::Relaxed);
        assert!(view.grant().await.is_err());
    }
}
