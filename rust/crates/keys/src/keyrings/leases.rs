//! Cached key leases and the per-object gates that serialize their I/O.

#[path = "leases_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod leases_step;
pub(crate) use leases_step::{Held, envelope};
#[cfg(feature = "key-home")]
pub(super) use leases_step::{ReadFailure, read_slot};

use std::{
    collections::{BTreeMap, BTreeSet},
    convert::Infallible,
    future::Future,
    sync::{Arc, Weak},
    time::Duration,
};

use parking_lot::RwLock;
use tokio::{
    sync::{Mutex as Gate, MutexGuard, Notify},
    task::AbortHandle,
};

use crate::keyrings::{KEY_WATCH, KeyLeaseTime, L_KEY};
use rtdb_effects::plan::{drive, lent};

use super::slot_users::{entered, is_kept, left};
use crate::{key_state::KeyState, lease_run};

pub(crate) const MAX_CACHED_KEYS: usize = 1024;

/// Whether a lease that ends at `until` still runs at `now`, both on the lease clock.
#[inline]
pub(crate) fn runs(now: Duration, until: Duration) -> bool {
    super::lease_step::is_running(now.as_nanos(), until.as_nanos())
}

/// The end of a lease that would end at `own`, for a key that another one opened whose own lease ends at `opener`.
pub(crate) fn ends_by(own: Duration, opener: Duration) -> Duration {
    super::lease_step::ends_by(own.as_nanos(), opener.as_nanos(), own, opener)
}

/// The end that [`KeyReads::open`] tells where no lease of this process bounds the opening key: a provider's key, or the key of
/// a pool, which nothing destroys.
pub(crate) const UNLEASED: Duration = Duration::MAX;

/// What a caller does with a leased key.
#[derive(Clone, Copy, Eq, PartialEq)]
pub(crate) enum LeaseUse {
    /// Uses it at once.
    Now,
    /// Opens a key with it that is then leased itself.
    Opening,
}

struct Entry<V> {
    gate: Arc<Gate<()>>,
    users: usize,
    lease: Option<(V, Duration)>,
    /// When the last renewal that nobody answered was given up.
    unanswered: Option<Duration>,
}

struct State<K, V> {
    entries: BTreeMap<K, Entry<V>>,
    deadlines: BTreeSet<(Duration, K)>,
    worker: Option<AbortHandle>,
}

impl<K: Ord, V> State<K, V> {
    fn evict_expired(&mut self, now: Duration) {
        while leases_step::evict_due(self.deadlines.first().map(|(until, _)| runs(now, *until))) {
            self.evict_first();
        }
    }

    fn evict_first(&mut self) {
        let Some((_, key)) = self.deadlines.pop_first() else { return };
        // Without an entry no value of this key is held, so nothing is left to evict.
        let Some(entry) = self.entries.get_mut(&key) else { return };
        let (lease, remove) = leases_step::after_eviction(entry.users);
        entry.lease = lease;
        if remove {
            self.entries.remove(&key);
        }
    }
}

pub(crate) struct Leases<K, V> {
    state: Arc<RwLock<State<K, V>>>,
    changed: Arc<Notify>,
    clock: Arc<dyn KeyLeaseTime>,
    scheduler: Arc<dyn bijection_effects::Monotonic>,
}

impl<K, V> Leases<K, V>
where
    K: Clone + Ord + Send + Sync + 'static,
    V: Clone + Send + Sync + 'static,
{
    pub(crate) fn new(clock: Arc<dyn KeyLeaseTime>, scheduler: Arc<dyn bijection_effects::Monotonic>) -> Self {
        Self {
            state: Arc::new(RwLock::new(State {
                entries: BTreeMap::new(),
                deadlines: BTreeSet::new(),
                worker: None,
            })),
            changed: Arc::new(Notify::new()),
            clock,
            scheduler,
        }
    }

    /// Read-shared fast path for an active cached lease without allocating a `Slot`, bumping user
    /// refcounts, or taking a write lock across concurrent shards and encode workers.
    pub(crate) fn live_cached(&self, key: &K) -> Option<(V, Duration)> {
        let state = self.state.read();
        let (value, until) = state.entries.get(key)?.lease.as_ref()?;
        runs(self.now(), *until).then(|| (value.clone(), *until))
    }

    pub(crate) fn slot(&self, key: K) -> Slot<'_, K, V> {
        let mut state = self.state.write();
        state.evict_expired(self.now());
        let entry = state.entries.entry(key.clone()).or_insert_with(|| Entry {
            gate: Arc::new(Gate::new(())),
            users: 0,
            lease: None,
            unanswered: None,
        });
        entry.users = entered(entry.users);
        Slot {
            cache: self,
            asked: self.now(),
            key,
            gate: entry.gate.clone(),
        }
    }

    pub(crate) fn clock(&self) -> &Arc<dyn KeyLeaseTime> { &self.clock }

    pub(crate) fn now(&self) -> Duration {
        self.clock.now()
    }
}

impl<K, V> Drop for Leases<K, V> {
    fn drop(&mut self) {
        if let Some(worker) = self.state.write().worker.take() {
            worker.abort();
        }
    }
}

impl<R> Held<R> {
    pub(crate) fn state(&self) -> KeyState {
        let present = match self {
            Self::Absent => None,
            Self::Destroyed => Some(false),
            Self::Live(_) => Some(true),
        };
        leases_step::take_state(present, KeyState::Absent, KeyState::Destroyed, KeyState::Live)
    }
}

/// Where a leased key comes from.
pub(crate) trait KeyReads: Sync {
    /// The wrapped key.
    type Wrapped: Send;
    type Key: Send;
    type Error: Send;

    fn read(&self) -> impl Future<Output = Result<Held<Self::Wrapped>, Self::Error>> + Send;

    /// The key, and the end of the lease of the key that opened it ([`UNLEASED`] where it has none).
    fn open(&self, wrapped: Self::Wrapped) -> impl Future<Output = Result<(Self::Key, Duration), Self::Error>> + Send;
}

/// The calls of [`lease_run`] for one slot of the cache.
struct Filling<'s, 'c, K: Ord, V, R: KeyReads> {
    slot: &'s Slot<'c, K, V>,
    reads: &'s R,
    until: Duration,
    wrapped: Option<R::Wrapped>,
    key: Option<V>,
}

impl<K, V, R> Filling<'_, '_, K, V, R>
where
    K: Clone + Ord + Send + Sync + 'static,
    V: Clone + Send + Sync + 'static,
    R: KeyReads<Key = V>,
{
    async fn answer(&mut self, ask: lease_run::Ask) -> Result<lease_run::Told<R::Error>, R::Error> {
        use lease_run::{Ask, Told};

        Ok(match ask {
            Ask::Start => {
                self.until = self.slot.cache.now().saturating_add(L_KEY);
                Told::Done
            }
            Ask::Read => self.read_envelope().await?,
            Ask::Open => self.open_envelope().await?,
            Ask::Keep => Told::Kept(self.keep_opened()),
        })
    }

    fn keep_opened(&self) -> bool {
        self.key.as_ref().is_some_and(|key| self.slot.store(key.clone(), self.until))
    }

    async fn read_envelope(&mut self) -> Result<lease_run::Told<R::Error>, R::Error> {
        let held = self.reads.read().await?;
        let state = held.state();
        self.wrapped = envelope(held);
        Ok(lease_run::Told::Found(state))
    }

    async fn open_envelope(&mut self) -> Result<lease_run::Told<R::Error>, R::Error> {
        use lease_run::Told;
        let Some(wrapped) = self.wrapped.take() else { return Ok(Told::Found(KeyState::Absent)) };
        let (key, opener) = self.reads.open(wrapped).await?;
        self.until = ends_by(self.until, opener);
        self.key = Some(key);
        Ok(Told::Done)
    }
}

pub(crate) struct Slot<'a, K: Ord, V> {
    cache: &'a Leases<K, V>,
    /// When the caller came, before it waited for the gate.
    asked: Duration,
    key: K,
    gate: Arc<Gate<()>>,
}

impl<K, V> Slot<'_, K, V>
where
    K: Clone + Ord + Send + Sync + 'static,
    V: Clone + Send + Sync + 'static,
{
    pub(crate) async fn lock(&self) -> MutexGuard<'_, ()> {
        self.gate.lock().await
    }

    /// The caller holds the slot's gate while reading or changing the lease.
    pub(crate) fn live(&self) -> Option<(V, Duration)> {
        self.cache.live_cached(&self.key)
    }

    /// The key and the end of its lease: the live lease if it is long enough for `purpose`, else a new one. The caller holds the
    /// slot's gate. While nobody answers for a new lease, the old one serves until it ends. All who waited at the gate while one
    /// tried share that attempt, so they do not wait for the key home one after another.
    pub(crate) async fn serve<R: KeyReads<Key = V>>(
        &self, reads: &R, purpose: LeaseUse,
    ) -> Result<(V, Duration), lease_run::Refusal<R::Error>> {
        if let Some(live) = self.live().filter(|(_, until)| self.can_use(purpose, *until)) {
            return Ok(live);
        }
        self.fill(reads).await.or_else(|refusal| self.after_refusal(refusal))
    }

    fn after_refusal<E>(&self, refusal: lease_run::Refusal<E>) -> Result<(V, Duration), lease_run::Refusal<E>> {
        if leases_step::unanswered(
            matches!(&refusal, lease_run::Refusal::Failed(_)), matches!(&refusal, lease_run::Refusal::Late),
        ) {
            self.leave_unanswered();
            leases_step::fallback(self.live(), refusal)
        } else {
            self.clear();
            Err(refusal)
        }
    }

    fn can_use(&self, purpose: LeaseUse, until: Duration) -> bool {
        let opening = (purpose == LeaseUse::Opening).then(|| {
            super::lease_step::opens_another(self.cache.now().as_nanos(), until.as_nanos(), L_KEY.as_nanos())
        });
        let short_term = leases_step::needs_attempt(opening);
        leases_step::can_reuse(short_term, short_term && self.tried_since())
    }

    /// Whether a renewal was given up since the caller came.
    fn tried_since(&self) -> bool {
        let state = self.cache.state.read();
        let last = state.entries.get(&self.key).and_then(|entry| entry.unanswered);
        super::lease_step::shares_attempt(self.asked.as_nanos(), last.map(|at| at.as_nanos()))
    }

    fn leave_unanswered(&self) {
        let now = self.cache.now();
        if let Some(entry) = self.cache.state.write().entries.get_mut(&self.key) { entry.unanswered = Some(now); }
    }

    /// Reads and opens the key, and keeps it for at most [`L_KEY`] from before the read, and no longer than the key that opened
    /// it. The caller holds the slot's gate.
    async fn fill<R: KeyReads<Key = V>>(&self, reads: &R) -> Result<(V, Duration), lease_run::Refusal<R::Error>> {
        let port = Filling { slot: self, reads, until: Duration::ZERO, wrapped: None, key: None };
        let Ok((end, port)) = drive(lent(lease_run::begin(), port), |(ask, mut port)| async move {
            let told = port.answer(ask).await.unwrap_or_else(lease_run::Told::Failed);
            Ok::<_, Infallible>((told, port))
        }).await;
        end?;
        leases_step::filled(port.key, port.until).ok_or(lease_run::Refusal::Stray)
    }

    pub(crate) fn store(&self, value: V, until: Duration) -> bool {
        let mut state = self.cache.state.write();
        let now = self.cache.now();
        state.evict_expired(now);
        if !runs(now, until) {
            return false;
        }
        // A live slot keeps its entry. Without one the lease is refused, as one that ended is.
        let Some(entry) = state.entries.get_mut(&self.key) else { return false };
        if let Some((_, previous)) = entry.lease.take() {
            state.deadlines.remove(&(previous, self.key.clone()));
        }
        if state.deadlines.len() == MAX_CACHED_KEYS {
            state.evict_first();
        }
        let Some(entry) = state.entries.get_mut(&self.key) else { return false };
        entry.lease = Some((value, until));
        state.deadlines.insert((until, self.key.clone()));
        if state.worker.as_ref().is_none_or(AbortHandle::is_finished) {
            let task = rtdb_effects::task::spawn(expire(
                Arc::downgrade(&self.cache.state),
                self.cache.changed.clone(),
                self.cache.clock.clone(),
                self.cache.scheduler.clone(),
            ));
            state.worker = Some(task.abort_handle());
        }
        self.cache.changed.notify_one();
        true
    }

    pub(crate) fn clear(&self) {
        let mut state = self.cache.state.write();
        let lease = state.entries.get_mut(&self.key).and_then(|entry| entry.lease.take());
        if let Some(until) = leases_step::cleared_deadline(lease) {
            state.deadlines.remove(&(until, self.key.clone()));
            self.cache.changed.notify_one();
        }
    }
}

impl<K: Ord, V> Drop for Slot<'_, K, V> {
    fn drop(&mut self) {
        let mut state = self.cache.state.write();
        let Some(entry) = state.entries.get_mut(&self.key) else { return };
        let remaining = left(entry.users);
        match leases_step::release_slot(remaining, is_kept(remaining, entry.lease.is_some())) {
            Some(users) => entry.users = users,
            None => { state.entries.remove(&self.key); }
        }
    }
}

async fn expire<K, V>(
    state: Weak<RwLock<State<K, V>>>,
    changed: Arc<Notify>,
    clock: Arc<dyn KeyLeaseTime>,
    scheduler: Arc<dyn bijection_effects::Monotonic>,
) where
    K: Clone + Ord + Send + Sync + 'static,
    V: Send + Sync + 'static,
{
    loop {
        let delay = {
            let Some(state) = state.upgrade() else { return };
            let mut state = state.write();
            let now = clock.now();
            state.evict_expired(now);
            let Some((until, _)) = state.deadlines.first() else {
                state.worker = None;
                return;
            };
            // A timer stands still while the host is suspended. So the clock is read again soon, and an expired key leaves
            // memory at most this much running time after its lease ended.
            (*until - now).min(KEY_WATCH)
        };
        tokio::select! {
            biased;
            _ = changed.notified() => {},
            _ = scheduler.sleep(delay) => {},
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::keyrings::{KeyLeaseTime, L_KEY};
    use std::sync::atomic::{AtomicU64, Ordering};

    #[derive(Default)]
    struct Clock(AtomicU64);

    impl KeyLeaseTime for Clock {
        fn now(&self) -> Duration {
            Duration::from_secs(self.0.load(Ordering::Relaxed))
        }
    }

    #[tokio::test]
    async fn leases_evict_the_earliest_deadline_when_full_and_discard_expired_entries() {
        let clock = Arc::new(Clock::default());
        let leases = Leases::new(clock.clone(), rtdb_effects::system::monotonic());
        for key in 0..=MAX_CACHED_KEYS {
            let slot = leases.slot(key);
            let _guard = slot.lock().await;
            assert!(slot.store(key, L_KEY + Duration::from_secs(key as u64)));
        }
        assert_eq!(leases.state.read().entries.len(), MAX_CACHED_KEYS);
        assert!(!leases.state.read().entries.contains_key(&0));
        assert_eq!(leases.live_cached(&1).map(|(v, _)| v), Some(1));
        clock.0.store(L_KEY.as_secs() + 1, Ordering::Relaxed);
        assert!(leases.live_cached(&1).is_none());
        assert_eq!(leases.live_cached(&2), Some((2, L_KEY + Duration::from_secs(2))));
        clock.0.store(L_KEY.as_secs() + MAX_CACHED_KEYS as u64 + 1, Ordering::Relaxed);
        assert!(leases.live_cached(&1).is_none());
        let slot = leases.slot(0);
        let _guard = slot.lock().await;
        assert!(slot.live().is_none());
        assert_eq!(leases.state.read().entries.len(), 1);
    }

    /// The key home does not answer in the second half of a lease's term. Those who wait behind one attempt take the lease that
    /// still runs, and who comes later tries again.
    #[tokio::test]
    async fn who_waits_behind_a_renewal_that_nobody_answers_shares_it() {
        struct Silent(AtomicU64);
        impl KeyReads for Silent {
            type Wrapped = ();
            type Key = u64;
            type Error = ();
            async fn read(&self) -> Result<Held<()>, ()> {
                self.0.fetch_add(1, Ordering::Relaxed);
                tokio::task::yield_now().await;
                Err(())
            }
            async fn open(&self, (): ()) -> Result<(u64, Duration), ()> { Err(()) }
        }

        let clock = Arc::new(Clock::default());
        let leases = Leases::new(clock.clone(), rtdb_effects::system::monotonic());
        {
            let slot = leases.slot(1);
            let _guard = slot.lock().await;
            assert!(slot.store(7, L_KEY));
        }
        clock.0.store(L_KEY.as_secs() * 3 / 4, Ordering::Relaxed);
        let reads = Silent(AtomicU64::new(0));
        let opening = async || {
            let slot = leases.slot(1);
            let _guard = slot.lock().await;
            slot.serve(&reads, LeaseUse::Opening).await.ok()
        };
        let (first, second, third) = tokio::join!(opening(), opening(), opening());
        for served in [first, second, third] { assert_eq!(served, Some((7, L_KEY))); }
        assert_eq!(reads.0.load(Ordering::Relaxed), 1);
        clock.0.fetch_add(1, Ordering::Relaxed);
        assert_eq!(opening().await, Some((7, L_KEY)));
        assert_eq!(reads.0.load(Ordering::Relaxed), 2);
    }

    /// The host sleeps past the end of a lease: the lease clock moves on and the timers stand still.
    #[tokio::test(start_paused = true)]
    async fn a_key_whose_lease_ended_in_a_suspend_leaves_memory_within_the_watch() {
        struct Paused(tokio::time::Instant, Arc<Clock>);
        impl KeyLeaseTime for Paused {
            fn now(&self) -> Duration { self.1.now() + self.0.elapsed() }
        }

        let slept = Arc::new(Clock::default());
        let clock = Arc::new(Paused(tokio::time::Instant::now(), slept.clone()));
        let leases = Leases::new(clock, rtdb_effects::system::monotonic());
        {
            let slot = leases.slot(7);
            let _guard = slot.lock().await;
            assert!(slot.store(7, Duration::from_secs(1)));
        }
        // Lets the timer start before the host sleeps.
        tokio::time::sleep(Duration::from_millis(1)).await;
        slept.0.store(L_KEY.as_secs(), Ordering::Relaxed);
        assert!(leases.live_cached(&7).is_none(), "no use passes the end of the lease");
        assert_eq!(leases.state.read().entries.len(), 1, "the copy is still in memory");
        tokio::time::sleep(KEY_WATCH).await;
        assert!(leases.state.read().entries.is_empty());
    }

    /// A caller that reads a key and goes away leaves no entry without a lease and no closed gate.
    #[tokio::test]
    async fn a_slot_dropped_at_any_await_leaves_its_lease_or_nothing() {
        let awaits = rtdb_effects::cancel::at_every_await(
            async || Leases::<u8, u8>::new(Arc::new(Clock::default()), rtdb_effects::system::monotonic()),
            async |leases| {
                let slot = leases.slot(1);
                let _gate = slot.lock().await;
                tokio::task::yield_now().await;
                assert!(slot.store(7, Duration::from_secs(1)));
                tokio::task::yield_now().await;
            },
            async |leases, _| {
                let leased = leases.live_cached(&1).is_some();
                assert_eq!(leases.state.read().entries.len(), usize::from(leased));
                assert!(leases.slot(1).gate.try_lock().is_ok());
            },
        ).await;
        assert_eq!(awaits, 2);
    }
}
