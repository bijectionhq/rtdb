//! Cached key leases and the per-object gates that serialize their I/O.

use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{Arc, Weak},
    time::Duration,
};

use parking_lot::Mutex;
use tokio::{
    sync::{Mutex as Gate, MutexGuard, Notify},
    task::AbortHandle,
};

use keyhome::LeaseClock;

struct Entry<V> {
    gate: Arc<Gate<()>>,
    users: usize,
    lease: Option<(V, Duration)>,
}

struct State<K, V> {
    entries: BTreeMap<K, Entry<V>>,
    deadlines: BTreeSet<(Duration, K)>,
    worker: Option<AbortHandle>,
}

impl<K: Ord, V> State<K, V> {
    fn evict_expired(&mut self, now: Duration) {
        while self
            .deadlines
            .first()
            .is_some_and(|(until, _)| *until <= now)
        {
            let (_, key) = self.deadlines.pop_first().expect("deadline was present");
            let entry = self.entries.get_mut(&key).expect("lease was present");
            entry.lease = None;
            if entry.users == 0 {
                self.entries.remove(&key);
            }
        }
    }
}

pub(crate) struct Leases<K, V> {
    state: Arc<Mutex<State<K, V>>>,
    changed: Arc<Notify>,
    clock: Arc<dyn LeaseClock>,
}

impl<K, V> Leases<K, V>
where
    K: Clone + Ord + Send + 'static,
    V: Clone + Send + 'static,
{
    pub(crate) fn new(clock: Arc<dyn LeaseClock>) -> Self {
        Self {
            state: Arc::new(Mutex::new(State {
                entries: BTreeMap::new(),
                deadlines: BTreeSet::new(),
                worker: None,
            })),
            changed: Arc::new(Notify::new()),
            clock,
        }
    }

    pub(crate) fn slot(&self, key: K) -> Slot<'_, K, V> {
        let mut state = self.state.lock();
        state.evict_expired(self.now());
        let entry = state.entries.entry(key.clone()).or_insert_with(|| Entry {
            gate: Arc::new(Gate::new(())),
            users: 0,
            lease: None,
        });
        entry.users += 1;
        Slot {
            cache: self,
            key,
            gate: entry.gate.clone(),
        }
    }

    pub(crate) fn now(&self) -> Duration {
        self.clock.now()
    }
}

impl<K, V> Drop for Leases<K, V> {
    fn drop(&mut self) {
        if let Some(worker) = self.state.lock().worker.take() {
            worker.abort();
        }
    }
}

pub(crate) struct Slot<'a, K: Ord, V> {
    cache: &'a Leases<K, V>,
    key: K,
    gate: Arc<Gate<()>>,
}

impl<K, V> Slot<'_, K, V>
where
    K: Clone + Ord + Send + 'static,
    V: Clone + Send + 'static,
{
    pub(crate) async fn lock(&self) -> MutexGuard<'_, ()> {
        self.gate.lock().await
    }

    /// The caller holds the slot's gate while reading or changing the lease.
    pub(crate) fn live(&self) -> Option<(V, Duration)> {
        let state = self.cache.state.lock();
        let (value, until) = state.entries[&self.key].lease.as_ref()?;
        let now = self.cache.now();
        (now < *until).then(|| (value.clone(), *until - now))
    }

    pub(crate) fn store(&self, value: V, until: Duration) -> Option<Duration> {
        let mut state = self.cache.state.lock();
        let entry = state.entries.get_mut(&self.key).expect("slot is held");
        let remaining = until.saturating_sub(self.cache.now());
        let live = !remaining.is_zero();
        let previous = entry.lease.take();
        if live {
            entry.lease = Some((value, until));
        }
        if let Some((_, previous)) = previous {
            state.deadlines.remove(&(previous, self.key.clone()));
        }
        if live {
            state.deadlines.insert((until, self.key.clone()));
        }
        if !state.deadlines.is_empty() && state.worker.as_ref().is_none_or(AbortHandle::is_finished)
        {
            let task = tokio::spawn(expire(
                Arc::downgrade(&self.cache.state),
                self.cache.changed.clone(),
                self.cache.clock.clone(),
            ));
            state.worker = Some(task.abort_handle());
        }
        self.cache.changed.notify_one();
        live.then_some(remaining)
    }

    pub(crate) fn clear(&self) {
        let mut state = self.cache.state.lock();
        let entry = state.entries.get_mut(&self.key).expect("slot is held");
        if let Some((_, until)) = entry.lease.take() {
            state.deadlines.remove(&(until, self.key.clone()));
            self.cache.changed.notify_one();
        }
    }
}

impl<K: Ord, V> Drop for Slot<'_, K, V> {
    fn drop(&mut self) {
        let mut state = self.cache.state.lock();
        let entry = state.entries.get_mut(&self.key).expect("slot is held");
        entry.users -= 1;
        if entry.users == 0 && entry.lease.is_none() {
            state.entries.remove(&self.key);
        }
    }
}

async fn expire<K, V>(
    state: Weak<Mutex<State<K, V>>>,
    changed: Arc<Notify>,
    clock: Arc<dyn LeaseClock>,
) where
    K: Clone + Ord + Send + 'static,
    V: Send + 'static,
{
    loop {
        let delay = {
            let Some(state) = state.upgrade() else { return };
            let mut state = state.lock();
            let now = clock.now();
            state.evict_expired(now);
            let Some((until, _)) = state.deadlines.first() else {
                state.worker = None;
                return;
            };
            *until - now
        };
        tokio::select! {
            _ = changed.notified() => {},
            _ = tokio::time::sleep(delay) => {},
        }
    }
}
