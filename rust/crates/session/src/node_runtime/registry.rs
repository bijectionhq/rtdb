use std::{collections::BTreeMap, sync::{Arc, Mutex, MutexGuard, PoisonError}, time::Duration};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod lease_step;
use lease_step::{Lease, duration_parts, expires, idle_limit_reached, opened, released, renew, reservation_bytes};

pub trait Leased: Send + Sync {
    fn close(&self);
}
struct Live<V> { value: Arc<V>, lease: Lease<Timestamp, Duration>, _reservation: Arc<MemoryReservation> }
enum Entry<V> {
    Live(Live<V>),
    Expired { at: Timestamp, after: Duration, _reservation: Arc<MemoryReservation> },
}
pub enum Lookup<V> { Found(Arc<V>), Expired(Duration), Unknown }
/// Leased handles by key; `live` counts the live entries, kept with every transition so the status count is not a scan.
pub struct Registry<K, V> { entries: Mutex<BTreeMap<K, Entry<V>>>, live: std::sync::atomic::AtomicUsize, clock: Arc<dyn Fn() -> Timestamp + Send + Sync>, memory: Arc<MemoryBudget> }
impl<K: Ord + Clone, V: Leased> Registry<K, V> {
    pub fn new(clock: Arc<dyn Fn() -> Timestamp + Send + Sync>, memory: Arc<MemoryBudget>) -> Self {
        Self { entries: Mutex::new(BTreeMap::new()), live: Default::default(), clock, memory }
    }
    /// A panic under the lock leaves every entry whole: an entry changes in one assignment, after its value closed.
    fn entries(&self) -> MutexGuard<'_, BTreeMap<K, Entry<V>>> {
        self.entries.lock().unwrap_or_else(PoisonError::into_inner)
    }
    pub fn insert(&self, key: K, value: Arc<V>, idle: Duration, first: Duration, acquired: bool, key_bytes: usize) -> Result<()> {
        let bytes = reservation_bytes(key_bytes).ok_or_else(|| Anomaly::from_code(crate::errors::LEASE_SIZE, "Lease identity exceeds addressable memory"))?;
        let reservation = self.memory.reserve(bytes)?;
        let mut entries = self.entries();
        let std::collections::btree_map::Entry::Vacant(slot) = entries.entry(key) else {
            return Err(Anomaly::from_code(crate::errors::DUPLICATE_HANDLE, "Generated Flight handle already exists"));
        };
        let lease = opened((self.clock)(), first, idle, acquired);
        slot.insert(Entry::Live(Live { value, lease, _reservation: reservation }));
        self.live.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
        Ok(())
    }
    pub fn lookup(&self, key: &K, acquire: bool) -> Lookup<V> {
        let now = (self.clock)();
        let mut entries = self.entries();
        let Some(entry) = entries.get_mut(key) else { return Lookup::Unknown; };
        self.expire(entry, now);
        match entry {
            Entry::Live(live) => {
                renew(&mut live.lease, now, acquire);
                Lookup::Found(Arc::clone(&live.value))
            }
            Entry::Expired { after, .. } => Lookup::Expired(*after),
        }
    }
    pub fn release(&self, key: &K) {
        if let Some(Entry::Live(live)) = self.entries().get_mut(key) {
            // A release without its acquisition renews nothing and ends no other user's hold.
            let Some(users) = released(live.lease.users) else { return; };
            live.lease.users = users;
            live.lease.since = (self.clock)();
        }
    }
    pub fn take(&self, key: &K) -> Lookup<V> {
        let mut entries = self.entries();
        let Some(entry) = entries.get_mut(key) else { return Lookup::Unknown; };
        self.expire(entry, (self.clock)());
        let found = match entry {
            Entry::Expired { after, .. } => return Lookup::Expired(*after),
            Entry::Live(live) => Arc::clone(&live.value),
        };
        entries.remove(key);
        self.live.fetch_sub(1, std::sync::atomic::Ordering::AcqRel);
        Lookup::Found(found)
    }
    /// Ends a live handle and closes its value. An expired one is closed already.
    pub fn retire(&self, key: &K) {
        let mut entries = self.entries();
        if !matches!(entries.get(key), Some(Entry::Live(_))) { return; }
        if let Some(Entry::Live(live)) = entries.remove(key) {
            live.value.close();
            self.live.fetch_sub(1, std::sync::atomic::Ordering::AcqRel);
        }
    }
    /// Every value whose lease is live, without renewing any.
    pub fn live(&self) -> Vec<Arc<V>> {
        self.entries().values().filter_map(|entry| match entry {
            Entry::Live(live) => Some(Arc::clone(&live.value)),
            Entry::Expired { .. } => None,
        }).collect()
    }
    pub fn sweep(&self) {
        let now = (self.clock)();
        self.entries().retain(|_, entry| {
            self.expire(entry, now);
            match entry {
                Entry::Live(_) => true,
                Entry::Expired { at, after, .. } => !idle_limit_reached(at.0, now.0, after.as_nanos()),
            }
        });
    }
    pub fn close(&self) {
        let entries = {
            let mut entries = self.entries();
            // Under the lock: an entry inserted after it is emptied keeps its count.
            self.live.store(0, std::sync::atomic::Ordering::Release);
            std::mem::take(&mut *entries)
        };
        for entry in entries.into_values() { if let Entry::Live(live) = entry { live.value.close(); } }
    }
    pub fn len(&self) -> usize { self.live.load(std::sync::atomic::Ordering::Acquire) }
    fn expire(&self, entry: &mut Entry<V>, now: Timestamp) {
        if expire(entry, now) { self.live.fetch_sub(1, std::sync::atomic::Ordering::AcqRel); }
    }
}
/// Expires a live entry that nobody uses at its idle limit.
fn expire<V: Leased>(entry: &mut Entry<V>, now: Timestamp) -> bool {
    if let Entry::Live(live) = entry
        && expires(live.lease.users, live.lease.since.0, now.0, live.lease.limit.as_nanos())
    {
        live.value.close();
        *entry = Entry::Expired { at: now, after: live.lease.limit, _reservation: Arc::clone(&live._reservation) };
        return true;
    }
    false
}

pub fn lease_duration(value: Duration) -> String {
    let (hours, minutes, tail) = duration_parts(value.as_secs(), value.subsec_nanos());
    let mut output = "PT".to_owned();
    if hours != 0 { output.push_str(&format!("{hours}H")); }
    if minutes != 0 { output.push_str(&format!("{minutes}M")); }
    if let Some((seconds, nanos)) = tail { push_seconds(&mut output, &seconds.to_string(), nanos); }
    output
}

fn push_seconds(output: &mut String, seconds: &str, nanos: u32) {
    output.push_str(seconds);
    if nanos != 0 { output.push('.'); output.push_str(format!("{nanos:09}").trim_end_matches('0')); }
    output.push('S');
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicI64, AtomicUsize, Ordering};
    struct TestClock(AtomicI64);
    impl TestClock {
        fn source(self: &Arc<Self>) -> Arc<dyn Fn() -> Timestamp + Send + Sync> {
            let clock = self.clone();
            Arc::new(move || Timestamp(clock.0.load(Ordering::Relaxed)))
        }
    }
    struct Resource(AtomicUsize);
    impl Leased for Resource { fn close(&self) { self.0.fetch_add(1, Ordering::Relaxed); } }
    #[test]
    fn a_lease_charges_the_key_and_entry_without_wrapping() {
        assert_eq!(reservation_bytes(usize::MAX - 256), Some(usize::MAX));
        assert_eq!(reservation_bytes(usize::MAX - 255), None);
        let memory = MemoryBudget::new(264);
        let registry = Registry::new(Arc::new(TestClock(AtomicI64::new(0))).source(), memory.clone());
        let resource = Arc::new(Resource(AtomicUsize::new(0)));
        let limit = Duration::from_secs(1);
        let error = registry.insert(1, resource.clone(), limit, limit, false, usize::MAX).unwrap_err();
        assert_eq!(error.code, crate::errors::LEASE_SIZE);
        assert_eq!((memory.used_bytes(), registry.len()), (0, 0));
        registry.insert(1, resource, limit, limit, false, 8).unwrap();
        assert_eq!((memory.used_bytes(), registry.len()), (264, 1));
        registry.retire(&1);
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn idle_time_clips_clock_jumps_and_preserves_fractional_limits() {
        assert!(idle_limit_reached(1, -1, 0));
        assert!(!idle_limit_reached(1, -1, 1));
        let ceiling = i64::MAX as u128 * 1_000;
        assert!(idle_limit_reached(i64::MIN, i64::MAX, ceiling));
        assert!(!idle_limit_reached(i64::MIN, i64::MAX, ceiling + 1));

        let clock = Arc::new(TestClock(AtomicI64::new(0)));
        let registry = Registry::new(clock.source(), MemoryBudget::new(4096));
        let limit = Duration::from_nanos(1_001);
        registry.insert(1, Arc::new(Resource(AtomicUsize::new(0))), limit, limit, false, 8).unwrap();
        clock.0.store(1, Ordering::Relaxed);
        registry.sweep();
        assert_eq!(registry.len(), 1);
        clock.0.store(2, Ordering::Relaxed);
        registry.sweep();
        assert_eq!(registry.len(), 0);
        clock.0.store(3, Ordering::Relaxed);
        registry.sweep();
        assert!(matches!(registry.lookup(&1, false), Lookup::Expired(after) if after == limit));
        clock.0.store(4, Ordering::Relaxed);
        registry.sweep();
        assert!(matches!(registry.lookup(&1, false), Lookup::Unknown));
    }
    #[test]
    fn acquired_session_survives_idle_deadline_and_release_restarts_first_limit() {
        let clock = Arc::new(TestClock(AtomicI64::new(0))); let memory = MemoryBudget::new(4096);
        let registry = Registry::new(clock.source(), memory.clone()); let resource = Arc::new(Resource(AtomicUsize::new(0)));
        registry.insert(1, resource.clone(), Duration::from_secs(30), Duration::from_secs(1), true, 8).unwrap();
        clock.0.store(5_000_000, Ordering::Relaxed); registry.sweep(); assert_eq!(resource.0.load(Ordering::Relaxed), 0);
        registry.release(&1); clock.0.store(6_000_000, Ordering::Relaxed);
        assert!(matches!(registry.lookup(&1, false), Lookup::Expired(after) if after == Duration::from_secs(1)));
        assert_eq!(resource.0.load(Ordering::Relaxed), 1); registry.sweep(); assert!(memory.used_bytes() > 0);
        clock.0.store(7_000_000, Ordering::Relaxed); registry.sweep(); assert_eq!(memory.used_bytes(), 0); assert!(matches!(registry.lookup(&1, false), Lookup::Unknown));
    }
    #[test]
    fn a_retired_session_is_closed_once_and_leaves_no_entry() {
        let memory = MemoryBudget::new(4096);
        let registry = Registry::new(Arc::new(TestClock(AtomicI64::new(0))).source(), memory.clone());
        let resource = Arc::new(Resource(AtomicUsize::new(0)));
        registry.insert(1, resource.clone(), Duration::from_secs(1), Duration::from_secs(1), true, 8).unwrap();
        registry.retire(&1);
        registry.retire(&1);
        assert_eq!((registry.len(), resource.0.load(Ordering::Relaxed), memory.used_bytes()), (0, 1, 0));
        assert!(matches!(registry.lookup(&1, true), Lookup::Unknown));
    }

    #[test]
    fn presenting_session_switches_to_idle_limit_and_nested_calls_each_release_once() {
        let clock = Arc::new(TestClock(AtomicI64::new(0))); let registry = Registry::new(clock.source(), MemoryBudget::new(4096));
        registry.insert(1, Arc::new(Resource(AtomicUsize::new(0))), Duration::from_secs(30), Duration::from_secs(1), false, 8).unwrap();
        clock.0.store(999_999, Ordering::Relaxed); assert!(matches!(registry.lookup(&1, true), Lookup::Found(_)));
        assert!(matches!(registry.lookup(&1, true), Lookup::Found(_))); registry.release(&1);
        clock.0.store(100_000_000, Ordering::Relaxed); registry.sweep(); assert_eq!(registry.len(), 1); registry.release(&1);
        clock.0.store(130_000_000, Ordering::Relaxed); assert!(matches!(registry.take(&1), Lookup::Expired(after) if after == Duration::from_secs(30)));
    }
    #[test]
    fn ended_handle_transfers_close_to_claimant_and_does_not_keep_tombstone() {
        let clock = Arc::new(TestClock(AtomicI64::new(0))); let memory = MemoryBudget::new(4096); let registry = Registry::new(clock.source(), memory.clone());
        let resource = Arc::new(Resource(AtomicUsize::new(0))); registry.insert(1, resource.clone(), Duration::from_secs(1), Duration::from_secs(1), false, 8).unwrap();
        let Lookup::Found(claimed) = registry.take(&1) else { panic!("live resource"); };
        assert_eq!(resource.0.load(Ordering::Relaxed), 0); assert_eq!(memory.used_bytes(), 0); claimed.close(); assert!(matches!(registry.take(&1), Lookup::Unknown));
        assert_eq!(resource.0.load(Ordering::Relaxed), 1);
    }
    /// `close` once emptied the entries and set the count to zero in two steps, and lost the count of an entry that was
    /// inserted between them.
    #[test]
    fn a_handle_inserted_while_the_registry_closes_keeps_its_count() {
        let clock = Arc::new(TestClock(AtomicI64::new(0)));
        for _ in 0..200 {
            let registry = Registry::new(clock.source(), MemoryBudget::new(4096));
            let start = std::sync::Barrier::new(2);
            std::thread::scope(|scope| {
                scope.spawn(|| { start.wait(); registry.close(); });
                start.wait();
                registry.insert(1, Arc::new(Resource(AtomicUsize::new(0))), Duration::from_secs(1), Duration::from_secs(1), false, 8).unwrap();
            });
            assert_eq!(registry.len(), registry.live().len());
        }
    }
    #[test]
    fn a_duplicate_handle_replaces_neither_a_live_entry_nor_its_notice() {
        let clock = Arc::new(TestClock(AtomicI64::new(0)));
        let memory = MemoryBudget::new(4096);
        let registry = Registry::new(clock.source(), memory.clone());
        let limit = Duration::from_micros(1);
        let insert = || registry.insert(7, Arc::new(Resource(AtomicUsize::new(0))), limit, limit, false, 8);
        insert().unwrap();
        assert_eq!(insert().unwrap_err().code, crate::errors::DUPLICATE_HANDLE);
        assert_eq!((registry.len(), memory.used_bytes()), (1, 264));
        clock.0.store(1, Ordering::Relaxed);
        registry.sweep();
        assert_eq!(insert().unwrap_err().code, crate::errors::DUPLICATE_HANDLE);
        assert_eq!((registry.len(), memory.used_bytes()), (0, 264));
        assert!(matches!(registry.lookup(&7, true), Lookup::Expired(after) if after == limit));
        clock.0.store(2, Ordering::Relaxed);
        registry.sweep();
        insert().unwrap();
        assert_eq!((registry.len(), memory.used_bytes()), (1, 264));
    }

    #[test]
    fn a_lookup_without_a_hold_renews_and_an_unmatched_release_does_not() {
        let clock = Arc::new(TestClock(AtomicI64::new(0)));
        let registry = Registry::new(clock.source(), MemoryBudget::new(4096));
        let resource = Arc::new(Resource(AtomicUsize::new(0)));
        let idle = Duration::from_micros(20);
        registry.insert(7, resource.clone(), idle, Duration::from_micros(5), false, 8).unwrap();
        clock.0.store(4, Ordering::Relaxed);
        assert!(matches!(registry.lookup(&7, false), Lookup::Found(_)));
        clock.0.store(23, Ordering::Relaxed);
        registry.sweep();
        assert_eq!(registry.len(), 1);
        registry.release(&7);
        clock.0.store(24, Ordering::Relaxed);
        assert!(matches!(registry.take(&7), Lookup::Expired(after) if after == idle));
        registry.retire(&7);
        assert_eq!(resource.0.load(Ordering::Relaxed), 1);
        assert!(matches!(registry.lookup(&7, true), Lookup::Expired(after) if after == idle));
    }

    #[test]
    fn idle_duration_uses_java_iso_format() {
        assert_eq!(lease_duration(Duration::ZERO), "PT0S");
        assert_eq!(lease_duration(Duration::from_secs(3600)), "PT1H");
        assert_eq!(lease_duration(Duration::new(3600, 1)), "PT1H0.000000001S");
        assert_eq!(lease_duration(Duration::from_secs(1800)), "PT30M"); assert_eq!(lease_duration(Duration::from_millis(1250)), "PT1.25S"); assert_eq!(lease_duration(Duration::from_secs(3661)), "PT1H1M1S");
    }
}
