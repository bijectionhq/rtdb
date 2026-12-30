//! Node admission and pacing (IDEAL §9): one pure function over the node's budgets, [`decide`], answers every
//! activation with `Admit`, `Queue` or `Refuse`; [`Admission`] is the shell that keeps the budgets and holds what
//! queues.
//!
//! The budgets are the node's memory, the databases it has open, the writes in flight on them, the activations in
//! flight, keeper geneses, and reads of a storage prefix. A capacity the node lacks refuses, so the caller tries the
//! next node of the ring. A wake refuses past its share of the activations. A recovery storm after a zone loss queues on
//! activations and paces rather than refusing, up to a bounded queue and wait.

use bijection_effects::within as timeout;
use rtdb_database::attached::{AWAKE_IDLE_FOOTPRINT, PLACED_OPEN_FOOTPRINT};
use std::{collections::BTreeMap, sync::Arc};
use std::time::Duration;

use parking_lot::Mutex;
use crate::residency::{ResidencyOverload, admission_step::has_room};
use tokio::sync::Notify;
use tokio::time::Instant;
use uuid::Uuid;

use rtdb_storage_encoding::budget::BoundedVec;

pub use crate::residency::admission_step::{Activation, Budgets, Decision, Pace, Paced, Short, decide};
use crate::residency::admission_step::{Turn, turn};

use super::queue_step::Queue;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod admission_w44_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod slots_step;

/// The node's limits and paces.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct AdmissionOptions {
    pub max_activations: usize,
    /// The share of `max_activations` only failovers may use (O5: 20%).
    pub failover_share: f32,
    /// The most databases this node writes ([`max_open_for`] of the node's memory by default). Past it an activation
    /// refuses `AwakeState`, and idle parking frees slots.
    pub max_open: usize,
    /// The most databases this node follows to serve pool reads of databases it does not write ([`max_open_for`] of
    /// the node's memory by default). Past it the least recently read is no longer followed.
    pub max_followed: usize,
    pub max_writes_in_flight: Option<usize>,
    /// The memory one more open database needs free: [`AWAKE_IDLE_FOOTPRINT`] by default.
    pub memory_per_open: u64,
    pub geneses_per_second: f64,
    /// Opens per second from one hashed storage prefix.
    pub prefix_reads_per_second: f64,
    pub max_queued: usize,
    /// How long a queued request waits before it refuses.
    pub queue_within: Duration,
}

/// The fewest databases a node admits by default, however small its memory.
pub const MIN_OPEN: usize = 8;

/// How many awake databases `memory_bytes` holds at `per_open` each, with a floor of [`MIN_OPEN`].
pub fn max_open_for(memory_bytes: u64, per_open: u64) -> usize {
    slots_step::open_limit(slots_step::slots_of(memory_bytes, per_open), MIN_OPEN)
}

// Activation and placement overlap on the same replay work. Neither permit lasts for the idle tenure.
const ACTIVATION_FOOTPRINT: u64 = PLACED_OPEN_FOOTPRINT;
// Keeper creation is paced independently of the size of an idle handle.
const GENESIS_BYTES_PER_SECOND_SLOT: u64 = 8 << 20;

impl AdmissionOptions {
    /// The default limits for a node whose execution memory is `memory_bytes`.
    pub fn for_memory(memory_bytes: u64) -> Self {
        let max_activations = slots_step::slots_of(memory_bytes, ACTIVATION_FOOTPRINT);
        let queue_within = Duration::from_secs(30);
        Self {
            max_activations,
            failover_share: 0.2,
            max_open: max_open_for(memory_bytes, AWAKE_IDLE_FOOTPRINT),
            max_followed: max_open_for(memory_bytes, AWAKE_IDLE_FOOTPRINT),
            max_writes_in_flight: None,
            memory_per_open: AWAKE_IDLE_FOOTPRINT,
            geneses_per_second: slots_step::slots_of(memory_bytes, GENESIS_BYTES_PER_SECOND_SLOT) as f64,
            prefix_reads_per_second: max_activations as f64,
            max_queued: slots_step::queue_limit(max_activations, queue_within.as_secs() as usize),
            queue_within,
        }
    }

    fn failover_reserved(&self) -> usize {
        slots_step::shared_slots(self.max_activations)
            .map_or(0, |slots| ((slots as f32) * self.failover_share.clamp(0.0, 1.0)).ceil() as usize)
    }
}

impl Default for AdmissionOptions {
    /// The limits for the default node's execution memory.
    fn default() -> Self { Self::for_memory(rtdb_budget::memory::DEFAULT_EXECUTION_MEMORY_BYTES as u64) }
}

/// The node's own load, which the agent reads at each decision.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Load {
    pub memory_available: u64,
    pub open: usize,
    pub writes_in_flight: usize,
}

/// A token bucket: `rate` a second, at most one second's worth held.
#[derive(Debug)]
struct Bucket {
    tokens: f64,
    at: Instant,
}

impl Bucket {
    fn new(rate: f64, now: Instant) -> Self { Self { tokens: rate.max(1.0), at: now } }

    fn tokens_at(&self, rate: f64, now: Instant) -> f64 {
        (self.tokens + rate * now.saturating_duration_since(self.at).as_secs_f64()).min(rate.max(1.0))
    }

    fn pace(&mut self, rate: f64, now: Instant) -> Pace {
        self.tokens = self.tokens_at(rate, now);
        self.at = self.at.max(now);
        if self.tokens >= 1.0 { Pace::Ready } else { Pace::Spent }
    }

    fn take(&mut self) { self.tokens -= 1.0; }
}

struct State {
    /// Who waits, whose turn it is, and how many activations hold a slot.
    queue: Queue,
    /// What wakes each waiter.
    signals: BTreeMap<u64, Arc<Notify>>,
    geneses: Bucket,
    prefixes: BTreeMap<u8, Bucket>,
    /// The newest decisions, oldest first, at most [`MAX_OBSERVED`] ([`Admission::observed`]).
    observed: BoundedVec<Observed, MAX_OBSERVED>,
}

impl State {
    fn enqueue_waiter(&mut self, database: Uuid) -> Option<(u64, Arc<Notify>)> {
        let id = self.queue.join(database.as_u128())?;
        let notify = Arc::new(Notify::new());
        self.signals.insert(id, Arc::clone(&notify));
        Some((id, notify))
    }

    fn remove_waiter(&mut self, waiter_id: u64) {
        self.signals.remove(&waiter_id);
        let next = self.queue.leave(waiter_id);
        self.wake(next);
    }

    /// Wakes the one waiter whose turn has begun.
    fn wake(&self, waiter_id: Option<u64>) {
        if let Some(notify) = waiter_id.and_then(|id| self.signals.get(&id)) { notify.notify_one(); }
    }

    /// Takes a place in the queue. A full queue refuses.
    fn join(&mut self, database: Uuid, short: Short, waiter: &mut Place) -> Decision {
        *waiter = self.enqueue_waiter(database);
        if waiter.is_some() { Decision::Queue(short) } else { Decision::Refuse(ResidencyOverload::WakesInFlight) }
    }

    /// What a request does while another one has the turn. None once the budgets decide.
    fn queue_up(&mut self, database: Uuid, max_queued: usize, waiter: &mut Place) -> Option<Decision> {
        // A timer tick on one waiter does not take the slot whose turn another one has.
        let mine = place_id(waiter);
        match turn(self.queue.is_anothers_turn(mine), mine.is_some(), self.queue.waiting.len(), max_queued) {
            Turn::Decide => None,
            Turn::Wait => Some(Decision::Queue(Short::Activations)),
            Turn::Join => Some(self.join(database, Short::Activations, waiter)),
            Turn::Refuse => Some(Decision::Refuse(ResidencyOverload::WakesInFlight)),
        }
    }

    /// The budgets at `now`, for a request that waits already where `queued` says so.
    fn budgets(&mut self, options: &AdmissionOptions, load: Load, prefix: u8, queued: bool, now: Instant) -> Budgets {
        let rate = options.prefix_reads_per_second;
        Budgets {
            memory_available: load.memory_available, memory_per_open: options.memory_per_open,
            open: load.open, max_open: options.max_open,
            writes_in_flight: load.writes_in_flight, max_writes_in_flight: options.max_writes_in_flight,
            activations: self.queue.held, max_activations: options.max_activations, failover_reserved: options.failover_reserved(),
            genesis: self.geneses.pace(options.geneses_per_second, now),
            prefix: self.prefixes.entry(prefix).or_insert_with(|| Bucket::new(rate, now)).pace(rate, now),
            queued: slots_step::queued_beside(self.queue.waiting.len(), queued), max_queued: options.max_queued,
        }
    }

    /// Takes a slot and a token of each pace, and gives the place in the queue up.
    fn begin(&mut self, prefix: u8, waiter: &mut Place) {
        self.geneses.take();
        if let Some(bucket) = self.prefixes.get_mut(&prefix) { bucket.take(); }
        let mine = waiter.take().map(|(id, _)| id);
        if let Some(id) = mine { self.signals.remove(&id); }
        let next = self.queue.admit(mine);
        self.wake(next);
    }

    /// Goes on waiting, or begins to. A waiter that only a pace holds back gives its turn to the next one.
    fn hold_back(&mut self, database: Uuid, short: Short, waiter: &mut Place) -> Decision {
        let mine = place_id(waiter);
        if slots_step::passes_turn(mine.is_some(), matches!(short, Short::Pace(_))) {
            let next = mine.and_then(|id| self.queue.pass(id));
            self.wake(next);
        }
        if mine.is_some() { Decision::Queue(short) } else { self.join(database, short, waiter) }
    }

    /// Carries out what [`decide`] said of a request.
    fn settle(&mut self, decision: Decision, database: Uuid, prefix: u8, waiter: &mut Place) -> Decision {
        match decision {
            Decision::Admit => self.begin(prefix, waiter),
            Decision::Refuse(_) => if let Some((id, _)) = waiter.take() { self.remove_waiter(id); },
            Decision::Queue(short) => return self.hold_back(database, short, waiter),
        }
        decision
    }
}

/// The place of a request in the queue, and what wakes it there.
type Place = Option<(u64, Arc<Notify>)>;

fn place_id(place: &Place) -> Option<u64> { place.as_ref().map(|(id, _)| *id) }

/// One decision for a database's activation. A queued request is observed at each decision.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Observed {
    pub database: Uuid,
    pub activation: Activation,
    pub decision: Decision,
}

/// The most decisions [`Admission`] keeps for observation.
const MAX_OBSERVED: usize = 256;

/// Monitor Object: the node's admission state, which queued requests wait on via a fair per-DB
/// round-robin wake queue. Every release wakes only the next fair database's front waiter.
pub struct Admission {
    monotonic: Arc<dyn bijection_effects::Monotonic>,
    options: AdmissionOptions,
    state: Mutex<State>,
}

/// One admitted activation, counted until it installs or fails.
pub struct Admitted<'a> {
    admission: &'a Admission,
}

impl Drop for Admitted<'_> {
    fn drop(&mut self) {
        let mut state = self.admission.state.lock();
        let next = state.queue.end();
        state.wake(next);
    }
}

struct WaiterGuard<'a> {
    admission: &'a Admission,
    entry: Place,
}

impl Drop for WaiterGuard<'_> {
    fn drop(&mut self) {
        if let Some((id, _)) = self.entry.take() {
            self.admission.state.lock().remove_waiter(id);
        }
    }
}

impl Admission {
    pub fn new(options: AdmissionOptions, monotonic: Arc<dyn bijection_effects::Monotonic>) -> Self {
        let now = tokio::time::Instant::from_std(monotonic.now().into_std());
        Self {
            monotonic,
            state: Mutex::new(State {
                queue: Queue::empty(),
                signals: BTreeMap::new(),
                geneses: Bucket::new(options.geneses_per_second, now),
                prefixes: BTreeMap::new(),
                observed: BoundedVec::new(),
            }),
            options,
        }
    }

    /// Admits an activation under a storage prefix, reevaluating `load` until admitted, refused or the wait expires.
    /// Queued waiters are woken in fair per-database round-robin order with targeted single-waiter wakeups.
    pub async fn admit(&self, activation: Activation, database: Uuid, prefix: u8, load: impl Fn() -> Load)
        -> std::result::Result<Admitted<'_>, ResidencyOverload>
    {
        let deadline = tokio::time::Instant::from_std(self.monotonic.now().into_std()) + self.options.queue_within;
        let mut guard = WaiterGuard { admission: self, entry: None };
        loop {
            let decision = self.step(activation, database, prefix, load(), &mut guard.entry);
            match decision {
                Decision::Admit => return Ok(Admitted { admission: self }),
                Decision::Refuse(cause) => return Err(cause),
                Decision::Queue(_) => {}
            }
            let now = tokio::time::Instant::from_std(self.monotonic.now().into_std());
            let remaining = deadline.saturating_duration_since(now);
            let signal = guard.entry.as_ref().map(|(_, notify)| notify);
            let (notify, nanos) = admission_w44_step::next_wait(signal, remaining.as_nanos())
                .ok_or(ResidencyOverload::WakesInFlight)?;
            let notify = Arc::clone(notify);
            // A pace can refill without a release. Either wakeup calls for a fresh budget reading.
            let _ = timeout(self.monotonic.as_ref(), Duration::from_nanos(nanos), notify.notified()).await;
        }
    }

    /// The newest decisions this node took, oldest first.
    pub fn observed(&self) -> Vec<Observed> { self.state.lock().observed.iter().copied().collect() }

    pub(crate) fn options(&self) -> AdmissionOptions { self.options }

    /// Whether the node's current load would refuse an activation with `ResidencyOverload::AwakeState`.
    pub(crate) fn is_awake_pressured(&self, load: Load) -> bool {
        !has_room(load.memory_available, self.options.memory_per_open, load.open, self.options.max_open)
    }

    pub(super) fn utilization(&self, load: Load, memory_limit: u64) -> f64 {
        let options = &self.options;
        let now = tokio::time::Instant::from_std(self.monotonic.now().into_std());
        let state = self.state.lock();
        let tokens = state.geneses.tokens_at(options.geneses_per_second, now);
        let wake_slots = slots_step::wake_slots(options.max_activations, options.failover_reserved());
        let wake_used = fraction_used(state.queue.held, wake_slots);
        let open_used = fraction_used(load.open, options.max_open);
        let writes_used = options.max_writes_in_flight.map_or(0.0, |limit| fraction_used(load.writes_in_flight, limit));
        let memory_used = slots_step::memory_left(load.memory_available, options.memory_per_open, memory_limit)
            .map_or(1.0, |(left, whole)| 1.0 - left as f64 / whole as f64);
        memory_used.max(open_used).max(wake_used).max(writes_used).max(genesis_used(tokens, options.geneses_per_second))
    }

    /// One decision under the lock, and its effect on the state.
    fn step(&self, activation: Activation, database: Uuid, prefix: u8, load: Load, waiter: &mut Place) -> Decision {
        let options = &self.options;
        let now = tokio::time::Instant::from_std(self.monotonic.now().into_std());
        let mut state = self.state.lock();
        if let Some(decision) = state.queue_up(database, options.max_queued, waiter) { return decision; }
        let budgets = state.budgets(options, load, prefix, waiter.is_some(), now);
        let decision = decide(activation, &budgets);
        state.observed.push_evicting(Observed { database, activation, decision });
        state.settle(decision, database, prefix, waiter)
    }
}

fn fraction_used(used: usize, limit: usize) -> f64 {
    let (part, whole) = slots_step::part_used(used, limit);
    part as f64 / whole as f64
}

/// The part of the genesis pace that is spent. With less than one token there is none to take.
fn genesis_used(tokens: f64, rate: f64) -> f64 {
    if tokens < 1.0 { 1.0 } else { 1.0 - tokens / rate.max(1.0) }
}

/// The hashed storage prefix a database's objects sit under, for pacing.
pub fn store_prefix(db: Uuid) -> u8 { crate::maintenance::due_queue::due_prefix(&db.simple().to_string()) }

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_queued_wait_needs_its_signal_and_ends_at_the_earlier_of_tick_and_deadline() {
        use admission_w44_step::next_wait;

        assert_eq!(next_wait(None::<u64>, 1), None);
        assert_eq!(next_wait(Some(7), 0), None);
        assert_eq!(next_wait(Some(7), 1), Some((7, 1)));
        assert_eq!(next_wait(Some(7), 49_999_999), Some((7, 49_999_999)));
        assert_eq!(next_wait(Some(7), 50_000_000), Some((7, 50_000_000)));
        assert_eq!(next_wait(Some(7), u128::MAX), Some((7, 50_000_000)));
    }

    fn roomy() -> Budgets {
        Budgets {
            memory_available: 1 << 30, memory_per_open: 1 << 20, open: 10, max_open: 100,
            writes_in_flight: 0, max_writes_in_flight: Some(1_000), activations: 0, max_activations: 10, failover_reserved: 2,
            genesis: Pace::Ready, prefix: Pace::Ready, queued: 0, max_queued: 4,
        }
    }

    #[test]
    fn a_node_with_room_admits_both_kinds() {
        assert_eq!(decide(Activation::Wake, &roomy()), Decision::Admit);
        assert_eq!(decide(Activation::Failover, &roomy()), Decision::Admit);
    }

    #[test]
    fn a_node_out_of_memory_or_open_slots_refuses_every_activation() {
        for budgets in [Budgets { memory_available: 1 << 20, ..roomy() }, Budgets { open: 100, ..roomy() }] {
            assert_eq!(decide(Activation::Wake, &budgets), Decision::Refuse(ResidencyOverload::AwakeState));
            assert_eq!(decide(Activation::Failover, &budgets), Decision::Refuse(ResidencyOverload::AwakeState));
        }
    }

    #[test]
    fn the_failover_share_is_kept_from_wakes() {
        let budgets = Budgets { activations: 8, ..roomy() };
        assert_eq!(decide(Activation::Wake, &budgets), Decision::Refuse(ResidencyOverload::WakesInFlight));
        assert_eq!(decide(Activation::Failover, &budgets), Decision::Admit);
    }

    #[test]
    fn a_recovery_storm_queues_where_a_wake_refuses() {
        let full = Budgets { activations: 10, ..roomy() };
        assert_eq!(decide(Activation::Failover, &full), Decision::Queue(Short::Activations));
        assert_eq!(decide(Activation::Wake, &full), Decision::Refuse(ResidencyOverload::WakesInFlight));
        let busy = Budgets { writes_in_flight: 1_000, ..roomy() };
        assert_eq!(decide(Activation::Failover, &busy), Decision::Queue(Short::Activations));
    }

    #[test]
    fn a_spent_pace_queues_both_kinds() {
        for activation in [Activation::Wake, Activation::Failover] {
            assert_eq!(decide(activation, &Budgets { genesis: Pace::Spent, ..roomy() }), Decision::Queue(Short::Pace(Paced::KeeperGenesis)));
            assert_eq!(decide(activation, &Budgets { prefix: Pace::Spent, ..roomy() }), Decision::Queue(Short::Pace(Paced::StorePrefix)));
        }
    }

    #[test]
    fn a_full_queue_refuses() {
        let budgets = Budgets { activations: 10, queued: 4, ..roomy() };
        assert_eq!(decide(Activation::Failover, &budgets), Decision::Refuse(ResidencyOverload::WakesInFlight));
    }

    fn load() -> Load { Load { memory_available: 1 << 30, open: 0, writes_in_flight: 0 } }

    #[test]
    fn the_default_open_cap_is_the_nodes_memory_over_the_idle_footprint_with_a_floor() {
        assert_eq!(max_open_for(512 << 20, AWAKE_IDLE_FOOTPRINT), 1_024);
        assert_eq!(max_open_for(16 << 30, AWAKE_IDLE_FOOTPRINT), 32_768);
        assert_eq!(max_open_for(1 << 20, AWAKE_IDLE_FOOTPRINT), MIN_OPEN);
        assert_eq!(max_open_for(1 << 40, AWAKE_IDLE_FOOTPRINT), 2_097_152);
        let options = AdmissionOptions::for_memory(512 << 20);
        assert_eq!((options.max_open, options.memory_per_open), (1_024, 512 << 10));
        assert_eq!(AdmissionOptions::default().max_open, 1_024, "the default node's 512 MiB");
    }

    #[test]
    fn admission_envelopes_scale_with_execution_memory() {
        let memory = 512 << 20;
        let small = AdmissionOptions::for_memory(memory);
        let large = AdmissionOptions::for_memory(4 * memory);
        assert_eq!((small.max_open, small.max_followed), (1_024, 1_024));
        assert_eq!((small.max_activations, small.max_queued), (32, 960));
        assert_eq!((small.geneses_per_second, small.prefix_reads_per_second), (64.0, 32.0));
        assert_eq!(small.max_activations, rtdb_database::attached::placed_opens_for(memory));
        assert_eq!(large.max_activations, 4 * small.max_activations);
        assert_eq!(large.geneses_per_second, 4.0 * small.geneses_per_second);
        assert_eq!(large.prefix_reads_per_second, 4.0 * small.prefix_reads_per_second);
        assert_eq!(large.max_queued, 4 * small.max_queued);
    }

    #[tokio::test]
    async fn a_single_activation_slot_can_serve_a_wake() {
        let admission = Admission::new(AdmissionOptions::for_memory(ACTIVATION_FOOTPRINT), rtdb_effects::system::monotonic());
        assert!(admission.admit(Activation::Wake, Uuid::nil(), 0, load).await.is_ok());
    }

    #[test]
    fn reported_utilization_covers_activations_and_refilling_genesis_tokens() {
        let det = rtdb_effects::deterministic::DeterministicEffects::new(
            rtdb_effects::deterministic::Seed(0),
            rtdb_effects::deterministic::FaultPlan::empty(),
        ).unwrap();
        let monotonic = Arc::clone(det.effects().monotonic());
        det.block_on(async move {
            let memory = 1 << 30;
            let options = AdmissionOptions {
                max_activations: 2, failover_share: 0.0, geneses_per_second: 1.0,
                ..AdmissionOptions::for_memory(memory)
            };
            let admission = Admission::new(options, Arc::clone(&monotonic));
            assert_eq!(admission.utilization(load(), memory), 0.0);
            let admitted = admission.admit(Activation::Wake, Uuid::nil(), 0, load).await.unwrap();
            assert_eq!(admission.utilization(load(), memory), 1.0);
            monotonic.sleep(Duration::from_secs(1)).await;
            assert_eq!(admission.utilization(load(), memory), 0.5);
            drop(admitted);
            assert_eq!(admission.utilization(load(), memory), 0.0);
            assert_eq!(admission.utilization(Load { open: options.max_open, ..load() }, memory), 1.0);
            assert_eq!(admission.utilization(Load { memory_available: options.memory_per_open, ..load() }, memory), 1.0);
        });
    }

    /// No park-to-admit path exists: an activation past the cap refuses `AwakeState`, so the caller tries the next node of
    /// the ring, and the node's idle parking is what frees a slot.
    #[tokio::test]
    async fn an_activation_past_the_default_open_cap_refuses_and_one_below_it_is_admitted() {
        let options = AdmissionOptions::for_memory(512 << 20);
        let admission = Admission::new(options, rtdb_effects::system::monotonic());
        let at = |open| move || Load { memory_available: 1 << 30, open, writes_in_flight: 0 };
        for activation in [Activation::Wake, Activation::Failover] {
            assert_eq!(admission.admit(activation, Uuid::from_u128(1), 0, at(options.max_open)).await.err(),
                Some(ResidencyOverload::AwakeState));
        }
        assert!(admission.admit(Activation::Wake, Uuid::from_u128(1), 0, at(options.max_open - 1)).await.is_ok());
    }

    #[tokio::test]
    async fn unrelated_databases_share_the_genesis_pace_without_a_key_pace() {
        let options = AdmissionOptions { geneses_per_second: 2.0, prefix_reads_per_second: 1.0, ..AdmissionOptions::default() };
        let admission = Admission::new(options, rtdb_effects::system::monotonic());
        let first = admission.admit(Activation::Failover, Uuid::from_u128(1), 0, load).await.unwrap();
        let second = admission.admit(Activation::Failover, Uuid::from_u128(2), 1, load).await.unwrap();
        drop((first, second));
        assert_eq!(admission.observed().iter().map(|event| event.decision).collect::<Vec<_>>(), [Decision::Admit, Decision::Admit]);
    }

    #[tokio::test]
    async fn a_refused_wake_leaves_the_reserved_slot_for_another_databases_recovery() {
        let options = AdmissionOptions { max_activations: 2, failover_share: 0.5, ..AdmissionOptions::default() };
        let admission = Admission::new(options, rtdb_effects::system::monotonic());
        let first = Uuid::from_u128(1);
        let second = Uuid::from_u128(2);
        let held = admission.admit(Activation::Wake, first, 0, load).await.unwrap();
        assert_eq!(admission.admit(Activation::Wake, second, 0, load).await.err(), Some(ResidencyOverload::WakesInFlight));
        let recovery = admission.admit(Activation::Failover, second, 0, load).await.unwrap();
        drop((held, recovery));
        assert!(admission.admit(Activation::Wake, second, 0, load).await.is_ok());
    }

    #[tokio::test]
    async fn a_queued_failover_is_admitted_once_an_activation_finishes() {
        let admission = Admission::new(AdmissionOptions { max_activations: 1, failover_share: 0.0, ..AdmissionOptions::default() }, rtdb_effects::system::monotonic());
        let held = admission.admit(Activation::Failover, Uuid::from_u128(1), 0, load).await.unwrap();
        let waiting = admission.admit(Activation::Failover, Uuid::from_u128(1), 0, load);
        let release = async { tokio::task::yield_now().await; drop(held); };
        let (admitted, ()) = futures::join!(waiting, release);
        assert!(admitted.is_ok(), "a recovery queues rather than refusing");
        assert_eq!(admission.admit(Activation::Wake, Uuid::from_u128(1), 0, load).await.err(),
            Some(ResidencyOverload::WakesInFlight), "a wake refuses while the only activation is taken");
    }

    #[tokio::test]
    async fn each_decision_is_observed_with_its_database() {
        let admission = Admission::new(AdmissionOptions { max_activations: 1, failover_share: 0.0, ..AdmissionOptions::default() }, rtdb_effects::system::monotonic());
        let (first, second) = (Uuid::from_u128(1), Uuid::from_u128(2));
        let _held = admission.admit(Activation::Wake, first, 0, load).await.unwrap();
        assert!(admission.admit(Activation::Wake, second, 1, load).await.is_err());
        assert_eq!(admission.observed(), vec![
            Observed { database: first, activation: Activation::Wake, decision: Decision::Admit },
            Observed { database: second, activation: Activation::Wake, decision: Decision::Refuse(ResidencyOverload::WakesInFlight) },
        ]);
    }

    #[tokio::test]
    async fn a_queued_request_refuses_after_its_wait() {
        let admission = Admission::new(AdmissionOptions {
            max_activations: 1, queue_within: Duration::from_millis(30), ..AdmissionOptions::default()
        }, rtdb_effects::system::monotonic());
        let _held = admission.admit(Activation::Failover, Uuid::from_u128(1), 0, load).await.unwrap();
        assert_eq!(admission.admit(Activation::Failover, Uuid::from_u128(1), 0, load).await.err(), Some(ResidencyOverload::WakesInFlight));
    }

    #[tokio::test]
    async fn round_robin_wake_queue_prevents_noisy_db_from_starving_sibling() {
        let admission = Arc::new(Admission::new(AdmissionOptions {
            max_activations: 1,
            failover_share: 0.0,
            geneses_per_second: 1_000.0,
            prefix_reads_per_second: 1_000.0,
            max_queued: 64,
            queue_within: Duration::from_secs(5),
            ..AdmissionOptions::default()
        }, rtdb_effects::system::monotonic()));
        let noisy_db = Uuid::from_u128(0xAA);
        let sibling_db = Uuid::from_u128(0xBB);

        // Hold the sole activation slot so subsequent requests enqueue.
        let initial = admission.admit(Activation::Failover, Uuid::from_u128(1), 0, load).await.unwrap();
        let order = Arc::new(Mutex::new(Vec::new()));
        let mut tasks = Vec::new();

        // Noisy DB bursts 6 queued requests first, followed by 3 from sibling DB.
        for _ in 0..6 {
            let adm = Arc::clone(&admission);
            let order = Arc::clone(&order);
            tasks.push(tokio::spawn(async move {
                let lease = adm.admit(Activation::Failover, noisy_db, 1, load).await.unwrap();
                order.lock().push(noisy_db);
                tokio::task::yield_now().await;
                drop(lease);
            }));
        }
        // Let noisy_db tasks enqueue first.
        for _ in 0..10 { tokio::task::yield_now().await; }
        for _ in 0..3 {
            let adm = Arc::clone(&admission);
            let order = Arc::clone(&order);
            tasks.push(tokio::spawn(async move {
                let lease = adm.admit(Activation::Failover, sibling_db, 2, load).await.unwrap();
                order.lock().push(sibling_db);
                tokio::task::yield_now().await;
                drop(lease);
            }));
        }
        // Wait until all 9 waiters are enqueued.
        while admission.state.lock().queue.waiting.len() < 9 {
            tokio::task::yield_now().await;
        }
        // Release the initial slot and let the queue drain all 9 queued activations.
        drop(initial);
        for task in tasks { task.await.unwrap(); }

        let served = order.lock().clone();
        assert_eq!(served.len(), 9);
        // In round-robin order, sibling_db receives all 3 of its turns within the first 6 activations (alternating A, B, A, B, A, B),
        // rather than starving behind all 6 of noisy_db's burst requests!
        let sibling_in_first_six = served[..6].iter().filter(|&&id| id == sibling_db).count();
        assert_eq!(sibling_in_first_six, 3, "sibling DB must not be starved by noisy DB burst: {served:?}");
    }

    /// A recovery that is dropped while it queues, or once it is admitted, gives its place to the next one.
    #[tokio::test]
    async fn an_activation_dropped_at_any_await_keeps_no_place() {
        let options = AdmissionOptions { max_activations: 1, failover_share: 0.0, ..AdmissionOptions::default() };
        let awaits = rtdb_effects::cancel::at_every_await(
            async || Admission::new(options, rtdb_effects::system::monotonic()),
            async |admission| {
                let held = admission.admit(Activation::Failover, Uuid::from_u128(1), 0, load).await.unwrap();
                let queued = admission.admit(Activation::Failover, Uuid::from_u128(2), 0, load);
                let (admitted, ()) = futures::join!(queued, async {
                    tokio::task::yield_now().await;
                    drop(held);
                });
                let _admitted = admitted.unwrap();
                tokio::task::yield_now().await;
            },
            async |admission, _| {
                {
                    let state = admission.state.lock();
                    assert_eq!((state.queue.held, state.queue.waiting.len(), state.signals.len()), (0, 0, 0));
                }
                let mut next = Box::pin(admission.admit(Activation::Failover, Uuid::from_u128(3), 0, load));
                assert!(matches!(futures::poll!(&mut next), std::task::Poll::Ready(Ok(_))));
            },
        ).await;
        assert!(awaits >= 2, "it was dropped while it queued and after it");
    }
}
