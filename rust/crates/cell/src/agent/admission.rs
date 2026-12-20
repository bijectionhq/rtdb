//! Node admission and pacing (IDEAL §9): one pure function over the node's budgets, [`decide`], answers every
//! activation with `Admit`, `Queue` or `Refuse`; [`Admission`] is the shell that keeps the budgets and holds what
//! queues.
//!
//! The budgets are the node's memory, the databases it has open, the writes in flight on them, the activations in
//! flight, keeper geneses, and reads of a storage prefix. A capacity the node lacks refuses, so the caller tries the
//! next node of the ring. A wake refuses past its share of the activations. A recovery storm after a zone loss queues on
//! activations and paces rather than refusing, up to a bounded queue and wait.

use rtdb_database::attached::AWAKE_IDLE_FOOTPRINT;
use std::{collections::{BTreeMap, HashMap, VecDeque}, sync::Arc};
use std::time::Duration;

use parking_lot::Mutex;
use crate::residency::ResidencyOverload;
use tokio::sync::Notify;
use tokio::time::Instant;
use uuid::Uuid;

/// Which share of the activations a request draws on.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Activation {
    /// A parked database woken by a client.
    Wake,
    /// A recovery: the head names a silent writer, or a planned move or handoff names this node.
    Failover,
}

/// A shared resource admission paces.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Paced {
    /// A keeper genesis for the segment an activation seals onto.
    KeeperGenesis,
    /// Reads of the storage prefix an activation opens from.
    StorePrefix,
}

/// One pace as the shell found it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Pace {
    /// A token is there to take.
    Ready,
    /// No token until the pace refills.
    Spent,
}

/// What [`decide`] holds short when it queues.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Short {
    Activations,
    Pace(Paced),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Decision {
    Admit,
    Queue(Short),
    Refuse(ResidencyOverload),
}

/// The node's budgets at one moment, with the limits they are held to.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Budgets {
    /// Execution memory free on the node.
    pub memory_available: u64,
    /// The memory one more open database needs free.
    pub memory_per_open: u64,
    pub open: usize,
    pub max_open: usize,
    /// Splices and calls in flight on the databases the node writes.
    pub writes_in_flight: usize,
    pub max_writes_in_flight: Option<usize>,
    pub activations: usize,
    pub max_activations: usize,
    /// The activations only failovers may use.
    pub failover_reserved: usize,
    pub genesis: Pace,
    pub prefix: Pace,
    /// Requests queued now, this one excluded.
    pub queued: usize,
    pub max_queued: usize,
}

/// Admission. Pure.
pub fn decide(activation: Activation, budgets: &Budgets) -> Decision {
    if budgets.memory_available <= budgets.memory_per_open
        || budgets.open >= budgets.max_open
    {
        return Decision::Refuse(ResidencyOverload::AwakeState);
    }
    let short = if budgets.max_writes_in_flight.is_some_and(|max| budgets.writes_in_flight >= max)
        || budgets.activations >= budgets.max_activations.max(1)
    {
        Some(Short::Activations)
    } else if activation == Activation::Wake
        && budgets.activations >= budgets.max_activations.max(1).saturating_sub(budgets.failover_reserved)
    {
        return Decision::Refuse(ResidencyOverload::WakesInFlight);
    } else {
        [(budgets.genesis, Paced::KeeperGenesis), (budgets.prefix, Paced::StorePrefix)]
            .into_iter().find(|(pace, _)| *pace == Pace::Spent).map(|(_, paced)| Short::Pace(paced))
    };
    match short {
        None => Decision::Admit,
        Some(Short::Activations) if activation == Activation::Wake => Decision::Refuse(ResidencyOverload::WakesInFlight),
        Some(_) if budgets.queued >= budgets.max_queued => Decision::Refuse(ResidencyOverload::WakesInFlight),
        Some(short) => Decision::Queue(short),
    }
}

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
    slots_for(memory_bytes, per_open.max(1)).max(MIN_OPEN)
}

// Activating holds both current metadata and a candidate view.
const ACTIVATION_FOOTPRINT: u64 = 2 * AWAKE_IDLE_FOOTPRINT;

fn slots_for(memory_bytes: u64, footprint: u64) -> usize {
    usize::try_from(memory_bytes / footprint).unwrap_or(usize::MAX).max(1)
}

impl AdmissionOptions {
    /// The default limits for a node whose execution memory is `memory_bytes`.
    pub fn for_memory(memory_bytes: u64) -> Self {
        let max_activations = slots_for(memory_bytes, ACTIVATION_FOOTPRINT);
        let queue_within = Duration::from_secs(30);
        Self {
            max_activations,
            failover_share: 0.2,
            max_open: max_open_for(memory_bytes, AWAKE_IDLE_FOOTPRINT),
            max_followed: max_open_for(memory_bytes, AWAKE_IDLE_FOOTPRINT),
            max_writes_in_flight: None,
            memory_per_open: AWAKE_IDLE_FOOTPRINT,
            geneses_per_second: slots_for(memory_bytes, AWAKE_IDLE_FOOTPRINT) as f64,
            prefix_reads_per_second: max_activations as f64,
            max_queued: max_activations.saturating_mul(queue_within.as_secs() as usize),
            queue_within,
        }
    }

    fn failover_reserved(&self) -> usize {
        let slots = self.max_activations.max(1);
        if slots == 1 { return 0; }
        ((slots as f32) * self.failover_share.clamp(0.0, 1.0)).ceil() as usize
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

struct Waiter {
    id: u64,
    notify: Arc<Notify>,
}

struct State {
    activations: usize,
    queued: usize,
    geneses: Bucket,
    prefixes: HashMap<u8, Bucket>,
    /// Per-database FIFO queues of waiting activations, drained in Deficit Round-Robin order.
    waiters: BTreeMap<Uuid, VecDeque<Waiter>>,
    /// Active databases with queued waiters in Deficit Round-Robin rotation order.
    rr_order: VecDeque<Uuid>,
    /// Deficit credits per waiting database.
    deficits: HashMap<Uuid, u64>,
    next_waiter_id: u64,
    /// Targeted waiter chosen by [`State::wake_next_fair`] for the next freed activation slot.
    granted_waiter: Option<u64>,
    /// The newest decisions, oldest first, at most [`MAX_OBSERVED`] ([`Admission::observed`]).
    observed: VecDeque<Observed>,
}

impl State {
    fn enqueue_waiter(&mut self, database: Uuid) -> (u64, Arc<Notify>) {
        let id = self.next_waiter_id;
        self.next_waiter_id = self.next_waiter_id.wrapping_add(1);
        let notify = Arc::new(Notify::new());
        let queue = self.waiters.entry(database).or_default();
        let first_for_db = queue.is_empty();
        queue.push_back(Waiter { id, notify: Arc::clone(&notify) });
        if first_for_db {
            self.rr_order.push_back(database);
            self.deficits.entry(database).or_insert(0);
        }
        self.queued += 1;
        (id, notify)
    }

    fn has_waiter(&self, waiter_id: u64) -> bool {
        self.waiters.values().any(|queue| queue.iter().any(|w| w.id == waiter_id))
    }

    fn take_waiter(&mut self, database: Uuid, waiter_id: u64) -> bool {
        let Some(queue) = self.waiters.get_mut(&database) else { return false };
        let Some(pos) = queue.iter().position(|w| w.id == waiter_id) else { return false };
        queue.remove(pos);
        self.queued = self.queued.saturating_sub(1);
        if queue.is_empty() {
            self.waiters.remove(&database);
            self.rr_order.retain(|db| *db != database);
            self.deficits.remove(&database);
        }
        true
    }

    fn remove_waiter(&mut self, database: Uuid, waiter_id: u64) {
        self.take_waiter(database, waiter_id);
        if self.granted_waiter == Some(waiter_id) {
            self.granted_waiter = None;
            self.wake_next_fair();
        }
    }

    /// Wakes exactly one waiter from the next database in Deficit Round-Robin order,
    /// avoiding thundering-herd wakeups and preventing one DB's burst from starving siblings.
    fn wake_next_fair(&mut self) {
        while let Some(db) = self.rr_order.pop_front() {
            let Some(queue) = self.waiters.get(&db) else {
                self.deficits.remove(&db);
                continue;
            };
            let Some(front) = queue.front() else {
                self.waiters.remove(&db);
                self.deficits.remove(&db);
                continue;
            };
            let deficit = self.deficits.entry(db).or_insert(0);
            *deficit = deficit.saturating_add(1);
            if *deficit >= 1 {
                *deficit -= 1;
                self.granted_waiter = Some(front.id);
                front.notify.notify_one();
                self.rr_order.push_back(db);
                return;
            }
            self.rr_order.push_back(db);
        }
        self.granted_waiter = None;
    }
}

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
/// Deficit Round-Robin wake queue. Every release wakes only the next fair database's front waiter.
pub struct Admission {
    monotonic: Arc<dyn logkeeper_contract::effects::Monotonic>,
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
        state.activations -= 1;
        state.wake_next_fair();
    }
}

struct WaiterGuard<'a> {
    admission: &'a Admission,
    database: Uuid,
    entry: Option<(u64, Arc<Notify>)>,
}

impl Drop for WaiterGuard<'_> {
    fn drop(&mut self) {
        if let Some((id, _)) = self.entry.take() {
            self.admission.state.lock().remove_waiter(self.database, id);
        }
    }
}

impl Admission {
    pub fn new(options: AdmissionOptions, monotonic: Arc<dyn logkeeper_contract::effects::Monotonic>) -> Self {
        let now = tokio::time::Instant::from_std(monotonic.now().into_std());
        Self {
            monotonic,
            state: Mutex::new(State {
                activations: 0, queued: 0,
                geneses: Bucket::new(options.geneses_per_second, now),
                prefixes: HashMap::new(),
                waiters: BTreeMap::new(),
                rr_order: VecDeque::new(),
                deficits: HashMap::new(),
                next_waiter_id: 1,
                granted_waiter: None,
                observed: VecDeque::new(),
            }),
            options,
        }
    }

    /// Admits an activation under a storage prefix, reevaluating `load` until admitted, refused or the wait expires.
    /// Queued waiters are woken in fair per-database Deficit Round-Robin order with targeted single-waiter wakeups.
    pub async fn admit(&self, activation: Activation, database: Uuid, prefix: u8, load: impl Fn() -> Load)
        -> std::result::Result<Admitted<'_>, ResidencyOverload>
    {
        let deadline = tokio::time::Instant::from_std(self.monotonic.now().into_std()) + self.options.queue_within;
        let mut guard = WaiterGuard { admission: self, database, entry: None };
        loop {
            let decision = self.step(activation, database, prefix, load(), &mut guard.entry);
            match decision {
                Decision::Admit => return Ok(Admitted { admission: self }),
                Decision::Refuse(cause) => return Err(cause),
                Decision::Queue(_) => {}
            }
            let now = tokio::time::Instant::from_std(self.monotonic.now().into_std());
            if now >= deadline {
                drop(guard);
                return Err(ResidencyOverload::WakesInFlight);
            }
            let notify = Arc::clone(&guard.entry.as_ref().expect("queued waiter registered").1);
            // A pace refills with time, not with a release: look again within a tick even if nothing notifies.
            let tick = Duration::from_millis(50).min(deadline - now);
            let _ = tokio::time::timeout(tick, notify.notified()).await;
        }
    }

    /// The newest decisions this node took, oldest first.
    pub fn observed(&self) -> Vec<Observed> { self.state.lock().observed.iter().copied().collect() }

    pub(crate) fn options(&self) -> AdmissionOptions { self.options }

    /// Whether the node's current load would refuse an activation with `ResidencyOverload::AwakeState`.
    pub(crate) fn is_awake_pressured(&self, load: Load) -> bool {
        load.memory_available <= self.options.memory_per_open || load.open >= self.options.max_open
    }

    pub(super) fn utilization(&self, load: Load, memory_limit: u64) -> f64 {
        let options = &self.options;
        let now = tokio::time::Instant::from_std(self.monotonic.now().into_std());
        let state = self.state.lock();
        let tokens = state.geneses.tokens_at(options.geneses_per_second, now);
        let genesis_used = if tokens < 1.0 {
            1.0
        } else {
            1.0 - tokens / options.geneses_per_second.max(1.0)
        };
        let wake_slots = options.max_activations.max(1).saturating_sub(options.failover_reserved());
        let wake_used = fraction_used(state.activations, wake_slots);
        let open_used = fraction_used(load.open, options.max_open);
        let writes_used = options.max_writes_in_flight.map_or(0.0, |limit| fraction_used(load.writes_in_flight, limit));
        let memory_used = if load.memory_available <= options.memory_per_open {
            1.0
        } else {
            1.0 - load.memory_available.min(memory_limit) as f64 / memory_limit.max(1) as f64
        };
        memory_used.max(open_used).max(wake_used).max(writes_used).max(genesis_used)
    }

    /// One decision under the lock, and its effect on the state.
    fn step(
        &self, activation: Activation, database: Uuid, prefix: u8, load: Load,
        waiter: &mut Option<(u64, Arc<Notify>)>,
    ) -> Decision {
        let options = &self.options;
        let now = tokio::time::Instant::from_std(self.monotonic.now().into_std());
        let mut state = self.state.lock();
        let state = &mut *state;
        // Respect a pending fair DRR wakeup grant so a timer tick on another waiter cannot steal a sibling DB's slot.
        if let Some(granted_id) = state.granted_waiter {
            let is_granted = waiter.as_ref().is_some_and(|(id, _)| *id == granted_id);
            if !is_granted && state.has_waiter(granted_id) {
                if waiter.is_none() {
                    if state.queued >= options.max_queued {
                        return Decision::Refuse(ResidencyOverload::WakesInFlight);
                    }
                    *waiter = Some(state.enqueue_waiter(database));
                }
                return Decision::Queue(Short::Activations);
            }
            if !is_granted {
                state.granted_waiter = None;
            }
        }
        let genesis = state.geneses.pace(options.geneses_per_second, now);
        let prefix_bucket = state.prefixes.entry(prefix).or_insert_with(|| Bucket::new(options.prefix_reads_per_second, now));
        let prefix_pace = prefix_bucket.pace(options.prefix_reads_per_second, now);
        let max_activations = options.max_activations.max(1);
        let is_queued = waiter.is_some();
        let budgets = Budgets {
            memory_available: load.memory_available,
            memory_per_open: options.memory_per_open,
            open: load.open,
            max_open: options.max_open,
            writes_in_flight: load.writes_in_flight,
            max_writes_in_flight: options.max_writes_in_flight,
            activations: state.activations,
            max_activations,
            failover_reserved: options.failover_reserved(),
            genesis, prefix: prefix_pace,
            queued: state.queued.saturating_sub(usize::from(is_queued)),
            max_queued: options.max_queued,
        };
        let decision = decide(activation, &budgets);
        if state.observed.len() >= MAX_OBSERVED { state.observed.pop_front(); }
        state.observed.push_back(Observed { database, activation, decision });
        match decision {
            Decision::Admit => {
                state.geneses.take();
                if let Some(bucket) = state.prefixes.get_mut(&prefix) { bucket.take(); }
                state.activations += 1;
                if let Some((id, _)) = waiter.take() {
                    state.take_waiter(database, id);
                    if state.granted_waiter == Some(id) {
                        state.granted_waiter = None;
                    }
                }
            }
            Decision::Refuse(_) => {
                if let Some((id, _)) = waiter.take() {
                    state.remove_waiter(database, id);
                }
            }
            Decision::Queue(_) => {
                if waiter.is_none() {
                    *waiter = Some(state.enqueue_waiter(database));
                }
            }
        }
        decision
    }
}

fn fraction_used(used: usize, limit: usize) -> f64 {
    if limit == 0 { 1.0 } else { used.min(limit) as f64 / limit as f64 }
}

/// The hashed storage prefix a database's objects sit under, for pacing.
pub fn store_prefix(db: Uuid) -> u8 { rtdb_cell_due::due_queue::due_prefix(&db.simple().to_string()) }

#[cfg(test)]
mod tests {
    use super::*;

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
        assert_eq!(max_open_for(512 << 20, AWAKE_IDLE_FOOTPRINT), 64);
        assert_eq!(max_open_for(16 << 30, AWAKE_IDLE_FOOTPRINT), 2_048);
        assert_eq!(max_open_for(16 << 20, AWAKE_IDLE_FOOTPRINT), MIN_OPEN);
        assert_eq!(max_open_for(1 << 40, AWAKE_IDLE_FOOTPRINT), 131_072);
        let options = AdmissionOptions::for_memory(512 << 20);
        assert_eq!((options.max_open, options.memory_per_open), (64, AWAKE_IDLE_FOOTPRINT));
        assert_eq!(AdmissionOptions::default().max_open, 64, "the default node's 512 MiB");
    }

    #[test]
    fn admission_envelopes_scale_with_execution_memory() {
        let memory = 512 << 20;
        let small = AdmissionOptions::for_memory(memory);
        let large = AdmissionOptions::for_memory(4 * memory);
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
    async fn deficit_round_robin_wake_queue_prevents_noisy_db_from_starving_sibling() {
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
        while admission.state.lock().queued < 9 {
            tokio::task::yield_now().await;
        }
        // Release the initial slot and let DRR drain all 9 queued activations.
        drop(initial);
        for task in tasks { task.await.unwrap(); }

        let served = order.lock().clone();
        assert_eq!(served.len(), 9);
        // Under DRR, sibling_db receives all 3 of its turns within the first 6 activations (alternating A, B, A, B, A, B),
        // rather than starving behind all 6 of noisy_db's burst requests!
        let sibling_in_first_six = served[..6].iter().filter(|&&id| id == sibling_db).count();
        assert_eq!(sibling_in_first_six, 3, "sibling DB must not be starved by noisy DB burst: {served:?}");
    }
}
