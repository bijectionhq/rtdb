//! Node admission and pacing (IDEAL §9): one pure function over the node's budgets, [`decide`], answers every
//! activation with `Admit`, `Queue` or `Refuse`; [`Admission`] is the shell that keeps the budgets and holds what
//! queues.
//!
//! The budgets are the node's memory, the databases it has open, the writes in flight on them, the activations in
//! flight, and three paces for shared resources: KMS unwraps, batched per lineage, keeper geneses, and reads of a
//! storage prefix. A capacity the node lacks refuses, so the caller tries the next node of the ring. A wake refuses
//! past its share of the activations; a failover is a recovery, and a recovery storm after a zone loss queues on
//! activations and paces rather than refusing, up to a bounded queue and wait.

use std::collections::{HashMap, VecDeque};
use std::time::Duration;

use parking_lot::Mutex;
use rtdb_keys::storage::ObjectStore;
use rtdb_types::OverloadCause;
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
    /// A KMS unwrap of a lineage key no activation on this node unwrapped within the key lease.
    KmsUnwrap,
    /// A keeper genesis for the segment an activation seals onto.
    KeeperGenesis,
    /// Reads of the storage prefix an activation opens from.
    StorePrefix,
}

/// One pace as the shell found it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Pace {
    /// This activation costs nothing of it: its lineage key is cached, or an activation already in flight unwraps it.
    Free,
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
    Refuse(OverloadCause),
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
    pub unwrap: Pace,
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
        return Decision::Refuse(OverloadCause::AwakeState);
    }
    let short = if budgets.max_writes_in_flight.is_some_and(|max| budgets.writes_in_flight >= max)
        || budgets.activations >= budgets.max_activations.max(1)
    {
        Some(Short::Activations)
    } else if activation == Activation::Wake
        && budgets.activations >= budgets.max_activations.max(1).saturating_sub(budgets.failover_reserved)
    {
        return Decision::Refuse(OverloadCause::WakesInFlight);
    } else {
        [(budgets.unwrap, Paced::KmsUnwrap), (budgets.genesis, Paced::KeeperGenesis), (budgets.prefix, Paced::StorePrefix)]
            .into_iter().find(|(pace, _)| *pace == Pace::Spent).map(|(_, paced)| Short::Pace(paced))
    };
    match short {
        None => Decision::Admit,
        Some(Short::Activations) if activation == Activation::Wake => Decision::Refuse(OverloadCause::WakesInFlight),
        Some(_) if budgets.queued >= budgets.max_queued => Decision::Refuse(OverloadCause::WakesInFlight),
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
    pub max_writes_in_flight: Option<usize>,
    /// The memory one more open database needs free: [`AWAKE_IDLE_FOOTPRINT`] by default.
    pub memory_per_open: u64,
    pub kms_unwraps_per_second: f64,
    pub geneses_per_second: f64,
    /// Opens per second from one hashed storage prefix.
    pub prefix_reads_per_second: f64,
    /// How long an unwrapped lineage key stays cached on the node, so its family's next activations unwrap nothing.
    pub unwrap_lease: Duration,
    pub max_queued: usize,
    /// How long a queued request waits before it refuses.
    pub queue_within: Duration,
}

/// The fixed footprint of one awake, idle database, estimated from its bounded structures: the `MultiServing` with its
/// write pipeline's command queues and driver tasks (under 256 KiB), the `BoundedCatalog`'s root image, top-table list and
/// sketch images, whose pages live in the node's shared page cache (a table entry per `FoldMetaLimits::tables`, 16,384,
/// at about 64 B: 1 MiB), the `FoldMeta` under `FoldMetaLimits`' linear bounds (table definitions 1 MiB, custody
/// placements 65,536 at about 64 B: 4 MiB, holds, pins and writer transitions under 256 KiB), and the live index's
/// empty tables (under 1 MiB). Rounded up to 8 MiB.
pub const AWAKE_IDLE_FOOTPRINT: u64 = 8 << 20;

/// The fewest databases a node admits by default, however small its memory.
pub const MIN_OPEN: usize = 8;

/// The most databases a node admits by default, however large its memory: the drain and the collection audit still
/// walk every held database.
pub const MAX_OPEN: usize = 4_096;

/// How many awake databases `memory_bytes` holds at `per_open` each, within [`MIN_OPEN`] and [`MAX_OPEN`].
pub fn max_open_for(memory_bytes: u64, per_open: u64) -> usize {
    usize::try_from(memory_bytes / per_open.max(1)).unwrap_or(usize::MAX).clamp(MIN_OPEN, MAX_OPEN)
}

impl AdmissionOptions {
    /// The default limits for a node whose execution memory is `memory_bytes`.
    pub fn for_memory(memory_bytes: u64) -> Self {
        Self {
            max_activations: 64,
            failover_share: 0.2,
            max_open: max_open_for(memory_bytes, AWAKE_IDLE_FOOTPRINT),
            max_writes_in_flight: None,
            memory_per_open: AWAKE_IDLE_FOOTPRINT,
            kms_unwraps_per_second: 50.0,
            geneses_per_second: 100.0,
            prefix_reads_per_second: 200.0,
            unwrap_lease: Duration::from_secs(3_600),
            max_queued: 1_024,
            queue_within: Duration::from_secs(30),
        }
    }
}

impl Default for AdmissionOptions {
    /// The limits for the default node's execution memory.
    fn default() -> Self { Self::for_memory(rtdb_session::node_runtime::NodeOptions::default().execution_memory_bytes as u64) }
}

/// The node's own load, which the agent reads at each decision.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Load {
    pub memory_available: u64,
    pub open: usize,
    pub writes_in_flight: usize,
}

/// The fork family whose lineage key an activation unwraps, named by its founder's database id.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Lineage(pub Uuid);

/// A token bucket: `rate` a second, at most one second's worth held.
#[derive(Debug)]
struct Bucket {
    tokens: f64,
    at: Instant,
}

impl Bucket {
    fn new(rate: f64, now: Instant) -> Self { Self { tokens: rate.max(1.0), at: now } }

    fn pace(&mut self, rate: f64, now: Instant) -> Pace {
        let burst = rate.max(1.0);
        self.tokens = (self.tokens + rate * now.saturating_duration_since(self.at).as_secs_f64()).min(burst);
        self.at = now;
        if self.tokens >= 1.0 { Pace::Ready } else { Pace::Spent }
    }

    fn take(&mut self) { self.tokens -= 1.0; }
}

struct State {
    activations: usize,
    queued: usize,
    unwraps: Bucket,
    geneses: Bucket,
    prefixes: HashMap<u8, Bucket>,
    /// When each lineage key was last unwrapped, or is being unwrapped, by an activation on this node.
    unwrapped: HashMap<Lineage, Instant>,
    /// The newest decisions, oldest first, at most [`MAX_OBSERVED`] ([`Admission::observed`]).
    observed: VecDeque<Observed>,
}

/// One decision [`Admission`] took: which fork family it paced, for which activation, and what it decided. A queued
/// request is observed at each of its decisions, so a deferral shows as `Queue` before its `Admit` or `Refuse`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Observed {
    pub lineage: Lineage,
    pub activation: Activation,
    pub decision: Decision,
}

/// The most decisions [`Admission`] keeps for observation.
const MAX_OBSERVED: usize = 256;

/// Monitor Object: the node's admission state, which queued requests wait on. One lock, and every release or refill
/// is a reason to re-evaluate, so a waiter arriving later may reach a different verdict.
pub struct Admission {
    clock: &'static dyn rtdb_types::HostClock,
    options: AdmissionOptions,
    state: Mutex<State>,
    changed: Notify,
    /// Each database's resolved family: a birth record never changes, so a resolution holds for good.
    families: Mutex<HashMap<Uuid, Lineage>>,
}

/// The most resolved families [`Admission`] keeps before it forgets them all.
const MAX_FAMILIES: usize = 1 << 16;

/// One admitted activation, counted until it installs or fails.
pub struct Admitted<'a> {
    admission: &'a Admission,
}

impl Drop for Admitted<'_> {
    fn drop(&mut self) {
        self.admission.state.lock().activations -= 1;
        self.admission.changed.notify_waiters();
    }
}

impl Admission {
    pub fn new(options: AdmissionOptions, clock: &'static dyn rtdb_types::HostClock) -> Self {
        let now = Instant::from_std(clock.runtime_now());
        Self {
            clock,
            state: Mutex::new(State {
                activations: 0, queued: 0,
                unwraps: Bucket::new(options.kms_unwraps_per_second, now),
                geneses: Bucket::new(options.geneses_per_second, now),
                prefixes: HashMap::new(),
                unwrapped: HashMap::new(),
                observed: VecDeque::new(),
            }),
            options,
            changed: Notify::new(),
            families: Mutex::new(HashMap::new()),
        }
    }

    /// The fork family `db` paces as, the founder storage's [`rtdb_keys::storage::crypt::lineage_secrets::lineage_of`] resolves from its birth records,
    /// cached once found: forks of one family share one unwrap pace, as they share one lineage key. A database whose
    /// family is unresolved now (no birth record, or a chain storage cannot read) paces as its own; its open still
    /// resolves the lineage and refuses there if it must.
    pub async fn family(&self, store: &dyn ObjectStore, db: Uuid) -> Lineage {
        if let Some(family) = self.families.lock().get(&db) { return *family; }
        let Ok(founder) = rtdb_keys::storage::crypt::lineage_secrets::lineage_of(store, db).await else { return Lineage(db) };
        let family = Lineage(founder);
        let mut families = self.families.lock();
        if families.len() >= MAX_FAMILIES { families.clear(); }
        families.insert(db, family);
        family
    }

    /// Admits one activation of a database of `lineage` stored under `prefix`, queueing while [`decide`] says so, for at
    /// most `queue_within`. `load` is read again at each decision.
    pub async fn admit(&self, activation: Activation, lineage: Lineage, prefix: u8, load: impl Fn() -> Load)
        -> std::result::Result<Admitted<'_>, OverloadCause>
    {
        let deadline = Instant::from_std(self.clock.runtime_now()) + self.options.queue_within;
        let mut queued = false;
        loop {
            let changed = self.changed.notified();
            let decision = self.step(activation, lineage, prefix, load(), &mut queued);
            match decision {
                Decision::Admit => return Ok(Admitted { admission: self }),
                Decision::Refuse(cause) => return Err(cause),
                Decision::Queue(_) => {}
            }
            let now = Instant::from_std(self.clock.runtime_now());
            if now >= deadline {
                self.dequeue(&mut queued);
                return Err(OverloadCause::WakesInFlight);
            }
            // A pace refills with time, not with a release: look again within a tick even if nothing notifies.
            let tick = Duration::from_millis(50).min(deadline - now);
            let _ = tokio::time::timeout(tick, changed).await;
        }
    }

    /// The newest decisions this node took, oldest first: an observation of admission per fork family, for tests and
    /// diagnostics. Bounded; older decisions are forgotten.
    pub fn observed(&self) -> Vec<Observed> { self.state.lock().observed.iter().copied().collect() }

    fn dequeue(&self, queued: &mut bool) {
        if std::mem::take(queued) {
            self.state.lock().queued -= 1;
        }
    }

    /// One decision under the lock, and its effect on the state.
    fn step(&self, activation: Activation, lineage: Lineage, prefix: u8, load: Load, queued: &mut bool) -> Decision {
        let options = &self.options;
        let now = Instant::from_std(self.clock.runtime_now());
        let mut state = self.state.lock();
        let state = &mut *state;
        let unwrap = match state.unwrapped.get(&lineage) {
            Some(at) if now.saturating_duration_since(*at) < options.unwrap_lease => Pace::Free,
            _ => state.unwraps.pace(options.kms_unwraps_per_second, now),
        };
        let genesis = state.geneses.pace(options.geneses_per_second, now);
        let prefix_bucket = state.prefixes.entry(prefix).or_insert_with(|| Bucket::new(options.prefix_reads_per_second, now));
        let prefix_pace = prefix_bucket.pace(options.prefix_reads_per_second, now);
        let max_activations = options.max_activations.max(1);
        let budgets = Budgets {
            memory_available: load.memory_available,
            memory_per_open: options.memory_per_open,
            open: load.open,
            max_open: options.max_open,
            writes_in_flight: load.writes_in_flight,
            max_writes_in_flight: options.max_writes_in_flight,
            activations: state.activations,
            max_activations,
            failover_reserved: ((max_activations as f32) * options.failover_share.clamp(0.0, 1.0)).ceil() as usize,
            unwrap, genesis, prefix: prefix_pace,
            queued: state.queued - usize::from(*queued),
            max_queued: options.max_queued,
        };
        let decision = decide(activation, &budgets);
        if state.observed.len() >= MAX_OBSERVED { state.observed.pop_front(); }
        state.observed.push_back(Observed { lineage, activation, decision });
        match decision {
            Decision::Admit => {
                if unwrap == Pace::Ready {
                    state.unwraps.take();
                    state.unwrapped.insert(lineage, now);
                }
                state.geneses.take();
                if let Some(bucket) = state.prefixes.get_mut(&prefix) { bucket.take(); }
                state.activations += 1;
                if std::mem::take(queued) { state.queued -= 1; }
                state.unwrapped.retain(|_, at| now.saturating_duration_since(*at) < options.unwrap_lease);
            }
            Decision::Refuse(_) => {
                if std::mem::take(queued) { state.queued -= 1; }
            }
            Decision::Queue(_) => {
                if !*queued {
                    *queued = true;
                    state.queued += 1;
                }
            }
        }
        decision
    }
}

/// The hashed storage prefix a database's objects sit under, for pacing.
pub fn store_prefix(db: Uuid) -> u8 { rtdb_store::directory::registers::due::due_prefix(&db.simple().to_string()) }

#[cfg(test)]
mod tests {
    use rtdb_store::ObjectStore as _;
    use super::*;

    fn roomy() -> Budgets {
        Budgets {
            memory_available: 1 << 30, memory_per_open: 1 << 20, open: 10, max_open: 100,
            writes_in_flight: 0, max_writes_in_flight: Some(1_000), activations: 0, max_activations: 10, failover_reserved: 2,
            unwrap: Pace::Ready, genesis: Pace::Ready, prefix: Pace::Ready, queued: 0, max_queued: 4,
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
            assert_eq!(decide(Activation::Wake, &budgets), Decision::Refuse(OverloadCause::AwakeState));
            assert_eq!(decide(Activation::Failover, &budgets), Decision::Refuse(OverloadCause::AwakeState));
        }
    }

    #[test]
    fn the_failover_share_is_kept_from_wakes() {
        let budgets = Budgets { activations: 8, ..roomy() };
        assert_eq!(decide(Activation::Wake, &budgets), Decision::Refuse(OverloadCause::WakesInFlight));
        assert_eq!(decide(Activation::Failover, &budgets), Decision::Admit);
    }

    #[test]
    fn a_recovery_storm_queues_where_a_wake_refuses() {
        let full = Budgets { activations: 10, ..roomy() };
        assert_eq!(decide(Activation::Failover, &full), Decision::Queue(Short::Activations));
        assert_eq!(decide(Activation::Wake, &full), Decision::Refuse(OverloadCause::WakesInFlight));
        let busy = Budgets { writes_in_flight: 1_000, ..roomy() };
        assert_eq!(decide(Activation::Failover, &busy), Decision::Queue(Short::Activations));
    }

    #[test]
    fn a_spent_pace_queues_both_kinds_and_a_free_one_costs_nothing() {
        let spent = Budgets { unwrap: Pace::Spent, ..roomy() };
        assert_eq!(decide(Activation::Wake, &spent), Decision::Queue(Short::Pace(Paced::KmsUnwrap)));
        assert_eq!(decide(Activation::Failover, &spent), Decision::Queue(Short::Pace(Paced::KmsUnwrap)));
        assert_eq!(decide(Activation::Wake, &Budgets { unwrap: Pace::Free, ..roomy() }), Decision::Admit);
        assert_eq!(decide(Activation::Failover, &Budgets { genesis: Pace::Spent, ..roomy() }), Decision::Queue(Short::Pace(Paced::KeeperGenesis)));
        assert_eq!(decide(Activation::Failover, &Budgets { prefix: Pace::Spent, ..roomy() }), Decision::Queue(Short::Pace(Paced::StorePrefix)));
    }

    #[test]
    fn a_full_queue_refuses() {
        let budgets = Budgets { activations: 10, queued: 4, ..roomy() };
        assert_eq!(decide(Activation::Failover, &budgets), Decision::Refuse(OverloadCause::WakesInFlight));
    }

    fn load() -> Load { Load { memory_available: 1 << 30, open: 0, writes_in_flight: 0 } }

    #[test]
    fn the_default_open_cap_is_the_nodes_memory_over_the_idle_footprint_within_its_floor_and_ceiling() {
        assert_eq!(max_open_for(512 << 20, AWAKE_IDLE_FOOTPRINT), 64);
        assert_eq!(max_open_for(16 << 30, AWAKE_IDLE_FOOTPRINT), 2_048);
        assert_eq!(max_open_for(16 << 20, AWAKE_IDLE_FOOTPRINT), MIN_OPEN);
        assert_eq!(max_open_for(1 << 40, AWAKE_IDLE_FOOTPRINT), MAX_OPEN);
        assert_eq!(max_open_for(1 << 30, 0), MAX_OPEN, "a zero footprint leaves the ceiling");
        let options = AdmissionOptions::for_memory(512 << 20);
        assert_eq!((options.max_open, options.memory_per_open), (64, AWAKE_IDLE_FOOTPRINT));
        assert_eq!(AdmissionOptions::default().max_open, 64, "the default node's 512 MiB");
    }

    /// No park-to-admit path exists: an activation past the cap refuses `AwakeState`, so the caller tries the next node of
    /// the ring, and the node's idle parking is what frees a slot.
    #[tokio::test]
    async fn an_activation_past_the_default_open_cap_refuses_and_one_below_it_is_admitted() {
        let options = AdmissionOptions::for_memory(512 << 20);
        let admission = Admission::new(options, crate::process_runtime::process_clock());
        let at = |open| move || Load { memory_available: 1 << 30, open, writes_in_flight: 0 };
        for activation in [Activation::Wake, Activation::Failover] {
            assert_eq!(admission.admit(activation, Lineage(Uuid::from_u128(1)), 0, at(options.max_open)).await.err(),
                Some(OverloadCause::AwakeState));
        }
        assert!(admission.admit(Activation::Wake, Lineage(Uuid::from_u128(1)), 0, at(options.max_open - 1)).await.is_ok());
    }

    #[tokio::test]
    async fn activations_of_one_lineage_share_one_kms_unwrap() {
        let admission = Admission::new(AdmissionOptions { kms_unwraps_per_second: 1.0, ..AdmissionOptions::default() }, crate::process_runtime::process_clock());
        let family = Lineage(Uuid::from_u128(1));
        let first = admission.admit(Activation::Failover, family, 0, load).await.unwrap();
        let second = admission.admit(Activation::Failover, family, 1, load).await.unwrap();
        drop((first, second));
        let other = tokio::time::timeout(Duration::from_millis(20),
            admission.admit(Activation::Failover, Lineage(Uuid::from_u128(2)), 2, load)).await;
        assert!(other.is_err(), "another lineage waits for the unwrap pace to refill");
    }

    #[tokio::test(start_paused = true)]
    async fn a_spent_unwrap_pace_refills_on_the_runtime_clock() {
        let admission = Admission::new(AdmissionOptions { kms_unwraps_per_second: 1.0, ..AdmissionOptions::default() }, crate::process_runtime::process_clock());
        drop(admission.admit(Activation::Failover, Lineage(Uuid::from_u128(1)), 0, load).await.unwrap());
        let started = tokio::time::Instant::now();
        drop(admission.admit(Activation::Failover, Lineage(Uuid::from_u128(2)), 1, load).await.unwrap());
        assert!(started.elapsed() >= Duration::from_millis(900), "the second lineage waited for the pace on the paused clock");
        assert!(started.elapsed() < Duration::from_secs(2), "and no longer than one refill");
    }

    #[tokio::test]
    async fn forks_of_one_family_pace_as_their_founder() {
        use bytes::Bytes;
        let store = rtdb_testkit::memory_store::MemoryStore::default();
        let (founder, child, grandchild, stranger) = (Uuid::from_u128(1), Uuid::from_u128(2), Uuid::from_u128(3), Uuid::from_u128(4));
        for (db, parent) in [(founder, founder), (child, founder), (grandchild, child), (stranger, stranger)] {
            store.put(&rtdb_types::store::ObjectKey::new(format!("family/{}", db.simple())).unwrap(), Bytes::copy_from_slice(parent.as_bytes())).await.unwrap();
        }
        let admission = Admission::new(AdmissionOptions { kms_unwraps_per_second: 1.0, ..AdmissionOptions::default() }, crate::process_runtime::process_clock());
        assert_eq!(admission.family(&store, grandchild).await, Lineage(founder));
        assert_eq!(admission.family(&store, Uuid::from_u128(9)).await, Lineage(Uuid::from_u128(9)), "an unborn database paces alone");
        let first = admission.admit(Activation::Failover, admission.family(&store, child).await, 0, load).await.unwrap();
        let second = admission.admit(Activation::Failover, admission.family(&store, grandchild).await, 1, load).await.unwrap();
        drop((first, second));
        let other = tokio::time::timeout(Duration::from_millis(20),
            admission.admit(Activation::Failover, admission.family(&store, stranger).await, 2, load)).await;
        assert!(other.is_err(), "another family waits for the unwrap pace to refill");
    }

    #[tokio::test]
    async fn a_queued_failover_is_admitted_once_an_activation_finishes() {
        let admission = Admission::new(AdmissionOptions { max_activations: 1, failover_share: 0.0, ..AdmissionOptions::default() }, crate::process_runtime::process_clock());
        let held = admission.admit(Activation::Failover, Lineage(Uuid::from_u128(1)), 0, load).await.unwrap();
        let waiting = admission.admit(Activation::Failover, Lineage(Uuid::from_u128(1)), 0, load);
        let release = async { tokio::task::yield_now().await; drop(held); };
        let (admitted, ()) = tokio::join!(waiting, release);
        assert!(admitted.is_ok(), "a recovery queues rather than refusing");
        assert_eq!(admission.admit(Activation::Wake, Lineage(Uuid::from_u128(1)), 0, load).await.err(),
            Some(OverloadCause::WakesInFlight), "a wake refuses while the only activation is taken");
    }

    #[tokio::test]
    async fn each_decision_is_observed_with_its_family() {
        let admission = Admission::new(AdmissionOptions { max_activations: 1, failover_share: 0.0, ..AdmissionOptions::default() }, crate::process_runtime::process_clock());
        let (founder, stranger) = (Lineage(Uuid::from_u128(1)), Lineage(Uuid::from_u128(2)));
        let _held = admission.admit(Activation::Wake, founder, 0, load).await.unwrap();
        assert!(admission.admit(Activation::Wake, stranger, 1, load).await.is_err());
        assert_eq!(admission.observed(), vec![
            Observed { lineage: founder, activation: Activation::Wake, decision: Decision::Admit },
            Observed { lineage: stranger, activation: Activation::Wake, decision: Decision::Refuse(OverloadCause::WakesInFlight) },
        ]);
    }

    #[tokio::test]
    async fn a_queued_request_refuses_after_its_wait() {
        let admission = Admission::new(AdmissionOptions {
            max_activations: 1, queue_within: Duration::from_millis(30), ..AdmissionOptions::default()
        }, crate::process_runtime::process_clock());
        let _held = admission.admit(Activation::Failover, Lineage(Uuid::from_u128(1)), 0, load).await.unwrap();
        assert_eq!(admission.admit(Activation::Failover, Lineage(Uuid::from_u128(1)), 0, load).await.err(), Some(OverloadCause::WakesInFlight));
    }
}
