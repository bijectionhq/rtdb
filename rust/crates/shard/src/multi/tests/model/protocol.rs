//! The SHARD-v2 protocol model: the cross-shard `Xact` (§4), home's `Mark` and the reader that checks V5' against it (§3),
//! the V6' gate (§5), the V11 time line (§6) and home failover with a zombie old home (§7), over one in-memory database
//! per shard (§2). It runs N ∈ {1, 2, 4} shards under a seed and draws the faults of SHARD-v2 from it.
//!
//! - **Streams.** Every shard's database is its own stream of the merged history log; home's stream (shard 0) holds the
//!   `Place` records, the `Mark`s, the `Seal` beacons of a new home epoch, the gating globals and the `Xact`s home
//!   coordinates. A frame's version is its grant from the one version line, and a stream's versions only rise (V1).
//! - **Placement.** The placed prefix space is cut among the shards, evenly or at random (`ProtoConfig::placed`); a `Place`
//!   global between two shards hands the upper part of one of the giver's spans over, at the version after the global, and
//!   each shard's transactions anchor at the first prefix of its first span, which a handoff never takes (V3).
//! - **Plain work.** A shard asks home for a grant, sends the append to its own database, and learns the outcome from an
//!   acknowledgement that may be lost; a shard that did not learn fences its own database (a storage epoch) and reads it
//!   back, then releases the grant if the frame never landed.
//! - **Cross-shard work.** The coordinator, any shard and home too (`ProtoConfig::home_xacts`), asks for a grant naming
//!   the participants. Home holds each participant (X1: no grant above `v` until it acknowledges), each participant answers
//!   `Ready` once every grant below `v` is durable (X2), the coordinator appends `Xact` as `Commit`, or as `Refuse` after
//!   `SLOT_WINDOW` ticks (X3, X8), and every participant appends one copy at `v` before any later frame (X4). A participant
//!   that hears no decision fails the coordinator over and reads its stream: the `Xact` is there, or the copy is a `Void`
//!   (X6, X7). Home's own stream is decided by the successor home from its installed end. A frame a participant resolved
//!   over a held `Xact` (X4) is dropped and re-resolved if the copy is a `Void`; it is kept only by a defect (§7 condition 5).
//! - **Marks and readers.** Home writes a `Mark` on demand and at lease extension, delta or full; a reader reports
//!   shards complete through `v` from the earliest `Mark` with `w >= v` (V5').
//! - **Gate.** A `Place` between two shards gates those two; an erase gates every shard but home until it is applied
//!   there; the global's append waits for every `Xact` below it (A20). A lost append crashes home with its outcome
//!   unknown, and the successor reads it back before granting (§7 condition 4).
//! - **Failover.** A new home beacons every shard and grants nothing until each registered or was failed over; the
//!   deposed home lives on as a zombie that grants within its lease until a shard that registered refuses it, and whose late
//!   append of an `Xact` it had not yet made is refused. Home may crash inside an `Xact` it coordinates, before or between
//!   its append and its decisions.
//! - **Time.** Times are non-decreasing in the version (V11); a sequencer that ties gives consecutive versions one time.
//!
//! At N = 1 none of this runs but plain grants: no `Mark`, lease, `Xact`, gate, beacon or epoch record is written, and
//! every frame is at its log position.
//!
//! The row workload (L-Serial, the fresh read of V5) is the runtime's ([`super::runtime`]): the transactions here fold no rows.

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use logkeeper_contract::Lsn;
use rtdb_format::log_record::shard::ShardId;
use rtdb_shard_proof::record::XactOutcome;
use rtdb_value::coord::Version;
use rtdb_value::id::Place;

use super::history::{
    Ack, Body, CopyOf, Dependent, GateRefusal, GlobalApplied, GlobalEnd, GlobalEvent, GlobalKind, GrantEvent, History, HoldAcked,
    LogRecord, Registration, Report, XactGrant,
};
use super::laws::{self, Violation};
use super::matrix::Topology;
use super::placement::{Owner, Placement, Span};
use super::rng::{Rng, component};
use super::workload::{Txn, TxnId};

/// Versions a lease covers beyond the `Mark` that makes it durable.
const LEASE: u64 = 12;
/// Ticks of silence after which a shard is failed over, or a dead home replaced.
const DETECT: u64 = 6;
/// `slot_window_max`: ticks a coordinator or participant waits before it stops waiting (X8). It drives liveness only.
const SLOT_WINDOW: u64 = 8;
/// Ticks a shard waits on an unanswered append before it fences its database and reads it back.
const INFLIGHT_TIMEOUT: u64 = 4;
/// Ticks a client waits on an unanswered transaction before it retries.
const CLIENT_TIMEOUT: u64 = 12;
/// Every K-th `Mark` is full.
const FULL_EVERY: u32 = 3;
const SETTLE_ROUNDS: usize = 800;
const MAX_KILLS: u32 = 3;
const MAX_FAILOVERS: u32 = 2;
const MAX_GLOBALS: u32 = 3;
const TAIL: u64 = 300;
/// Versions of lag after which the idle-marker defect writes a marker into an idle shard's stream.
const IDLE_MARKER_LAG: u64 = 6;

/// How often each fault is drawn, as weights against the ordinary actions (submit 30, step 30, deliver 25, tick 10).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ProtoFaults {
    /// An append to a shard's own database never lands.
    pub drop_append: u32,
    /// An acknowledgement, registration or apply reply is lost (the append landed, or the shard applied).
    pub drop_reply: u32,
    /// A participant's hold acknowledgement to home is lost (X1).
    pub drop_hold_ack: u32,
    /// A participant's `Ready` or a coordinator's decision is lost (X2, X8).
    pub drop_xact: u32,
    pub pause: u32,
    pub kill: u32,
    /// A coordinator crashes, before or between its `Xact` append and its decision messages.
    pub coordinator_crash: u32,
    /// Home crashes while it coordinates an `Xact`, before or between its append and its decision messages (§7 condition 5).
    pub home_xact_crash: u32,
    /// Home dies, and a successor takes over after the detection interval.
    pub home_failover: u32,
    /// Home is deposed while it lives on, granting from its lease: the successor takes over at once.
    pub zombie_home: u32,
    /// A shard dies together with a home failover, so it never registers the new epoch.
    pub silent_shard: u32,
    /// A gating global is granted: a `Place` between two shards, or an erase.
    pub global: u32,
    /// A global's append is lost with home crashing, its outcome unknown to home.
    pub lost_global: u32,
}

impl ProtoFaults {
    pub const NONE: Self = Self {
        drop_append: 0, drop_reply: 0, drop_hold_ack: 0, drop_xact: 0, pause: 0, kill: 0, coordinator_crash: 0, home_xact_crash: 0,
        home_failover: 0, zombie_home: 0, silent_shard: 0, global: 0, lost_global: 0,
    };

    pub const ALL: Self = Self {
        drop_append: 2, drop_reply: 3, drop_hold_ack: 3, drop_xact: 2, pause: 1, kill: 1, coordinator_crash: 2, home_xact_crash: 2,
        home_failover: 1, zombie_home: 1, silent_shard: 1, global: 2, lost_global: 1,
    };
}

/// Deliberate defects, each the mutation control of one law: a run with one set must break that law.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ProtoBugs {
    /// A `Mark` lists only plain grants, not the versions at which a participant owes its copy (V5').
    pub omit_owed_copies: bool,
    /// A shard that did not learn an append's outcome releases its grant without fencing its database (V5').
    pub release_unfenced: bool,
    /// A participant appends frames above `v` before its copy (V7').
    pub append_above_copy: bool,
    /// A participant writes a `Void` copy when its wait times out, without failing the coordinator over (V7').
    pub void_on_timeout: bool,
    /// Home grants to a participant above `v` before it acknowledged the hold (V7', X1).
    pub grant_before_ack: bool,
    /// A new home grants before every shard registered or was failed over (V9').
    pub grant_before_registered: bool,
    /// A shard that registered a newer home epoch still accepts a grant of an older one (V9').
    pub accept_old_epoch: bool,
    /// A deposed home grants above its lease (V9').
    pub ignore_lease: bool,
    /// A `Place` between two shards gates every shard (V6').
    pub place_gates_all: bool,
    /// An erase stops gating a shard when it is appended, before the shard applied it (V6').
    pub erase_unblocks_at_append: bool,
    /// A resumed home forgets the globals its predecessor had armed, and grants above them (V6', §7 condition 4).
    pub forget_gating: bool,
    /// An idle shard appends a marker whenever the version line moved on elsewhere: its log depends on others' traffic (V10).
    pub idle_markers: bool,
    /// A participant keeps a frame resolved over a home `Xact` whose copy it voided: the `Xact` lies above home's installed
    /// end (V7', V9' condition 5).
    pub keep_dependent_frame: bool,
    /// A shard accepts an append sent under an epoch its database was fenced past (V9).
    pub skip_storage_fence: bool,
    /// An idle shard takes a grant before its work arrives (V2).
    pub prefetch_grants: bool,
    /// The sequencer stamps a grant below its predecessor's time (V11).
    pub regress_times: bool,
}

impl ProtoBugs {
    pub const NONE: Self = Self {
        omit_owed_copies: false, release_unfenced: false, append_above_copy: false, void_on_timeout: false, grant_before_ack: false,
        grant_before_registered: false, accept_old_epoch: false, ignore_lease: false, place_gates_all: false,
        erase_unblocks_at_append: false, forget_gating: false, idle_markers: false, keep_dependent_frame: false,
        skip_storage_fence: false, prefetch_grants: false, regress_times: false,
    };
}

/// One run's parameters. A config and a seed name one run.
#[derive(Clone, Copy, Debug)]
pub struct ProtoConfig {
    pub shards: u32,
    pub seed: u64,
    /// Transactions of the workload (when no shard is focused).
    pub items: usize,
    /// Per mille of the transactions that are cross-shard (none at N = 1).
    pub cross_per_mille: u32,
    /// V10: this shard gets exactly this many plain transactions, and `elsewhere` more are drawn on the other shards.
    pub focus: Option<(ShardId, usize)>,
    pub elsewhere: usize,
    pub faults: ProtoFaults,
    pub bugs: ProtoBugs,
    /// Home coordinates cross-shard transactions too (otherwise only the shards other than home do).
    pub home_xacts: bool,
    /// The placed prefix space is cut at random among the shards, and a `Place` between two shards hands a span over (V3);
    /// otherwise each shard owns an even span for the whole run.
    pub placed: bool,
    /// The sequencer ties: two consecutive versions share a time, which V11 allows (never at N = 1).
    pub ties: bool,
    pub tail: u64,
    pub max_actions: u64,
}

impl ProtoConfig {
    pub fn new(shards: u32, seed: u64) -> Self {
        Self {
            shards: shards.max(1), seed, items: 80, cross_per_mille: 350, focus: None, elsewhere: 0, faults: ProtoFaults::NONE,
            bugs: ProtoBugs::NONE, home_xacts: false, placed: false, ties: false, tail: TAIL, max_actions: 30_000,
        }
    }

    /// The run of one cell of the scenario matrix: its shard count and seed, over a random placement (none at N = 1).
    pub fn of(topology: &Topology) -> Self {
        Self::new(topology.shards, topology.seed).with_placement()
    }

    /// Home coordinates cross-shard transactions as well (§4, §7 condition 5). Inert at N = 1.
    pub fn with_home_xacts(self) -> Self {
        Self { home_xacts: true, ..self }
    }

    /// A random placement of the placed prefix space, and spans handed between shards while the run goes on (V3).
    /// Inert at N = 1.
    pub fn with_placement(self) -> Self {
        Self { placed: self.shards > 1, ..self }
    }

    /// A sequencer that ties (V11). Inert at N = 1.
    pub fn with_ties(self) -> Self {
        Self { ties: self.shards > 1, ..self }
    }

    pub fn with_faults(self, faults: ProtoFaults) -> Self {
        Self { faults, ..self }
    }

    pub fn with_bugs(self, bugs: ProtoBugs) -> Self {
        Self { bugs, ..self }
    }

    pub fn with_items(self, items: usize) -> Self {
        Self { items, ..self }
    }

    pub fn with_cross(self, cross_per_mille: u32) -> Self {
        Self { cross_per_mille, ..self }
    }

    /// V10: `count` plain transactions on `shard`, beside `elsewhere` transactions of the other shards.
    pub fn with_focus(self, shard: ShardId, count: usize, elsewhere: usize) -> Self {
        Self { focus: Some((shard, count)), elsewhere, ..self }
    }

    /// A workload that crashes coordinators: mostly cross-shard transactions, crashes before and between the `Xact` append
    /// and the decisions, and lost decisions.
    pub fn coordinator_crashes(self) -> Self {
        let faults = ProtoFaults { coordinator_crash: 8, drop_xact: 4, ..ProtoFaults::NONE };
        Self { cross_per_mille: 800, faults, ..self }
    }

    /// A workload that loses hold acknowledgements and the participants' `Ready`.
    pub fn lost_hold_acks(self) -> Self {
        let faults = ProtoFaults { drop_hold_ack: 12, drop_xact: 3, ..ProtoFaults::NONE };
        Self { cross_per_mille: 800, faults, ..self }
    }

    /// A workload where home coordinates: mostly cross-shard transactions, home crashing while it coordinates, with and
    /// without a zombie old home, and lost decisions (§7 condition 5).
    pub fn home_crashes(self) -> Self {
        let faults = ProtoFaults { home_xact_crash: 8, zombie_home: 1, drop_xact: 3, drop_reply: 2, ..ProtoFaults::NONE };
        Self { cross_per_mille: 800, home_xacts: true, faults, ..self }
    }

    /// A workload with a zombie home: deposed while it lives, granting from its lease while clients still reach it.
    pub fn zombie_homes(self) -> Self {
        let faults = ProtoFaults { zombie_home: 3, drop_reply: 3, ..ProtoFaults::NONE };
        Self { faults, ..self }
    }

    /// A workload with a shard that never registers: it dies as home fails over, so it is failed over instead.
    pub fn silent_shards(self) -> Self {
        let faults = ProtoFaults { home_failover: 2, zombie_home: 2, silent_shard: 8, ..ProtoFaults::NONE };
        Self { faults, ..self }
    }

    /// A workload of gating globals, some lost with home crashing.
    pub fn gating_globals(self) -> Self {
        let faults = ProtoFaults { global: 6, lost_global: 2, drop_reply: 3, ..ProtoFaults::NONE };
        Self { faults, ..self }
    }
}

/// What the workload asks of the shards.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Item {
    Plain { shard: ShardId },
    Cross { coordinator: ShardId, participants: Vec<ShardId> },
}

fn draw_item(pool: &[u32], cross_per_mille: u32, home_coordinates: bool, rng: &mut Rng) -> Item {
    let coordinators: Vec<u32> = pool.iter().copied().filter(|&shard| shard != 0 || home_coordinates).collect();
    if !coordinators.is_empty() && pool.len() >= 2 && rng.chance(cross_per_mille) {
        let coordinator = coordinators[rng.index(coordinators.len())];
        let mut participants: Vec<ShardId> = pool.iter().copied().filter(|&shard| shard != coordinator).map(ShardId).collect();
        rng.shuffle(&mut participants);
        let wanted = 1 + rng.index(participants.len().min(2));
        participants.truncate(wanted);
        Item::Cross { coordinator: ShardId(coordinator), participants }
    } else {
        Item::Plain { shard: ShardId(pool[rng.index(pool.len())]) }
    }
}

fn generate(config: &ProtoConfig) -> Vec<Item> {
    let mut rng = Rng::of(config.seed, component::WORKLOAD);
    let cross = if config.shards > 1 { config.cross_per_mille } else { 0 };
    if let Some((focus, count)) = config.focus {
        let mut items: Vec<Item> = (0..count).map(|_| Item::Plain { shard: focus }).collect();
        let others: Vec<u32> = (0..config.shards).filter(|&shard| shard != focus.0).collect();
        if !others.is_empty() {
            items.extend((0..config.elsewhere).map(|_| draw_item(&others, cross, config.home_xacts, &mut rng)));
        }
        return items;
    }
    let pool: Vec<u32> = (0..config.shards).collect();
    (0..config.items).map(|_| draw_item(&pool, cross, config.home_xacts, &mut rng)).collect()
}

/// The place a shard's transactions anchor at: home's places, or the first prefix of the shard's span.
fn anchor_of(shard: ShardId, shards: u32) -> Place {
    if shard == ShardId::HOME { return Place::Home; }
    let width = (1u64 << 32) / u64::from(shards.max(1));
    Place::At(((width * u64::from(shard.0)) as u32).to_be_bytes())
}

/// The span a shard other than home owns from the start.
fn span_of(shard: ShardId, shards: u32) -> Span {
    let width = (1u64 << 32) / u64::from(shards.max(1));
    let end = if shard.0 + 1 == shards { None } else { Some((width * u64::from(shard.0 + 1)) as u32) };
    Span { start: (width * u64::from(shard.0)) as u32, end }
}

/// A scheduling decision. A run records its steps, so a plan replays it. Indices are taken modulo what is there.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Step {
    Submit,
    Node(u32),
    Deliver(u32),
    Tick,
    Read,
    Drop(u32, DropClass),
    Pause(u32),
    Resume(u32),
    Kill(u32),
    CrashCoordinator(u32),
    /// Home crashes while it coordinates an `Xact`.
    HomeXactCrash { zombie: bool },
    HomeFailover { zombie: bool, draw: u32 },
    Global { erase: bool, lose: bool, draw: u32 },
}

/// Which messages a drop picks from.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DropClass {
    Append,
    Reply,
    HoldAck,
    Xact,
}

/// A finished run: its history, the plan that produced it, and why it failed to settle, if it did.
#[derive(Clone, Debug)]
pub struct ProtoRun {
    pub history: History,
    pub plan: Vec<Step>,
    pub stalled: Option<String>,
}

impl ProtoRun {
    /// Liveness, then every law.
    pub fn check(&self) -> Result<(), Violation> {
        if let Some(stalled) = &self.stalled {
            return Err(Violation::new("Liveness", stalled.clone()));
        }
        laws::check(&self.history)
    }

    pub fn faults(&self) -> String {
        self.history.faults.join("; ")
    }
}

/// The broken law of a failing run and a shorter plan that still breaks the same law: the simulation crate's
/// one-step-at-a-time reduction (`rtdb_simulation::replay::reduce_failure`), restated because the crate graph keeps the
/// two test-support roots apart. Indices of a step are taken modulo what is there, so a shrunk plan stays applicable.
pub fn shrink(config: &ProtoConfig, failing: &ProtoRun) -> Option<(Violation, Vec<Step>)> {
    let violation = failing.check().err()?;
    let breaks = |plan: &[Step]| replay(config, plan).check().err().is_some_and(|broken| broken.law == violation.law);
    let mut plan = failing.plan.clone();
    loop {
        let before = plan.len();
        let mut index = 0;
        while index < plan.len() {
            let step = plan.remove(index);
            if !breaks(&plan) {
                plan.insert(index, step);
                index += 1;
            }
        }
        if plan.len() == before { return Some((violation, plan)); }
    }
}

/// Runs `config`, drawing its schedule from its seed.
pub fn run(config: &ProtoConfig) -> ProtoRun {
    let mut sim = Sim::new(*config);
    let mut plan = Vec::new();
    let mut tail = 0;
    while sim.step < config.max_actions {
        if sim.submitted == sim.items.len() {
            tail += 1;
            if tail > config.tail { break; }
        }
        let step = sim.choose();
        plan.push(step);
        sim.apply(step);
    }
    sim.finish(plan)
}

/// Replays `plan` under `config`.
pub fn replay(config: &ProtoConfig, plan: &[Step]) -> ProtoRun {
    let mut sim = Sim::new(*config);
    for &step in plan {
        sim.apply(step);
    }
    sim.finish(plan.to_vec())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum GrantState {
    Pending,
    Landed,
    Released,
}

/// A grant home recorded: `copy` where the shard owes the copy of a cross-shard transaction.
#[derive(Clone, Copy, Debug)]
struct GrantRec {
    state: GrantState,
    copy: bool,
}

#[derive(Clone, Debug)]
struct Gate {
    vg: Version,
    kind: GlobalKind,
    reach: Vec<ShardId>,
    appended: bool,
    applied: BTreeSet<ShardId>,
    /// Index of the global's event in the history.
    event: usize,
    /// The append is lost with home crashing.
    lose: bool,
    /// A `Place` that hands a span over (V3): the span and its receiver. It is a record of home's stream at the version
    /// after the global's.
    moved: Option<(Span, ShardId)>,
}

impl Gate {
    /// Whether a grant to `shard` waits on this gate.
    fn blocks(&self, shard: ShardId, bugs: ProtoBugs) -> bool {
        if shard == ShardId::HOME {
            // Home's own pipeline is not modelled past a global: it waits until the global is appended.
            return !self.appended;
        }
        if !self.reach.contains(&shard) { return false; }
        if !self.appended { return true; }
        match self.kind {
            GlobalKind::Place { .. } => false,
            GlobalKind::Erase => !(bugs.erase_unblocks_at_append || self.applied.contains(&shard)),
        }
    }
}

/// What a shard reports when it registers a home epoch (§7).
#[derive(Clone, Debug)]
struct Reg {
    /// The highest version the shard accepted a grant at.
    accepted: Version,
    /// The versions at which it owes a copy.
    owes: Vec<Version>,
}

#[derive(Clone, Debug)]
struct Registry {
    epoch: u64,
    since: u64,
    reports: BTreeMap<ShardId, Reg>,
}

/// One home: the sequencer and its state. A deposed home keeps its state as a zombie.
#[derive(Clone, Debug)]
struct Home {
    epoch: u64,
    alive: bool,
    died_at: u64,
    next: u64,
    lease_v: u64,
    grants: BTreeMap<(ShardId, Version), GrantRec>,
    holds: BTreeSet<(ShardId, Version)>,
    gate: Option<Gate>,
    registry: Option<Registry>,
    told: BTreeMap<ShardId, Version>,
    since_full: u32,
    force_full: bool,
}

impl Home {
    fn fresh(epoch: u64, next: u64, lease_v: u64) -> Self {
        Self {
            epoch, alive: true, died_at: 0, next, lease_v, grants: BTreeMap::new(), holds: BTreeSet::new(), gate: None, registry: None,
            told: BTreeMap::new(), since_full: 0, force_full: false,
        }
    }
}

/// The last version granted to `shard` that was not released; plain grants only where a participant's owed copies are omitted.
fn last_grant(home: &Home, shard: ShardId, plain_only: bool) -> Version {
    home.grants.range((shard, Version(0))..=(shard, Version(u64::MAX)))
        .filter(|(_, rec)| rec.state != GrantState::Released && !(plain_only && rec.copy))
        .map(|((_, version), _)| *version).max().unwrap_or(Version(0))
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Who {
    Current,
    Zombie,
}

#[derive(Clone, Copy, Debug)]
struct Hold {
    coordinator: ShardId,
    since: u64,
    ready: bool,
}

#[derive(Clone, Debug)]
struct Pending {
    v: Version,
    item: usize,
    home_epoch: u64,
    storage_epoch: u64,
    sent: Option<u64>,
    /// The held `Xact`s the frame was resolved over (X4): `(coordinator, v)` of each hold below its version at its grant.
    deps: Vec<(ShardId, Version)>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum OpenState {
    Collecting,
    Appended(XactOutcome),
    Sent,
}

#[derive(Clone, Debug)]
struct Open {
    v: Version,
    item: usize,
    participants: Vec<ShardId>,
    ready: BTreeSet<ShardId>,
    since: u64,
    state: OpenState,
    home_epoch: u64,
}

/// One shard writer process over its own database. A failed-over process's successor has the same id and the next epoch.
struct Node {
    id: ShardId,
    epoch: u64,
    /// The epoch of the shard's own database: a fence bumps it, so an append sent under an older one is refused.
    storage_epoch: u64,
    alive: bool,
    paused: bool,
    last_heard: u64,
    /// The home epoch the shard registered.
    registered: u64,
    queue: VecDeque<usize>,
    pending: Option<Pending>,
    holds: BTreeMap<Version, Hold>,
    decided: BTreeMap<Version, CopyOf>,
    open: Option<Open>,
    /// The process a failover replaced while it still lived: its late `Xact` append must be refused.
    zombie_open: Option<(u64, Open)>,
    last_version: Version,
    /// The grant an idle shard took before its work arrived (the `prefetch_grants` defect).
    reserved: Option<Granted>,
}

impl Node {
    fn new(id: ShardId) -> Self {
        Self {
            id, epoch: 1, storage_epoch: 1, alive: true, paused: false, last_heard: 0, registered: 1, queue: VecDeque::new(), pending: None,
            holds: BTreeMap::new(), decided: BTreeMap::new(), open: None, zombie_open: None, last_version: Version(0),
            reserved: None,
        }
    }

    fn holds_item(&self, item: usize) -> bool {
        self.queue.contains(&item) || self.pending.as_ref().is_some_and(|pending| pending.item == item)
            || self.open.as_ref().is_some_and(|open| open.item == item)
    }

    fn quiet(&self) -> bool {
        self.pending.is_none() && self.holds.is_empty() && self.open.is_none() && self.decided.is_empty()
    }

    fn reg(&self) -> Reg {
        let accepted = self.pending.as_ref().map_or(self.last_version, |pending| pending.v.max(self.last_version));
        Reg { accepted, owes: self.holds.keys().copied().collect() }
    }
}

#[derive(Clone, Debug)]
enum Msg {
    Append { shard: ShardId, epoch: u64, storage_epoch: u64, home_epoch: u64, v: Version, item: usize },
    AppendAck { shard: ShardId, epoch: u64, v: Version, item: usize },
    HoldAck { shard: ShardId, v: Version },
    Ready { from: ShardId, coordinator: ShardId, v: Version },
    Decision { to: ShardId, v: Version, outcome: XactOutcome },
    Beacon { to: ShardId, epoch: u64 },
    Registered { shard: ShardId, epoch: u64, reg: Reg },
    Apply { to: ShardId, vg: Version },
    ApplyAck { shard: ShardId, vg: Version },
}

impl Msg {
    fn class(&self) -> DropClass {
        match self {
            Self::Append { .. } => DropClass::Append,
            Self::AppendAck { .. } | Self::Beacon { .. } | Self::Registered { .. } | Self::Apply { .. } | Self::ApplyAck { .. } => DropClass::Reply,
            Self::HoldAck { .. } => DropClass::HoldAck,
            Self::Ready { .. } | Self::Decision { .. } => DropClass::Xact,
        }
    }
}

#[derive(Clone, Copy, Debug)]
struct Client {
    retry_at: u64,
    acked: bool,
}

enum Denied {
    Wait,
    Stale,
}

#[derive(Clone, Copy, Debug)]
struct Granted {
    v: Version,
    epoch: u64,
}

fn copy_of(outcome: XactOutcome) -> CopyOf {
    match outcome {
        XactOutcome::Commit => CopyOf::Xact,
        XactOutcome::Refuse => CopyOf::Refuse,
        XactOutcome::Void => CopyOf::Void,
    }
}

struct Sim {
    config: ProtoConfig,
    now: u64,
    step: u64,
    rng: Rng,
    home: Home,
    zombie: Option<Home>,
    nodes: Vec<Node>,
    msgs: Vec<Msg>,
    items: Vec<Item>,
    via: Vec<Who>,
    clients: Vec<Client>,
    submitted: usize,
    /// The place each shard's transactions anchor at: it stays the shard's whatever spans are handed over.
    anchors: Vec<Place>,
    log: Vec<LogRecord>,
    history: History,
    kills: u32,
    failovers: u32,
    globals: u32,
}

impl Sim {
    fn new(config: ProtoConfig) -> Self {
        let items = generate(&config);
        let clients = vec![Client { retry_at: u64::MAX, acked: false }; items.len()];
        let via = vec![Who::Current; items.len()];
        let shards = config.shards;
        let mut anchors: Vec<Place> = (0..shards).map(|id| anchor_of(ShardId(id), shards)).collect();
        // The initial placement: even spans, or the spans of a random placement.
        let mut initial: Vec<(Span, Owner)> = (1..shards).map(|id| {
            let shard = ShardId(id);
            (span_of(shard, shards), Owner { shard, epoch: 1 })
        }).collect();
        if config.placed && shards > 1 {
            let placement = Placement::random(shards, 1, &mut Rng::of(config.seed, component::PLACEMENT));
            initial = placement.spans().iter().filter(|(_, owner)| owner.shard != ShardId::HOME).copied().collect();
            for id in 1..shards {
                let shard = ShardId(id);
                if let Some((span, _)) = placement.spans().iter().find(|(_, owner)| owner.shard == shard) {
                    anchors[id as usize] = Place::At(span.start.to_be_bytes());
                }
            }
        }
        let mut sim = Self {
            config, now: 0, step: 0, rng: Rng::of(config.seed, component::SCHEDULE), home: Home::fresh(1, 1, 0), zombie: None,
            nodes: (0..shards).map(|id| Node::new(ShardId(id))).collect(), msgs: Vec::new(), items, via, clients, submitted: 0, anchors,
            log: Vec::new(), history: History { shards, seals: vec![(Lsn(1), 1)], ..History::default() }, kills: 0, failovers: 0, globals: 0,
        };
        if shards > 1 {
            // The initial placement is global records of home's stream, then the first Mark makes the first lease durable.
            for (span, owner) in initial {
                sim.append_home(Body::Place { spans: vec![span], owner });
            }
            assert!(sim.extend_lease(), "home is quiet at the start");
        }
        sim
    }

    // ---- the log ----

    fn next_lsn(&self) -> u64 {
        self.log.len() as u64 + 1
    }

    fn push(&mut self, version: Version, body: Body) {
        let lsn = Lsn(self.next_lsn());
        let header = LogRecord::header_for(lsn, version, &body).expect("a version is at least representable at its log position");
        self.log.push(LogRecord { lsn, header, body, step: self.step });
    }

    /// Appends one of home's own records at its next version.
    fn append_home(&mut self, body: Body) -> Version {
        let version = Version(self.home.next);
        self.home.next += 1;
        self.push(version, body);
        self.nodes[0].last_version = version;
        version
    }

    /// Appends `body` at `version` to node `index`'s own stream: refused unless the version rises (V1), as a database refuses.
    fn append(&mut self, index: usize, version: Version, body: Body) -> bool {
        if version <= self.nodes[index].last_version && !self.config.bugs.append_above_copy { return false; }
        self.push(version, body);
        let node = &mut self.nodes[index];
        node.last_version = node.last_version.max(version);
        true
    }

    /// The epoch and home epoch a frame of node `index` is stamped with, unless it names a grant's home epoch.
    fn stamp(&self, index: usize) -> (u64, u64) {
        let node = &self.nodes[index];
        if index == 0 { (node.epoch, node.epoch) } else { (node.epoch, node.registered) }
    }

    fn txn_of(&self, item: usize, shard: ShardId) -> Txn {
        Txn { id: TxnId(item as u64), anchor: self.anchors[shard.0 as usize], ops: Vec::new() }
    }

    /// The time of the frame at `v` (V11): non-decreasing in the version, equal at a tied pair; the `regress_times` defect
    /// drops every third to the clock's origin, below its predecessor.
    fn time_at(&self, v: Version) -> i64 {
        let line = if self.config.ties { v.0.div_ceil(2) } else { v.0 };
        let time = line as i64 * 1_000;
        if self.config.bugs.regress_times && v.0 % 3 == 0 { 1 } else { time }
    }

    /// Whether `shard`'s copy of the transaction granted at `v` is a `Void` in the log.
    fn copy_is_void(&self, shard: ShardId, v: Version) -> bool {
        self.log.iter().any(|record| matches!(&record.body, Body::Copy { shard: owner, kind: CopyOf::Void, .. } if *owner == shard)
            && record.version().is_ok_and(|at| at == v))
    }

    fn tx_version(&self, shard: ShardId, item: usize) -> Option<Version> {
        self.log.iter().find(|record| match &record.body {
            Body::Tx { shard: owner, txn, .. } | Body::Xact { shard: owner, txn, outcome: XactOutcome::Commit, .. } => {
                *owner == shard && txn.id == TxnId(item as u64)
            }
            _ => false,
        }).and_then(|record| record.version().ok())
    }

    fn frame_at(&self, shard: ShardId, v: Version) -> bool {
        self.log.iter().any(|record| record.stream() == shard && record.version().is_ok_and(|at| at == v))
    }

    fn xact_outcome(&self, coordinator: ShardId, v: Version) -> Option<XactOutcome> {
        self.log.iter().find_map(|record| match &record.body {
            Body::Xact { shard, outcome, .. } if *shard == coordinator && record.version().is_ok_and(|at| at.0 == v.0 + 1) => Some(*outcome),
            _ => None,
        })
    }

    fn copy_in_log(&self, shard: ShardId, v: Version) -> bool {
        self.log.iter().any(|record| matches!(&record.body, Body::Copy { shard: owner, .. } if *owner == shard)
            && record.version().is_ok_and(|at| at == v))
    }

    // ---- the sequencer ----

    fn node0_quiet(&self) -> bool {
        self.nodes[0].alive && !self.nodes[0].paused && self.nodes[0].quiet()
    }

    /// Writes a `Mark` at `w`: a delta of the shards whose last grant changed, or a full vector. It makes a lease durable
    /// when `w` lies above the current one.
    fn write_mark(&mut self, w: Version) {
        let omit = self.config.bugs.omit_owed_copies;
        let shards = self.config.shards;
        let home = &self.home;
        let full = home.force_full || home.since_full == 0 || home.since_full >= FULL_EVERY;
        let mut entries = Vec::new();
        for id in 0..shards {
            let shard = ShardId(id);
            let last = last_grant(home, shard, omit);
            if full || home.told.get(&shard).copied().unwrap_or(Version(0)) != last { entries.push((shard, last)); }
        }
        let lease = if w.0 > home.lease_v { w.0 + LEASE } else { home.lease_v };
        let home_epoch = home.epoch;
        for &(shard, last) in &entries {
            self.home.told.insert(shard, last);
        }
        self.home.lease_v = lease;
        self.home.since_full = if full { 1 } else { self.home.since_full + 1 };
        self.home.force_full = false;
        self.push(w, Body::Mark { home_epoch, lease_v: Version(lease), full, last_grant: entries });
        self.nodes[0].last_version = w;
    }

    /// Extends the lease with a `Mark`, which needs home's own stream quiet (a frame above a pending one would regress it).
    fn extend_lease(&mut self) -> bool {
        // A global armed but not appended holds its version in home's stream: no Mark is written above it before it.
        if !self.node0_quiet() || self.home.gate.as_ref().is_some_and(|gate| !gate.appended) { return false; }
        let w = Version(self.home.next);
        self.home.next += 1;
        self.write_mark(w);
        true
    }

    /// A grant `shards` takes at one version, the shards in `copies` owing a copy of it. `who` names the home asked.
    fn grant(&mut self, who: Who, shards: &[ShardId], copies: &[ShardId], width: u64) -> Result<Granted, Denied> {
        let bugs = self.config.bugs;
        let n1 = self.config.shards == 1;
        let step = self.step;
        let home = match who {
            Who::Current => &self.home,
            Who::Zombie => match self.zombie.as_ref() { Some(zombie) => zombie, None => return Err(Denied::Stale) },
        };
        if !home.alive { return Err(Denied::Wait); }
        let epoch = home.epoch;
        let mut needs_extension = false;
        if !n1 {
            if home.registry.is_some() && !bugs.grant_before_registered { return Err(Denied::Wait); }
            if !bugs.accept_old_epoch && shards.iter().any(|shard| self.nodes[shard.0 as usize].registered > epoch) {
                return Err(Denied::Stale);
            }
            if !bugs.grant_before_ack && shards.iter().any(|shard| home.holds.iter().any(|(held, _)| held == shard)) {
                return Err(Denied::Wait);
            }
            if let Some(gate) = &home.gate {
                let blocked: Vec<ShardId> = shards.iter().copied().filter(|shard| gate.blocks(*shard, bugs)).collect();
                if !blocked.is_empty() {
                    let refusals: Vec<GateRefusal> = blocked.iter().filter(|shard| **shard != ShardId::HOME && gate.reach.contains(shard))
                        .map(|&shard| GateRefusal { shard, vg: gate.vg, kind: gate.kind, step }).collect();
                    self.history.gate_refusals.extend(refusals);
                    return Err(Denied::Wait);
                }
            }
            if home.next + width - 1 > home.lease_v {
                if who == Who::Zombie && !bugs.ignore_lease { return Err(Denied::Wait); }
                needs_extension = who == Who::Current;
            }
        }
        if needs_extension && !self.extend_lease() { return Err(Denied::Wait); }
        let next = if n1 {
            self.log.len() as u64 + 1
        } else {
            match who {
                Who::Current => self.home.next,
                Who::Zombie => self.zombie.as_ref().map_or(0, |zombie| zombie.next),
            }
        };
        let v = Version(next);
        let home = match who {
            Who::Current => &mut self.home,
            Who::Zombie => match self.zombie.as_mut() { Some(zombie) => zombie, None => return Err(Denied::Stale) },
        };
        home.next = next + width;
        // A participant owes its copy at `v`; the coordinator's own frame, the `Xact`, is at the last version of its grant.
        let at_of = |shard: ShardId| if copies.contains(&shard) { v } else { Version(v.0 + width - 1) };
        for &shard in shards {
            home.grants.insert((shard, at_of(shard)), GrantRec { state: GrantState::Pending, copy: copies.contains(&shard) });
        }
        for &shard in copies {
            home.holds.insert((shard, v));
        }
        for &shard in shards {
            self.history.grants.push(GrantEvent { home_epoch: epoch, shard, version: at_of(shard), step });
        }
        Ok(Granted { v, epoch })
    }

    fn settle_grant(&mut self, shard: ShardId, v: Version, state: GrantState) {
        for home in std::iter::once(&mut self.home).chain(self.zombie.as_mut()) {
            if let Some(rec) = home.grants.get_mut(&(shard, v)) {
                if rec.state == GrantState::Pending { rec.state = state; }
            }
        }
    }

    // ---- clients ----

    fn acknowledge(&mut self, item: usize, version: Version) {
        self.history.acks.push(Ack { txn: TxnId(item as u64), version, results: Vec::new(), step: self.step });
        self.clients[item].acked = true;
    }

    fn route(&mut self, item: usize) {
        let shard = match &self.items[item] {
            Item::Plain { shard } => *shard,
            Item::Cross { coordinator, .. } => *coordinator,
        };
        let zombie = self.zombie.as_ref().is_some_and(|zombie| zombie.alive);
        self.via[item] = if zombie && self.rng.chance(500) { Who::Zombie } else { Who::Current };
        let node = &mut self.nodes[shard.0 as usize];
        if !node.holds_item(item) { node.queue.push_back(item); }
        self.clients[item].retry_at = self.now + CLIENT_TIMEOUT;
    }

    fn submit(&mut self) {
        if self.submitted >= self.items.len() { return; }
        let item = self.submitted;
        self.submitted += 1;
        self.history.submitted.insert(TxnId(item as u64), self.step);
        self.route(item);
    }

    // ---- shards ----

    fn step_node(&mut self, index: usize) {
        if !self.nodes[index].alive || self.nodes[index].paused { return; }
        self.late_coordinator(index);
        self.apply_decisions(index);
        self.send_ready(index);
        self.hold_timeouts(index);
        self.coordinate(index);
        self.plain(index);
        self.idle_marker(index);
    }

    /// A coordinator process a failover replaced tries its `Xact` append: its epoch is no longer the database's, so it is refused.
    fn late_coordinator(&mut self, index: usize) {
        let Some((epoch, open)) = self.nodes[index].zombie_open.take() else { return };
        if epoch != self.nodes[index].epoch && !self.config.bugs.void_on_timeout { return; }
        // Under the timeout defect the replaced process is not fenced: its `Xact` lands after the participants voided.
        let id = self.nodes[index].id;
        let txn = self.txn_of(open.item, id);
        let body = Body::Xact {
            shard: id, epoch, home_epoch: open.home_epoch, time: self.time_at(open.v), outcome: XactOutcome::Commit,
            participants: open.participants.clone(), txn,
        };
        self.append(index, Version(open.v.0 + 1), body);
    }

    fn apply_decisions(&mut self, index: usize) {
        loop {
            let node = &self.nodes[index];
            let Some(&v) = node.holds.keys().next() else { break };
            let Some(&kind) = node.decided.get(&v) else { break };
            if node.pending.as_ref().is_some_and(|pending| pending.v < v) { break; }
            let (epoch, home_epoch) = self.stamp(index);
            let id = node.id;
            if !self.append(index, v, Body::Copy { shard: id, epoch, home_epoch, kind }) { break; }
            let node = &mut self.nodes[index];
            node.holds.remove(&v);
            node.decided.remove(&v);
        }
    }

    fn send_ready(&mut self, index: usize) {
        let node = &self.nodes[index];
        let id = node.id;
        let waiting: Vec<(Version, ShardId)> = node.holds.iter()
            .filter(|(v, hold)| !hold.ready && !node.decided.contains_key(*v) && node.pending.as_ref().is_none_or(|pending| pending.v > **v))
            .map(|(v, hold)| (*v, hold.coordinator)).collect();
        for (v, coordinator) in waiting {
            self.msgs.push(Msg::Ready { from: id, coordinator, v });
            if let Some(hold) = self.nodes[index].holds.get_mut(&v) { hold.ready = true; }
        }
    }

    fn hold_timeouts(&mut self, index: usize) {
        let now = self.now;
        let expired: Vec<Version> = self.nodes[index].holds.iter()
            .filter(|(v, hold)| now >= hold.since + SLOT_WINDOW && !self.nodes[index].decided.contains_key(*v)).map(|(v, _)| *v).collect();
        for v in expired {
            self.participant_timeout(index, v);
        }
    }

    /// X8, X6, X7: the participant stops waiting. It reads the coordinator's stream; if the `Xact` is not there it fails
    /// the coordinator over, which fixes the installed end, and reads again: the `Xact` is there, or the copy is a `Void`.
    fn participant_timeout(&mut self, index: usize, v: Version) {
        let Some(coordinator) = self.nodes[index].holds.get(&v).map(|hold| hold.coordinator) else { return };
        if let Some(outcome) = self.xact_outcome(coordinator, v) {
            self.nodes[index].decided.insert(v, copy_of(outcome));
            return;
        }
        if self.config.bugs.void_on_timeout {
            // The defect decides by the timeout alone: a slow coordinator's `Xact` may still land.
            self.nodes[index].decided.insert(v, CopyOf::Void);
            if let Some(open) = self.nodes[coordinator.0 as usize].open.take() {
                let epoch = self.nodes[coordinator.0 as usize].epoch;
                self.nodes[coordinator.0 as usize].zombie_open = Some((epoch, open));
            }
            return;
        }
        if coordinator == ShardId::HOME {
            // Home's own stream is decided by home's failover; until then the participant keeps waiting.
            return;
        }
        self.fail_over(coordinator);
        let kind = self.xact_outcome(coordinator, v).map_or(CopyOf::Void, copy_of);
        self.nodes[index].decided.insert(v, kind);
    }

    fn coordinate(&mut self, index: usize) {
        let Some(open) = self.nodes[index].open.clone() else { return };
        let id = self.nodes[index].id;
        match open.state {
            OpenState::Collecting => {
                let all = open.ready.len() == open.participants.len();
                let expired = self.now >= open.since + SLOT_WINDOW;
                if !all && !expired { return; }
                let node = &self.nodes[index];
                if node.pending.is_some() || node.holds.range(..open.v).next().is_some() { return; }
                let outcome = if all { XactOutcome::Commit } else { XactOutcome::Refuse };
                let txn = self.txn_of(open.item, id);
                let (epoch, _) = self.stamp(index);
                let body = Body::Xact {
                    shard: id, epoch, home_epoch: open.home_epoch, time: self.time_at(open.v), outcome, participants: open.participants.clone(), txn,
                };
                if self.append(index, Version(open.v.0 + 1), body) {
                    if let Some(open) = self.nodes[index].open.as_mut() { open.state = OpenState::Appended(outcome); }
                }
            }
            OpenState::Appended(outcome) => {
                for &participant in &open.participants {
                    self.msgs.push(Msg::Decision { to: participant, v: open.v, outcome });
                }
                if outcome == XactOutcome::Commit { self.acknowledge(open.item, Version(open.v.0 + 1)); }
                if let Some(open) = self.nodes[index].open.as_mut() { open.state = OpenState::Sent; }
            }
            OpenState::Sent => {
                if open.participants.iter().all(|participant| self.copy_in_log(*participant, open.v)) {
                    self.nodes[index].open = None;
                }
            }
        }
    }

    fn plain(&mut self, index: usize) {
        let id = self.nodes[index].id;
        if self.nodes[index].open.is_some() { return; }
        if let Some(pending) = self.nodes[index].pending.clone() {
            match pending.sent {
                None => {
                    let held = self.nodes[index].holds.range(..pending.v).next().is_some();
                    if !held || self.config.bugs.append_above_copy {
                        if !held && self.voided_over(id, &pending) {
                            // X7: a frame resolved over a transaction whose copy is a `Void` was resolved over a result that
                            // never was: the shard drops it, releases its grant and re-resolves the work from its queue.
                            self.settle_grant(id, pending.v, GrantState::Released);
                            self.nodes[index].pending = None;
                            self.nodes[index].queue.push_front(pending.item);
                            return;
                        }
                        let epoch = self.nodes[index].epoch;
                        self.msgs.push(Msg::Append {
                            shard: id, epoch, storage_epoch: pending.storage_epoch, home_epoch: pending.home_epoch, v: pending.v,
                            item: pending.item,
                        });
                        if let Some(pending) = self.nodes[index].pending.as_mut() { pending.sent = Some(self.now); }
                    }
                }
                Some(sent) if self.config.shards > 1 && self.now >= sent + INFLIGHT_TIMEOUT => self.resolve_pending(index),
                Some(_) => {}
            }
            return;
        }
        let Some(&item) = self.nodes[index].queue.front() else {
            self.prefetch(index);
            return;
        };
        match self.items[item].clone() {
            Item::Plain { .. } => {
                if let Some(v) = self.tx_version(id, item) {
                    self.nodes[index].queue.pop_front();
                    self.acknowledge(item, v);
                    return;
                }
                let who = self.via[item];
                let taken = match self.nodes[index].reserved.take() {
                    Some(reserved) => Ok(reserved),
                    None => self.grant(who, &[id], &[], 1),
                };
                match taken {
                    Ok(granted) => {
                        self.nodes[index].queue.pop_front();
                        let storage_epoch = self.nodes[index].storage_epoch;
                        let deps = self.nodes[index].holds.range(..granted.v).map(|(v, hold)| (hold.coordinator, *v)).collect();
                        self.nodes[index].pending = Some(Pending {
                            v: granted.v, item, home_epoch: granted.epoch, storage_epoch, sent: None, deps,
                        });
                    }
                    Err(Denied::Stale) => self.via[item] = Who::Current,
                    Err(Denied::Wait) => {}
                }
            }
            Item::Cross { participants, .. } => {
                if let Some(v) = self.tx_version(id, item) {
                    self.nodes[index].queue.pop_front();
                    self.acknowledge(item, v);
                    return;
                }
                let mut shards = vec![id];
                shards.extend(participants.iter().copied());
                if let Ok(granted) = self.grant(Who::Current, &shards, &participants, 2) {
                    self.nodes[index].queue.pop_front();
                    self.history.xacts.push(XactGrant {
                        version: granted.v, home_epoch: granted.epoch, coordinator: id, participants: participants.clone(), step: self.step,
                    });
                    for &participant in &participants {
                        self.nodes[participant.0 as usize].holds.insert(granted.v, Hold { coordinator: id, since: self.now, ready: false });
                        let node = &self.nodes[participant.0 as usize];
                        if node.alive && !node.paused { self.msgs.push(Msg::HoldAck { shard: participant, v: granted.v }); }
                    }
                    self.nodes[index].open = Some(Open {
                        v: granted.v, item, participants, ready: BTreeSet::new(), since: self.now, state: OpenState::Collecting,
                        home_epoch: granted.epoch,
                    });
                }
            }
        }
    }

    /// Whether a frame of `shard` was resolved over a held transaction whose copy is a `Void`. The `keep_dependent_frame`
    /// defect keeps it when home coordinated the transaction.
    fn voided_over(&self, shard: ShardId, pending: &Pending) -> bool {
        pending.deps.iter().any(|&(coordinator, v)| {
            self.copy_is_void(shard, v) && !(self.config.bugs.keep_dependent_frame && coordinator == ShardId::HOME)
        })
    }

    /// The prefetch defect (V2): an idle shard takes a grant before any work arrives, and keeps it for the next arrival.
    fn prefetch(&mut self, index: usize) {
        if !self.config.bugs.prefetch_grants || self.config.shards == 1 || self.nodes[index].reserved.is_some() { return; }
        let id = self.nodes[index].id;
        if let Ok(granted) = self.grant(Who::Current, &[id], &[], 1) { self.nodes[index].reserved = Some(granted); }
    }

    /// The shard did not learn what became of its append: it fences its own database (so a late append is refused), reads
    /// it back, and either answers the client or releases the grant (V5').
    fn resolve_pending(&mut self, index: usize) {
        let Some(pending) = self.nodes[index].pending.clone() else { return };
        if !self.home.alive { return; }
        let fence = !self.config.bugs.release_unfenced;
        if fence { self.nodes[index].storage_epoch += 1; }
        let id = self.nodes[index].id;
        self.nodes[index].pending = None;
        if self.frame_at(id, pending.v) {
            self.settle_grant(id, pending.v, GrantState::Landed);
            self.acknowledge(pending.item, pending.v);
        } else {
            self.settle_grant(id, pending.v, GrantState::Released);
            self.nodes[index].queue.push_front(pending.item);
        }
    }

    /// The idle-marker defect (SHARD-v1): an idle shard writes a marker whenever the version line moved on elsewhere.
    fn idle_marker(&mut self, index: usize) {
        if !self.config.bugs.idle_markers || index == 0 || self.config.shards == 1 { return; }
        let node = &self.nodes[index];
        if !node.quiet() || !node.queue.is_empty() || self.home.next <= node.last_version.0 + IDLE_MARKER_LAG { return; }
        let id = node.id;
        if let Ok(granted) = self.grant(Who::Current, &[id], &[], 1) {
            let (epoch, _) = self.stamp(index);
            self.append(index, granted.v, Body::Control { shard: id, epoch, home_epoch: granted.epoch });
            self.settle_grant(id, granted.v, GrantState::Landed);
        }
    }

    // ---- failover of a shard ----

    /// Resolves what a replaced process of node `index` left in flight: the append landed or never will.
    fn resolve_lost(&mut self, index: usize) {
        let id = self.nodes[index].id;
        if let Some(pending) = self.nodes[index].pending.take() {
            if self.frame_at(id, pending.v) {
                self.settle_grant(id, pending.v, GrantState::Landed);
                self.acknowledge(pending.item, pending.v);
            } else {
                self.settle_grant(id, pending.v, GrantState::Released);
                self.nodes[index].queue.push_front(pending.item);
            }
        }
        // A grant of a coordinator whose `Xact` never became durable is released: its participants void their copies.
        let open: Vec<Version> = std::iter::once(&self.home).chain(self.zombie.as_ref())
            .flat_map(|home| home.grants.range((id, Version(0))..=(id, Version(u64::MAX))))
            .filter(|(_, rec)| rec.state == GrantState::Pending && !rec.copy).map(|((_, version), _)| *version).collect();
        for version in open {
            let state = if self.frame_at(id, version) { GrantState::Landed } else { GrantState::Released };
            self.settle_grant(id, version, state);
        }
    }

    /// A Logkeeper head CAS installs the successor of `shard`'s writer (a shard other than home): its epochs advance, what
    /// the old process had in flight is resolved, the successor registers the home epoch it finds, and it re-sends the
    /// decisions of its own log (X6).
    fn fail_over(&mut self, shard: ShardId) {
        let index = shard.0 as usize;
        if shard == ShardId::HOME { return; }
        let old_epoch = self.nodes[index].epoch;
        let was_live = self.nodes[index].alive;
        self.nodes[index].epoch = old_epoch + 1;
        self.nodes[index].storage_epoch += 1;
        let epoch = self.nodes[index].epoch;
        self.history.fences.push((Lsn(self.next_lsn()), shard, epoch));
        self.history.faults.push(format!("step {}: shard {} failed over to epoch {epoch}", self.step, shard.0));
        self.resolve_lost(index);
        if let Some(open) = self.nodes[index].open.take() {
            if was_live { self.nodes[index].zombie_open = Some((old_epoch, open)); }
        }
        let node = &mut self.nodes[index];
        node.alive = true;
        node.paused = false;
        node.last_heard = self.now;
        node.registered = node.registered.max(self.home.epoch);
        for hold in node.holds.values_mut() { hold.ready = false; }
        let home_epoch = self.home.epoch;
        self.history.registrations.push(Registration { home_epoch, shard, failed_over: true, step: self.step });
        let reg = self.nodes[index].reg();
        if let Some(registry) = self.home.registry.as_mut() { registry.reports.insert(shard, reg); }
        let resend: Vec<(ShardId, Version, XactOutcome)> = self.log.iter().filter_map(|record| match &record.body {
            Body::Xact { shard: owner, outcome, participants, .. } if *owner == shard => {
                Some(participants.iter().map(|participant| (*participant, record.version().ok(), *outcome)).collect::<Vec<_>>())
            }
            _ => None,
        }).flatten().filter_map(|(participant, v, outcome)| v.map(|v| (participant, v, outcome))).collect();
        for (participant, v, outcome) in resend {
            if !self.copy_in_log(participant, v) { self.msgs.push(Msg::Decision { to: participant, v, outcome }); }
        }
    }

    // ---- home failover (§7) ----

    /// The successor reads home's installed end: a gating global the predecessor armed is committed if its record is there
    /// and abandoned if not (§7 condition 4), and an erase that landed keeps gating until every shard applied it.
    fn resolve_gate(&mut self) -> Option<Gate> {
        if self.config.bugs.forget_gating { return None; }
        let gate = self.home.gate.clone()?;
        let landed = self.log.iter().any(|record| matches!(record.body, Body::Global { .. }) && record.version().is_ok_and(|at| at == gate.vg));
        if self.history.globals[gate.event].ended.is_none() {
            let end = if landed { GlobalEnd::Committed } else { GlobalEnd::Abandoned };
            self.history.globals[gate.event].ended = Some((self.step, end));
        }
        let pending_apply = gate.kind == GlobalKind::Erase && gate.reach.iter().any(|shard| *shard != ShardId::HOME && !gate.applied.contains(shard));
        (landed && pending_apply).then_some(Gate { appended: true, lose: false, ..gate })
    }

    fn new_home(&mut self, zombie: bool) {
        let epoch = self.home.epoch + 1;
        let beacon = Version(self.home.lease_v + 1);
        let carried = self.resolve_gate();
        // Home's own shard: the successor process of node 0, over the same database. Before it resumes it reads the
        // coordinators' streams and writes the copies it owes, under the epoch it held (X6).
        self.nodes[0].storage_epoch += 1;
        self.resolve_lost(0);
        let owed: Vec<(Version, ShardId)> = self.nodes[0].holds.iter().map(|(v, hold)| (*v, hold.coordinator)).collect();
        for (v, coordinator) in owed {
            let kind = match self.nodes[0].decided.get(&v).copied() {
                Some(kind) => kind,
                None => {
                    if self.xact_outcome(coordinator, v).is_none() { self.fail_over(coordinator); }
                    self.xact_outcome(coordinator, v).map_or(CopyOf::Void, copy_of)
                }
            };
            let held = self.nodes[0].epoch;
            if !self.append(0, v, Body::Copy { shard: ShardId::HOME, epoch: held, home_epoch: held, kind }) { break; }
            self.nodes[0].holds.remove(&v);
            self.nodes[0].decided.remove(&v);
        }
        let old_epoch = self.nodes[0].epoch;
        self.nodes[0].epoch = epoch;
        // An `Xact` home had open when it crashed is decided below from home's installed end. A zombie that had not yet
        // appended it lives on with it, but its append is refused: its epoch is no longer home's (X7).
        if let Some(open) = self.nodes[0].open.take() {
            if zombie && open.state == OpenState::Collecting { self.nodes[0].zombie_open = Some((old_epoch, open)); }
        }
        let node = &mut self.nodes[0];
        node.alive = true;
        node.paused = false;
        node.last_heard = self.now;
        node.registered = epoch;
        let mut home = Home::fresh(epoch, beacon.0 + 1, beacon.0);
        home.gate = carried;
        home.force_full = true;
        // The open holds are read back from the last Mark's owed entries.
        home.holds = self.home.holds.clone();
        let old = std::mem::replace(&mut self.home, home);
        self.zombie = if zombie { Some(old) } else { None };
        self.push(beacon, Body::Seal { home_epoch: epoch });
        self.nodes[0].last_version = beacon;
        let mut reports = BTreeMap::new();
        reports.insert(ShardId::HOME, self.nodes[0].reg());
        self.home.registry = Some(Registry { epoch, since: self.now, reports });
        self.history.registrations.push(Registration { home_epoch: epoch, shard: ShardId::HOME, failed_over: false, step: self.step });
        for id in 1..self.config.shards {
            self.msgs.push(Msg::Beacon { to: ShardId(id), epoch });
        }
        self.settle_home_holds();
        self.history.faults.push(format!(
            "step {}: home failed over to epoch {epoch}{}", self.step, if zombie { " with a zombie old home" } else { "" },
        ));
    }

    /// X6, X7 for the `Xact`s home coordinated: the new home reads its installed end. A participant still holding a
    /// transaction that home granted takes the decision of the `Xact` if it is at or below the installed end, and writes a
    /// `Void` copy otherwise: a zombie old home's late append lies above the end and is refused (§7 condition 5).
    fn settle_home_holds(&mut self) {
        let held: Vec<(usize, Version)> = (1..self.nodes.len()).flat_map(|index| {
            self.nodes[index].holds.iter().filter(|(_, hold)| hold.coordinator == ShardId::HOME).map(move |(v, _)| (index, *v))
        }).collect();
        for (index, v) in held {
            let kind = self.xact_outcome(ShardId::HOME, v).map_or(CopyOf::Void, copy_of);
            self.nodes[index].decided.entry(v).or_insert(kind);
        }
    }

    fn finish_registration(&mut self) {
        let shards = self.config.shards;
        let Some(registry) = self.home.registry.clone() else { return };
        if (0..shards).any(|id| !registry.reports.contains_key(&ShardId(id))) { return; }
        for (shard, reg) in &registry.reports {
            let landed = self.frame_at(*shard, reg.accepted);
            if reg.accepted.0 > 0 {
                let state = if landed { GrantState::Landed } else { GrantState::Pending };
                self.home.grants.insert((*shard, reg.accepted), GrantRec { state, copy: false });
            }
            for &v in &reg.owes {
                self.home.grants.insert((*shard, v), GrantRec { state: GrantState::Pending, copy: true });
                if !self.history.hold_acks.iter().any(|ack| ack.shard == *shard && ack.version == v) {
                    self.history.hold_acks.push(HoldAcked { shard: *shard, version: v, step: self.step });
                }
            }
        }
        self.home.registry = None;
    }

    // ---- gating globals (§5) ----

    fn start_global(&mut self, erase: bool, lose: bool, draw: u32) {
        let shards = self.config.shards;
        if shards < 2 || !self.home.alive || self.home.registry.is_some() || self.home.gate.is_some() || self.globals >= MAX_GLOBALS { return; }
        // A `Place` that hands a span over takes two versions: the global and the `Place` record after it.
        let handoff = !erase && self.config.placed;
        let width = if handoff { 2 } else { 1 };
        if self.home.next + width - 1 > self.home.lease_v { return; }
        let (kind, mut reach) = if erase {
            (GlobalKind::Erase, (1..shards).map(ShardId).collect::<Vec<_>>())
        } else {
            let from = ShardId(draw % shards);
            let to = ShardId((from.0 + 1 + (draw >> 16) % (shards - 1)) % shards);
            (GlobalKind::Place { from, to }, vec![from, to])
        };
        let moved = if handoff {
            let GlobalKind::Place { from, to } = kind else { return };
            let Some(span) = self.handoff_span(from, draw) else { return };
            Some((span, to))
        } else {
            None
        };
        let vg = Version(self.home.next);
        self.home.next += width;
        if !erase && self.config.bugs.place_gates_all { reach = (0..shards).map(ShardId).collect(); }
        self.globals += 1;
        let event = self.history.globals.len();
        self.history.globals.push(GlobalEvent { vg, kind, reach: reach.clone(), assigned: self.step, ended: None });
        self.home.gate = Some(Gate { vg, kind, reach, appended: false, applied: BTreeSet::new(), event, lose, moved });
        self.history.faults.push(format!("step {}: global {kind:?} granted at version {}", self.step, vg.0));
    }

    /// The upper part of a span `from` owns, cut at random: the cut lies strictly inside the span, so a shard keeps the
    /// first prefix of every span it owns, which its transactions anchor at (V3). `None` if no span can be cut.
    fn handoff_span(&self, from: ShardId, draw: u32) -> Option<Span> {
        let placement = laws::placement(&self.log).ok()?;
        let mut rng = Rng::of(self.config.seed ^ u64::from(draw), component::SPLITS);
        let spans: Vec<Span> = placement.spans().iter()
            .filter(|(span, owner)| owner.shard == from && span.cut_point(&mut rng.clone()).is_some()).map(|(span, _)| *span).collect();
        if spans.is_empty() { return None; }
        let span = spans[rng.index(spans.len())];
        let cut = span.cut_point(&mut rng)?;
        Some(Span { start: cut, end: span.end })
    }

    /// Appends a gating global at its version, and the `Place` that hands a span over at the version after it.
    fn append_global(&mut self, gate: &Gate, body: Body) {
        self.push(gate.vg, body);
        self.nodes[0].last_version = gate.vg;
        if let Some((span, to)) = gate.moved {
            let owner = Owner { shard: to, epoch: self.nodes[to.0 as usize].epoch };
            let at = Version(gate.vg.0 + 1);
            self.push(at, Body::Place { spans: vec![span], owner });
            self.nodes[0].last_version = at;
        }
    }

    fn advance_gate(&mut self) {
        let Some(gate) = self.home.gate.clone() else { return };
        if !gate.appended {
            // A20: every `Xact` below the global is decided before its append.
            let vg = gate.vg;
            let decided = self.nodes.iter().all(|node| {
                node.holds.range(..vg).next().is_none() && node.open.as_ref().is_none_or(|open| open.v > vg)
            });
            if !decided || !self.node0_quiet() { return; }
            let body = Body::Global { home_epoch: self.home.epoch, kind: gate.kind };
            if gate.lose {
                // The append is sent and home crashes before it learns whether it landed.
                if vg.0 % 2 == 0 { self.append_global(&gate, body); }
                self.fail_home(false);
                if let Some(gate) = self.home.gate.as_mut() { gate.lose = false; }
                return;
            }
            self.append_global(&gate, body);
            self.history.globals[gate.event].ended = Some((self.step, GlobalEnd::Committed));
            if gate.kind == GlobalKind::Erase {
                if let Some(held) = self.home.gate.as_mut() { held.appended = true; }
            } else {
                self.home.gate = None;
            }
        } else if gate.kind == GlobalKind::Erase {
            let mut done = true;
            for &shard in gate.reach.iter().filter(|shard| **shard != ShardId::HOME) {
                if gate.applied.contains(&shard) { continue; }
                done = false;
                let queued = self.msgs.iter().any(|msg| matches!(msg, Msg::Apply { to, vg } if *to == shard && *vg == gate.vg));
                if !queued { self.msgs.push(Msg::Apply { to: shard, vg: gate.vg }); }
            }
            if done { self.home.gate = None; }
        }
    }

    // ---- readers (§3, V5') ----

    /// A fresh read at the highest granted version: the earliest durable `Mark` with `w >= v`, the latest full vector at or
    /// before it, and every shard complete if it holds a frame at or above `min(last_grant, v)`.
    fn read(&mut self) {
        if self.config.shards == 1 || !self.home.alive || self.home.registry.is_some() { return; }
        let v = Version(self.home.next.saturating_sub(1));
        if v.0 == 0 { return; }
        let marks = |sim: &Self| -> Vec<(Version, bool, Vec<(ShardId, Version)>)> {
            sim.log.iter().filter_map(|record| match &record.body {
                Body::Mark { full, last_grant, .. } => Some((record.version().ok()?, *full, last_grant.clone())),
                _ => None,
            }).collect()
        };
        let mut found = marks(&*self);
        if !found.iter().any(|(w, ..)| *w >= v) {
            if !self.node0_quiet() || self.home.gate.as_ref().is_some_and(|gate| !gate.appended) { return; }
            let w = Version(self.home.next);
            self.home.next += 1;
            self.write_mark(w);
            found = marks(&*self);
        }
        let Some(at) = found.iter().position(|(w, ..)| *w >= v) else { return };
        let Some(start) = found[..=at].iter().rposition(|(_, full, _)| *full) else { return };
        let mut vector: BTreeMap<ShardId, Version> = BTreeMap::new();
        for (_, _, entries) in &found[start..=at] {
            for &(shard, last) in entries { vector.insert(shard, last); }
        }
        let mut complete = Vec::new();
        for id in 0..self.config.shards {
            let shard = ShardId(id);
            let need = vector.get(&shard).copied().unwrap_or(Version(0)).min(v);
            let framed = self.log.iter().any(|record| record.stream() == shard && record.version().is_ok_and(|at| at >= need));
            if need.0 == 0 || framed { complete.push(shard); } else { return; }
        }
        self.history.reports.push(Report { version: v, shards: complete, step: self.step });
    }

    // ---- time, detection, faults ----

    fn home_duties(&mut self) {
        if !self.home.alive { return; }
        if self.config.shards > 1 {
            let unacked: Vec<(ShardId, Version)> = self.home.holds.iter().copied().collect();
            for (shard, v) in unacked {
                let node = &self.nodes[shard.0 as usize];
                let queued = self.msgs.iter().any(|msg| matches!(msg, Msg::HoldAck { shard: held, v: at } if *held == shard && *at == v));
                if node.alive && !node.paused && !queued { self.msgs.push(Msg::HoldAck { shard, v }); }
            }
            if let Some(registry) = self.home.registry.clone() {
                for id in 1..self.config.shards {
                    let shard = ShardId(id);
                    if registry.reports.contains_key(&shard) { continue; }
                    let node = &self.nodes[id as usize];
                    let queued = self.msgs.iter().any(|msg| matches!(msg, Msg::Beacon { to, epoch } if *to == shard && *epoch == registry.epoch));
                    if node.alive && !node.paused && !queued { self.msgs.push(Msg::Beacon { to: shard, epoch: registry.epoch }); }
                    if self.now >= registry.since + DETECT && (!node.alive || node.paused) { self.fail_over(shard); }
                }
            }
            self.advance_gate();
            self.finish_registration();
        }
    }

    fn tick(&mut self) {
        self.now += 1;
        let now = self.now;
        for node in &mut self.nodes {
            if node.alive && !node.paused { node.last_heard = now; }
        }
        self.detect();
        self.home_duties();
        for item in 0..self.submitted {
            let client = self.clients[item];
            if !client.acked && now >= client.retry_at { self.route(item); }
        }
    }

    fn detect(&mut self) {
        if self.config.shards == 1 { return; }
        if !self.home.alive {
            if self.now >= self.home.died_at + DETECT { self.new_home(false); }
            return;
        }
        for id in 1..self.config.shards {
            let node = &self.nodes[id as usize];
            if (!node.alive || node.paused) && self.now >= node.last_heard + DETECT { self.fail_over(ShardId(id)); }
        }
    }

    fn fail_home(&mut self, zombie: bool) {
        if self.config.shards == 1 || !self.home.alive || self.home.registry.is_some() { return; }
        self.failovers += 1;
        if zombie {
            self.new_home(true);
        } else {
            self.home.alive = false;
            self.home.died_at = self.now;
            self.nodes[0].alive = false;
            self.history.faults.push(format!("step {}: home died", self.step));
        }
    }

    fn kill(&mut self, shard: u32) {
        if shard == 0 || shard >= self.config.shards { return; }
        let node = &mut self.nodes[shard as usize];
        if !node.alive { return; }
        node.alive = false;
        self.kills += 1;
        self.history.faults.push(format!("step {}: shard {shard} died", self.step));
    }

    fn pause(&mut self, shard: u32) {
        if shard == 0 || shard >= self.config.shards { return; }
        let node = &mut self.nodes[shard as usize];
        if !node.alive || node.paused { return; }
        node.paused = true;
        self.history.faults.push(format!("step {}: shard {shard} paused", self.step));
    }

    /// A coordinator dies with an `Xact` open: before its append, or between the append and its decision messages.
    fn crash_coordinator(&mut self, draw: u32) {
        let candidates: Vec<usize> = (1..self.nodes.len()).filter(|&index| {
            let node = &self.nodes[index];
            node.alive && !node.paused && node.open.as_ref().is_some_and(|open| open.state != OpenState::Sent)
        }).collect();
        if candidates.is_empty() || self.kills >= MAX_KILLS { return; }
        let index = candidates[draw as usize % candidates.len()];
        let state = self.nodes[index].open.as_ref().map(|open| open.state);
        self.nodes[index].alive = false;
        self.nodes[index].open = None;
        self.kills += 1;
        let at = if state == Some(OpenState::Collecting) { "before its Xact append" } else { "between its Xact append and its decision" };
        self.history.faults.push(format!("step {}: coordinator {index} crashed {at}", self.step));
    }

    /// Home dies while it coordinates an `Xact`, before its append or between its append and its decision messages (§7
    /// condition 5). A successor takes over (at once, with the old home living on as a zombie, or after the detection
    /// interval).
    fn crash_home_in_xact(&mut self, zombie: bool) {
        if !self.nodes[0].alive || !self.home.alive || self.home.registry.is_some() { return; }
        let Some(state) = self.nodes[0].open.as_ref().map(|open| open.state) else { return };
        if state == OpenState::Sent { return; }
        let at = if state == OpenState::Collecting { "before its Xact append" } else { "between its Xact append and its decision" };
        self.history.faults.push(format!("step {}: home crashed {at} of an Xact it coordinates", self.step));
        self.fail_home(zombie);
    }

    fn drop_message(&mut self, draw: u32, class: DropClass) {
        let candidates: Vec<usize> = (0..self.msgs.len()).filter(|&index| self.msgs[index].class() == class).collect();
        if candidates.is_empty() { return; }
        let index = candidates[draw as usize % candidates.len()];
        self.msgs.remove(index);
        self.history.faults.push(format!("step {}: dropped a {class:?} message", self.step));
    }

    fn deliverable(&self, msg: &Msg) -> bool {
        let live = |shard: ShardId| !self.nodes[shard.0 as usize].paused;
        match msg {
            Msg::Append { .. } | Msg::HoldAck { .. } | Msg::Registered { .. } | Msg::ApplyAck { .. } => true,
            Msg::AppendAck { shard, .. } => live(*shard),
            Msg::Ready { coordinator, .. } => live(*coordinator),
            Msg::Decision { to, .. } | Msg::Beacon { to, .. } | Msg::Apply { to, .. } => live(*to),
        }
    }

    fn deliver(&mut self, draw: u32) -> bool {
        let candidates: Vec<usize> = (0..self.msgs.len()).filter(|&index| self.deliverable(&self.msgs[index])).collect();
        if candidates.is_empty() { return false; }
        let msg = self.msgs.remove(candidates[draw as usize % candidates.len()]);
        match msg {
            Msg::Append { shard, epoch, storage_epoch, home_epoch, v, item } => {
                let index = shard.0 as usize;
                if self.nodes[index].storage_epoch != storage_epoch && !self.config.bugs.skip_storage_fence { return true; }
                let txn = self.txn_of(item, shard);
                let body = Body::Tx { shard, epoch, home_epoch, time: self.time_at(v), txn };
                let deps: Vec<(ShardId, Version)> = self.nodes[index].pending.as_ref()
                    .filter(|pending| pending.v == v && pending.item == item).map(|pending| pending.deps.clone()).unwrap_or_default();
                if self.append(index, v, body) {
                    for (coordinator, on) in deps {
                        self.history.dependents.push(Dependent { shard, version: v, coordinator, on, step: self.step });
                    }
                    self.settle_grant(shard, v, GrantState::Landed);
                    self.msgs.push(Msg::AppendAck { shard, epoch, v, item });
                }
            }
            Msg::AppendAck { shard, epoch, v, item } => {
                let index = shard.0 as usize;
                let node = &self.nodes[index];
                if !node.alive || node.epoch != epoch || !node.pending.as_ref().is_some_and(|pending| pending.v == v) { return true; }
                self.nodes[index].pending = None;
                self.acknowledge(item, v);
            }
            Msg::HoldAck { shard, v } => {
                let mut removed = self.home.holds.remove(&(shard, v));
                if let Some(zombie) = self.zombie.as_mut() { removed |= zombie.holds.remove(&(shard, v)); }
                if removed && !self.history.hold_acks.iter().any(|ack| ack.shard == shard && ack.version == v) {
                    self.history.hold_acks.push(HoldAcked { shard, version: v, step: self.step });
                }
            }
            Msg::Ready { from, coordinator, v } => {
                let alive = self.nodes[coordinator.0 as usize].alive;
                if let Some(open) = self.nodes[coordinator.0 as usize].open.as_mut() {
                    if open.v == v && alive { open.ready.insert(from); }
                }
            }
            Msg::Decision { to, v, outcome } => {
                let node = &mut self.nodes[to.0 as usize];
                if node.alive && node.holds.contains_key(&v) { node.decided.entry(v).or_insert(copy_of(outcome)); }
            }
            Msg::Beacon { to, epoch } => {
                let index = to.0 as usize;
                let node = &mut self.nodes[index];
                if !node.alive { return true; }
                node.registered = node.registered.max(epoch);
                let reg = node.reg();
                self.history.registrations.push(Registration { home_epoch: epoch, shard: to, failed_over: false, step: self.step });
                self.msgs.push(Msg::Registered { shard: to, epoch, reg });
            }
            Msg::Registered { shard, epoch, reg } => {
                if let Some(registry) = self.home.registry.as_mut() {
                    if registry.epoch == epoch { registry.reports.insert(shard, reg); }
                }
            }
            Msg::Apply { to, vg } => {
                if !self.nodes[to.0 as usize].alive { return true; }
                if !self.history.global_applied.iter().any(|applied| applied.shard == to && applied.vg == vg) {
                    self.history.global_applied.push(GlobalApplied { shard: to, vg, step: self.step });
                }
                self.msgs.push(Msg::ApplyAck { shard: to, vg });
            }
            Msg::ApplyAck { shard, vg } => {
                if let Some(gate) = self.home.gate.as_mut() {
                    if gate.vg == vg { gate.applied.insert(shard); }
                }
            }
        }
        true
    }

    // ---- scheduling ----

    fn choose(&mut self) -> Step {
        let faults = self.config.faults;
        let shards = self.config.shards;
        let many = shards > 1;
        let count = |class: DropClass| self.msgs.iter().filter(|msg| msg.class() == class).count();
        let paused: Vec<u32> = self.nodes.iter().filter(|node| node.paused).map(|node| node.id.0).collect();
        let coordinating = self.nodes.iter().skip(1).any(|node| node.alive && node.open.as_ref().is_some_and(|open| open.state != OpenState::Sent));
        let home_coordinating = self.home.alive && self.home.registry.is_none() && self.nodes[0].alive
            && self.nodes[0].open.as_ref().is_some_and(|open| open.state != OpenState::Sent);
        let weights = [
            if self.submitted < self.items.len() { 30 } else { 0 },
            30,
            if self.msgs.is_empty() { 0 } else { 25 },
            10,
            if many { 4 } else { 0 },
            if many && count(DropClass::Append) > 0 { faults.drop_append } else { 0 },
            if many && count(DropClass::Reply) > 0 { faults.drop_reply } else { 0 },
            if many && count(DropClass::HoldAck) > 0 { faults.drop_hold_ack } else { 0 },
            if many && count(DropClass::Xact) > 0 { faults.drop_xact } else { 0 },
            if many { faults.pause } else { 0 },
            if paused.is_empty() { 0 } else { 6 },
            if many && self.kills < MAX_KILLS { faults.kill } else { 0 },
            if many && coordinating { faults.coordinator_crash } else { 0 },
            if many && self.failovers < MAX_FAILOVERS { faults.home_failover } else { 0 },
            if many && self.failovers < MAX_FAILOVERS { faults.zombie_home } else { 0 },
            if many && self.globals < MAX_GLOBALS { faults.global } else { 0 },
            if many && self.globals < MAX_GLOBALS { faults.lost_global } else { 0 },
            if many && self.failovers < MAX_FAILOVERS && home_coordinating { faults.home_xact_crash } else { 0 },
        ];
        let pick = self.rng.weighted(&weights).unwrap_or(3);
        let draw = self.rng.next_u64() as u32;
        match pick {
            0 => Step::Submit,
            1 => Step::Node(self.rng.index(self.nodes.len()) as u32),
            2 => Step::Deliver(draw),
            3 => Step::Tick,
            4 => Step::Read,
            5 => Step::Drop(draw, DropClass::Append),
            6 => Step::Drop(draw, DropClass::Reply),
            7 => Step::Drop(draw, DropClass::HoldAck),
            8 => Step::Drop(draw, DropClass::Xact),
            9 => Step::Pause(1 + draw % (shards - 1)),
            10 => Step::Resume(paused[draw as usize % paused.len()]),
            11 => Step::Kill(1 + draw % (shards - 1)),
            12 => Step::CrashCoordinator(draw),
            13 => Step::HomeFailover { zombie: false, draw },
            14 => Step::HomeFailover { zombie: true, draw },
            15 => Step::Global { erase: draw % 2 == 0, lose: false, draw },
            16 => Step::Global { erase: draw % 2 == 0, lose: true, draw },
            _ => Step::HomeXactCrash { zombie: draw % 2 == 0 },
        }
    }

    fn apply(&mut self, step: Step) {
        self.step += 1;
        match step {
            Step::Submit => self.submit(),
            Step::Node(index) => {
                let index = index as usize % self.nodes.len();
                self.step_node(index);
            }
            Step::Deliver(draw) => { self.deliver(draw); }
            Step::Tick => self.tick(),
            Step::Read => self.read(),
            Step::Drop(draw, class) => self.drop_message(draw, class),
            Step::Pause(shard) => self.pause(shard),
            Step::Resume(shard) => {
                if let Some(node) = self.nodes.get_mut(shard as usize) { node.paused = false; }
            }
            Step::Kill(shard) => self.kill(shard),
            Step::CrashCoordinator(draw) => self.crash_coordinator(draw),
            Step::HomeXactCrash { zombie } => self.crash_home_in_xact(zombie),
            Step::HomeFailover { zombie, draw } => {
                self.fail_home(zombie);
                if self.config.faults.silent_shard > 0 && self.config.shards > 1 {
                    // A shard that never registers: it dies as home fails over.
                    self.kill(1 + (draw >> 8) % (self.config.shards - 1));
                }
            }
            Step::Global { erase, lose, draw } => self.start_global(erase, lose, draw),
        }
    }

    /// Every transaction answered, every shard idle, nothing in flight, no round open.
    fn quiet(&self) -> bool {
        self.home.alive
            && self.home.registry.is_none()
            && self.home.gate.is_none()
            && self.msgs.is_empty()
            && self.clients.iter().all(|client| client.acked)
            && self.nodes.iter().all(|node| node.alive && !node.paused && node.quiet() && node.queue.is_empty())
    }

    /// Heals the run (every submission made, every pause lifted, no new fault) and drives it until it is quiet.
    fn settle(&mut self) -> Option<String> {
        while self.submitted < self.items.len() {
            self.step += 1;
            self.submit();
        }
        for node in &mut self.nodes {
            node.paused = false;
        }
        for _ in 0..SETTLE_ROUNDS {
            if self.quiet() { return None; }
            self.step += 1;
            self.tick();
            for index in 0..self.nodes.len() {
                self.step += 1;
                self.step_node(index);
            }
            loop {
                self.step += 1;
                if !self.deliver(0) { break; }
            }
        }
        if self.quiet() { return None; }
        let unanswered = self.clients.iter().filter(|client| !client.acked).count();
        Some(format!(
            "seed {} at N = {}: {unanswered} transactions unanswered after {SETTLE_ROUNDS} healed rounds; faults: {}",
            self.config.seed, self.config.shards, self.history.faults.join("; "),
        ))
    }

    fn finish(mut self, plan: Vec<Step>) -> ProtoRun {
        let stalled = self.settle();
        self.history.log = std::mem::take(&mut self.log);
        ProtoRun { history: self.history, plan, stalled }
    }
}
