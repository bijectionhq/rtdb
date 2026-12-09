//! The single-place N-shard harness (SHARD-v1 §3, §4, §9, §10, SHARD-v2 §2): N shard writers in one process. Each
//! shard's stream is its own database (SHARD-v2 §2); the history's log is their merge in the order frames landed, which
//! is the order the one in-memory `log` below holds them in. The cross-shard `Xact`, the home Mark, the V6' gate and the
//! V9' registration round are in [`super::protocol`].
//!
//! - **Home** hosts the sequencer and the placement. It grants each arrived batch contiguous versions and strictly
//!   increasing times (V1, V2), appends the global `Place` records (V6), and appends a shard's frames to the shared log
//!   only while the frame's shard epoch and home epoch are both current (V9). Otherwise it refuses with a definite
//!   `Stale`, and the shard re-admits the work.
//! - **Shards** admit client work, ask home for one grant per batch, resolve each transaction serially at its granted
//!   version on their exact state, and send the batch's frames to home. Home's own shard appends in-process, as today's
//!   writer does, so at N = 1 there is no message and every version is its log position.
//! - **Clients** retry an unanswered transaction under the same id; a receipt, placed at the transaction's anchor
//!   (F8), answers a retry of committed work, so nothing commits twice.
//!
//! Faults, drawn from the seed: a slow shard (paused, then resumed, perhaps after home fenced it), a dead shard, frames
//! and acknowledgements lost in transit, home failover, and frames that arrive after an epoch bump. A shard that stops
//! heartbeating is fenced by a unilateral `Place` that bumps its epoch (§9), and a fresh process takes its places once
//! every stream is complete through the fence (V5). A split hands a span to another shard with a `Place`; the receiver
//! takes it over once every stream is complete through the `Place` (V8).
//!
//! The streams land in arrival order: versions strictly increase along each stream (V1), not along the merged log, and a
//! frame carries its version as a signed offset from its log position (F2). A shard's database refuses, definitely, only
//! a frame whose version is not above the last one its own stream holds; another stream's later version never refuses
//! it, so the model and the runtime refuse the same frames.

use std::collections::{BTreeMap, VecDeque};

use logkeeper_contract::Lsn;
use rtdb_format::log_record::shard::ShardId;
use rtdb_value::coord::Version;

use super::history::{Ack, Applied, Body, History, LogRecord, Read};
use super::laws::{self, Violation};
use super::placement::{Owner, Placement, Span, Unit};
use super::rng::{Rng, component};
use super::workload::{Key, Overlay, Receipt, Rows, Shape, State, Txn, TxnId, execute, generate};

/// Ticks a shard waits on an unanswered batch before asking home what became of it.
const INFLIGHT_TIMEOUT: u64 = 4;
/// Ticks a client waits on an unanswered transaction before it retries.
const CLIENT_TIMEOUT: u64 = 10;
/// Ticks of silence after which home fences a shard, or a new home takes over.
const DETECT: u64 = 6;
/// Rounds the healed run gets to answer every transaction.
const SETTLE_ROUNDS: usize = 600;
/// The default number of actions drawn after the last submission.
const TAIL: u64 = 200;
const MAX_KILLS: u32 = 3;
/// How far above the line the prefetch defect reserves its window.
const PREFETCH_AHEAD: u64 = 64;
const MAX_FAILOVERS: u32 = 2;

/// How often each fault is drawn, as weights against the ordinary actions (submit 30, step 30, deliver 25, tick 10).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Faults {
    pub drop_frames: u32,
    pub drop_acks: u32,
    pub pause: u32,
    pub kill: u32,
    pub home_failover: u32,
}

impl Faults {
    pub const NONE: Self = Self { drop_frames: 0, drop_acks: 0, pause: 0, kill: 0, home_failover: 0 };
    pub const ALL: Self = Self { drop_frames: 3, drop_acks: 3, pause: 2, kill: 1, home_failover: 1 };
}

/// Deliberate defects, each the mutation control of one law: a run with one set must break that law.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Bugs {
    /// Home grants to, and appends for, any epoch (V9).
    pub skip_epoch_check: bool,
    /// A fresh read answers without waiting for every shard to be complete through it (V5).
    pub skip_completeness: bool,
    /// A shard takes over moved places without waiting for completeness through the `Place` (L-Serial).
    pub adopt_early: bool,
    /// An idle shard takes a grant before its work arrives (V2).
    pub prefetch_grants: bool,
    /// The sequencer stamps a grant below its predecessor's time (V11).
    pub regress_times: bool,
}

impl Bugs {
    pub const NONE: Self =
        Self { skip_epoch_check: false, skip_completeness: false, adopt_early: false, prefetch_grants: false, regress_times: false };
}

/// One run's parameters. A config and a seed name one run.
#[derive(Clone, Copy, Debug)]
pub struct Config {
    pub shards: u32,
    pub seed: u64,
    pub shape: Shape,
    /// The most transactions a shard grants at once.
    pub batch: usize,
    pub faults: Faults,
    /// Splits drawn during the run (none at N = 1).
    pub splits: u32,
    pub bugs: Bugs,
    /// The sequencer ties: a grant takes its predecessor's time when the floor is not above it, so versions granted in one
    /// tick share a time, which V11 allows (never at N = 1).
    pub ties: bool,
    pub max_actions: u64,
    /// Actions drawn after the last submission, before the run heals.
    pub tail: u64,
}

impl Config {
    pub fn new(shards: u32, seed: u64) -> Self {
        Self {
            shards: shards.max(1), seed, shape: Shape::default(), batch: 4, faults: Faults::NONE, splits: 0, bugs: Bugs::NONE, ties: false,
            max_actions: 20_000, tail: TAIL,
        }
    }

    pub fn with_faults(self, faults: Faults) -> Self {
        Self { faults, ..self }
    }

    pub fn with_splits(self, splits: u32) -> Self {
        Self { splits, ..self }
    }

    pub fn with_bugs(self, bugs: Bugs) -> Self {
        Self { bugs, ..self }
    }

    /// A run whose sequencer emits ties: equal times at consecutive versions (V11). Inert at N = 1.
    pub fn with_ties(self) -> Self {
        Self { ties: self.shards > 1, ..self }
    }

    pub fn with_shape(self, shape: Shape) -> Self {
        Self { shape, ..self }
    }

    pub fn with_tail(self, tail: u64) -> Self {
        Self { tail, ..self }
    }
}

/// One scheduling decision. A run records its actions, so a plan replays it, and a failing plan shrinks.
/// Indices are taken modulo what is there when the action applies, so a shrunk plan stays applicable.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Action {
    Submit,
    Step(u32),
    StepZombie(u32),
    Deliver(u32),
    Tick,
    Read,
    DropFrame(u32),
    DropAck(u32),
    Pause(u32),
    Resume(u32),
    Kill(u32),
    HomeFailover,
    Split { shard: u32, to: u32, cut: u32 },
}

/// A finished run: its history, the plan that produced it, and why it failed to settle, if it did.
#[derive(Clone, Debug)]
pub struct Run {
    pub history: History,
    pub plan: Vec<Action>,
    pub stalled: Option<String>,
}

impl Run {
    /// Liveness, then every law.
    pub fn check(&self) -> Result<(), Violation> {
        if let Some(stalled) = &self.stalled {
            return Err(Violation::new("Liveness", stalled.clone()));
        }
        laws::check(&self.history)
    }

    /// The faults the run injected, for a failure message.
    pub fn faults(&self) -> String {
        self.history.faults.join("; ")
    }
}

/// Runs `config`, drawing its schedule from its seed.
pub fn run(config: &Config) -> Run {
    let mut harness = Harness::new(*config);
    let mut plan = Vec::new();
    let mut tail = 0;
    while harness.step < config.max_actions {
        if harness.submitted == harness.workload.len() {
            tail += 1;
            if tail > config.tail { break; }
        }
        let action = harness.choose();
        plan.push(action);
        harness.apply(action);
    }
    harness.finish(plan)
}

/// Replays `plan` under `config`.
pub fn replay(config: &Config, plan: &[Action]) -> Run {
    let mut harness = Harness::new(*config);
    for &action in plan {
        harness.apply(action);
    }
    harness.finish(plan.to_vec())
}

/// The broken law of a failing run and a shorter plan that still breaks the same law: the simulation crate's
/// one-step-at-a-time reduction (`rtdb_simulation::replay::reduce_failure`), restated because the crate graph keeps the
/// two test-support roots apart.
pub fn shrink(config: &Config, failing: &Run) -> Option<(Violation, Vec<Action>)> {
    let violation = failing.check().err()?;
    let breaks = |plan: &[Action]| replay(config, plan).check().err().is_some_and(|broken| broken.law == violation.law);
    let mut plan = failing.plan.clone();
    loop {
        let before = plan.len();
        let mut index = 0;
        while index < plan.len() {
            let action = plan.remove(index);
            if !breaks(&plan) {
                plan.insert(index, action);
                index += 1;
            }
        }
        if plan.len() == before { return Some((violation, plan)); }
    }
}

#[derive(Clone, Debug)]
struct Frame {
    version: Version,
    time: i64,
    txn: Txn,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Outcome {
    Landed,
    /// Home's definite `Stale`, which appended nothing: the shard re-admits the work, unless `fenced`, when the
    /// refusal named an epoch that is no longer current and the shard stops (`crate::multi::shard::ShardWriter` learns
    /// the same by catching up).
    Refused { fenced: bool },
}

#[derive(Clone, Debug)]
enum Message {
    Frames { shard: ShardId, epoch: u64, home_epoch: u64, first: Version, frames: Vec<Frame> },
    Reply { shard: ShardId, epoch: u64, first: Version, outcome: Outcome },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum GrantState {
    Pending,
    Landed,
    Voided,
}

#[derive(Clone, Copy, Debug)]
struct GrantRecord {
    epoch: u64,
    state: GrantState,
}

/// What the sequencer hands a shard: its versions from `first`, one time each, and the global records it has not seen.
#[derive(Clone, Debug)]
struct Grant {
    first: Version,
    times: Vec<i64>,
    home_epoch: u64,
    places: Vec<(Version, Span, Owner)>,
    seen: usize,
}

enum Refusal {
    Unavailable,
    Stale,
}

struct Home {
    alive: bool,
    died_at: u64,
    epoch: u64,
    /// The highest version granted or taken.
    last: Version,
    /// The time of the last grant.
    time: i64,
    placement: Placement,
    /// This home epoch's grants, by `(shard, first version)`.
    grants: BTreeMap<(ShardId, Version), GrantRecord>,
}

struct Inflight {
    first: Version,
    last: Version,
    writes: BTreeMap<Key, Option<i64>>,
    receipts: Vec<(TxnId, Receipt)>,
    txns: Vec<Txn>,
    sent_at: u64,
}

/// One shard writer process. A fenced process's successor has the same shard id and the next epoch.
struct Shard {
    id: ShardId,
    epoch: u64,
    alive: bool,
    paused: bool,
    fenced: bool,
    last_heard: u64,
    state: State,
    /// The placement as the global records this process applied say.
    view: Placement,
    /// How much of home's log this process has scanned for global records.
    seen: usize,
    /// Units moved to this shard and the version from which they are its own, awaiting completeness.
    pending: Vec<(Unit, Version)>,
    queue: VecDeque<Txn>,
    inflight: Option<Inflight>,
    prefetched: Option<Grant>,
}

impl Shard {
    fn new(id: ShardId, epoch: u64, view: Placement, seen: usize, pending: Vec<(Unit, Version)>, now: u64) -> Self {
        Self {
            id, epoch, alive: true, paused: false, fenced: false, last_heard: now, state: State::default(), view, seen, pending,
            queue: VecDeque::new(), inflight: None, prefetched: None,
        }
    }

    fn placeholder() -> Self {
        let mut shard = Self::new(ShardId::HOME, 0, Placement::single(0), 0, Vec::new(), 0);
        shard.alive = false;
        shard
    }

    fn holds(&self, txn: &Txn) -> bool {
        self.queue.iter().any(|queued| queued.id == txn.id)
            || self.inflight.as_ref().is_some_and(|inflight| inflight.txns.iter().any(|sent| sent.id == txn.id))
    }
}

#[derive(Clone, Copy, Debug)]
struct Client {
    retry_at: u64,
    acked: bool,
}

#[derive(Clone, Copy, Debug)]
enum Who {
    Current(usize),
    Zombie(usize),
}

fn overlaps(left: Unit, right: Unit) -> bool {
    match (left, right) {
        (Unit::Home, Unit::Home) => true,
        (Unit::Span(left), Unit::Span(right)) => {
            let top = |span: Span| span.end.map_or(u64::from(u32::MAX) + 1, u64::from);
            u64::from(left.start) < top(right) && u64::from(right.start) < top(left)
        }
        _ => false,
    }
}

struct Harness {
    config: Config,
    now: u64,
    step: u64,
    home: Home,
    log: Vec<LogRecord>,
    processes: Vec<Shard>,
    zombies: Vec<Shard>,
    messages: Vec<Message>,
    workload: Vec<Txn>,
    submitted: usize,
    clients: Vec<Client>,
    edge: Placement,
    history: History,
    rng: Rng,
    kills: u32,
    failovers: u32,
    splits: u32,
}

impl Harness {
    fn new(config: Config) -> Self {
        let workload = generate(config.shape, &mut Rng::of(config.seed, component::WORKLOAD));
        let home_epoch = 1;
        let target = Placement::random(config.shards, home_epoch, &mut Rng::of(config.seed, component::PLACEMENT));
        let placement = Placement::single(home_epoch);
        let clients = vec![Client { retry_at: u64::MAX, acked: false }; workload.len()];
        let mut harness = Self {
            config, now: 0, step: 0,
            home: Home {
                alive: true, died_at: 0, epoch: home_epoch, last: Version(0), time: 0, placement: placement.clone(),
                grants: BTreeMap::new(),
            },
            log: Vec::new(), processes: Vec::new(), zombies: Vec::new(), messages: Vec::new(), workload, submitted: 0, clients,
            edge: placement, history: History { shards: config.shards, ..History::default() },
            rng: Rng::of(config.seed, component::SCHEDULE), kills: 0, failovers: 0, splits: 0,
        };
        harness.append_control(Body::Seal { home_epoch });
        // The initial placement is global records of home's stream: none at N = 1.
        for &(span, owner) in target.spans() {
            if owner.shard != ShardId::HOME { harness.append_control(Body::Place { spans: vec![span], owner }); }
        }
        let seen = harness.log.len();
        harness.processes = (0..config.shards).map(|id| {
            let shard = ShardId(id);
            let epoch = harness.home.placement.epoch(shard).unwrap_or(1);
            Shard::new(shard, epoch, harness.home.placement.clone(), seen, Vec::new(), 0)
        }).collect();
        harness.edge = harness.home.placement.clone();
        harness
    }

    // ---- home: the log, the sequencer, completeness ----

    fn next_lsn(&self) -> u64 {
        self.log.len() as u64 + 1
    }

    /// `max(last + 1, next Lsn + d)` with `d = 0`: the grant formula (§3 step 2).
    fn next_version(&self) -> Version {
        Version((self.home.last.0 + 1).max(self.next_lsn()))
    }

    fn push(&mut self, version: Version, body: Body) -> rtdb_value::error::Result<()> {
        let lsn = Lsn(self.next_lsn());
        let header = LogRecord::header_for(lsn, version, &body)?;
        self.log.push(LogRecord { lsn, header, body, step: self.step });
        Ok(())
    }

    /// Appends one of home's own records at its next version.
    fn append_control(&mut self, body: Body) -> Version {
        let version = self.next_version();
        self.home.last = version;
        if let Body::Place { spans, owner } = &body {
            for span in spans { self.home.placement.assign(*span, *owner); }
        }
        self.push(version, body).expect("a control record's version is at least its log position");
        version
    }

    fn places_after(&self, seen: usize) -> Vec<(Version, Span, Owner)> {
        self.log.iter().skip(seen).flat_map(|record| match &record.body {
            Body::Place { spans, owner } => {
                let version = record.version().expect("the harness writes decodable headers");
                spans.iter().map(|span| (version, *span, *owner)).collect()
            }
            _ => Vec::new(),
        }).collect()
    }

    /// Grants `count` versions to an arrived batch of `shard` under `epoch`. `ahead` is 0 but for the prefetch defect,
    /// which reserves a window above the line.
    fn grant(&mut self, shard: ShardId, epoch: u64, count: u64, seen: usize, ahead: u64) -> Result<Grant, Refusal> {
        if !self.home.alive { return Err(Refusal::Unavailable); }
        if self.home.placement.epoch(shard) != Some(epoch) && !self.config.bugs.skip_epoch_check { return Err(Refusal::Stale); }
        let count = count.max(1);
        let first = Version(self.next_version().0 + ahead);
        let floor = self.now as i64 * 1_000 + 1;
        let mut times = Vec::with_capacity(count as usize);
        for offset in 0..count {
            let time = if self.config.bugs.regress_times && (first.0 + offset) % 3 == 0 {
                self.home.time.saturating_sub(1)
            } else if self.config.ties {
                self.home.time.max(floor)
            } else {
                (self.home.time + 1).max(floor)
            };
            self.home.time = time;
            times.push(time);
        }
        self.home.last = Version(first.0 + count - 1);
        self.home.grants.insert((shard, first), GrantRecord { epoch, state: GrantState::Pending });
        Ok(Grant { first, times, home_epoch: self.home.epoch, places: self.places_after(seen), seen: self.log.len() })
    }

    fn settle_grant(&mut self, key: (ShardId, Version), state: GrantState) {
        if let Some(record) = self.home.grants.get_mut(&key) {
            if record.state == GrantState::Pending { record.state = state; }
        }
    }

    /// Home receives a shard's frames (stage 1): V9, then `Writer::append`.
    fn append(&mut self, shard: ShardId, epoch: u64, home_epoch: u64, first: Version, frames: Vec<Frame>) -> Option<Outcome> {
        if !self.home.alive { return None; }
        let key = (shard, first);
        let state = self.home.grants.get(&key).map(|record| record.state);
        if state == Some(GrantState::Landed) { return Some(Outcome::Landed); }
        let current = self.home.placement.epoch(shard);
        if !self.config.bugs.skip_epoch_check {
            if current != Some(epoch) || home_epoch != self.home.epoch {
                self.settle_grant(key, GrantState::Voided);
                return Some(Outcome::Refused { fenced: current != Some(epoch) });
            }
            if state != Some(GrantState::Pending) { return Some(Outcome::Refused { fenced: false }); }
        }
        // V1: above the last version of the frames' own stream; other streams do not bound them.
        let passed = self.log.iter().rev().find(|record| record.stream() == shard)
            .and_then(|record| record.version().ok()).unwrap_or(Version(0));
        if frames.first().is_some_and(|frame| frame.version <= passed) {
            self.settle_grant(key, GrantState::Voided);
            return Some(Outcome::Refused { fenced: false });
        }
        for frame in frames {
            let body = Body::Tx { shard, epoch, home_epoch, time: frame.time, txn: frame.txn };
            self.push(frame.version, body).expect("checked above");
        }
        self.settle_grant(key, GrantState::Landed);
        Some(Outcome::Landed)
    }

    /// A grant whose versions hold no frame: its holes are closed (§9 step 4).
    fn close(&mut self, shard: ShardId, first: Version) {
        if self.home.alive { self.settle_grant((shard, first), GrantState::Landed); }
    }

    /// What became of a shard's batch: landed, or voided now so that it never lands. `None` while home is down.
    fn resolve(&mut self, shard: ShardId, first: Version, last: Version) -> Option<bool> {
        if !self.home.alive { return None; }
        let key = (shard, first);
        match self.home.grants.get(&key).map(|record| record.state) {
            Some(GrantState::Landed) => Some(true),
            Some(GrantState::Voided) => Some(false),
            Some(GrantState::Pending) => {
                self.settle_grant(key, GrantState::Voided);
                Some(false)
            }
            // A grant of an earlier home epoch: it landed only if its frames are in the log.
            None => Some(self.log.iter().any(|record| {
                matches!(&record.body, Body::Tx { shard: owner, .. } if *owner == shard)
                    && record.version().is_ok_and(|at| at >= first && at <= last)
            })),
        }
    }

    /// V5: `shard` is complete through `through` if its stream holds a frame at or above it, or its last grant at or
    /// below it landed, was voided, or was fenced by an epoch bump.
    fn complete(&self, shard: ShardId, through: Version) -> bool {
        let later = self.log.iter().any(|record| {
            matches!(&record.body, Body::Tx { shard: owner, .. } if *owner == shard) && record.version().is_ok_and(|at| at >= through)
        });
        if later { return true; }
        let current = self.home.placement.epoch(shard);
        match self.home.grants.range((shard, Version(0))..=(shard, through)).next_back() {
            None => true,
            Some((_, record)) => record.state != GrantState::Pending || Some(record.epoch) != current,
        }
    }

    fn all_complete(&self, through: Version) -> bool {
        self.home.alive && (0..self.config.shards).all(|id| self.complete(ShardId(id), through))
    }

    // ---- shards ----

    fn take(&mut self, who: Who) -> Shard {
        let slot = match who {
            Who::Current(index) => &mut self.processes[index],
            Who::Zombie(index) => &mut self.zombies[index],
        };
        std::mem::replace(slot, Shard::placeholder())
    }

    fn put(&mut self, who: Who, shard: Shard) {
        match who {
            Who::Current(index) => self.processes[index] = shard,
            Who::Zombie(index) => self.zombies[index] = shard,
        }
    }

    fn process(&self, who: Who) -> &Shard {
        match who {
            Who::Current(index) => &self.processes[index],
            Who::Zombie(index) => &self.zombies[index],
        }
    }

    fn target(&self, shard: ShardId, epoch: u64) -> Option<Who> {
        let index = shard.0 as usize;
        if self.processes.get(index).is_some_and(|process| process.alive && process.epoch == epoch) {
            return Some(Who::Current(index));
        }
        self.zombies.iter().position(|process| process.alive && process.id == shard && process.epoch == epoch).map(Who::Zombie)
    }

    fn step_process(&mut self, who: Who) {
        let mut shard = self.take(who);
        if shard.alive && !shard.paused && !shard.fenced { self.run_shard(&mut shard); }
        self.put(who, shard);
    }

    /// Applies global records the shard had not seen. A span handed to it is its own from the record's version, once
    /// every stream is complete through that version.
    fn learn(&mut self, shard: &mut Shard, places: &[(Version, Span, Owner)], seen: usize) {
        for &(version, span, owner) in places {
            let unit = Unit::Span(span);
            let mine = shard.view.spans().iter().filter(|(held, _)| overlaps(Unit::Span(*held), unit)).all(|(_, held_by)| held_by.shard == shard.id);
            shard.view.assign(span, owner);
            if owner.shard == shard.id && !mine {
                if self.config.bugs.adopt_early {
                    // The defect takes the unit over the moment it learns of the move, from whatever the log holds.
                    let history = laws::serial(&self.log, Some(version)).unwrap_or_default();
                    shard.state.adopt(&history, |place| unit.holds(place));
                } else {
                    shard.pending.push((unit, version));
                }
            }
        }
        shard.seen = shard.seen.max(seen);
    }

    /// Home forwards the global records to an idle shard (§4, stage-1 tailing).
    fn refresh(&mut self, shard: &mut Shard) {
        if !self.home.alive { return; }
        let places = self.places_after(shard.seen);
        let seen = self.log.len();
        self.learn(shard, &places, seen);
    }

    /// Takes over every pending unit whose `Place` every stream is complete through: its state is the history's
    /// through that version, filtered to the unit (V8).
    fn adopt(&mut self, shard: &mut Shard) {
        if shard.pending.is_empty() { return; }
        let mut waiting = Vec::new();
        for (unit, through) in std::mem::take(&mut shard.pending) {
            if self.config.bugs.adopt_early || self.all_complete(through) {
                let history = laws::serial(&self.log, Some(through)).unwrap_or_default();
                shard.state.adopt(&history, |place| unit.holds(place));
            } else {
                waiting.push((unit, through));
            }
        }
        shard.pending = waiting;
    }

    fn run_shard(&mut self, shard: &mut Shard) {
        self.adopt(shard);
        if let Some(inflight) = &shard.inflight {
            if self.now >= inflight.sent_at + INFLIGHT_TIMEOUT {
                let (first, last) = (inflight.first, inflight.last);
                match self.resolve(shard.id, first, last) {
                    Some(true) => self.commit(shard),
                    Some(false) => self.abandon(shard, false),
                    None => {}
                }
            }
            return;
        }
        if shard.queue.is_empty() {
            if self.config.bugs.prefetch_grants && shard.prefetched.is_none() {
                if let Ok(grant) = self.grant(shard.id, shard.epoch, 1, shard.seen, PREFETCH_AHEAD) { shard.prefetched = Some(grant); }
            } else {
                self.refresh(shard);
            }
            return;
        }
        let mut batch = Vec::new();
        while batch.len() < self.config.batch.max(1) {
            let Some(txn) = shard.queue.pop_front() else { break };
            if let Some(receipt) = shard.state.receipts.get(&txn.id).cloned() {
                self.acknowledge(txn.id, receipt.version, receipt.results);
                continue;
            }
            batch.push(txn);
            if shard.prefetched.is_some() { break; }
        }
        if batch.is_empty() { return; }
        let grant = match shard.prefetched.take() {
            Some(grant) => Ok(grant),
            None => self.grant(shard.id, shard.epoch, batch.len() as u64, shard.seen, 0),
        };
        let grant = match grant {
            Ok(grant) => grant,
            Err(Refusal::Unavailable) => {
                for txn in batch.into_iter().rev() { shard.queue.push_front(txn); }
                return;
            }
            Err(Refusal::Stale) => {
                shard.fenced = true;
                return;
            }
        };
        self.learn(shard, &grant.places, grant.seen);
        let mut overlay = Overlay::over(&shard.state.rows);
        let (mut frames, mut receipts, mut txns, mut deferred, mut moved) = (Vec::new(), Vec::new(), Vec::new(), Vec::new(), Vec::new());
        for (index, txn) in batch.into_iter().enumerate() {
            let version = Version(grant.first.0 + index as u64);
            if shard.view.owner(txn.anchor).shard != shard.id {
                // `Moved`: the version is a hole, and the client follows the placement.
                moved.push(txn.id);
                continue;
            }
            if shard.pending.iter().any(|(unit, _)| unit.holds(txn.anchor)) {
                deferred.push(txn);
                continue;
            }
            let results = execute(&txn, &mut overlay);
            receipts.push((txn.id, Receipt { anchor: txn.anchor, version, results }));
            frames.push(Frame { version, time: grant.times[index], txn: txn.clone() });
            txns.push(txn);
        }
        let writes = overlay.writes;
        for id in moved { self.clients[id.0 as usize].retry_at = self.now; }
        for txn in deferred.into_iter().rev() { shard.queue.push_front(txn); }
        let last = Version(grant.first.0 + grant.times.len() as u64 - 1);
        if frames.is_empty() {
            self.close(shard.id, grant.first);
            return;
        }
        shard.inflight = Some(Inflight { first: grant.first, last, writes, receipts, txns, sent_at: self.now });
        if shard.id == ShardId::HOME {
            // Home's own shard appends in-process, as today's writer does.
            if let Some(outcome) = self.append(shard.id, shard.epoch, grant.home_epoch, grant.first, frames) {
                self.reply(shard, grant.first, outcome);
            }
        } else {
            self.messages.push(Message::Frames {
                shard: shard.id, epoch: shard.epoch, home_epoch: grant.home_epoch, first: grant.first, frames,
            });
        }
    }

    fn reply(&mut self, shard: &mut Shard, first: Version, outcome: Outcome) {
        if shard.inflight.as_ref().is_none_or(|inflight| inflight.first != first) { return; }
        match outcome {
            Outcome::Landed => self.commit(shard),
            Outcome::Refused { fenced } => self.abandon(shard, fenced),
        }
    }

    /// Home acknowledged the batch: apply its writes, keep its receipts, answer its clients.
    fn commit(&mut self, shard: &mut Shard) {
        let Some(inflight) = shard.inflight.take() else { return };
        for (key, value) in inflight.writes {
            shard.state.rows.set(key, value);
        }
        for (id, receipt) in inflight.receipts {
            self.acknowledge(id, receipt.version, receipt.results.clone());
            shard.state.receipts.insert(id, receipt);
        }
    }

    /// The batch will never land: re-admit its work; a fenced shard stops.
    fn abandon(&mut self, shard: &mut Shard, fenced: bool) {
        if let Some(inflight) = shard.inflight.take() {
            for txn in inflight.txns.into_iter().rev() { shard.queue.push_front(txn); }
        }
        if fenced { shard.fenced = true; }
    }

    fn acknowledge(&mut self, txn: TxnId, version: Version, results: Vec<Option<i64>>) {
        self.history.acks.push(Ack { txn, version, results, step: self.step });
        self.clients[txn.0 as usize].acked = true;
    }

    // ---- clients ----

    /// Sends `txn` to the owner the edge's placement names.
    fn route(&mut self, id: TxnId) {
        if self.home.alive { self.edge = self.home.placement.clone(); }
        let txn = self.workload[id.0 as usize].clone();
        let shard = self.edge.owner(txn.anchor).shard;
        let process = &mut self.processes[shard.0 as usize];
        if !process.holds(&txn) { process.queue.push_back(txn); }
        self.clients[id.0 as usize].retry_at = self.now + CLIENT_TIMEOUT;
    }

    fn submit(&mut self) {
        let Some(txn) = self.workload.get(self.submitted) else { return };
        let id = txn.id;
        self.submitted += 1;
        self.history.submitted.insert(id, self.step);
        self.route(id);
    }

    // ---- time, detection, faults ----

    fn tick(&mut self) {
        self.now += 1;
        let now = self.now;
        for process in self.processes.iter_mut().chain(self.zombies.iter_mut()) {
            if process.alive && !process.paused { process.last_heard = now; }
        }
        self.detect();
        for index in 0..self.submitted {
            let client = self.clients[index];
            if !client.acked && self.now >= client.retry_at { self.route(TxnId(index as u64)); }
        }
    }

    fn detect(&mut self) {
        if !self.home.alive {
            if self.now >= self.home.died_at + DETECT { self.new_home(); }
            return;
        }
        for id in 1..self.config.shards {
            let process = &self.processes[id as usize];
            let silent = (!process.alive || process.paused) && self.now >= process.last_heard + DETECT;
            if process.fenced || silent { self.fence(ShardId(id)); }
        }
    }

    /// §9 "A shard writer dies", stage 1: a unilateral `Place` bumps the shard's epoch on every place it owns, and a
    /// fresh process takes them over once every stream is complete through the fence.
    fn fence(&mut self, shard: ShardId) {
        let Some(epoch) = self.home.placement.epoch(shard).and_then(|epoch| epoch.checked_add(1)) else { return };
        let spans: Vec<Span> = self.home.placement.spans().iter().filter(|(_, owner)| owner.shard == shard).map(|(span, _)| *span).collect();
        if spans.is_empty() { return; }
        let mut through = self.home.last;
        for span in spans {
            through = self.append_control(Body::Place { spans: vec![span], owner: Owner { shard, epoch } });
        }
        self.history.faults.push(format!("step {}: shard {} fenced to epoch {epoch}", self.step, shard.0));
        let pending = self.home.placement.units_of(shard).into_iter().map(|unit| (unit, through)).collect();
        let fresh = Shard::new(shard, epoch, self.home.placement.clone(), self.log.len(), pending, self.now);
        let old = std::mem::replace(&mut self.processes[shard.0 as usize], fresh);
        if old.alive { self.zombies.push(old); }
    }

    /// §9 "Home dies", stage 1: the new home bumps the home epoch and resumes above the log's maximum `(v, t)`.
    fn new_home(&mut self) {
        let epoch = self.home.epoch + 1;
        let mut placement = Placement::single(epoch);
        let (mut last, mut time) = (Version(0), 0);
        for record in &self.log {
            if let Ok(at) = record.version() { last = last.max(at); }
            match &record.body {
                Body::Place { spans, owner } => {
                    for span in spans { placement.assign(*span, *owner); }
                }
                Body::Tx { time: at, .. } => time = time.max(*at),
                _ => {}
            }
        }
        placement.set_home_epoch(epoch);
        self.home = Home { alive: true, died_at: 0, epoch, last, time, placement, grants: BTreeMap::new() };
        let through = self.append_control(Body::Seal { home_epoch: epoch });
        self.history.faults.push(format!("step {}: home failed over to epoch {epoch}", self.step));
        let pending = self.home.placement.units_of(ShardId::HOME).into_iter().map(|unit| (unit, through)).collect();
        let fresh = Shard::new(ShardId::HOME, epoch, self.home.placement.clone(), self.log.len(), pending, self.now);
        let old = std::mem::replace(&mut self.processes[0], fresh);
        if old.alive { self.zombies.push(old); }
    }

    fn fail_home(&mut self) {
        if !self.home.alive { return; }
        self.home.alive = false;
        self.home.died_at = self.now;
        self.processes[0].alive = false;
        self.failovers += 1;
        self.history.faults.push(format!("step {}: home died", self.step));
    }

    fn kill(&mut self, shard: u32) {
        if shard == 0 || shard >= self.config.shards { return; }
        let process = &mut self.processes[shard as usize];
        if !process.alive { return; }
        process.alive = false;
        self.kills += 1;
        self.history.faults.push(format!("step {}: shard {shard} died", self.step));
    }

    fn pause(&mut self, shard: u32) {
        if shard == 0 || shard >= self.config.shards { return; }
        let process = &mut self.processes[shard as usize];
        if !process.alive || process.paused { return; }
        process.paused = true;
        self.history.faults.push(format!("step {}: shard {shard} paused", self.step));
    }

    fn resume(&mut self, shard: u32) {
        for process in self.processes.iter_mut().chain(self.zombies.iter_mut()) {
            if process.id == ShardId(shard) { process.paused = false; }
        }
    }

    /// §9 split: home hands the upper part of one of `shard`'s spans to `to` with a `Place` at its next version. A span
    /// holding places the workload writes is cut at one of them, so the part handed over holds live rows: a cut at a
    /// random prefix almost never moves one of a few hot places, and a handover of no row tests nothing.
    fn split(&mut self, shard: u32, to: u32, cut: u32) {
        let shards = self.config.shards;
        if shards < 2 || !self.home.alive { return; }
        // A shard whose batch is on its way to home gives first: a handover racing frames in flight is the one the
        // completeness wait (L-Serial) exists for, and a split drawn at a random step almost never meets one.
        let racing: Vec<ShardId> = self.messages.iter().filter_map(|message| match message {
            Message::Frames { shard, epoch, .. } if self.processes[shard.0 as usize].epoch == *epoch => Some(*shard),
            _ => None,
        }).collect();
        let from = if racing.is_empty() { ShardId(shard % shards) } else { racing[shard as usize % racing.len()] };
        let mut to = ShardId(to % shards);
        if to == from { to = ShardId((to.0 + 1) % shards); }
        let prefixes = |txns: &mut dyn Iterator<Item = &Txn>| -> Vec<u32> {
            txns.filter_map(|txn| match txn.anchor {
                rtdb_value::id::Place::At(prefix) => Some(u32::from_be_bytes(prefix)),
                rtdb_value::id::Place::Home => None,
            }).collect()
        };
        // The places the giver is writing now come first: a handover racing a batch in flight is the one the
        // completeness wait (L-Serial) exists for.
        let giver = &self.processes[from.0 as usize];
        let in_flight = prefixes(&mut giver.inflight.iter().flat_map(|inflight| &inflight.txns));
        let written = prefixes(&mut self.workload.iter());
        let owned: Vec<Span> = self.home.placement.spans().iter().filter(|(_, owner)| owner.shard == from).map(|(span, _)| *span).collect();
        let live = [in_flight, written].into_iter().find_map(|places| owned.iter().find_map(|span| {
            let mut inside: Vec<u32> = places.iter().copied().filter(|&at| at > span.start && span.contains(at)).collect();
            inside.sort_unstable();
            inside.dedup();
            (!inside.is_empty()).then(|| (*span, inside[cut as usize % inside.len()]))
        }));
        let (span, at) = match live {
            Some(live) => live,
            None => {
                let Some(&span) = owned.first() else { return };
                let top = span.end.map_or(u64::from(u32::MAX) + 1, u64::from);
                let width = top - u64::from(span.start);
                if width < 2 { return; }
                (span, span.start + 1 + (u64::from(cut) % (width - 1)) as u32)
            }
        };
        let Some((_, high)) = span.split(at) else { return };
        let Some(epoch) = self.home.placement.epoch(to) else { return };
        let version = self.append_control(Body::Place { spans: vec![high], owner: Owner { shard: to, epoch } });
        self.splits += 1;
        self.history.faults.push(format!("step {}: split {high:?} from shard {} to shard {} at version {}", self.step, from.0, to.0, version.0));
    }

    fn drop_message(&mut self, draw: u32, frames: bool) {
        let candidates: Vec<usize> = (0..self.messages.len())
            .filter(|&index| matches!(self.messages[index], Message::Frames { .. }) == frames).collect();
        if candidates.is_empty() { return; }
        let index = candidates[draw as usize % candidates.len()];
        self.messages.remove(index);
        self.history.faults.push(format!("step {}: dropped {}", self.step, if frames { "frames" } else { "an acknowledgement" }));
    }

    fn deliver(&mut self, draw: u32) -> bool {
        let deliverable: Vec<usize> = (0..self.messages.len()).filter(|&index| match &self.messages[index] {
            Message::Frames { .. } => true,
            Message::Reply { shard, epoch, .. } => self.target(*shard, *epoch).is_none_or(|who| !self.process(who).paused),
        }).collect();
        if deliverable.is_empty() { return false; }
        let index = deliverable[draw as usize % deliverable.len()];
        match self.messages.remove(index) {
            Message::Frames { shard, epoch, home_epoch, first, frames } => {
                if let Some(outcome) = self.append(shard, epoch, home_epoch, first, frames) {
                    self.messages.push(Message::Reply { shard, epoch, first, outcome });
                }
            }
            Message::Reply { shard, epoch, first, outcome } => {
                if let Some(who) = self.target(shard, epoch) {
                    let mut process = self.take(who);
                    if !process.fenced { self.reply(&mut process, first, outcome); }
                    self.put(who, process);
                }
            }
        }
        true
    }

    /// A fresh read over every shard (§4): at the highest head, once every shard is complete through it.
    fn read(&mut self) {
        if !self.home.alive { return; }
        let Some(head) = self.log.iter().filter(|record| matches!(record.body, Body::Tx { .. }))
            .filter_map(|record| record.version().ok()).max() else { return };
        if !self.config.bugs.skip_completeness && !self.all_complete(head) { return; }
        let state = laws::serial(&self.log, Some(head)).unwrap_or_default();
        self.history.reads.push(Read { version: head, state, step: self.step });
    }

    // ---- scheduling ----

    fn choose(&mut self) -> Action {
        let faults = self.config.faults;
        let shards = self.config.shards;
        let frames = self.messages.iter().filter(|message| matches!(message, Message::Frames { .. })).count();
        let replies = self.messages.len() - frames;
        let paused: Vec<u32> = self.processes.iter().chain(&self.zombies).filter(|process| process.paused).map(|process| process.id.0).collect();
        let weights = [
            if self.submitted < self.workload.len() { 30 } else { 0 },
            30,
            if self.messages.is_empty() { 0 } else { 25 },
            10,
            3,
            if frames > 0 { faults.drop_frames } else { 0 },
            if replies > 0 { faults.drop_acks } else { 0 },
            if shards > 1 { faults.pause } else { 0 },
            if paused.is_empty() { 0 } else { 6 },
            if shards > 1 && self.kills < MAX_KILLS { faults.kill } else { 0 },
            if self.failovers < MAX_FAILOVERS { faults.home_failover } else { 0 },
            // A split is likelier while a batch is on its way to home, the race a handover must wait out (L-Serial).
            if shards > 1 && self.splits < self.config.splits { if frames > 0 { 12 } else { 2 } } else { 0 },
        ];
        let pick = self.rng.weighted(&weights).unwrap_or(3);
        let draw = self.rng.next_u64() as u32;
        match pick {
            0 => Action::Submit,
            1 => {
                let index = self.rng.index(self.processes.len() + self.zombies.len());
                if index < self.processes.len() { Action::Step(index as u32) } else { Action::StepZombie((index - self.processes.len()) as u32) }
            }
            2 => Action::Deliver(draw),
            3 => Action::Tick,
            4 => Action::Read,
            5 => Action::DropFrame(draw),
            6 => Action::DropAck(draw),
            7 => Action::Pause(1 + draw % (shards - 1)),
            8 => Action::Resume(paused[draw as usize % paused.len()]),
            9 => Action::Kill(1 + draw % (shards - 1)),
            10 => Action::HomeFailover,
            _ => Action::Split { shard: draw % shards, to: self.rng.next_u64() as u32, cut: self.rng.next_u64() as u32 },
        }
    }

    fn apply(&mut self, action: Action) {
        self.step += 1;
        match action {
            Action::Submit => self.submit(),
            Action::Step(index) => {
                if (index as usize) < self.processes.len() { self.step_process(Who::Current(index as usize)); }
            }
            Action::StepZombie(index) => {
                if (index as usize) < self.zombies.len() { self.step_process(Who::Zombie(index as usize)); }
            }
            Action::Deliver(draw) => { self.deliver(draw); }
            Action::Tick => self.tick(),
            Action::Read => self.read(),
            Action::DropFrame(draw) => self.drop_message(draw, true),
            Action::DropAck(draw) => self.drop_message(draw, false),
            Action::Pause(shard) => self.pause(shard),
            Action::Resume(shard) => self.resume(shard),
            Action::Kill(shard) => self.kill(shard),
            Action::HomeFailover => self.fail_home(),
            Action::Split { shard, to, cut } => self.split(shard, to, cut),
        }
    }

    /// Every transaction answered, every shard idle and caught up on the global records, nothing in flight.
    fn quiet(&self) -> bool {
        self.home.alive
            && self.messages.is_empty()
            && self.clients.iter().all(|client| client.acked)
            && self.processes.iter().filter(|process| process.alive && !process.fenced).all(|process| {
                process.inflight.is_none() && process.queue.is_empty() && process.pending.is_empty() && process.seen == self.log.len()
            })
    }

    /// Heals the run (every submission made, every pause lifted, no new fault) and drives it until it is quiet.
    fn settle(&mut self) -> Option<String> {
        while self.submitted < self.workload.len() {
            self.step += 1;
            self.submit();
        }
        for process in self.processes.iter_mut().chain(self.zombies.iter_mut()) {
            process.paused = false;
        }
        for _ in 0..SETTLE_ROUNDS {
            if self.quiet() { return None; }
            self.step += 1;
            self.tick();
            for index in 0..self.processes.len() {
                self.step += 1;
                self.step_process(Who::Current(index));
            }
            for index in 0..self.zombies.len() {
                self.step += 1;
                self.step_process(Who::Zombie(index));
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

    fn finish(mut self, plan: Vec<Action>) -> Run {
        let stalled = self.settle();
        self.history.applied = self.processes.iter().filter(|process| process.alive && !process.fenced).map(|process| {
            let units = process.view.units_of(process.id).into_iter()
                .filter(|unit| !process.pending.iter().any(|(pending, _)| overlaps(*pending, *unit))).collect();
            Applied { shard: process.id, epoch: process.epoch, units, state: process.state.clone(), rows_only: false }
        }).collect();
        self.history.log = std::mem::take(&mut self.log);
        Run { history: self.history, plan, stalled }
    }
}
