//! The simulated machine: one disk, one clock, one link and at most one running database.
use std::{fmt, io, sync::Arc, time::Duration};

use logkeeper_effects::Entropy;
use logkeeper_keeper::{SimDiskFaults, SimDiskStats};
use parking_lot::Mutex;
use rtdb_effects::deterministic::{DEFAULT_EPOCH, Seed, SeededEntropy};
use rtdb_embedded::{Bound, EmbeddedConfig, EmbeddedDatabase, Lifetime, LocalMemory, NodePorts, OpenError, Simulation, WhenAbsent};
use {rtdb_value::{coord::{DatabaseId, Version}, error::{Anomaly, Kind, UnavailableKind}, timestamp::Timestamp}, rtdb_domain::scope::ScopeFilter};
use tokio::sync::watch;

use crate::{
    clock::{SimClock, SimWall}, faults::{FaultProfile, PerMille}, handle::SimHandle,
    trace::{Call, CallEnd, DiskActivity, Effect, EffectKind, EffectTrace},
};

/// The streams that the seed is split into, so that a change to one draw leaves the others as they were.
const NODE: u64 = 1;
const LINK: u64 = 2;
const DISK: u64 = 3;
const BIRTH: u64 = 4;
const CALLER: u64 = 5;

/// The principal of [`SimDatabase::handle`].
const OWNER: [u8; 32] = [1; 32];

/// Everything that a run depends on, beside the calls that are made.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SimConfig {
    pub seed: u64,
    /// In force once the database was created. The creation itself meets no fault.
    pub faults: FaultProfile,
    /// What the wall clock reads at the beginning.
    pub epoch: Timestamp,
    /// The virtual time that passes with each call.
    pub call_time: Duration,
}

impl SimConfig {
    pub fn new(seed: u64) -> Self {
        Self {
            seed, faults: FaultProfile::calm(), epoch: Timestamp(DEFAULT_EPOCH.as_micros()), call_time: Duration::from_millis(1),
        }
    }
}

#[derive(Debug)]
pub enum SimError {
    /// The disk has no database, because its creation never became durable.
    Absent,
    /// The database is down. Restart it.
    Down,
    /// The wall clock was moved by more than the database believes, so it removes nothing on the word of that clock.
    ClockHeldBack,
    /// The database could not be opened, or could not do its work.
    Failed(io::Error),
}

impl fmt::Display for SimError {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Absent => out.write_str("the simulated disk has no database"),
            Self::Down => out.write_str("the simulated database is down"),
            Self::ClockHeldBack => out.write_str("the simulated database does not believe its wall clock"),
            Self::Failed(error) => write!(out, "the simulated database failed: {error}"),
        }
    }
}

impl std::error::Error for SimError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Failed(error) => Some(error),
            Self::Absent | Self::Down | Self::ClockHeldBack => None,
        }
    }
}

impl From<io::Error> for SimError {
    fn from(error: io::Error) -> Self { Self::Failed(error) }
}

impl From<OpenError> for SimError {
    fn from(error: OpenError) -> Self {
        match error {
            OpenError::Absent => Self::Absent,
            OpenError::Storage(error) => Self::Failed(error),
            error @ (OpenError::AlreadyOpen | OpenError::ImageLimit { .. }) => Self::Failed(io::Error::other(error)),
        }
    }
}

/// Why a caller has no answer.
pub(crate) enum Lost {
    /// Nothing was carried out.
    Unreachable,
    /// The caller cannot tell whether it was.
    Unanswered,
}

pub(crate) struct Machine {
    id: DatabaseId,
    config: EmbeddedConfig,
    call_time: Duration,
    clock: Arc<SimClock>,
    wall: Arc<SimWall>,
    simulation: Simulation,
    link: SeededEntropy,
    caller: SeededEntropy,
    state: Mutex<State>,
    /// Told after everything that a follower of changes can wait for: a call, a crash, a restart and a cut of the link.
    pub(crate) turned: watch::Sender<()>,
}

struct State {
    /// `None` while the database is down.
    running: Option<EmbeddedDatabase<Bound>>,
    faults: FaultProfile,
    cut: bool,
    trace: EffectTrace,
}

impl Machine {
    fn record(&self, state: &mut State, kind: EffectKind) { state.trace.push(Effect { at: self.clock.elapsed(), kind }); }

    fn activity(&self) -> DiskActivity {
        let SimDiskStats {
            reads, writes, syncs, dir_syncs, read_faults, write_faults, partial_write_faults, sync_faults, power_losses,
            misdirected_reads, misdirected_writes, ..
        } = self.simulation.memory().disk().stats();
        DiskActivity {
            reads, writes, syncs: syncs + dir_syncs,
            faults: read_faults + write_faults + partial_write_faults + sync_faults + misdirected_reads + misdirected_writes,
            power_losses,
        }
    }

    fn happens(&self, chance: PerMille) -> bool {
        // The stream of the seed never fails. A stream that did would inject nothing.
        chance > PerMille::NEVER && self.link.draw_u64().is_ok_and(|drawn| drawn % 1000 < u64::from(chance.get()))
    }

    fn below(&self, bound: Duration) -> Duration {
        let micros = u64::try_from(bound.as_micros()).unwrap_or(u64::MAX);
        Duration::from_micros(self.link.draw_u64().unwrap_or(0) % micros.saturating_add(1))
    }

    /// Runs `work` on the database and takes what it did to the disk and the clock into account.
    fn worked<T>(&self, state: &mut State, work: impl FnOnce(&EmbeddedDatabase<Bound>) -> T) -> Result<(T, Option<u64>, DiskActivity), Lost> {
        let session = state.running.as_ref().ok_or(Lost::Unreachable)?;
        let before = self.activity();
        let done = work(session);
        let disk = self.activity().since(before);
        self.clock.advance(self.simulation.memory().disk().take_io_delay());
        let version = session.turn(|database| database.cut()).ok().map(|cut| cut.basis.version().0);
        Ok((done, version, disk))
    }

    /// The machine stops with its disk.
    fn notice_power_loss(&self, state: &mut State) {
        if state.running.is_some() && self.simulation.memory().disk().lost_power() {
            state.running = None;
            self.record(state, EffectKind::LostPower);
        }
    }

    /// One call over the link. `work` never waits, and it is over when this returns.
    pub(crate) fn call<T>(&self, call: Call, work: impl FnOnce(&EmbeddedDatabase<Bound>) -> T) -> Result<T, Lost> {
        let mut state = self.state.lock();
        let state = &mut *state;
        self.clock.advance(self.call_time);
        let link = state.faults.link;
        if self.happens(link.delayed) { self.clock.advance(self.below(link.delay)); }
        let ended = |end| EffectKind::Called { call, end, version: None, disk: DiskActivity::default() };
        if state.cut || state.running.is_none() {
            self.record(state, ended(CallEnd::Unreachable));
            return Err(Lost::Unreachable);
        }
        let (lost_request, lost_answer) = (self.happens(link.lost_request), self.happens(link.lost_answer));
        // An archive is delivered at the caller's end, so an answer that is lost was never delivered.
        if lost_request || lost_answer && call == Call::Archive {
            self.record(state, ended(CallEnd::LostRequest));
            return Err(Lost::Unanswered);
        }
        let (done, version, disk) = self.worked(state, work)?;
        let end = if lost_answer { CallEnd::LostAnswer } else { CallEnd::Answered };
        self.record(state, EffectKind::Called { call, end, version, disk });
        self.notice_power_loss(state);
        self.turned.send_replace(());
        match end {
            CallEnd::Answered => Ok(done),
            CallEnd::Unreachable | CallEnd::LostRequest | CallEnd::LostAnswer => Err(Lost::Unanswered),
        }
    }

    /// A name for a request of the caller.
    pub(crate) fn draw(&self) -> Result<[u8; 16], Anomaly> {
        let mut drawn = [0; 16];
        self.caller.fill_bytes(&mut drawn)
            .map_err(|_| Anomaly::from_code(Kind::Unavailable(UnavailableKind::Unavailable).code(), "The seed has no more randomness"))?;
        Ok(drawn)
    }

    /// The caller waits.
    pub(crate) fn pass(&self, time: Duration) {
        let _state = self.state.lock();
        self.clock.advance(time);
    }

    /// Looks for something to follow. A look that finds nothing is no effect, as nobody says how often a follower looks.
    pub(crate) fn follow<T>(&self, look: impl FnOnce(&EmbeddedDatabase<Bound>) -> Option<T>) -> Result<Option<T>, Lost> {
        let mut state = self.state.lock();
        let state = &mut *state;
        let session = state.running.as_ref().filter(|_| !state.cut).ok_or(Lost::Unreachable)?;
        let Some(found) = look(session) else { return Ok(None) };
        self.record(state, EffectKind::Called {
            call: Call::Changes, end: CallEnd::Answered, version: None, disk: DiskActivity::default(),
        });
        Ok(Some(found))
    }

    fn open(&self, when_absent: WhenAbsent) -> Result<EmbeddedDatabase<Bound>, SimError> {
        let config = EmbeddedConfig { when_absent, ..self.config.clone() };
        let database = EmbeddedDatabase::open_memory(&self.simulation, config)?;
        Ok(database.bind(OWNER, ScopeFilter::Unrestricted)?)
    }

    fn set_disk(&self, faults: SimDiskFaults) { self.simulation.memory().disk().set_faults(faults); }

    pub(crate) fn id(&self) -> DatabaseId { self.id }
}

/// One simulated database. Its handles and its [`FaultController`] stay valid across crashes.
pub struct SimDatabase {
    machine: Arc<Machine>,
}

impl SimDatabase {
    /// Creates an empty database on an empty disk.
    pub fn open(config: SimConfig) -> Result<Self, SimError> {
        let seed = Seed(config.seed);
        let birth = SeededEntropy::new(seed.component(BIRTH));
        let (mut id, mut key) = ([0; 16], [0; 32]);
        birth.fill_bytes(&mut id).and_then(|()| birth.fill_bytes(&mut key)).map_err(io::Error::other)?;
        let clock = Arc::new(SimClock::new());
        let wall = Arc::new(SimWall::new(clock.clone(), config.epoch.0));
        let mut embedded = EmbeddedConfig::new(id, key);
        embedded.effects = NodePorts {
            monotonic: clock.clone(), entropy: Arc::new(SeededEntropy::new(seed.component(NODE))), wall: wall.clone(),
        };
        let idle = clock.clone();
        let simulation = Simulation::stepped(
            LocalMemory::new(seed.component(DISK).0, SimDiskFaults::calm()), Arc::new(move || idle.step()),
        );
        let machine = Machine {
            id: DatabaseId(id), config: embedded, call_time: config.call_time, clock, wall, simulation,
            link: SeededEntropy::new(seed.component(LINK)), caller: SeededEntropy::new(seed.component(CALLER)),
            state: Mutex::new(State { running: None, faults: config.faults, cut: false, trace: EffectTrace::default() }),
            turned: watch::Sender::new(()),
        };
        let session = machine.open(WhenAbsent::Create)?;
        machine.set_disk(config.faults.disk.on_disk());
        {
            let mut state = machine.state.lock();
            state.running = Some(session);
            machine.record(&mut state, EffectKind::Opened);
        }
        Ok(Self { machine: Arc::new(machine) })
    }

    /// The database under an authority over all of it.
    pub fn handle(&self) -> SimHandle { self.handle_as(OWNER, ScopeFilter::Unrestricted) }

    /// The database under another authority, which the caller has established.
    pub fn handle_as(&self, principal: [u8; 32], scope: ScopeFilter) -> SimHandle {
        SimHandle::new(self.machine.clone(), principal, scope)
    }

    pub fn faults(&self) -> FaultController { FaultController { machine: self.machine.clone() } }

    /// Everything that happened up to now.
    pub fn trace(&self) -> EffectTrace { self.machine.state.lock().trace.clone() }

    /// Whether the disk has `bytes` anywhere, also in space that a crash could bring back.
    pub fn disk_holds(&self, bytes: &[u8]) -> bool { self.machine.simulation.holds(bytes) }

    /// Does the work that a host does beside its calls: fires what is due, removes a page of expired rows and writes a
    /// checkpoint if one is due. Nothing does it by itself, however far the clock is moved.
    pub fn tend(&self) -> Result<(), SimError> {
        let machine = &*self.machine;
        let mut state = machine.state.lock();
        let state = &mut *state;
        let (done, version, disk) = machine.worked(state, |session| session.turn(tended)).map_err(|_| SimError::Down)?;
        machine.record(state, EffectKind::Tended { version, disk });
        machine.notice_power_loss(state);
        machine.turned.send_replace(());
        done
    }
}

fn tended(database: &mut EmbeddedDatabase) -> Result<(), SimError> {
    done(database.fire()?)?;
    done(database.sweep()?)?;
    if database.checkpoint_due()? { database.checkpoint()?; }
    Ok(())
}

fn done<T, E: fmt::Debug>(work: Lifetime<Result<T, E>>) -> Result<(), SimError> {
    match work {
        Lifetime::HeldBack(_) => Err(SimError::ClockHeldBack),
        Lifetime::Done(Ok(_)) => Ok(()),
        Lifetime::Done(Err(refused)) => Err(SimError::Failed(io::Error::other(format!("{refused:?}")))),
    }
}

/// Breaks what is under and around the database, and moves its clock. Clones control the same machine.
#[derive(Clone)]
pub struct FaultController {
    machine: Arc<Machine>,
}

impl FaultController {
    fn note(&self, kind: EffectKind) {
        let mut state = self.machine.state.lock();
        self.machine.record(&mut state, kind);
    }

    pub fn set_profile(&self, faults: FaultProfile) {
        let mut state = self.machine.state.lock();
        state.faults = faults;
        self.machine.set_disk(faults.disk.on_disk());
        self.machine.record(&mut state, EffectKind::ProfileSet);
    }

    /// Ends all chance. What already happened stays.
    pub fn calm(&self) { self.set_profile(FaultProfile::calm()); }

    /// No call arrives any more, and followers are told so.
    pub fn cut_link(&self) { self.link(true, EffectKind::LinkCut); }

    pub fn heal_link(&self) { self.link(false, EffectKind::LinkHealed); }

    fn link(&self, cut: bool, kind: EffectKind) {
        let mut state = self.machine.state.lock();
        state.cut = cut;
        self.machine.record(&mut state, kind);
        self.machine.turned.send_replace(());
    }

    /// The machine loses its power now. Of what was not synced, the profile in force decides what stays.
    pub fn crash(&self) {
        let machine = &*self.machine;
        let mut state = machine.state.lock();
        let profile = state.faults.disk.on_disk();
        // The database would tidy up when it is dropped, and nothing that it does after the crash may last.
        machine.set_disk(SimDiskFaults { enabled: true, power_loss_ppm: PerMille::ALWAYS.get(), ..profile });
        state.running = None;
        machine.set_disk(profile);
        machine.simulation.memory().disk().crash();
        machine.record(&mut state, EffectKind::Crashed);
        machine.turned.send_replace(());
    }

    /// Opens the database from its disk, after it stopped a running one. The disk has no faults for that long.
    ///
    /// A database that says that an outcome is unknown after a fault of the disk needs this too: it writes nothing more.
    pub fn restart(&self) -> Result<(), SimError> {
        let machine = &*self.machine;
        let mut state = machine.state.lock();
        state.running = None;
        let disk = machine.simulation.memory().disk();
        if disk.lost_power() { disk.crash(); }
        machine.set_disk(SimDiskFaults::calm());
        let opened = machine.open(WhenAbsent::Refuse);
        machine.set_disk(state.faults.disk.on_disk());
        state.running = Some(opened?);
        machine.record(&mut state, EffectKind::Restarted);
        machine.turned.send_replace(());
        Ok(())
    }

    pub fn is_running(&self) -> bool { self.machine.state.lock().running.is_some() }

    /// The virtual time since the simulation began.
    pub fn now(&self) -> Duration { self.machine.clock.elapsed() }

    /// Moves the monotonic and the wall clock together.
    pub fn advance(&self, by: Duration) {
        self.machine.clock.advance(by);
        self.note(EffectKind::ClockAdvanced(by));
    }

    /// Puts the wall clock ahead of the virtual time, or behind it.
    pub fn skew_wall(&self, micros: i64) {
        self.machine.wall.skew(micros);
        self.note(EffectKind::ClockSkewed { micros });
    }

    /// Every write that was not synced fails on the device, and no process hears of it.
    pub fn fail_writeback(&self) {
        self.machine.simulation.memory().disk().fail_writeback();
        self.note(EffectKind::WritebackFailed);
    }

    /// Bounds what the disk can hold. `None` lifts the bound.
    pub fn limit_disk(&self, bytes: Option<u64>) {
        self.machine.simulation.memory().disk().set_capacity(bytes);
        self.note(EffectKind::DiskLimited(bytes));
    }

    /// Flips a bit in the log. False if it has no frame to break. No sound database survives this: it has to refuse.
    pub fn corrupt_log(&self) -> bool {
        let broken = self.machine.simulation.memory().disk().corrupt_wal_frame();
        self.note(EffectKind::LogCorrupted);
        broken
    }

    pub fn disk_activity(&self) -> DiskActivity { self.machine.activity() }

    /// The head of the running database, past the link and every fault.
    pub fn head(&self) -> Option<Version> {
        let state = self.machine.state.lock();
        let cut = state.running.as_ref()?.turn(|database| database.cut()).ok()?;
        Some(cut.basis.version())
    }
}
