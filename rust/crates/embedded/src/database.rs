//! One typed database with its log, its clock and its budget.
use std::{fmt, io, path::{Path, PathBuf}};

use {crate::{decision_log::{Claim, CreateLog, DecisionLog, Settled, Tip}}, rtdb_history::history_pin::RaisedFloor};
use rtdb_submit::submit::{Evidence, Refusal, Submit};
use rtdb_query::sections::read::{ReadRefusal, WorkClock};
use crate::journal::contract::AnswerGuard;
use crate::{
    engine::{Engine, MAX_IMAGE_LIMIT, Page, ReadOptions, ReadQueries},
    local::{DEFAULT_IMAGE_LIMIT, Local, SweepFailure, Swept, WitnessedSubmission},
};
use {rtdb_storage_encoding::{coord::{TimedCut, Version}, hash::Digest}, rtdb_value::{error::Anomaly, timestamp::Timestamp}, rtdb_domain::scope::{DecisionScope, ScopeFilter}};
use sha2::{Digest as _, Sha256};
use zeroize::Zeroizing;

use rtdb_local_log::{Client, ClockReading, InstallationId, own_installation};
use crate::{log::{self, Opened}, site::{self, AlreadyOpen, Site}};

use crate::{local::SubmitError, replica};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod database_w33_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod database_w40_step;
mod database_w47_step;
use database_w33_step::Opening;
use database_w40_step::{Settlement, failed};
pub(crate) use database_w47_step::erase_pending;

/// Separates the name that a key gives its database from every other hash of the key.
const NAMED_BY_KEY: &[u8] = b"rtdb/embedded/database-id/v1";

/// What an opening does where there is no database.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum WhenAbsent {
    #[default]
    Create,
    /// For a host that knows that the database was there.
    Refuse,
}

#[derive(Clone)]
pub struct EmbeddedConfig {
    pub id: [u8; 16],
    /// Opens everything that the database keeps. The host stores it elsewhere. A database without its key is lost.
    /// Each copy of the configuration clears its own copy of the key.
    pub key: Zeroizing<[u8; 32]>,
    /// The product's name for this installation. A database opens under the name that it was created with. `None` takes one
    /// from the identity of the database.
    pub installation: Option<InstallationId>,
    /// The largest checkpoint image that a decision may lead to, bounded by the engine maximum. An image is the whole database.
    pub image_limit: usize,
    pub when_absent: WhenAbsent,
    /// The host's clocks and randomness.
    pub effects: rtdb_effects::Effects,
}

impl EmbeddedConfig {
    /// Apply a host allocation limit without exceeding the engine's maximum image size.
    pub fn with_budget(mut self, bytes: usize) -> Self {
        self.image_limit = database_w47_step::image_limit(bytes, MAX_IMAGE_LIMIT);
        self
    }

    pub fn new(id: [u8; 16], key: [u8; 32], effects: rtdb_effects::Effects) -> Self {
        Self {
            id, key: Zeroizing::new(key), installation: None, image_limit: DEFAULT_IMAGE_LIMIT, when_absent: WhenAbsent::default(),
            effects,
        }
    }

    /// The configuration of the one database that `key` opens. Its public identity follows from the key, so the host has
    /// nothing else to keep. A key is never used for a second database.
    pub fn of_key(key: [u8; 32], effects: rtdb_effects::Effects) -> Self {
        let named: [u8; 32] = Sha256::new().chain_update(NAMED_BY_KEY).chain_update(key).finalize().into();
        let mut id = [0; 16];
        id.iter_mut().zip(named).for_each(|(to, from)| *to = from);
        Self::new(id, key, effects)
    }
}

#[derive(Debug)]
pub enum OpenError {
    /// Another process or another handle has the database.
    AlreadyOpen,
    /// There is no database, and the host asked for none to be created.
    Absent,
    /// The host asked for a larger image than [`MAX_IMAGE_LIMIT`].
    ImageLimit { asked: usize },
    Storage(io::Error),
}

impl From<io::Error> for OpenError {
    fn from(error: io::Error) -> Self {
        let marker = error.get_ref().map(|inner| inner.is::<AlreadyOpen>());
        if database_w33_step::is_in_use(marker) { return Self::AlreadyOpen; }
        Self::Storage(error)
    }
}

impl fmt::Display for OpenError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::AlreadyOpen => fmt::Display::fmt(&AlreadyOpen, formatter),
            Self::Absent => formatter.write_str("there is no such database"),
            Self::ImageLimit { asked } => write!(formatter, "an image limit of {asked} bytes is above {MAX_IMAGE_LIMIT}"),
            Self::Storage(error) => fmt::Display::fmt(error, formatter),
        }
    }
}

impl std::error::Error for OpenError {}

/// A durable outcome.
#[derive(Debug)]
pub(crate) struct Decided {
    pub outcome: Result<Evidence, Refusal>,
    /// Why the physical part of an erase has not ended. The erase is decided and hides its rows, [`Standalone::is_erase_pending`]
    /// says that it is pending, and the next submission, checkpoint or opening goes on with it.
    #[cfg(test)]
    pub interrupted: Option<io::Error>,
}

impl Decided {
    /// Whether the submission changed the database, now or when it was first decided.
    #[cfg(test)]
    pub fn applied(&self) -> bool { matches!(self.outcome, Ok(Evidence::Applied { .. })) }
}

/// Work that ends the life of data because its time is over.
#[derive(Debug)]
pub enum Lifetime<T> {
    Done(T),
    /// The host's clock jumped by more than 24 hours. Until [`crate::EmbeddedDatabase::confirm_clock`] nothing is removed on its word.
    HeldBack(ClockReading),
}

/// Gives a passive writer the log of `site`, and keeps the client of that log.
struct Creating<'a> {
    site: Site,
    installation: InstallationId,
    effects: rtdb_effects::Effects,
    client: &'a mut Option<Client>,
}

impl CreateLog for Creating<'_> {
    fn create(self, id: [u8; 16], key: [u8; 32], tip: Tip, image: &[u8]) -> io::Result<Box<dyn DecisionLog>> {
        let Opened { log, client } = log::create(self.site, id, &key, self.installation, self.effects, tip, image)?;
        *self.client = Some(client);
        Ok(Box::new(log))
    }
}

/// One database that this process owns. Every call ends on the caller's thread, also inside a runtime.
///
/// The default [`Standalone`] mode goes by the time that its log signs. That time never goes back. If the host's clock jumps by more than 24
/// hours, decisions go on from the last time, and what would remove data because its time is over is held back
/// ([`Lifetime`]). A database that was closed for longer than that looks the same, so its host confirms the clock once.
/// An erase that somebody asked for never waits for the clock.
pub(crate) struct Standalone {
    recipe: Recipe,
    /// `None` after the last opening in place failed. The next call that may write tries again.
    running: Option<Running>,
}

/// Before the client, so that the log ends first.
struct Running {
    local: Local,
    client: ClockPort,
}

enum ClockPort {
    Log(Client),
    #[cfg(feature = "sim")]
    Volatile(rtdb_effects::Effects),
}

impl ClockPort {
    fn clock(&self) -> io::Result<ClockReading> {
        match self {
            Self::Log(client) => client.clock(),
            #[cfg(feature = "sim")]
            Self::Volatile(effects) => Ok(ClockReading {
                now: Timestamp(effects.wall().now().as_micros()),
                withheld: None,
            }),
        }
    }

    fn confirm_clock(&self, about: Timestamp) -> io::Result<bool> {
        match self {
            Self::Log(client) => client.confirm_clock(about),
            #[cfg(feature = "sim")]
            Self::Volatile(_) => Ok(true),
        }
    }
}

/// Everything that a second opening of the same database needs.
struct Recipe {
    place: Place,
    id: [u8; 16],
    key: Zeroizing<[u8; 32]>,
    installation: InstallationId,
    image_limit: usize,
    effects: rtdb_effects::Effects,
}

enum Place {
    Directory(PathBuf),
    #[cfg(feature = "sim")]
    Simulated(crate::Simulation),
    #[cfg(feature = "sim")]
    Volatile,
}

impl Place {
    fn present(&self) -> io::Result<bool> {
        match self {
            Self::Directory(path) => site::present(path),
            #[cfg(feature = "sim")]
            Self::Simulated(simulation) => simulation.present(),
            #[cfg(feature = "sim")]
            Self::Volatile => Ok(false),
        }
    }

    fn create(&self) -> io::Result<Site> {
        match self {
            Self::Directory(path) => site::create(path),
            #[cfg(feature = "sim")]
            Self::Simulated(simulation) => simulation.create(),
            #[cfg(feature = "sim")]
            Self::Volatile => Err(io::Error::new(io::ErrorKind::Unsupported, "volatile database has no site")),
        }
    }

    fn open(&self) -> io::Result<Site> {
        match self {
            Self::Directory(path) => site::open(path),
            #[cfg(feature = "sim")]
            Self::Simulated(simulation) => simulation.open(),
            #[cfg(feature = "sim")]
            Self::Volatile => Err(io::Error::new(io::ErrorKind::Unsupported, "volatile database has no site")),
        }
    }
}

impl Recipe {
    /// Folds the log again, which fixes the outcome of an uncertain append, and goes on with an erasure that was interrupted.
    fn open(&self) -> io::Result<Running> {
        let log = log::open(self.place.open()?, self.id, &self.key, self.installation.clone(), self.effects.clone())?;
        let client = ClockPort::Log(log.client().clone());
        let local = Local::from_log(log, self.id, *self.key, self.image_limit, &self.effects)?;
        Ok(Running { local, client })
    }

    fn create(&self) -> io::Result<Running> {
        let mut client = None;
        let creating = Creating {
            site: self.place.create()?, installation: self.installation.clone(), effects: self.effects.clone(), client: &mut client,
        };
        let local = Local::create(creating, self.id, *self.key, self.image_limit, &self.effects)?;
        let client = client.ok_or_else(|| io::Error::other("the new log has no client"))?;
        Ok(Running { local, client: ClockPort::Log(client) })
    }
}

impl Standalone {
    fn running(&self) -> io::Result<&Running> {
        self.running.as_ref().ok_or_else(|| io::Error::other("the database could not be opened again after an uncertain write"))
    }

    /// The engine, opened again in place if a failed barrier or an interrupted checkpoint stopped it. The old one ends
    /// first, as it holds the lock of the site. A stopped engine answers nothing, so no answer is lost with it.
    fn resumed(&mut self) -> io::Result<&mut Running> {
        if database_w33_step::reopens(self.running.as_ref().map(|running| running.local.stopped())) {
            self.running = None;
            self.running = Some(self.recipe.open()?);
        }
        self.running.as_mut().ok_or_else(|| io::Error::other("the database has no engine"))
    }
}

impl Standalone {
    /// Opens the database that `key` names in `dir`, or creates it there. The parent has to exist.
    ///
    /// The host has nothing to repair, now or later. An opening recovers what a crash left. A write whose outcome is uncertain
    /// is settled by opening the log again in place, and is then answered. A checkpoint that is due runs before the next
    /// write, or bound while nobody waits.
    #[cfg(test)]
    pub fn open(dir: impl AsRef<Path>, key: [u8; 32]) -> Result<Self, OpenError> {
        Self::open_local(dir, EmbeddedConfig::of_key(key, rtdb_effects::system::effects()))
    }

    /// The same for a host that names the database itself, or brings its own clocks and limits.
    pub fn open_local(dir: impl AsRef<Path>, config: EmbeddedConfig) -> Result<Self, OpenError> {
        Self::open_at(Place::Directory(dir.as_ref().to_owned()), config)
    }

    /// The same database over Logkeeper's simulated disk.
    #[cfg(feature = "sim")]
    pub fn open_memory(simulation: &crate::Simulation, config: EmbeddedConfig) -> Result<Self, OpenError> {
        Self::open_at(Place::Simulated(simulation.clone()), config)
    }

    /// An in-memory database over a zero-thread, zero-crypto volatile decision log.
    /// Supports O(1) CoW branching via [`Self::fork_volatile`].
    #[cfg(feature = "sim")]
    pub fn open_volatile(config: EmbeddedConfig) -> Result<Self, OpenError> {
        let EmbeddedConfig { id, key, installation, image_limit, when_absent, effects } = config;
        if !database_w33_step::image_admitted(image_limit, MAX_IMAGE_LIMIT) {
            return Err(OpenError::ImageLimit { asked: image_limit });
        }
        if let Opening::Absent = database_w33_step::opening(false, when_absent == WhenAbsent::Create) {
            return Err(OpenError::Absent);
        }
        let installation = installation.map_or_else(|| own_installation(&id), Ok)?;
        let local = Local::create_volatile(id, *key, image_limit, &effects)?;
        let client = ClockPort::Volatile(effects.clone());
        let recipe = Recipe { place: Place::Volatile, id, key, installation, image_limit, effects };
        Ok(Self { recipe, running: Some(Running { local, client }) })
    }

    /// Branch the current state in O(1) onto a fresh volatile decision log.
    #[cfg(feature = "sim")]
    pub fn fork_volatile(&self, effects: rtdb_effects::Effects) -> io::Result<Self> {
        let local = self.running()?.local.fork_volatile(&effects)?;
        let client = ClockPort::Volatile(effects.clone());
        let recipe = Recipe {
            place: Place::Volatile,
            id: self.recipe.id,
            key: self.recipe.key.clone(),
            installation: self.recipe.installation.clone(),
            image_limit: self.recipe.image_limit,
            effects,
        };
        Ok(Self { recipe, running: Some(Running { local, client }) })
    }

    fn open_at(place: Place, config: EmbeddedConfig) -> Result<Self, OpenError> {
        let EmbeddedConfig { id, key, installation, image_limit, when_absent, effects } = config;
        if !database_w33_step::image_admitted(image_limit, MAX_IMAGE_LIMIT) {
            return Err(OpenError::ImageLimit { asked: image_limit });
        }
        let installation = installation.map_or_else(|| own_installation(&id), Ok)?;
        let recipe = Recipe { place, id, key, installation, image_limit, effects };
        let running = Self::start_recipe(&recipe, when_absent)?;
        Ok(Self { recipe, running: Some(running) })
    }

    fn start_recipe(recipe: &Recipe, when_absent: WhenAbsent) -> Result<Running, OpenError> {
        Ok(match database_w33_step::opening(recipe.place.present()?, when_absent == WhenAbsent::Create) {
            Opening::Open => recipe.open()?,
            Opening::Create => recipe.create()?,
            Opening::Absent => return Err(OpenError::Absent),
        })
    }

    /// Whether a thread of this process may do the upkeep. A simulated database does nothing that its host did not ask for.
    pub(crate) fn keeps_itself_up(&self) -> bool {
        match self.recipe.place {
            Place::Directory(_) => true,
            #[cfg(feature = "sim")]
            Place::Simulated(_) | Place::Volatile => false,
        }
    }

    pub(crate) fn image_limit(&self) -> usize { self.recipe.image_limit }

    /// Opens the database again in place if it stopped, and runs a checkpoint that is due.
    pub(crate) fn keep_up(&mut self) -> io::Result<()> {
        self.resume()?;
        if self.checkpoint_due()? { self.checkpoint() } else { Ok(()) }
    }

    pub(crate) fn resume(&mut self) -> io::Result<()> { self.resumed().map(drop) }

    /// The newest cut. Asks the head register first whether this handle still has the log, like every other answer.
    pub fn cut(&self) -> io::Result<TimedCut> { self.running()?.local.current_cut() }

    /// The newest cut, for an answer that is still to be delivered. No other opening gets the database while the guard lives,
    /// and no checkpoint runs.
    pub fn guard_cut(&self) -> io::Result<(TimedCut, Option<AnswerGuard>)> { self.running()?.local.guard_cut() }

    /// A detached copy with every read of the typed engine. It shares what it can with the database.
    pub fn snapshot(&self) -> io::Result<Engine> { self.running()?.local.snapshot() }

    /// Synchronous inline fast path for [`Self::read`], avoiding outer async state machines.
    pub fn read_inline(
        &mut self, queries: &(impl ReadQueries + ?Sized), at: Option<u64>, scope: &ScopeFilter, budget: usize, options: ReadOptions,
        clock: Option<WorkClock<'_>>,
    ) -> std::result::Result<io::Result<Result<Page, ReadRefusal>>, crate::Suspended> {
        let Running { local, client } = match self.resumed() {
            Ok(running) => running,
            Err(error) => return Ok(Err(error)),
        };
        let now = if matches!(options.witness, rtdb_query::sections::read::AnswerWitness::Inline) {
            match client.clock() {
                Ok(reading) => reading.now,
                Err(error) => return Ok(Err(error)),
            }
        } else {
            Timestamp(0)
        };
        local.read_with_options_inline(queries, at, scope, budget, options, now, clock)
    }

    /// Reads at `at`, or at the newest cut. An answer that is recorded is durable before it is returned.
    pub async fn read(
        &mut self, queries: &(impl ReadQueries + ?Sized), at: Option<u64>, scope: &ScopeFilter, budget: usize, options: ReadOptions,
        clock: Option<WorkClock<'_>>,
    ) -> io::Result<Result<Page, ReadRefusal>> {
        let Running { local, client } = self.resumed()?;
        // `now` is only consumed when sealing inline witnesses (`Engine::seal_answers`).
        // Skipping `client.clock()` for `Unasked` and `Recorded` reads avoids an
        // unnecessary cross-runtime hop and Logkeeper Ed25519 witness round per read.
        let now = if matches!(options.witness, rtdb_query::sections::read::AnswerWitness::Inline) {
            client.clock()?.now
        } else {
            Timestamp(0)
        };
        local.read_with_options(queries, at, scope, budget, options, now, clock).await
    }

    /// Decides one request, and returns once the decision is durable. The same request again, also after another opening, has
    /// the same outcome.
    ///
    /// After an erase this also waits until the log signed that the erased bytes are gone, unless a pin of the history
    /// keeps them.
    pub fn submit(&mut self, request: &Submit, principal: Digest, visibility: &DecisionScope) -> Result<Decided, SubmitError> {
        replica::admit_rows(request)?;
        self.decide(request, principal, visibility)
    }

    /// A request whose outcome is uncertain is asked once more after an opening in place. Its retry identity gives it the first
    /// outcome if that was durable, and decides it now if the log excluded the append.
    pub(crate) fn decide(
        &mut self, request: &Submit, principal: Digest, visibility: &DecisionScope,
    ) -> Result<Decided, SubmitError> {
        let first = match self.attempt(request, principal, visibility) {
            Err(error) if database_w40_step::asks_again(failed(&error), self.stopped()) => error,
            ended => return ended,
        };
        if self.resume().is_err() { return Err(first); }
        let excluded = self.excludes(&first)?;
        self.attempt(request, principal, visibility)
            .map_err(|error| if database_w40_step::replaces_first(failed(&error), excluded) { error } else { first })
    }

    /// Whether the log excluded the append of an uncertain submission, or the declared loss that ended the database.
    fn excludes(&self, first: &SubmitError) -> Result<bool, SubmitError> {
        let SubmitError::Unknown(claim) = first else { return Ok(false) };
        let settled = self.settle(claim).map(|answer| match answer {
            Settled::Held(_) => Settlement::Held,
            Settled::Refused(_) => Settlement::Refused,
            Settled::Unknown(_) => Settlement::Unknown,
            Settled::DeclaredLoss(loss) => Settlement::DeclaredLoss(loss),
        });
        database_w40_step::excludes_append(settled).map_err(SubmitError::DeclaredLoss)
    }

    fn stopped(&self) -> bool { database_w33_step::reopens(self.running.as_ref().map(|running| running.local.stopped())) }

    fn attempt(&mut self, request: &Submit, principal: Digest, visibility: &DecisionScope) -> Result<Decided, SubmitError> {
        if let Err(error) = self.compact() { return Err(self.uncompacted(error)); }
        let Running { local, client } = self.resumed().map_err(SubmitError::Storage)?;
        let now = client.clock().map_err(SubmitError::Storage)?.now;
        #[cfg(feature = "sim")]
        let now = Self::simulation_time(client, local, request, now);
        let submission = local.submit_witnessed(request, principal, visibility, now)?;
        let maintenance = self.finish_erase(&submission.outcome);
        self.deliver(submission, crate::turn_step::delivery(maintenance))
    }

    fn deliver(&mut self, submission: WitnessedSubmission, work: crate::turn_step::Delivery<io::Error>) -> Result<Decided, SubmitError> {
        use crate::turn_step::Delivery;
        let WitnessedSubmission { outcome, held } = submission;
        let interrupted = match work {
            Delivery::Current => None,
            Delivery::Recheck(interrupted) => {
                // Physical erasure can replace the writer even when it finishes successfully.
                if let Err(delivery) = self.resume().and_then(|()| self.guard_cut()) {
                    return Err(SubmitError::Withheld { held, delivery, interrupted });
                }
                interrupted
            }
        };
        #[cfg(not(test))]
        drop(interrupted);
        Ok(Decided {
            outcome,
            #[cfg(test)]
            interrupted,
        })
    }

    #[cfg(feature = "sim")]
    fn simulation_time(client: &ClockPort, local: &Local, request: &Submit, now: Timestamp) -> Timestamp {
        if matches!(client, ClockPort::Volatile(_)) && request.erases() {
            Self::erase_time(local, now)
        } else {
            now
        }
    }

    #[cfg(feature = "sim")]
    fn erase_time(local: &Local, now: Timestamp) -> Timestamp {
        match local.current_cut() {
            Ok(cut) => Timestamp(crate::turn_step::after_cut(now.0, cut.system_time.0)),
            Err(_) => now,
        }
    }

    fn finish_erase(&mut self, outcome: &Result<Evidence, Refusal>) -> io::Result<bool> {
        let Ok(Evidence::Applied { head, erasures, .. }) = outcome else { return Ok(false) };
        if !self.owes(erasures)? { return Ok(false); }
        self.erase_through(head.cut.through)?;
        Ok(true)
    }

    fn owes(&self, erasures: &[[u8; 16]]) -> io::Result<bool> {
        for id in erasures {
            let pending = self.is_erase_pending(id)?;
            if database_w33_step::still_owed(pending) { return Ok(true); }
        }
        Ok(false)
    }

    /// The history up to the erase has what it erased, so that goes first.
    fn erase_through(&mut self, erase: Version) -> io::Result<()> {
        self.resumed()?.local.reclaim(erase)?.map_err(io::Error::other)?;
        if self.checkpoint_due()? { self.checkpoint() } else { Ok(()) }
    }

    /// What a submission says whose log could not be compacted first. Nothing of it was appended. Where the engine still runs,
    /// another opening would change nothing, so the submission is rejected with the reason.
    fn uncompacted(&self, error: io::Error) -> SubmitError {
        if self.stopped() { return SubmitError::Storage(error); }
        match error.downcast::<Anomaly>() {
            Ok(anomaly) => SubmitError::Rejected(anomaly),
            Err(error) => SubmitError::Storage(error),
        }
    }

    /// Runs a checkpoint that is due, unless an answer is still being delivered.
    fn compact(&mut self) -> io::Result<()> {
        if !self.resumed()?.local.checkpoint_due_local()? { return Ok(()); }
        let done = self.checkpoint();
        let busy = done.as_ref().err().map(|error| error.kind() == io::ErrorKind::ResourceBusy);
        if database_w33_step::stops_the_call(busy) { done } else { Ok(()) }
    }

    /// Writes the database as one image, makes it the root of the log and erases what it covers: the keys, then the records.
    /// The new image becomes visible only after the keeper confirms replacement of the covered prefix.
    /// On a failed log checkpoint the next call reopens the log.
    ///
    /// A [`Claim`] on a decision that the image covers cannot be settled any more. The retry identity still answers.
    pub fn checkpoint(&mut self) -> io::Result<()> {
        let local = &mut self.resumed()?.local;
        // This host gives up the history below an erase, so that no root names the rows that it took.
        if let Some(floor) = local.owed_floor()? { local.reclaim(floor)?.map_err(io::Error::other)?; }
        local.checkpoint()
    }

    /// Whether the next submission runs a checkpoint first. A host can run it earlier, while nobody waits.
    pub fn checkpoint_due(&self) -> io::Result<bool> { self.running()?.local.checkpoint_due() }

    /// Whether local maintenance still owes work. An embedded store cannot attest destruction.
    pub fn is_erase_pending(&self, id: &[u8; 16]) -> io::Result<Result<bool, Anomaly>> {
        Ok(self.snapshot()?.erase_pending(id))
    }

    /// Random bytes of the host.
    pub(crate) fn draw<const N: usize>(&self) -> io::Result<[u8; N]> {
        let mut drawn = [0; N];
        self.recipe.effects.entropy().fill_bytes(&mut drawn).map_err(|error| io::Error::other(format!("{error:?}")))?;
        Ok(drawn)
    }

    /// Removes one page of rows whose time is over. Call again while the next expiry is due.
    pub fn sweep(&mut self) -> io::Result<Lifetime<Result<Swept, SweepFailure>>> {
        self.compact()?;
        let nonce = self.draw()?;
        self.at_end_of_life(|local, now| local.sweep_expired(now, nonce))
    }

    pub(crate) fn pin_feed(
        &mut self, request: rtdb_history::history_pin::FeedPinRequest, principal: &[u8],
    ) -> io::Result<Result<TimedCut, Anomaly>> {
        let Running { local, client } = self.resumed()?;
        local.pin_feed(request, principal, Default::default(), client.clock()?.now)
    }

    pub(crate) fn release_feed_pin(&mut self, id: u64, principal: &[u8]) -> io::Result<Result<(), Anomaly>> {
        let Running { local, client } = self.resumed()?;
        local.release_feed_pin(id, principal, client.clock()?.now)
    }

    /// Gives up the history below `floor`, as far as no pin keeps it. The caller names the version, so the clock has no say.
    pub fn raise_floor(&mut self, floor: Version) -> io::Result<Result<RaisedFloor<TimedCut>, Anomaly>> {
        self.compact()?;
        self.resumed()?.local.reclaim(floor)
    }

    fn at_end_of_life<T>(
        &mut self, work: impl FnOnce(&mut Local, Timestamp) -> io::Result<T>,
    ) -> io::Result<Lifetime<T>> {
        let Running { local, client } = self.resumed()?;
        let reading = client.clock()?;
        if !database_w33_step::ends_lives(reading.withheld.is_some()) {
            let _delivery = local.guard_cut()?;
            return Ok(Lifetime::HeldBack(reading));
        }
        work(local, reading.now).map(Lifetime::Done)
    }

    /// The last decision that the log holds.
    #[cfg(test)]
    pub fn tip(&self) -> io::Result<Tip> { self.running()?.local.tip() }

    /// The verified append that established the current version.
    #[cfg(test)]
    pub fn evidence(&self) -> io::Result<(Tip, rtdb_log::VerifiedAppend)> { self.running()?.local.witness() }

    #[cfg(all(test, feature = "sim"))]
    fn unsettled(&self) -> Option<Claim> { self.running.as_ref()?.local.unsettled() }

    /// What became of a decision whose outcome was unknown to an earlier opening.
    pub fn settle(&self, claim: &Claim) -> io::Result<Settled> { self.running()?.local.settle(claim) }

    pub fn clock(&self) -> io::Result<ClockReading> {
        let running = self.running()?;
        if let Some(reading) = running.local.guarded_clock()? {
            return Ok(reading);
        }
        let reading = running.client.clock()?;
        let _delivery = self.guard_cut()?;
        Ok(reading)
    }

    /// Reads the keeper-witnessed clock and current head cut in a single guarded
    /// keeper round while holding the database lock so no commit can interleave.
    pub fn clock_and_cut(&self) -> io::Result<(ClockReading, TimedCut)> {
        let running = self.running()?;
        if let Some((reading, cut)) = running.local.guarded_clock_and_cut()? {
            return Ok((reading, cut));
        }
        let reading = running.client.clock()?;
        let (cut, _delivery) = self.guard_cut()?;
        Ok((reading, cut))
    }

    /// Goes by the host's clock again if that is within ten minutes of `about`, and returns whether it does. `about` is from
    /// an administrator, or a time that the host checked in what an authority signed. It is never the host's own clock.
    pub fn confirm_clock(&self, about: Timestamp) -> io::Result<bool> {
        let _delivery = self.guard_cut()?;
        self.running()?.client.confirm_clock(about)
    }
}

#[cfg(test)]
#[path = "../tests/common/mod.rs"]
mod common;
#[cfg(test)]
mod test_data;
#[cfg(test)]
mod tests;
#[cfg(all(test, feature = "sim"))]
mod power_loss;
