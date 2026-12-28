//! One typed database with its log, its clock and its budget.
use std::{fmt, io, path::{Path, PathBuf}};

use {rtdb_frame_evidence::{decision_log::{Claim, CreateLog, DecisionLog, DeclaredLoss, Refusal as LogRefusal, Settled, Tip}}, rtdb_history::history_pin::RaisedFloor};
use rtdb_typed_model::{purge::ErasureState, query::Query, submit::{Evidence, Refusal, Submit}};
use rtdb_query::sections::read::{ReadRefusal, WorkClock};
use rtdb_journal::AnswerGuard;
use rtdb_typed_memory::{
    durable::{
        DEFAULT_IMAGE_LIMIT, LocalDatabase, MAX_IMAGE_LIMIT, SubmissionFailure, SweepFailure, Swept,
        WitnessedSubmission,
    },
    memory::{MemoryDatabase, MemoryRead, ReadOptions},
};
use {rtdb_storage_encoding::{coord::{TimedCut, Version}, hash::Digest}, rtdb_value::{error::Anomaly, timestamp::Timestamp}, rtdb_domain::scope::{DecisionScope, ScopeFilter}};
use sha2::{Digest as _, Sha256};
use zeroize::Zeroizing;

use rtdb_local_log::{
    AlreadyOpen, Client, ClockReading, InstallationId, NodePorts, log::{self, Opened}, own_installation, site::{self, Site},
};

use crate::replica;

mod database_w33_step;
mod database_w40_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod database_w47_step;
use database_w33_step::Opening;
use database_w40_step::{Failed, Settlement};
use database_w47_step::Progress;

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
    pub effects: NodePorts,
}

impl EmbeddedConfig {
    /// Apply a host allocation limit without exceeding the engine's maximum image size.
    pub fn with_budget(mut self, bytes: usize) -> Self {
        self.image_limit = database_w47_step::image_limit(bytes, MAX_IMAGE_LIMIT);
        self
    }

    pub fn new(id: [u8; 16], key: [u8; 32]) -> Self {
        Self {
            id, key: Zeroizing::new(key), installation: None, image_limit: DEFAULT_IMAGE_LIMIT, when_absent: WhenAbsent::default(),
            effects: NodePorts::host(),
        }
    }

    /// The configuration of the one database that `key` opens. Its public identity follows from the key, so the host has
    /// nothing else to keep. A key is never used for a second database.
    pub fn of_key(key: [u8; 32]) -> Self {
        let named: [u8; 32] = Sha256::new().chain_update(NAMED_BY_KEY).chain_update(key).finalize().into();
        let mut id = [0; 16];
        id.iter_mut().zip(named).for_each(|(to, from)| *to = from);
        Self::new(id, key)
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

/// Why a submission could not deliver a live reply. Keep the retry identity
/// even when this particular attempt did not publish anything.
#[derive(Debug)]
pub(crate) enum SubmitError {
    /// The submission names the table that only [`Standalone::install_page`] writes.
    Reserved,
    /// The checkpoint image would grow above its limit, or the decision is larger than one append. Nothing was decided, and
    /// the database goes on. A submission that only removes is still admitted.
    TooLarge,
    /// The decision log definitively refused the append.
    Refused(LogRefusal),
    /// Nobody knows whether the decision is durable. The database was opened again in place to find out, and that failed too.
    /// Submit the same request once more: each call opens it again first. [`Standalone::settle`] asks about the claim.
    Unknown(Box<Claim>),
    /// The database ended by declared loss. Coverage alone cannot settle this submission.
    DeclaredLoss(DeclaredLoss),
    /// A fresh barrier, if present, succeeded. A retry or a stationary
    /// answer may have needed no new barrier. No logical reply is released.
    Withheld {
        held: Option<Tip>,
        delivery: io::Error,
        /// A separate failure of the physical work after a decided erase.
        interrupted: Option<io::Error>,
    },
    /// Includes errors before admission. This alone cannot settle a retry.
    Storage(io::Error),
}

impl From<SubmissionFailure> for SubmitError {
    fn from(error: SubmissionFailure) -> Self {
        match error {
            SubmissionFailure::TooLarge => Self::TooLarge,
            SubmissionFailure::Refused(reason) => Self::Refused(reason),
            SubmissionFailure::Unknown(claim) => Self::Unknown(claim),
            SubmissionFailure::DeclaredLoss(loss) => Self::DeclaredLoss(loss),
            SubmissionFailure::Withheld { held, delivery } => Self::Withheld { held, delivery, interrupted: None },
            SubmissionFailure::Storage(error) => Self::Storage(error),
        }
    }
}

impl fmt::Display for SubmitError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Reserved => formatter.write_str("the submission names a reserved table"),
            Self::TooLarge => formatter.write_str("the database has no room for the submission"),
            Self::Refused(reason) => fmt::Display::fmt(reason, formatter),
            Self::Unknown(_) => formatter.write_str("the outcome of the submission is unknown"),
            Self::DeclaredLoss(loss) => fmt::Display::fmt(loss, formatter),
            Self::Withheld { held: Some(tip), delivery, .. } => write!(formatter, "decision {} held, delivery failed: {delivery}", tip.sequence),
            Self::Withheld { held: None, delivery, .. } => write!(formatter, "reply withheld without a new decision: {delivery}"),
            Self::Storage(error) => fmt::Display::fmt(error, formatter),
        }
    }
}

/// What a failure says of the decision that was asked for.
fn failed(error: &SubmitError) -> Failed {
    match error {
        SubmitError::Unknown(_) => Failed::Unknown,
        SubmitError::Storage(_) => Failed::Storage,
        SubmitError::Withheld { .. } | SubmitError::DeclaredLoss(_) => Failed::Settled,
        SubmitError::Reserved | SubmitError::TooLarge | SubmitError::Refused(_) => Failed::Undecided,
    }
}

impl std::error::Error for SubmitError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Storage(error) | Self::Withheld { delivery: error, .. } => Some(error),
            Self::Refused(reason) => Some(reason),
            Self::DeclaredLoss(loss) => Some(loss),
            Self::Reserved | Self::TooLarge | Self::Unknown(_) => None,
        }
    }
}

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

/// Standalone, registered and linked writers report the same physical erase obligation.
pub(crate) fn erase_work(status: Result<ErasureState, Anomaly>) -> Result<bool, Anomaly> {
    database_w47_step::erase_pending(status.map(|state| match state {
        ErasureState::Pending { .. } => Progress::Pending,
        ErasureState::Purged { .. } => Progress::Purged,
        ErasureState::Unproven { .. } => Progress::Unproven,
    }))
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
    effects: NodePorts,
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
    local: LocalDatabase,
    client: Client,
}

/// Everything that a second opening of the same database needs.
struct Recipe {
    place: Place,
    id: [u8; 16],
    key: Zeroizing<[u8; 32]>,
    installation: InstallationId,
    image_limit: usize,
    effects: NodePorts,
}

enum Place {
    Directory(PathBuf),
    #[cfg(feature = "sim")]
    Simulated(crate::Simulation),
}

impl Place {
    fn present(&self) -> io::Result<bool> {
        match self {
            Self::Directory(path) => site::present(path),
            #[cfg(feature = "sim")]
            Self::Simulated(simulation) => simulation.present(),
        }
    }

    fn create(&self) -> io::Result<Site> {
        match self {
            Self::Directory(path) => site::create(path),
            #[cfg(feature = "sim")]
            Self::Simulated(simulation) => simulation.create(),
        }
    }

    fn open(&self) -> io::Result<Site> {
        match self {
            Self::Directory(path) => site::open(path),
            #[cfg(feature = "sim")]
            Self::Simulated(simulation) => simulation.open(),
        }
    }
}

impl Recipe {
    /// Folds the log again, which fixes the outcome of an uncertain append, and goes on with an erasure that was interrupted.
    fn open(&self) -> io::Result<Running> {
        let log = log::open(self.place.open()?, self.id, &self.key, self.installation.clone(), self.effects.clone())?;
        let client = log.client().clone();
        let local = LocalDatabase::from_log(log, self.id, *self.key, || client.stopwatch().map(|clock| clock.now()))?;
        self.limited(local, client)
    }

    fn create(&self) -> io::Result<Running> {
        let mut client = None;
        let creating = Creating {
            site: self.place.create()?, installation: self.installation.clone(), effects: self.effects.clone(), client: &mut client,
        };
        let local = LocalDatabase::create(creating, self.id, *self.key)?;
        self.limited(local, client.ok_or_else(|| io::Error::other("the new log has no client"))?)
    }

    fn limited(&self, mut local: LocalDatabase, client: Client) -> io::Result<Running> {
        local.limit_image(self.image_limit)?;
        Ok(Running { local, client })
    }
}

impl Standalone {
    fn running(&self) -> io::Result<&Running> {
        self.running.as_ref().ok_or_else(|| io::Error::other("the database could not be opened again after an uncertain write"))
    }

    /// The engine, opened again in place if an uncertain write or an interrupted checkpoint stopped it. The old one ends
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
        Self::open_local(dir, EmbeddedConfig::of_key(key))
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

    fn open_at(place: Place, config: EmbeddedConfig) -> Result<Self, OpenError> {
        let EmbeddedConfig { id, key, installation, image_limit, when_absent, effects } = config;
        if !database_w33_step::image_admitted(image_limit, MAX_IMAGE_LIMIT) {
            return Err(OpenError::ImageLimit { asked: image_limit });
        }
        let installation = installation.map_or_else(|| own_installation(&id), Ok)?;
        let recipe = Recipe { place, id, key, installation, image_limit, effects };
        let running = match database_w33_step::opening(recipe.place.present()?, when_absent == WhenAbsent::Create) {
            Opening::Open => recipe.open()?,
            Opening::Create => recipe.create()?,
            Opening::Absent => return Err(OpenError::Absent),
        };
        Ok(Self { recipe, running: Some(running) })
    }

    /// Whether a thread of this process may do the upkeep. A simulated database does nothing that its host did not ask for.
    pub(crate) fn keeps_itself_up(&self) -> bool {
        match self.recipe.place {
            Place::Directory(_) => true,
            #[cfg(feature = "sim")]
            Place::Simulated(_) => false,
        }
    }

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
    pub fn snapshot(&self) -> io::Result<MemoryDatabase> { self.running()?.local.snapshot() }

    /// Reads at `at`, or at the newest cut. An answer that is recorded is durable before it is returned.
    pub async fn read(
        &mut self, queries: &[Query], at: Option<u64>, scope: &ScopeFilter, budget: usize, options: ReadOptions,
        clock: Option<WorkClock<'_>>,
    ) -> io::Result<Result<MemoryRead, ReadRefusal>> {
        let Running { local, client } = self.resumed()?;
        let now = client.clock()?.now;
        local.read_with_options(queries, at, scope, budget, options, now, clock).await
    }

    /// Decides one request, and returns once the decision is durable. The same request again, also after another opening, has
    /// the same outcome.
    ///
    /// After an erase this also waits until the log signed that the erased bytes are gone, unless a pin of the history
    /// keeps them.
    pub fn submit(&mut self, request: &Submit, principal: Digest, visibility: &DecisionScope) -> Result<Decided, SubmitError> {
        if replica::is_named(request) { return Err(SubmitError::Reserved); }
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
        self.compact().map_err(SubmitError::Storage)?;
        let Running { local, client } = self.resumed().map_err(SubmitError::Storage)?;
        let now = client.clock().map_err(SubmitError::Storage)?.now;
        let WitnessedSubmission { outcome, held } = local.submit_witnessed(request, principal, visibility, now)?;
        let interrupted = match &outcome {
            Ok(Evidence::Applied { head, erasures, .. }) => self.owes(erasures).and_then(|pending| {
                if pending { self.erase_through(head.cut.through) } else { Ok(()) }
            }).err(),
            _ => None,
        };
        // The erasure is still owed if its physical part stopped the engine, and the answer needs an engine that runs.
        if let Err(delivery) = self.resume() { return Err(SubmitError::Withheld { held, delivery, interrupted }); }
        // Erase maintenance may have replaced the writer since submission.
        let _delivery = match self.guard_cut() {
            Ok(guard) => guard,
            Err(delivery) => return Err(SubmitError::Withheld { held, delivery, interrupted }),
        };
        Ok(Decided {
            outcome,
            #[cfg(test)]
            interrupted,
        })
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

    /// Runs a checkpoint that is due, unless an answer is still being delivered.
    fn compact(&mut self) -> io::Result<()> {
        if !self.resumed()?.local.checkpoint_due()? { return Ok(()); }
        let done = self.checkpoint();
        let busy = done.as_ref().err().map(|error| error.kind() == io::ErrorKind::ResourceBusy);
        if database_w33_step::stops_the_call(busy) { done } else { Ok(()) }
    }

    /// Writes the database as one image, makes it the root of the log and erases what it covers: the keys, then the records.
    /// Returns once the keeper signed that they are gone, and dates their removal by the time that the log signs after that. A
    /// failure stops the engine, and the next call opens it again and goes on. Only a time that nobody could read leaves the handle open, and
    /// the erase pending until a later checkpoint dates it.
    ///
    /// A [`Claim`] on a decision that the image covers cannot be settled any more. The retry identity still answers.
    pub fn checkpoint(&mut self) -> io::Result<()> {
        let Running { local, client } = self.resumed()?;
        local.try_checkpoint(|| client.stopwatch().map(|clock| clock.now()))
    }

    /// Whether the next submission runs a checkpoint first. A host can run it earlier, while nobody waits.
    pub fn checkpoint_due(&self) -> io::Result<bool> { self.running()?.local.checkpoint_due() }

    /// Whether local maintenance still owes work. An embedded store cannot attest destruction.
    pub fn is_erase_pending(&self, id: &[u8; 16]) -> io::Result<Result<bool, Anomaly>> {
        Ok(erase_work(self.running()?.local.erase_status(id)?))
    }

    /// Random bytes of the host.
    pub(crate) fn draw<const N: usize>(&self) -> io::Result<[u8; N]> {
        let mut drawn = [0; N];
        self.recipe.effects.entropy.fill_bytes(&mut drawn).map_err(|error| io::Error::other(format!("{error:?}")))?;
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
        &mut self, work: impl FnOnce(&mut LocalDatabase, Timestamp) -> io::Result<T>,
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

    /// The newest signed frame that shows that a version was committed, with its place. `rtdb_frame_evidence::certificate::single_log`
    /// checks it without its body.
    #[cfg(test)]
    pub fn evidence(&self) -> io::Result<(Tip, rtdb_frame_evidence::certificate::SealedFrame)> { self.running()?.local.witness() }

    #[cfg(all(test, feature = "sim"))]
    fn unsettled(&self) -> Option<Claim> { self.running.as_ref()?.local.unsettled() }

    /// What became of a decision whose outcome was unknown to an earlier opening.
    pub fn settle(&self, claim: &Claim) -> io::Result<Settled> { self.running()?.local.settle(claim) }

    pub fn clock(&self) -> io::Result<ClockReading> {
        let reading = self.running()?.client.clock()?;
        let _delivery = self.guard_cut()?;
        Ok(reading)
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
