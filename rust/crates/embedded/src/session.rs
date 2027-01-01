//! One database of this process behind the interface of a hosted one.
use rtdb_value::error::public;
use std::{io, sync::Arc, time::Duration};

use async_trait::async_trait;
use parking_lot::Mutex;
use rtdb_client_api::{
    AnalyticalReader, Answered, ArrowPage, ArrowScan, Ask, ChangeEvent, ChangePage, Continuation, CutRecord, Database, Decision, Feed,
    Fetched, Follow, ReadAt, ReadPage, ReadRequest, Rebuild, Schema, SchemaError, SchemaStatus, SubmitError,
    VerifiedCut, Verify, require_log, schema::{self, Awaited, SchemaHost},
};
use rtdb_client_api::RaisedFloor;
use rtdb_changes::changes::{ChangeCursor, ChangeGroup, ChangeLimits, Changes, ExpiredFeed, FeedEnd, LastRestore, ReceiptedChange};
use rtdb_read::{
    filter::Keyset,
    query::{Answer, Query, SectionCursor},
    read::arrow_rows::answered_batch,
};
use rtdb_submit::submit::Submit;
use rtdb_query::sections::read::AnswerWitness;
use crate::engine::{Engine, Page, ReadOptions, ReadQueries, basis_ahead};
use crate::local::SubmitError as LocalSubmitError;
use crate::turn_step::{QuerySlice, query_at, query_slice, resumed_before};
use {rtdb_storage_encoding::{coord::{DatabaseId, TimedCut, Version}, hash::Digest}, rtdb_value::{error::{Anomaly, BusyKind, FaultKind, ForbiddenKind, IncorrectKind, Kind, UnavailableKind, UnsupportedKind}, timestamp::Timestamp}, rtdb_domain::{scope::ScopeFilter, table_versions::{ObservedVersions, VersionExpectation, VersionRefusal}}};
use tokio::sync::watch;

use crate::{EmbeddedConfig, Lifetime, OpenError, Standalone, inline::run_inline, upkeep::Upkeep};
use self::session_step::{Asked, CutCheck, Fault, PageEnd, ReadTurn, Start};

mod interests;
mod replication;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod session_step;
mod session_w40_step;

/// One database under one authority. All handles share the same writer and wake the same followers.
/// A call works on the caller's thread, inside a runtime too, and holds the database for that long. Only [`Database::changes`]
/// waits, and it holds nothing while it does.
///
/// A database in a directory also keeps itself up: a thread of its own opens it again in place after an uncertain write and
/// runs its checkpoints while nobody waits. It ends with the last handle. A simulated database does nothing by itself.
pub struct EmbeddedDatabase {
    shared: Arc<Shared>,
    principal: Digest,
    scope: ScopeFilter,
}

/// Validate every continuation before preparing any owned query.
enum LookupQueries<'a> {
    Plain(PlainAsks<'a>),
    After(&'a Query, SectionCursor),
    Resumed { asks: &'a [Ask], cursors: Vec<(usize, SectionCursor)> },
}

struct PlainAsks<'a>(&'a [Ask]);

impl ReadQueries for PlainAsks<'_> {
    fn queries(&self) -> impl ExactSizeIterator<Item = &Query> + Clone + Send + Sync {
        self.0.iter().map(|ask| &ask.query)
    }

    fn contiguous(&self) -> Option<&[Query]> {
        match query_slice(self.0.len()) {
            QuerySlice::Empty => Some(&[]),
            QuerySlice::Singleton => self.queries().next().map(std::slice::from_ref),
            QuerySlice::Scattered => None,
        }
    }
}

/// A volatile transaction fold with its own head over shared immutable pages.
/// Cloning branches again at the current cut. The caller supplies simulation time.
/// A decision here has no durability or settlement authority over the source database.
#[derive(Clone)]
pub struct EmbeddedFork {
    engine: Engine,
    context: session_step::ForkContext<ScopeFilter>,
}

impl EmbeddedFork {
    pub fn head(&self) -> TimedCut { self.engine.cut() }

    pub fn submit(&mut self, request: &Submit, now: Timestamp) -> Result<Decision, SubmitError> {
        require_log(self.engine.id(), request)?;
        let evidence = self.engine.decide(request, self.context.principal, &self.context.scope.clone().for_decision(), now)
            .map_err(SubmitError::NotApplied)?;
        Decision::of(Ok(evidence))
    }

    /// Read the head or a retained position without recording a witness in the source.
    pub async fn read(
        &self, queries: &[Query], at: Option<Version>,
    ) -> Result<(TimedCut, rtdb_query::sections::read::ReadResult), Anomaly> {
        let page = self.engine.read(queries, at.map(|version| version.0), &self.context.scope, self.context.budget, self.head().system_time, None)
            .await.map_err(|refusal| refusal.reason)?;
        Ok((page.cut, page.result))
    }
}

struct Shared {
    /// Before the database, so that the thread has let go of it when it closes.
    upkeep: Option<Upkeep>,
    id: DatabaseId,
    image_limit: usize,
    core: Arc<Core>,
}

/// What the upkeep shares with the handles.
struct Core {
    database: Mutex<Standalone>,
    /// Told after each turn that can have committed. A waiter looks at the database again, so the notice carries nothing.
    turned: watch::Sender<()>,
}

impl Core {
    fn keep_up(&self) -> io::Result<()> {
        let done = self.database.lock().keep_up();
        // Opening it again can have shown a commit that its caller was never told of.
        self.turned.send_replace(());
        done
    }
}

impl EmbeddedDatabase {
    /// One local owner, with unrestricted access and a stable identity across openings.
    pub fn open(dir: impl AsRef<std::path::Path>, key: [u8; 32], effects: rtdb_effects::Effects) -> Result<Self, OpenError> {
        Self::open_local(dir, EmbeddedConfig::of_key(key, effects), [0; 32], ScopeFilter::Database)
    }

    pub fn open_local(
        dir: impl AsRef<std::path::Path>, config: EmbeddedConfig, principal: Digest, scope: ScopeFilter,
    ) -> Result<Self, OpenError> {
        Self::bind(Standalone::open_local(dir, config)?, principal, scope)
    }

    #[cfg(feature = "sim")]
    pub fn open_memory(
        simulation: &crate::Simulation, config: EmbeddedConfig, principal: Digest, scope: ScopeFilter,
    ) -> Result<Self, OpenError> {
        Self::bind(Standalone::open_memory(simulation, config)?, principal, scope)
    }

    /// Open a volatile in-memory database without Logkeeper threads or frame signing.
    /// Exposes the full [`Database`] contract and supports O(1) CoW branching via [`Self::fork_volatile`].
    #[cfg(feature = "sim")]
    pub fn open_volatile(
        config: EmbeddedConfig, principal: Digest, scope: ScopeFilter,
    ) -> Result<Self, OpenError> {
        Self::bind(Standalone::open_volatile(config)?, principal, scope)
    }

    fn bind(database: Standalone, principal: Digest, scope: ScopeFilter) -> Result<Self, OpenError> {
        let id = database.cut()?.basis.database_id();
        let image_limit = database.image_limit();
        let alone = database.keeps_itself_up();
        let core = Arc::new(Core { database: Mutex::new(database), turned: watch::Sender::new(()) });
        let upkeep = if alone {
            let core = core.clone();
            let upkeep = Upkeep::start(move || core.keep_up())?;
            // The opening may have found a checkpoint that is due.
            upkeep.wake();
            Some(upkeep)
        } else {
            None
        };
        let shared = Shared { upkeep, id: DatabaseId(id), image_limit, core };
        Ok(Self { shared: Arc::new(shared), principal, scope })
    }

    /// Branch the current transaction state for in-memory simulation.
    /// The branch inherits the handle's authority and retained history. It has no journal,
    /// upkeep, or followers. A stopped writer must recover before it can supply a snapshot.
    pub fn fork_cow(&self) -> io::Result<EmbeddedFork> {
        let engine = self.shared.core.database.lock().snapshot()?;
        let context = session_step::fork_context(self.principal, self.scope.clone(), self.shared.image_limit);
        Ok(EmbeddedFork { engine, context })
    }

    /// Branch the current database in O(1) via CoW over shared immutable pages,
    /// returning a full [`EmbeddedDatabase`] backed by a volatile in-memory log.
    #[cfg(feature = "sim")]
    pub fn fork_volatile(&self, effects: rtdb_effects::Effects) -> io::Result<Self> {
        let forked = self.shared.core.database.lock().fork_volatile(effects)?;
        Self::bind(forked, self.principal, self.scope.clone())
            .map_err(|error| io::Error::other(error.to_string()))
    }

    /// The same database for another caller.
    pub fn with_authority(&self, principal: Digest, scope: ScopeFilter) -> Self {
        Self { shared: self.shared.clone(), principal, scope }
    }

    fn require_database_scope(&self) -> Result<(), Anomaly> {
        if self.scope != ScopeFilter::Database {
            return Err(Anomaly::from_code(Kind::Forbidden(ForbiddenKind::PermissionDenied).code(), "Database scope is required"));
        }
        Ok(())
    }

    /// Runs the host's own work on the database, such as a sweep or a checkpoint, and then wakes who follows it.
    pub(crate) fn turn<T>(&self, work: impl FnOnce(&mut Standalone) -> T) -> T {
        let done = work(&mut self.shared.core.database.lock());
        self.shared.core.turned.send_replace(());
        if let Some(upkeep) = &self.shared.upkeep { upkeep.wake(); }
        done
    }

    pub(crate) fn principal(&self) -> Digest { self.principal }

    pub(crate) fn scope(&self) -> &ScopeFilter { &self.scope }

    /// Looks at the database without waking who follows it.
    pub(crate) fn held<T>(&self, look: impl FnOnce(&Standalone) -> io::Result<T>) -> io::Result<T> {
        let mut database = self.shared.core.database.lock();
        database.resume()?;
        look(&database)
    }

    /// Look up a prior submission without closing an unused key. Used by the synchronous C API.
    pub fn lookup(&self, request: &Submit) -> Result<Option<Decision>, SubmitError> {
        require_log(self.id(), request)?;
        self.turn(|database| {
            database.resume().map_err(|error| SubmitError::Unknown(unsettled(error)))?;
            let snapshot = database.snapshot().map_err(|error| SubmitError::Unknown(unsettled(error)))?;
            if request.retry_key.expired(snapshot.storage_witness()) {
                return Decision::of(Err(rtdb_submit::submit::Refusal::KeyExpired)).map(Some);
            }
            if !crate::engine::inline(snapshot.occupied(self.principal, request)).map_err(SubmitError::Unknown)? {
                return Ok(None);
            }
            let visibility = self.scope.clone().for_decision();
            let decided = database.submit(request, self.principal, &visibility).map_err(undelivered)?;
            Decision::of(decided.outcome).map(Some)
        })
    }

    fn decide(&self, request: &Submit) -> Result<Decision, SubmitError> {
        require_log(self.shared.id, request)?;
        let visibility = self.scope.clone().for_decision();
        // A decided erase whose physical part was interrupted is still decided, and the next turn goes on with it.
        let decided = self.turn(|database| database.submit(request, self.principal, &visibility)).map_err(undelivered)?;
        Decision::of(decided.outcome)
    }

    fn lookup_plan(request: &ReadRequest) -> Result<session_step::ReadPlan, Anomaly> {
        let check = match request.verify {
            Verify::No => CutCheck::No,
            Verify::Record => CutCheck::Record,
            Verify::Certified => CutCheck::Certified,
        };
        session_step::read_plan(check, request.record).ok_or_else(uncertified)
    }

    fn lookup_queries(asks: &[Ask]) -> Result<LookupQueries<'_>, Anomaly> {
        let plain = |ask: &Ask| crate::turn_step::borrow_query(ask.after.is_some(), ask.query.section_after.is_some());
        let Some(start) = asks.iter().position(|ask| !plain(ask)) else {
            return Ok(LookupQueries::Plain(PlainAsks(asks)));
        };
        if let [ask] = asks && let Some(cursor) = continued(ask)? {
            return Ok(LookupQueries::After(&ask.query, cursor));
        }
        let mut cursors = Vec::with_capacity(asks.iter().skip(start).filter(|ask| ask.after.is_some()).count());
        for (number, ask) in asks.iter().enumerate().skip(start) {
            if let Some(cursor) = continued(ask)? { cursors.push((number, cursor)); }
        }
        Ok(LookupQueries::Resumed { asks, cursors })
    }

    /// What the engine answers, and the versions that the read expects and the record that it has verified at the same cut.
    fn looked_up(&self, request: &ReadRequest, budget: usize) -> Result<(Page, Option<ObservedVersions>, Option<VerifiedCut>), Anomaly> {
        let plan = Self::lookup_plan(request)?;
        match Self::lookup_queries(&request.asks)? {
            LookupQueries::Plain(queries) => self.read_lookup(request, budget, plan, &queries),
            LookupQueries::After(query, cursor) => {
                let one = [Query { section_after: Some(cursor), ..query.clone() }];
                self.read_lookup(request, budget, plan, &one)
            }
            LookupQueries::Resumed { asks, cursors } => {
                self.read_lookup(request, budget, plan, resumed_batch(asks, cursors).as_slice())
            }
        }
    }

    fn read_lookup(
        &self, request: &ReadRequest, budget: usize, plan: session_step::ReadPlan, queries: &(impl ReadQueries + ?Sized),
    ) -> Result<(Page, Option<ObservedVersions>, Option<VerifiedCut>), Anomaly> {
        let asked = asked(request.at);
        let read = |database: &mut Standalone, witness| {
            let options = ReadOptions { max_page_bytes: request.max_page_bytes, witness };
            database.resume().map_err(storage)?;
            require_reached(database, session_step::least(asked))?;
            // Under one lock with the read, so both stand at one cut.
            let versions = versions(database, request.expect_versions.as_ref(), asked)?;
            let read = run_inline(database.read(queries, session_step::exact(asked), &self.scope, budget, options, None))
                .map_err(|suspended| unavailable(&suspended.to_string()))?
                .map_err(storage)?
                .map_err(|refusal| refusal.reason)?;
            let verified = plan.verify.then(|| verified(database, read.cut)).transpose()?;
            Ok::<_, Anomaly>((read, versions, verified))
        };
        match plan.turn {
            ReadTurn::Record => self.turn(|database| read(database, AnswerWitness::Recorded)),
            ReadTurn::Quiet => read(&mut self.shared.core.database.lock(), AnswerWitness::Unasked),
        }
    }

    /// The same read as [`Database::read`] within the host's available allocation.
    pub fn read_bounded(&self, request: &ReadRequest, budget: usize) -> Result<ReadPage, Anomaly> {
        if crate::turn_step::cut_only(
            request.asks.len(), request.at == ReadAt::Head, request.verify == Verify::No,
            request.record, request.expect_versions.is_some(),
        ) {
            let cut = self.held(Standalone::cut).map_err(storage)?;
            return Ok(ReadPage { cut: cut.into(), versions: None, verified: None, answers: Vec::new() });
        }
        let (read, versions, verified) = self.looked_up(request, budget)?;
        let mut observations = read.query_dependencies.into_iter();
        let mut answers = Vec::with_capacity(read.result.answers.len());
        for answered in read.result.answers {
            answers.push(Answered {
                def: answered.def,
                answer: answered.answer.carry(|cursor| cursor.encode().map(Continuation::from_bytes), |_| ())?,
                observation: observations.next().flatten(),
                count_contributors: answered.count_contributors,
            });
        }
        Ok(ReadPage { cut: read.cut.into(), versions, verified, answers })
    }

    /// The batch has the columns that a cell answers with.
    fn scan_page(&self, scan: &ArrowScan, rows: u32, after: Option<&Keyset>) -> Result<Fetched, Anomaly> {
        let request = ReadRequest {
            at: ReadAt::Exact(scan.at), asks: vec![scan.query(rows, after).into()], max_page_bytes: scan.max_page_bytes, ..Default::default()
        };
        let read = match self.looked_up(&request, self.shared.image_limit) {
            Ok((read, ..)) => read,
            Err(refused) => return Fetched::refused(refused),
        };
        let answered = read.result.answers.into_iter().next().ok_or_else(|| broken("A page of a scan has no answer"))?;
        let Answer::Rows { rows, resume } = answered.answer else { return Err(broken("A page of a scan is not a page of rows")) };
        if !session_w40_step::answers_times(scan.include_system_from, answered.row_system_from.is_some()) {
            return Err(broken("A page of a scan lacks the commit times of its rows"));
        }
        let batch = answered_batch(&answered.def, &rows, answered.row_system_from.as_deref()).map_err(broken)?;
        Ok(Fetched::Page { page: ArrowPage { cut: read.cut.into(), batches: vec![batch] }, resume })
    }

    /// What follows the cursor now, or `None` if nothing does.
    fn followed(&self, follow: &Follow) -> Result<Option<Feed>, Anomaly> {
        let snapshot = {
            let mut database = self.shared.core.database.lock();
            database.resume().map_err(storage)?;
            database.snapshot().map_err(storage)?
        };
        first_page(&snapshot, follow, &self.scope)
    }
}

fn broken(message: &str) -> Anomaly { Anomaly::from_code(Kind::Fault(FaultKind::Internal).code(), message) }

fn asked(at: ReadAt) -> Asked {
    match at {
        ReadAt::Head => Asked::Head,
        ReadAt::Exact(version) => Asked::Exact(version.0),
        ReadAt::AtLeast(version) => Asked::AtLeast(version.0),
    }
}

/// The versions that the read expects, at the cut that it will answer at.
fn versions(database: &Standalone, expected: Option<&VersionExpectation>, asked: Asked) -> Result<Option<ObservedVersions>, Anomaly> {
    let Some(expected) = expected else { return Ok(None) };
    let snapshot = database.snapshot().map_err(storage)?;
    snapshot.check_table_versions(session_step::exact(asked).map(Version), expected).map_err(VersionRefusal::into_anomaly)
}

/// The record at the cut of an answer. The log of this process holds it, so its digest is that of the record itself.
fn verified(database: &Standalone, cut: TimedCut) -> Result<VerifiedCut, Anomaly> {
    let snapshot = database.snapshot().map_err(storage)?;
    let record = if crate::fold_step::is_genesis(cut.basis.position()) {
        CutRecord::Empty
    } else {
        let (_, digest) = snapshot.commits.get(&cut.basis.position()).ok_or_else(unrecorded)?;
        CutRecord::Frame { digest: *digest }
    };
    Ok(VerifiedCut::of_own_log(cut.into(), record))
}

fn require_reached(database: &Standalone, least: Option<u64>) -> Result<(), Anomaly> {
    let Some(least) = least else { return Ok(()) };
    if session_step::is_behind(database.cut().map_err(storage)?.basis.version().0, least) { return Err(basis_ahead()); }
    Ok(())
}

type FeedPart = (TimedCut, ChangeCursor, Vec<ChangeGroup<ReceiptedChange>>);

fn feed_part(changes: Changes) -> Result<FeedPart, Feed> {
    match changes {
        Changes::Page { through, cursor, groups, .. } => Ok((through, cursor, groups)),
        Changes::Restored { cap, at, cap_time } => Err(Feed::Restored(LastRestore { cap, at, cap_time })),
        Changes::Expired(expired) => Err(Feed::Expired(rebuild(expired))),
    }
}

fn first_page(snapshot: &Engine, follow: &Follow, scope: &ScopeFilter) -> Result<Option<Feed>, Anomaly> {
    let mut after = ChangeCursor::Commit(follow.after);
    let mut limits = ChangeLimits { groups: follow.limit_commits, ..ChangeLimits::default() };
    let mut end = None;
    let mut commits = Vec::new();
    loop {
        let changes = snapshot.changes(after, end, limits, &follow.selection, scope)?;
        let (through, cursor, groups) = match feed_part(changes) {
            Ok(part) => part,
            Err(end) => return Ok(Some(end)),
        };
        join(&mut commits, groups);
        match session_step::page_end(cut_commit(cursor), through.basis.version().0, follow.after.0) {
            PageEnd::Nothing => return Ok(None),
            PageEnd::Whole => return Ok(Some(Feed::Page(ChangePage { after: follow.after, through: through.into(), commits }))),
            PageEnd::Rest(version) => (after, end, limits) = (cursor, Some(version), ChangeLimits::default()),
        }
    }
}

/// The commit that the limits of a page cut in two.
fn cut_commit(cursor: ChangeCursor) -> Option<u64> {
    match cursor {
        ChangeCursor::Event { version, .. } => Some(version.0),
        ChangeCursor::Commit(_) => None,
    }
}

fn join(commits: &mut Vec<ChangeGroup<ChangeEvent>>, groups: Vec<ChangeGroup<ReceiptedChange>>) {
    for ChangeGroup { at, events } in groups {
        let events = events.into_iter().map(|event| ChangeEvent::of_row(event.change, event.replaced));
        match commits.last_mut().filter(|commit| session_w40_step::continues_commit(Some(commit.at.0), at.0)) {
            Some(commit) => commit.events.extend(events),
            None => commits.push(ChangeGroup { at, events: events.collect() }),
        }
    }
}

fn rebuild(expired: ExpiredFeed) -> Rebuild {
    let (FeedEnd::Retired { floor: at } | FeedEnd::Cut { head: at } | FeedEnd::Reread { from: at } | FeedEnd::Anew { at }) = expired.end;
    Rebuild { at_least: Some(Version(at)), last_restore: expired.last_restore }
}

fn continued(ask: &Ask) -> Result<Option<SectionCursor>, Anomaly> {
    match session_step::start(ask.query.section_after.is_some(), ask.after.as_ref()) {
        Start::Twice => {
            Err(Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(), "A continuation stands beside its query"))
        }
        Start::First => Ok(None),
        Start::After(after) => SectionCursor::decode(after.as_bytes()).map(Some),
    }
}

/// A continuation needs joint evaluation. Move its decoded position into the final slice once.
fn resumed_batch(asks: &[Ask], cursors: Vec<(usize, SectionCursor)>) -> Vec<Query> {
    let mut cursors = cursors.into_iter().peekable();
    asks.iter().enumerate().map(|(number, ask)| {
        let candidate = cursors.next_if(|(index, _)| !resumed_before(number, *index));
        let section_after = query_at(number, None, candidate.map(|(index, cursor)| (index, Some(cursor))));
        Query { section_after, ..ask.query.clone() }
    }).collect()
}

fn unavailable(message: &str) -> Anomaly { Anomaly::from_code(Kind::Unavailable(UnavailableKind::Unavailable).code(), message) }

fn storage(error: io::Error) -> Anomaly { unavailable(&error.to_string()) }

/// The log of this database is signed by the process itself, and no cell certified it.
fn uncertified() -> Anomaly {
    Anomaly::from_code(Kind::Unsupported(UnsupportedKind::Unsupported).code(), "An embedded database has no certified writer")
}

/// A fork can still be read at its first cut after the record of its birth was given up.
fn unrecorded() -> Anomaly {
    Anomaly::from_code(public::CUT_RETIRED.code(), "The record at the cut is no longer kept")
}

/// A turn of the register that ended without an answer can still have been written.
fn unsettled(error: io::Error) -> Anomaly { storage(error).with_prior_use_unknown() }

pub(crate) fn undelivered(error: LocalSubmitError) -> SubmitError {
    let fault = session_step::fault_of(&error);
    let told = match error {
        LocalSubmitError::Rejected(anomaly) => anomaly,
        other => Anomaly::from_code(code_of(fault), other.to_string()),
    };
    if session_step::may_be_decided(fault) { SubmitError::Unknown(told) } else { SubmitError::NotApplied(told) }
}

fn code_of(fault: Fault) -> rtdb_value::error::Code {
    match fault {
        Fault::Reserved | Fault::Rejected => Kind::Incorrect(IncorrectKind::Invalid).code(),
        Fault::TooLarge => Kind::Busy(BusyKind::ResourceExhausted).code(),
        Fault::Refused => public::LOG_UNAVAILABLE.code(),
        Fault::Unsettled => public::OUTCOME_UNKNOWN.code(),
    }
}

#[async_trait]
impl Database for EmbeddedDatabase {
    fn id(&self) -> DatabaseId { self.shared.id }

    async fn submit(&self, request: &Submit) -> Result<Decision, SubmitError> { self.decide(request) }

    async fn read(&self, request: &ReadRequest) -> Result<ReadPage, Anomaly> { self.read_bounded(request, self.shared.image_limit) }


    async fn changes(&self, follow: &Follow) -> Result<Feed, Anomaly> {
        let mut turned = self.shared.core.turned.subscribe();
        loop {
            // Before the look, so that a turn during it is not missed.
            turned.mark_unchanged();
            if let Some(feed) = self.followed(follow)? { return Ok(feed); }
            turned.changed().await.map_err(|_| unavailable("The database was closed"))?;
        }
    }

    fn history_pins(self: Arc<Self>) -> Result<Arc<dyn rtdb_client_api::PinStore>, Anomaly> { Ok(self) }

    async fn retained_floor(&self) -> Result<Version, Anomaly> { self.held(|database| Ok(database.snapshot()?.retained_floor())).map_err(storage) }

    async fn raise_floor(&self, floor: Version) -> Result<RaisedFloor<rtdb_client_api::Cut>, Anomaly> {
        self.require_database_scope()?;
        self.turn(|database| database.raise_floor(floor)).map_err(unsettled)?.map(Into::into)
    }

    /// The time that the log goes by. It goes on from the last signed time where the host's clock jumped.
    async fn witnessed_time(&self) -> Result<Timestamp, Anomaly> {
        let mut database = self.shared.core.database.lock();
        database.resume().map_err(storage)?;
        Ok(database.clock().map_err(storage)?.now)
    }

    async fn head_cut_and_time(&self) -> Result<(rtdb_client_api::Cut, Timestamp, Timestamp), Anomaly> {
        let mut database = self.shared.core.database.lock();
        database.resume().map_err(storage)?;
        let (reading, timed_cut) = database.clock_and_cut().map_err(storage)?;
        let cut: rtdb_client_api::Cut = timed_cut.into();
        let upper = Timestamp(session_step::time_upper(cut.timestamp.0, reading.now.0));
        Ok((cut, reading.now, upper))
    }

    /// An index is whole when its preparation is decided, so this never waits. A bound over a table that has rows is counted
    /// only by a cell, and ends in [`SchemaError::Unbuilt`] here.
    async fn apply_schema(&self, schema: &Schema) -> Result<SchemaStatus, SchemaError> { schema::apply(self, self, schema).await }
}

impl EmbeddedDatabase {
    fn release_pin(&self, id: u64) -> Result<(), Anomaly> {
        self.turn(|database| database.release_feed_pin(id, &self.principal)).map_err(unsettled)?
    }
}

#[async_trait]
impl rtdb_client_api::PinStore for EmbeddedDatabase {
    fn database(&self) -> DatabaseId { self.id() }

    fn fresh_id(&self) -> Result<u64, Anomaly> {
        self.held(|database| database.draw()).map(u64::from_le_bytes).map_err(storage)
    }

    async fn place(&self, pin: crate::Pin) -> Result<rtdb_client_api::Cut, Anomaly> {
        use rtdb_history::history_pin::{FeedPinRequest, PinClass};
        let class = match pin.class { crate::PinClass::Read => PinClass::Read, crate::PinClass::Durable => PinClass::Durable };
        let request = FeedPinRequest { database: self.id(), client_id: pin.id, after: pin.after, until: pin.until, class };
        self.turn(|database| database.pin_feed(request, &self.principal)).map_err(unsettled)?.map(Into::into)
    }

    async fn release(&self, id: u64) -> Result<(), Anomaly> { self.release_pin(id) }

    fn release_on_drop(self: Arc<Self>, id: u64) { let _ = self.release_pin(id); }
}

#[async_trait]
impl AnalyticalReader for EmbeddedDatabase {
    async fn arrow_page(&self, scan: &ArrowScan, rows: u32, after: Option<&Keyset>) -> Result<Fetched, Anomaly> { self.scan_page(scan, rows, after) }
}

#[async_trait]
impl SchemaHost for EmbeddedDatabase {
    fn draw(&self) -> Result<[u8; 16], Anomaly> { self.held(|database| database.draw()).map_err(storage) }

    async fn pause(&self, _: Awaited, _: Duration) -> bool { false }
}

#[async_trait]
impl rtdb_client_api::CommitProver for EmbeddedDatabase {
    async fn commit_proof(&self, version: Version) -> Result<rtdb_client_api::CommitProof, Anomaly> {
        use rtdb_history::proof;
        let snapshot = self.held(Standalone::snapshot).map_err(storage)?;
        let envelope = snapshot.local_commit(version.0).ok_or_else(unrecorded)?;
        Ok(rtdb_client_api::CommitProof::from_bytes(proof::wrap(proof::EMBEDDED_CUT_V1, envelope)))
    }

    fn verify_commit(&self, version: Version, proof: &rtdb_client_api::CommitProof) -> Result<VerifiedCut, Anomaly> {
        use rtdb_history::proof;
        let seal = proof::open(proof::EMBEDDED_CUT_V1, proof.as_bytes()).ok_or_else(unrecorded)?;
        let snapshot = self.held(Standalone::snapshot).map_err(storage)?;
        let (time, digest) = snapshot.open_commit(version.0, &seal).ok_or_else(unrecorded)?;
        let cut = TimedCut { basis: rtdb_storage_encoding::coord::Cut::new(self.id().0, version.0), system_time: Timestamp(time) };
        Ok(VerifiedCut::of_own_log(cut.into(), CutRecord::Frame { digest }))
    }
}

/// Maintenance that a local host can request between calls.
#[derive(Debug)]
pub struct DriveReport {
    pub more: bool,
    pub next_expiry: Option<Timestamp>,
    pub withheld: Option<Timestamp>,
}

#[derive(Debug)]
pub enum DriveError {
    Storage(io::Error),
    Database(Anomaly),
    Refused(rtdb_submit::submit::Refusal),
}

impl From<io::Error> for DriveError {
    fn from(error: io::Error) -> Self { Self::Storage(error) }
}

impl EmbeddedDatabase {
    /// The head, clock and pending work observed during one turn.
    pub fn status(&self) -> io::Result<(TimedCut, crate::ClockReading, bool)> {
        self.held(|db| Ok((db.cut()?, db.clock()?, db.checkpoint_due()?)))
    }

    pub fn confirm_clock(&self, about: Timestamp) -> io::Result<bool> {
        self.held(|db| db.confirm_clock(about))
    }

    pub fn is_erase_pending(&self, id: &[u8; 16]) -> Result<bool, Anomaly> {
        self.require_database_scope()?;
        self.held(|db| db.is_erase_pending(id)).map_err(storage)?
    }

    fn sweep_report(result: Lifetime<Result<crate::local::Swept, crate::local::SweepFailure>>) -> Result<DriveReport, DriveError> {
        use crate::local::SweepFailure;
        match result {
            Lifetime::Done(Ok(swept)) => Ok(DriveReport { more: swept.cut.is_some(), next_expiry: swept.next, withheld: None }),
            Lifetime::Done(Err(SweepFailure::Database(error))) => Err(DriveError::Database(error)),
            Lifetime::Done(Err(SweepFailure::Refused(reason))) => Err(DriveError::Refused(reason)),
            Lifetime::HeldBack(clock) => Ok(DriveReport { more: false, next_expiry: None, withheld: clock.withheld }),
        }
    }

    /// The host can request an early checkpoint. The writer also runs one whenever it is due.
    pub fn drive(&self, checkpoint: bool) -> Result<DriveReport, DriveError> {
        self.turn(|db| {
            let report = Self::sweep_report(db.sweep()?)?;
            if checkpoint || db.checkpoint_due()? { db.checkpoint()?; }
            Ok(report)
        })
    }

    #[cfg(feature = "sim")]
    pub fn head(&self) -> io::Result<TimedCut> { self.shared.core.database.lock().cut() }

    /// The simulator controls each turn, including the ordering of expiry work and checkpoints.
    #[cfg(feature = "sim")]
    pub fn tend(&self) -> io::Result<Lifetime<()>> {
        self.turn(|db| {
            match db.sweep()? {
                Lifetime::HeldBack(clock) => return Ok(Lifetime::HeldBack(clock)),
                Lifetime::Done(result) => { result.map_err(|error| io::Error::other(format!("{error:?}")))?; }
            }
            if db.checkpoint_due()? { db.checkpoint()?; }
            Ok(Lifetime::Done(()))
        })
    }
}

#[cfg(test)]
mod lookup_tests {
    use super::*;
    use rtdb_read::{filter::{Predicate, ValidSelect}, query::{Projection, SectionPosition, Shape}};
    use rtdb_schema::model::TableName;

    fn ask(slot: u8) -> Ask {
        Query {
            predicate: Predicate {
                table: TableName::new("app", "records").unwrap(),
                partition_in: [vec![slot]].into(), partition_prefixes: Default::default(),
                valid: ValidSelect::All, filter: None,
            },
            shape: Shape::Rows { project: Projection::All, order: vec![], limit: 1, after: None },
            staged: Default::default(), section_after: None,
        }.into()
    }

    fn cursor(slot: u8) -> SectionCursor {
        SectionCursor {
            cut: rtdb_storage_encoding::coord::Cut::new([1; 16], 3),
            context: [slot; 32],
            position: SectionPosition::Rows { suffix: vec![slot], place: vec![slot] },
        }
    }

    #[test]
    fn a_prefetch_borrows_every_query_and_predicate_in_order() {
        let asks = [1, 2, 1, 3].map(ask);
        for count in 0..=asks.len() {
            let LookupQueries::Plain(queries) = EmbeddedDatabase::lookup_queries(&asks[..count]).unwrap() else { panic!() };
            assert_eq!(queries.contiguous().is_some(), count <= 1);
            assert_eq!(queries.queries().len(), count);
            for (query, ask) in queries.queries().zip(&asks) {
                assert!(std::ptr::eq(query, &ask.query));
                assert!(std::ptr::eq(&query.predicate, &ask.query.predicate));
            }
        }
    }

    #[test]
    fn a_mixed_lookup_borrows_every_query_and_moves_each_cursor_to_its_own_slot() {
        let mut asks = [0, 1, 2, 3, 4].map(ask);
        for index in [1, 3] {
            asks[index].after = Some(Continuation::from_bytes(cursor(index as u8).encode().unwrap()));
        }
        let LookupQueries::Resumed { asks: borrowed, cursors } = EmbeddedDatabase::lookup_queries(&asks).unwrap() else { panic!() };
        assert!(std::ptr::eq(borrowed, asks.as_slice()));
        assert_eq!(cursors.len(), 2);
        let SectionPosition::Rows { suffix, .. } = &cursors[1].1.position else { panic!() };
        let payload = suffix.as_ptr();
        let batch = resumed_batch(borrowed, cursors);
        let SectionPosition::Rows { suffix, .. } = &batch[3].section_after.as_ref().unwrap().position else { panic!() };
        assert_eq!(payload, suffix.as_ptr());
        for (index, (query, ask)) in batch.iter().zip(&asks).enumerate() {
            assert_eq!(query.predicate, ask.query.predicate);
            assert_eq!(query.section_after, ask.after.as_ref().map(|_| cursor(index as u8)));
            assert!(ask.query.section_after.is_none());
        }
        let LookupQueries::After(one, after) = EmbeddedDatabase::lookup_queries(&asks[1..2]).unwrap() else { panic!() };
        assert!(std::ptr::eq(one, &asks[1].query));
        assert_eq!(after, cursor(1));
        asks[2].after = Some(Continuation::from_bytes(Vec::new()));
        assert!(EmbeddedDatabase::lookup_queries(&asks).is_err());
        asks[2].after = None;
        asks[3].query.section_after = Some(cursor(3));
        assert!(EmbeddedDatabase::lookup_queries(&asks).is_err());
        asks[3].after = None;
        assert!(EmbeddedDatabase::lookup_queries(&asks).is_err());
    }
}
