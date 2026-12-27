//! One database of this process behind the interface of a hosted one.
use std::{io, iter, sync::Arc, time::Duration};

use async_trait::async_trait;
use parking_lot::Mutex;
use rtdb_client_api::{
    AnalyticalReader, Answered, ArrowPage, ArrowScan, Ask, ChangeEvent, ChangePage, Continuation, CutRecord, Database, Decision, Feed,
    Fetched, Follow, JoinRequest, JoinedPage, Pin, ReadAt, ReadPage, ReadRequest, Rebuild, Schema, SchemaError, SchemaStatus, SubmitError,
    VerifiedCut, Verify, require_log, schema::{self, Awaited, SchemaHost},
};
use rtdb_history::history_pin::{FeedPinRequest, PinTerms};
use rtdb_client_api::RaisedFloor;
use rtdb_typed_model::{
    changes::{ChangeCursor, ChangeGroup, ChangeLimits, Changes, ExpiredFeed, FeedEnd, LastRestore, ReceiptedChange},
    filter::Keyset, query::{Answer, Query, SectionCursor}, read::arrow_rows::answered_batch, submit::Submit,
};
use rtdb_typed_engine::{query::join_read::{read_join, JoinPage, JoinPages}, read::AnswerWitness, workspace::Account};
use rtdb_typed_memory::memory::{MemoryDatabase, MemoryRead, ReadOptions, local_receipt::CutWitness};
use {rtdb_value::{coord::{DatabaseId, TimedCut, Version}, error::{Anomaly, BusyKind, FaultKind, IncorrectKind, Kind, NotFoundKind, UnavailableKind, UnsupportedKind}, hash::Digest, timestamp::Timestamp}, rtdb_domain::{scope::ScopeFilter, table_versions::{ObservedVersions, VersionExpectation, VersionRefusal}}};
use tokio::sync::watch;

use crate::{EmbeddedDatabase, database, inline::run_inline, upkeep::Upkeep};
use self::session_step::{Asked, Fault, PageEnd, Start};

mod session_step;
mod session_w40_step;

/// A [`Standalone`](crate::Standalone) database under one authority, which answers [`Database`]. [`EmbeddedDatabase::bind`] makes the
/// first handle, and every one that [`EmbeddedDatabase::with_authority`] makes shares the database.
///
/// A call works on the caller's thread, inside a runtime too, and holds the database for that long. Only [`Database::changes`]
/// waits, and it holds nothing while it does.
///
/// A database in a directory also keeps itself up: a thread of its own opens it again in place after an uncertain write and
/// runs its checkpoints while nobody waits. It ends with the last handle. A simulated database does nothing by itself.
pub struct Bound {
    shared: Arc<Shared>,
    principal: Digest,
    scope: ScopeFilter,
}

struct Shared {
    /// Before the database, so that the thread has let go of it when it closes.
    upkeep: Option<Upkeep>,
    id: DatabaseId,
    core: Arc<Core>,
}

/// What the upkeep shares with the handles.
struct Core {
    database: Mutex<EmbeddedDatabase>,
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
    /// The database for one caller. `principal` and `scope` are what the host has established about the caller.
    pub fn bind(self, principal: Digest, scope: ScopeFilter) -> io::Result<EmbeddedDatabase<Bound>> {
        let id = self.cut()?.basis.database_id();
        let alone = self.keeps_itself_up();
        let core = Arc::new(Core { database: Mutex::new(self), turned: watch::Sender::new(()) });
        let upkeep = if alone {
            let core = core.clone();
            let upkeep = Upkeep::start(move || core.keep_up())?;
            // The opening may have found a checkpoint that is due.
            upkeep.wake();
            Some(upkeep)
        } else {
            None
        };
        let shared = Shared { upkeep, id: DatabaseId(id), core };
        Ok(EmbeddedDatabase { owner: Bound { shared: Arc::new(shared), principal, scope } })
    }
}

impl EmbeddedDatabase<Bound> {
    /// The same database for another caller.
    pub fn with_authority(&self, principal: Digest, scope: ScopeFilter) -> Self {
        Self { owner: Bound { shared: self.owner.shared.clone(), principal, scope } }
    }

    /// Runs the host's own work on the database, such as a sweep or a checkpoint, and then wakes who follows it.
    pub fn turn<T>(&self, work: impl FnOnce(&mut EmbeddedDatabase) -> T) -> T {
        let done = work(&mut self.owner.shared.core.database.lock());
        self.owner.shared.core.turned.send_replace(());
        if let Some(upkeep) = &self.owner.shared.upkeep { upkeep.wake(); }
        done
    }

    pub(crate) fn scope(&self) -> &ScopeFilter { &self.owner.scope }

    /// Looks at the database without waking who follows it.
    pub(crate) fn held<T>(&self, look: impl FnOnce(&EmbeddedDatabase) -> T) -> T { look(&self.owner.shared.core.database.lock()) }

    fn decide(&self, request: &Submit) -> Result<Decision, SubmitError> {
        require_log(self.owner.shared.id, request)?;
        let visibility = self.owner.scope.clone().for_decision();
        // A decided erase whose physical part was interrupted is still decided, and the next turn goes on with it.
        let decided = self.turn(|database| database.submit(request, self.owner.principal, &visibility)).map_err(undelivered)?;
        Decision::of(decided.outcome)
    }

    /// What the engine answers, and the versions that the read expects and the record that it has verified at the same cut.
    fn looked_up(&self, request: &ReadRequest) -> Result<(MemoryRead, Option<ObservedVersions>, Option<VerifiedCut>), Anomaly> {
        if request.verify == Verify::Certified { return Err(uncertified()); }
        let queries = request.asks.iter().map(continued).collect::<Result<Vec<_>, _>>()?;
        let options = read_options(request);
        let asked = asked(request.at);
        let read = |database: &mut EmbeddedDatabase| {
            database.resume().map_err(storage)?;
            require_reached(database, session_step::least(asked))?;
            // Under one lock with the read, so both stand at one cut.
            let versions = versions(database, request.expect_versions.as_ref(), asked)?;
            let read = run_inline(database.read(&queries, session_step::exact(asked), &self.owner.scope, usize::MAX, options, None))
                .map_err(|suspended| unavailable(&suspended.to_string()))?
                .map_err(storage)?
                .map_err(|refusal| refusal.reason)?;
            let verified = verified(database, request.verify, read.cut)?;
            Ok::<_, Anomaly>((read, versions, verified))
        };
        // Only a recorded answer is written, so no other read wakes a follower.
        if request.record { self.turn(read) } else { read(&mut self.owner.shared.core.database.lock()) }
    }

    fn answer(&self, request: &ReadRequest) -> Result<ReadPage, Anomaly> {
        let (read, versions, verified) = self.looked_up(request)?;
        let observations = read.recorded_answers.into_iter().chain(iter::repeat(None));
        Ok(ReadPage {
            cut: read.cut,
            order_time: read.order_time.map(|time| time.timestamp()),
            versions,
            verified,
            answers: read.result.answers.into_iter().zip(observations).map(|(answered, observation)| Ok(Answered {
                def: answered.def,
                answer: answered.answer.carry(|cursor| cursor.encode().map(Continuation::from_bytes), |_| ())?,
                observation,
            })).collect::<Result<_, Anomaly>>()?,
        })
    }

    /// The batch has the columns that a cell answers with.
    fn scan_page(&self, scan: &ArrowScan, rows: u32, after: Option<&Keyset>) -> Result<Fetched, Anomaly> {
        let request = ReadRequest {
            at: ReadAt::Exact(scan.at), asks: vec![scan.query(rows, after).into()], max_page_bytes: scan.max_page_bytes, ..Default::default()
        };
        let read = match self.looked_up(&request) {
            Ok((read, ..)) => read,
            Err(refused) => return Fetched::refused(refused),
        };
        let answered = read.result.answers.into_iter().next().ok_or_else(|| broken("A page of a scan has no answer"))?;
        let Answer::Rows { rows, resume } = answered.answer else { return Err(broken("A page of a scan is not a page of rows")) };
        if !session_w40_step::answers_times(scan.include_system_from, answered.row_system_from.is_some()) {
            return Err(broken("A page of a scan lacks the commit times of its rows"));
        }
        let batch = answered_batch(&answered.def, &rows, answered.row_system_from.as_deref()).map_err(broken)?;
        Ok(Fetched::Page { page: ArrowPage { cut: read.cut, mark: read.custody_edep, batches: vec![batch] }, resume })
    }

    /// The whole join holds the database, so every page of it stands at one cut.
    fn join(&self, request: &JoinRequest) -> Result<JoinedPage, Anomaly> {
        if request.verify == Verify::Certified { return Err(uncertified()); }
        let asked = asked(request.at);
        let mut database = self.owner.shared.core.database.lock();
        database.resume().map_err(storage)?;
        require_reached(&database, session_step::least(asked))?;
        let versions = versions(&database, request.expect_versions.as_ref(), asked)?;
        let mut pages = HeldPages { database: &mut database, at: session_step::exact(asked), scope: &self.owner.scope, stood: None };
        let answer = run_inline(read_join(&mut pages, &request.join, Account::default()))
            .map_err(|suspended| unavailable(&suspended.to_string()))??;
        let (cut, order_time) = pages.stood.ok_or_else(|| broken("A join read no page"))?;
        let verified = verified(&database, request.verify, cut)?;
        Ok(JoinedPage { cut, order_time, versions, verified, answer })
    }

    /// What follows the cursor now, or `None` if nothing does.
    fn followed(&self, follow: &Follow) -> Result<Option<Feed>, Anomaly> {
        let snapshot = {
            let mut database = self.owner.shared.core.database.lock();
            database.resume().map_err(storage)?;
            database.snapshot().map_err(storage)?
        };
        first_page(&snapshot, follow, &self.owner.scope)
    }
}

/// The tables under a join, for as long as it holds the database.
struct HeldPages<'a> {
    database: &'a mut EmbeddedDatabase,
    at: Option<u64>,
    scope: &'a ScopeFilter,
    /// The cut of the pages and the time that goes with it, once one was read.
    stood: Option<(TimedCut, Option<Timestamp>)>,
}

impl JoinPages for HeldPages<'_> {
    async fn page(&mut self, query: Query) -> Result<JoinPage, Anomaly> {
        let options = ReadOptions { max_page_bytes: None, witness: AnswerWitness::Unasked };
        // A page runs to its end here, so its own yields are not counted against those of the join.
        let read = run_inline(self.database.read(&[query], self.at, self.scope, usize::MAX, options, None))
            .map_err(|suspended| unavailable(&suspended.to_string()))?
            .map_err(storage)?
            .map_err(|refusal| refusal.reason)?;
        self.stood = Some((read.cut, read.order_time.map(|time| time.timestamp())));
        let answered = read.result.answers.into_iter().next().ok_or_else(|| broken("A page of a join has no answer"))?;
        let Answer::Rows { rows, resume } = answered.answer else { return Err(broken("A page of a join is not a page of rows")) };
        Ok(JoinPage { def: answered.def, rows: rows.into_iter().map(|(row, _)| row).collect(), resume })
    }

    /// The account of the join is its only bound: this process gives reads no memory of their own.
    fn fund(&mut self, _: u64) -> Result<(), Anomaly> { Ok(()) }

    /// Nobody else runs while a call holds the database.
    async fn pause(&mut self) {}
}

fn broken(message: &str) -> Anomaly { Anomaly::from_code(Kind::Fault(FaultKind::Internal).code(), message) }

fn read_options(request: &ReadRequest) -> ReadOptions {
    ReadOptions {
        max_page_bytes: request.max_page_bytes,
        witness: if request.record { AnswerWitness::Recorded } else { AnswerWitness::Unasked },
    }
}

fn asked(at: ReadAt) -> Asked {
    match at {
        ReadAt::Head => Asked::Head,
        ReadAt::Exact(version) => Asked::Exact(version.0),
        ReadAt::AtLeast(version) => Asked::AtLeast(version.0),
    }
}

/// The versions that the read expects, at the cut that it will answer at.
fn versions(database: &EmbeddedDatabase, expected: Option<&VersionExpectation>, asked: Asked) -> Result<Option<ObservedVersions>, Anomaly> {
    let Some(expected) = expected else { return Ok(None) };
    let snapshot = database.snapshot().map_err(storage)?;
    snapshot.check_table_versions(session_step::exact(asked).map(Version), expected).map(Some).map_err(VersionRefusal::into_anomaly)
}

/// The record at the cut of an answer. The log of this process holds it, so its digest is that of the record itself.
fn verified(database: &EmbeddedDatabase, asked: Verify, cut: TimedCut) -> Result<Option<VerifiedCut>, Anomaly> {
    if asked == Verify::No { return Ok(None); }
    let snapshot = database.snapshot().map_err(storage)?;
    let record = match snapshot.retained_witness(cut.basis.version().0).ok_or_else(unrecorded)? {
        CutWitness::Genesis => CutRecord::Empty,
        CutWitness::Birth { digest, .. } => CutRecord::Birth { digest },
        CutWitness::Record { digest } => CutRecord::Frame { digest, signs_time: true },
    };
    Ok(Some(VerifiedCut::of_own_log(cut, record)))
}

fn require_reached(database: &EmbeddedDatabase, least: Option<u64>) -> Result<(), Anomaly> {
    let Some(least) = least else { return Ok(()) };
    if session_step::is_behind(database.cut().map_err(storage)?.basis.version().0, least) { return Err(basis_ahead()); }
    Ok(())
}

fn first_page(snapshot: &MemoryDatabase, follow: &Follow, scope: &ScopeFilter) -> Result<Option<Feed>, Anomaly> {
    let mut after = ChangeCursor::Commit(follow.after);
    let mut limits = ChangeLimits { groups: follow.limit_commits, ..ChangeLimits::default() };
    let mut end = None;
    let mut commits = Vec::new();
    loop {
        let (through, cursor, groups) = match snapshot.changes(after, end, limits, &follow.selection, scope)? {
            Changes::Page { through, cursor, groups, .. } => (through, cursor, groups),
            Changes::Restored { cap, at, cap_time } => return Ok(Some(Feed::Restored(LastRestore { cap, at, cap_time }))),
            Changes::Expired(expired) => return Ok(Some(Feed::Expired(rebuild(expired)))),
        };
        join(&mut commits, groups);
        match session_step::page_end(cut_commit(cursor), through.basis.version().0, follow.after.0) {
            PageEnd::Nothing => return Ok(None),
            PageEnd::Whole => return Ok(Some(Feed::Page(ChangePage { after: follow.after, through, commits }))),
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

fn continued(ask: &Ask) -> Result<Query, Anomaly> {
    let section_after = match session_step::start(ask.query.section_after.is_some(), ask.after.as_ref()) {
        Start::Twice => {
            return Err(Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(), "A continuation stands beside its query"));
        }
        Start::First => None,
        Start::After(after) => Some(SectionCursor::decode(after.as_bytes())?),
    };
    Ok(Query { section_after, ..ask.query.clone() })
}

fn unavailable(message: &str) -> Anomaly { Anomaly::from_code(Kind::Unavailable(UnavailableKind::Unavailable).code(), message) }

fn storage(error: io::Error) -> Anomaly { unavailable(&error.to_string()) }

/// The log of this database is signed by the process itself, and no cell certified it.
fn uncertified() -> Anomaly {
    Anomaly::from_code(Kind::Unsupported(UnsupportedKind::Unsupported).code(), "An embedded database has no certified writer")
}

/// A fork can still be read at its first cut after the record of its birth was given up.
fn unrecorded() -> Anomaly {
    Anomaly::from_code(Kind::NotFound(NotFoundKind::CutRetired).code(), "The record at the cut is no longer kept")
}

fn basis_ahead() -> Anomaly { Anomaly::from_code(rtdb_value::errors::BASIS_AHEAD, "The database has not reached the version") }

/// A turn of the register that ended without an answer can still have been written.
fn unsettled(error: io::Error) -> Anomaly { storage(error).with_prior_use_unknown() }

fn undelivered(error: database::SubmitError) -> SubmitError {
    let fault = fault_of(&error);
    let told = Anomaly::from_code(kind_of(fault).code(), error.to_string());
    if session_step::may_be_decided(fault) { SubmitError::Unknown(told) } else { SubmitError::NotApplied(told) }
}

fn fault_of(error: &database::SubmitError) -> Fault {
    use database::SubmitError as Failure;
    match error {
        Failure::Reserved => Fault::Reserved,
        Failure::TooLarge => Fault::TooLarge,
        Failure::Refused(_) => Fault::Refused,
        Failure::Unknown(_) | Failure::DeclaredLoss(_) | Failure::Withheld { .. } | Failure::Storage(_) => Fault::Unsettled,
    }
}

fn kind_of(fault: Fault) -> Kind {
    match fault {
        Fault::Reserved => Kind::Incorrect(IncorrectKind::Invalid),
        Fault::TooLarge => Kind::Busy(BusyKind::ResourceExhausted),
        Fault::Refused => Kind::Unavailable(UnavailableKind::LogUnavailable),
        Fault::Unsettled => Kind::Unavailable(UnavailableKind::OutcomeUnknown),
    }
}

#[async_trait]
impl Database for EmbeddedDatabase<Bound> {
    fn id(&self) -> DatabaseId { self.owner.shared.id }

    async fn submit(&self, request: &Submit) -> Result<Decision, SubmitError> { self.decide(request) }

    async fn read(&self, request: &ReadRequest) -> Result<ReadPage, Anomaly> { self.answer(request) }

    async fn query_join(&self, request: &JoinRequest) -> Result<JoinedPage, Anomaly> { self.join(request) }

    async fn changes(&self, follow: &Follow) -> Result<Feed, Anomaly> {
        let mut turned = self.owner.shared.core.turned.subscribe();
        loop {
            // Before the look, so that a turn during it is not missed.
            turned.mark_unchanged();
            if let Some(feed) = self.followed(follow)? { return Ok(feed); }
            turned.changed().await.map_err(|_| unavailable("The database was closed"))?;
        }
    }

    async fn pin(&self, pin: Pin) -> Result<TimedCut, Anomaly> {
        let Pin { id: client_id, after, until, class } = pin;
        let request = FeedPinRequest { database: self.owner.shared.id, client_id, after, until, class: class.into() };
        self.turn(|database| database.pin_feed(request, &self.owner.principal, PinTerms::default())).map_err(unsettled)?
    }

    async fn unpin(&self, id: u64) -> Result<(), Anomaly> {
        self.turn(|database| database.release_feed_pin(id, &self.owner.principal)).map_err(unsettled)?
    }

    async fn retained_floor(&self) -> Result<Version, Anomaly> { self.held(|database| Ok(database.snapshot().map_err(storage)?.retained_floor())) }

    async fn raise_floor(&self, floor: Version) -> Result<RaisedFloor<TimedCut>, Anomaly> {
        self.turn(|database| database.raise_floor(floor)).map_err(unsettled)?.map(Into::into)
    }

    /// The time that the log goes by. It goes on from the last signed time where the host's clock jumped.
    async fn witnessed_time(&self) -> Result<Timestamp, Anomaly> {
        let mut database = self.owner.shared.core.database.lock();
        database.resume().map_err(storage)?;
        Ok(database.clock().map_err(storage)?.now)
    }

    /// An index is whole when its preparation is decided, so this never waits. A bound over a table that has rows is counted
    /// only by a cell, and ends in [`SchemaError::Unbuilt`] here.
    async fn apply_schema(&self, schema: &Schema) -> Result<SchemaStatus, SchemaError> { schema::apply(self, self, schema).await }
}

#[async_trait]
impl AnalyticalReader for EmbeddedDatabase<Bound> {
    async fn arrow_page(&self, scan: &ArrowScan, rows: u32, after: Option<&Keyset>) -> Result<Fetched, Anomaly> { self.scan_page(scan, rows, after) }
}

#[async_trait]
impl SchemaHost for EmbeddedDatabase<Bound> {
    fn draw(&self) -> Result<[u8; 16], Anomaly> { self.held(|database| database.draw()).map_err(storage) }

    async fn pause(&self, _: Awaited, _: Duration) -> bool { false }
}

#[async_trait]
impl rtdb_client_api::CommitProver for EmbeddedDatabase<Bound> {
    async fn commit_proof(&self, version: Version) -> Result<rtdb_client_api::CommitProof, Anomaly> {
        use rtdb_history::proof;
        self.held(|database| {
            let snapshot = database.snapshot().map_err(storage)?;
            let envelope = snapshot.local_commit(version.0).ok_or_else(unrecorded)?;
            Ok(rtdb_client_api::CommitProof::from_bytes(proof::wrap(proof::EMBEDDED_CUT_V1, envelope.seal)))
        })
    }

    fn verify_commit(&self, version: Version, proof: &rtdb_client_api::CommitProof) -> Result<VerifiedCut, Anomaly> {
        use rtdb_history::proof;
        let seal = proof::open(proof::EMBEDDED_CUT_V1, proof.as_bytes()).ok_or_else(unrecorded)?;
        let writer = self.held(|database| database.snapshot().map(|snapshot| snapshot.local_writer())).map_err(storage)?;
        let (time, digest) = writer.open(version.0, &seal).ok_or_else(unrecorded)?;
        let cut = TimedCut { basis: rtdb_value::coord::Cut::new(self.id().0, version.0), system_time: Timestamp(time) };
        Ok(VerifiedCut::of_own_log(cut, CutRecord::Frame { digest, signs_time: true }))
    }
}
