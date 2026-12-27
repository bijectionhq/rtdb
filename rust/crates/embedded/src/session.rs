//! One database of this process behind the interface of a hosted one.
use std::{io, iter, sync::Arc};

use async_trait::async_trait;
use parking_lot::Mutex;
use rtdb_client_api::{
    Answered, Ask, ChangeEvent, ChangePage, Continuation, Database, Decision, Feed, Follow, Pin, ReadAt, ReadPage, ReadRequest, Rebuild,
    SubmitError, require_log,
};
use rtdb_history::history_pin::{FeedPinRequest, PinTerms, RaisedFloor};
use rtdb_typed::{
    changes::{ChangeCursor, ChangeGroup, ChangeLimits, Changes, ExpiredFeed, FeedEnd, LastRestore, ReceiptedChange},
    query::{Query, SectionCursor},
    read::AnswerWitness,
    submit::Submit,
};
use rtdb_typed_memory::memory::{MemoryDatabase, ReadOptions};
use rtdb_value::{
    coord::{DatabaseId, TimedCut, Version}, error::{Anomaly, BusyKind, IncorrectKind, Kind, UnavailableKind}, hash::Digest,
    scope::ScopeFilter,
};
use tokio::sync::watch;

use crate::{EmbeddedDatabase, database, inline::run_inline};

/// The database under one authority. Every handle that [`Self::with_authority`] makes shares it.
///
/// A call works on the caller's thread, inside a runtime too, and holds the database for that long. Only [`Database::changes`]
/// waits, and it holds nothing while it does.
pub struct Session {
    shared: Arc<Shared>,
    principal: Digest,
    scope: ScopeFilter,
}

struct Shared {
    id: DatabaseId,
    database: Mutex<EmbeddedDatabase>,
    /// Told after each turn that can have committed. A waiter looks at the database again, so the notice carries nothing.
    turned: watch::Sender<()>,
}

impl Session {
    /// `principal` and `scope` are what the host has established about the caller.
    pub fn new(database: EmbeddedDatabase, principal: Digest, scope: ScopeFilter) -> io::Result<Self> {
        let id = database.cut()?.basis.database_id();
        let shared = Shared { id, database: Mutex::new(database), turned: watch::Sender::new(()) };
        Ok(Self { shared: Arc::new(shared), principal, scope })
    }

    /// The same database for another caller.
    pub fn with_authority(&self, principal: Digest, scope: ScopeFilter) -> Self {
        Self { shared: self.shared.clone(), principal, scope }
    }

    /// Runs the host's own work on the database, such as a sweep or a checkpoint, and then wakes who follows it.
    pub fn turn<T>(&self, work: impl FnOnce(&mut EmbeddedDatabase) -> T) -> T {
        let done = work(&mut self.shared.database.lock());
        self.shared.turned.send_replace(());
        done
    }

    fn decide(&self, request: &Submit) -> Result<Decision, SubmitError> {
        require_log(self.shared.id, request)?;
        let visibility = self.scope.clone().for_decision();
        // A decided erase whose physical part was interrupted is still decided, and the next turn goes on with it.
        let decided = self.turn(|database| database.submit(request, self.principal, &visibility)).map_err(undelivered)?;
        Decision::of(decided.outcome)
    }

    fn answer(&self, request: &ReadRequest) -> Result<ReadPage, Anomaly> {
        let queries = request.asks.iter().map(continued).collect::<Result<Vec<_>, _>>()?;
        let options = ReadOptions {
            max_page_bytes: request.max_page_bytes,
            witness: if request.record { AnswerWitness::Recorded } else { AnswerWitness::Unasked },
        };
        let read = |database: &mut EmbeddedDatabase| {
            let at = match request.at {
                ReadAt::Head => None,
                ReadAt::Exact(version) => Some(version.0),
                ReadAt::AtLeast(version) => {
                    if database.cut().map_err(storage)?.basis.version() < version { return Err(basis_ahead()); }
                    None
                }
            };
            run_inline(database.read(&queries, at, &self.scope, usize::MAX, options, None))
                .map_err(|suspended| unavailable(&suspended.to_string()))?
                .map_err(storage)?
                .map_err(|refusal| refusal.reason)
        };
        // Only a recorded answer is written, so no other read wakes a follower.
        let read = if request.record { self.turn(read) } else { read(&mut self.shared.database.lock()) }?;
        let observations = read.recorded_answers.into_iter().chain(iter::repeat(None));
        Ok(ReadPage {
            cut: read.cut,
            order_time: read.order_time.map(|time| time.timestamp()),
            answers: read.result.answers.into_iter().zip(observations).map(|(answered, observation)| Ok(Answered {
                def: answered.def,
                answer: answered.answer.carry(|cursor| cursor.encode().map(Continuation::from_bytes), |_| ())?,
                observation,
            })).collect::<Result<_, Anomaly>>()?,
        })
    }

    /// What follows the cursor now, or `None` if nothing does.
    fn followed(&self, follow: &Follow) -> Result<Option<Feed>, Anomaly> {
        let snapshot = self.shared.database.lock().snapshot().map_err(storage)?;
        first_page(&snapshot, follow, &self.scope)
    }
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
        let ChangeCursor::Event { version, .. } = cursor else {
            if through.basis.version() == follow.after { return Ok(None); }
            return Ok(Some(Feed::Page(ChangePage { through, commits })));
        };
        // The limits of a page cut this commit in two. Its rest belongs to the same page.
        (after, end, limits) = (cursor, Some(version.0), ChangeLimits::default());
    }
}

fn join(commits: &mut Vec<ChangeGroup<ChangeEvent>>, groups: Vec<ChangeGroup<ReceiptedChange>>) {
    for ChangeGroup { at, events } in groups {
        let events = events.into_iter().map(|event| ChangeEvent::of_row(event.change, event.replaced));
        match commits.last_mut().filter(|commit| commit.at == at) {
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
    if ask.query.section_after.is_some() {
        return Err(Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(), "A continuation stands beside its query"));
    }
    let section_after = ask.after.as_ref().map(|after| SectionCursor::decode(after.as_bytes())).transpose()?;
    Ok(Query { section_after, ..ask.query.clone() })
}

fn unavailable(message: &str) -> Anomaly { Anomaly::from_code(Kind::Unavailable(UnavailableKind::Unavailable).code(), message) }

fn storage(error: io::Error) -> Anomaly { unavailable(&error.to_string()) }

fn basis_ahead() -> Anomaly { Anomaly::from_code(rtdb_value::errors::BASIS_AHEAD, "The database has not reached the version") }

/// A turn of the register that ended without an answer can still have been written.
fn unsettled(error: io::Error) -> Anomaly { storage(error).with_prior_use_unknown() }

fn undelivered(error: database::SubmitError) -> SubmitError {
    use database::SubmitError as Failure;
    let told = |kind: Kind| Anomaly::from_code(kind.code(), error.to_string());
    match &error {
        Failure::Reserved => SubmitError::NotApplied(told(Kind::Incorrect(IncorrectKind::Invalid))),
        Failure::TooLarge => SubmitError::NotApplied(told(Kind::Busy(BusyKind::ResourceExhausted))),
        Failure::Refused(_) => SubmitError::NotApplied(told(Kind::Unavailable(UnavailableKind::LogUnavailable))),
        Failure::Unknown(_) | Failure::DeclaredLoss(_) | Failure::Withheld { .. } | Failure::Storage(_) => {
            SubmitError::Unknown(told(Kind::Unavailable(UnavailableKind::OutcomeUnknown)))
        }
    }
}

#[async_trait]
impl Database for Session {
    fn id(&self) -> DatabaseId { self.shared.id }

    async fn submit(&self, request: &Submit) -> Result<Decision, SubmitError> { self.decide(request) }

    async fn read(&self, request: &ReadRequest) -> Result<ReadPage, Anomaly> { self.answer(request) }

    async fn changes(&self, follow: &Follow) -> Result<Feed, Anomaly> {
        let mut turned = self.shared.turned.subscribe();
        loop {
            // Before the look, so that a turn during it is not missed.
            turned.mark_unchanged();
            if let Some(feed) = self.followed(follow)? { return Ok(feed); }
            turned.changed().await.map_err(|_| unavailable("The database was closed"))?;
        }
    }

    async fn pin(&self, pin: Pin) -> Result<TimedCut, Anomaly> {
        let Pin { id: client_id, after, until, class } = pin;
        let request = FeedPinRequest { database: self.shared.id, client_id, after, until, class };
        self.turn(|database| database.pin_feed(request, &self.principal, PinTerms::default())).map_err(unsettled)?
    }

    async fn unpin(&self, id: u64) -> Result<(), Anomaly> {
        self.turn(|database| database.release_feed_pin(id, &self.principal)).map_err(unsettled)?
    }

    async fn raise_floor(&self, floor: Version) -> Result<RaisedFloor<TimedCut>, Anomaly> {
        self.turn(|database| database.raise_floor(floor)).map_err(unsettled)?
    }
}
