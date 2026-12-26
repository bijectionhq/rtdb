//! The adapter verbs, transport-free: each takes its decoded request and answers its typed reply.
//!
//! A verb admits the request against its bound database, drives its port, checks the port's answer and renders a
//! domain refusal into the reply's `oneof`. Transport errors are `Status`es carrying `rtdb-error-bin`. The transport
//! only decodes the request and encodes the reply (Pass N §3.3: decode, then port). A cell verb's port is its bound
//! route ([`BoundHeads`], [`BoundLifecycle`]); a data verb's port is the bound data call's method the service passes in.

use acknowledge_step::{Event, Reach, may_acknowledge};
use answer_step::{Met, Next, Progress, handoff_fits, pin_fits, proceed, progress, restore_meets, rose};
use submitted::{Ordered, submit_reply};
use verbs_step::PinFeedDispatch;
use watch_step::{WatchAsk, WatchBounds, WatchVerdict, watch_command};
use rtdb_typed::interest::PlaceFamilyRows;
use rtdb_typed::read::ReadReport;
use rtdb_adapter_api::carried::{self, RestoredForm};
use rtdb_adapter_api::{status::{field_refused, invalid_request_status}, told::field::present};
use rtdb_adapter_api::typed as typed_wire;
use crate::protocol::database::{admit, rebound, to_wire};
use crate::protocol::read_step::{ReadCut, may_leave};
use crate::protocol::release::UnaryAnswer;
use rtdb_auth::AnswerRelease;
use rtdb_database::delivery::cleared::{Cleared, NoErasable};
use std::{collections::{BTreeMap, BTreeSet, HashMap}, future::Future, sync::Arc};

use bytes::Bytes;
use futures::{Stream, StreamExt, stream::BoxStream};
use tonic::Status;

use crate::protocol::decode::cell::{
    DecodedArmedDeadlines, DecodedAttach, DecodedConfirmScopes, DecodedCreate, DecodedDatabaseEnd, DecodedDirectoryDatabase, DecodedDrop, DecodedForkAttachable,
    DecodedFeedPosition, DecodedFiredDeadlines, DecodedFork, DecodedForkFilterOpeningRequest, DecodedGrantRoots, DecodedHeadsRequest, DecodedPoolHeadReplay, DecodedPoolWatch,
    DecodedListForks, DecodedReadSuspension, DecodedRestore, DecodedRestoreChain, DecodedResume, DecodedRouteChanges, DecodedRouteSnapshot, DecodedSealTerminal, DecodedSealsAfter,
    DecodedSuspend, DecodedWriterContinuation, LifecycleDecodeError,
};
use crate::cell::heads::route::{BoundHeads, NodeHeads, OpenedScope};
use crate::cell::lifecycle::{BoundLifecycle, BoundLifecycleReads, LossHoldsOrder, LossHoldsQuestion, Verb as LifecycleVerb};
use crate::protocol::decode::data::{
    DecodedChangesOpen, DecodedFloorRequest, DecodedFootprintRequest, DecodedRead, DecodedSealedChanges, DecodedSealedRead,
    DecodedEraseStatus, DecodedHandoff, DecodedPinFeed, DecodedRaiseFloor, DecodedReleaseFeedPin, FeedCursor, PinFeedOrder, SealedChangeRange, SealedReadDecodeError,
};
use bijection_effects::WallTime;
use rtdb_history::history_pin::{CursorPinCommand, FeedPinRequest};
use rtdb_typed::changes::WriterChangeCursor;
use rtdb_value::{coord::{DatabaseId, Version, WriterEpoch}};

use crate::protocol::{
    APPEND_ENVELOPE, DecodedSubmit, EraseAnswer, EraseStatus, Outcome, PoolFeedSubscription,
    ReadStream, RefusalEffect, RowChangeResponse, SubmitAnswer, SubmitOrder, SubmitResult, Subscription,
    SuspensionRead, Verb, WriteOutcome, WriterBinding,
    change_feed::{ChangeFeedPort, FeedFrame, FeedPage, FeedRead, change_feed_bytes_refusal, changes_read_refusal, feed_read_refusal},
    fields,
    interests::{Admission, AuthorityHandle, InterestId, InterestIndex, KeyedInterest, Target, admission_step::{FeedForm, names_authority, registers, subscribes}, interest_kind},
    proto,
    status::{
        lost_effect,
        FeedPin, RefusalVerbExt as _, WriteRefused, attach_read_evidence, ends_submit_session, feed_refusal, internal_status, limit_exceeded_status, settled_refusal, status_after_handoff,
        status_from_refusal,
    },
    watch::{MAX_WATCH_COMMAND_BYTES, WATCH_FRAME_BYTES, watch_bytes_refusal, watch_resume_bytes},
};

/// A reply and whether the verb handed its request to a mutating port before answering.
pub struct Answered<R> {
    pub reply: R,
    pub handed_off: bool,
}

/// Gives `port` only a request that names the bound database, and says whether the port got it. Any other request is
/// refused as rebound.
async fn at_bound<T, F>(bound: DatabaseId, named: Option<DatabaseId>, port: impl FnOnce() -> F) -> (Outcome<T>, bool)
where
    F: Future<Output = Outcome<T>>,
{
    if named == Some(bound) { (port().await, true) } else { (Err(rebound(bound)), false) }
}

/// [`at_bound`] for a `port` that writes. A call for another database writes nothing.
async fn write_at_bound<T, F>(bound: DatabaseId, named: Option<DatabaseId>, port: impl FnOnce() -> F) -> (WriteOutcome<T>, bool)
where
    F: Future<Output = WriteOutcome<T>>,
{
    if named == Some(bound) { (port().await, true) } else { (Err(WriteRefused::settled(rebound(bound))), false) }
}

/// One admitted submit session, with its fixed writer binding. A submit consumes the session and gives it back only when a
/// later request may follow, so nothing is submitted after a reply or an error that ends it.
pub struct SubmitSession {
    writer: WriterBinding,
}

/// One submit's reply, whether it was handed to the writer, and the session for the next request, if there may be one.
pub struct Submitted {
    pub reply: proto::SubmitReply,
    pub handed_off: bool,
    pub next: Option<SubmitSession>,
}

fn build_submit_reply(
    database: Bytes,
    resolved: Result<SubmitResult, proto::Refusal>,
) -> Result<proto::SubmitReply, Status> {
    use proto::submit_reply::Outcome;
    match resolved {
        Ok(result) => submit_reply(Ordered::Submit, database, result).map_err(|error| status_after_handoff(Verb::Submit, error)),
        Err(refusal) => Ok(proto::SubmitReply {
            database_id: database, outcome: Some(Outcome::Refusal(refusal)), refusal_site: None, refusal_evidence: None,
        }),
    }
}

impl SubmitSession {
    /// The session bound to the writer captured at its admission.
    pub fn new(writer: WriterBinding) -> Self {
        Self { writer }
    }

    /// Answer one submit of the session in request order. The writer confirms the binding at the ordered append.
    pub(crate) async fn submit<F>(
        self,
        request: DecodedSubmit,
        dispatch: impl FnOnce(WriterBinding, SubmitOrder) -> F,
    ) -> Result<Submitted, Status>
    where
        F: Future<Output = SubmitAnswer>,
    {
        use proto::{refusal::Reason, submit_reply::Outcome};
        let database = to_wire(request.database);
        let admitted = admit(self.writer.database, &request.database.0)
            .and_then(|()| request.order.ok_or(Reason::AppendEnvelopeExceeded(proto::Empty {})));
        let after_handoff = admitted.is_ok();
        let (resolved, work) = match admitted {
            Ok(order) => {
                let SubmitAnswer { outcome, work } = dispatch(self.writer, order).await;
                (outcome.map_err(|refused| proto::Refusal::for_write(Verb::Submit, refused)), work)
            }
            Err(reason) => (Err(proto::Refusal::for_verb(Verb::Submit, reason, false)), None),
        };
        let mut reply = build_submit_reply(database, resolved)?;
        if let (Some(Outcome::Refusal(refusal)), Some(work)) = (&mut reply.outcome, work) {
            refusal.work.push(proto::QueryWork {
                submit: Some(proto::SubmitWork {
                    receipt_checks: work.receipt_checks,
                    witness_checks: work.witness_checks,
                    guard_checks: work.guard_checks,
                    mutation_checks: work.mutation_checks,
                }),
                ..Default::default()
            });
        }
        let ends = matches!(&reply.outcome, Some(Outcome::Refusal(refusal)) if ends_submit_session(refusal));
        Ok(Submitted {
            reply,
            handed_off: after_handoff,
            next: (!ends).then_some(self),
        })
    }
}

type ReadBasis = (
    proto::Cut,
    Option<proto::ReadCutEvidence>,
    u32,
    Bytes,
    Option<typed_wire::SpeculativeReadHeader>,
    Option<proto::EdepEvidence>,
);

fn check_read_page_seal(
    cut: &proto::Cut,
    evidence: Option<&proto::ReadCutEvidence>,
    require_cut_evidence: bool,
    strict_scan: bool,
) -> Result<(), Status> {
    fields::read_provenance(cut, evidence, require_cut_evidence)?;
    let has_window = evidence
        .and_then(|evidence| evidence.certificate.as_ref())
        .is_some_and(|certificate| certificate.scan_window.is_some());
    if !verbs_step::strict_scan_certificate_valid(strict_scan, has_window) {
        return Err(internal_status("strict scan is missing its window certificate", RefusalEffect::NotApplied));
    }
    if verbs_step::exact_seal_required(require_cut_evidence, cut.position, strict_scan) {
        fields::seal_kind(evidence.and_then(|evidence| evidence.sealed.as_ref()), proto::SealKind::Exact)?;
    }
    Ok(())
}

fn check_read_page(
    bound: DatabaseId,
    asked: ReadCut,
    query_count: usize,
    report_work: bool,
    require_cut_evidence: bool,
    strict_scan: bool,
    page: &proto::ReadPage,
    basis: &mut Option<ReadBasis>,
) -> Result<(), Status> {
    data::read_page(page, query_count, report_work)?;
    let cut = page.cut.as_ref()
        .ok_or_else(|| internal_status("adapter read is missing its cut", RefusalEffect::NotApplied))?;
    let evidence = page.evidence.as_ref();
    let speculative = page.speculative.as_ref().map(typed_wire::SpeculativeReadHeader::try_from).transpose()
        .map_err(|_| internal_status("invalid speculative read header", RefusalEffect::NotApplied))?;
    if !may_leave(asked, data::page_cut(page)?) {
        return Err(internal_status("adapter read answered at another cut than its request asks", RefusalEffect::NotApplied));
    }
    check_read_page_seal(cut, evidence, require_cut_evidence, strict_scan)?;
    let admitted = basis.get_or_insert_with(|| {
        (cut.clone(), evidence.cloned(), page.register_version, page.register_digest.clone(), speculative, page.edep_evidence.clone())
    });
    if !verbs_step::read_page_basis_matches(
        cut.database_id.as_ref() == bound.0,
        admitted.4 == speculative,
        &admitted.0 == cut,
        admitted.1.as_ref() == evidence,
        admitted.2 == page.register_version,
        admitted.3 == page.register_digest,
        admitted.5 == page.edep_evidence,
    ) {
        return Err(internal_status("adapter read changed its admitted cut or evidence", RefusalEffect::NotApplied));
    }
    Ok(())
}

async fn start_read_stream<F>(
    bound: DatabaseId,
    expected_database: Option<DatabaseId>,
    reader: impl FnOnce(DecodedRead) -> F,
    request: DecodedRead,
) -> Outcome<ReadStream>
where
    F: Future<Output = Outcome<ReadStream>>,
{
    if let Some(database) = expected_database {
        admit(bound, &database.0)?;
    }
    reader(request).await
}

/// The replies of one admitted read on the route bound to `bound`: its pages at one admitted cut, through the
/// terminal page, or one refusal. A malformed request is refused before the route opens anything.
pub(crate) fn read<'a, F>(
    bound: DatabaseId,
    reader: impl FnOnce(DecodedRead) -> F + Send + 'a,
    request: DecodedRead,
) -> Result<impl Stream<Item = Result<proto::ReadReply, Status>> + Send + 'a, Status>
where
    F: Future<Output = Outcome<ReadStream>> + Send + 'a,
{
    use proto::read_reply::Outcome;

    Ok(async_stream::try_stream! {
        let (query_count, expected_database, strict_scan) = (request.query_count, request.database, request.strict_scan());
        let (asked, require_cut_evidence, work) = (ReadCut::from(request.at), request.cut_evidence, request.work.clone());
        let report_work = work.enabled();
        let database_id = to_wire(match expected_database { Some(db) => db, None => bound });
        let reply = |outcome| proto::ReadReply { database_id: database_id.clone(), outcome: Some(outcome) };
        let started = start_read_stream(bound, expected_database, reader, request).await;
        let mut responses = match started {
            Ok(responses) => responses,
            Err(reason) => {
                data::read_refusal(&reason, Some(bound.0.as_slice()))?;
                yield reply(Outcome::Refusal(read_refusal_with_work(Verb::Read, reason, &work)));
                return;
            }
        };
        let mut basis = None;
        loop {
            let response = responses.next().await
                .ok_or_else(|| internal_status("adapter read ended before its terminal chunk", RefusalEffect::NotApplied))?;
            let page = match response {
                Ok(chunk) => chunk,
                Err(reason) => {
                    data::read_refusal(&reason, Some(bound.0.as_slice()))?;
                    yield reply(Outcome::Refusal(read_refusal_with_work(Verb::Read, reason, &work)));
                    break;
                }
            };
            check_read_page(bound, asked, query_count, report_work, require_cut_evidence, strict_scan, &page, &mut basis)?;
            let complete = page.complete;
            crate::protocol::status::observe_read_edep(&work, &page)?;
            yield reply(Outcome::Page(page));
            if verbs_step::read_stream_should_stop(complete, strict_scan) {
                break;
            }
        }
    })
}

/// Whether `next` raised any floor of `previous`: the database's own, or that of a writer incarnation both list.
/// A new incarnation is never a raise (it opens at the floor in force), nor is a floor a new fork lowered.
pub(crate) fn floors_rose(previous: &proto::RestorableFloors, next: &proto::RestorableFloors) -> bool {
    let position = |cut: Option<&proto::Cut>| cut.and_then(|cut| cut.position).unwrap_or(0);
    rose(Some(position(previous.database_floor.as_ref())), position(next.database_floor.as_ref()))
        || next.incarnations.iter().any(|entry| {
            let before = previous.incarnations.iter().find(|before| before.incarnation == entry.incarnation);
            rose(before.map(|before| position(before.floor.as_ref())), position(entry.floor.as_ref()))
        })
}

/// How the event that `through` ends at stands to the one that `after` ends at, for two cursors of one commit.
fn reach(through: &FeedCursor, after: &FeedCursor) -> Reach {
    match (&through.event, &after.event) {
        (None, _) => Reach::Whole,
        (Some(_), None) => Reach::Part,
        (Some(through), Some(after)) => {
            use rtdb_typed::changes::assembly::DeliveryPosition;
            if through.precedes(after) { Reach::Short } else { Reach::Reaches }
        }
    }
}

/// Whether a reader that acknowledged `last` may acknowledge `cursor` once the feed has delivered through `delivered`.
fn acknowledges(cursor: &FeedCursor, last: &FeedCursor, delivered: &FeedCursor, splits: bool) -> bool {
    let event = cursor.event.as_ref()
        .map_or(Event::None, |event| Event::Named { key_is_digest: verbs_step::event_key_is_digest(event.event_key.len()) });
    may_acknowledge(
        cursor.position, event, splits, last.position, reach(cursor, last), delivered.position, reach(delivered, cursor),
    )
}

/// Passive state of the feed: the invalidations of the witnesses that still owe rows, in the order in which they were
/// observed, so that those ready to be delivered are a prefix. A witness leaves the judgment index with its first
/// invalidation ([`InterestIndex::witness_invalidated`]), so an interest has at most one entry here.
#[derive(Default)]
struct PendingInvalidations(BTreeMap<(u64, InterestId), proto::WitnessInvalidated>);

impl PendingInvalidations {
    fn through(&self) -> Option<u64> {
        self.0.last_key_value().map(|(&(position, _), _)| position)
    }

    /// Queues `invalidated`, observed at position `at`.
    fn insert(&mut self, at: u64, invalidated: proto::WitnessInvalidated) {
        self.0.insert((at, invalidated.id), invalidated);
    }

    /// Drops what was queued for an interest that is no longer live, before its id can name another.
    fn keep(&mut self, live: impl Fn(InterestId) -> bool) {
        self.0.retain(|&(_, id), _| live(id));
    }

    fn drain(&mut self, mut ready: impl FnMut(InterestId, u64) -> bool) -> BTreeMap<(u64, InterestId), proto::WitnessInvalidated> {
        let mut delivered = BTreeMap::new();
        while let Some(next) = self.0.first_entry() {
            let &(at, id) = next.key();
            if !ready(id, at) { break; }
            delivered.insert((at, id), next.remove());
        }
        delivered
    }
}

/// One live typed change feed: the Active Object of one Changes stream, bound to `bound` and opened by `open`. It
/// selects over the client's commands (registrations, renewals, unregistrations, half-close), the earliest lapse of an
/// interest's authority, and the database's applied advances, and holds the feed's persistent interest index, each
/// interest under its own authority and charged to `memory`.
///
/// A registration is matched against every batch after the feed's position when it is applied, which its
/// `InterestRegistered` names. Renewal refreshes one handle's authority and keeps its interests and the
/// feed's position. After a registration or an advance the feed reads one page after its position for its interests
/// and pushes it if the position moved, until a read moves nothing; then it waits for the next advance. An interest
/// whose authority lapses unrenewed, or fails its check around a page read, is ended alone with `InterestEnded`, and the
/// page is read again without it. A feed with no interest reads nothing. A refusal or a restore marker ends the feed; a
/// malformed command ends it with an `InvalidRequest` status.
///
/// The feed reads the database's restorable floors when it opens, as its baseline, and again each time the writer
/// raises the floor; when any floor rose over the floors it last read (the database's own, or a writer incarnation's,
/// a retired ancestor's included), it pushes one `RestorableFloorsAdvanced` at its position, sealed and delivered under
/// the live interests whose own authority admits a `RestorableFloors` read, naming them; none admitting, nothing is
/// pushed. Raises between two reads coalesce into one advance carrying the newest floors.
/// Collection can also advance without an applied record. A held feed sends the durable retained floor under the same
/// footprint authority, including a nonzero boundary found when registering an interest.
///
/// A page, the witness invalidations it drains and a restore marker leave as one [`FeedFrame::Released`] batch, under the
/// joint release the page's interests minted after its snapshot.
/// Each floor advance has its own released batch under the admitting interests' footprint permits.
pub fn change_feed<P: ChangeFeedPort>(
    bound: DatabaseId,
    open: DecodedChangesOpen,
    port: Arc<P>,
    commands: impl Stream<Item = Result<proto::ChangesCommand, Status>> + Send + 'static,
    memory: Arc<rtdb_budget::memory::MemoryBudget>,
) -> BoxStream<'static, Result<FeedFrame, Status>> {
    use proto::{changes_command::Command, changes_reply::Outcome as Reply};

    enum Step {
        Command(Option<Result<proto::ChangesCommand, Status>>),
        Lapsed(WallTime),
        Advanced(Outcome<()>),
        FloorRaised(Outcome<u64>),
        RetainedFloorAdvanced(Outcome<proto::RetainedFloor>),
        Read,
    }
    enum Delivery {
        Warning,
        Feed(Option<Result<FeedFrame, Status>>),
    }
    let database_id = to_wire(open.database);
    let reply = move |outcome| proto::ChangesReply { database_id: database_id.clone(), outcome: Some(outcome), relay_witness: None };
    let refused = |pin, reason| Reply::Refusal(feed_refusal(pin, reason));
    let ended = |id, refusal| Reply::Ended(proto::InterestEnded {
        id, refusal: Some(refusal),
    });
    let authority_refused = |handle, reason| Reply::AuthorityRefused(proto::AuthorityRefused {
        handle, refusal: Some(proto::Refusal::for_verb(Verb::Changes, reason, true)),
    });
    let interest_refused = |id, reason, report: &ReadReport| Reply::InterestRefused(proto::InterestRefused {
        id, refusal: Some(changes_read_refusal(reason, report)),
    });
    async_stream::try_stream! {
        if let Err(rebound) = admit(bound, &open.database.0) {
            yield FeedFrame::Control(reply(refused(FeedPin::Unasked, rebound)));
            return;
        }
        let starting = open.starting.clone();
        let mut warning = None;
        let monotonic = port.monotonic();
        let grant = if let Some(id) = open.cursor_pin_id {
            let sent = monotonic.now();
            let command = CursorPinCommand::Enroll {
                after: rtdb_value::coord::Version(starting.position),
                account: match open.cursor_account.as_ref().map(|account| port.cursor_account(account)).transpose() {
                    Ok(account) => account,
                    Err(reason) => {
                        yield FeedFrame::Control(reply(refused(FeedPin::Unasked, reason)));
                        return;
                    }
                },
            };
            match port.update_cursor_pin(id, command).await {
                Ok(grant) => {
                    let remaining = grant.window.warn_at.0.saturating_sub(grant.witnessed_upper.0).max(0);
                    let deadline = sent.saturating_add(std::time::Duration::from_micros(remaining as u64));
                    let pinned = proto::ChangeCursorPin {
                        cursor: Some(starting.clone().into()), expires_at_micros: grant.window.expires.0,
                    };
                    warning = Some((deadline, pinned.clone()));
                    yield FeedFrame::Control(reply(Reply::CursorPinned(pinned)));
                    Some(grant)
                }
                Err(reason) => {
                    yield FeedFrame::Control(reply(refused(FeedPin::Asked, reason)));
                    return;
                }
            }
        } else {
            None
        };
        let feed_reply = reply.clone();
        let pin = if grant.is_some() { FeedPin::Held } else { FeedPin::Unasked };
        let mut feed: BoxStream<'_, Result<FeedFrame, Status>> = async_stream::try_stream! {
        let reply = feed_reply;
        let refused = |reason| refused(pin, reason);
        let mut commands = Box::pin(commands);
        let mut interests = InterestIndex::<P::Authority>::default();
        let mut position = starting.position;
        let mut after_event = starting.event.clone();
        let mut acknowledged = starting;
        // Read before the first page, so each page is served by this head or a later one.
        let holds_nothing_at = if open.holds_nothing {
            match port.applied_head().await {
                Ok(head) => Some(head),
                Err(reason) => {
                    yield FeedFrame::Control(reply(refused(reason)));
                    return;
                }
            }
        } else {
            None
        };
        // The floors the feed last read, the baseline each advance is compared with; `None` when it carries none.
        let mut floors = match port.floors().await {
            Ok(floors) => floors,
            Err(reason) => {
                yield FeedFrame::Control(reply(refused(reason)));
                return;
            }
        };
        let mut retained = match port.retained_floor().await {
            Ok(retained) => retained,
            Err(reason) => {
                yield FeedFrame::Control(reply(refused(reason)));
                return;
            }
        };
        if let Some(baseline) = &retained {
            directory::retained_floor_reply(&open.database.0, baseline)?;
        }
        let mut collection_update = port.retained_floor_advanced(retained.as_ref().map_or(0, |floor| floor.collected_before));
        let mut floor_seen = floors.as_ref().and_then(|floors| floors.database_floor.as_ref()).and_then(|cut| cut.position).unwrap_or(0);
        // A read is owed after a registration or an advance, until one moves the position no further.
        let mut turn = Next::Wait;
        let mut witness_position = position;
        let mut pending_invalidations = PendingInvalidations::default();
        loop {
            let reading = !interests.is_empty();
            let owed = matches!(turn, Next::ReadOn);
            let lapse = interests.next_lapse();
            let witnessed = interests.has_witnesses().then_some(witness_position);
            let witness_wake = interests.next_witness_wake();
            let drain_through = pending_invalidations.through();
            let read = FeedRead {
                interests: &interests, after: position, after_event: after_event.as_ref(), open: &open,
                witness_after: witnessed, holds_nothing_at, drain_through,
            };
            // The branches run after the select, where `try_stream!` sees their `?`.
            let step = tokio::select! {
                biased;
                command = commands.next() => Step::Command(command),
                () = port.lapse(lapse.unwrap_or(WallTime::MAX)), if lapse.is_some() => Step::Lapsed(lapse.unwrap_or(WallTime::MAX)),
                () = port.lapse(witness_wake.unwrap_or(WallTime::MAX)), if reading && !owed && witness_wake.is_some() => Step::Read,
                advanced = &mut collection_update, if reading && retained.is_some() => Step::RetainedFloorAdvanced(advanced),
                () = std::future::ready(()), if reading && owed => Step::Read,
                raised = port.floor_raised(floor_seen), if floors.is_some() => Step::FloorRaised(raised),
                advanced = port.advanced(read, witnessed), if reading && !owed => Step::Advanced(advanced),
            };
            match step {
                Step::Command(None) => break,
                Step::Command(Some(command)) => match command?.command {
                    Some(Command::RegisterInterest(registration)) => {
                        let interest = registration.interest.as_ref()
                            .ok_or_else(|| invalid_request_status("A registration names its interest"))?;
                        let id = present("interest.id", interest.id).map_err(field_refused)?;
                        let after = FeedCursor { position, event: after_event.clone() };
                        let report = ReadReport::default();
                        match register(port.as_ref(), &mut interests, &memory, &registration, interest, &after, &open, &report).await {
                            Ok((lapses_at, lane_cursor)) => {
                                turn = proceed(turn, Met::Registered);
                                yield FeedFrame::Control(reply(Reply::Registered(proto::InterestRegistered {
                                    id, after: position, lapses_at_micros: lapses_at.map(WallTime::as_micros),
                                    after_event: after_event.clone(), lane_cursor,
                                })));
                                if let Some(mut baseline) = retained.clone().filter(|floor| floor.collected_before > 0) {
                                    let delivered = port.retained_floor_for(&mut baseline, &interests, Some(id)).await;
                                    if let Some((ids, release)) = delivered {
                                        yield FeedFrame::Released(Cleared::unerasable(vec![reply(Reply::RetainedFloorAdvanced(proto::RetainedFloorAdvanced {
                                            at: position, retained: Some(baseline), interests: ids,
                                        }))], NoErasable::HistoryFloors), release);
                                    }
                                }
                            }
                            Err(reason) => yield FeedFrame::Control(reply(interest_refused(id, reason, &report))),
                        }
                    }
                    Some(Command::RegisterAuthority(registration)) => {
                        let handle = present("register_authority.handle", registration.handle).map_err(field_refused)?;
                        match set_authority(port.as_ref(), &mut interests, &memory, handle, registration.credential.as_ref(), false).await {
                            Ok(lapses_at_micros) => yield FeedFrame::Control(reply(Reply::AuthorityRegistered(proto::AuthorityRegistered { handle, lapses_at_micros }))),
                            Err(reason) => yield FeedFrame::Control(reply(authority_refused(handle, reason))),
                        }
                    }
                    Some(Command::RenewAuthority(renewal)) => {
                        let handle = present("renew_authority.handle", renewal.handle).map_err(field_refused)?;
                        match set_authority(port.as_ref(), &mut interests, &memory, handle, renewal.credential.as_ref(), true).await {
                            Ok(lapses_at_micros) => yield FeedFrame::Control(reply(Reply::AuthorityRenewed(proto::AuthorityRenewed { handle, lapses_at_micros }))),
                            Err(reason) => yield FeedFrame::Control(reply(authority_refused(handle, reason))),
                        }
                    }
                    Some(Command::UnregisterAuthority(handle)) => {
                        if interests.unregister_authority(handle) {
                            yield FeedFrame::Control(reply(Reply::AuthorityUnregistered(handle)));
                        } else {
                            yield FeedFrame::Control(reply(authority_refused(handle, proto::refusal::Reason::InvalidRequest(Default::default()))));
                        }
                    }
                    Some(Command::Unregister(id)) => {
                        interests.unregister(id);
                        pending_invalidations.keep(|id| interests.target(id).is_some());
                        yield FeedFrame::Control(reply(Reply::Unregistered(id)));
                    }
                    Some(Command::AcknowledgeCursor(cursor)) => {
                        let cursor = FeedCursor::try_from(cursor)?;
                        let (id, grant) = open.cursor_pin_id.zip(grant)
                            .ok_or_else(|| invalid_request_status("A cursor acknowledgement requires a pinned feed"))?;
                        let delivered = FeedCursor { position, event: after_event.clone() };
                        if !acknowledges(&cursor, &acknowledged, &delivered, open.event_limits.is_some()) {
                            Err(invalid_request_status("A cursor acknowledgement must advance through delivered coverage"))?;
                        }
                        let command = CursorPinCommand::Acknowledge {
                            enrollment: grant.enrollment, after: rtdb_value::coord::Version(cursor.position),
                        };
                        match port.update_cursor_pin(id, command).await {
                            Ok(updated) => {
                                if (updated.enrollment, updated.window) != (grant.enrollment, grant.window) {
                                    Err(internal_status("The writer moved the cursor pin to another enrollment", RefusalEffect::NotApplied))?;
                                }
                                acknowledged = cursor.clone();
                                yield FeedFrame::Control(reply(Reply::CursorAcknowledged(cursor.into())));
                            }
                            Err(reason) => {
                                yield FeedFrame::Control(reply(refused(reason)));
                                break;
                            }
                        }
                    }
                    Some(Command::Open(_)) | None => Err(invalid_request_status("A change feed is opened once, by its first command"))?,
                },
                Step::Lapsed(at) => {
                    for handle in interests.lapsed(at) {
                        let reason = proto::refusal::Reason::Unauthorized(Default::default());
                        let refusal = proto::Refusal::for_verb(Verb::Changes, reason, true);
                        let ended_ids = interests.end_authority(handle);
                        pending_invalidations.keep(|id| interests.target(id).is_some());
                        for id in ended_ids {
                            yield FeedFrame::Control(reply(ended(id, refusal.clone())));
                        }
                        yield FeedFrame::Control(reply(Reply::AuthorityEnded(proto::AuthorityEnded { handle, refusal: Some(refusal) })));
                    }
                }
                Step::Advanced(Ok(())) => turn = proceed(turn, Met::WriterAdvanced),
                Step::FloorRaised(Ok(raised)) => {
                    floor_seen = raised;
                    match port.floors().await {
                        Ok(Some(mut next)) => {
                            directory::restorable_floors_reply(&open.database.0, &next)?;
                            let rose = floors.as_ref().is_some_and(|previous| floors_rose(previous, &next));
                            floors = Some(next.clone());
                            let delivered = if rose { port.floors_for(&mut next, &interests).await } else { None };
                            if let Some((ids, release)) = delivered {
                                yield FeedFrame::Released(Cleared::unerasable(vec![reply(Reply::FloorsAdvanced(proto::RestorableFloorsAdvanced {
                                    at: position, floors: Some(next), interests: ids,
                                }))], NoErasable::HistoryFloors), release);
                            }
                        }
                        Ok(None) => floors = None,
                        Err(reason) => {
                            yield FeedFrame::Control(reply(refused(reason)));
                            break;
                        }
                    }
                }
                Step::RetainedFloorAdvanced(Ok(mut next)) => {
                    directory::retained_floor_reply(&open.database.0, &next)?;
                    let seen = retained.as_ref().map_or(0, |floor| floor.collected_before);
                    collection_update = port.retained_floor_advanced(seen.max(next.collected_before));
                    if next.collected_before > seen {
                        let judges = interests.has_witnesses();
                        if judges { interests.require_witness_judgment(); }
                        turn = proceed(turn, Met::FloorRose { judges });
                        retained = Some(next.clone());
                        let delivered = port.retained_floor_for(&mut next, &interests, None).await;
                        if let Some((ids, release)) = delivered {
                            yield FeedFrame::Released(Cleared::unerasable(vec![reply(Reply::RetainedFloorAdvanced(proto::RetainedFloorAdvanced {
                                at: position, retained: Some(next), interests: ids,
                            }))], NoErasable::HistoryFloors), release);
                        }
                    }
                }
                Step::FloorRaised(Err(reason)) | Step::RetainedFloorAdvanced(Err(reason)) | Step::Advanced(Err(reason)) => {
                    yield FeedFrame::Control(reply(refused(reason)));
                    break;
                }
                Step::Read => match port.page(read).await {
                    Ok(FeedPage::AuthorityLapsed(lapsed)) => {
                        turn = proceed(turn, Met::InterestsEnded);
                        for (handle, reason) in lapsed {
                            let refusal = proto::Refusal::for_verb(Verb::Changes, reason, true);
                            let ended_ids = interests.end_authority(handle);
                            pending_invalidations.keep(|id| interests.target(id).is_some());
                            for id in ended_ids {
                                yield FeedFrame::Control(reply(ended(id, refusal.clone())));
                            }
                            yield FeedFrame::Control(reply(Reply::AuthorityEnded(proto::AuthorityEnded { handle, refusal: Some(refusal) })));
                        }
                    }
                    // The page is not delivered: the lapsed interests end, and the page is read again without them.
                    Ok(FeedPage::Lapsed(lapsed)) => {
                        turn = proceed(turn, Met::InterestsEnded);
                        let mut live = 0;
                        for (id, refusal) in lapsed {
                            if interests.unregister(id) {
                                live += 1;
                                yield FeedFrame::Control(reply(ended(id, refusal)));
                            }
                        }
                        pending_invalidations.keep(|id| interests.target(id).is_some());
                        if live == 0 {
                            Err(internal_status("the change feed's port lapsed no live interest", RefusalEffect::NotApplied))?;
                        }
                    }
                    Ok(FeedPage::Waiting) => turn = proceed(turn, Met::Nothing),
                    Ok(FeedPage::Read(answer, advances, release)) => {
                        let (response, closure) = answer.split();
                        let page = match response {
                            RowChangeResponse::Page(page) => page,
                            RowChangeResponse::Restored { cap, at, cap_time_micros } => {
                                // A cursor in [cap, at) receives the marker.
                                if !restore_meets(cap, at, position) {
                                    Err(internal_status("invalid adapter changes restore position", RefusalEffect::NotApplied))?;
                                }
                                let restored = reply(Reply::Restored(carried::restored_message(RestoredForm { cap, at, cap_time: cap_time_micros })));
                                yield FeedFrame::Released(closure.over(vec![restored]), release);
                                break;
                            }
                        };
                        data::change_page(&page, &open, position, after_event.as_ref(), &interests)?;
                        let through = page.through.as_ref().and_then(|cut| cut.position).unwrap_or(position);
                        let ends = FeedCursor { position: through, event: page.through_event.clone() };
                        let cursor = FeedCursor { position, event: after_event.clone() };
                        let progress = progress(position, through, reach(&ends, &cursor), ends.event == cursor.event);
                        if matches!(progress, Progress::Regresses) {
                            Err(internal_status("a change page ends before its cursor", RefusalEffect::NotApplied))?;
                        }
                        let progressed = matches!(progress, Progress::Advances);
                        // The page and the invalidations it drains enter the stream together, under its release.
                        let mut released = Vec::new();
                        if progressed {
                            position = through;
                            after_event = page.through_event.clone();
                            released.push(reply(Reply::Page(page)));
                        }
                        for (id, recheck) in advances.stable {
                            interests.witness_observed(id, recheck);
                        }
                        if let Some(observed) = advances.observed { witness_position = witness_position.max(observed); }
                        let mut delivered = pending_invalidations.drain(|id, observed| {
                            let Some(Target::Witnessed(witness)) = interests.target(id) else { return true; };
                            witness.interest.drained(position, after_event.is_some(), observed)
                        });
                        for mut invalidated in advances.invalidated {
                            fields::outcome_cut(invalidated.observed.as_ref(), &bound.0)?;
                            let id = invalidated.id;
                            let observed = invalidated.observed.as_ref().and_then(|cut| cut.told().ok())
                                .ok_or_else(|| internal_status("a witness advance names no cut", RefusalEffect::NotApplied))?.position;
                            let drained = match interests.target(id) {
                                Some(Target::Witnessed(witness)) => {
                                    invalidated.drains_rows = Some(witness.interest.rows().is_some());
                                    Ok(witness.interest.drained(position, after_event.is_some(), observed))
                                }
                                _ => Err(internal_status("a witness advance names no live witnessed interest", RefusalEffect::NotApplied)),
                            }?;
                            if !interests.witness_invalidated(id) { continue; }
                            if drained {
                                delivered.insert((observed, id), invalidated);
                            } else {
                                pending_invalidations.insert(observed, invalidated);
                            }
                        }
                        turn = proceed(turn, Met::Page {
                            progress, end: open.through, through, whole_commit: after_event.is_none(),
                            draining: pending_invalidations.through().is_some(),
                        });
                        for ((_, id), invalidated) in delivered {
                            if interests.unregister(id) {
                                released.push(reply(Reply::WitnessInvalidated(invalidated)));
                            }
                        }
                        if !released.is_empty() {
                            yield FeedFrame::Released(closure.over(released), release);
                        }
                        // A bounded feed ends at its complete page at the limit, after the invalidations drained there.
                        if matches!(turn, Next::End) {
                            break;
                        }
                    }
                    Err(reason) => {
                        yield FeedFrame::Control(reply(Reply::Refusal(feed_read_refusal(pin, reason, &open.work))));
                        break;
                    }
                },
            }
        }
        }.boxed();
        loop {
            let delivery = if let Some((deadline, _)) = &warning {
                tokio::select! {
                    biased;
                    () = monotonic.sleep_until(*deadline) => Delivery::Warning,
                    next = feed.next() => Delivery::Feed(next),
                }
            } else {
                Delivery::Feed(feed.next().await)
            };
            match delivery {
                Delivery::Warning => {
                    if let Some((_, notice)) = warning.take() {
                        yield FeedFrame::Control(reply(Reply::CursorPinLapsing(notice)));
                    }
                }
                Delivery::Feed(Some(answer)) => {
                    let answer = answer?;
                    if let Some((_, notice)) = &mut warning
                        && let Some(Reply::CursorAcknowledged(cursor)) = answer.control().and_then(|reply| reply.outcome.as_ref())
                    {
                        notice.cursor = Some(cursor.clone());
                    }
                    yield answer;
                }
                Delivery::Feed(None) => break,
            }
        }
    }.boxed()
}

/// What one interest costs its feed beyond its encoded selection, held four times over.
const INTEREST_OVERHEAD: usize = 512;

fn lane_cursor_for_target(target: &Target, id: InterestId) -> Option<proto::ReactionLaneCursor> {
    match target {
        Target::Keyed(keyed) if keyed.rows.binding.is_some() => Some(typed_wire::changes::keyed::lane_cursor_to_wire(&keyed.lane, id)),
        _ => None,
    }
}

fn admit_interest_form<A>(
    open: &DecodedChangesOpen,
    positioned: bool,
    interest: &proto::Interest,
    interests: &InterestIndex<A>,
    id: InterestId,
) -> Outcome<()> {
    // A lane or a witnessed answer is something that its opener holds.
    let form = FeedForm { of_owner: open.owner_scope.is_some(), holds_nothing: open.holds_nothing, positioned };
    if !registers(form, interest_kind(interest.target.as_ref()), interests.target(id).is_some()) {
        return Err(proto::refusal::Reason::InvalidRequest(Default::default()));
    }
    Ok(())
}

/// Registers `interest` in `interests` under the authority `registration` names, admitted by `port`, charged to
/// `memory`; when that authority lapses. A malformed selection is refused `InvalidRequest`, a live id `InvalidRequest`,
/// a registration past the feed's memory `Overloaded{CHANGE_FEED_BYTES}`, and one the port does not admit with its
/// refusal. A refused registration leaves the index as it was.
async fn register<P: ChangeFeedPort>(
    port: &P,
    interests: &mut InterestIndex<P::Authority>,
    memory: &Arc<rtdb_budget::memory::MemoryBudget>,
    registration: &proto::RegisterInterest,
    interest: &proto::Interest,
    after: &FeedCursor,
    open: &DecodedChangesOpen,
    report: &ReadReport,
) -> Outcome<(Option<WallTime>, Option<proto::ReactionLaneCursor>)> {
    use prost::Message as _;
    let invalid = || proto::refusal::Reason::InvalidRequest(Default::default());
    let id = interest.id.ok_or_else(invalid)?;
    let positioned = open.event_limits.is_some();
    admit_interest_form(open, positioned, interest, interests, id)?;
    let bytes = registration.encoded_len();
    if matches!(&interest.target, Some(proto::interest::Target::Selection(_)))
        && bytes > rtdb_index::read_token::READ_ENVELOPE_BYTES
    {
        return Err(proto::refusal::Reason::LimitExceeded(proto::refusal::LimitExceeded {
            kind: proto::refusal::LimitKind::ReadRequestBytes.into(),
            limit: Some(rtdb_index::read_token::READ_ENVELOPE_BYTES as u64),
            feed_item: None,
        }));
    }
    let handle = registration.authority_handle.ok_or_else(invalid)?;
    let admission = interests.admission(handle).ok_or_else(invalid)?;
    let mut charge = memory.try_reserve(4 * (INTEREST_OVERHEAD + bytes)).ok_or_else(change_feed_bytes_refusal)?;
    let reservation = Arc::get_mut(&mut charge).ok_or(proto::refusal::Reason::Internal(proto::Empty {}))?;
    let target = match interest.target.as_ref().ok_or_else(invalid)? {
        proto::interest::Target::HeldAnswer(sealed) => {
            let witness = port.admit_held_witness(admission, sealed, None, positioned, reservation, report).await?;
            Target::Witnessed(witness)
        }
        proto::interest::Target::HeldAnswerWithRecipe(answer) => {
            let witness = port.admit_held_witness(
                admission, &answer.handle, Some(&answer.answer_recipe), positioned, reservation, report,
            ).await?;
            Target::Witnessed(witness)
        }
        other => register_other_target(port, admission, interest, other, after, open, positioned, reservation, report).await?,
    };
    let lapses_at = admission.lapses_at;
    let lane_cursor = lane_cursor_for_target(&target, id);
    interests.register_target(id, target, handle, Some(charge)).map_err(|_| invalid())?;
    Ok((lapses_at, lane_cursor))
}

async fn register_selection_target<P: ChangeFeedPort>(
    port: &P,
    admission: &Admission<P::Authority>,
    interest: &proto::Interest,
    after: &FeedCursor,
    open: &DecodedChangesOpen,
    positioned: bool,
    reservation: &mut rtdb_budget::memory::MemoryReservation,
    report: &ReadReport,
) -> Outcome<Target> {
    let invalid = || proto::refusal::Reason::InvalidRequest(Default::default());
    let selection = fields::interest(interest).and_then(typed_wire::change_selection).map_err(|error| {
        crate::protocol::status::decode_status_refusal(&error).and_then(|refusal| refusal.reason).unwrap_or_else(invalid)
    })?;
    Ok(match selection {
        typed_wire::ChangeSelection::Rows(selection) => {
            port.admit(admission, &selection).await?;
            Target::Selection(selection)
        }
        typed_wire::ChangeSelection::Indexed(_) if !verbs_step::register_indexed_admitted(open.holds_nothing) => return Err(invalid()),
        typed_wire::ChangeSelection::Indexed(selection) => {
            let basis = after.position.saturating_sub(u64::from(after.event.is_some()));
            let witness = port.admit_indexed_selection(admission, selection, basis, positioned, reservation, report).await?;
            Target::Witnessed(witness)
        }
    })
}

async fn register_other_target<P: ChangeFeedPort>(
    port: &P,
    admission: &Admission<P::Authority>,
    interest: &proto::Interest,
    target: &proto::interest::Target,
    after: &FeedCursor,
    open: &DecodedChangesOpen,
    positioned: bool,
    reservation: &mut rtdb_budget::memory::MemoryReservation,
    report: &ReadReport,
) -> Outcome<Target> {
    let invalid = || proto::refusal::Reason::InvalidRequest(Default::default());
    Ok(match target {
        proto::interest::Target::Selection(_) => {
            register_selection_target(port, admission, interest, after, open, positioned, reservation, report).await?
        }
        proto::interest::Target::LatestRows(selection) => {
            let table = typed_wire::table(selection.table.as_ref()).map_err(|_| invalid())?;
            let rows = PlaceFamilyRows::new(table, selection.family.to_vec()).ok_or_else(invalid)?;
            port.admit(admission, rows.selection()).await?;
            Target::LatestRows(rows)
        }
        proto::interest::Target::KeyedRows(selection) => {
            let rows = typed_wire::changes::keyed::keyed_rows(selection).map_err(|_| invalid())?;
            let at = Version(after.position);
            let after = match &after.event {
                Some(event) => WriterChangeCursor::event(at, event.event_key.as_ref().try_into().map_err(|_| invalid())?),
                None => WriterChangeCursor::commit(at),
            };
            let lane = port.admit_keyed(admission, &rows, after).await?;
            let window_bytes = lane.windows().count()
                .saturating_mul(std::mem::size_of::<(rtdb_domain::cell::KeyHashRange, WriterChangeCursor)>());
            reservation.extend(window_bytes.saturating_mul(4))
                .map_err(|_| change_feed_bytes_refusal())?;
            Target::Keyed(KeyedInterest { rows, lane })
        }
        proto::interest::Target::Witnessed(sealed) => {
            Target::Witnessed(port.admit_witness(admission, sealed, positioned, report).await?)
        }
        proto::interest::Target::HeldAnswer(_) | proto::interest::Target::HeldAnswerWithRecipe(_) => return Err(invalid()),
    })
}

/// Admits and charges a credential once. The existing entry is replaced only after successful renewal.
async fn set_authority<P: ChangeFeedPort>(
    port: &P,
    interests: &mut InterestIndex<P::Authority>,
    memory: &Arc<rtdb_budget::memory::MemoryBudget>,
    handle: AuthorityHandle,
    credential: Option<&proto::InterestAuthority>,
    renew: bool,
) -> Outcome<Option<i64>> {
    use prost::Message as _;
    let invalid = || proto::refusal::Reason::InvalidRequest(Default::default());
    let previous = interests.admission(handle);
    if !names_authority(previous.is_some(), renew) {
        return Err(invalid());
    }
    let credential = credential.ok_or_else(invalid)?;
    if !verbs_step::authority_chain_within_limit(credential.capability_chain.len(), rtdb_auth::MAX_CAPABILITY_CHAIN_HEADER_BYTES) {
        return Err(proto::refusal::Reason::LimitExceeded(proto::refusal::LimitExceeded {
            kind: proto::refusal::LimitKind::CapabilityChainBytes.into(),
            limit: Some(rtdb_auth::MAX_CAPABILITY_CHAIN_HEADER_BYTES as u64),
            feed_item: None,
        }));
    }
    let charge = memory.try_reserve(4 * (INTEREST_OVERHEAD + credential.encoded_len())).ok_or_else(change_feed_bytes_refusal)?;
    let admission = port.admit_authority(credential).await?;
    let lapses_at = admission.lapses_at.map(WallTime::as_micros);
    if let Some(previous) = previous {
        let same = port.same_authority(&previous.authority, &admission.authority);
        let renewed = same && interests.renew_authority(handle, admission, Some(charge));
        if !verbs_step::authority_renewal_admitted(same, renewed) {
            return Err(proto::refusal::Reason::Forbidden(proto::Empty {}));
        }
    } else if !interests.register_authority(handle, admission, Some(charge)) {
        return Err(proto::refusal::Reason::Internal(proto::Empty {}));
    }
    Ok(lapses_at)
}

/// The writer handoff on the route bound to `bound`, through the epoch-fenced writer port `hand_off`: it returns the
/// ordered operation's authenticated predecessor epoch and committed handoff, resolving an omitted epoch against that
/// predecessor and claiming its successor.
pub async fn handoff<F>(
    bound: DatabaseId,
    request: DecodedHandoff,
    hand_off: impl FnOnce(Option<WriterEpoch>) -> F,
) -> Result<Answered<proto::HandoffReply>, Status>
where
    F: Future<Output = WriteOutcome<(WriterEpoch, proto::Handoff)>>,
{
    use proto::handoff_reply::Outcome;
    let predecessor = request.predecessor;
    let (handed_off, after_handoff) = write_at_bound(bound, Some(request.database), || hand_off(predecessor)).await;
    let post = |error| status_after_handoff(Verb::Handoff, error);
    let outcome = match handed_off {
        Ok((observed, handoff)) => {
            data::handoff_cut(handoff.cut.as_ref(), &bound.0).map_err(post)?;
            if !handoff_fits(predecessor.map(|epoch| epoch.0), observed.0, handoff.epoch) {
                return Err(internal_status(
                    "adapter handoff did not claim the next epoch",
                    RefusalEffect::MayHaveApplied,
                ));
            }
            Outcome::HandedOff(handoff)
        }
        Err(refused) => Outcome::Refusal(proto::Refusal::for_write(Verb::Handoff, refused)),
    };
    Ok(Answered {
        reply: proto::HandoffReply {
            database_id: to_wire(request.database),
            outcome: Some(outcome),
        },
        handed_off: after_handoff,
    })
}

fn pin_feed_refusal_reason(bound: DatabaseId, dispatch: PinFeedDispatch) -> proto::refusal::Reason {
    match dispatch {
        PinFeedDispatch::OutOfWindow => proto::refusal::Reason::OutOfWindow(proto::refusal::OutOfWindow {
            latest_until_micros: None, earliest_until_micros: None,
        }),
        PinFeedDispatch::InvalidRequest => proto::refusal::Reason::InvalidRequest(Default::default()),
        PinFeedDispatch::Rebound | PinFeedDispatch::Record => rebound(bound),
    }
}

async fn dispatch_pin_feed_order<F>(
    bound: DatabaseId,
    order: PinFeedOrder,
    record: impl FnOnce(FeedPinRequest, rtdb_adapter_api::typed::FeedPinTerms) -> F,
) -> (WriteOutcome<(Version, proto::Cut)>, bool)
where
    F: Future<Output = WriteOutcome<proto::Cut>>,
{
    match order {
        PinFeedOrder::MissingExpiry => (Err(WriteRefused::settled(pin_feed_refusal_reason(bound, verbs_step::pin_feed_dispatch(false, true, false)))), false),
        PinFeedOrder::Unclassed | PinFeedOrder::InvalidSettlement => (Err(WriteRefused::settled(pin_feed_refusal_reason(bound, verbs_step::pin_feed_dispatch(false, false, true)))), false),
        PinFeedOrder::UnboundDatabase => (Err(WriteRefused::settled(rebound(bound))), false),
        PinFeedOrder::Record(hold, settlement) => {
            let (cut, handed_off) = write_at_bound(bound, Some(hold.database), || record(hold, settlement)).await;
            (cut.map(|cut| (hold.after, cut)), handed_off)
        }
    }
}

/// Records a feed pin on the admitted log and returns its applied cut, which follows the cursor.
/// The pin expires once the folded keeper-witnessed lower bound reaches its deadline.
pub async fn pin_feed<F>(
    bound: DatabaseId,
    request: DecodedPinFeed,
    record: impl FnOnce(FeedPinRequest, rtdb_adapter_api::typed::FeedPinTerms) -> F,
) -> Result<Answered<proto::PinFeedReply>, Status>
where
    F: Future<Output = WriteOutcome<proto::Cut>>,
{
    use proto::pin_feed_reply::Outcome;
    let (recorded, after_handoff) = dispatch_pin_feed_order(bound, request.order, record).await;
    let post = |error| status_after_handoff(Verb::PinFeed, error);
    let outcome = match recorded {
        Ok((after, cut)) => {
            fields::outcome_cut(Some(&cut), &bound.0).map_err(post)?;
            if !cut.position.is_some_and(|at| pin_fits(after.0, at)) {
                return Err(internal_status(
                    "adapter feed pin did not follow its cursor",
                    RefusalEffect::MayHaveApplied,
                ));
            }
            Outcome::Recorded(cut)
        }
        Err(refused) => Outcome::Refusal(proto::Refusal::for_write(Verb::PinFeed, refused)),
    };
    Ok(Answered {
        reply: proto::PinFeedReply {
            database_id: request.reply_id,
            outcome: Some(outcome),
            clock_bounds: None,
        },
        handed_off: after_handoff,
    })
}

/// Releases the caller's feed pin in the bound database. An absent pin succeeds.
pub async fn release_feed_pin<F>(
    bound: DatabaseId,
    request: DecodedReleaseFeedPin,
    release: impl FnOnce(u64) -> F,
) -> Result<Answered<proto::ReleaseFeedPinReply>, Status>
where
    F: Future<Output = WriteOutcome<()>>,
{
    use proto::release_feed_pin_reply::Outcome;
    let (outcome, after_handoff) = write_at_bound(bound, request.database, || release(request.pin_id)).await;
    let outcome = match outcome {
        Ok(()) => Outcome::Released(proto::Empty {}),
        Err(refused) => Outcome::Refusal(proto::Refusal::for_write(Verb::ReleaseFeedPin, refused)),
    };
    Ok(Answered {
        reply: proto::ReleaseFeedPinReply { database_id: request.reply_id, outcome: Some(outcome) },
        handed_off: after_handoff,
    })
}

/// The bound database's pin register (R45 `ReadPinRegister`): each class's budget and its live members, and each quota
/// account the request names with its live members, in request order, with the evidence of the cut they were counted at.
/// It changes nothing, so a refusal never applied
/// anything; a body naming another database is refused as rebound, and an account with no holder is an invalid request.
pub async fn read_pin_register<F>(
    bound: DatabaseId,
    request: &proto::ReadPinRegisterRequest,
    read: impl FnOnce(Vec<rtdb_adapter_api::typed::FeedPinAccount>) -> F,
) -> Result<proto::ReadPinRegisterReply, Status>
where
    F: Future<Output = Outcome<(proto::PinRegister, proto::AnswerEvidence)>>,
{
    use proto::read_pin_register_reply::Outcome;
    let accounts = rtdb_adapter_api::typed::pin_register_accounts(request)?;
    let (answered, _) = at_bound(bound, DatabaseId::from_slice(&request.database_id), || read(accounts)).await;
    let (outcome, evidence) = match answered {
        Ok((register, evidence)) => (Outcome::Register(register), Some(evidence)),
        Err(reason) => (Outcome::Refusal(proto::Refusal::for_verb(Verb::ReadPinRegister, reason, false)), None),
    };
    Ok(proto::ReadPinRegisterReply { database_id: request.database_id.clone(), outcome: Some(outcome), evidence })
}

/// The status of an erase a typed submit recorded, which `status` reads: whether the erase the id names is purged, and
/// its purge receipt. A malformed id is refused InvalidRequest, and one naming a position not yet applied NoDecision.
/// One that names history from before the database's birth is answered for the ancestor that issued it, with the signed births
/// that lead there. It is refused ErasureIssuedByAncestor where nothing kept speaks for it, or a birth is gone.
pub async fn erase_status<F>(
    bound: DatabaseId,
    request: DecodedEraseStatus,
    status: impl FnOnce(DecodedEraseStatus) -> F,
) -> Result<proto::EraseStatusReply, Status>
where
    F: Future<Output = Outcome<EraseAnswer>>,
{
    use proto::erase_status_reply::Outcome;
    let database_id = to_wire(request.database);
    let (mut held_losses, mut holds, mut issuer_lineage) = (None, None, Vec::new());
    let (answered, _) = at_bound(bound, Some(request.database), || status(request)).await;
    let outcome = match answered {
        Ok(answer) => {
            (held_losses, holds, issuer_lineage) = (answer.held_losses, answer.holds, answer.issuer_lineage);
            match answer.status {
                EraseStatus::Pending(pending) => Outcome::Pending(pending),
                EraseStatus::Unproven(unproven) => Outcome::Unproven(unproven),
                EraseStatus::Purged(receipt) => Outcome::Purged(receipt),
                EraseStatus::Retired(receipt) => Outcome::Retired(receipt),
            }
        }
        Err(reason) => Outcome::Refusal(proto::Refusal::for_verb(Verb::EraseStatus, reason, false)),
    };
    Ok(proto::EraseStatusReply { database_id, outcome: Some(outcome), held_losses, holds, issuer_lineage })
}

/// A raise of the bound database's history floor, which `raise` records and answers sealed: where it went, the floor in
/// force after it, and what clamped it. A refusal once admitted may have raised the floor.
pub async fn raise_floor<F>(
    bound: DatabaseId,
    request: DecodedRaiseFloor,
    raise: impl FnOnce(Version) -> F,
) -> Result<proto::RaiseFloorReply, Status>
where
    F: Future<Output = WriteOutcome<proto::RaisedFloor>>,
{
    use proto::raise_floor_reply::Outcome;
    let database_id = to_wire(request.database);
    let (answered, _) = write_at_bound(bound, Some(request.database), || raise(request.floor)).await;
    let outcome = match answered {
        Ok(raised) => {
            data::raised_floor(request, &raised)?;
            Outcome::Raised(raised)
        }
        Err(refused) => Outcome::Refusal(proto::Refusal::for_write(Verb::RaiseFloor, refused)),
    };
    Ok(proto::RaiseFloorReply { database_id, outcome: Some(outcome) })
}

pub async fn heads(backend: &BoundHeads, request: proto::HeadsRequest) -> Result<UnaryAnswer<proto::HeadsReply>, Status> {
    use proto::heads_reply::Outcome;
    let decoded = DecodedHeadsRequest::try_from(&request)?;
    let answer = backend.heads(decoded).await;
    directory::head_evidence(&request, answer.reply(), backend.frame_facts())?;
    Ok(answer.map(|heads| proto::HeadsReply { outcome: Some(Outcome::Read(proto::HeadsRead { heads })) }))
}

pub async fn retained_floor(
    backend: &BoundHeads, request: proto::RetainedFloorRequest,
) -> Result<UnaryAnswer<proto::RetainedFloorReply>, Status> {
    use proto::retained_floor_reply::Outcome;
    let database_id = request.database_id.clone();
    let reply = |outcome| proto::RetainedFloorReply { database_id: database_id.clone(), outcome: Some(outcome) };
    let refused = |reason| UnaryAnswer::refused(reply(Outcome::Refusal(proto::Refusal::for_verb(Verb::RetainedFloor, reason, true))));
    if let Err(reason) = backend.footprint_right() { return Ok(refused(reason)); }
    let DecodedFloorRequest(database) = DecodedFloorRequest::try_from(request)?;
    Ok(match backend.retained_floor(database).await {
        Ok((retained, release)) => {
            directory::retained_floor_reply(&database_id, &retained)?;
            UnaryAnswer::cleared(Cleared::unerasable(reply(Outcome::Retained(retained)), NoErasable::HistoryFloors), release)
        }
        Err(reason) => refused(reason),
    })
}

pub async fn retained_footprint(
    backend: &BoundHeads, request: proto::RetainedFootprintRequest,
) -> Result<UnaryAnswer<proto::RetainedFootprintReply>, Status> {
    use proto::retained_footprint_reply::Outcome;
    if request.databases.is_empty() {
        let outcome = match backend.footprint_right() {
            Ok(()) => Outcome::Read(proto::RetainedFootprints::default()),
            Err(reason) => Outcome::Refusal(proto::Refusal::for_verb(Verb::RetainedFootprint, reason, true)),
        };
        return Ok(UnaryAnswer::refused(proto::RetainedFootprintReply { outcome: Some(outcome) }));
    }
    let DecodedFootprintRequest(queries) = DecodedFootprintRequest::try_from(&request)?;
    let answer = backend.retained_footprint(queries).await;
    directory::footprint_reply(&request, answer.reply())?;
    Ok(answer.map(|databases| proto::RetainedFootprintReply {
        outcome: Some(Outcome::Read(proto::RetainedFootprints { databases })),
    }))
}

pub async fn serving_scope(
    backend: &BoundHeads,
    request: proto::ServingScopeRequest,
    coverage: Option<&dyn rtdb_adapter_api::evidence::recovery_certificate::CellCoverageRead>,
) -> Result<UnaryAnswer<proto::ServingScopeReply>, Status> {
    use proto::serving_scope_reply::Outcome;
    let DecodedDirectoryDatabase(database) = DecodedDirectoryDatabase::try_from(request)?;
    let database_id = Bytes::copy_from_slice(&database.0);
    let mut reply = match backend.opened_scope(database).await {
        Ok(OpenedScope { scope, class, birth, audience_salt }) => {
            fields::serving_scope_reply(Some(&scope), &database_id)?;
            proto::ServingScopeReply {
                database_id, outcome: Some(Outcome::Scope(scope)), recovery_coverage: None, class: Some(class.into()), birth,
                audience_salt,
            }
        }
        Err(reason) => directory::refused_scope(database_id, Verb::ServingScope, reason),
    };
    directory::attach_recovery_coverage(coverage, std::slice::from_mut(&mut reply)).await;
    directory::release_scope(backend, reply, Verb::ServingScope).await
}

/// Whether the writer that serves a database continues the one that the caller knew.
pub async fn writer_continuation(
    backend: &BoundHeads, request: proto::WriterContinuationRequest,
) -> Result<UnaryAnswer<proto::WriterContinuationReply>, Status> {
    use proto::writer_continuation_reply::{Broken, Outcome, broken::Cause};
    use rtdb_cell_records::standing::continuation::{Break, Continuation};

    let asked = DecodedWriterContinuation::try_from(request)?;
    let database_id = Bytes::copy_from_slice(asked.scope.database_id.0.as_bytes());
    let database = DatabaseId(*asked.scope.database_id.0.as_bytes());
    let reply = |outcome| proto::WriterContinuationReply { database_id: database_id.clone(), outcome: Some(outcome) };
    let refused = |reason| UnaryAnswer::refused(reply(Outcome::Refusal(proto::Refusal::for_verb(Verb::WriterContinuation, reason, true))));
    let (scope, continuation) = match backend.writer_continuation(asked).await {
        Ok(answer) => answer,
        Err(reason) => return Ok(refused(reason)),
    };
    let release = match backend.release_scope(database, &scope).await {
        Ok(release) => release,
        Err(reason) => return Ok(refused(reason)),
    };
    let broken = |cause: Cause| Outcome::Broken(Broken { cause: cause.into() });
    let outcome = match continuation {
        Continuation::Current => Outcome::Current(scope),
        Continuation::Continued => Outcome::Continued(scope),
        Continuation::Broken(Break::Retired) => broken(Cause::Retired),
        Continuation::Broken(Break::Restored) => broken(Cause::Restored),
        Continuation::Ahead => {
            return Ok(refused(proto::refusal::Reason::WriterEpochStale(proto::refusal::WriterEpochStale { current_scope: Some(scope) })));
        }
    };
    Ok(UnaryAnswer::cleared(Cleared::unerasable(reply(outcome), NoErasable::Directory), release))
}

/// Where one database lives: its pool and RTDB's route generation (round 28 G3).
pub async fn database_route(
    backend: &BoundHeads,
    request: proto::RouteRequest,
) -> Result<UnaryAnswer<proto::RouteReply>, Status> {
    use proto::route_reply::Outcome;
    let asked = crate::protocol::decode::cell::DecodedRoute::try_from(request)?;
    let database_id = Bytes::copy_from_slice(&asked.database.0);
    Ok(UnaryAnswer::from_unerasable(backend.route(asked).await, NoErasable::Directory, |answer| {
        let outcome = match answer {
            Ok(outcome) => outcome,
            Err(reason) => Outcome::Refusal(proto::Refusal::for_verb(Verb::Route, reason, true)),
        };
        proto::RouteReply { database_id, outcome: Some(outcome) }
    }))
}

/// Whether a reserved fork can still be attached.
pub async fn fork_attachable(
    backend: &BoundHeads,
    request: proto::ForkAttachableRequest,
) -> Result<UnaryAnswer<proto::ForkAttachableReply>, Status> {
    use proto::fork_attachable_reply::Outcome;
    let asked = DecodedForkAttachable::try_from(request)?;
    let database_id = Bytes::copy_from_slice(&asked.database.0);
    Ok(UnaryAnswer::from_unerasable(backend.fork_attachable(asked).await, NoErasable::Directory, |answer| {
        let outcome = match answer {
            Ok(state) => Outcome::State(state as i32),
            Err(reason) => Outcome::Refusal(proto::Refusal::for_verb(Verb::ForkAttachable, reason, true)),
        };
        proto::ForkAttachableReply { database_id, outcome: Some(outcome) }
    }))
}

/// What the pool that answers states of how a database ended.
pub async fn database_end(
    backend: &BoundHeads,
    request: proto::DatabaseEndRequest,
) -> Result<UnaryAnswer<proto::DatabaseEndReply>, Status> {
    use proto::database_end_reply::Outcome;
    let asked = DecodedDatabaseEnd::try_from(request)?;
    let database_id = Bytes::copy_from_slice(&asked.database.0);
    Ok(UnaryAnswer::from_unerasable(backend.database_end(asked).await, NoErasable::Directory, |answer| {
        let outcome = match answer {
            Ok(Some(statement)) => Outcome::Statement(statement),
            Ok(None) => Outcome::NotEnded(proto::Empty {}),
            Err(reason) => Outcome::Refusal(proto::Refusal::for_verb(Verb::DatabaseEnd, reason, true)),
        };
        proto::DatabaseEndReply { database_id, outcome: Some(outcome) }
    }))
}

/// The serving pool's limits and headroom (round 28 converged item 3).
pub async fn pool_envelope(
    backend: &BoundHeads,
    _request: proto::PoolEnvelopeRequest,
) -> Result<proto::PoolEnvelopeReply, Status> {
    use proto::pool_envelope_reply::Outcome;
    let outcome = match backend.pool_envelope().await {
        Ok(envelope) => Outcome::Envelope(envelope),
        Err(reason) => Outcome::Refusal(proto::Refusal::for_verb(Verb::PoolEnvelope, reason, true)),
    };
    Ok(proto::PoolEnvelopeReply { outcome: Some(outcome) })
}


/// One pool's route changes after an exclusive pool-local cursor (`rtdb.cell.v1` `RouteChanges`, wave 46 R14).
pub async fn route_changes(
    backend: &BoundHeads, request: proto::RouteChangesRequest,
) -> Result<UnaryAnswer<proto::RouteChangesReply>, Status> {
    use proto::route_changes_reply::Outcome;
    let decoded = DecodedRouteChanges::try_from(request)?;
    Ok(UnaryAnswer::from_unerasable(backend.route_changes(decoded).await, NoErasable::Directory, |answer| {
        let outcome = match answer {
            Ok(outcome) => outcome,
            Err(reason) => Outcome::Refusal(proto::Refusal::for_verb(Verb::RouteChanges, reason, true)),
        };
        proto::RouteChangesReply { outcome: Some(outcome) }
    }))
}

/// One page of routes in the selected pool (`rtdb.cell.v1` `RouteSnapshot`, wave 46 R14).
pub async fn route_snapshot(
    backend: &BoundHeads, request: proto::RouteSnapshotRequest,
) -> Result<UnaryAnswer<proto::RouteSnapshotReply>, Status> {
    use proto::route_snapshot_reply::Outcome;
    let decoded = DecodedRouteSnapshot::try_from(request)?;
    Ok(UnaryAnswer::from_unerasable(backend.route_snapshot(decoded).await, NoErasable::Directory, |answer| {
        let outcome = match answer {
            Ok(page) => Outcome::Page(page),
            Err(reason) => Outcome::Refusal(proto::Refusal::for_verb(Verb::RouteSnapshot, reason, true)),
        };
        proto::RouteSnapshotReply { outcome: Some(outcome) }
    }))
}

pub async fn confirm_scopes(
    backend: &BoundHeads, request: proto::ConfirmScopesRequest,
    coverage: Option<&dyn rtdb_adapter_api::evidence::recovery_certificate::CellCoverageRead>,
) -> Result<UnaryAnswer<proto::ConfirmScopesReply>, Status> {
    use proto::serving_scope_reply::Outcome;

    let DecodedConfirmScopes(databases) = DecodedConfirmScopes::try_from(request)?;
    let mut scopes = futures::stream::iter(databases)
        .map(|database| async move {
            let database_id = Bytes::copy_from_slice(&database.0);
            Ok(match backend.classed_scope(database).await {
                Ok((scope, class)) => {
                    fields::serving_scope_reply(Some(&scope), &database_id)?;
                    proto::ServingScopeReply {
                        database_id, outcome: Some(Outcome::Scope(scope)), recovery_coverage: None, class: Some(class.into()), birth: None,
                        audience_salt: None,
                    }
                }
                Err(reason) => directory::refused_scope(database_id, Verb::ConfirmScopes, reason),
            })
        })
        .buffered(32)
        .collect::<Vec<Result<_, Status>>>()
        .await
        .into_iter().collect::<Result<Vec<_>, _>>()?;
    directory::attach_recovery_coverage(coverage, &mut scopes).await;
    let entries = futures::stream::iter(scopes)
        .map(|scope| directory::release_scope(backend, scope, Verb::ConfirmScopes))
        .buffered(32)
        .collect::<Vec<_>>().await.into_iter().collect::<Result<Vec<_>, Status>>()?;
    Ok(UnaryAnswer::batch(entries).map(|scopes| proto::ConfirmScopesReply { scopes }))
}

pub async fn seals_after(
    backend: &BoundHeads, request: proto::SealsAfterRequest,
) -> Result<UnaryAnswer<proto::SealsAfterReply>, Status> {
    use proto::seals_after_reply::Outcome;
    let decoded = DecodedSealsAfter::try_from(request)?;
    Ok(UnaryAnswer::from_unerasable(backend.seals_after(decoded).await, NoErasable::Directory, |answer| {
        let outcome = match answer {
            Ok(page) => Outcome::Page(page),
            Err(reason) => Outcome::Refusal(proto::Refusal::for_verb(Verb::SealsAfter, reason, true)),
        };
        proto::SealsAfterReply { outcome: Some(outcome) }
    }))
}

pub async fn restore_chain(
    backend: &BoundHeads, request: proto::RestoreChainRequest,
) -> Result<UnaryAnswer<proto::RestoreChainReply>, Status> {
    use proto::restore_chain_reply::Outcome;
    let decoded = DecodedRestoreChain::try_from(request)?;
    let result = backend.restore_chain(decoded).await;
    if let Ok((page, _)) = &result {
        directory::restore_chain_reply(decoded, page, backend.frame_facts())?;
    }
    Ok(UnaryAnswer::from_unerasable(result, NoErasable::Directory, |answer| {
        let outcome = match answer {
            Ok(page) => Outcome::Page(page),
            Err(reason) => Outcome::Refusal(proto::Refusal::for_verb(Verb::RestoreChain, reason, true)),
        };
        proto::RestoreChainReply { outcome: Some(outcome) }
    }))
}

pub async fn sealed_changes(
    backend: &BoundHeads, request: proto::SealedChangesRequest,
) -> Result<UnaryAnswer<proto::SealedChangesReply>, Status> {
    let decoded = DecodedSealedChanges::try_from(request)?;
    let (range, report) = (decoded.range, decoded.work.clone());
    let answer = backend.sealed_changes(decoded).await;
    sealed_changes_reply(range, &report, answer)
}

fn check_sealed_rows_page(
    page: &proto::RowChangePage,
    request: SealedChangeRange,
    interests: &InterestIndex,
) -> Result<(), Status> {
    if !verbs_step::sealed_rows_page_admitted(request.indexed) {
        return Err(internal_status("missing indexed registry frontier", RefusalEffect::NotApplied));
    }
    directory::sealed_change_page(page, request, interests)
}

fn check_sealed_restore_meets(cap: u64, at: u64, after: u64) -> Result<(), Status> {
    if !restore_meets(cap, at, after) {
        return Err(internal_status("invalid adapter changes restore position", RefusalEffect::NotApplied));
    }
    Ok(())
}

fn finish_sealed_changes_reply(
    database_id: Bytes,
    outcome: proto::sealed_changes_reply::Outcome,
    release: Option<(Cleared<()>, AnswerRelease)>,
) -> UnaryAnswer<proto::SealedChangesReply> {
    let reply = proto::SealedChangesReply { database_id, outcome: Some(outcome) };
    match release {
        Some((closure, release)) => UnaryAnswer::cleared(closure.over(reply), release),
        None => UnaryAnswer::refused(reply),
    }
}

/// A sealed-changes answer as its reply, checked against the request: a page under an Exact seal of its cut, or the
/// marker of the restore the cursor sits in, each released by the release its read minted; or a refusal with the erase that
/// `report` observed.
pub(crate) fn sealed_changes_reply(
    request: SealedChangeRange, report: &ReadReport, answer: Outcome<(Cleared<crate::protocol::SealedChangeResponse>, InterestIndex, AnswerRelease)>,
) -> Result<UnaryAnswer<proto::SealedChangesReply>, Status> {
    use crate::protocol::SealedChangeResponse;
    use proto::sealed_changes_reply::Outcome;
    let database_id = to_wire(request.database);
    let answer = answer.map(|(response, interests, release)| {
        let (response, closure) = response.split();
        (response, interests, (closure, release))
    });
    let (outcome, release) = match answer {
        Ok((SealedChangeResponse::Rows(RowChangeResponse::Page(page)), interests, release)) => {
            check_sealed_rows_page(&page, request, &interests)?;
            (Outcome::Page(page), Some(release))
        }
        Ok((SealedChangeResponse::Indexed(page), interests, release)) => {
            directory::indexed_sealed_change_page(&page, request, &interests)?;
            (Outcome::IndexedPage(page), Some(release))
        }
        Ok((SealedChangeResponse::RegistryChanged(terminal), interests, release)) => {
            directory::sealed_registry_changed(&terminal, request, &interests)?;
            (Outcome::RegistryChanged(terminal), Some(release))
        }
        Ok((SealedChangeResponse::Rows(RowChangeResponse::Restored { cap, at, cap_time_micros }), _, release)) => {
            check_sealed_restore_meets(cap, at, request.after)?;
            (Outcome::Restored(carried::restored_message(RestoredForm { cap, at, cap_time: cap_time_micros })), Some(release))
        }
        Err(reason) => (Outcome::Refusal(read_refusal_with_work(Verb::SealedChanges, reason, report)), None),
    };
    Ok(finish_sealed_changes_reply(database_id, outcome, release))
}

pub async fn sealed_read(
    backend: &BoundHeads, request: proto::SealedReadRequest, report: &rtdb_typed::read::ReadReport,
) -> Result<UnaryAnswer<proto::SealedReadReply>, Status> {
    use proto::sealed_read_reply::Outcome;
    let continues = typed_wire::continues(&request.queries);
    let (database, result, work) = match DecodedSealedRead::try_from(request) {
        Ok(mut decoded) => {
            decoded.work = report.clone();
            let (database, at, queries, work) = (decoded.database, decoded.at, decoded.queries.len(), decoded.work.clone());
            let result = backend.sealed_read(decoded).await;
            if let Ok((page, _)) = &result {
                directory::sealed_read_page(page.value(), &database.0, at, queries, work.enabled())?;
            }
            (database, result, work)
        }
        Err(SealedReadDecodeError::Malformed(status)) => return Err(status),
        Err(SealedReadDecodeError::InvalidPredicate(database, cause)) => (
            database, Err(proto::refusal::Reason::InvalidPredicate(cause)), Default::default(),
        ),
    };
    let database_id = Bytes::copy_from_slice(&database.0);
    let result = result.map_err(|reason| crate::protocol::continuation::told_reason(continues, reason, &work));
    Ok(match result {
        Ok((page, release)) => {
            let (page, closure) = page.split();
            UnaryAnswer::cleared(closure.over(proto::SealedReadReply { database_id, outcome: Some(Outcome::Page(page)) }), release)
        }
        Err(reason) => UnaryAnswer::refused(proto::SealedReadReply {
            database_id, outcome: Some(Outcome::Refusal(read_refusal_with_work(Verb::SealedRead, reason, &work))),
        }),
    })
}

pub(crate) fn read_refusal_with_work(
    verb: Verb, reason: proto::refusal::Reason, work: &rtdb_typed::read::ReadReport,
) -> proto::Refusal {
    let mut refusal = proto::Refusal::for_verb(verb, reason, true);
    refusal.work = work.refused().iter().map(crate::protocol::pages::query_work).collect();
    if let Err(error) = attach_read_evidence(&mut refusal, work.evidence()) {
        return proto::Refusal::for_verb(verb, crate::protocol::status::reason_for_anomaly(&error), true);
    }
    refusal
}

pub async fn fork_filter_opening(
    backend: &BoundHeads, request: proto::ForkFilterOpeningRequest,
) -> Result<UnaryAnswer<proto::ForkFilterOpeningReply>, Status> {
    use proto::fork_filter_opening_reply::Outcome;
    let request = DecodedForkFilterOpeningRequest::try_from(request)?;
    Ok(UnaryAnswer::from_unerasable(backend.fork_filter_opening(request.child_database_id).await, NoErasable::ForkFilter, |answer| {
        let outcome = match answer {
            Ok(opening) => Outcome::Opening(opening),
            Err(reason) => Outcome::Refusal(proto::Refusal::for_verb(Verb::ForkFilterOpening, reason, true)),
        };
        proto::ForkFilterOpeningReply { outcome: Some(outcome) }
    }))
}

pub async fn feed_position(
    backend: &BoundHeads, request: proto::FeedPositionRequest,
) -> Result<UnaryAnswer<proto::FeedPositionReply>, Status> {
    use proto::feed_position_reply::Outcome;
    let decoded = DecodedFeedPosition::try_from(request)?;
    Ok(UnaryAnswer::from_unerasable(backend.feed_position(decoded).await, NoErasable::Directory, |answer| {
        let outcome = match answer {
            Ok(position) => Outcome::Position(position),
            Err(reason) => Outcome::Refusal(proto::Refusal::for_verb(Verb::FeedPosition, reason, true)),
        };
        proto::FeedPositionReply { outcome: Some(outcome) }
    }))
}

/// The node's public root set, for any caller.
pub fn grant_roots(heads: &NodeHeads, request: &proto::GrantRootsRequest) -> Result<proto::GrantRootsReply, Status> {
    use proto::grant_roots_reply::Outcome;
    let DecodedGrantRoots(pool) = DecodedGrantRoots::try_from(request)?;
    let outcome = match heads.grant_roots(&pool) {
        Ok(roots) => Outcome::Roots(roots),
        Err(reason) => Outcome::Refusal(proto::Refusal::for_verb(Verb::GrantRoots, reason, true)),
    };
    Ok(proto::GrantRootsReply { outcome: Some(outcome) })
}

/// The contracts advertised by the release and negotiated by each Data RPC.
#[allow(clippy::expect_used, clippy::indexing_slicing, reason = "The release manifest is compiled in, and a bad one must stop the server.")]
pub(crate) fn data_features() -> &'static [String] {
    static FEATURES: std::sync::OnceLock<Vec<String>> = std::sync::OnceLock::new();
    FEATURES.get_or_init(|| {
        let manifest: serde_json::Value = serde_json::from_str(include_str!(concat!(
            env!("CARGO_MANIFEST_DIR"), "/../../release/capabilities.json"
        ))).expect("valid release capabilities");
        serde_json::from_value(manifest["features"].clone()).expect("release capability names")
    })
}

pub(crate) fn advertises_home_unit_prefix() -> bool {
    data_features().iter().any(|name| name == "units.home-prefix")
}

/// The RTDB commit compiled into this process, empty when its build did not supply one.
pub(crate) fn served_revision() -> &'static str {
    option_env!("RTDB_REVISION").unwrap_or_default()
}

/// The adapter's limits and advertised contracts.
pub fn capabilities() -> proto::Capabilities {
    proto::Capabilities {
        append_envelope: Some(APPEND_ENVELOPE),
        max_row_deadlines: rtdb_history::row_deadline::MAX_ROW_DEADLINES as u32,
        revision: served_revision().into(),
        features: data_features().to_vec(),
        home_unit_prefix: advertises_home_unit_prefix().then_some(rtdb_value::unit_digest::HOME_UNIT_PREFIX),
        logkeeper_revision: option_env!("RTDB_LOGKEEPER_REVISION").unwrap_or_default().into(),
    }
}

pub async fn pool_watch(
    backend: &BoundHeads,
    request: proto::PoolWatchRequest,
) -> Result<UnaryAnswer<proto::PoolWatchReply>, Status> {
    let decoded = DecodedPoolWatch::try_from(request)?;
    Ok(UnaryAnswer::from_read(backend.pool_watch(decoded).await, pool_watch_reply))
}

pub async fn pool_head_replay(
    backend: &BoundHeads, request: proto::PoolHeadReplayRequest,
) -> Result<UnaryAnswer<proto::PoolHeadReplayReply>, Status> {
    use proto::pool_head_replay_reply::Outcome;
    let decoded = DecodedPoolHeadReplay::try_from(request)?;
    Ok(UnaryAnswer::from_unerasable(backend.pool_head_replay(decoded).await, NoErasable::Directory, |answer| {
        let outcome = match answer {
            Ok(page) => Outcome::Page(page),
            Err(reason) => Outcome::Refusal(proto::Refusal::for_verb(Verb::PoolHeadReplay, reason, true)),
        };
        proto::PoolHeadReplayReply { outcome: Some(outcome) }
    }))
}

/// One page of the pool's armed row deadlines (`rtdb.cell.v1` `ArmedDeadlines`).
pub async fn armed_deadlines(
    backend: &BoundHeads, request: proto::ArmedDeadlinesRequest,
) -> Result<UnaryAnswer<proto::ArmedDeadlinesReply>, Status> {
    use proto::armed_deadlines_reply::Outcome;
    let decoded = DecodedArmedDeadlines::try_from(request)?;
    Ok(UnaryAnswer::from_read(backend.armed_deadlines(decoded).await, |answer| {
        let outcome = match answer {
            Ok(page) => Outcome::Page(page),
            Err(reason) => Outcome::Refusal(proto::Refusal::for_verb(Verb::ArmedDeadlines, reason, true)),
        };
        proto::ArmedDeadlinesReply { outcome: Some(outcome) }
    }))
}

/// One page of the pool's fired, unclaimed row deadlines (`rtdb.cell.v1` `FiredDeadlines`).
pub async fn fired_deadlines(
    backend: &BoundHeads, request: proto::FiredDeadlinesRequest,
) -> Result<UnaryAnswer<proto::FiredDeadlinesReply>, Status> {
    use proto::fired_deadlines_reply::Outcome;
    let decoded = DecodedFiredDeadlines::try_from(request)?;
    Ok(UnaryAnswer::from_read(backend.fired_deadlines(decoded).await, |answer| {
        let outcome = match answer {
            Ok(page) => Outcome::Page(page),
            Err(reason) => Outcome::Refusal(proto::Refusal::for_verb(Verb::FiredDeadlines, reason, true)),
        };
        proto::FiredDeadlinesReply { outcome: Some(outcome) }
    }))
}

pub(crate) fn pool_watch_reply(result: Outcome<proto::PoolWatchPage>) -> proto::PoolWatchReply {
    use proto::pool_watch_reply::Outcome;
    let outcome = match result {
        Ok(page) => Outcome::Page(page),
        Err(reason) => Outcome::Refusal(proto::Refusal::for_verb(Verb::PoolWatch, reason, true)),
    };
    proto::PoolWatchReply { outcome: Some(outcome) }
}

pub async fn create(backend: &BoundLifecycle, request: proto::CreateRequest) -> Result<proto::CreateReply, Status> {
    use proto::create_reply::Outcome;
    let verb = Verb::Create;
    let post = |error| status_after_handoff(verb, error);
    let (database, result) = match DecodedCreate::try_from(request) {
        Ok(decoded) => {
            let database = decoded.placement.database.0;
            let feed_key = rtdb_log::feed_key::at_birth(&decoded.placement.feed_key, database);
            let class = decoded.placement.class;
            let result = backend.create(decoded).await;
            if let Ok(created) = &result {
                lifecycle::created(created, database.as_bytes(), &feed_key, class, backend.replication()).map_err(post)?;
            }
            (database, result)
        }
        Err(LifecycleDecodeError::Malformed(status)) => return Err(status),
        Err(LifecycleDecodeError::Invalid { database, error }) => (database.0, Err(backend.refuse_decoding(LifecycleVerb::Create, &error))),
    };
    let outcome = match result {
        Ok(created) => Outcome::Created(created),
        Err(refused) => Outcome::Refusal(proto::Refusal::for_order(verb, refused)),
    };
    Ok(proto::CreateReply { database_id: Bytes::copy_from_slice(database.as_bytes()), outcome: Some(outcome) })
}

pub async fn drop_database(backend: &BoundLifecycle, request: proto::DropRequest) -> Result<proto::DropReply, Status> {
    use proto::drop_reply::Outcome;
    let verb = Verb::Drop;
    let decoded = DecodedDrop::try_from(request)?;
    let database = Bytes::copy_from_slice(decoded.scope.database_id.0.as_bytes());
    let outcome = match backend.drop_database(decoded).await {
        Ok(dropped) => {
            if dropped.database_id != database {
                return Err(internal_status("adapter drop ended another database", lost_effect(verb)));
            }
            Outcome::Dropped(dropped)
        }
        Err(refused) => Outcome::Refusal(proto::Refusal::for_order(verb, refused)),
    };
    Ok(proto::DropReply { database_id: database, outcome: Some(outcome) })
}

pub async fn fork(backend: &BoundLifecycle, request: proto::ForkRequest) -> Result<proto::ForkReply, Status> {
    use proto::fork_reply::Outcome;
    let verb = Verb::Fork;
    let post = |error| status_after_handoff(verb, error);
    let decoded = DecodedFork::decode(&request)?;
    let (child, parent, cut, filtered) = (decoded.child, decoded.parent, decoded.cut, decoded.filter.is_some());
    let outcome = match backend.fork(decoded).await {
        Ok(crate::cell::lifecycle::ForkAnswer::NeverAttached) => Outcome::NeverAttached(proto::Empty {}),
        Ok(crate::cell::lifecycle::ForkAnswer::NeverAdmitted) => Outcome::NeverAdmitted(proto::Empty {}),
        Ok(crate::cell::lifecycle::ForkAnswer::Ended(gone)) => Outcome::EndedChild(gone),
        Ok(crate::cell::lifecycle::ForkAnswer::Born(forked)) => {
            lifecycle::forked(&forked, child, parent, cut, filtered).map_err(post)?;
            Outcome::Forked(proto::Forked {
                database_id: request.child_database_id.clone(),
                at: request.parent_cut,
                sealed: request.parent_seal,
                scope: Some(forked.scope),
                birth: Some(forked.birth),
                audience_salt: forked.audience_salt,
            })
        }
        Err(refused) => Outcome::Refusal(proto::Refusal::for_order(verb, refused)),
    };
    Ok(proto::ForkReply { database_id: request.child_database_id, outcome: Some(outcome) })
}

pub async fn discard_fork(backend: &BoundLifecycle, request: proto::ForkRequest) -> Result<proto::ForkDiscardReply, Status> {
    use proto::fork_discard_reply::Outcome;
    let verb = Verb::DiscardFork;
    let decoded = DecodedFork::decode(&request)?;
    if decoded.mode != Some(proto::ForkMode::Order) {
        return Err(invalid_request_status("DiscardFork takes the original fork order"));
    }
    let child = request.child_database_id;
    let outcome = match backend.discard_fork(decoded).await {
        Ok(discarded) if discarded.database_id == child => Outcome::Discarded(discarded),
        Ok(_) => return Err(internal_status("adapter discarded another child", lost_effect(verb))),
        Err(refused) => Outcome::Refusal(proto::Refusal::for_order(verb, refused)),
    };
    Ok(proto::ForkDiscardReply { database_id: child, outcome: Some(outcome) })
}

pub async fn attach(backend: &BoundLifecycle, request: proto::AttachRequest) -> Result<proto::AttachReply, Status> {
    use proto::attach_reply::Outcome;
    let verb = Verb::Attach;
    let post = |error| status_after_handoff(verb, error);
    let (child, result) = match DecodedAttach::try_from(request) {
        Ok(decoded) => {
            let child = decoded.child.0;
            let result = backend.attach(decoded).await;
            if let Ok(attached) = &result {
                lifecycle::attached(attached, child.as_bytes()).map_err(post)?;
            }
            (child, result)
        }
        Err(LifecycleDecodeError::Malformed(status)) => return Err(status),
        Err(LifecycleDecodeError::Invalid { database, error }) => (database.0, Err(backend.refuse_decoding(LifecycleVerb::Attach, &error))),
    };
    let outcome = match result {
        Ok(attached) => Outcome::Attached(attached),
        Err(refused) => Outcome::Refusal(proto::Refusal::for_order(verb, refused)),
    };
    Ok(proto::AttachReply { database_id: Bytes::copy_from_slice(child.as_bytes()), outcome: Some(outcome) })
}

pub async fn restore(backend: &BoundLifecycle, request: proto::RestoreRequest) -> Result<proto::RestoreReply, Status> {
    use proto::restore_reply::Outcome;
    let verb = Verb::Restore;
    let post = |error| status_after_handoff(verb, error);
    let (database, result) = match DecodedRestore::try_from(request) {
        Ok(decoded) => {
            let (scope, target, keeps) = (decoded.scope, decoded.target, decoded.keep_name.is_some());
            let result = backend.restore(decoded).await;
            if let Ok(done) = &result {
                lifecycle::restore_done(done, scope, target, keeps, backend.frame_facts()).map_err(post)?;
            }
            (scope.database_id.0, result)
        }
        Err(LifecycleDecodeError::Malformed(status)) => return Err(status),
        Err(LifecycleDecodeError::Invalid { database, error }) => (database.0, Err(backend.refuse_decoding(LifecycleVerb::Restore, &error))),
    };
    let outcome = match result {
        Ok(done) => Outcome::Restored(done),
        Err(refused) => Outcome::Refusal(proto::Refusal::for_order(verb, refused)),
    };
    Ok(proto::RestoreReply { database_id: Bytes::copy_from_slice(database.as_bytes()), outcome: Some(outcome) })
}

pub async fn seal_terminal(backend: &BoundLifecycle, request: proto::SealTerminalRequest) -> Result<proto::SealTerminalReply, Status> {
    use proto::seal_terminal_reply::Outcome;
    let verb = Verb::SealTerminal;
    let post = |error| status_after_handoff(verb, error);
    let result = match DecodedSealTerminal::try_from(&request) {
        Ok(decoded) => backend.seal_terminal(decoded).await,
        Err(LifecycleDecodeError::Malformed(status)) => return Err(status),
        Err(LifecycleDecodeError::Invalid { error, .. }) => Err(backend.refuse_decoding(LifecycleVerb::SealTerminal, &error)),
    };
    let outcome = match result {
        Ok(sealed) => {
            lifecycle::terminal_sealed(&sealed, &request, backend.frame_facts()).map_err(post)?;
            Outcome::Sealed(sealed)
        }
        Err(refused) => Outcome::Refusal(proto::Refusal::for_order(verb, refused)),
    };
    Ok(proto::SealTerminalReply { database_id: request.database_id, outcome: Some(outcome) })
}

pub async fn suspend(backend: &BoundLifecycle, request: proto::SuspendRequest) -> Result<proto::SuspendReply, Status> {
    use proto::suspend_reply::Result as Answer;
    let verb = Verb::Suspend;
    let post = |error| status_after_handoff(verb, error);
    let decoded = DecodedSuspend::try_from(&request)?;
    let database_id = Bytes::copy_from_slice(decoded.scope.database_id.0.as_bytes());
    let result = match backend.suspend(decoded).await {
        Ok(receipt) => {
            lifecycle::suspension_receipt(&receipt, request.scope.as_ref(), Some(request.retry_key.as_ref()), backend.frame_facts()).map_err(post)?;
            Answer::Suspended(receipt)
        }
        Err(refused) => Answer::Refusal(proto::Refusal::for_order(verb, refused)),
    };
    Ok(proto::SuspendReply { database_id, result: Some(result) })
}

pub async fn read_suspension(
    backend: &BoundLifecycleReads, request: proto::ReadSuspensionRequest,
) -> Result<proto::ReadSuspensionReply, Status> {
    use proto::read_suspension_reply::State;
    let verb = Verb::ReadSuspension;
    let decoded = DecodedReadSuspension::try_from(&request)?;
    let database_id = Bytes::copy_from_slice(decoded.0.database_id.0.as_bytes());
    let state = match backend.read_suspension(decoded).await {
        Ok(SuspensionRead::Suspended(receipt)) => {
            lifecycle::suspension_receipt(&receipt, request.scope.as_ref(), None, backend.frame_facts())?;
            State::Suspended(receipt)
        }
        Ok(SuspensionRead::Running(running)) => {
            lifecycle::matching_scope(Some(&running), request.scope.as_ref())?;
            State::Running(running)
        }
        Err(reason) => State::Refusal(proto::Refusal::for_verb(verb, reason, true)),
    };
    Ok(proto::ReadSuspensionReply { database_id, state: Some(state) })
}

pub async fn list_forks(backend: &BoundLifecycleReads, request: proto::ListForksRequest) -> Result<proto::ListForksReply, Status> {
    use proto::{forks_page::More, list_forks_reply::Result as Answer};
    let decoded = DecodedListForks::try_from(&request)?;
    let database_id = Bytes::copy_from_slice(decoded.scope.database_id.0.as_bytes());
    let result = match backend.list_forks(decoded).await {
        Ok(page) => {
            if let Some(More::Suspended(receipt)) = &page.more {
                lifecycle::suspension_receipt(receipt, request.scope.as_ref(), None, backend.frame_facts())?;
            }
            Answer::Page(page)
        }
        Err(reason) => Answer::Refusal(proto::Refusal::for_verb(Verb::ListForks, reason, true)),
    };
    Ok(proto::ListForksReply { database_id, result: Some(result) })
}

pub async fn resume(backend: &BoundLifecycle, request: proto::ResumeRequest) -> Result<proto::ResumeReply, Status> {
    use proto::resume_reply::Result as Answer;
    let verb = Verb::Resume;
    let post = |error| status_after_handoff(verb, error);
    let decoded = DecodedResume::try_from(&request)?;
    let database_id = Bytes::copy_from_slice(decoded.scope.database_id.0.as_bytes());
    let result = match backend.resume(decoded).await {
        Ok(receipt) => {
            lifecycle::resumption_receipt(&receipt, &request, backend.frame_facts()).map_err(post)?;
            Answer::Resumed(receipt)
        }
        Err(refused) => Answer::Refusal(proto::Refusal::for_order(verb, refused)),
    };
    Ok(proto::ResumeReply { database_id, result: Some(result) })
}

pub async fn read_loss_holds(backend: &BoundLifecycleReads, request: proto::ReadLossHoldsRequest) -> Result<proto::LossHoldsReply, Status> {
    use proto::loss_holds_reply::Answer;
    let lost = LossHoldsQuestion::try_from(&request)?;
    let answer = backend.read_loss_holds(lost).await
        .unwrap_or_else(|reason| Answer::Refusal(proto::Refusal::for_verb(Verb::ReadLossHolds, reason, true)));
    Ok(proto::LossHoldsReply { database_id: request.lost_database_id, answer: Some(answer) })
}

pub async fn decide_loss_holds(backend: &BoundLifecycle, request: proto::DecideLossHoldsRequest) -> Result<proto::LossHoldsReply, Status> {
    use proto::loss_holds_reply::Answer;
    let order = LossHoldsOrder::try_from(&request)?;
    let database_id = Bytes::copy_from_slice(order.loss.database.as_bytes());
    let answer = backend.decide_loss_holds(order).await
        .unwrap_or_else(|refused| Answer::Refusal(proto::Refusal::for_write(Verb::DecideLossHolds, refused)));
    Ok(proto::LossHoldsReply { database_id, answer: Some(answer) })
}

pub(crate) enum WatchRequest {
    Database(proto::SubscribeRequest),
    PoolFeed { selection: DecodedPoolWatch, capability_chain: Bytes },
}

impl WatchRequest {
    pub fn capability_chain(&self) -> &[u8] {
        match self {
            Self::Database(request) => &request.capability_chain,
            Self::PoolFeed { capability_chain, .. } => capability_chain,
        }
    }
}

pub enum WatchSubscription {
    Database { database_id: Bytes, events: Subscription },
    PoolFeed(PoolFeedSubscription),
}

/// Only the two answer variants carry database state, each under its own subscription's release.
pub(crate) enum WatchFrame {
    Subscribed,
    Unsubscribed,
    Refusal(proto::Refusal),
    PoolRefusal(proto::refusal::Reason),
    Event(proto::SubscriptionEvent, AnswerRelease),
    Page(Cleared<proto::PoolWatchPage>, AnswerRelease),
}

impl WatchSubscription {
    fn replies(self) -> BoxStream<'static, Result<WatchFrame, Status>> {
        match self {
            Self::Database { database_id, events } => events.map(move |event| match event {
                Ok((event, release)) if verbs_step::watch_event_valid(event.database_id == database_id, event.event.is_some()) => {
                    Ok(WatchFrame::Event(event, release))
                }
                Ok(_) => Err(internal_status("The subscription returned an invalid event", RefusalEffect::NotApplied)),
                Err(reason) => Ok(WatchFrame::Refusal(proto::Refusal::for_verb(Verb::WatchSession, reason, true))),
            }).boxed(),
            Self::PoolFeed(events) => events.map(|page| Ok(match page {
                Ok((page, release)) => WatchFrame::Page(page, release),
                Err(reason) => WatchFrame::PoolRefusal(reason),
            })).boxed(),
        }
    }
}

struct WatchRegistration {
    id: u64,
    events: futures::future::Abortable<BoxStream<'static, Result<WatchFrame, Status>>>,
    _memory: Arc<rtdb_budget::memory::MemoryReservation>,
}

impl WatchRegistration {
    async fn next(mut self) -> (Self, Option<Result<WatchFrame, Status>>) {
        let event = self.events.next().await;
        (self, event)
    }
}

/// The refusal a watch-session command whose encoding exceeds [`MAX_WATCH_COMMAND_BYTES`] meets before it is decoded.
pub fn watch_command_too_large() -> Status { watch_command_past(MAX_WATCH_COMMAND_BYTES) }

fn watch_command_past(limit: usize) -> Status {
    limit_exceeded_status(
        proto::refusal::LimitKind::WatchFrameBytes, Some(limit as u64), "Watch-session command exceeds its byte limit",
    )
}

/// One watch session: decoded commands, each with its encoded size, in; replies keyed by subscription id out.
/// Subscription ids rise strictly; an unsubscribe names a live or ended id. The session's subscriptions share
/// `memory`, which bounds the session.
pub(crate) fn watch_session<F, Admit>(
    commands: impl Stream<Item = Result<(proto::WatchSessionRequest, usize), Status>> + Send + 'static,
    memory: Arc<rtdb_budget::memory::MemoryBudget>,
    mut subscribe: Admit,
) -> BoxStream<'static, Result<(u64, WatchFrame), Status>>
where
    F: Future<Output = Outcome<WatchSubscription>> + Send,
    Admit: FnMut(WatchRequest, Arc<rtdb_budget::memory::MemoryBudget>) -> F + Send + 'static,
{
    use futures::{future::AbortHandle, stream::FuturesUnordered};
    use proto::watch_session_request::Command;

    enum WatchStep<F, E> { Command(F), Event(E) }
    async_stream::try_stream! {
        let _session = memory.try_reserve(4096).ok_or_else(|| {
            status_from_refusal(
                settled_refusal(watch_bytes_refusal()),
                "Watch-session memory limit reached",
            )
        })?;
        let mut commands = Box::pin(commands);
        let mut high = 0;
        let mut subscriptions = HashMap::<u64, AbortHandle>::new();
        let mut events = FuturesUnordered::new();
        loop {
            // The branches run after the select, where `try_stream!` sees their `?`.
            let step = tokio::select! {
                biased;
                command = commands.next() => WatchStep::Command(command),
                next = events.next(), if !events.is_empty() => WatchStep::Event(next),
            };
            let (id, reply) = match step {
                WatchStep::Command(command) => {
                    let Some((request, frame_bytes)) = command.transpose()? else { break };
                    let id = request.subscription_id;
                    let ask = match &request.command {
                        Some(Command::Subscribe(_)) => WatchAsk::Subscribe,
                        Some(Command::PoolFeed(_)) => WatchAsk::PoolFeed,
                        Some(Command::Unsubscribe(_)) => WatchAsk::Unsubscribe,
                        None => WatchAsk::Nothing,
                    };
                    let bounds = WatchBounds { command: MAX_WATCH_COMMAND_BYTES, frame: WATCH_FRAME_BYTES };
                    let request = match (watch_command(ask, id, high, frame_bytes, bounds), request.command) {
                        (WatchVerdict::Opens, Some(Command::Subscribe(request))) => {
                            let own = request.from.as_ref().is_some_and(|cut| cut.database_id == request.database_id);
                            if !subscribes(request.database_id.len(), own, request.resume_cursor.len(), watch_resume_bytes()) {
                                Err(invalid_request_status("Subscribe requires a starting cut for its database and a bounded cursor"))?;
                            }
                            Some(WatchRequest::Database(request))
                        }
                        (WatchVerdict::Opens, Some(Command::PoolFeed(request))) => {
                            let selection = request.selection
                                .filter(|selection| selection.position.is_some())
                                .ok_or_else(|| invalid_request_status("Pool feed requires a selection with a starting position"))?;
                            if selection.writer_epoch.is_some() {
                                Err(invalid_request_status("A watch session binds no writer epoch"))?;
                            }
                            let selection = DecodedPoolWatch::try_from(selection)?;
                            Some(WatchRequest::PoolFeed { selection, capability_chain: request.capability_chain })
                        }
                        (WatchVerdict::Ends, _) => {
                            if let Some(abort) = subscriptions.remove(&id) { abort.abort(); }
                            None
                        }
                        (WatchVerdict::PastLimit(limit), _) => Err(watch_command_past(limit))?,
                        (WatchVerdict::Opens | WatchVerdict::Invalid, _) =>
                            Err(invalid_request_status("Invalid watch-session subscription ID or command"))?,
                    };
                    let reply = if let Some(request) = request {
                        high = id;
                        if request.capability_chain().len() > rtdb_auth::MAX_CAPABILITY_CHAIN_HEADER_BYTES {
                            Err(limit_exceeded_status(
                                proto::refusal::LimitKind::CapabilityChainBytes,
                                Some(rtdb_auth::MAX_CAPABILITY_CHAIN_HEADER_BYTES as u64),
                                "Watch-session credentials exceed their byte limit",
                            ))?;
                        }
                        match memory.try_reserve(4096 + 4 * frame_bytes) {
                            Some(reservation) => match subscribe(request, Arc::clone(&memory)).await {
                                Ok(subscription) => {
                                    let (abort, registration) = AbortHandle::new_pair();
                                    subscriptions.insert(id, abort);
                                    let registration = WatchRegistration {
                                        id, events: futures::future::Abortable::new(subscription.replies(), registration), _memory: reservation,
                                    };
                                    events.push(registration.next());
                                    WatchFrame::Subscribed
                                }
                                Err(reason) => WatchFrame::Refusal(proto::Refusal::for_verb(Verb::WatchSession, reason, true)),
                            },
                            None => WatchFrame::Refusal(proto::Refusal::for_verb(Verb::WatchSession, watch_bytes_refusal(), false)),
                        }
                    } else {
                        WatchFrame::Unsubscribed
                    };
                    (id, reply)
                }
                WatchStep::Event(next) => {
                    let Some((registration, next)) = next else { continue };
                    let id = registration.id;
                    if !subscriptions.contains_key(&id) { continue; }
                    match next {
                        Some(reply) => {
                            let reply = reply?;
                            if matches!(reply, WatchFrame::Refusal(_) | WatchFrame::PoolRefusal(_)) {
                                subscriptions.remove(&id);
                            } else {
                                events.push(registration.next());
                            }
                            (id, reply)
                        }
                        None => {
                            subscriptions.remove(&id);
                            continue;
                        }
                    }
                }
            };
            yield (id, reply);
        }
    }.boxed()
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod acknowledge_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod answer_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod change_step;
pub(crate) mod data;
pub(crate) mod directory;
pub(crate) mod lifecycle;
pub(crate) mod submitted;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod submitted_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod verbs_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod watch_step;

#[cfg(test)]
mod tests;
