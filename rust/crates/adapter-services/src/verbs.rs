//! The adapter verbs, transport-free: each takes its decoded request and answers its typed reply.
//!
//! A verb admits the request against its bound database, drives its port, checks the port's answer and renders a
//! domain refusal into the reply's `oneof`. Transport errors are `Status`es carrying `rtdb-error-bin`. The transport
//! only decodes the request and encodes the reply (Pass N §3.3: decode, then port). A cell verb's port is its bound
//! route ([`BoundHeads`], [`BoundLifecycle`]); a data verb's port is the bound data call's method the service passes in.

use acknowledge_step::event_reach;
use rtdb_changes::changes::assembly::DeliveryPosition;
use answer_step::{Met, Next, Progress, collection_observation, floor_position, proceed, progress, restore_meets, rose};
use submitted::submit_reply;
use rtdb_query::interest::PrefixRows;
use rtdb_query::sections::read::ReadReport;
use rtdb_adapter_api::carried::{self, RestoredForm};
use rtdb_adapter_api::{status::{field_refused, invalid_request_status}, told::field::present};
use rtdb_adapter_api::typed as typed_wire;
use crate::protocol::database::{admit, to_wire};
use crate::protocol::read_step::{ReadCut, may_leave};
use crate::protocol::release::UnaryAnswer;
use rtdb_database::delivery::cleared::{Cleared, NoErasable};
use std::{collections::{BTreeMap, BTreeSet}, future::Future, sync::Arc};

use bytes::Bytes;
use futures::{Stream, StreamExt, stream::BoxStream};
use tonic::Status;

#[cfg(test)]
#[cfg(test)]
use crate::protocol::decode::cell::{DecodedHeadsRequest, DecodedConfirmScopes, DecodedRestoreChain};
use crate::protocol::decode::cell::{
    DecodedDrop,
    DecodedFeedPosition, DecodedPoolWatch,
    DecodedRestore, DecodedResume, DecodedRouteChanges, DecodedRouteSnapshot,
    DecodedSuspend, LifecycleDecodeError,
};
use crate::cell::heads::route::BoundHeads;
use crate::cell::lifecycle::{BoundLifecycle, Verb as LifecycleVerb};
use crate::protocol::decode::data::{
    DecodedChangesOpen, DecodedFloorRequest, DecodedRead, DecodedSealedChanges, DecodedSealedRead,
    DecodedEraseStatus, DecodedRaiseFloor, FeedCursor, SealedChangeRange,
};
use bijection_effects::WallTime;
use rtdb_storage_encoding::coord::{DatabaseId, Version};
use rtdb_wire::admission_rule::identifies;

use crate::protocol::{
    APPEND_ENVELOPE, DecodedSubmit, EraseAnswer, Outcome,
    ReadStream, RefusalEffect, RowChangeResponse, SubmitAnswer, SubmitOrder, SubmitResult, Subscription,
    Verb, WriteOutcome, WriterBinding,
    change_feed::{ChangeFeedPort, FeedFrame, FeedPage, FeedRead, change_feed_bytes_refusal, changes_read_refusal},
    fields,
    interests::{Admission, AuthorityHandle, InterestId, InterestIndex, Target, admission_step::{self, FeedForm, InterestKind, names_authority, registers, subscribes}, interest_kind},
    proto,
    requirement::data_features,
    status::{
        lost_effect, no_archive,
        RefusalVerbExt as _, WriteRefused, ends_submit_session, internal_status, limit_exceeded_status, settled_refusal, status_after_handoff,
        status_from_refusal,
    },
};

/// A reply and whether the verb handed its request to a mutating port before answering.
pub struct Answered<R> {
    pub reply: R,
    pub handed_off: bool,
}

/// One admitted submit session, with its fixed writer binding. A submit consumes the session and gives it back only when a
/// later request may follow, so nothing is submitted after a reply or an error that ends it.
pub struct SubmitSession {
    writer: WriterBinding,
}

/// One submit's reply, whether it was handed to the writer, and the session for the next request, if there may be one.
pub struct Submitted {
    pub reply: rtdb_adapter_api::v1::Receipt,
    pub handed_off: bool,
    pub next: Option<SubmitSession>,
}

fn build_submit_reply(
    database: Bytes,
    resolved: Result<SubmitResult, proto::Refusal>,
) -> Result<rtdb_adapter_api::v1::Receipt, Status> {
    use rtdb_adapter_api::v1::receipt::Outcome;
    match resolved {
        Ok(result) => submit_reply(database, result).map_err(|error| status_after_handoff(Verb::Transact, error)),
        Err(refusal) => Ok(rtdb_adapter_api::v1::Receipt {
            database_id: database, outcome: Some(Outcome::Refusal(refusal)), ..Default::default()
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
        use proto::Reason;
        let database = to_wire(request.database);
        let admitted = admit(self.writer.database, &request.database.0)
            .and_then(|()| request.order.ok_or(Reason::AppendEnvelopeExceeded(proto::Empty {})));
        let after_handoff = admitted.is_ok();
        let (resolved, work) = match admitted {
            Ok(order) => {
                let SubmitAnswer { outcome, work } = dispatch(self.writer, order).await;
                (outcome.map_err(|refused| proto::Refusal::for_write(Verb::Transact, refused)), work)
            }
            Err(reason) => (Err(proto::Refusal::for_verb(Verb::Transact, reason, false)), None),
        };
        let mut reply = build_submit_reply(database, resolved)?;
        Self::attach_work(&mut reply, work);
        let ends = Self::ends(&reply);
        Ok(Submitted {
            reply,
            handed_off: after_handoff,
            next: verbs_step::next_session(self, ends),
        })
    }

    fn ends(reply: &rtdb_adapter_api::v1::Receipt) -> bool {
        use rtdb_adapter_api::v1::receipt::Outcome;
        matches!(&reply.outcome, Some(Outcome::Refusal(refusal)) if ends_submit_session(refusal))
    }

    fn attach_work(reply: &mut rtdb_adapter_api::v1::Receipt, work: Option<rtdb_submit::submit::SubmitWorkReport>) {
        use rtdb_adapter_api::v1::receipt::Outcome;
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
    }
}

type ReadBasis = (
    proto::Cut,
    Option<proto::ReadCutEvidence>,
    Option<typed_wire::SpeculativeReadHeader>,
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
        (cut.clone(), evidence.cloned(), speculative)
    });
    if !verbs_step::read_page_basis_matches(
        identifies(&cut.database_id, &bound.0),
        admitted.2 == speculative,
        &admitted.0 == cut,
        admitted.1.as_ref() == evidence,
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

fn read_responses(started: Outcome<ReadStream>) -> ReadStream {
    match started {
        Ok(responses) => responses,
        Err(reason) => Box::pin(futures::stream::once(std::future::ready(Err(reason)))),
    }
}

/// The replies of one admitted read on the route bound to `bound`: its pages at one admitted cut, through the
/// terminal page, or one refusal. A malformed request is refused before the route opens anything.
pub(crate) fn read<'a, F>(
    bound: DatabaseId,
    reader: impl FnOnce(DecodedRead) -> F + Send + 'a,
    request: DecodedRead,
) -> Result<impl Stream<Item = Result<rtdb_adapter_api::v1::QueryFrame, Status>> + Send + 'a, Status>
where
    F: Future<Output = Outcome<ReadStream>> + Send + 'a,
{
    use rtdb_adapter_api::v1::query_frame::Outcome;

    Ok(async_stream::try_stream! {
        let (query_count, expected_database, strict_scan) = (request.query_count, request.database, request.strict_scan());
        let (asked, require_cut_evidence, work) = (ReadCut::from(request.at), request.cut_evidence, request.work.clone());
        let report_work = work.enabled();
        let database_id = to_wire(verbs_step::reply_database(expected_database, bound));
        let reply = |outcome| rtdb_adapter_api::v1::QueryFrame { database_id: database_id.clone(), outcome: Some(outcome) };
        let started = start_read_stream(bound, expected_database, reader, request).await;
        let mut responses = read_responses(started);
        let mut basis = None;
        loop {
            let response = responses.next().await
                .ok_or_else(|| internal_status("adapter read ended before its terminal chunk", RefusalEffect::NotApplied))?;
            let page = match response {
                Ok(chunk) => chunk,
                Err(reason) => {
                    data::read_refusal(&reason, Some(bound.0.as_slice()))?;
                    yield reply(Outcome::Refusal(read_refusal_with_work(Verb::Query, reason, &work)));
                    break;
                }
            };
            check_read_page(bound, asked, query_count, report_work, require_cut_evidence, strict_scan, &page, &mut basis)?;
            let complete = page.complete;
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
    let position = |cut: Option<&proto::Cut>| floor_position(cut.and_then(|cut| cut.position));
    rose(Some(position(previous.database_floor.as_ref())), position(next.database_floor.as_ref()))
        || next.incarnations.iter().any(|entry| {
            let before = previous.incarnations.iter().find(|before| before.incarnation == entry.incarnation);
            rose(before.map(|before| position(before.floor.as_ref())), position(entry.floor.as_ref()))
        })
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
    commands: impl Stream<Item = Result<rtdb_adapter_api::v1::ChangesRequest, Status>> + Send + 'static,
    memory: Arc<rtdb_budget::memory::MemoryBudget>,
) -> BoxStream<'static, Result<FeedFrame, Status>> {
    use rtdb_adapter_api::v1::{changes_request::Command, changes_frame::Outcome as Reply};

    enum Step {
        Command(Option<Result<rtdb_adapter_api::v1::ChangesRequest, Status>>),
        Lapsed(WallTime),
        Advanced(Outcome<()>),
        FloorRaised(Outcome<u64>),
        RetainedFloorAdvanced(Outcome<proto::RetainedFloor>),
        Read,
    }
    let database_id = to_wire(open.database);
    let reply = move |outcome| rtdb_adapter_api::v1::ChangesFrame { database_id: database_id.clone(), outcome: Some(outcome) };
    let refused = |reason| Reply::Refusal(settled_refusal(reason));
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
            yield FeedFrame::Control(reply(refused(rebound)));
            return;
        }
        let starting = open.starting.clone();
        let mut commands = Box::pin(commands);
        let mut interests = InterestIndex::<P::Authority>::default();
        let mut position = starting.position;
        let mut after_event = starting.event.clone();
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
        let mut collection_update = port.retained_floor_advanced(floor_position(retained.as_ref().map(|floor| floor.collected_before)));
        let mut floor_seen = floor_position(floors.as_ref().and_then(|floors| floors.database_floor.as_ref()).and_then(|cut| cut.position));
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
                witness_after: witnessed, drain_through,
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
                            Ok(lapses_at) => {
                                turn = proceed(turn, Met::Registered);
                                yield FeedFrame::Control(reply(Reply::Registered(proto::InterestRegistered {
                                    id, after: position, lapses_at_micros: lapses_at.map(WallTime::as_micros),
                                    after_event: after_event.clone(),
                                })));
                                if let Some(mut baseline) = retained.as_ref().filter(|floor| rose(Some(0), floor.collected_before)).cloned() {
                                    let delivered = port.retained_floor_for(&mut baseline, &interests, Some(id)).await;
                                    if let Some(ids) = delivered {
                                        yield FeedFrame::Released(Cleared::unerasable(vec![reply(Reply::RetainedFloorAdvanced(proto::RetainedFloorAdvanced {
                                            at: position, retained: Some(baseline), interests: ids,
                                        }))], NoErasable::HistoryFloors));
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
                            yield FeedFrame::Control(reply(authority_refused(handle, proto::Reason::InvalidRequest(Default::default()))));
                        }
                    }
                    Some(Command::Unregister(id)) => {
                        interests.unregister(id);
                        pending_invalidations.keep(|id| interests.target(id).is_some());
                        yield FeedFrame::Control(reply(Reply::Unregistered(id)));
                    }
                    Some(Command::Open(_) | Command::Scan(_)) | None => Err(invalid_request_status("A change feed is opened once, by its first command"))?,
                },
                Step::Lapsed(at) => {
                    for handle in interests.lapsed(at) {
                        let reason = proto::Reason::Unauthorized(Default::default());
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
                            if let Some(ids) = delivered {
                                yield FeedFrame::Released(Cleared::unerasable(vec![reply(Reply::FloorsAdvanced(proto::RestorableFloorsAdvanced {
                                    at: position, proof: prost::Message::encode_to_vec(&next).into(), interests: ids,
                                }))], NoErasable::HistoryFloors));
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
                    let seen = floor_position(retained.as_ref().map(|floor| floor.collected_before));
                    let (observed, advanced) = collection_observation(seen, next.collected_before);
                    collection_update = port.retained_floor_advanced(observed);
                    if advanced {
                        let judges = interests.has_witnesses();
                        if judges { interests.require_witness_judgment(); }
                        turn = proceed(turn, Met::FloorRose { judges });
                        retained = Some(next.clone());
                        let delivered = port.retained_floor_for(&mut next, &interests, None).await;
                        if let Some(ids) = delivered {
                            yield FeedFrame::Released(Cleared::unerasable(vec![reply(Reply::RetainedFloorAdvanced(proto::RetainedFloorAdvanced {
                                at: position, retained: Some(next), interests: ids,
                            }))], NoErasable::HistoryFloors));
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
                    Ok(FeedPage::Read(answer, advances)) => {
                        let (response, closure) = answer.split();
                        let page = match response {
                            RowChangeResponse::Page(page) => page,
                            RowChangeResponse::Restored { cap, at, cap_time_micros } => {
                                // A cursor in [cap, at) receives the marker.
                                if !restore_meets(cap, at, position) {
                                    Err(internal_status("invalid adapter changes restore position", RefusalEffect::NotApplied))?;
                                }
                                let restored = reply(Reply::Restored(carried::restored_message(RestoredForm { cap, at, cap_time: cap_time_micros })));
                                yield FeedFrame::Released(closure.over(vec![restored]));
                                break;
                            }
                        };
                        let through = data::change_page(&page, &open, position, after_event.as_ref(), &interests)?;
                        let comparison = page.through_event.as_ref().map(|end| after_event.as_ref().map(|start| end.precedes(start)));
                        let progress = progress(position, through, event_reach(comparison), page.through_event == after_event);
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
                        witness_position = answer_step::witness_progress(witness_position, advances.observed);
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
                            yield FeedFrame::Released(closure.over(released));
                        }
                        // A bounded feed ends at its complete page at the limit, after the invalidations drained there.
                        if matches!(turn, Next::End) {
                            break;
                        }
                    }
                    Err(reason) => {
                        yield FeedFrame::Control(reply(Reply::Refusal(changes_read_refusal(reason, &open.work))));
                        break;
                    }
                },
            }
        }
    }.boxed()
}

fn admit_interest_form<A>(
    open: &DecodedChangesOpen,
    positioned: bool,
    interest: &proto::Interest,
    interests: &InterestIndex<A>,
    id: InterestId,
) -> Outcome<InterestKind> {
    let kind = interest_kind(interest.target.as_ref());
    let form = FeedForm { of_owner: open.owner_scope.is_some(), positioned };
    if !registers(form, kind, interests.target(id).is_some()) {
        return Err(proto::Reason::InvalidRequest(Default::default()));
    }
    Ok(kind)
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
) -> Outcome<Option<WallTime>> {
    use prost::Message as _;
    let invalid = || proto::Reason::InvalidRequest(Default::default());
    let id = interest.id.ok_or_else(invalid)?;
    let positioned = open.event_limits.is_some();
    let kind = admit_interest_form(open, positioned, interest, interests, id)?;
    let bytes = registration.encoded_len();
    if !admission_step::registration_fits(kind, bytes, rtdb_storage_encoding::read_token::READ_ENVELOPE_BYTES) {
        return Err(proto::Reason::LimitExceeded(proto::refusal::LimitExceeded {
            kind: proto::refusal::LimitKind::ReadRequestBytes.into(),
            limit: Some(rtdb_storage_encoding::read_token::READ_ENVELOPE_BYTES as u64),
            feed_item: None,
        }));
    }
    let handle = registration.authority_handle.ok_or_else(invalid)?;
    let admission = interests.admission(handle).ok_or_else(invalid)?;
    let mut charge = admission_step::entry_charge(bytes)
        .and_then(|bytes| memory.try_reserve(bytes)).ok_or_else(change_feed_bytes_refusal)?;
    let reservation = Arc::get_mut(&mut charge).ok_or(proto::Reason::Internal(proto::Empty {}))?;
    let target = register_target(
        port, admission, interest, interest.target.as_ref().ok_or_else(invalid)?, after, positioned, reservation, report,
    ).await?;
    let lapses_at = admission.lapses_at;
    interests.register_target(id, target, handle, Some(charge)).map_err(|_| invalid())?;
    Ok(lapses_at)
}

async fn register_selection_target<P: ChangeFeedPort>(
    port: &P,
    admission: &Admission<P::Authority>,
    interest: &proto::Interest,
    after: &FeedCursor,
    positioned: bool,
    reservation: &mut rtdb_budget::memory::MemoryReservation,
    report: &ReadReport,
) -> Outcome<Target> {
    let invalid = || proto::Reason::InvalidRequest(Default::default());
    let selection = fields::interest(interest).and_then(typed_wire::change_selection).map_err(|error| {
        crate::protocol::status::decode_status_refusal(&error).and_then(|refusal| refusal.reason()).unwrap_or_else(invalid)
    })?;
    Ok(match selection {
        typed_wire::ChangeSelection::Rows(selection) => {
            port.admit(admission, &selection).await?;
            Target::Selection(selection)
        }
        typed_wire::ChangeSelection::Indexed(selection) => {
            let basis = admission_step::indexed_basis(after.position, after.event.is_some());
            let witness = port.admit_indexed_selection(admission, selection, basis, positioned, reservation, report).await?;
            Target::Witnessed(witness)
        }
    })
}

fn latest_target(table: rtdb_schema::model::TableName, prefix: Vec<u8>) -> Outcome<PrefixRows> {
    PrefixRows::new(table, prefix).ok_or_else(|| proto::Reason::InvalidRequest(Default::default()))
}

async fn register_target<P: ChangeFeedPort>(
    port: &P,
    admission: &Admission<P::Authority>,
    interest: &proto::Interest,
    target: &proto::interest::Target,
    after: &FeedCursor,
    positioned: bool,
    reservation: &mut rtdb_budget::memory::MemoryReservation,
    report: &ReadReport,
) -> Outcome<Target> {
    let invalid = || proto::Reason::InvalidRequest(Default::default());
    Ok(match target {
        proto::interest::Target::Selection(_) => {
            register_selection_target(port, admission, interest, after, positioned, reservation, report).await?
        }
        proto::interest::Target::LatestRows(selection) => {
            let table = typed_wire::table(selection.table.as_ref()).map_err(|_| invalid())?;
            let rows = latest_target(table, selection.partition_prefix.to_vec())?;
            port.admit(admission, rows.selection()).await?;
            Target::LatestRows(rows)
        }
        proto::interest::Target::KeyedRows(selection) => {
            let keyed = typed_wire::changes::keyed::keyed_rows(selection).map_err(|_| invalid())?;
            port.admit_keyed(admission, &keyed).await?;
            Target::Keyed(keyed)
        }
        proto::interest::Target::Witnessed(sealed) =>
            Target::Witnessed(port.admit_witness(admission, sealed, positioned, report).await?),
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
    let invalid = || proto::Reason::InvalidRequest(Default::default());
    let previous = interests.admission(handle);
    if !names_authority(previous.is_some(), renew) {
        return Err(invalid());
    }
    let credential = credential.ok_or_else(invalid)?;
    let charge = admission_step::entry_charge(credential.encoded_len())
        .and_then(|bytes| memory.try_reserve(bytes)).ok_or_else(change_feed_bytes_refusal)?;
    let admission = port.admit_authority(credential).await?;
    let lapses_at = admission.lapses_at.map(WallTime::as_micros);
    if let Some(previous) = previous {
        let same = port.same_authority(&previous.authority, &admission.authority);
        renew_entry(interests, handle, same, admission, charge)?;
    } else if !interests.register_authority(handle, admission, Some(charge)) {
        return Err(proto::Reason::Internal(proto::Empty {}));
    }
    Ok(lapses_at)
}

fn renew_entry<A>(
    interests: &mut InterestIndex<A>, handle: AuthorityHandle, same: bool, admission: Admission<A>,
    charge: Arc<rtdb_budget::memory::MemoryReservation>,
) -> Outcome<()> {
    let candidate = verbs_step::renewal(same, admission).ok_or(proto::Reason::Forbidden(proto::Empty {}))?;
    let renewed = interests.renew_authority(handle, candidate, Some(charge));
    if !verbs_step::authority_renewal_admitted(same, renewed) {
        return Err(proto::Reason::Forbidden(proto::Empty {}));
    }
    Ok(())
}

/// Return the pool certificate for a recorded erase.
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
    let mut issuer_lineage = Vec::new();
    let answered = match admit(bound, &request.database.0) {
        Ok(()) => status(request).await,
        Err(reason) => Err(reason),
    };
    let outcome = match answered {
        Ok(answer) => {
            issuer_lineage = answer.issuer_lineage.iter().map(|proof| prost::Message::encode_to_vec(proof).into()).collect();
            Outcome::Certificate(answer.certificate)
        }
        Err(reason) => Outcome::Refusal(proto::Refusal::for_verb(Verb::Query, reason, false)),
    };
    Ok(proto::EraseStatusReply { database_id, outcome: Some(outcome), issuer_lineage })
}

/// A raise of the bound database's history floor, which `raise` records and answers sealed: where it went, the floor in
/// force after it, and what clamped it. A refusal once admitted may have raised the floor.
pub async fn raise_floor<F>(
    bound: DatabaseId,
    request: DecodedRaiseFloor,
    raise: impl FnOnce(Version) -> F,
) -> Result<proto::AdvanceRetentionFloorReply, Status>
where
    F: Future<Output = WriteOutcome<proto::RaisedFloor>>,
{
    use proto::advance_retention_floor_reply::Outcome;
    let database_id = to_wire(request.database);
    let answered = match admit(bound, &request.database.0) {
        Ok(()) => raise(request.floor).await,
        Err(reason) => Err(WriteRefused::settled(reason)),
    };
    let outcome = match answered {
        Ok(raised) => {
            data::raised_floor(request, &raised)?;
            Outcome::Raised(raised)
        }
        Err(refused) => Outcome::Refusal(proto::Refusal::for_write(Verb::AdvanceRetentionFloor, refused)),
    };
    Ok(proto::AdvanceRetentionFloorReply { database_id, outcome: Some(outcome) })
}

#[cfg(test)]
pub(crate) async fn heads(backend: &BoundHeads, request: proto::HeadsRequest) -> Result<UnaryAnswer<proto::HeadsReply>, Status> {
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
    let refused = |reason| UnaryAnswer::refused(reply(Outcome::Refusal(proto::Refusal::for_verb(Verb::Query, reason, true))));
    if let Err(reason) = backend.footprint_right() { return Ok(refused(reason)); }
    let DecodedFloorRequest(database, challenge) = DecodedFloorRequest::try_from(request)?;
    let result = match challenge {
        Some(challenge) => backend.lineage(database, challenge).await,
        None => backend.retained_floor(database).await,
    };
    Ok(match result {
        Ok(retained) => {
            directory::retained_floor_reply(&database_id, &retained)?;
            UnaryAnswer::cleared(Cleared::unerasable(reply(Outcome::Retained(retained)), NoErasable::HistoryFloors))
        }
        Err(reason) => refused(reason),
    })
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

/// One pool's route changes after an exclusive pool-local cursor (`rtdb.peer.v1.PeerPort` `RouteChanges`, wave 46 R14).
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

/// One page of routes in the selected pool (`rtdb.peer.observation.v1` `RouteSnapshot`, wave 46 R14).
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

#[cfg(test)]
pub(crate) async fn confirm_scopes(
    backend: &BoundHeads, request: proto::ConfirmScopesRequest,
    coverage: Option<&dyn rtdb_adapter_api::evidence::recovery_certificate::CellCoverageRead>,
) -> Result<UnaryAnswer<proto::ConfirmScopesReply>, Status> {
    use proto::serving_scope_reply::Outcome;

    let DecodedConfirmScopes(databases) = DecodedConfirmScopes::try_from(request)?;
    let mut scopes = futures::stream::iter(databases)
        .map(|database| async move {
            let database_id = Bytes::copy_from_slice(&database.0);
            Ok(match backend.serving_scope(database).await {
                Ok(scope) => {
                    fields::serving_scope_reply(Some(&scope), &database_id)?;
                    proto::ServingScopeReply {
                        database_id, outcome: Some(Outcome::Scope(scope)), recovery_coverage: None, birth: None,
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

#[cfg(test)]
pub(crate) async fn restore_chain(
    backend: &BoundHeads, request: proto::RestoreChainRequest,
) -> Result<UnaryAnswer<proto::RestoreChainReply>, Status> {
    use proto::restore_chain_reply::Outcome;
    let decoded = DecodedRestoreChain::try_from(request)?;
    let result = backend.restore_chain(decoded).await;
    if let Ok(page) = &result {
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

/// One step of the feed of a sealed range: the frame it sends, and where the next page starts, if the feed goes on.
pub struct SealedFeedStep {
    pub frame: FeedFrame,
    pub next: Option<SealedFeedNext>,
}

impl SealedFeedStep {
    /// The reply that the frame carries.
    pub fn reply(&self) -> Option<&rtdb_adapter_api::v1::ChangesFrame> {
        match &self.frame {
            FeedFrame::Control(reply) => Some(reply),
            FeedFrame::Released(replies) => replies.value().first(),
        }
    }
}

/// Reads one page of a sealed range as the next step of its feed.
pub async fn sealed_page(backend: &BoundHeads, page: DecodedSealedChanges) -> Result<SealedFeedStep, Status> {
    let (range, report) = (page.range, page.work.clone());
    sealed_feed_step(range, &report, backend.sealed_changes(page).await)
}

/// Where the next page of a sealed range starts, and the registry it must find there if its interests are indexed.
pub struct SealedFeedNext {
    pub after: u64,
    pub registry_digest: Option<Bytes>,
}

fn sealed_feed_next(request: SealedChangeRange, page: Option<&proto::RowChangePage>, registry_digest: Option<Bytes>) -> Option<SealedFeedNext> {
    let after = page?.through.as_ref()?.position?;
    verbs_step::sealed_feed_continues(request.after, after, request.through, request.owner_scoped)
        .then_some(SealedFeedNext { after, registry_digest })
}

/// One answer of an archive as a step of its feed, checked against the request: a page under an Exact seal of its cut, or
/// the marker of the restore the cursor sits in, each checked after its read; or a refusal with the erase
/// that `report` observed, which ends the feed.
pub(crate) fn sealed_feed_step(
    request: SealedChangeRange, report: &ReadReport, answer: Outcome<(Cleared<crate::protocol::SealedChangeResponse>, InterestIndex)>,
) -> Result<SealedFeedStep, Status> {
    use rtdb_adapter_api::v1::changes_frame::Outcome;
    let reply = |outcome| rtdb_adapter_api::v1::ChangesFrame { database_id: to_wire(request.database), outcome: Some(outcome), ..Default::default() };
    let (response, interests) = match answer {
        Ok(answer) => answer,
        Err(reason) => return Ok(SealedFeedStep {
            frame: FeedFrame::Control(reply(Outcome::Refusal(read_refusal_with_work(Verb::Changes, reason, report)))), next: None,
        }),
    };
    let (response, closure) = response.split();
    let (outcome, next) = sealed_outcome(response, request, &interests)?;
    Ok(SealedFeedStep { frame: FeedFrame::Released(closure.over(vec![reply(outcome)])), next })
}

fn sealed_outcome(
    response: crate::protocol::SealedChangeResponse, request: SealedChangeRange, interests: &InterestIndex,
) -> Result<(rtdb_adapter_api::v1::changes_frame::Outcome, Option<SealedFeedNext>), Status> {
    use crate::protocol::SealedChangeResponse;
    use rtdb_adapter_api::v1::changes_frame::Outcome;
    let (outcome, next) = match response {
        SealedChangeResponse::Rows(rows) => return sealed_rows(rows, request, interests),
        SealedChangeResponse::Indexed(page) => {
            let (pin, _) = directory::indexed_sealed_change_page(&page, request, interests)?;
            let next = sealed_feed_next(request, page.page.as_ref(), Some(pin.digest.clone()));
            (Outcome::IndexedPage(page), next)
        }
        SealedChangeResponse::RegistryChanged(terminal) => {
            directory::sealed_registry_changed(&terminal, request, interests)?;
            (Outcome::RegistryChanged(terminal), None)
        }
    };
    Ok((outcome, next))
}

fn sealed_rows(
    rows: RowChangeResponse, request: SealedChangeRange, interests: &InterestIndex,
) -> Result<(rtdb_adapter_api::v1::changes_frame::Outcome, Option<SealedFeedNext>), Status> {
    use rtdb_adapter_api::v1::changes_frame::Outcome;
    Ok(match rows {
        RowChangeResponse::Page(page) => {
            check_sealed_rows_page(&page, request, interests)?;
            let next = sealed_feed_next(request, Some(&page), None);
            (Outcome::Page(page), next)
        }
        RowChangeResponse::Restored { cap, at, cap_time_micros } => {
            check_sealed_restore_meets(cap, at, request.after)?;
            (Outcome::Restored(carried::restored_message(RestoredForm { cap, at, cap_time: cap_time_micros })), None)
        }
    })
}

/// The answer of a terminally sealed database to an exact read, or none if the caller has no such archive.
pub async fn sealed_read(backend: &BoundHeads, request: DecodedSealedRead) -> Result<Option<UnaryAnswer<rtdb_adapter_api::v1::QueryFrame>>, Status> {
    use rtdb_adapter_api::v1::query_frame::Outcome;
    let (database, at, queries, work) = (request.database, request.at, request.queries.len(), request.work.clone());
    let result = backend.sealed_read(request).await;
    if let Ok(page) = &result {
        directory::sealed_read_page(page.value(), &database.0, at, queries, work.enabled())?;
    }
    let database_id = to_wire(database);
    let absent = result.as_ref().err().map(no_archive) == Some(true);
    Ok(verbs_step::archive_answer(result, absent).map(|result| match result {
        Ok(page) => {
            let (page, closure) = page.split();
            UnaryAnswer::cleared(closure.over(rtdb_adapter_api::v1::QueryFrame { database_id, outcome: Some(Outcome::Page(page)) }))
        }
        Err(reason) => UnaryAnswer::refused(rtdb_adapter_api::v1::QueryFrame {
            database_id, outcome: Some(Outcome::Refusal(read_refusal_with_work(Verb::Query, reason, &work))),
        }),
    }))
}

pub(crate) fn read_refusal_with_work(
    verb: Verb, reason: proto::Reason, work: &rtdb_query::sections::read::ReadReport,
) -> proto::Refusal {
    let mut refusal = proto::Refusal::for_verb(verb, reason, true);
    refusal.work = work.refused().iter().map(crate::protocol::pages::query_work).collect();
    refusal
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

/// The adapter's limits and advertised contracts. What the caller may do is for the service to add, which knows the caller.
pub fn capabilities() -> rtdb_adapter_api::v1::Capabilities {
    rtdb_adapter_api::v1::Capabilities {
        append_envelope: Some(APPEND_ENVELOPE),
        revision: option_env!("RTDB_REVISION").unwrap_or_default().into(),
        features: data_features().to_vec(),
        logkeeper_revision: option_env!("RTDB_LOGKEEPER_REVISION").unwrap_or_default().into(),
        stream_features: Vec::new(), limits: None,
    }
}

pub async fn pool_watch(
    backend: &BoundHeads,
    request: proto::PoolWatchRequest,
) -> Result<UnaryAnswer<proto::PoolWatchReply>, Status> {
    let decoded = DecodedPoolWatch::try_from(request)?;
    Ok(UnaryAnswer::from_read(backend.pool_watch(decoded).await, pool_watch_reply))
}

pub(crate) fn pool_watch_reply(result: Outcome<proto::PoolWatchPage>) -> proto::PoolWatchReply {
    use proto::pool_watch_reply::Outcome;
    let outcome = match result {
        Ok(page) => Outcome::Page(page),
        Err(reason) => Outcome::Refusal(proto::Refusal::for_verb(Verb::PoolWatch, reason, true)),
    };
    proto::PoolWatchReply { outcome: Some(outcome) }
}

pub async fn drop_database(backend: &BoundLifecycle, request: proto::DropRequest) -> Result<proto::DropReply, Status> {
    use proto::drop_reply::Outcome;
    let verb = Verb::Drop;
    let decoded = DecodedDrop::try_from(request)?;
    let database = decoded.scope.database_id.0;
    let outcome = match backend.drop_database(decoded).await {
        Ok(dropped) => {
            if !identifies(&dropped.database_id, database.as_bytes()) {
                return Err(internal_status("adapter drop ended another database", lost_effect(verb)));
            }
            Outcome::Dropped(dropped)
        }
        Err(refused) => Outcome::Refusal(proto::Refusal::for_order(verb, refused)),
    };
    Ok(proto::DropReply { database_id: Bytes::copy_from_slice(database.as_bytes()), outcome: Some(outcome) })
}

pub async fn restore(backend: &BoundLifecycle, request: proto::RestoreRequest) -> Result<proto::RestoreReply, Status> {
    let verb = Verb::Restore;
    let post = |error| status_after_handoff(verb, error);
    let (database, result) = match DecodedRestore::try_from(request) {
        Ok(decoded) => {
            let (scope, target) = (decoded.scope, decoded.target);
            let result = backend.restore(decoded).await;
            if let Ok(done) = &result {
                lifecycle::restore_done(done, scope, target, backend.frame_facts()).map_err(post)?;
            }
            (scope.database_id.0, result)
        }
        Err(LifecycleDecodeError::Malformed(status)) => return Err(status),
        Err(LifecycleDecodeError::Invalid { database, error }) => (database.0, Err(backend.refuse_decoding(LifecycleVerb::Restore, &error))),
    };
    Ok(proto::RestoreReply { database_id: Bytes::copy_from_slice(database.as_bytes()), outcome: Some(restore_outcome(result)) })
}

fn restore_outcome(result: Result<proto::RestoreDone, crate::protocol::status::Refused>) -> proto::restore_reply::Outcome {
    use proto::restore_reply::Outcome;
    match result {
        Ok(done) => Outcome::Restored(done),
        Err(refused) => Outcome::Refusal(proto::Refusal::for_order(Verb::Restore, refused)),
    }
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

struct DirectoryVerbs;

#[async_trait::async_trait]
impl crate::cell::service::PeerDirectoryVerbs for DirectoryVerbs {
    async fn feed_position(&self, backend: &BoundHeads, request: proto::FeedPositionRequest) -> Result<UnaryAnswer<proto::FeedPositionReply>, Status> {
        feed_position(backend, request).await
    }

    async fn pool_watch(&self, backend: &BoundHeads, request: proto::PoolWatchRequest) -> Result<UnaryAnswer<proto::PoolWatchReply>, Status> {
        pool_watch(backend, request).await
    }

    async fn database_route(&self, backend: &BoundHeads, request: proto::RouteRequest) -> Result<UnaryAnswer<proto::RouteReply>, Status> {
        database_route(backend, request).await
    }

    async fn route_changes(&self, backend: &BoundHeads, request: proto::RouteChangesRequest) -> Result<UnaryAnswer<proto::RouteChangesReply>, Status> {
        route_changes(backend, request).await
    }

    async fn route_snapshot(&self, backend: &BoundHeads, request: proto::RouteSnapshotRequest) -> Result<UnaryAnswer<proto::RouteSnapshotReply>, Status> {
        route_snapshot(backend, request).await
    }

    async fn pool_envelope(&self, backend: &BoundHeads, request: proto::PoolEnvelopeRequest) -> Result<proto::PoolEnvelopeReply, Status> {
        pool_envelope(backend, request).await
    }
}

/// Binds the cell's authenticated router directory service to the transport-free directory verbs.
pub fn peer_directory(observations: &crate::cell::service::Observations) -> crate::cell::service::PeerDirectory {
    observations.peer_directory_with(Arc::new(DirectoryVerbs))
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

#[cfg(test)]
mod tests;
