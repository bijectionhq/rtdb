//! The adapter verbs, transport-free: each takes its decoded request and answers its typed reply.
//!
//! A verb admits the request against its bound database, drives its port, checks the port's answer and renders a
//! domain refusal into the reply's `oneof`. Transport errors are `Status`es carrying `rtdb-error-bin`. The transport
//! only decodes the request and encodes the reply (Pass N §3.3: decode, then port). A cell verb's port is its bound
//! route ([`BoundHeads`], [`BoundLifecycle`]); a data verb's port is the bound data call's method the service passes in.

use rtdb_typed::interest::PlaceFamilyRows;
use rtdb_typed::read::ReadReport;
use rtdb_adapter_api::status::invalid_request_status;
use rtdb_adapter_api::typed as typed_wire;
use crate::protocol::database::{admit, rebound, to_wire};
use std::{collections::{BTreeMap, HashMap}, future::Future, sync::Arc};

use bytes::Bytes;
use futures::{Stream, StreamExt, stream::BoxStream};
use tonic::Status;

use crate::cell::decode::{
    DecodedArmedDeadlines, DecodedAttach, DecodedConfirmScopes, DecodedCreate, DecodedDirectoryDatabase, DecodedDrop,
    DecodedFeedPosition, DecodedFiredDeadlines, DecodedFork, DecodedForkFilterOpeningRequest, DecodedGrantRoots, DecodedHeadsRequest, DecodedPoolHeadReplay, DecodedPoolWatch,
    DecodedReadSuspension, DecodedRestore, DecodedRestoreChain, DecodedResume, DecodedRouteChanges, DecodedRouteSnapshot, DecodedSealTerminal, DecodedSealsAfter,
    DecodedSuspend, LifecycleDecodeError,
};
use crate::cell::heads::route::{BoundHeads, NodeHeads};
use crate::cell::lifecycle::{BoundLifecycle, Verb as LifecycleVerb};
use crate::data::decode::{
    DecodedCensusRequest, DecodedChangesOpen, DecodedFloorRequest, DecodedFootprintRequest, DecodedPendingRowDues, DecodedRead, DecodedSealedChanges, DecodedSealedRead,
    DecodedEraseStatus, DecodedHandoff, DecodedPinFeed, DecodedRaiseFloor, DecodedReleaseFeedPin, PinFeedOrder, SealedChangeRange, SealedReadDecodeError,
};
use rtdb_effects::WallTime;
use rtdb_history::history_pin::{CursorPinCommand, CursorPinGrant, FeedPinRequest};
use rtdb_typed::changes::WriterChangeCursor;
use rtdb_value::{coord::{DatabaseId, Version, WriterEpoch}};

use crate::protocol::{
    APPEND_ENVELOPE, DecodedSubmit, RefusalEffect, SubmitAnswer, SubmitOrder, Verb,
    interests::{Admission, AuthorityHandle, InterestId, InterestIndex, KeyedInterest, Target, WatchedWitness},
    ports::{
        EraseStatus, Outcome, PendingRowDuesResponse, PoolFeedSubscription, ReadStream, RowChangeResponse,
        SubmitResult, Subscription, SuspensionRead, WriterBinding,
    },
    proto::{self, watch_session_reply::Outcome as WatchReply},
    status::{
        RefusalVerbExt as _, attach_read_evidence, internal_status, limit_exceeded_status, status_after_handoff,
        status_from_refusal,
    },
};

/// A reply and whether the verb handed its request to a mutating port before answering.
pub struct Answered<R> {
    pub reply: R,
    pub handed_off: bool,
}

/// One admitted submit session: its fixed writer binding, and the Covering seal genesis already sent.
pub struct SubmitSession {
    writer: Outcome<WriterBinding>,
    carried_genesis: Option<Bytes>,
    verifier: Option<&'static dyn rtdb_adapter_api::evidence::certificate::CutVerifier>,
}

/// One submit's reply, whether it was handed to the writer, and whether the session ends after it.
pub struct Submitted {
    pub reply: proto::SubmitReply,
    pub handed_off: bool,
    pub end_session: bool,
}

pub(crate) fn recovered_escrow_receipt(
    database: DatabaseId, seal: proto::SealKind, result: Outcome<SubmitResult>,
    verifier: Option<&'static dyn rtdb_adapter_api::evidence::certificate::CutVerifier>,
) -> Result<proto::SubmitReply, Status> {
    use proto::submit_reply::Outcome;
    let database_id = to_wire(database);
    let outcome = match result {
        Ok(SubmitResult::Applied(applied)) => {
            data::applied(&applied, &database_id, verifier)?;
            fields::seal_kind(applied.sealed.as_ref(), seal)?;
            Outcome::Applied(applied)
        }
        Ok(SubmitResult::Refused { recorded_at: Some(cut), reason, .. }) => {
            data::recorded_refusal(&cut, &database_id)?;
            Outcome::Refusal(proto::Refusal::recorded(cut, reason))
        }
        Err(reason) => Outcome::Refusal(proto::Refusal::new(reason, RefusalEffect::NotApplied)),
        Ok(_) => Outcome::Refusal(proto::Refusal::new(
            proto::refusal::Reason::EscrowDenied(typed_wire::escrow::escrow_denied_to_wire(rtdb_typed::escrow::Refusal::ReceiptUnknown)),
            RefusalEffect::NotApplied,
        )),
    };
    Ok(proto::SubmitReply { database_id, outcome: Some(outcome), refusal_site: None })
}

impl SubmitSession {
    /// The session bound to the writer captured at its admission.
    pub fn new(
        writer: Outcome<WriterBinding>, verifier: Option<&'static dyn rtdb_adapter_api::evidence::certificate::CutVerifier>,
    ) -> Self {
        Self { writer, carried_genesis: None, verifier }
    }

    /// Answer one submit of the session in request order. The writer confirms the binding at the ordered append.
    pub(crate) async fn submit<F>(
        &mut self,
        request: DecodedSubmit,
        dispatch: impl FnOnce(WriterBinding, SubmitOrder) -> F,
    ) -> Result<Submitted, Status>
    where
        F: Future<Output = SubmitAnswer>,
    {
        use proto::{refusal::Reason, submit_reply::Outcome};
        let database = to_wire(request.database);
        let seal_kind = request.seal;
        let mut after_handoff = false;
        let SubmitAnswer { outcome: resolved, work } = match &self.writer {
            Ok(writer) if writer.database == request.database => match request.order {
                Some(order) => {
                    after_handoff = true;
                    dispatch(*writer, order).await
                }
                None => SubmitAnswer { outcome: Err(Reason::AppendEnvelopeExceeded(proto::Empty {})), work: None },
            },
            Ok(writer) => SubmitAnswer { outcome: Err(rebound(writer.database)), work: None },
            Err(reason) => SubmitAnswer { outcome: Err(reason.clone()), work: None },
        };
        let post = |error| status_after_handoff(Verb::Submit, error);
        let carried_genesis = &mut self.carried_genesis;
        let mut refusal_site = None;
        let mut outcome = (|| -> Result<Outcome, Status> {
            Ok(match resolved {
                Ok(SubmitResult::Applied(mut applied)) => {
                    data::applied(&applied, &database, self.verifier)?;
                    fields::seal_kind(applied.sealed.as_ref(), seal_kind)?;
                    if let Some(sealed) = applied.sealed.as_mut().filter(|sealed| sealed.kind() == proto::SealKind::Covering) {
                        match carried_genesis.as_ref() == Some(&sealed.segment_id) {
                            true => sealed.genesis = Bytes::new(),
                            false => *carried_genesis = Some(sealed.segment_id.clone()),
                        }
                    }
                    Outcome::Applied(applied)
                }
                Ok(SubmitResult::Validated(validated)) => {
                    fields::outcome_cut(validated.cut.as_ref(), &database)?;
                    Outcome::Validated(validated)
                }
                Ok(SubmitResult::FenceNoop(applied)) => {
                    data::fence_noop(&applied, &database)?;
                    Outcome::Applied(applied)
                }
                Ok(SubmitResult::Refused { recorded_at, reason, site }) => {
                    refusal_site = site.map(|site| site as i32);
                    let refusal = match recorded_at {
                        Some(cut) => {
                            data::recorded_refusal(&cut, &database)?;
                            proto::Refusal::recorded(cut, reason)
                        }
                        None => proto::Refusal::for_verb(Verb::Submit, reason, after_handoff),
                    };
                    Outcome::Refusal(refusal)
                }
                Err(reason) => Outcome::Refusal(proto::Refusal::for_verb(Verb::Submit, reason, after_handoff)),
            })
        })()
        .map_err(post)?;
        if let (Outcome::Refusal(refusal), Some(work)) = (&mut outcome, work) {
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
        let end_session = self.writer.is_err() || matches!(&outcome, Outcome::Refusal(proto::Refusal {
            reason: Some(Reason::Unavailable(_)
                | Reason::Fenced(proto::refusal::Fenced { fence: None, .. })
                | Reason::WriterEpochStale(_)
                | Reason::LogRegressed(_)
                | Reason::HistoryTruncated(_)
                | Reason::Gone(_)
                | Reason::Moved(_)
                | Reason::NotWriter(_)
                | Reason::Redirect(_)), ..
        }));
        Ok(Submitted {
            reply: proto::SubmitReply { database_id: database, outcome: Some(outcome), refusal_site },
            handed_off: after_handoff,
            end_session,
        })
    }
}

/// The replies of one admitted read on the route bound to `bound`: its pages at one admitted cut, through the
/// terminal page, or one refusal. A malformed request is refused before the route opens anything.
pub(crate) fn read<'a, F>(
    bound: DatabaseId,
    reader: impl FnOnce(DecodedRead) -> F + Send + 'a,
    request: DecodedRead,
    verifier: Option<&'static dyn rtdb_adapter_api::evidence::certificate::CutVerifier>,
) -> Result<impl Stream<Item = Result<proto::ReadReply, Status>> + Send + 'a, Status>
where
    F: Future<Output = Outcome<ReadStream>> + Send + 'a,
{
    use proto::read_reply::Outcome;

    Ok(async_stream::try_stream! {
        let query_count = request.query_count;
        let expected_database = request.database;
        let strict_scan = request.strict_scan();
        let read_at = request.at;
        let expected_at = read_at.exact();
        let seal_kind = request.seal;
        let require_cut_evidence = seal_kind.is_some();
        let work = request.work.clone();
        let report_work = work.enabled();
        let database_id = to_wire(expected_database.unwrap_or(bound));
        let reply = |outcome| proto::ReadReply { database_id: database_id.clone(), outcome: Some(outcome) };
        let admitted = match expected_database {
            Some(database) => admit(bound, &database.0),
            None => Ok(()),
        };
        let started = match admitted {
            Ok(()) => reader(request).await,
            Err(rebound) => Err(rebound),
        };
        let mut responses = match started {
            Ok(responses) => responses,
            Err(reason) => {
                data::read_refusal(&reason, Some(bound.0.as_slice()))?;
                yield reply(Outcome::Refusal(read_refusal_with_work(Verb::Read, reason, &work, verifier)));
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
                    yield reply(Outcome::Refusal(read_refusal_with_work(Verb::Read, reason, &work, verifier)));
                    break;
                }
            };
            data::read_page(&page, query_count, report_work)?;
            let cut = page.cut.as_ref()
                .ok_or_else(|| internal_status("adapter read is missing its cut", RefusalEffect::NotApplied))?;
            let evidence = page.evidence.as_ref();
            let speculative = page.speculative.as_ref().map(typed_wire::SpeculativeReadHeader::try_from).transpose()
                .map_err(|_| internal_status("invalid speculative read header", RefusalEffect::NotApplied))?;
            if speculative.is_some() != (read_at == typed_wire::ReadAt::Speculative)
                || speculative.is_some_and(|header| header.position != cut.position || evidence.is_some())
            {
                Err(internal_status("adapter read answered at the wrong speculative cut", RefusalEffect::NotApplied))?;
            }
            fields::read_provenance(cut, evidence, require_cut_evidence)?;
            let placed = page.placed_from.is_some_and(|placed_from| cut.position >= placed_from);
            if require_cut_evidence && placed && evidence.is_none_or(|evidence| evidence.certificate.is_none()) {
                Err(internal_status("placed read is missing its cut certificate", RefusalEffect::NotApplied))?;
            }
            if strict_scan && evidence.and_then(|evidence| evidence.certificate.as_ref())
                .is_none_or(|certificate| certificate.scan_window.is_none())
            {
                Err(internal_status("strict scan is missing its window certificate", RefusalEffect::NotApplied))?;
            }
            if let Some(seal_kind) = seal_kind.filter(|_| cut.position > 0 && !placed && !strict_scan) {
                fields::seal_kind(evidence.and_then(|evidence| evidence.sealed.as_ref()), seal_kind)?;
            }
            let admitted = basis.get_or_insert_with(|| {
                (cut.clone(), evidence.cloned(), page.register_version, page.register_digest.clone(), speculative, page.edep_evidence.clone())
            });
            if cut.database_id.as_ref() != bound.0
                || expected_at.is_some_and(|position| position != cut.position)
                || admitted.4 != speculative
                || &admitted.0 != cut
                || admitted.1.as_ref() != evidence
                || admitted.2 != page.register_version
                || admitted.3 != page.register_digest
                || admitted.5 != page.edep_evidence
            {
                Err(internal_status("adapter read changed its admitted cut or evidence", RefusalEffect::NotApplied))?;
            }
            let complete = page.complete;
            super::status::observe_read_edep(&work, &page, verifier)?;
            yield reply(Outcome::Page(page));
            if complete || strict_scan {
                break;
            }
        }
    })
}

/// The longest a read naming a min cut waits for its follower to apply it.
pub const MAX_READ_WAIT: std::time::Duration = std::time::Duration::from_secs(30);

/// The memory one change feed's interests may hold, charged to its call's memory.
pub const CHANGE_FEED_BYTES: usize = 64 * 1024 * 1024;

/// What one interest costs its feed beyond its encoded selection, held four times over.
const INTEREST_OVERHEAD: usize = 512;

/// The memory scope of one change feed under its call's `memory`.
pub fn change_feed_memory(memory: &Arc<rtdb_budget::memory::MemoryBudget>) -> Arc<rtdb_budget::memory::MemoryBudget> {
    memory.scope_with_limit(CHANGE_FEED_BYTES)
}

/// The refusal of a registration past [`CHANGE_FEED_BYTES`].
pub fn change_feed_bytes_refusal() -> proto::refusal::Reason {
    proto::refusal::Reason::Overloaded(proto::refusal::Overloaded {
        dimension: proto::refusal::OverloadDimension::ChangeFeedBytes as i32,
    })
}

/// One page read of a live change feed: its interests, each under its own authority, its position (the page's
/// exclusive cursor) and its open, which names the group limit and the seal each page carries.
pub struct FeedRead<'a, A> {
    pub interests: &'a InterestIndex<A>,
    pub after: u64,
    pub after_event: Option<&'a proto::ChangeEventPosition>,
    pub open: &'a DecodedChangesOpen,
    pub witness_after: Option<u64>,
    pub drain_through: Option<u64>,
}

impl<A> Clone for FeedRead<'_, A> {
    fn clone(&self) -> Self { *self }
}

impl<A> Copy for FeedRead<'_, A> {}

/// A live feed's page read: the page or restore marker its interests read, or the live interests whose own authority
/// no longer held before the read or after its snapshot, each with the refusal its check met, in which case nothing of
/// the read is delivered.
pub enum FeedPage {
    Read(RowChangeResponse, WitnessAdvances),
    /// No new owner cut is yet certified. Keep the cursor and poll again on an advance.
    Waiting,
    Lapsed(Vec<(InterestId, proto::Refusal)>),
    AuthorityLapsed(Vec<(AuthorityHandle, proto::refusal::Reason)>),
}

impl FeedPage {
    pub(crate) fn lapsed(interests: Vec<(InterestId, proto::refusal::Reason)>) -> Self {
        Self::Lapsed(interests.into_iter().map(|(id, reason)| {
            (id, proto::Refusal::for_verb(Verb::Changes, reason, true))
        }).collect())
    }
}

pub(crate) fn changes_read_refusal(
    reason: proto::refusal::Reason, report: &ReadReport,
    verifier: Option<&'static dyn rtdb_adapter_api::evidence::certificate::CutVerifier>,
) -> proto::Refusal {
    let mut refusal = proto::Refusal::for_verb(Verb::Changes, reason, true);
    let evidence = report.evidence();
    if evidence.cover.is_some() || !evidence.registry_covers.is_empty() {
        if let Err(error) = attach_read_evidence(&mut refusal, evidence, verifier) {
            return proto::Refusal::for_verb(Verb::Changes, super::status::reason_for_anomaly(&error), true);
        }
    }
    refusal
}

#[derive(Default)]
pub struct WitnessAdvances {
    pub observed: Option<u64>,
    pub invalidated: Vec<proto::WitnessInvalidated>,
    pub stable: Vec<(InterestId, Option<WallTime>)>,
}

/// The ports of a live change feed on the database its call is bound to. The call's own credentials opened the feed and
/// authorise nothing after: each interest reads under the authority its port admitted for it alone.
#[async_trait::async_trait]
pub trait ChangeFeedPort: Send + Sync + 'static {
    /// The authority one interest is admitted, read and delivered under.
    type Authority: Send + Sync + 'static;

    fn monotonic(&self) -> Arc<dyn rtdb_effects::Monotonic>;

    /// The composition's installed placed cut verifier, which alone decodes a delivered placed certificate to reduce it;
    /// without one a placed certificate is refused typed.
    fn cut_verifier(&self) -> Option<&'static dyn rtdb_adapter_api::evidence::certificate::CutVerifier>;

    async fn update_cursor_pin(&self, id: u64, command: CursorPinCommand) -> Outcome<CursorPinGrant>;

    /// Admits a credential independently of the feed opener and other handles.
    async fn admit_authority(&self, credential: &proto::InterestAuthority) -> Outcome<Admission<Self::Authority>>;

    /// A renewal must preserve the scope and admission constraints of the registered handle.
    fn same_authority(&self, previous: &Self::Authority, next: &Self::Authority) -> bool;

    async fn admit(&self, admission: &Admission<Self::Authority>, selection: &rtdb_typed::interest::Selection) -> Outcome<()>;

    async fn admit_keyed(
        &self, _admission: &Admission<Self::Authority>, _rows: &typed_wire::changes::keyed::KeyedRows,
        _after: rtdb_typed::changes::WriterChangeCursor,
    ) -> Outcome<rtdb_typed::changes::lanes::Lane<rtdb_typed::changes::WriterChangeCursor>> {
        Err(proto::refusal::Reason::Unindexed(proto::Empty {}))
    }

    async fn admit_witness(
        &self, admission: &Admission<Self::Authority>, sealed: &[u8], positioned: bool, report: &ReadReport,
    ) -> Outcome<WatchedWitness>;

    async fn admit_indexed_selection(
        &self, admission: &Admission<Self::Authority>, selection: rtdb_typed::interest::IndexedSelection,
        basis: u64, positioned: bool, charge: &mut rtdb_budget::memory::MemoryReservation, report: &ReadReport,
    ) -> Outcome<WatchedWitness>;

    async fn admit_held_witness(
        &self, admission: &Admission<Self::Authority>, sealed: &[u8], recipe: Option<&[u8]>, positioned: bool,
        charge: &mut rtdb_budget::memory::MemoryReservation, report: &ReadReport,
    ) -> Outcome<WatchedWitness>;

    /// One page of `read`, from one snapshot of the head, each interest's events read as its own scope reads them:
    /// each active authority is checked before the read and again after the snapshot it answers from. Failure is
    /// answered [`FeedPage::AuthorityLapsed`] in place of the page.
    async fn page(&self, read: FeedRead<'_, Self::Authority>) -> Outcome<FeedPage>;

    /// Observes a watched advance or a feed boundary beyond the current cursor.
    async fn advanced(&self, read: FeedRead<'_, Self::Authority>, witnessed: Option<u64>) -> Outcome<()>;

    /// Resolves at wall time `at`, when a live interest's authority lapses; at once for a time already past.
    async fn lapse(&self, at: WallTime);

    /// Observes the database's writer raising its restorable floor above the position `observed`, including a raise
    /// before the call, and answers the raised position.
    async fn floor_raised(&self, observed: u64) -> Outcome<u64>;

    /// The database's restorable floors as `RestorableFloors` reads them, unsealed and admitted to no one: what the feed
    /// compares its advances with. `None` when the feed carries none (its listener serves no directory reads).
    async fn floors(&self) -> Outcome<Option<proto::RestorableFloors>>;

    /// Seals `floors` for the live interests whose own authority admits a `RestorableFloors` read of the database, and
    /// answers their ids, ascending: an advance is delivered under each interest's own authority, never the opener's.
    /// No interest admitting, it answers none and leaves `floors` unsealed.
    async fn floors_for(&self, floors: &mut proto::RestorableFloors, interests: &InterestIndex<Self::Authority>) -> Vec<InterestId>;

    /// The current unsealed retained floor, if the listener serves directory reads.
    async fn retained_floor(&self) -> Outcome<Option<proto::RetainedFloor>>;

    /// Waits for the durable collected-before position to exceed `observed`.
    async fn retained_floor_advanced(&self, observed: u64) -> Outcome<proto::RetainedFloor>;

    /// Seals and identifies the interests whose own authority admits this retained-floor observation.
    /// A registration catch-up is delivered only to `registered`.
    async fn retained_floor_for(
        &self, retained: &mut proto::RetainedFloor, interests: &InterestIndex<Self::Authority>, registered: Option<InterestId>,
    ) -> Vec<InterestId>;
}

/// Whether `next` raised any floor of `previous`: the database's own, or that of a writer incarnation both list.
/// A new incarnation is never a raise (it opens at the floor in force), nor is a floor a new fork lowered.
pub(crate) fn floors_rose(previous: &proto::RestorableFloors, next: &proto::RestorableFloors) -> bool {
    let position = |cut: Option<&proto::Cut>| cut.map_or(0, |cut| cut.position);
    position(next.database_floor.as_ref()) > position(previous.database_floor.as_ref())
        || next.incarnations.iter().any(|entry| previous.incarnations.iter()
            .find(|before| before.incarnation == entry.incarnation)
            .is_some_and(|before| position(entry.floor.as_ref()) > position(before.floor.as_ref())))
}

fn cursor_covers(through: &proto::ChangeCursor, after: &proto::ChangeCursor) -> bool {
    match through.position.cmp(&after.position) {
        std::cmp::Ordering::Greater => true,
        std::cmp::Ordering::Less => false,
        std::cmp::Ordering::Equal => match (&through.event, &after.event) {
            (None, _) => true,
            (Some(_), None) => false,
            (Some(through), Some(after)) => {
                (through.event_key.as_ref(), through.interest) >= (after.event_key.as_ref(), after.interest)
            }
        },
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
pub fn change_feed<P: ChangeFeedPort>(
    bound: DatabaseId,
    open: DecodedChangesOpen,
    port: Arc<P>,
    commands: impl Stream<Item = Result<proto::ChangesCommand, Status>> + Send + 'static,
    memory: Arc<rtdb_budget::memory::MemoryBudget>,
) -> BoxStream<'static, Result<proto::ChangesReply, Status>> {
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
        Feed(Option<Result<proto::ChangesReply, Status>>),
    }
    let database_id = to_wire(open.database);
    let reply = move |outcome| proto::ChangesReply { database_id: database_id.clone(), outcome: Some(outcome) };
    let refused = |reason| Reply::Refusal(proto::Refusal::for_verb(Verb::Changes, reason, true));
    let ended = |id, refusal| Reply::Ended(proto::InterestEnded {
        id, refusal: Some(refusal),
    });
    let authority_refused = |handle, reason| Reply::AuthorityRefused(proto::AuthorityRefused {
        handle, refusal: Some(proto::Refusal::for_verb(Verb::Changes, reason, true)),
    });
    let interest_refused = |id, reason, report: &ReadReport| Reply::InterestRefused(proto::InterestRefused {
        id, refusal: Some(changes_read_refusal(reason, report, None)),
    });
    async_stream::try_stream! {
        if let Err(rebound) = admit(bound, &open.database.0) {
            yield reply(refused(rebound));
            return;
        }
        let starting = open.starting.clone();
        let mut warning = None;
        let monotonic = port.monotonic();
        let grant = if let Some(id) = open.cursor_pin_id {
            let sent = monotonic.now();
            let command = CursorPinCommand::Enroll { after: rtdb_value::coord::Version(starting.position) };
            match port.update_cursor_pin(id, command).await {
                Ok(grant) => {
                    let remaining = grant.window.warn_at.0.saturating_sub(grant.witnessed_upper.0).max(0);
                    let deadline = sent.saturating_add(std::time::Duration::from_micros(remaining as u64));
                    let pinned = proto::ChangeCursorPin {
                        cursor: Some(starting.clone()), expires_at_micros: grant.window.expires.0,
                    };
                    warning = Some((deadline, pinned.clone()));
                    yield reply(Reply::CursorPinned(pinned));
                    Some(grant)
                }
                Err(reason) => {
                    yield reply(refused(reason));
                    return;
                }
            }
        } else {
            None
        };
        let feed_reply = reply.clone();
        let feed_clock = Arc::clone(&monotonic);
        let mut feed: BoxStream<'_, Result<proto::ChangesReply, Status>> = async_stream::try_stream! {
        let reply = feed_reply;
        let mut commands = Box::pin(commands);
        let mut interests = InterestIndex::<P::Authority>::default();
        let mut position = starting.position;
        let mut after_event = starting.event.clone();
        let mut owner_time = None;
        let mut acknowledged = starting;
        // The floors the feed last read, the baseline each advance is compared with; `None` when it carries none.
        let mut floors = match port.floors().await {
            Ok(floors) => floors,
            Err(reason) => {
                yield reply(refused(reason));
                return;
            }
        };
        let mut retained = match port.retained_floor().await {
            Ok(retained) => retained,
            Err(reason) => {
                yield reply(refused(reason));
                return;
            }
        };
        if let Some(baseline) = &retained {
            directory::retained_floor_reply(&open.database.0, baseline)?;
        }
        let mut collection_update = port.retained_floor_advanced(retained.as_ref().map_or(0, |floor| floor.collected_before));
        let mut floor_seen = floors.as_ref().and_then(|floors| floors.database_floor.as_ref()).map_or(0, |cut| cut.position);
        // Whether a page read is owed: after a registration or an advance, until a read moves the position no further.
        let mut owed = false;
        let mut witness_position = position;
        let mut pending_invalidations = BTreeMap::<InterestId, proto::WitnessInvalidated>::new();
        let mut certificate_pages = rtdb_adapter_api::evidence::certificate::PageCertificates::new(port.cut_verifier());
        let mut awaiting_certificate = false;
        loop {
            let reading = !interests.is_empty();
            let lapse = interests.next_lapse();
            let witnessed = interests.has_witnesses().then_some(witness_position);
            let witness_expiry = interests.next_witness_expiry();
            let drain_through = pending_invalidations.values().filter_map(|pending| pending.observed.as_ref().map(|cut| cut.position)).max();
            let read = FeedRead {
                interests: &interests, after: position, after_event: after_event.as_ref(), open: &open,
                witness_after: witnessed, drain_through,
            };
            // The branches run after the select, where `try_stream!` sees their `?`.
            let step = tokio::select! {
                biased;
                command = commands.next() => Step::Command(command),
                () = port.lapse(lapse.unwrap_or(WallTime::MAX)), if lapse.is_some() => Step::Lapsed(lapse.unwrap_or(WallTime::MAX)),
                () = port.lapse(witness_expiry.unwrap_or(WallTime::MAX)), if reading && !owed && witness_expiry.is_some() => Step::Read,
                advanced = &mut collection_update, if reading && retained.is_some() => Step::RetainedFloorAdvanced(advanced),
                () = std::future::ready(()), if reading && owed && !awaiting_certificate => Step::Read,
                () = rtdb_database::feeds::wait_for_certificate_retry(feed_clock.as_ref()), if reading && awaiting_certificate => Step::Read,
                raised = port.floor_raised(floor_seen), if floors.is_some() => Step::FloorRaised(raised),
                advanced = port.advanced(read, witnessed), if reading && !owed => Step::Advanced(advanced),
            };
            match step {
                Step::Command(None) => break,
                Step::Command(Some(command)) => match command?.command {
                    Some(Command::RegisterInterest(registration)) => {
                        let interest = registration.interest.as_ref()
                            .ok_or_else(|| invalid_request_status("A registration names its interest"))?;
                        let id = interest.id;
                        let after = proto::ChangeCursor { position, event: after_event.clone() };
                        let report = ReadReport::default();
                        match register(port.as_ref(), &mut interests, &memory, &registration, interest, &after, &open, &report).await {
                            Ok((lapses_at, lane_cursor)) => {
                                owed = true;
                                yield reply(Reply::Registered(proto::InterestRegistered {
                                    id, after: position, lapses_at_micros: lapses_at.map(WallTime::as_micros),
                                    after_event: after_event.clone(), lane_cursor,
                                }));
                                if let Some(mut baseline) = retained.clone().filter(|floor| floor.collected_before > 0) {
                                    let delivered = port.retained_floor_for(&mut baseline, &interests, Some(id)).await;
                                    if !delivered.is_empty() {
                                        yield reply(Reply::RetainedFloorAdvanced(proto::RetainedFloorAdvanced {
                                            at: position, retained: Some(baseline), interests: delivered,
                                        }));
                                    }
                                }
                            }
                            Err(reason) => yield reply(interest_refused(id, reason, &report)),
                        }
                    }
                    Some(Command::RegisterAuthority(registration)) => {
                        let handle = registration.handle;
                        match set_authority(port.as_ref(), &mut interests, &memory, handle, registration.credential.as_ref(), false).await {
                            Ok(lapses_at_micros) => yield reply(Reply::AuthorityRegistered(proto::AuthorityRegistered { handle, lapses_at_micros })),
                            Err(reason) => yield reply(authority_refused(handle, reason)),
                        }
                    }
                    Some(Command::RenewAuthority(renewal)) => {
                        let handle = renewal.handle;
                        match set_authority(port.as_ref(), &mut interests, &memory, handle, renewal.credential.as_ref(), true).await {
                            Ok(lapses_at_micros) => yield reply(Reply::AuthorityRenewed(proto::AuthorityRenewed { handle, lapses_at_micros })),
                            Err(reason) => yield reply(authority_refused(handle, reason)),
                        }
                    }
                    Some(Command::UnregisterAuthority(handle)) => {
                        if interests.unregister_authority(handle) {
                            yield reply(Reply::AuthorityUnregistered(handle));
                        } else {
                            yield reply(authority_refused(handle, proto::refusal::Reason::InvalidRequest(proto::Empty {})));
                        }
                    }
                    Some(Command::Unregister(id)) => {
                        interests.unregister(id);
                        pending_invalidations.remove(&id);
                        yield reply(Reply::Unregistered(id));
                    }
                    Some(Command::AcknowledgeCursor(cursor)) => {
                        let (id, grant) = open.cursor_pin_id.zip(grant)
                            .ok_or_else(|| invalid_request_status("A cursor acknowledgement requires a pinned feed"))?;
                        let delivered = proto::ChangeCursor { position, event: after_event.clone() };
                        let partial_ok = cursor.event.as_ref().is_none_or(|event| {
                            open.event_limits.is_some() && cursor.position != 0 && event.event_key.len() == 32
                        });
                        if !partial_ok || !cursor_covers(&cursor, &acknowledged) || !cursor_covers(&delivered, &cursor) {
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
                                yield reply(Reply::CursorAcknowledged(cursor));
                            }
                            Err(reason) => {
                                yield reply(refused(reason));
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
                        for id in interests.end_authority(handle) {
                            pending_invalidations.remove(&id);
                            yield reply(ended(id, refusal.clone()));
                        }
                        yield reply(Reply::AuthorityEnded(proto::AuthorityEnded { handle, refusal: Some(refusal) }));
                    }
                }
                Step::Advanced(Ok(())) => owed = true,
                Step::FloorRaised(Ok(raised)) => {
                    floor_seen = raised;
                    match port.floors().await {
                        Ok(Some(mut next)) => {
                            directory::restorable_floors_reply(&open.database.0, &next)?;
                            let rose = floors.as_ref().is_some_and(|previous| floors_rose(previous, &next));
                            floors = Some(next.clone());
                            let delivered = if rose { port.floors_for(&mut next, &interests).await } else { Vec::new() };
                            if !delivered.is_empty() {
                                yield reply(Reply::FloorsAdvanced(proto::RestorableFloorsAdvanced {
                                    at: position, floors: Some(next), interests: delivered,
                                }));
                            }
                        }
                        Ok(None) => floors = None,
                        Err(reason) => {
                            yield reply(refused(reason));
                            break;
                        }
                    }
                }
                Step::RetainedFloorAdvanced(Ok(mut next)) => {
                    directory::retained_floor_reply(&open.database.0, &next)?;
                    let seen = retained.as_ref().map_or(0, |floor| floor.collected_before);
                    collection_update = port.retained_floor_advanced(seen.max(next.collected_before));
                    if next.collected_before > seen {
                        if interests.has_witnesses() {
                            interests.require_witness_judgment();
                            owed = true;
                        }
                        retained = Some(next.clone());
                        let delivered = port.retained_floor_for(&mut next, &interests, None).await;
                        if !delivered.is_empty() {
                            yield reply(Reply::RetainedFloorAdvanced(proto::RetainedFloorAdvanced {
                                at: position, retained: Some(next), interests: delivered,
                            }));
                        }
                    }
                }
                Step::FloorRaised(Err(reason)) | Step::RetainedFloorAdvanced(Err(reason)) | Step::Advanced(Err(reason)) => {
                    yield reply(refused(reason));
                    break;
                }
                Step::Read => match port.page(read).await {
                    Ok(FeedPage::AuthorityLapsed(lapsed)) => {
                        owed = true;
                        for (handle, reason) in lapsed {
                            let refusal = proto::Refusal::for_verb(Verb::Changes, reason, true);
                            for id in interests.end_authority(handle) {
                                pending_invalidations.remove(&id);
                                yield reply(ended(id, refusal.clone()));
                            }
                            yield reply(Reply::AuthorityEnded(proto::AuthorityEnded { handle, refusal: Some(refusal) }));
                        }
                    }
                    // The page is not delivered: the lapsed interests end, and the page is read again without them.
                    Ok(FeedPage::Lapsed(lapsed)) => {
                        owed = true;
                        let mut live = 0;
                        for (id, refusal) in lapsed {
                            if interests.unregister(id) {
                                pending_invalidations.remove(&id);
                                live += 1;
                                yield reply(ended(id, refusal));
                            }
                        }
                        if live == 0 {
                            Err(internal_status("the change feed's port lapsed no live interest", RefusalEffect::NotApplied))?;
                        }
                    }
                    Ok(FeedPage::Waiting) => {
                        owed = false;
                        awaiting_certificate = false;
                    }
                    Ok(FeedPage::Read(RowChangeResponse::Page(mut page), advances)) => {
                        data::change_page(&page, &open, position, after_event.as_ref(), &interests)?;
                        awaiting_certificate = false;
                        let through = page.through.as_ref().map_or(position, |cut| cut.position);
                        let progressed = through > position || page.through_event != after_event;
                        owed = progressed && page.through_event.is_some();
                        if progressed || rtdb_adapter_api::evidence::certificate::idle_owner_page_time(&page) > owner_time {
                            owner_time = owner_time.max(page.owner_complete_through.as_ref().and_then(|owner| owner.time_micros));
                            if open.reuse_certificates {
                                reduce_feed_certificate(&mut page, &mut certificate_pages)?;
                            }
                            position = through;
                            after_event = page.through_event.clone();
                            yield reply(Reply::Page(page));
                            if open.through == Some(through) && after_event.is_none() {
                                break;
                            }
                        }
                        for (id, expiry) in advances.stable {
                            interests.witness_observed(id, expiry);
                        }
                        if let Some(observed) = advances.observed { witness_position = witness_position.max(observed); }
                        for invalidated in advances.invalidated {
                            fields::outcome_cut(invalidated.observed.as_ref(), &bound.0)?;
                            if !matches!(interests.target(invalidated.id), Some(Target::Witnessed(_))) {
                                Err(internal_status("a witness advance names no live witnessed interest", RefusalEffect::NotApplied))?;
                            }
                            interests.witness_invalidated(invalidated.id);
                            pending_invalidations.entry(invalidated.id).or_insert(invalidated);
                        }
                        let delivered = pending_invalidations.extract_if(.., |id, invalidated| {
                            let Some(Target::Witnessed(witness)) = interests.target(*id) else { return true; };
                            let observed = invalidated.observed.as_ref().expect("checked witness cut").position;
                            witness.interest.drained(position, after_event.is_some(), observed)
                        }).collect::<Vec<_>>();
                        owed |= progressed && !pending_invalidations.is_empty();
                        for (id, invalidated) in delivered {
                            if interests.unregister(id) {
                                yield reply(Reply::WitnessInvalidated(invalidated));
                            }
                        }
                    }
                    Ok(FeedPage::Read(RowChangeResponse::Restored { cap, at, cap_time_micros }, _)) => {
                        // A cursor in [cap, at) receives the marker.
                        if cap > position || position >= at {
                            Err(internal_status("invalid adapter changes restore position", RefusalEffect::NotApplied))?;
                        }
                        yield reply(Reply::Restored(proto::ChangesRestored { cap: Some(cap), at: Some(at), cap_time_micros }));
                        break;
                    }
                    Err(proto::refusal::Reason::CertificateRequired(required)) if open.through.is_some()
                        && required.cut.as_ref().is_some_and(|cut| open.through == Some(cut.position)) =>
                    {
                        awaiting_certificate = true;
                    }
                    Err(reason) => {
                        yield reply(refused(reason));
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
                    let (_, notice) = warning.take().expect("only a pinned feed has a warning deadline");
                    yield reply(Reply::CursorPinLapsing(notice));
                }
                Delivery::Feed(Some(answer)) => {
                    let answer = answer?;
                    if let Some((_, notice)) = &mut warning
                        && let Some(Reply::CursorAcknowledged(cursor)) = &answer.outcome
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

pub(crate) fn owner_row_interest(target: Option<&proto::interest::Target>) -> Outcome<()> {
    match target {
        Some(proto::interest::Target::Selection(_) | proto::interest::Target::LatestRows(_)) => Ok(()),
        _ => Err(proto::refusal::Reason::InvalidRequest(proto::Empty {})),
    }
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
    after: &proto::ChangeCursor,
    open: &DecodedChangesOpen,
    report: &ReadReport,
) -> Outcome<(Option<WallTime>, Option<proto::ReactionLaneCursor>)> {
    use prost::Message as _;
    let invalid = || proto::refusal::Reason::InvalidRequest(proto::Empty {});
    if open.owner_scope.is_some() {
        owner_row_interest(interest.target.as_ref())?;
    }
    let positioned = open.event_limits.is_some();
    if interests.target(interest.id).is_some() {
        return Err(invalid());
    }
    let bytes = registration.encoded_len();
    if matches!(&interest.target, Some(proto::interest::Target::Selection(_)))
        && bytes > rtdb_index::read_token::READ_ENVELOPE_BYTES
    {
        return Err(proto::refusal::Reason::LimitExceeded(proto::refusal::LimitExceeded {
            kind: proto::refusal::LimitKind::ReadRequestBytes.into(),
            limit: Some(rtdb_index::read_token::READ_ENVELOPE_BYTES as u64),
        }));
    }
    let handle = registration.authority_handle.ok_or_else(invalid)?;
    let admission = interests.admission(handle).ok_or_else(invalid)?;
    let mut charge = memory.try_reserve(4 * (INTEREST_OVERHEAD + bytes)).ok_or_else(change_feed_bytes_refusal)?;
    let reservation = Arc::get_mut(&mut charge).expect("the registration owns its new reservation");
    let target = match interest.target.as_ref().ok_or_else(invalid)? {
        proto::interest::Target::Selection(_) => {
            let selection = fields::interest(interest).and_then(typed_wire::change_selection).map_err(|error| {
                super::status::decode_status_refusal(&error).and_then(|refusal| refusal.reason).unwrap_or_else(invalid)
            })?;
            match selection {
                typed_wire::ChangeSelection::Rows(selection) => {
                    port.admit(admission, &selection).await?;
                    Target::Selection(selection)
                }
                typed_wire::ChangeSelection::Indexed(selection) => {
                    let basis = after.position.saturating_sub(u64::from(after.event.is_some()));
                    let witness = port.admit_indexed_selection(admission, selection, basis, positioned, reservation, report).await?;
                    Target::Witnessed(witness)
                }
            }
        }
        proto::interest::Target::LatestRows(selection) => {
            if !positioned { return Err(invalid()); }
            let table = typed_wire::table(selection.table.as_ref()).map_err(|_| invalid())?;
            let rows = PlaceFamilyRows::new(table, selection.family.to_vec()).ok_or_else(invalid)?;
            port.admit(admission, rows.selection()).await?;
            Target::LatestRows(rows)
        }
        proto::interest::Target::KeyedRows(selection) => {
            if !positioned { return Err(invalid()); }
            let rows = typed_wire::changes::keyed::keyed_rows(selection).map_err(|_| invalid())?;
            let at = Version(after.position);
            let after = match &after.event {
                Some(event) => WriterChangeCursor::event(at, event.event_key.as_ref().try_into().map_err(|_| invalid())?),
                None => WriterChangeCursor::commit(at),
            };
            let lane = port.admit_keyed(admission, &rows, after).await?;
            let window_bytes = lane.windows().count()
                .saturating_mul(std::mem::size_of::<(rtdb_value::cell::KeyHashRange, WriterChangeCursor)>());
            reservation.grow_to(reservation.bytes().saturating_add(window_bytes.saturating_mul(4)))
                .map_err(|_| change_feed_bytes_refusal())?;
            Target::Keyed(KeyedInterest { rows, lane })
        }
        proto::interest::Target::Witnessed(sealed) => {
            Target::Witnessed(port.admit_witness(admission, sealed, positioned, report).await?)
        }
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
    };
    let lapses_at = admission.lapses_at;
    let lane_cursor = match &target {
        Target::Keyed(keyed) if keyed.rows.binding.is_some() => Some(typed_wire::changes::keyed::lane_cursor_to_wire(&keyed.lane, interest.id)),
        _ => None,
    };
    interests.register_target(interest.id, target, handle, Some(charge)).map_err(|_| invalid())?;
    Ok((lapses_at, lane_cursor))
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
    let invalid = || proto::refusal::Reason::InvalidRequest(proto::Empty {});
    let previous = interests.admission(handle);
    if previous.is_some() != renew {
        return Err(invalid());
    }
    let credential = credential.ok_or_else(invalid)?;
    if credential.capability_chain.len() > rtdb_auth::MAX_CAPABILITY_CHAIN_HEADER_BYTES {
        return Err(proto::refusal::Reason::LimitExceeded(proto::refusal::LimitExceeded {
            kind: proto::refusal::LimitKind::CapabilityChainBytes.into(),
            limit: Some(rtdb_auth::MAX_CAPABILITY_CHAIN_HEADER_BYTES as u64),
        }));
    }
    let charge = memory.try_reserve(4 * (INTEREST_OVERHEAD + credential.encoded_len())).ok_or_else(change_feed_bytes_refusal)?;
    let admission = port.admit_authority(credential).await?;
    let lapses_at = admission.lapses_at.map(WallTime::as_micros);
    if let Some(previous) = previous {
        if !port.same_authority(&previous.authority, &admission.authority)
            || !interests.renew_authority(handle, admission, Some(charge))
        {
            return Err(proto::refusal::Reason::Forbidden(proto::Empty {}));
        }
    } else {
        assert!(interests.register_authority(handle, admission, Some(charge)));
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
    F: Future<Output = Outcome<(WriterEpoch, proto::Handoff)>>,
{
    use proto::handoff_reply::Outcome;
    let predecessor = request.predecessor;
    let after_handoff = request.database == bound;
    let handed_off = if after_handoff {
        hand_off(predecessor).await
    } else {
        Err(rebound(bound))
    };
    let post = |error| status_after_handoff(Verb::Handoff, error);
    let outcome = match handed_off {
        Ok((observed, handoff)) => {
            data::handoff_cut(handoff.cut.as_ref(), &bound.0).map_err(post)?;
            if predecessor.is_some_and(|epoch| epoch != observed)
                || observed.0.checked_add(1) != Some(handoff.epoch)
            {
                return Err(internal_status(
                    "adapter handoff did not claim the next epoch",
                    RefusalEffect::MayHaveApplied,
                ));
            }
            Outcome::HandedOff(handoff)
        }
        Err(reason) => Outcome::Refusal(proto::Refusal::for_verb(Verb::Handoff, reason, after_handoff)),
    };
    Ok(Answered {
        reply: proto::HandoffReply {
            database_id: to_wire(request.database),
            outcome: Some(outcome),
        },
        handed_off: after_handoff,
    })
}

/// Records a feed pin on the admitted log and returns its applied cut, which follows the cursor.
/// The pin expires once the folded keeper-witnessed lower bound reaches its deadline.
pub async fn pin_feed<F>(
    bound: DatabaseId,
    request: DecodedPinFeed,
    record: impl FnOnce(FeedPinRequest) -> F,
) -> Result<Answered<proto::PinFeedReply>, Status>
where
    F: Future<Output = Outcome<proto::Cut>>,
{
    use proto::pin_feed_reply::Outcome;
    let admitted = match request.order {
        PinFeedOrder::MissingExpiry => Err(proto::refusal::Reason::OutOfWindow(
            proto::refusal::OutOfWindow {
                latest_until_micros: None,
            },
        )),
        PinFeedOrder::Record(hold) if hold.database == bound => Ok(hold),
        PinFeedOrder::Record(_) | PinFeedOrder::UnboundDatabase => Err(rebound(bound)),
    };
    let mut after_handoff = false;
    let post = |error| status_after_handoff(Verb::PinFeed, error);
    let outcome = match admitted {
        Ok(hold) => {
            let after = hold.after;
            after_handoff = true;
            match record(hold).await {
                Ok(cut) => {
                    fields::outcome_cut(Some(&cut), &bound.0).map_err(post)?;
                    if cut.position <= after.0 {
                        return Err(internal_status(
                            "adapter feed pin did not follow its cursor",
                            RefusalEffect::MayHaveApplied,
                        ));
                    }
                    Outcome::Recorded(cut)
                }
                Err(reason) => Outcome::Refusal(proto::Refusal::for_verb(Verb::PinFeed, reason, true)),
            }
        }
        Err(reason) => Outcome::Refusal(proto::Refusal::for_verb(Verb::PinFeed, reason, false)),
    };
    Ok(Answered {
        reply: proto::PinFeedReply {
            database_id: request.reply_id,
            outcome: Some(outcome),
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
    F: Future<Output = Outcome<()>>,
{
    use proto::release_feed_pin_reply::Outcome;
    let after_handoff = request.database == Some(bound);
    let outcome = if after_handoff {
        release(request.pin_id).await
    } else {
        Err(rebound(bound))
    };
    let outcome = match outcome {
        Ok(()) => Outcome::Released(proto::Empty {}),
        Err(reason) => Outcome::Refusal(proto::Refusal::for_verb(Verb::ReleaseFeedPin, reason, after_handoff)),
    };
    Ok(Answered {
        reply: proto::ReleaseFeedPinReply { database_id: request.reply_id, outcome: Some(outcome) },
        handed_off: after_handoff,
    })
}

/// The status of an erase a typed submit recorded, which `status` reads: whether the erase the id names is purged, and
/// its purge receipt. A malformed id is refused InvalidRequest, and one naming a position not yet applied NoDecision.
pub async fn erase_status<F>(
    bound: DatabaseId,
    request: DecodedEraseStatus,
    status: impl FnOnce(DecodedEraseStatus) -> F,
) -> Result<proto::EraseStatusReply, Status>
where
    F: Future<Output = Outcome<EraseStatus>>,
{
    use proto::erase_status_reply::Outcome;
    let database_id = to_wire(request.database);
    let outcome = if request.database == bound {
        match status(request).await {
            Ok(EraseStatus::Pending { erased, target_micros, erase_by_micros, family_masked }) => {
                Outcome::Pending(proto::ErasePending { erased: Some(erased), erase_by_micros, target_micros, family_masked })
            }
            Ok(EraseStatus::Purged(receipt)) => Outcome::Purged(receipt),
            Ok(EraseStatus::Retired(receipt)) => Outcome::Retired(receipt),
            Err(reason) => Outcome::Refusal(proto::Refusal::for_verb(Verb::EraseStatus, reason, false)),
        }
    } else {
        Outcome::Refusal(proto::Refusal::for_verb(Verb::EraseStatus, rebound(bound), false))
    };
    Ok(proto::EraseStatusReply { database_id, outcome: Some(outcome) })
}

/// A raise of the bound database's history floor, which `raise` records and answers sealed: where it went, the floor in
/// force after it, and what clamped it. A refusal once admitted may have raised the floor.
pub async fn raise_floor<F>(
    bound: DatabaseId,
    request: DecodedRaiseFloor,
    raise: impl FnOnce(Version) -> F,
) -> Result<proto::RaiseFloorReply, Status>
where
    F: Future<Output = Outcome<proto::RaisedFloor>>,
{
    use proto::raise_floor_reply::Outcome;
    let database_id = to_wire(request.database);
    let outcome = if request.database == bound {
        match raise(request.floor).await {
            Ok(raised) => {
                data::raised_floor(request, &raised)?;
                Outcome::Raised(raised)
            }
            Err(reason) => Outcome::Refusal(proto::Refusal::for_verb(Verb::RaiseFloor, reason, true)),
        }
    } else {
        Outcome::Refusal(proto::Refusal::for_verb(Verb::RaiseFloor, rebound(bound), false))
    };
    Ok(proto::RaiseFloorReply { database_id, outcome: Some(outcome) })
}

pub async fn heads(backend: &BoundHeads, request: proto::HeadsRequest) -> Result<proto::HeadsReply, Status> {
    use proto::heads_reply::Outcome;
    let decoded = DecodedHeadsRequest::try_from(&request)?;
    let outcome = match backend.heads(decoded.queries).await {
        Ok(heads) => {
            directory::head_evidence(&request, &heads, backend.cut_verifier(), backend.frame_facts())?;
            Outcome::Read(proto::HeadsRead { heads })
        }
        Err(reason) => Outcome::Refusal(proto::Refusal::for_verb(Verb::Heads, reason, true)),
    };
    Ok(proto::HeadsReply { outcome: Some(outcome) })
}

pub async fn restorable_floors(
    backend: &BoundHeads, request: proto::RestorableFloorsRequest,
) -> Result<proto::RestorableFloorsReply, Status> {
    use proto::restorable_floors_reply::Outcome;
    let DecodedFloorRequest(database) = DecodedFloorRequest::try_from(request)?;
    let database_id = Bytes::copy_from_slice(&database.0);
    let outcome = match backend.restorable_floors(database).await {
        Ok(floors) => {
            directory::restorable_floors_reply(&database_id, &floors)?;
            Outcome::Floors(floors)
        }
        Err(reason) => Outcome::Refusal(proto::Refusal::for_verb(Verb::RestorableFloors, reason, true)),
    };
    Ok(proto::RestorableFloorsReply { database_id, outcome: Some(outcome) })
}

pub async fn retained_floor(
    backend: &BoundHeads, request: proto::RetainedFloorRequest,
) -> Result<proto::RetainedFloorReply, Status> {
    use proto::retained_floor_reply::Outcome;
    let DecodedFloorRequest(database) = DecodedFloorRequest::try_from(request)?;
    let database_id = Bytes::copy_from_slice(&database.0);
    let outcome = match backend.retained_floor(database).await {
        Ok(retained) => {
            directory::retained_floor_reply(&database_id, &retained)?;
            Outcome::Retained(retained)
        }
        Err(reason) => Outcome::Refusal(proto::Refusal::for_verb(Verb::RetainedFloor, reason, true)),
    };
    Ok(proto::RetainedFloorReply { database_id, outcome: Some(outcome) })
}

pub async fn retained_footprint(
    backend: &BoundHeads, request: proto::RetainedFootprintRequest,
) -> Result<proto::RetainedFootprintReply, Status> {
    use proto::retained_footprint_reply::Outcome;
    let DecodedFootprintRequest(queries) = DecodedFootprintRequest::try_from(&request)?;
    let outcome = match backend.retained_footprint(queries).await {
        Ok(databases) => {
            directory::footprint_reply(&request, &databases)?;
            Outcome::Read(proto::RetainedFootprints { databases })
        }
        Err(reason) => Outcome::Refusal(proto::Refusal::for_verb(Verb::RetainedFootprint, reason, true)),
    };
    Ok(proto::RetainedFootprintReply { outcome: Some(outcome) })
}

pub async fn logical_census(
    backend: &BoundHeads, request: proto::LogicalCensusRequest,
) -> Result<proto::LogicalCensusReply, Status> {
    use proto::logical_census_reply::Outcome;
    let DecodedCensusRequest(queries) = DecodedCensusRequest::try_from(&request)?;
    let outcome = match backend.logical_census(queries).await {
        Ok(databases) => {
            directory::logical_census_batch_reply(&request, &databases)?;
            Outcome::Read(proto::LogicalCensuses { databases })
        }
        Err(reason) => Outcome::Refusal(proto::Refusal::for_verb(Verb::LogicalCensus, reason, true)),
    };
    Ok(proto::LogicalCensusReply { outcome: Some(outcome) })
}

pub async fn serving_scope(
    backend: &BoundHeads,
    request: proto::ServingScopeRequest,
) -> Result<proto::ServingScopeReply, Status> {
    use proto::serving_scope_reply::Outcome;
    let DecodedDirectoryDatabase(database) = DecodedDirectoryDatabase::try_from(request)?;
    let database_id = Bytes::copy_from_slice(&database.0);
    let outcome = match backend.serving_scope(database).await {
        Ok(scope) => {
            fields::serving_scope_reply(Some(&scope), &database_id)?;
            Outcome::Scope(scope)
        }
        Err(reason) => Outcome::Refusal(proto::Refusal::for_verb(Verb::ServingScope, reason, true)),
    };
    Ok(proto::ServingScopeReply { database_id, outcome: Some(outcome) })
}

/// Where one database lives: its pool and RTDB's route generation (round 28 G3).
pub async fn database_route(
    backend: &BoundHeads,
    request: proto::RouteRequest,
) -> Result<proto::RouteReply, Status> {
    use proto::route_reply::Outcome;
    let DecodedDirectoryDatabase(database) = DecodedDirectoryDatabase::try_from(request)?;
    let database_id = Bytes::copy_from_slice(&database.0);
    let outcome = match backend.database_route(database).await {
        Ok(route) => Outcome::Route(route),
        Err(reason) => Outcome::Refusal(proto::Refusal::for_verb(Verb::Route, reason, true)),
    };
    Ok(proto::RouteReply { database_id, outcome: Some(outcome) })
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

fn reduce_feed_certificate(
    page: &mut proto::RowChangePage, pages: &mut rtdb_adapter_api::evidence::certificate::PageCertificates,
) -> Result<(), Status> {
    if page.placement_boundary {
        pages.at_boundary();
        return Ok(());
    }
    // A continuation inside this commit needs a full owner proof.
    if page.owner_complete_through.as_ref().is_some_and(|owner| owner.version == page.after) {
        pages.at_boundary();
        return Ok(());
    }
    let evidence = match &mut page.certificate {
        Some(certificate) => Some(certificate),
        None => page.owner_complete_through.as_mut().and_then(|owner| owner.certificate.as_mut()),
    };
    if let Some(certificate) = evidence {
        pages.reduce_feed(certificate, page.after).map_err(|error| {
            tracing::debug!(%error, "could not reduce a delivered change certificate");
            internal_status("invalid delivered change certificate", RefusalEffect::NotApplied)
        })?;
    } else {
        pages.at_boundary();
    }
    Ok(())
}

/// One pool's route changes after an exclusive pool-local cursor (`rtdb.cell.v1` `RouteChanges`, wave 46 R14).
pub async fn route_changes(
    backend: &BoundHeads, request: proto::RouteChangesRequest,
) -> Result<proto::RouteChangesReply, Status> {
    use proto::route_changes_reply::Outcome;
    let decoded = DecodedRouteChanges::try_from(request)?;
    let outcome = match backend.route_changes(decoded).await {
        Ok(outcome) => outcome,
        Err(reason) => Outcome::Refusal(proto::Refusal::for_verb(Verb::RouteChanges, reason, true)),
    };
    Ok(proto::RouteChangesReply { outcome: Some(outcome) })
}

/// One page of routes in the selected pool (`rtdb.cell.v1` `RouteSnapshot`, wave 46 R14).
pub async fn route_snapshot(
    backend: &BoundHeads, request: proto::RouteSnapshotRequest,
) -> Result<proto::RouteSnapshotReply, Status> {
    use proto::route_snapshot_reply::Outcome;
    let decoded = DecodedRouteSnapshot::try_from(request)?;
    let outcome = match backend.route_snapshot(decoded).await {
        Ok(page) => Outcome::Page(page),
        Err(reason) => Outcome::Refusal(proto::Refusal::for_verb(Verb::RouteSnapshot, reason, true)),
    };
    Ok(proto::RouteSnapshotReply { outcome: Some(outcome) })
}

pub async fn confirm_scopes(
    backend: &BoundHeads, request: proto::ConfirmScopesRequest,
) -> Result<proto::ConfirmScopesReply, Status> {
    use proto::serving_scope_reply::Outcome;

    let DecodedConfirmScopes(databases) = DecodedConfirmScopes::try_from(request)?;
    let scopes = futures::stream::iter(databases)
        .map(|database| async move {
            let database_id = Bytes::copy_from_slice(&database.0);
            let outcome = match backend.serving_scope(database).await {
                Ok(scope) => {
                    fields::serving_scope_reply(Some(&scope), &database_id)?;
                    Outcome::Scope(scope)
                }
                Err(reason) => Outcome::Refusal(proto::Refusal::for_verb(Verb::ConfirmScopes, reason, true)),
            };
            Ok(proto::ServingScopeReply { database_id, outcome: Some(outcome) })
        })
        .buffered(32)
        .collect::<Vec<Result<_, Status>>>()
        .await
        .into_iter().collect::<Result<_, _>>()?;
    Ok(proto::ConfirmScopesReply { scopes })
}

pub async fn seals_after(
    backend: &BoundHeads, request: proto::SealsAfterRequest,
) -> Result<proto::SealsAfterReply, Status> {
    use proto::seals_after_reply::Outcome;
    let decoded = DecodedSealsAfter::try_from(request)?;
    let outcome = match backend.seals_after(decoded).await {
        Ok(page) => Outcome::Page(page),
        Err(reason) => Outcome::Refusal(proto::Refusal::for_verb(Verb::SealsAfter, reason, true)),
    };
    Ok(proto::SealsAfterReply { outcome: Some(outcome) })
}

pub async fn restore_chain(
    backend: &BoundHeads, request: proto::RestoreChainRequest,
) -> Result<proto::RestoreChainReply, Status> {
    use proto::restore_chain_reply::Outcome;
    let decoded = DecodedRestoreChain::try_from(request)?;
    let outcome = match backend.restore_chain(decoded).await {
        Ok(page) => {
            directory::restore_chain_reply(decoded, &page, backend.cut_verifier(), backend.frame_facts())?;
            Outcome::Page(page)
        }
        Err(reason) => Outcome::Refusal(proto::Refusal::for_verb(Verb::RestoreChain, reason, true)),
    };
    Ok(proto::RestoreChainReply { outcome: Some(outcome) })
}

pub async fn pending_row_dues(
    backend: &BoundHeads, request: proto::PendingRowDuesRequest,
) -> Result<proto::PendingRowDuesReply, Status> {
    let decoded = DecodedPendingRowDues::try_from(request)?;
    let database_id = Bytes::copy_from_slice(&decoded.database.0);
    Ok(pending_row_dues_reply(database_id, backend.pending_row_dues(decoded).await))
}

/// A pending row-dues answer as its reply: a page, the marker of the restore a continuation predated, or a refusal.
fn pending_row_dues_reply(database_id: Bytes, answer: Outcome<PendingRowDuesResponse>) -> proto::PendingRowDuesReply {
    use proto::pending_row_dues_reply::Outcome;
    let outcome = match answer {
        Ok(PendingRowDuesResponse::Page(page)) => Outcome::Page(page),
        Ok(PendingRowDuesResponse::Restored { cap, at, cap_time_micros }) => {
            Outcome::Restored(proto::ChangesRestored { cap: Some(cap.0), at: Some(at.0), cap_time_micros })
        }
        Err(reason) => Outcome::Refusal(proto::Refusal::for_verb(Verb::PendingRowDues, reason, true)),
    };
    proto::PendingRowDuesReply { database_id, outcome: Some(outcome) }
}

pub async fn sealed_changes(
    backend: &BoundHeads, request: proto::SealedChangesRequest,
) -> Result<proto::SealedChangesReply, Status> {
    let decoded = DecodedSealedChanges::try_from(request)?;
    let range = decoded.range;
    let answer = backend.sealed_changes(decoded).await;
    sealed_changes_reply(range, answer)
}

/// A sealed-changes answer as its reply, checked against the request: a page under an Exact seal of its cut, the marker
/// of the restore the cursor sits in, or a refusal.
pub(crate) fn sealed_changes_reply(
    request: SealedChangeRange, answer: Outcome<(super::SealedChangeResponse, InterestIndex)>,
) -> Result<proto::SealedChangesReply, Status> {
    use super::SealedChangeResponse;
    use proto::sealed_changes_reply::Outcome;
    let database_id = to_wire(request.database);
    let outcome = match answer {
        Ok((SealedChangeResponse::Rows(RowChangeResponse::Page(page)), interests)) => {
            if request.indexed {
                return Err(internal_status("missing indexed registry frontier", RefusalEffect::NotApplied));
            }
            directory::sealed_change_page(&page, request, &interests)?;
            Outcome::Page(page)
        }
        Ok((SealedChangeResponse::Indexed(page), interests)) => {
            directory::indexed_sealed_change_page(&page, request, &interests)?;
            Outcome::IndexedPage(page)
        }
        Ok((SealedChangeResponse::RegistryChanged(terminal), interests)) => {
            directory::sealed_registry_changed(&terminal, request, &interests)?;
            Outcome::RegistryChanged(terminal)
        }
        Ok((SealedChangeResponse::Rows(RowChangeResponse::Restored { cap, at, cap_time_micros }), _)) => {
            if cap > request.after || request.after >= at {
                return Err(internal_status("invalid adapter changes restore position", RefusalEffect::NotApplied));
            }
            Outcome::Restored(proto::ChangesRestored { cap: Some(cap), at: Some(at), cap_time_micros })
        }
        Err(reason) => Outcome::Refusal(proto::Refusal::for_verb(Verb::SealedChanges, reason, true)),
    };
    Ok(proto::SealedChangesReply { database_id, outcome: Some(outcome) })
}

pub async fn sealed_read(
    backend: &BoundHeads, request: proto::SealedReadRequest, report: &rtdb_typed::read::ReadReport,
) -> Result<proto::SealedReadReply, Status> {
    use proto::sealed_read_reply::Outcome;
    let (database, result, work) = match DecodedSealedRead::try_from(request) {
        Ok(mut decoded) => {
            decoded.work = report.clone();
            let (database, at, queries, work) = (decoded.database, decoded.at, decoded.queries.len(), decoded.work.clone());
            let result = backend.sealed_read(decoded).await;
            if let Ok(page) = &result {
                directory::sealed_read_page(page, &database.0, at, queries, work.enabled())?;
            }
            (database, result, work)
        }
        Err(SealedReadDecodeError::Malformed(status)) => return Err(status),
        Err(SealedReadDecodeError::InvalidPredicate(database)) => (
            database, Err(proto::refusal::Reason::InvalidPredicate(proto::Empty {})), Default::default(),
        ),
    };
    let outcome = match result {
        Ok(page) => Outcome::Page(page),
        Err(reason) => Outcome::Refusal(read_refusal_with_work(Verb::SealedRead, reason, &work, backend.cut_verifier())),
    };
    Ok(proto::SealedReadReply { database_id: Bytes::copy_from_slice(&database.0), outcome: Some(outcome) })
}

fn read_refusal_with_work(
    verb: Verb, reason: proto::refusal::Reason, work: &rtdb_typed::read::ReadReport,
    verifier: Option<&'static dyn rtdb_adapter_api::evidence::certificate::CutVerifier>,
) -> proto::Refusal {
    let mut refusal = proto::Refusal::for_verb(verb, reason, true);
    refusal.work = work.refused().iter().map(super::pages::query_work).collect();
    if let Err(error) = attach_read_evidence(&mut refusal, work.evidence(), verifier) {
        return proto::Refusal::for_verb(verb, super::status::reason_for_anomaly(&error), true);
    }
    refusal
}

pub async fn fork_filter_opening(
    backend: &BoundHeads, request: proto::ForkFilterOpeningRequest,
) -> Result<proto::ForkFilterOpeningReply, Status> {
    use proto::fork_filter_opening_reply::Outcome;
    let request = DecodedForkFilterOpeningRequest::try_from(request)?;
    let outcome = match backend.fork_filter_opening(request.child_database_id).await {
        Ok(opening) => Outcome::Opening(opening),
        Err(reason) => Outcome::Refusal(proto::Refusal::for_verb(Verb::ForkFilterOpening, reason, true)),
    };
    Ok(proto::ForkFilterOpeningReply { outcome: Some(outcome) })
}

pub async fn feed_position(
    backend: &BoundHeads, request: proto::FeedPositionRequest,
) -> Result<proto::FeedPositionReply, Status> {
    use proto::feed_position_reply::Outcome;
    let decoded = DecodedFeedPosition::try_from(request)?;
    let outcome = match backend.feed_position(decoded).await {
        Ok(position) => Outcome::Position(position),
        Err(reason) => Outcome::Refusal(proto::Refusal::for_verb(Verb::FeedPosition, reason, true)),
    };
    Ok(proto::FeedPositionReply { outcome: Some(outcome) })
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

/// The adapter's limits and advertised contracts.
pub fn capabilities() -> proto::Capabilities {
    proto::Capabilities {
        append_envelope: Some(APPEND_ENVELOPE),
        max_row_deadlines: rtdb_history::row_deadline::MAX_ROW_DEADLINES as u32,
        revision: option_env!("RTDB_REVISION").unwrap_or_default().into(),
        features: data_features().to_vec(),
        home_unit_prefix: advertises_home_unit_prefix().then_some(rtdb_value::unit_digest::HOME_UNIT_PREFIX),
    }
}

pub async fn pool_watch(
    backend: &BoundHeads,
    request: proto::PoolWatchRequest,
) -> Result<proto::PoolWatchReply, Status> {
    let decoded = DecodedPoolWatch::try_from(request)?;
    Ok(pool_watch_reply(backend.pool_watch(decoded).await))
}

pub async fn pool_head_replay(
    backend: &BoundHeads, request: proto::PoolHeadReplayRequest,
) -> Result<proto::PoolHeadReplayReply, Status> {
    use proto::pool_head_replay_reply::Outcome;
    let decoded = DecodedPoolHeadReplay::try_from(request)?;
    let outcome = match backend.pool_head_replay(decoded).await {
        Ok(page) => Outcome::Page(page),
        Err(reason) => Outcome::Refusal(proto::Refusal::for_verb(Verb::PoolHeadReplay, reason, true)),
    };
    Ok(proto::PoolHeadReplayReply { outcome: Some(outcome) })
}

/// One page of the pool's armed row deadlines (`rtdb.cell.v1` `ArmedDeadlines`).
pub async fn armed_deadlines(
    backend: &BoundHeads, request: proto::ArmedDeadlinesRequest,
) -> Result<proto::ArmedDeadlinesReply, Status> {
    use proto::armed_deadlines_reply::Outcome;
    let decoded = DecodedArmedDeadlines::try_from(request)?;
    let outcome = match backend.armed_deadlines(decoded).await {
        Ok(page) => Outcome::Page(page),
        Err(reason) => Outcome::Refusal(proto::Refusal::for_verb(Verb::ArmedDeadlines, reason, true)),
    };
    Ok(proto::ArmedDeadlinesReply { outcome: Some(outcome) })
}

/// One page of the pool's fired, unclaimed row deadlines (`rtdb.cell.v1` `FiredDeadlines`).
pub async fn fired_deadlines(
    backend: &BoundHeads, request: proto::FiredDeadlinesRequest,
) -> Result<proto::FiredDeadlinesReply, Status> {
    use proto::fired_deadlines_reply::Outcome;
    let decoded = DecodedFiredDeadlines::try_from(request)?;
    let outcome = match backend.fired_deadlines(decoded).await {
        Ok(page) => Outcome::Page(page),
        Err(reason) => Outcome::Refusal(proto::Refusal::for_verb(Verb::FiredDeadlines, reason, true)),
    };
    Ok(proto::FiredDeadlinesReply { outcome: Some(outcome) })
}

pub(crate) fn pool_watch_reply(result: Outcome<proto::PoolWatchPage>) -> proto::PoolWatchReply {
    use proto::pool_watch_reply::Outcome;
    let outcome = match result {
        Ok(page) => Outcome::Page(page),
        Err(reason) => Outcome::Refusal(proto::Refusal::for_verb(Verb::PoolWatch, reason, true)),
    };
    proto::PoolWatchReply { outcome: Some(outcome) }
}

fn post_effect(verb: Verb) -> RefusalEffect {
    if verb.is_mutating() { RefusalEffect::MayHaveApplied } else { RefusalEffect::NotApplied }
}

pub async fn create(backend: &BoundLifecycle, request: proto::CreateRequest) -> Result<proto::CreateReply, Status> {
    use proto::create_reply::Outcome;
    let verb = Verb::Create;
    let post = |error| status_after_handoff(verb, error);
    let (database, result) = match DecodedCreate::try_from(request) {
        Ok(decoded) => {
            let database = decoded.placement.database.0;
            let feed_key = rtdb_log::feed_key::at_birth(&decoded.placement.feed_key, database);
            let result = backend.create(decoded).await;
            if let Ok(created) = &result {
                lifecycle::created(created, database.as_bytes(), &feed_key).map_err(post)?;
            }
            (database, result)
        }
        Err(LifecycleDecodeError::Malformed(status)) => return Err(status),
        Err(LifecycleDecodeError::Invalid { database, error }) => (database.0, Err(backend.refuse_decoding(LifecycleVerb::Create, &error))),
    };
    let outcome = match result {
        Ok(created) => Outcome::Created(created),
        Err(reason) => Outcome::Refusal(proto::Refusal::for_verb(verb, reason, true)),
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
                return Err(internal_status("adapter drop ended another database", post_effect(verb)));
            }
            Outcome::Dropped(dropped)
        }
        Err(reason) => Outcome::Refusal(proto::Refusal::for_verb(verb, reason, true)),
    };
    Ok(proto::DropReply { database_id: database, outcome: Some(outcome) })
}

pub async fn fork(backend: &BoundLifecycle, request: proto::ForkRequest) -> Result<proto::ForkReply, Status> {
    use proto::fork_reply::Outcome;
    let verb = Verb::Fork;
    let post = |error| status_after_handoff(verb, error);
    let decoded = DecodedFork::decode(&request, backend.cut_verifier())?;
    let (child, parent, cut, filtered) = (decoded.child, decoded.parent, decoded.cut, decoded.filter.is_some());
    let certified_incarnation = match &decoded.evidence {
        rtdb_cell::lifecycle::acts::ForkParentEvidence::LogSeal(_) => None,
        rtdb_cell::lifecycle::acts::ForkParentEvidence::Certified(cut) => Some(
            rtdb_adapter_api::evidence::certificate::certified_incarnation(cut.certificate(), backend.cut_verifier())
                .map_err(|_| invalid_request_status("adapter fork requires a full certificate for the requested parent version"))?,
        ),
    };
    let outcome = match backend.fork(decoded).await {
        Ok(forked) => {
            lifecycle::forked(&forked, child, parent, cut, filtered, certified_incarnation, backend.cut_verifier()).map_err(post)?;
            Outcome::Forked(proto::Forked {
                database_id: request.child_database_id.clone(),
                at: request.parent_cut,
                sealed: request.parent_seal,
                scope: Some(forked.scope),
                birth: Some(forked.birth),
            })
        }
        Err(reason) => Outcome::Refusal(proto::Refusal::for_verb(verb, reason, true)),
    };
    Ok(proto::ForkReply { database_id: request.child_database_id, outcome: Some(outcome) })
}

pub async fn discard_fork(backend: &BoundLifecycle, request: proto::ForkRequest) -> Result<proto::ForkDiscardReply, Status> {
    use proto::fork_discard_reply::Outcome;
    let verb = Verb::DiscardFork;
    let decoded = DecodedFork::decode(&request, backend.cut_verifier())?;
    if decoded.mode != Some(proto::LifecycleMode::Order) {
        return Err(invalid_request_status("DiscardFork takes the original fork order"));
    }
    let child = request.child_database_id;
    let outcome = match backend.discard_fork(decoded).await {
        Ok(discarded) if discarded.database_id == child => Outcome::Discarded(discarded),
        Ok(_) => return Err(internal_status("adapter discarded another child", post_effect(verb))),
        Err(reason) => Outcome::Refusal(proto::Refusal::for_verb(verb, reason, true)),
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
                lifecycle::attached(attached, child.as_bytes(), backend.cut_verifier()).map_err(post)?;
            }
            (child, result)
        }
        Err(LifecycleDecodeError::Malformed(status)) => return Err(status),
        Err(LifecycleDecodeError::Invalid { database, error }) => (database.0, Err(backend.refuse_decoding(LifecycleVerb::Attach, &error))),
    };
    let outcome = match result {
        Ok(attached) => Outcome::Attached(attached),
        Err(reason) => Outcome::Refusal(proto::Refusal::for_verb(verb, reason, true)),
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
                lifecycle::restore_done(done, scope, target, keeps, backend.cut_verifier(), backend.frame_facts()).map_err(post)?;
            }
            (scope.database_id.0, result)
        }
        Err(LifecycleDecodeError::Malformed(status)) => return Err(status),
        Err(LifecycleDecodeError::Invalid { database, error }) => (database.0, Err(backend.refuse_decoding(LifecycleVerb::Restore, &error))),
    };
    let outcome = match result {
        Ok(done) => Outcome::Restored(done),
        Err(reason) => Outcome::Refusal(proto::Refusal::for_verb(verb, reason, true)),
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
            lifecycle::terminal_sealed(&sealed, &request).map_err(post)?;
            Outcome::Sealed(sealed)
        }
        Err(reason) => Outcome::Refusal(proto::Refusal::for_verb(verb, reason, true)),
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
            lifecycle::suspension_receipt(&receipt, request.scope.as_ref(), Some(request.retry_key.as_ref())).map_err(post)?;
            Answer::Suspended(receipt)
        }
        Err(reason) => Answer::Refusal(proto::Refusal::for_verb(verb, reason, true)),
    };
    Ok(proto::SuspendReply { database_id, result: Some(result) })
}

pub async fn read_suspension(
    backend: &BoundLifecycle, request: proto::ReadSuspensionRequest,
) -> Result<proto::ReadSuspensionReply, Status> {
    use proto::read_suspension_reply::State;
    let verb = Verb::ReadSuspension;
    let decoded = DecodedReadSuspension::try_from(&request)?;
    let database_id = Bytes::copy_from_slice(decoded.0.database_id.0.as_bytes());
    let state = match backend.read_suspension(decoded).await {
        Ok(SuspensionRead::Suspended(receipt)) => {
            lifecycle::suspension_receipt(&receipt, request.scope.as_ref(), None)?;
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

pub async fn resume(backend: &BoundLifecycle, request: proto::ResumeRequest) -> Result<proto::ResumeReply, Status> {
    use proto::resume_reply::Result as Answer;
    let verb = Verb::Resume;
    let post = |error| status_after_handoff(verb, error);
    let decoded = DecodedResume::try_from(&request)?;
    let database_id = Bytes::copy_from_slice(decoded.scope.database_id.0.as_bytes());
    let result = match backend.resume(decoded).await {
        Ok(receipt) => {
            lifecycle::resumption_receipt(&receipt, &request).map_err(post)?;
            Answer::Resumed(receipt)
        }
        Err(reason) => Answer::Refusal(proto::Refusal::for_verb(verb, reason, true)),
    };
    Ok(proto::ResumeReply { database_id, result: Some(result) })
}

const WATCH_SESSION_BYTES: usize = 64 * 1024 * 1024;
const WATCH_FRAME_BYTES: usize = 80 * 1024;

/// The largest encoded watch-session command a session admits.
pub const MAX_WATCH_COMMAND_BYTES: usize = WATCH_SESSION_BYTES / 4;

/// The largest database resume cursor that fits a Subscribe command at its full credentials and cut size.
pub(crate) fn watch_resume_bytes() -> usize {
    use prost::{Message as _, encoding::{key_len, uint64}, length_delimiter_len};

    static MAX: std::sync::LazyLock<usize> = std::sync::LazyLock::new(|| {
        let database_id = Bytes::from_static(&[0; 16]);
        let subscribe = proto::SubscribeRequest {
            from: Some(proto::Cut { database_id: database_id.clone(), position: u64::MAX, time_micros: Some(i64::MIN) }),
            database_id,
            capability_chain: Bytes::from_static(&[0; rtdb_auth::MAX_CAPABILITY_CHAIN_HEADER_BYTES]),
            resume_cursor: Bytes::new(),
        };
        // The command wraps Subscribe at field 2 and the resume bytes are Subscribe field 3.
        let delimiter = length_delimiter_len(WATCH_FRAME_BYTES);
        WATCH_FRAME_BYTES - (uint64::encoded_len(1, &u64::MAX) + key_len(2) + delimiter
            + subscribe.encoded_len() + key_len(3) + delimiter)
    });
    *MAX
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

impl WatchSubscription {
    fn replies(self) -> BoxStream<'static, Result<WatchReply, Status>> {
        match self {
            Self::Database { database_id, events } => events.map(move |event| match event {
                Ok(event) if event.database_id == database_id && event.event.is_some() => Ok(WatchReply::Event(event)),
                Ok(_) => Err(internal_status("The subscription returned an invalid event", RefusalEffect::NotApplied)),
                Err(reason) => Ok(WatchReply::Refusal(proto::Refusal::for_verb(Verb::WatchSession, reason, true))),
            }).boxed(),
            Self::PoolFeed(events) => events.map(|page| Ok(WatchReply::PoolFeed(pool_watch_reply(page)))).boxed(),
        }
    }
}

struct WatchRegistration {
    id: u64,
    events: futures::future::Abortable<BoxStream<'static, Result<WatchReply, Status>>>,
    _memory: Arc<rtdb_budget::memory::MemoryReservation>,
}

impl WatchRegistration {
    async fn next(mut self) -> (Self, Option<Result<WatchReply, Status>>) {
        let event = self.events.next().await;
        (self, event)
    }
}

pub fn watch_memory(node: &Arc<rtdb_budget::memory::MemoryBudget>) -> Arc<rtdb_budget::memory::MemoryBudget> {
    node.scope_with_limit(WATCH_SESSION_BYTES)
}

pub fn watch_bytes_refusal() -> proto::refusal::Reason {
    proto::refusal::Reason::Overloaded(proto::refusal::Overloaded {
        dimension: proto::refusal::OverloadDimension::WatchSessionBytes as i32,
    })
}

/// The refusal a watch-session command whose encoding exceeds [`MAX_WATCH_COMMAND_BYTES`] meets before it is decoded.
pub fn watch_command_too_large() -> Status {
    limit_exceeded_status(
        proto::refusal::LimitKind::WatchFrameBytes,
        Some(MAX_WATCH_COMMAND_BYTES as u64),
        "Watch-session command exceeds its byte limit",
    )
}

/// One watch session: decoded commands, each with its encoded size, in; replies keyed by subscription id out.
/// Subscription ids rise strictly; an unsubscribe names a live or ended id. The session's subscriptions share
/// `memory`, which bounds the session.
pub(crate) fn watch_session<F, Admit>(
    commands: impl Stream<Item = Result<(proto::WatchSessionRequest, usize), Status>> + Send + 'static,
    memory: Arc<rtdb_budget::memory::MemoryBudget>,
    mut subscribe: Admit,
) -> BoxStream<'static, Result<proto::WatchSessionReply, Status>>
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
                proto::Refusal::new(watch_bytes_refusal(), RefusalEffect::NotApplied),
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
                command = commands.next() => WatchStep::Command(command),
                next = events.next(), if !events.is_empty() => WatchStep::Event(next),
            };
            let (id, reply) = match step {
                WatchStep::Command(command) => {
                    let Some((request, frame_bytes)) = command.transpose()? else { break };
                    if frame_bytes > MAX_WATCH_COMMAND_BYTES {
                        Err(watch_command_too_large())?;
                    }
                    let id = request.subscription_id;
                    if !matches!(request.command, Some(Command::PoolFeed(_))) && frame_bytes > WATCH_FRAME_BYTES {
                        Err(limit_exceeded_status(
                            proto::refusal::LimitKind::WatchFrameBytes,
                            Some(WATCH_FRAME_BYTES as u64),
                            "Watch-session command exceeds its byte limit",
                        ))?;
                    }
                    let request = match request.command {
                        Some(Command::Subscribe(request)) if id > high => {
                            if request.database_id.len() != 16
                                || request.from.as_ref().is_none_or(|cut| cut.database_id != request.database_id)
                                || request.resume_cursor.len() > watch_resume_bytes()
                            {
                                Err(invalid_request_status("Subscribe requires a starting cut for its database and a bounded cursor"))?;
                            }
                            Some(WatchRequest::Database(request))
                        }
                        Some(Command::PoolFeed(request)) if id > high => {
                            let selection = request.selection
                                .filter(|selection| selection.position.is_some())
                                .ok_or_else(|| invalid_request_status("Pool feed requires a selection with a starting position"))?;
                            if selection.writer_epoch.is_some() {
                                Err(invalid_request_status("A watch session binds no writer epoch"))?;
                            }
                            let selection = DecodedPoolWatch::try_from(selection)?;
                            Some(WatchRequest::PoolFeed { selection, capability_chain: request.capability_chain })
                        }
                        Some(Command::Unsubscribe(_)) if id != 0 && id <= high => {
                            if let Some(abort) = subscriptions.remove(&id) { abort.abort(); }
                            None
                        }
                        _ => Err(invalid_request_status("Invalid watch-session subscription ID or command"))?,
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
                                    WatchReply::Subscribed(proto::Empty {})
                                }
                                Err(reason) => WatchReply::Refusal(proto::Refusal::for_verb(Verb::WatchSession, reason, true)),
                            },
                            None => WatchReply::Refusal(proto::Refusal::for_verb(Verb::WatchSession, watch_bytes_refusal(), false)),
                        }
                    } else {
                        WatchReply::Unsubscribed(proto::Empty {})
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
                            if matches!(reply, WatchReply::Refusal(_) | WatchReply::PoolFeed(proto::PoolWatchReply {
                                outcome: Some(proto::pool_watch_reply::Outcome::Refusal(_)),
                            })) {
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
            yield proto::WatchSessionReply { subscription_id: id, outcome: Some(reply) };
        }
    }.boxed()
}

pub fn watch_subscription_refusal(error: &rtdb_value::error::Anomaly) -> proto::refusal::Reason {
    use proto::{Empty, refusal::Reason};
    use rtdb_value::error::{AnomalyCategory, FaultKind, Kind};
    match error.category() {
        _ if error.is(&Kind::Fault(FaultKind::Internal)) => Reason::Internal(Empty {}),
        AnomalyCategory::Forbidden => Reason::Forbidden(Empty {}),
        AnomalyCategory::Incorrect => Reason::InvalidRequest(Empty {}),
        _ => super::anomaly_refusal(error).unwrap_or(Reason::Unavailable(Empty {})),
    }
}

pub(crate) mod data;
pub(crate) mod directory;
pub(crate) mod fields;
pub(crate) mod lifecycle;

#[cfg(test)]
mod tests;
