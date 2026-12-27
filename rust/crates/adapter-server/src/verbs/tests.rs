use proto::handoff_request::Predecessor;
use rtdb_adapter_api::typed::append::{self, AppendEnvelopeError, AppendMode};
use crate::protocol::interests::SealedInterests;
use rtdb_value::scope::ScopeFilter;
use std::sync::{
    Mutex,
    atomic::{AtomicU64, Ordering},
};

use async_stream::try_stream;
use futures::{poll, stream};
use prost::Message;
use rtdb_typed::submit as tx;
use rtdb_value::coord::LogId;
use rtdb_value::coord::WriterEpoch;
use tokio::sync::Semaphore;

use super::*;
use crate::verbs;
use crate::protocol::{
    change_feed::{self, CHANGE_FEED_BYTES}, interests::WatchedWitness,
    decode::data::DecodedCensusRequest,
    watch::{watch_memory, watch_subscription_refusal},
};

const DATABASE: [u8; 16] = [17; 16];
const BOUND: DatabaseId = DatabaseId(DATABASE);

/// The dependency of a page at `position` whose server observed no custody version.
fn no_custody(position: u64) -> Option<proto::EdepEvidence> {
    use rtdb_adapter_api::evidence::edep;
    edep::encode(None, edep::Opening::SingleLog, position).unwrap()
}

fn ungrouped_register() -> (u32, Bytes) {
    let register = rtdb_value::census::CensusRegister::ungrouped();
    (register.version(), Bytes::copy_from_slice(&register.digest()))
}

/// One submit session's replies as a transport serves them: in request order, ending after a session-ending reply.
/// `dispatch` answers each submit the session hands to its writer.
fn submit_session<F>(
    writer: WriterBinding,
    mut dispatch: impl FnMut(WriterBinding, proto::SubmitRequest, usize) -> F + Send + 'static,
    requests: impl IntoIterator<Item = proto::SubmitRequest>,
) -> BoxStream<'static, Result<proto::SubmitReply, Status>>
where
    F: Future<Output = Outcome<SubmitResult>> + Send + 'static,
{
    let requests = requests.into_iter().collect::<Vec<_>>();
    let mut next = Some(verbs::SubmitSession::new(writer));
    try_stream! {
        for request in requests {
            let Some(session) = next.take() else { break };
            let wire_bytes = request.encoded_len();
            let decoded = DecodedSubmit::decode(&request, wire_bytes, &rtdb_budget::memory::MemoryBudget::new(1 << 26))?;
            let submitted = session.submit(decoded, |writer, _| {
                let dispatched = dispatch(writer, request, wire_bytes);
                async move { SubmitAnswer { outcome: dispatched.await.map_err(WriteRefused::settled), work: None } }
            }).await?;
            yield submitted.reply;
            next = submitted.next;
        }
    }
    .boxed()
}

/// One read's replies on the route bound to `BOUND`; the stream owns `backend` until its last reply.
fn read_replies(backend: TestBackend, request: proto::ReadRequest) -> BoxStream<'static, Result<proto::ReadReply, Status>> {
    try_stream! {
        let mut replies = Box::pin(verbs::read(BOUND, |request| backend.read(request), DecodedRead::try_from(&request)?)?);
        while let Some(reply) = replies.next().await {
            yield reply?;
        }
    }
    .boxed()
}

/// One read's replies on the route bound to `BOUND`, opened by `reader`.
fn read_with<F>(
    reader: impl FnOnce(DecodedRead) -> F + Send + 'static,
    request: proto::ReadRequest,
) -> BoxStream<'static, Result<proto::ReadReply, Status>>
where
    F: Future<Output = Outcome<ReadStream>> + Send + 'static,
{
    try_stream! {
        let mut replies = Box::pin(verbs::read(BOUND, reader, DecodedRead::try_from(&request)?)?);
        while let Some(reply) = replies.next().await {
            yield reply?;
        }
    }
    .boxed()
}

fn submit(tag: i64) -> proto::SubmitRequest {
    let mut key = [0u8; 16];
    key[..8].copy_from_slice(&tag.to_le_bytes());
    key[15] = 1;
    proto::SubmitRequest {
        database_id: Bytes::from_static(&DATABASE),
        retry_identity: Some(proto::RetryKey {
            kind: Some(proto::retry_key::Kind::Perpetual(Bytes::copy_from_slice(&key))),
        }),
        within: Some(proto::HistoryWindow::open()), bound: Some(proto::submit_request::Bound::of(None)), incarnation: Some(proto::submit_request::Incarnation::of(None)), ..Default::default()
    }
}

fn submit_tag(request: &proto::SubmitRequest) -> i64 {
    let Some(proto::RetryKey { kind: Some(proto::retry_key::Kind::Perpetual(bytes)) }) = request.retry_identity.as_ref() else {
        panic!("expected perpetual retry identity");
    };
    i64::from_le_bytes(bytes[..8].try_into().unwrap())
}

fn cut(position: u64) -> proto::Cut {
    proto::Cut {
        database_id: Bytes::from_static(&DATABASE),
        position: Some(position),
        time_micros: Some(51),
    }
}

#[derive(Clone)]
struct TestBackend {
    started: Arc<Mutex<Vec<proto::SubmitRequest>>>,
    release_first: Arc<Semaphore>,
    first_refusal: Option<proto::refusal::Reason>,
    recorded_refusal: Option<(proto::Cut, proto::refusal::Reason)>,
    changed_read_cut: bool,
    erase_status: Option<EraseAnswer>,
    recorded_hold: proto::Cut,
    handed_off: proto::Handoff,
    writer_epoch: Arc<AtomicU64>,
}

impl TestBackend {
    fn new() -> Self {
        Self {
            started: Default::default(),
            release_first: Arc::new(Semaphore::new(0)),
            first_refusal: None,
            recorded_refusal: None,
            changed_read_cut: false,
            erase_status: None,
            recorded_hold: cut(2),
            handed_off: proto::Handoff {
                cut: Some(cut(2)),
                epoch: 8,
                last_writer: None,
            },
            writer_epoch: Arc::new(AtomicU64::new(7)),
        }
    }

    fn started_times(&self) -> Vec<i64> {
        self.started
            .lock()
            .unwrap()
            .iter()
            .map(submit_tag)
            .collect()
    }
}

impl TestBackend {
    fn bind_writer(&self) -> WriterBinding {
        WriterBinding {
            database: BOUND,
            db_log: LogId::from_bytes([17; 32]),
            epoch: WriterEpoch(self.writer_epoch.load(Ordering::Acquire)),
        }
    }

    async fn submit(
        &self,
        writer: WriterBinding,
        request: proto::SubmitRequest,
        _: usize,
    ) -> Outcome<SubmitResult> {
        let epoch = self.writer_epoch.load(Ordering::Acquire);
        if writer.epoch != WriterEpoch(epoch) {
            return Err(proto::refusal::Reason::Fenced(proto::refusal::Fenced {
                fence: None,
                current: None,
                raised_at: None,
                epoch: Some(epoch),
            }));
        }
        let time = submit_tag(&request);
        self.started.lock().unwrap().push(request);
        if time == 51 {
            self.release_first.acquire().await.unwrap().forget();
            if let Some(reason) = &self.first_refusal {
                return Err(reason.clone());
            }
        }
        if let Some((cut, reason)) = &self.recorded_refusal {
            return Ok(SubmitResult::Refused {
                recorded_at: Some(cut.clone()),
                reason: reason.clone(),
                site: None,
                effect: RefusalEffect::NotApplied,
                evidence: None,
                appended_nothing: false,
            });
        }
        Ok(SubmitResult::Validated(proto::Validated {
            cut: Some(cut(time as u64)),
            took_alternative: Some(false),
        }))
    }
}

impl TestBackend {
    async fn read(&self, request: DecodedRead) -> Outcome<ReadStream> {
        let (register_version, register_digest) = ungrouped_register();
        let page = |position, complete| proto::ReadPage {
            cut: Some(cut(position)),
            answers: (0..request.query_count).map(|_| proto::Answer { answer: Some(proto::answer::Answer::Count(1)), ..Default::default() }).collect(),
            complete,
            register_version,
            register_digest: register_digest.clone(),
            edep_evidence: no_custody(position),
            ..Default::default()
        };
        let pages = if request.query_count == 0 {
            vec![Ok(page(1, true))]
        } else {
            vec![Ok(page(1, false)), Ok(page(if self.changed_read_cut { 2 } else { 1 }, true))]
        };
        Ok(stream::iter(pages).boxed())
    }
}

impl TestBackend {
    async fn handoff(&self, predecessor: Option<WriterEpoch>) -> WriteOutcome<(WriterEpoch, proto::Handoff)> {
        let current = self.writer_epoch.load(Ordering::Acquire);
        if predecessor.is_some_and(|epoch| epoch.0 != current) {
            return Err(WriteRefused::settled(proto::refusal::Reason::Fenced(proto::refusal::Fenced {
                fence: None,
                current: None,
                raised_at: None,
                epoch: Some(current),
            })));
        }
        if current == u64::MAX {
            return Err(WriteRefused::open(proto::refusal::Reason::EpochExhausted(proto::Empty {})));
        }
        self.writer_epoch
            .store(self.handed_off.epoch, Ordering::Release);
        Ok((WriterEpoch(current), self.handed_off.clone()))
    }
}

impl TestBackend {
    async fn pin_feed(&self, request: FeedPinRequest, terms: rtdb_adapter_api::typed::FeedPinTerms) -> WriteOutcome<proto::Cut> {
        use rtdb_value::{timestamp::Timestamp, coord::Version};

        assert_eq!(terms, rtdb_adapter_api::typed::FeedPinTerms::default());
        assert_eq!(
            request,
            FeedPinRequest {
                database: BOUND,
                client_id: 3,
                after: Version(1),
                until: Timestamp(99),
                class: rtdb_history::history_pin::PinClass::Read,
            }
        );
        Ok(self.recorded_hold.clone())
    }

    async fn release_feed_pin(&self, pin_id: u64) -> WriteOutcome<()> {
        assert_eq!(pin_id, 3);
        Ok(())
    }
}

impl TestBackend {
    async fn erase_status(&self, request: DecodedEraseStatus) -> Outcome<EraseAnswer> {
        assert_eq!(request.database, BOUND);
        self.erase_status.clone().ok_or(proto::refusal::Reason::NoDecision(proto::Empty {}))
    }
}

/// The data verbs over this backend's answers, as the data service drives them over a bound call.
impl TestBackend {
    fn submit_session(&self, requests: impl IntoIterator<Item = proto::SubmitRequest>) -> BoxStream<'static, Result<proto::SubmitReply, Status>> {
        let backend = self.clone();
        submit_session(self.bind_writer(), move |writer, request, wire_bytes| {
            let backend = backend.clone();
            async move { backend.submit(writer, request, wire_bytes).await }
        }, requests)
    }

    async fn handoff_verb(&self, request: proto::HandoffRequest) -> Result<Answered<proto::HandoffReply>, Status> {
        verbs::handoff(BOUND, DecodedHandoff::try_from(&request)?, |predecessor| self.handoff(predecessor)).await
    }

    async fn pin_feed_verb(&self, request: proto::PinFeedRequest) -> Result<Answered<proto::PinFeedReply>, Status> {
        verbs::pin_feed(BOUND, DecodedPinFeed::try_from(&request)?, |request, settlement| self.pin_feed(request, settlement)).await
    }

    async fn release_feed_pin_verb(&self, request: proto::ReleaseFeedPinRequest) -> Result<Answered<proto::ReleaseFeedPinReply>, Status> {
        verbs::release_feed_pin(BOUND, DecodedReleaseFeedPin::try_from(&request)?, |pin_id| self.release_feed_pin(pin_id)).await
    }
}

#[tokio::test]
async fn adapter_contract_pipelined_submissions_wait_for_previous_outcome() {
    use proto::submit_reply::Outcome;

    let backend = TestBackend::new();
    let mut output = backend.clone().submit_session([submit(51), submit(52)]);

    let mut first = output.next();
    assert!(poll!(&mut first).is_pending());
    assert_eq!(backend.started_times(), vec![51]);

    backend.release_first.add_permits(1);
    let reply = first.await.unwrap().unwrap();
    assert!(matches!(reply.outcome, Some(Outcome::Validated(value)) if value.cut == Some(cut(51))));
    assert_eq!(backend.started_times(), vec![51]);

    let reply = output.next().await.unwrap().unwrap();
    assert!(matches!(reply.outcome, Some(Outcome::Validated(value))
        if value.cut == Some(cut(52))));
    assert_eq!(backend.started_times(), vec![51, 52]);
    assert!(output.next().await.is_none());
}

struct SubmitOnly {
    backend: TestBackend,
    admissions: Arc<AtomicU64>,
}

impl SubmitOnly {
    fn bind_writer(&self) -> WriterBinding {
        self.admissions.fetch_add(1, Ordering::Relaxed);
        self.backend.bind_writer()
    }

    /// A session binds its writer once, at admission.
    fn submit_session(self, requests: impl IntoIterator<Item = proto::SubmitRequest>) -> BoxStream<'static, Result<proto::SubmitReply, Status>> {
        let writer = self.bind_writer();
        self.backend.submit_session_bound(writer, requests)
    }
}

impl TestBackend {
    fn submit_session_bound(
        &self, writer: WriterBinding, requests: impl IntoIterator<Item = proto::SubmitRequest>,
    ) -> BoxStream<'static, Result<proto::SubmitReply, Status>> {
        let backend = self.clone();
        submit_session(writer, move |writer, request, wire_bytes| {
            let backend = backend.clone();
            async move { backend.submit(writer, request, wire_bytes).await }
        }, requests)
    }
}

/// Applies every submission at its requested time as its position, sealed in the segment `segments` names for it with
/// the seal of the batch ending there, of kind `kind`.
struct SealedSubmits {
    segments: Vec<(logkeeper_contract::Signer, logkeeper_contract::SegmentGenesis)>,
    kind: proto::SealKind,
}

impl SealedSubmits {
    fn new(segments: usize) -> Self {
        let segments = (0..segments).map(|index| {
            let signer = logkeeper_contract::Signer::generate().unwrap();
            let mut genesis = crate::protocol::seal_evidence::tests::genesis(&signer, 1 + index as u64 * 10, logkeeper_contract::Predecessor::Empty);
            genesis.db.db = logkeeper_contract::DbId(u128::from_be_bytes(DATABASE));
            genesis.feed_key = logkeeper_contract::FeedKey::for_database(genesis.db.db);
            let genesis = logkeeper_testkit::bind_writer(genesis);
            (signer, genesis)
        }).collect();
        Self { segments, kind: proto::SealKind::Exact }
    }
}

impl SealedSubmits {
    fn submit_session(self, requests: impl IntoIterator<Item = proto::SubmitRequest>) -> BoxStream<'static, Result<proto::SubmitReply, Status>> {
        let sealed = Arc::new(self);
        submit_session(TestBackend::new().bind_writer(), move |_, request, _| {
            let sealed = Arc::clone(&sealed);
            async move { sealed.submit(request) }
        }, requests)
    }

    fn submit(&self, request: proto::SubmitRequest) -> Outcome<SubmitResult> {
        let time = submit_tag(&request);
        let (signer, genesis) = &self.segments[usize::try_from(time / 10).unwrap()];
        let chain = logkeeper_contract::chain_base(genesis.id());
        let last = u64::try_from(time).unwrap();
        let (sealed, frame) = match self.kind {
            proto::SealKind::Exact => {
                let (sealed, frame) = crate::protocol::seal_evidence::tests::sealed_frame(signer, genesis, last - 1, last, last, 0);
                (sealed, Some(frame))
            }
            kind => {
                let seal = crate::protocol::seal_evidence::tests::seal(signer, genesis, last - 1, last, chain, chain, last);
                (crate::protocol::seal_evidence::seal_evidence(genesis, Some(&seal), kind), None)
            }
        };
        Ok(SubmitResult::Applied(proto::Applied {
            fences: Vec::new(),
            cut: Some(proto::Cut { database_id: Bytes::from_static(&DATABASE), position: Some(last), time_micros: Some(time) }),
            took_alternative: false,
            batch_digest: Bytes::from_static(&[9; 32]),
            sealed: Some(sealed),
            decision: frame.as_ref().map(|_| crate::protocol::seal_evidence::tests::opening()),
            frame,
            adds: vec![],
            condition_adds: vec![],
            row_deadlines: vec![],
            erasures: vec![],
            cancelled_deadlines: vec![],
            fit_denials: vec![],
            write_admission: None,
            replayed: false,
            commit: None,
        }))
    }
}

async fn applied_seals(backend: SealedSubmits) -> Vec<Result<proto::SealEvidence, tonic::Code>> {
    use proto::submit_reply::Outcome;

    let mut output = backend.submit_session([1, 2].map(submit));
    let mut seals = Vec::new();
    while let Some(reply) = output.next().await {
        seals.push(match reply {
            Ok(reply) => match reply.outcome {
                Some(Outcome::Applied(applied)) => Ok(applied.sealed.unwrap()),
                other => panic!("every submission applies: {other:?}"),
            },
            Err(status) => Err(status.code()),
        });
    }
    seals
}

#[tokio::test]
async fn every_applied_submit_carries_its_own_frame_under_the_seal_of_its_own_batch() {
    let seals = applied_seals(SealedSubmits::new(1)).await;
    assert_eq!(seals.len(), 2);
    for (seal, position) in seals.iter().zip([1, 2]) {
        let seal = seal.as_ref().unwrap();
        assert_eq!(seal.kind(), proto::SealKind::Exact);
        assert_eq!(logkeeper_contract::BatchSeal::decode(&seal.seal).unwrap().last.0, position, "the batch that holds the cut");
        assert!(!seal.genesis.is_empty(), "a later reply never leaves its genesis to an earlier one");
    }
    let covering = SealedSubmits { kind: proto::SealKind::Covering, ..SealedSubmits::new(1) };
    assert_eq!(applied_seals(covering).await, [Err(tonic::Code::Internal)], "a commit is never answered with a covering seal");
}

#[test]
fn an_applied_exact_seal_carries_the_inclusion_proof_of_the_submits_own_frame() {
    use crate::protocol::seal_evidence::tests::{sealed_frame, seal};

    let segments = SealedSubmits::new(1);
    let (signer, genesis) = &segments.segments[0];
    let timed = |position: u64, time: i64| proto::Cut { time_micros: Some(time), ..cut(position) };
    let applied = |cut: proto::Cut, (sealed, frame): (proto::SealEvidence, proto::FrameEvidence)| proto::Applied {
        fences: Vec::new(),
        cut: Some(cut),
        took_alternative: false,
        batch_digest: Bytes::from_static(&[9; 32]),
        sealed: Some(sealed),
        frame: Some(frame),
        decision: Some(crate::protocol::seal_evidence::tests::opening()),
        adds: vec![],
        condition_adds: vec![],
        row_deadlines: vec![],
        erasures: vec![],
        cancelled_deadlines: vec![],
        fit_denials: vec![],
        write_admission: None,
        replayed: false,
        commit: None,
    };

    use rtdb_adapter_api::evidence::certificate;
    let mut headers = std::collections::BTreeSet::new();
    for at in 1..=3 {
        let own = applied(timed(at, at as i64), sealed_frame(signer, genesis, 0, 3, at, 0));
        let opened = certificate::exact_applied_frame(&own, DATABASE).unwrap();
        let member = certificate::sealed_frame(own.sealed.as_ref().unwrap(), own.frame.as_ref().unwrap()).unwrap();
        assert_eq!(opened.header_digest, member.opening.header.digest());
        assert!(headers.insert(opened.header_digest));
        assert!(certificate::exact_applied_frame(&own, [18; 16]).is_err());
        assert!(data::applied(&own, &DATABASE).is_ok(), "frame {at} of a three-frame group's batch");
    }
    assert!(data::applied(&applied(timed(2, 2), sealed_frame(signer, genesis, 0, 3, 3, 0)), &DATABASE).is_err(),
        "a neighbour's frame in the same batch is not the submit's own");
    assert!(data::applied(&applied(timed(2, 7), sealed_frame(signer, genesis, 0, 3, 2, 0)), &DATABASE).is_err(),
        "the frame's header carries the cut's time");
    assert!(data::applied(&applied(timed(12, 12), sealed_frame(signer, genesis, 0, 3, 2, 10)), &DATABASE).is_ok(),
        "the cut is the frame's version through its coordinates, not its log position");
    assert!(data::applied(&applied(timed(2, 12), sealed_frame(signer, genesis, 0, 3, 2, 10)), &DATABASE).is_err(),
        "a frame's log position is not its version under an offset");

    let mut forged = applied(timed(2, 2), sealed_frame(signer, genesis, 0, 3, 2, 0));
    forged.frame.as_mut().unwrap().record_leaf = Bytes::from_static(&[0; 32]);
    assert!(data::applied(&forged, &DATABASE).is_err(), "the opening is the one the batch's root commits to");
    let mut moved = applied(timed(2, 2), sealed_frame(signer, genesis, 0, 3, 2, 0));
    moved.frame.as_mut().unwrap().batch_index = 0;
    assert!(data::applied(&moved, &DATABASE).is_err(), "the path names the frame's own index");
    let mut other_batch = applied(timed(2, 2), sealed_frame(signer, genesis, 0, 3, 2, 0));
    let (signed_elsewhere, _) = sealed_frame(signer, genesis, 0, 2, 2, 0);
    other_batch.sealed = Some(signed_elsewhere);
    assert!(data::applied(&other_batch, &DATABASE).is_err(), "the proof opens under the seal it is sent with");

    let mut unproven = applied(timed(2, 2), sealed_frame(signer, genesis, 0, 3, 2, 0));
    unproven.frame = None;
    assert!(data::applied(&unproven, &DATABASE).is_err(), "an Exact seal never comes without its frame's proof");
    let mut unopened = applied(timed(2, 2), sealed_frame(signer, genesis, 0, 3, 2, 0));
    unopened.decision = None;
    assert!(data::applied(&unopened, &DATABASE).is_err(), "an Exact reply always opens its signed decision");
    let mut covering = applied(timed(3, 3), sealed_frame(signer, genesis, 0, 3, 3, 0));
    let chain = logkeeper_contract::chain_base(genesis.id());
    covering.sealed = Some(crate::protocol::seal_evidence::seal_evidence(genesis, Some(&seal(signer, genesis, 0, 3, chain, chain, 3)), proto::SealKind::Covering));
    assert!(data::applied(&covering, &DATABASE).is_err(), "a covering seal carries no frame proof");
}

#[tokio::test]
async fn adapter_submit_entry_has_one_binding_and_orders_pipelined_frames() {
    use proto::submit_reply::Outcome;

    let backend = TestBackend::new();
    let admissions = Arc::new(AtomicU64::new(0));
    let submit_only = || SubmitOnly {
        backend: backend.clone(),
        admissions: admissions.clone(),
    };
    assert_eq!(admissions.load(Ordering::Relaxed), 0);
    let mut output = submit_only().submit_session([submit(51), submit(52)]);
    assert_eq!(admissions.load(Ordering::Relaxed), 1);
    let mut first = output.next();
    assert!(poll!(&mut first).is_pending());
    assert_eq!(backend.started_times(), vec![51]);

    backend.release_first.add_permits(1);
    let reply = first.await.unwrap().unwrap();
    assert!(matches!(reply.outcome, Some(Outcome::Validated(value)) if value.cut == Some(cut(51))));
    assert_eq!(backend.started_times(), vec![51]);

    let reply = output.next().await.unwrap().unwrap();
    assert!(matches!(reply.outcome, Some(Outcome::Validated(value)) if value.cut == Some(cut(52))));
    assert_eq!(backend.started_times(), vec![51, 52]);
    assert!(output.next().await.is_none());
    assert_eq!(admissions.load(Ordering::Relaxed), 1);
}

#[tokio::test]
async fn adapter_session_loss_delivers_the_refusal_and_stops_pipelined_writes() {
    use proto::refusal::Reason;

    let refusals = [
        Reason::Unavailable(proto::Empty {}),
        Reason::Fenced(proto::refusal::Fenced { fence: None, current: None, raised_at: None, epoch: Some(9) }),
        Reason::LogRegressed(proto::refusal::LogRegressed { head: Some(cut(7)) }),
        Reason::HistoryTruncated(cut(7)),
        crate::protocol::gone(proto::refusal::GoneCause::Dropped),
        Reason::NotWriter(proto::Empty {}),
        Reason::Redirect(proto::refusal::Redirect {
            node: Some("n2".into()),
            addr: None,
        }),
    ];

    for reason in refusals {
        let mut backend = TestBackend::new();
        backend.first_refusal = Some(reason.clone());
        backend.release_first.add_permits(1);
        let mut output = backend.clone().submit_session([submit(51), submit(52)]);
        let reply = output.next().await.unwrap().unwrap();
        assert_eq!(
            reply.outcome,
            Some(proto::submit_reply::Outcome::Refusal(proto::Refusal::for_write(
                Verb::Submit,
                WriteRefused::settled(reason),
            )))
        );
        assert!(output.next().await.is_none());
        assert_eq!(backend.started_times(), vec![51]);
    }
}

#[tokio::test]
async fn no_request_of_a_submit_session_follows_one_that_a_retry_can_still_apply() {
    use proto::refusal::Reason;

    let answered = |reason: Reason| async move {
        let mut backend = TestBackend::new();
        backend.first_refusal = Some(reason);
        backend.release_first.add_permits(1);
        let mut output = backend.clone().submit_session([submit(51), submit(52)]);
        let first = output.next().await.unwrap().unwrap();
        let Some(proto::submit_reply::Outcome::Refusal(refusal)) = first.outcome else { panic!("a refusal") };
        while output.next().await.is_some() {}
        (refusal.effect(), backend.started_times())
    };
    let open = [
        Reason::SealUnavailable(proto::refusal::SealUnavailable { cut: Some(cut(51)) }),
        Reason::RetryHistoryLost(proto::Empty {}),
        Reason::RetryAnotherPlace(proto::Empty {}),
        Reason::KeyMissing(proto::Empty {}),
        Reason::Cancelled(proto::Empty {}),
        Reason::Internal(proto::Empty {}),
    ];
    for reason in open {
        assert_eq!(answered(reason).await, (proto::refusal::Effect::MayHaveApplied, vec![51]));
    }
    let closed = [
        Reason::RetryUnverifiable(proto::refusal::RetryUnverifiable { position: 7 }),
        Reason::KeyExpired(proto::Empty {}),
    ];
    for reason in closed {
        assert_eq!(answered(reason).await, (proto::refusal::Effect::MayHaveApplied, vec![51, 52]));
    }
    let settled = Reason::AssertFailed(Default::default());
    assert_eq!(answered(settled).await, (proto::refusal::Effect::NotApplied, vec![51, 52]));
}

#[tokio::test]
async fn adapter_writer_binding_does_not_follow_a_handoff() {
    let mut backend = TestBackend::new();
    backend.handed_off.cut = Some(cut(54));
    let open = |times: [i64; 2]| backend.clone().submit_session(times.map(submit));
    let mut idle = open([55, 56]);
    let mut active = open([52, 53]);
    let reply = active.next().await.unwrap().unwrap();
    assert!(matches!(
        reply.outcome,
        Some(proto::submit_reply::Outcome::Validated(_))
    ));

    let handoff = proto::HandoffRequest {
        database_id: Bytes::from_static(&DATABASE),
        predecessor: Some(Predecessor::FromEpoch(7)),
        ..Default::default()
    };
    let reply = backend.handoff_verb(handoff).await.unwrap().reply;
    assert!(matches!(
        reply.outcome,
        Some(proto::handoff_reply::Outcome::HandedOff(handoff))
            if handoff.epoch == 8 && handoff.cut == Some(cut(54))
    ));

    for stream in [&mut active, &mut idle] {
        let reply = stream.next().await.unwrap().unwrap();
        assert_eq!(
            reply.outcome,
            Some(proto::submit_reply::Outcome::Refusal(proto::Refusal::new(
                proto::refusal::Reason::Fenced(proto::refusal::Fenced { fence: None, current: None, raised_at: None, epoch: Some(8) }),
                RefusalEffect::NotApplied,
            )))
        );
        assert!(stream.next().await.is_none());
    }
    assert_eq!(backend.started_times(), vec![52]);

    let mut successor = open([57, 58]);
    let reply = successor.next().await.unwrap().unwrap();
    assert!(matches!(
        reply.outcome,
        Some(proto::submit_reply::Outcome::Validated(_))
    ));
    assert_eq!(backend.started_times(), vec![52, 57]);
}

#[tokio::test]
async fn adapter_submit_for_a_database_whose_name_was_rebound_is_gone_with_a_rescope() {
    let backend = TestBackend::new();
    let mut request = submit(52);
    request.database_id = Bytes::from_static(&[19; 16]);
    let mut output = backend.clone().submit_session([request, submit(53)]);
    let reply = output.next().await.unwrap().unwrap();
    assert_eq!(
        reply.outcome,
        Some(proto::submit_reply::Outcome::Refusal(proto::Refusal::new(
            proto::refusal::Reason::Gone(proto::refusal::Gone {
                current_scope: None,
                cause: proto::refusal::GoneCause::Rebound.into(),
                rescope: Some(proto::refusal::Rescope {
                    database_id: Some(Bytes::from_static(&DATABASE)),
                    surviving_prefix: None, certificate: None,
                }),
            }),
            RefusalEffect::NotApplied,
        )))
    );
    assert!(output.next().await.is_none());
    assert!(backend.started_times().is_empty());
}

#[tokio::test]
async fn adapter_contract_invalid_operation_never_reaches_resolver() {
    let backend = TestBackend::new();
    let mut request = submit(51);
    request.mutations.push(proto::Mutation { op: None, bound_debits: Vec::new() });
    let mut output = backend.clone().submit_session([request]);
    assert_eq!(
        output.next().await.unwrap().unwrap_err().code(),
        tonic::Code::InvalidArgument
    );
    assert!(backend.started.lock().unwrap().is_empty());
}

#[tokio::test]
async fn adapter_feed_single_request_verbs_return_typed_replies() {
    let backend = TestBackend::new();
    let mut reads = read_replies(backend.clone(), proto::ReadRequest { identity: Some(proto::read_request::Identity::ByName(proto::Empty {})), ..Default::default() });
    let read = reads.next().await.unwrap().unwrap();
    assert!(
        matches!(read.outcome, Some(proto::read_reply::Outcome::Page(page)) if page.cut == Some(cut(1)))
    );
    assert!(reads.next().await.is_none());
    let hold = backend.pin_feed_verb(proto::PinFeedRequest {
            database_id: Bytes::from_static(&DATABASE),
            pin_id: Some(3),
            after: Some(1),
            until_micros: Some(99),
            pin_class: rtdb_history::history_pin::PinClass::Read.number(),
            ..Default::default()
        },
    )
    .await
    .unwrap()
    .reply;
    assert_eq!(
        hold.outcome,
        Some(proto::pin_feed_reply::Outcome::Recorded(cut(2)))
    );
    let unhold = backend.release_feed_pin_verb(proto::ReleaseFeedPinRequest { database_id: to_wire(BOUND), pin_id: Some(3), ..Default::default() },
    ).await.unwrap().reply;
    assert_eq!(unhold.database_id, to_wire(BOUND));
    assert_eq!(unhold.outcome, Some(proto::release_feed_pin_reply::Outcome::Released(proto::Empty {})));
    let handoff = backend.handoff_verb(proto::HandoffRequest {
            database_id: Bytes::from_static(&DATABASE),
            predecessor: Some(Predecessor::FromEpoch(7)),
            ..Default::default()
        },
    )
    .await
    .unwrap()
    .reply;
    assert!(matches!(handoff.outcome,
        Some(proto::handoff_reply::Outcome::HandedOff(result))
        if result.epoch == 8 && result.cut == Some(cut(2))
    ));
}

#[tokio::test]
async fn adapter_handoff_initial_request_uses_the_authenticated_epoch() {
    let mut backend = TestBackend::new();
    backend.writer_epoch.store(42, Ordering::Release);
    backend.handed_off.epoch = 43;
    for (from_epoch, expected) in [(Some(7), 42), (None, 43)] {
        let request = proto::HandoffRequest {
            database_id: Bytes::from_static(&DATABASE),
            predecessor: Some(from_epoch.map_or(Predecessor::Current(proto::Empty {}), Predecessor::FromEpoch)),
            ..Default::default()
        };
        let reply = backend.handoff_verb(request).await.unwrap().reply;
        match (from_epoch, reply.outcome) {
            (None, Some(proto::handoff_reply::Outcome::HandedOff(handoff))) => {
                assert_eq!(handoff.epoch, expected);
                assert_eq!(handoff.cut, Some(cut(2)));
            }
            (
                Some(_),
                Some(proto::handoff_reply::Outcome::Refusal(proto::Refusal {
                    reason: Some(proto::refusal::Reason::Fenced(fenced)),
                    ..
                })),
            ) => assert_eq!(fenced.epoch, Some(expected)),
            (_, outcome) => panic!("unexpected handoff outcome {outcome:?}"),
        }
    }
}

#[test]
fn a_handoff_that_leaves_out_its_predecessor_is_refused() {
    let request = proto::HandoffRequest { database_id: to_wire(BOUND), ..Default::default() };
    assert_eq!(DecodedHandoff::try_from(&request).err().unwrap().code(), tonic::Code::InvalidArgument);
}

#[tokio::test]
async fn adapter_handoff_initial_request_rejects_a_non_successor_epoch() {
    for epoch in [42, 44] {
        let mut backend = TestBackend::new();
        backend.writer_epoch.store(42, Ordering::Release);
        backend.handed_off.epoch = epoch;
        let request = proto::HandoffRequest {
            database_id: Bytes::from_static(&DATABASE),
            predecessor: Some(Predecessor::Current(proto::Empty {})),
            ..Default::default()
        };
        let error = backend.handoff_verb(request).await.err().unwrap();
        assert_eq!(error.code(), tonic::Code::Internal);
        assert_eq!(
            error.message(),
            "adapter handoff did not claim the next epoch"
        );
    }
}

#[tokio::test]
async fn adapter_handoff_checks_the_observed_epoch_against_the_decoded_predecessor() {
    let request = DecodedHandoff::try_from(&proto::HandoffRequest {
        database_id: to_wire(BOUND), predecessor: Some(Predecessor::FromEpoch(41)), ..Default::default()
    }).unwrap();
    let error = verbs::handoff(BOUND, request, |predecessor| async move {
        assert_eq!(predecessor, Some(WriterEpoch(41)));
        Ok((WriterEpoch(42), proto::Handoff { cut: Some(cut(2)), epoch: 43, ..Default::default() }))
    }).await.err().unwrap();
    assert_eq!(error.code(), tonic::Code::Internal);
    assert_eq!(error.message(), "adapter handoff did not claim the next epoch");
}

#[tokio::test]
async fn adapter_handoff_rejects_a_genesis_cut_with_an_assigned_time() {
    let mut backend = TestBackend::new();
    backend.handed_off.cut = Some(cut(0));
    let request = proto::HandoffRequest {
        database_id: Bytes::from_static(&DATABASE),
        predecessor: Some(Predecessor::Current(proto::Empty {})),
        ..Default::default()
    };
    let error = backend.handoff_verb(request).await.err().unwrap();
    assert_eq!(error.code(), tonic::Code::Internal);
    assert_eq!(error.message(), "invalid adapter handoff cut");
}

#[tokio::test]
async fn adapter_handoff_reports_exhaustion_as_a_typed_refusal() {
    let backend = TestBackend::new();
    backend.writer_epoch.store(u64::MAX, Ordering::Release);
    let request = proto::HandoffRequest {
        database_id: Bytes::from_static(&DATABASE),
        predecessor: Some(Predecessor::Current(proto::Empty {})),
        ..Default::default()
    };
    let reply = backend.handoff_verb(request).await.unwrap().reply;
    assert!(matches!(
        reply.outcome,
        Some(proto::handoff_reply::Outcome::Refusal(proto::Refusal {
            reason: Some(proto::refusal::Reason::EpochExhausted(_)),
            ..
        }))
    ));
}

#[tokio::test]
async fn a_raise_refused_after_it_was_recorded_may_have_applied() {
    use proto::{raise_floor_reply::Outcome, refusal::{Effect, Reason}};

    let request = proto::RaiseFloorRequest { database_id: Bytes::copy_from_slice(&DATABASE), floor: Some(9), ..Default::default() };
    let effect = async |request: &proto::RaiseFloorRequest, refused: WriteRefused| {
        let decoded = DecodedRaiseFloor::try_from(request).unwrap();
        let reply = verbs::raise_floor(BOUND, decoded, |_| async move { Err(refused) }).await.unwrap();
        let Some(Outcome::Refusal(refusal)) = reply.outcome else { panic!("a refusal") };
        refusal.effect()
    };
    let not_writer = || Reason::NotWriter(proto::Empty {});
    assert_eq!(effect(&request, WriteRefused::settled(not_writer())).await, Effect::NotApplied);
    assert_eq!(effect(&request, WriteRefused::open(not_writer())).await, Effect::MayHaveApplied);
    let other = proto::RaiseFloorRequest { database_id: Bytes::from_static(&[3; 16]), ..request };
    assert_eq!(effect(&other, WriteRefused::open(not_writer())).await, Effect::NotApplied, "another database is never ordered");
}

#[tokio::test]
async fn adapter_control_replies_reject_a_feed_pin_at_or_before_its_cursor() {
    let mut backend = TestBackend::new();
    backend.recorded_hold = cut(1);
    let request = proto::PinFeedRequest {
        database_id: Bytes::from_static(&DATABASE),
        pin_id: Some(3),
        after: Some(1),
        until_micros: Some(99),
        pin_class: rtdb_history::history_pin::PinClass::Read.number(),
        ..Default::default()
    };
    let error = backend.pin_feed_verb(request).await.err().unwrap();
    assert_eq!(error.code(), tonic::Code::Internal);
    assert_eq!(error.message(), "adapter feed pin did not follow its cursor");
}

#[tokio::test]
async fn adapter_control_replies_reject_handoffs_for_another_database_or_epoch() {
    let request = proto::HandoffRequest {
        database_id: Bytes::from_static(&DATABASE),
        predecessor: Some(Predecessor::FromEpoch(7)),
        ..Default::default()
    };
    let mut backend = TestBackend::new();
    backend.handed_off.cut.as_mut().unwrap().database_id = Bytes::from_static(&[19; 16]);
    let error = backend.handoff_verb(request.clone()).await.err().unwrap();
    assert_eq!(error.code(), tonic::Code::Internal);
    assert_eq!(error.message(), "adapter outcome has the wrong database");

    let mut backend = TestBackend::new();
    backend.handed_off.epoch = 7;
    let error = backend.handoff_verb(request).await.err().unwrap();
    assert_eq!(error.code(), tonic::Code::Internal);
    assert_eq!(
        error.message(),
        "adapter handoff did not claim the next epoch"
    );
}

fn items() -> proto::Table {
    proto::Table {
        schema: "app".into(),
        name: "items".into(),
    }
}

fn items_selection() -> proto::Selection {
    proto::Selection { table: Some(items()), ..Default::default() }
}

fn items_predicate(places: &[&'static [u8]]) -> proto::Predicate {
    proto::Predicate {
        table: Some(items()),
        places: places.iter().map(|place| Bytes::from_static(place)).collect(),
        ..Default::default()
    }
}

fn unchanged(place: &'static [u8], since: u64) -> proto::Guard {
    proto::Guard {
        guard: Some(proto::guard::Guard::Unchanged(proto::Unchanged {
            predicate: Some(items_predicate(&[place])),
            since,
        })),
        answer_recipe: Bytes::new(),
    }
}

fn items_put(row: u32) -> proto::Mutation {
    proto::Mutation {
        bound_debits: Vec::new(),
        op: Some(proto::mutation::Op::Put(proto::Put { table: Some(items()), row: Some(row), terms: vec![], generation_units: vec![] })),
    }
}

#[tokio::test]
async fn adapter_contract_guards_and_fallback_stay_in_the_single_submit() {
    let backend = TestBackend::new();
    let mut request = submit(52);
    let guard = unchanged(b"public", 27);
    request.guards = vec![guard.clone()];
    request.conditions = 1;
    request.mutations = vec![items_put(0)];
    request.alternative = Some(proto::Alternative {
        condition: Some(proto::alternative::Condition::Guards(proto::AssertionGroup { guards: vec![guard] })),
        on_false: vec![],
    });
    let mut output = backend.clone().submit_session([request.clone()]);
    assert!(output.next().await.unwrap().is_ok());
    assert!(output.next().await.is_none());
    assert_eq!(*backend.started.lock().unwrap(), vec![request]);
}

#[tokio::test]
async fn adapter_contract_read_page_requires_valid_register_identity_and_keeps_it_across_chunks() {
    let (register_version, register_digest) = ungrouped_register();
    let valid = proto::ReadPage {
        cut: Some(cut(1)),
        complete: true,
        register_version,
        register_digest: register_digest.clone(),
        ..Default::default()
    };
    assert!(data::read_page(&valid, 0, false).is_ok());
    assert!(data::read_page(&valid, 1, false).is_err(), "a page answers every query");
    assert!(data::read_page(&proto::ReadPage { register_version: 0, ..valid.clone() }, 0, false).is_err());
    assert!(data::read_page(&proto::ReadPage { register_digest: Bytes::new(), ..valid.clone() }, 0, false).is_err());
    assert!(data::read_page(&proto::ReadPage { register_digest: Bytes::from_static(&[1; 31]), ..valid }, 0, false).is_err());

    let edited = rtdb_value::census::CensusRegister::new(2, vec![
        rtdb_value::census::CensusGroup { name: "rows".into(), table: rtdb_value::id::TableRef::new("app", "rows"), selector: rtdb_value::place::Selector::Family(b"d".to_vec()) },
    ]).unwrap();
    let second_version = edited.version();
    let second_digest = Bytes::copy_from_slice(&edited.digest());
    let first_digest = register_digest.clone();
    let reader = move |_: DecodedRead| async move {
        let chunks = [
            Ok(proto::ReadPage {
                cut: Some(cut(8)),
                complete: false,
                register_version,
                register_digest: first_digest,
                edep_evidence: no_custody(8),
                ..Default::default()
            }),
            Ok(proto::ReadPage {
                cut: Some(cut(8)),
                complete: true,
                register_version: second_version,
                register_digest: second_digest,
                edep_evidence: no_custody(8),
                ..Default::default()
            }),
        ];
        Ok(stream::iter(chunks).boxed() as ReadStream)
    };
    let mut output = read_with(reader, proto::ReadRequest { identity: Some(proto::read_request::Identity::ByName(proto::Empty {})), ..Default::default() });
    let reply = output.next().await.unwrap().unwrap();
    assert!(matches!(
        reply.outcome,
        Some(proto::read_reply::Outcome::Page(page))
            if page.register_version == register_version && page.register_digest == register_digest
    ));
    let error = output.next().await.unwrap().unwrap_err();
    assert_eq!(error.code(), tonic::Code::Internal);
    assert_eq!(error.message(), "adapter read changed its admitted cut or evidence");
    assert!(output.next().await.is_none());
}

fn streamed_read() -> proto::ReadRequest {
    proto::ReadRequest {
        identity: Some(proto::read_request::Identity::ByName(proto::Empty {})),
        queries: vec![proto::Query {
            predicate: Some(items_predicate(&[b"public"])),
            shape: Some(proto::query::Shape::Count(proto::Empty {})),
            staged: None,
            section_after: None,
        }],
        ..Default::default()
    }
}

#[tokio::test]
async fn adapter_read_entry_keeps_the_general_backend_alive_until_delivery() {
    let backend = TestBackend::new();
    let binding = Arc::downgrade(&backend.writer_epoch);
    let mut output = read_replies(backend, proto::ReadRequest { identity: Some(proto::read_request::Identity::ByName(proto::Empty {})), ..Default::default() });
    let reply = output.next().await.unwrap().unwrap();
    assert!(matches!(
        reply.outcome,
        Some(proto::read_reply::Outcome::Page(_))
    ));
    assert!(binding.upgrade().is_some());
    drop(output);
    assert!(binding.upgrade().is_none());
}

#[tokio::test]
async fn adapter_read_entry_returns_the_surviving_head_on_the_same_exchange() {
    let reason = proto::refusal::Reason::LogRegressed(proto::refusal::LogRegressed {
        head: Some(cut(7)),
    });
    let request = proto::ReadRequest {
        identity: Some(proto::read_request::Identity::DatabaseId(Bytes::from_static(&DATABASE))),
        selector: Some(rtdb_adapter_api::data::v1::read_request::Selector::At(11)),
        ..Default::default()
    };
    let reader = {
        let reason = reason.clone();
        let request = request.clone();
        move |received: DecodedRead| async move {
            assert_eq!(received.database.map(to_wire).as_deref(), request.named_database());
            assert_eq!(received.name, request.database);
            assert_eq!(received.at, typed_wire::ReadAt::from_wire(request.selector.as_ref()));
            Err(reason)
        }
    };
    let mut output = read_with(reader, request);
    let reply = output.next().await.unwrap().unwrap();
    assert_eq!(
        reply.outcome,
        Some(proto::read_reply::Outcome::Refusal(proto::Refusal {
            edep_evidence: None,
            ..proto::Refusal::new(reason, RefusalEffect::NotApplied)
        }))
    );
    assert!(output.next().await.is_none());
}

#[tokio::test]
async fn adapter_contract_read_streams_multiple_pages_at_one_cut() {
    let mut output = read_replies(TestBackend::new(), streamed_read());

    for complete in [false, true] {
        let reply = output.next().await.unwrap().unwrap();
        assert!(matches!(
            reply.outcome,
            Some(proto::read_reply::Outcome::Page(page))
                if page.cut == Some(cut(1)) && page.complete == complete && page.answers.len() == 1
        ));
    }
    assert!(output.next().await.is_none());
}

#[tokio::test]
async fn adapter_contract_read_cannot_complete_at_a_different_cut() {
    let mut backend = TestBackend::new();
    backend.changed_read_cut = true;
    let mut output = read_replies(backend, streamed_read());
    assert!(output.next().await.unwrap().is_ok());
    assert_eq!(
        output.next().await.unwrap().unwrap_err().code(),
        tonic::Code::Internal
    );
    assert!(output.next().await.is_none());
}

#[tokio::test]
async fn adapter_native_submit_returns_the_recorded_refusal_cut_in_flight() {
    let mut backend = TestBackend::new();
    let reason = proto::refusal::Reason::LeadsTooFar(proto::Empty {});
    backend.recorded_refusal = Some((cut(7), reason.clone()));
    let mut output = backend.submit_session([submit(52)]);
    let reply = output.next().await.unwrap().unwrap();
    assert_eq!(
        reply.outcome,
        Some(proto::submit_reply::Outcome::Refusal(
            proto::Refusal::recorded(cut(7), reason)
        ))
    );
    assert!(output.next().await.is_none());
}

#[tokio::test]
async fn adapter_submit_reply_carries_the_refusal_site_with_its_original_reason() {
    use rtdb_typed::submit::{AdapterReceipt, Evidence, Refusal, SubmitSite};
    use rtdb_value::{coord::Cut, timestamp::Timestamp};

    let writer = WriterBinding {
        database: BOUND, db_log: LogId::of(BOUND), epoch: WriterEpoch(1),
    };
    for (site, wire) in [
        (SubmitSite::Condition, proto::SubmitSite::Condition),
        (SubmitSite::Primary, proto::SubmitSite::Primary),
        (SubmitSite::Alternative, proto::SubmitSite::Alternative),
    ] {
        let receipt = AdapterReceipt {
            basis: Cut::new(BOUND.0, 7),
            system_time: Timestamp(10),
            adapter: Some(Evidence::Unrecorded(Refusal::CounterBound { mutation: 0 }.at(site))),
            reservation_guard: None, admission: None, decision: None, replayed: false,
        };
        let request = submit(52);
        let decoded = crate::protocol::DecodedSubmit::decode(&request, 128, &rtdb_budget::memory::MemoryBudget::new(1 << 26)).unwrap();
        let submitted = SubmitSession::new(writer).submit(decoded, |_, _|
            std::future::ready(SubmitAnswer {
                outcome: crate::protocol::receipt_submit(BOUND, &receipt).map_err(WriteRefused::open), work: None,
            })).await.unwrap();
        assert_eq!(submitted.reply.refusal_site, Some(wire as i32));
        assert_eq!(refusal_of(match submitted.reply.outcome {
            Some(proto::submit_reply::Outcome::Refusal(refusal)) => Some(refusal),
            _ => panic!("a refusal"),
        }), proto::refusal::Reason::CounterBound(proto::refusal::CounterBound { mutation_index: 0 }));
    }
}

#[test]
fn adapter_contract_applied_receipt_requires_time_and_frame_digest() {
    let segments = SealedSubmits::new(1);
    let (signer, genesis) = &segments.segments[0];
    let (sealed, frame) = crate::protocol::seal_evidence::tests::sealed_frame(signer, genesis, 0, 1, 1, 0);
    let mut applied = proto::Applied {
        fences: Vec::new(),
        cut: Some(proto::Cut { time_micros: Some(1), ..cut(1) }),
        took_alternative: false,
        batch_digest: Bytes::from_static(&[9; 32]),
        sealed: Some(sealed),
        frame: Some(frame),
        decision: Some(crate::protocol::seal_evidence::tests::opening()),
        adds: vec![],
        condition_adds: vec![],
        row_deadlines: vec![],
        erasures: vec![],
        cancelled_deadlines: vec![],
        fit_denials: vec![],
        write_admission: None,
        replayed: false,
        commit: None,
    };
    assert!(data::applied(&applied, &DATABASE).is_ok());
    let mut untimed = applied.clone();
    untimed.cut.as_mut().unwrap().time_micros = None;
    assert!(data::applied(&untimed, &DATABASE).is_err());
    let bare = proto::Applied { sealed: None, frame: None, decision: None, ..applied.clone() };
    assert!(data::applied(&bare, &DATABASE).is_err(), "a commit reply without its proof is a fault");
    applied.batch_digest = Bytes::new();
    assert!(data::applied(&applied, &DATABASE).is_err());
}

/// What a scripted chain grants an interest: every place or only named ones, until when.
#[derive(Clone, Copy, Default)]
struct Grant {
    every_place: bool,
    lapses_at: Option<i64>,
    /// The chain admits a `RestorableFloors` read of the database too.
    reads_floors: bool,
}

/// A change feed's port over a scripted head and scripted chains. `head` is the applied position; a page after `after`
/// covers `(after, head]` and, when it covers anything, holds one batch at `head` touching `items` at `home`, an event
/// for each interest that reads it. Each page read records its cursor and its interests' count. An interest's
/// authority is the chain it presented: an empty chain grants named places and never lapses, any other chain grants
/// what `grants` scripts for it, and a chain in `revoked` no longer holds at the next page. `now` is the wall clock
/// lapses are judged by, in microseconds.
#[derive(Clone)]
struct FeedBackend {
    head: Arc<tokio::sync::watch::Sender<u64>>,
    now: Arc<tokio::sync::watch::Sender<i64>>,
    grants: Arc<Mutex<HashMap<Vec<u8>, Grant>>>,
    revoked: Arc<Mutex<Vec<Vec<u8>>>>,
    reads: Arc<Mutex<Vec<(u64, usize)>>>,
    /// The opening head that each page read named.
    opened: Arc<Mutex<Vec<Option<u64>>>>,
    pin_commands: Arc<Mutex<Vec<(u64, rtdb_history::history_pin::CursorPinCommand)>>>,
    restored: Option<(u64, u64)>,
    refused: Option<proto::refusal::Reason>,
    keyed_lane: Option<rtdb_typed::changes::lanes::Lane<rtdb_typed::changes::WriterChangeCursor>>,
    /// The head at which every live witnessed interest is invalidated; none: the port admits no witness.
    witness_invalidated_at: Option<u64>,
    /// The floor position the writer raised the head to, and the floors a read answers (none: the feed carries none).
    floor: Arc<tokio::sync::watch::Sender<u64>>,
    floors: Arc<Mutex<Option<proto::RestorableFloors>>>,
    retained: Arc<tokio::sync::watch::Sender<Option<proto::RetainedFloor>>>,
}

impl FeedBackend {
    /// Each live witnessed interest invalidated at `head` once it reaches the scripted position.
    fn witness_advances(
        &self, interests: &crate::protocol::interests::InterestIndex<Vec<u8>>, head: u64,
    ) -> change_feed::WitnessAdvances {
        use crate::protocol::interests::Target;
        let invalidated = self.witness_invalidated_at.filter(|at| head >= *at).into_iter()
            .flat_map(|_| interests.active_authorities().flat_map(|(_, _, ids)| ids.iter().copied()))
            .filter(|id| matches!(interests.target(*id), Some(Target::Witnessed(_))))
            .map(|id| proto::WitnessInvalidated { drains_rows: None, id, observed: Some(cut(head)), edep_evidence: None })
            .collect();
        change_feed::WitnessAdvances { observed: Some(head), invalidated, stable: Vec::new() }
    }

    fn at(head: u64) -> Self {
        Self {
            head: Arc::new(tokio::sync::watch::channel(head).0),
            now: Arc::new(tokio::sync::watch::channel(0).0),
            grants: Default::default(),
            revoked: Default::default(),
            reads: Default::default(),
            opened: Default::default(),
            pin_commands: Default::default(),
            restored: None,
            refused: None,
            keyed_lane: None,
            witness_invalidated_at: None,
            floor: Arc::new(tokio::sync::watch::channel(0).0),
            floors: Default::default(),
            retained: Arc::new(tokio::sync::watch::channel(None).0),
        }
    }

    /// Raises the floor to `floor` with `floors` the read that follows answers.
    fn raise(&self, floor: u64, floors: proto::RestorableFloors) {
        *self.floors.lock().unwrap() = Some(floors);
        self.floor.send_replace(floor);
    }

    fn reads(&self) -> Vec<(u64, usize)> { self.reads.lock().unwrap().clone() }

    fn grant(&self, chain: &[u8], grant: Grant) { self.grants.lock().unwrap().insert(chain.to_vec(), grant); }

    fn revoke(&self, chain: &[u8]) { self.revoked.lock().unwrap().push(chain.to_vec()); }
}

#[async_trait::async_trait]
impl change_feed::ChangeFeedPort for FeedBackend {
    type Authority = Vec<u8>;

    fn monotonic(&self) -> Arc<dyn bijection_effects::Monotonic> { rtdb_effects::system::monotonic() }


    fn cursor_account(&self, account: &rtdb_adapter_api::typed::FeedPinAccount) -> std::result::Result<rtdb_history::history_pin::PinAccount, proto::refusal::Reason> {
        Ok(rtdb_history::history_pin::PinAccount::of(&account.holder, account.quota))
    }

    async fn update_cursor_pin(
        &self, id: u64, command: rtdb_history::history_pin::CursorPinCommand,
    ) -> Outcome<rtdb_history::history_pin::CursorPinGrant> {
        use rtdb_history::history_pin::{CursorPinGrant, CursorPinWindow};
        use rtdb_value::{coord::Version, timestamp::Timestamp};
        self.pin_commands.lock().unwrap().push((id, command));
        Ok(CursorPinGrant {
            enrollment: Version(12),
            window: CursorPinWindow::starting(Timestamp(0), None).unwrap(),
            witnessed_upper: Timestamp(0),
        })
    }

    async fn admit_authority(&self, authority: &proto::InterestAuthority) -> Outcome<Admission<Vec<u8>>> {
        let unauthorized = || proto::refusal::Reason::Unauthorized(Default::default());
        let chain = authority.capability_chain.to_vec();
        let grant = if chain.is_empty() { Grant::default() } else { *self.grants.lock().unwrap().get(&chain).ok_or_else(unauthorized)? };
        Ok(Admission { authority: chain, scope: ScopeFilter::Unrestricted, lapses_at: grant.lapses_at.map(WallTime::from_micros) })
    }

    fn same_authority(&self, previous: &Vec<u8>, next: &Vec<u8>) -> bool {
        let grants = self.grants.lock().unwrap();
        grants.get(previous).copied().unwrap_or_default().every_place
            == grants.get(next).copied().unwrap_or_default().every_place
    }

    async fn admit(&self, admission: &Admission<Vec<u8>>, selection: &rtdb_typed::interest::Selection) -> Outcome<()> {
        if selection.table.name == "undefined" {
            return Err(proto::refusal::Reason::UnknownTable(proto::refusal::UnknownTable { table: None }));
        }
        let grant = self.grants.lock().unwrap().get(&admission.authority).copied().unwrap_or_default();
        if selection.every_place() && !grant.every_place {
            return Err(proto::refusal::Reason::Unauthorized(Default::default()));
        }
        Ok(())
    }

    async fn admit_witness(
        &self, _: &Admission<Vec<u8>>, _: &[u8], positioned: bool, _: &ReadReport,
    ) -> Outcome<WatchedWitness> {
        use rtdb_index_witness::witness::{DerivedFootprint, WitnessEvidence};
        use rtdb_typed::{filter::{ValidSelect, WitnessSelection}, interest::WitnessInterest, model::TableName};
        use rtdb_value::{coord::{Cut, TimedCut}, timestamp::Timestamp};

        if self.witness_invalidated_at.is_none() {
            return Err(proto::refusal::Reason::InvalidReadWitness(Default::default()));
        }
        let selection = WitnessSelection {
            table: TableName::new("app", "items").unwrap(),
            places: std::collections::BTreeSet::from([b"home".to_vec()]),
            families: std::collections::BTreeSet::new(), valid: ValidSelect::All,
        };
        let cut = TimedCut { basis: Cut::new(DATABASE, 1), system_time: Timestamp(10) };
        let evidence = WitnessEvidence::new(
            cut, 0, &ScopeFilter::Unrestricted, selection, DerivedFootprint::place_selection(), Timestamp(10),
        );
        let keys = rtdb_keys::lineage::LineageKeys::derive(&[7; 32]).unwrap();
        Ok(WatchedWitness::new(WitnessInterest::new(evidence, None, positioned), &keys))
    }

    async fn admit_keyed(
        &self, admission: &Admission<Vec<u8>>, rows: &rtdb_adapter_api::typed::changes::keyed::KeyedRows,
        after: rtdb_typed::changes::WriterChangeCursor,
    ) -> Outcome<rtdb_typed::changes::lanes::Lane<rtdb_typed::changes::WriterChangeCursor>> {
        let lane = self.keyed_lane.as_ref().filter(|lane| after <= lane.retained_after()
            && rows.binding.is_some_and(|(_, guard)| lane.guard() == guard))
            .ok_or(proto::refusal::Reason::Unindexed(proto::Empty {}))?;
        self.admit(admission, &rows.selection).await?;
        Ok(lane.clone())
    }

    async fn admit_held_witness(
        &self, _: &Admission<Vec<u8>>, _: &[u8], _: Option<&[u8]>, _: bool, _: &mut rtdb_budget::memory::MemoryReservation, _: &ReadReport,
    ) -> Outcome<WatchedWitness> {
        Err(proto::refusal::Reason::InvalidReadWitness(Default::default()))
    }

    async fn admit_indexed_selection(
        &self, _: &Admission<Vec<u8>>, _: rtdb_typed::interest::IndexedSelection, _: u64, _: bool,
        _: &mut rtdb_budget::memory::MemoryReservation, _: &ReadReport,
    ) -> Outcome<WatchedWitness> {
        Err(proto::refusal::Reason::InvalidReadWitness(Default::default()))
    }

    async fn page(&self, read: change_feed::FeedRead<'_, Vec<u8>>) -> Outcome<change_feed::FeedPage> {
        let lapsed = read.interests.authorities_lapsed(|chain| async move {
            if self.revoked.lock().unwrap().contains(chain) {
                Err(proto::refusal::Reason::Forbidden(proto::Empty {}))
            } else {
                Ok(())
            }
        }).await;
        if !lapsed.is_empty() {
            return Ok(change_feed::FeedPage::AuthorityLapsed(lapsed));
        }
        self.reads.lock().unwrap().push((read.after, read.interests.len()));
        self.opened.lock().unwrap().push(read.holds_nothing_at);
        if let Some(reason) = self.refused.clone() {
            return Err(reason);
        }
        if let Some((cap, at)) = self.restored {
            return Ok(change_feed::FeedPage::Read(
                Cleared::fixture(RowChangeResponse::Restored { cap, at, cap_time_micros: Some(5) }), Default::default(),
                rtdb_auth::AnswerRelease::for_configured_read(),
            ));
        }
        let head = *self.head.borrow();
        let head = read.open.through.map_or(head, |limit| head.min(limit));
        let table = rtdb_adapter_api::typed::selection(&items_selection()).unwrap().table;
        let events = read.interests.reading(&table, b"home", None).map(|(interest, ..)| proto::RowEvent {
            transition: None,
            replaced: 0,
            rows_named_later: false,
            interest: Some(interest),
            table: Some(items()),
            place: Bytes::from_static(b"home"),
            id: Bytes::from_static(b"a"),
            event: Some(proto::row_event::Event::Touched(proto::Empty {})),
            before: Vec::new(),
            writer_receipt: Some(proto::ChangeWriterReceipt {
                write_admission: None,
                commit: Some(proto::Cut { database_id: to_wire(read.open.database), position: Some(head), time_micros: None }),
                event_key: Bytes::from_static(&[7; 32]),
            }),
        }).collect::<Vec<_>>();
        let groups = if head > read.after && !events.is_empty() {
            vec![proto::RowChangeGroup { at: Some(head), events }]
        } else {
            vec![]
        };
        Ok(change_feed::FeedPage::Read(Cleared::fixture(RowChangeResponse::Page(proto::RowChangePage {
            edep_evidence: None,
            certificate: read.open.through.map(|_| proto::CutCertificate { version: head, ..Default::default() }),
            frame: None, owner_complete_through: None,
            after: read.after, through: Some(cut(head)), groups, rows: Vec::new(), sealed: None,
            after_event: None, through_event: None,
            range_completeness: Vec::new(), inherited: None, left_out: None,
        })), self.witness_advances(read.interests, head), rtdb_auth::AnswerRelease::for_configured_read()))
    }

    async fn advanced(&self, read: change_feed::FeedRead<'_, Self::Authority>, _witnessed: Option<u64>) -> Outcome<()> {
        let mut head = self.head.subscribe();
        head.wait_for(|head| *head > read.after).await.map(|_| ()).map_err(|_| proto::refusal::Reason::Unavailable(proto::Empty {}))
    }

    async fn lapse(&self, at: WallTime) {
        let mut now = self.now.subscribe();
        let _ = now.wait_for(|now| *now >= at.as_micros()).await;
    }

    async fn floor_raised(&self, observed: u64) -> Outcome<u64> {
        let mut floor = self.floor.subscribe();
        floor.wait_for(|floor| *floor > observed).await.map(|floor| *floor)
            .map_err(|_| proto::refusal::Reason::Unavailable(proto::Empty {}))
    }

    async fn applied_head(&self) -> Outcome<u64> { Ok(*self.head.borrow()) }

    async fn floors(&self) -> Outcome<Option<proto::RestorableFloors>> { Ok(self.floors.lock().unwrap().clone()) }

    /// The interests whose chain reads the floors; sealed with the marker `sealed`.
    async fn floors_for(
        &self, floors: &mut proto::RestorableFloors, interests: &crate::protocol::interests::InterestIndex<Vec<u8>>,
    ) -> Option<(Vec<u64>, AnswerRelease)> {
        let grants = self.grants.lock().unwrap();
        let mut admitted = interests.active_authorities()
            .filter(|(_, chain, _)| grants.get(*chain).is_some_and(|grant| grant.reads_floors))
            .flat_map(|(_, _, ids)| ids.iter().copied()).collect::<Vec<_>>();
        admitted.sort_unstable();
        if admitted.is_empty() { return None; }
        floors.seal = Bytes::from_static(b"sealed");
        Some((admitted, AnswerRelease::for_configured_read()))
    }

    async fn retained_floor(&self) -> Outcome<Option<proto::RetainedFloor>> {
        Ok(self.retained.borrow().clone())
    }

    async fn retained_floor_advanced(&self, observed: u64) -> Outcome<proto::RetainedFloor> {
        let mut retained = self.retained.subscribe();
        let next = retained.wait_for(|floor| floor.as_ref().is_some_and(|floor| floor.collected_before > observed)).await
            .map_err(|_| proto::refusal::Reason::Unavailable(proto::Empty {}))?;
        Ok(next.as_ref().unwrap().clone())
    }

    async fn retained_floor_for(
        &self, retained: &mut proto::RetainedFloor, interests: &crate::protocol::interests::InterestIndex<Vec<u8>>,
        registered: Option<u64>,
    ) -> Option<(Vec<u64>, AnswerRelease)> {
        let grants = self.grants.lock().unwrap();
        let mut admitted = interests.active_authorities()
            .filter(|(_, chain, _)| grants.get(*chain).is_some_and(|grant| grant.reads_floors))
            .flat_map(|(_, _, ids)| ids.iter().copied())
            .filter(|id| registered.is_none_or(|registered| registered == *id)).collect::<Vec<_>>();
        admitted.sort_unstable();
        if admitted.is_empty() { return None; }
        retained.seal = Bytes::from_static(b"sealed-retained");
        Some((admitted, AnswerRelease::for_configured_read()))
    }
}

/// The floors of a database restored in place once, at 7 keeping through 5: the live incarnation the restore opened
/// at `live`, and the birth incarnation it retired at `retired`, under the database's own floor `database`.
fn restored_floors(database: u64, live: u64, retired: u64) -> proto::RestorableFloors {
    use proto::incarnation::Opened;
    proto::RestorableFloors {
        head_version: database + 1,
        database_floor: Some(cut(database)),
        incarnations: vec![
            proto::IncarnationFloor {
                incarnation: Some(proto::Incarnation { opened: Some(Opened::RestoredAt(7)) }), retired: None, floor: Some(cut(live)),
            },
            proto::IncarnationFloor {
                incarnation: Some(proto::Incarnation { opened: Some(Opened::Birth(proto::Empty {})) }),
                retired: Some(proto::Retirement { marker: 7, marker_version: None, cap: Some(cut(5)) }),
                floor: Some(cut(retired)),
            },
        ],
        targets: if live < database { vec![Bytes::from_static(&[8; 16])] } else { Vec::new() },
        seal: Bytes::new(),
    }
}

fn sealed(floors: proto::RestorableFloors) -> proto::RestorableFloors {
    proto::RestorableFloors { seal: Bytes::from_static(b"sealed"), ..floors }
}

type FeedCommands = futures::channel::mpsc::UnboundedSender<Result<proto::ChangesCommand, Status>>;
type FeedReplies = BoxStream<'static, Result<proto::ChangesReply, Status>>;

fn feed_open(after: u64) -> proto::ChangesOpen {
    proto::ChangesOpen { database_id: Bytes::from_static(&DATABASE), after, until: Some(proto::changes_open::Until::Live(proto::Empty {})), ..Default::default() }
}

/// A feed on `backend` opened by `open`, its interests charged to a budget of `memory` bytes.
fn open_feed(backend: &FeedBackend, open: proto::ChangesOpen, memory: usize) -> (FeedCommands, FeedReplies) {
    let (commands, received) = futures::channel::mpsc::unbounded();
    let open = DecodedChangesOpen::try_from(&open).unwrap();
    // Most wire tests follow selections under the same configured credential.
    register_authority(&commands, 0, b"");
    let replies = verbs::change_feed(BOUND, open, Arc::new(backend.clone()), received, rtdb_budget::memory::MemoryBudget::new(memory))
        .flat_map(|frame| futures::stream::iter(match frame {
            Ok(change_feed::FeedFrame::Control(reply)) => {
                assert!(!change_feed::answers(&reply));
                vec![Ok(reply)]
            }
            Ok(change_feed::FeedFrame::Released(replies, _)) => {
                let (replies, _) = replies.split();
                assert!(replies.iter().all(change_feed::answers));
                replies.into_iter().map(Ok).collect()
            }
            Err(status) => vec![Err(status)],
        }))
        .filter(|reply| std::future::ready(!matches!(reply.as_ref().ok().and_then(|reply| reply.outcome.as_ref()),
            Some(proto::changes_reply::Outcome::AuthorityRegistered(registered)) if registered.handle == 0)))
        .boxed();
    (commands, replies)
}

fn register(commands: &FeedCommands, id: u64, selection: proto::Selection) { register_as(commands, id, selection, 0) }

fn register_as(commands: &FeedCommands, id: u64, selection: proto::Selection, handle: u64) {
    let registration = proto::RegisterInterest {
        interest: Some(proto::Interest { id: Some(id), target: Some(proto::interest::Target::Selection(selection)) }),
        authority_handle: Some(handle),
    };
    commands.unbounded_send(Ok(proto::ChangesCommand { command: Some(proto::changes_command::Command::RegisterInterest(registration)) })).unwrap();
}

fn credential(chain: &[u8]) -> proto::InterestAuthority {
    proto::InterestAuthority { capability_chain: Bytes::copy_from_slice(chain), writer_epoch: None }
}

fn register_authority(commands: &FeedCommands, handle: u64, chain: &[u8]) {
    commands.unbounded_send(Ok(rtdb_adapter_api::typed::changes::register_authority(handle, credential(chain)))).unwrap();
}

async fn admit_test_authority(commands: &FeedCommands, replies: &mut FeedReplies, handle: u64, chain: &[u8]) {
    register_authority(commands, handle, chain);
    assert!(matches!(next_outcome(replies).await,
        proto::changes_reply::Outcome::AuthorityRegistered(registered) if registered.handle == handle));
}

fn renew(commands: &FeedCommands, handle: u64, chain: &[u8]) {
    let renewal = proto::RenewAuthority { handle: Some(handle), credential: Some(credential(chain)) };
    commands.unbounded_send(Ok(proto::ChangesCommand { command: Some(proto::changes_command::Command::RenewAuthority(renewal)) })).unwrap();
}

fn every_item() -> proto::Selection { items_selection() }

fn unregister(commands: &FeedCommands, id: u64) {
    commands.unbounded_send(Ok(proto::ChangesCommand { command: Some(proto::changes_command::Command::Unregister(id)) })).unwrap();
}

fn at_home() -> proto::Selection {
    proto::Selection { places: vec![Bytes::from_static(b"home")], ..items_selection() }
}

async fn next_outcome(replies: &mut FeedReplies) -> proto::changes_reply::Outcome {
    let reply = replies.next().await.expect("a reply").expect("no transport error");
    assert_eq!(reply.database_id.as_ref(), &DATABASE);
    reply.outcome.expect("an outcome")
}

#[test]
fn positioned_change_reply_checks_delivery_count_and_shared_image_bytes() {
    use rtdb_adapter_api::typed::{changes::encoded_fields_len, rows};
    use rtdb_typed::model::{Row, TableDef, ValidTime};

    let selection = rtdb_adapter_api::typed::selection(&at_home()).unwrap();
    let definition = TableDef {
        table: selection.table.clone(), columns: Vec::new(), indexes: Vec::new(),
        valid_mode: false.into(), expires: false, place_by: None,
        domain: None,
    };
    let mut interests = InterestIndex::default();
    for id in [1, 2] {
        let admission = crate::protocol::interests::Admission::request(ScopeFilter::Unrestricted);
        assert!(interests.register_authority(id, admission, None));
        interests.register(id, selection.clone(), id, None).unwrap();
    }
    let event = proto::RowEvent {
        transition: None,
        replaced: 0,
        rows_named_later: false,
        interest: Some(1), table: Some(items()), place: Bytes::from_static(b"home"), id: Bytes::from_static(b"a"),
        event: Some(proto::row_event::Event::Put(0)), before: vec![0],
        writer_receipt: Some(proto::ChangeWriterReceipt {
            write_admission: None,
            commit: Some(cut(1)), event_key: Bytes::from_static(&[7; 32]),
        }),
    };
    let row = Row {
        place: b"home".to_vec(), id: b"a".to_vec(), valid: ValidTime::ALWAYS,
        units: Default::default(), expires: None, columns: Default::default(),
    };
    let mut page = proto::RowChangePage {
        through: Some(cut(1)),
        groups: vec![proto::RowChangeGroup { at: Some(1), events: vec![event.clone(), event] }],
        rows: vec![proto::ChangeImages { table: Some(items()), arrow_ipc: rows::encode(&definition, &[row], None).unwrap(), projected: false }],
        ..Default::default()
    };
    let bytes = u32::try_from(encoded_fields_len(&page.groups, &page.rows)).unwrap();
    let open = |limit_bytes| DecodedChangesOpen::try_from(&proto::ChangesOpen {
        event_pages: Some(proto::ChangePageOptions { limit_events: 1, limit_bytes, after: None }),
        ..feed_open(0)
    }).unwrap();
    data::change_page(&page, &open(bytes), 0, None, &interests).unwrap();
    data::change_page(&page, &open(bytes - 1), 0, None, &interests).unwrap();

    page.groups[0].events[1].interest = None;
    assert!(data::change_page(&page, &open(0), 0, None, &interests).is_err(), "an event names its interest");
    page.groups[0].events[1].interest = Some(2);
    assert!(data::change_page(&page, &open(0), 0, None, &interests).is_err());
    let open_two = DecodedChangesOpen::try_from(&proto::ChangesOpen {
        event_pages: Some(proto::ChangePageOptions { limit_events: 2, limit_bytes: bytes - 1, after: None }),
        ..feed_open(0)
    }).unwrap();
    assert!(data::change_page(&page, &open_two, 0, None, &interests).is_err());
}

#[tokio::test(start_paused = true)]
async fn pinned_changes_warn_while_idle_and_move_only_on_a_delivered_acknowledgement() {
    use proto::{changes_command::Command, changes_reply::Outcome};
    use rtdb_history::history_pin::{CURSOR_PIN_MAX_LIFETIME, CURSOR_PIN_NOTICE, CursorPinCommand};
    use rtdb_value::coord::Version;

    let backend = FeedBackend::at(4);
    let (commands, mut replies) = open_feed(&backend, proto::ChangesOpen { cursor_pin_id: Some(23), cursor_account: Some(proto::PinAccount { holder: Bytes::from_static(b"reader"), quota: Some(2) }), ..feed_open(1) }, 1 << 20);
    let Outcome::CursorPinned(pinned) = next_outcome(&mut replies).await else { panic!("pin admission"); };
    assert_eq!(pinned.cursor.unwrap().position, Some(1));
    register(&commands, 1, at_home());
    assert!(matches!(next_outcome(&mut replies).await, Outcome::Registered(_)));
    let Outcome::Page(page) = next_outcome(&mut replies).await else { panic!("a delivered page"); };
    assert_eq!(*backend.pin_commands.lock().unwrap(), [(23, CursorPinCommand::Enroll { after: Version(1), account: Some(rtdb_history::history_pin::PinAccount::of(b"reader", 2)) })]);

    let cursor = proto::ChangeCursor { position: page.through.unwrap().position, event: page.through_event };
    let ack = |cursor| Ok(proto::ChangesCommand { command: Some(Command::AcknowledgeCursor(cursor)) });
    commands.unbounded_send(ack(cursor.clone())).unwrap();
    assert_eq!(next_outcome(&mut replies).await, Outcome::CursorAcknowledged(cursor.clone()));
    assert_eq!(backend.pin_commands.lock().unwrap()[1], (23, CursorPinCommand::Acknowledge {
        enrollment: Version(12), after: Version(cursor.position.unwrap()),
    }));

    tokio::time::advance(CURSOR_PIN_MAX_LIFETIME - CURSOR_PIN_NOTICE).await;
    let Outcome::CursorPinLapsing(notice) = next_outcome(&mut replies).await else { panic!("a typed pre-lapse notice"); };
    assert_eq!(notice.cursor, Some(cursor));
    assert_eq!(notice.expires_at_micros, pinned.expires_at_micros);

    commands.unbounded_send(ack(proto::ChangeCursor { position: Some(5), event: None })).unwrap();
    assert_eq!(replies.next().await.unwrap().unwrap_err().code(), tonic::Code::InvalidArgument);
    assert_eq!(backend.pin_commands.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn a_refusal_that_ends_a_feed_denies_no_pin_that_the_feed_holds() {
    use proto::{changes_reply::Outcome, refusal::Effect};

    for (cursor_pin_id, expected) in [(None, Effect::NotApplied), (Some(23), Effect::MayHaveApplied)] {
        let mut backend = FeedBackend::at(9);
        backend.refused = Some(proto::refusal::Reason::CursorExpired(proto::refusal::CursorExpired { end: Some(proto::refusal::cursor_expired::End::Cut(cut(42))), restores: None }));
        let (commands, mut replies) = open_feed(&backend, proto::ChangesOpen { cursor_pin_id, ..feed_open(5) }, 1 << 20);
        if cursor_pin_id.is_some() {
            assert!(matches!(next_outcome(&mut replies).await, Outcome::CursorPinned(_)));
        }
        register(&commands, 1, at_home());
        assert!(matches!(next_outcome(&mut replies).await, Outcome::Registered(_)));
        let Outcome::Refusal(refusal) = next_outcome(&mut replies).await else { panic!("the page is refused") };
        assert_eq!(refusal.effect(), expected);
        assert!(matches!(refusal.reason, Some(proto::refusal::Reason::CursorExpired(_))));
    }
}

#[tokio::test]
async fn an_interest_registers_at_the_feed_position_and_its_page_names_it() {
    use proto::changes_reply::Outcome;

    let backend = FeedBackend::at(4);
    let (commands, mut replies) = open_feed(&backend, feed_open(2), 1 << 20);
    register(&commands, 11, at_home());
    assert_eq!(next_outcome(&mut replies).await, Outcome::Registered(proto::InterestRegistered { id: 11, after: 2, lapses_at_micros: None, after_event: None, lane_cursor: None }));
    let Outcome::Page(page) = next_outcome(&mut replies).await else { panic!("expected a page") };
    assert_eq!((page.after, page.through), (2, Some(cut(4))));
    assert_eq!(page.groups.len(), 1);
    assert_eq!(page.groups[0].events.iter().map(|event| event.interest.unwrap()).collect::<Vec<_>>(), [11]);
    assert!(poll!(replies.next()).is_pending());
    assert_eq!(backend.reads(), [(2, 1)]);
}

#[tokio::test]
async fn a_feed_page_leaves_under_its_release_and_every_other_reply_as_control() {
    use proto::changes_reply::Outcome;

    let backend = FeedBackend::at(4);
    let (commands, received) = futures::channel::mpsc::unbounded();
    let open = DecodedChangesOpen::try_from(&feed_open(2)).unwrap();
    register_authority(&commands, 0, b"");
    let mut frames = verbs::change_feed(BOUND, open, Arc::new(backend.clone()), received, rtdb_budget::memory::MemoryBudget::new(1 << 20));
    let Some(Ok(change_feed::FeedFrame::Control(authority))) = frames.next().await else { panic!("the authority registers as control") };
    assert!(matches!(authority.outcome, Some(Outcome::AuthorityRegistered(_))));
    register(&commands, 11, at_home());
    let Some(Ok(change_feed::FeedFrame::Control(registered))) = frames.next().await else { panic!("the interest registers as control") };
    assert!(matches!(registered.outcome, Some(Outcome::Registered(_))));
    let Some(Ok(change_feed::FeedFrame::Released(page, _))) = frames.next().await else { panic!("the page leaves under its release") };
    let (page, _) = page.split();
    assert!(matches!(page.as_slice(), [proto::ChangesReply { outcome: Some(Outcome::Page(_)), .. }]));
    assert!(page.iter().all(change_feed::answers));
    assert!(!change_feed::answers(&registered));
}

#[tokio::test]
async fn a_keyed_wire_interest_never_admits_an_ordinary_selection() {
    use proto::{changes_command::Command, changes_reply::Outcome, interest::Target, refusal::Reason};

    let backend = FeedBackend::at(4);
    let open = proto::ChangesOpen { event_pages: Some(proto::ChangePageOptions::default()), ..feed_open(2) };
    let (commands, mut replies) = open_feed(&backend, open, 1 << 20);
    let rows = proto::interest::KeyedRows {
        table: at_home().table,
        place: Bytes::from_static(b"home"),
        key: Some(proto::ChangeKeySelector { by: Some(proto::change_key_selector::By::RowId(proto::Empty {})) }),
        lane_range: Some(proto::CoordinateRange { start: Some(17), end: 100 }),
        ..Default::default()
    };
    commands.unbounded_send(Ok(proto::ChangesCommand { command: Some(Command::RegisterInterest(proto::RegisterInterest {
        interest: Some(proto::Interest { id: Some(11), target: Some(Target::KeyedRows(rows)) }), authority_handle: Some(0),
    })) })).unwrap();
    let Outcome::InterestRefused(refused) = next_outcome(&mut replies).await else { panic!("expected a keyed refusal") };
    assert_eq!(refused.id, 11);
    assert!(matches!(refused.refusal.unwrap().reason, Some(Reason::Unindexed(_))));
    assert!(backend.reads().is_empty());
}

#[tokio::test]
async fn a_feed_opened_empty_keeps_its_opening_head_and_follows_rows_alone() {
    use proto::{changes_command::Command, changes_reply::Outcome, interest::Target, refusal::Reason};

    let backend = FeedBackend::at(4);
    let (commands, mut replies) = open_feed(&backend, proto::ChangesOpen { holds_nothing: true, ..feed_open(2) }, 1 << 20);
    let register = |id, target| commands.unbounded_send(Ok(proto::ChangesCommand {
        command: Some(Command::RegisterInterest(proto::RegisterInterest {
            interest: Some(proto::Interest { id: Some(id), target: Some(target) }), authority_handle: Some(0),
        })),
    })).unwrap();
    register(21, Target::HeldAnswer(Bytes::from_static(b"held")));
    let Outcome::InterestRefused(refused) = next_outcome(&mut replies).await else { panic!("a held answer is something held") };
    assert_eq!(refused.id, 21);
    assert!(matches!(refusal_of(refused.refusal), Reason::InvalidRequest(_)));
    register(22, Target::Selection(at_home()));
    assert!(matches!(next_outcome(&mut replies).await, Outcome::Registered(_)));
    assert!(matches!(next_outcome(&mut replies).await, Outcome::Page(_)));
    backend.head.send_replace(6);
    assert!(matches!(next_outcome(&mut replies).await, Outcome::Page(_)));
    let opened = backend.opened.lock().unwrap().clone();
    assert!(opened.len() > 1 && opened.iter().all(|head| *head == Some(4)), "the opening head stays that of the opening: {opened:?}");
}

#[tokio::test]
async fn a_bound_keyed_registration_returns_its_guard_and_complete_constituent_frontier() {
    use proto::{changes_command::Command, changes_reply::Outcome, interest::Target};
    use rtdb_typed::changes::{WriterChangeCursor, lanes::Lane};
    use rtdb_value::{coord::Version};
    use rtdb_domain::{cell::KeyHashRange};

    let range = KeyHashRange::new(17, 100).unwrap();
    let lane = Lane::uniform(range, WriterChangeCursor::commit(Version(2)), Version(3));
    let backend = FeedBackend { keyed_lane: Some(lane.clone()), ..FeedBackend::at(4) };
    let open = proto::ChangesOpen { event_pages: Some(proto::ChangePageOptions::default()), ..feed_open(2) };
    let (commands, mut replies) = open_feed(&backend, open, 1 << 20);
    let selection = proto::interest::KeyedRows {
        table: at_home().table,
        place: Bytes::from_static(b"home"),
        key: Some(proto::ChangeKeySelector { by: Some(proto::change_key_selector::By::RowId(proto::Empty {})) }),
        lane_range: Some(proto::CoordinateRange { start: Some(17), end: 100 }),
        reaction: uuid::Uuid::from_u128(1).as_bytes().to_vec().into(),
        lane: Some(proto::ReactionLaneGuard { start: Some(17), layout_generation: Some(3), revised_at: Some(3) }),
        ..Default::default()
    };
    commands.unbounded_send(Ok(proto::ChangesCommand { command: Some(Command::RegisterInterest(proto::RegisterInterest {
        interest: Some(proto::Interest { id: Some(11), target: Some(Target::KeyedRows(selection)) }), authority_handle: Some(0),
    })) })).unwrap();
    let Outcome::Registered(registered) = next_outcome(&mut replies).await else { panic!("expected an admitted lane") };
    assert_eq!(registered.id, 11);
    assert_eq!(registered.after, 2);
    assert_eq!(registered.lane_cursor, Some(rtdb_adapter_api::typed::changes::keyed::lane_cursor_to_wire(&lane, 11)));
}

#[tokio::test]
async fn a_held_answer_interest_gets_a_typed_refusal_for_an_unredeemable_handle() {
    use proto::{changes_command::Command, changes_reply::Outcome, interest::Target, refusal::Reason};

    let backend = FeedBackend::at(0);
    let (commands, mut replies) = open_feed(&backend, feed_open(0), 1 << 20);
    let interest = proto::Interest { id: Some(21), target: Some(Target::HeldAnswer(Bytes::from_static(b"lapsed"))) };
    assert!(SealedInterests::decode(std::slice::from_ref(&interest)).is_err());
    commands.unbounded_send(Ok(proto::ChangesCommand {
        command: Some(Command::RegisterInterest(proto::RegisterInterest { interest: Some(interest), authority_handle: Some(0) })),
    })).unwrap();
    let Outcome::InterestRefused(proto::InterestRefused { id: 21, refusal }) = next_outcome(&mut replies).await else {
        panic!("expected a refusal for the held answer");
    };
    assert!(matches!(refusal_of(refusal), Reason::InvalidReadWitness(_)));
    assert!(backend.reads().is_empty());
}

#[tokio::test]
async fn an_ended_handle_refuses_its_interest_and_the_feed_admits_the_others() {
    use proto::{changes_command::Command, changes_reply::Outcome, interest::Target, refusal::Reason};

    let backend = FeedBackend::at(0);
    let (commands, mut replies) = open_feed(&backend, feed_open(0), 1 << 20);
    for (id, target) in [
        (1, Target::Selection(at_home())), (2, Target::HeldAnswer(Bytes::from_static(b"ended"))), (3, Target::Selection(at_home())),
    ] {
        commands.unbounded_send(Ok(proto::ChangesCommand {
            command: Some(Command::RegisterInterest(proto::RegisterInterest {
                interest: Some(proto::Interest { id: Some(id), target: Some(target) }), authority_handle: Some(0),
            })),
        })).unwrap();
    }
    let mut admitted = Vec::new();
    let mut refused = Vec::new();
    while admitted.len() + refused.len() < 3 {
        match next_outcome(&mut replies).await {
            Outcome::Registered(registered) => admitted.push(registered.id),
            Outcome::InterestRefused(proto::InterestRefused { id, refusal }) => {
                assert!(matches!(refusal_of(refusal), Reason::InvalidReadWitness(_)));
                refused.push(id);
            }
            Outcome::Refusal(refusal) => panic!("the feed ended: {refusal:?}"),
            _ => {}
        }
    }
    assert_eq!((admitted, refused), (vec![1, 3], vec![2]));
}

#[tokio::test]
async fn a_feed_holds_far_more_than_sixty_four_interests_and_matches_each_by_place() {
    use proto::changes_reply::Outcome;

    let backend = FeedBackend::at(0);
    let (commands, mut replies) = open_feed(&backend, feed_open(0), 1 << 24);
    for id in 0..1000u64 {
        let place = if id % 100 == 0 { Bytes::from_static(b"home") } else { Bytes::copy_from_slice(&id.to_be_bytes()) };
        register(&commands, id, proto::Selection { places: vec![place], ..items_selection() });
    }
    for id in 0..1000u64 {
        assert_eq!(next_outcome(&mut replies).await, Outcome::Registered(proto::InterestRegistered { id, after: 0, lapses_at_micros: None, after_event: None, lane_cursor: None }));
    }
    backend.head.send_replace(9);
    let Outcome::Page(page) = next_outcome(&mut replies).await else { panic!("expected a page") };
    assert_eq!(page.through, Some(cut(9)));
    let matched = page.groups[0].events.iter().map(|event| event.interest.unwrap()).collect::<Vec<_>>();
    assert_eq!(matched, (0..10).map(|id| id * 100).collect::<Vec<_>>(), "only the interests reading the touched place");
}

#[tokio::test]
async fn a_feed_waits_for_an_advance_and_reads_only_after_its_position() {
    use proto::changes_reply::Outcome;

    let backend = FeedBackend::at(3);
    let (commands, mut replies) = open_feed(&backend, feed_open(3), 1 << 20);
    register(&commands, 1, at_home());
    assert_eq!(next_outcome(&mut replies).await, Outcome::Registered(proto::InterestRegistered { id: 1, after: 3, lapses_at_micros: None, after_event: None, lane_cursor: None }));
    assert!(poll!(replies.next()).is_pending(), "nothing after the head: the feed waits");
    backend.head.send_replace(5);
    let Outcome::Page(page) = next_outcome(&mut replies).await else { panic!("expected a page") };
    assert_eq!((page.after, page.through), (3, Some(cut(5))));
    backend.head.send_replace(8);
    let Outcome::Page(page) = next_outcome(&mut replies).await else { panic!("expected a page") };
    assert_eq!((page.after, page.through), (5, Some(cut(8))), "each page starts where the last one ended");
    assert!(backend.reads().iter().all(|(after, _)| [3, 5, 8].contains(after)), "no read goes back to the open's cursor");
}

#[tokio::test]
async fn a_bounded_feed_waits_then_certifies_the_exact_limit_and_closes() {
    use proto::changes_reply::Outcome;

    let backend = FeedBackend::at(3);
    let open = proto::ChangesOpen { until: Some(proto::changes_open::Until::of(Some(5))), ..feed_open(3) };
    let (commands, mut replies) = open_feed(&backend, open, 1 << 20);
    register(&commands, 1, at_home());
    assert!(matches!(next_outcome(&mut replies).await, Outcome::Registered(_)));
    assert!(poll!(replies.next()).is_pending());
    backend.head.send_replace(8);
    let Outcome::Page(page) = next_outcome(&mut replies).await else { panic!("expected the final page") };
    assert_eq!((page.after, page.through), (3, Some(cut(5))));
    assert_eq!(page.certificate.unwrap().version, 5);
    assert!(matches!(poll!(replies.next()), std::task::Poll::Ready(None)));
}

#[test]
fn pending_invalidations_preserve_equal_positions_cancel_and_deliver_in_observation_order() {
    let mut pending = PendingInvalidations::default();
    let reply = |id, at| proto::WitnessInvalidated { drains_rows: None, id, observed: Some(cut(at)), edep_evidence: None };
    for (id, at) in [(7, 3), (2, 4), (5, 4), (6, 8), (1, 4)] {
        pending.insert(at, reply(id, at));
    }
    assert_eq!(pending.through(), Some(8));
    pending.keep(|id| id != 6);
    assert_eq!(pending.through(), Some(4));
    assert!(pending.drain(|_, at| at < 3).is_empty());
    pending.keep(|id| id != 5);
    pending.insert(7, reply(5, 7));
    assert_eq!(pending.drain(|_, at| at <= 4).into_keys().collect::<Vec<_>>(), [(3, 7), (4, 1), (4, 2)]);
    assert_eq!(pending.through(), Some(7));
    assert_eq!(pending.drain(|_, _| true), BTreeMap::from([((7, 5), reply(5, 7))]));
    assert_eq!(pending.through(), None);
}

#[tokio::test]
async fn a_bounded_feed_delivers_a_witness_invalidation_observed_at_its_limit_before_closing() {
    use proto::changes_reply::Outcome;

    let backend = FeedBackend { witness_invalidated_at: Some(5), ..FeedBackend::at(3) };
    let open = proto::ChangesOpen { until: Some(proto::changes_open::Until::of(Some(5))), ..feed_open(3) };
    let (commands, mut replies) = open_feed(&backend, open, 1 << 20);
    let registration = proto::RegisterInterest {
        interest: Some(proto::Interest { id: Some(1), target: Some(proto::interest::Target::Witnessed(Bytes::from_static(b"sealed"))) }),
        authority_handle: Some(0),
    };
    commands.unbounded_send(Ok(proto::ChangesCommand { command: Some(proto::changes_command::Command::RegisterInterest(registration)) })).unwrap();
    assert!(matches!(next_outcome(&mut replies).await, Outcome::Registered(proto::InterestRegistered { id: 1, .. })));
    assert!(poll!(replies.next()).is_pending());
    backend.head.send_replace(8);
    let Outcome::Page(page) = next_outcome(&mut replies).await else { panic!("expected the final page") };
    assert_eq!((page.after, page.through), (3, Some(cut(5))));
    let Outcome::WitnessInvalidated(invalidated) = next_outcome(&mut replies).await else {
        panic!("the invalidation observed at the limit is delivered")
    };
    assert_eq!((invalidated.id, invalidated.observed, invalidated.drains_rows), (1, Some(cut(5)), Some(false)));
    assert!(matches!(poll!(replies.next()), std::task::Poll::Ready(None)));
}

#[test]
fn a_bounded_feed_refuses_a_page_past_the_limit_or_certified_below_it() {
    let open = DecodedChangesOpen::try_from(&proto::ChangesOpen { until: Some(proto::changes_open::Until::of(Some(5))), ..feed_open(3) }).unwrap();
    let interests = crate::protocol::interests::InterestIndex::<()>::default();
    let mut page = proto::RowChangePage {
        after: 3, through: Some(cut(5)),
        certificate: Some(proto::CutCertificate { version: 4, ..Default::default() }),
        ..Default::default()
    };
    assert!(super::data::change_page(&page, &open, 3, None, &interests).is_err());
    page.through = Some(cut(6));
    page.certificate.as_mut().unwrap().version = 6;
    assert!(super::data::change_page(&page, &open, 3, None, &interests).is_err());
}

#[tokio::test]
async fn a_feed_with_no_interest_reads_nothing_and_an_unregistered_interest_leaves_the_pages() {
    use proto::changes_reply::Outcome;

    let backend = FeedBackend::at(0);
    let (commands, mut replies) = open_feed(&backend, feed_open(0), 1 << 20);
    backend.head.send_replace(4);
    register(&commands, 1, at_home());
    register(&commands, 2, at_home());
    assert!(matches!(next_outcome(&mut replies).await, Outcome::Registered(_)));
    assert!(matches!(next_outcome(&mut replies).await, Outcome::Registered(_)));
    let Outcome::Page(page) = next_outcome(&mut replies).await else { panic!("expected a page") };
    assert_eq!(page.groups[0].events.len(), 2);
    unregister(&commands, 2);
    assert_eq!(next_outcome(&mut replies).await, Outcome::Unregistered(2));
    backend.head.send_replace(6);
    let Outcome::Page(page) = next_outcome(&mut replies).await else { panic!("expected a page") };
    assert_eq!(page.groups[0].events.iter().map(|event| event.interest.unwrap()).collect::<Vec<_>>(), [1]);
    unregister(&commands, 1);
    unregister(&commands, 1);
    assert_eq!(next_outcome(&mut replies).await, Outcome::Unregistered(1));
    assert_eq!(next_outcome(&mut replies).await, Outcome::Unregistered(1), "an id not live is acknowledged alike");
    let reads = backend.reads().len();
    backend.head.send_replace(9);
    assert!(poll!(replies.next()).is_pending());
    assert_eq!(backend.reads().len(), reads, "a feed with no interest reads nothing");
    drop(commands);
    assert!(replies.next().await.is_none(), "the client's half-close ends the feed");
}

#[tokio::test]
async fn a_refused_registration_leaves_the_feed_and_its_other_interests_live() {
    use proto::{changes_reply::Outcome, refusal::Reason};

    let refusal = |outcome| match outcome {
        Outcome::InterestRefused(proto::InterestRefused { refusal: Some(proto::Refusal { reason: Some(reason), .. }), .. }) => reason,
        other => panic!("expected a refused registration, got {other:?}"),
    };
    let backend = FeedBackend::at(0);
    // Room for two interests at home, not three.
    let (commands, mut replies) = open_feed(&backend, feed_open(0), 4 * 512 + 2 * 4 * (512 + 64));
    register(&commands, 1, at_home());
    assert!(matches!(next_outcome(&mut replies).await, Outcome::Registered(_)));
    register(&commands, 1, at_home());
    assert!(matches!(refusal(next_outcome(&mut replies).await), Reason::InvalidRequest(_)), "a live id");
    register(&commands, 2, proto::Selection { table: Some(proto::Table { schema: "app".into(), name: "undefined".into() }), ..Default::default() });
    assert!(matches!(refusal(next_outcome(&mut replies).await), Reason::UnknownTable(_)));
    register(&commands, 3, proto::Selection::default());
    assert!(matches!(refusal(next_outcome(&mut replies).await), Reason::InvalidRequest(_)), "a selection with no table");
    register(&commands, 4, at_home());
    assert!(matches!(next_outcome(&mut replies).await, Outcome::Registered(_)), "refused registrations released their charge");
    register(&commands, 5, at_home());
    let Reason::Overloaded(overloaded) = refusal(next_outcome(&mut replies).await) else { panic!("expected Overloaded") };
    assert_eq!(overloaded.dimension, proto::refusal::OverloadDimension::ChangeFeedBytes as i32);
    unregister(&commands, 1);
    assert_eq!(next_outcome(&mut replies).await, Outcome::Unregistered(1));
    register(&commands, 5, at_home());
    assert!(matches!(next_outcome(&mut replies).await, Outcome::Registered(_)), "unregistering released its charge");
}

#[tokio::test]
async fn a_feed_ends_at_a_refusal_or_a_restore_marker_and_a_second_open_is_invalid() {
    use proto::changes_reply::Outcome;

    let mut backend = FeedBackend::at(9);
    backend.restored = Some((3, 10));
    let (commands, mut replies) = open_feed(&backend, feed_open(5), 1 << 20);
    register(&commands, 1, at_home());
    assert!(matches!(next_outcome(&mut replies).await, Outcome::Registered(_)));
    assert_eq!(
        next_outcome(&mut replies).await,
        Outcome::Restored(proto::ChangesRestored { cap: Some(3), at: Some(10), cap_time_micros: Some(5) }),
        "a position in (cap, at) rebuilds from cap",
    );
    assert!(replies.next().await.is_none());

    let mut backend = FeedBackend::at(9);
    backend.restored = Some((6, 10));
    let (commands, mut replies) = open_feed(&backend, feed_open(5), 1 << 20);
    register(&commands, 1, at_home());
    next_outcome(&mut replies).await;
    let error = replies.next().await.unwrap().unwrap_err();
    assert_eq!((error.code(), error.message()), (tonic::Code::Internal, "invalid adapter changes restore position"));

    let mut backend = FeedBackend::at(9);
    backend.refused = Some(proto::refusal::Reason::CursorExpired(proto::refusal::CursorExpired { end: Some(proto::refusal::cursor_expired::End::Cut(cut(42))), restores: None }));
    let (commands, mut replies) = open_feed(&backend, feed_open(5), 1 << 20);
    register(&commands, 1, at_home());
    next_outcome(&mut replies).await;
    assert!(matches!(next_outcome(&mut replies).await, Outcome::Refusal(proto::Refusal { reason: Some(proto::refusal::Reason::CursorExpired(_)), .. })));
    assert!(replies.next().await.is_none());

    let backend = FeedBackend::at(0);
    let (commands, mut replies) = open_feed(&backend, feed_open(0), 1 << 20);
    commands.unbounded_send(Ok(proto::ChangesCommand { command: Some(proto::changes_command::Command::Open(feed_open(0))) })).unwrap();
    assert_eq!(replies.next().await.unwrap().unwrap_err().code(), tonic::Code::InvalidArgument);
}

#[tokio::test]
async fn a_feed_for_a_database_whose_name_was_rebound_is_gone() {
    let backend = FeedBackend::at(0);
    let open = proto::ChangesOpen { database_id: Bytes::from_static(&[19; 16]), ..feed_open(0) };
    let (_commands, mut replies) = open_feed(&backend, open, 1 << 20);
    assert!(matches!(
        next_outcome_of(&mut replies, &[19; 16]).await,
        proto::changes_reply::Outcome::Refusal(proto::Refusal {
            reason: Some(proto::refusal::Reason::Gone(proto::refusal::Gone { cause, rescope: Some(rescope), .. })),
            ..
        }) if cause == proto::refusal::GoneCause::Rebound as i32 && rescope.database_id.as_deref() == Some(&DATABASE[..])
    ));
    assert!(replies.next().await.is_none());
}

async fn next_outcome_of(replies: &mut FeedReplies, database: &[u8]) -> proto::changes_reply::Outcome {
    let reply = replies.next().await.expect("a reply").expect("no transport error");
    assert_eq!(reply.database_id.as_ref(), database);
    reply.outcome.expect("an outcome")
}

fn interests_of(page: &proto::RowChangePage) -> Vec<u64> {
    page.groups.iter().flat_map(|group| group.events.iter().map(|event| event.interest.unwrap())).collect()
}

fn refusal_of(refusal: Option<proto::Refusal>) -> proto::refusal::Reason {
    refusal.and_then(|refusal| refusal.reason).expect("a refusal reason")
}

#[tokio::test]
async fn two_interests_with_different_authority_on_one_stream_each_read_under_their_own() {
    use proto::{changes_reply::Outcome, refusal::Reason};

    let backend = FeedBackend::at(0);
    backend.grant(b"reader", Grant { every_place: false, lapses_at: None, reads_floors: false });
    backend.grant(b"writer", Grant { every_place: true, lapses_at: None, reads_floors: false });
    let (commands, mut replies) = open_feed(&backend, feed_open(0), 1 << 20);
    admit_test_authority(&commands, &mut replies, 1, b"reader").await;
    admit_test_authority(&commands, &mut replies, 2, b"writer").await;
    register_as(&commands, 1, at_home(), 1);
    register_as(&commands, 2, every_item(), 2);
    register_as(&commands, 3, every_item(), 1);
    assert!(matches!(next_outcome(&mut replies).await, Outcome::Registered(proto::InterestRegistered { id: 1, .. })));
    assert!(matches!(next_outcome(&mut replies).await, Outcome::Registered(proto::InterestRegistered { id: 2, .. })));
    let Outcome::InterestRefused(proto::InterestRefused { id: 3, refusal }) = next_outcome(&mut replies).await else {
        panic!("the reader's chain does not admit every place")
    };
    assert!(matches!(refusal_of(refusal), Reason::Unauthorized(_)));
    backend.head.send_replace(4);
    let Outcome::Page(page) = next_outcome(&mut replies).await else { panic!("expected a page") };
    assert_eq!(interests_of(&page), [1, 2]);
    backend.revoke(b"reader");
    backend.head.send_replace(6);
    let Outcome::Ended(proto::InterestEnded { id: 1, refusal }) = next_outcome(&mut replies).await else {
        panic!("the revoked reader's interest ends")
    };
    assert!(matches!(refusal_of(refusal), Reason::Forbidden(_)));
    assert!(matches!(next_outcome(&mut replies).await, Outcome::AuthorityEnded(ended) if ended.handle == 1));
    let Outcome::Page(page) = next_outcome(&mut replies).await else { panic!("expected a page") };
    assert_eq!((page.after, page.through.as_ref()), (4, Some(&cut(6))), "the page read again without it starts at the feed's position");
    assert_eq!(interests_of(&page), [2], "the writer's interest goes on under its own authority");
}

#[tokio::test]
async fn an_every_place_interest_is_admitted_by_its_own_chain_under_a_narrower_first_registration() {
    use proto::changes_reply::Outcome;

    let backend = FeedBackend::at(0);
    backend.grant(b"writer", Grant { every_place: true, lapses_at: None, reads_floors: false });
    let (commands, mut replies) = open_feed(&backend, feed_open(0), 1 << 20);
    admit_test_authority(&commands, &mut replies, 2, b"writer").await;
    register(&commands, 1, at_home());
    register_as(&commands, 2, every_item(), 2);
    assert!(matches!(next_outcome(&mut replies).await, Outcome::Registered(proto::InterestRegistered { id: 1, .. })));
    assert_eq!(next_outcome(&mut replies).await, Outcome::Registered(proto::InterestRegistered { id: 2, after: 0, lapses_at_micros: None, after_event: None, lane_cursor: None }));
    register(&commands, 3, every_item());
    let Outcome::InterestRefused(proto::InterestRefused { id: 3, refusal }) = next_outcome(&mut replies).await else {
        panic!("an interest without a chain of its own does not borrow another's")
    };
    assert!(matches!(refusal_of(refusal), proto::refusal::Reason::Unauthorized(_)));
}

#[tokio::test]
async fn a_lapsed_authority_ends_exactly_its_interests() {
    use proto::{changes_reply::Outcome, refusal::Reason};

    let backend = FeedBackend::at(0);
    backend.grant(b"short", Grant { every_place: false, lapses_at: Some(100), reads_floors: false });
    backend.grant(b"long", Grant { every_place: false, lapses_at: Some(1_000), reads_floors: false });
    let (commands, mut replies) = open_feed(&backend, feed_open(0), 1 << 20);
    admit_test_authority(&commands, &mut replies, 1, b"short").await;
    admit_test_authority(&commands, &mut replies, 2, b"long").await;
    register_as(&commands, 1, at_home(), 1);
    register_as(&commands, 2, at_home(), 2);
    assert_eq!(next_outcome(&mut replies).await, Outcome::Registered(proto::InterestRegistered { id: 1, after: 0, lapses_at_micros: Some(100), after_event: None, lane_cursor: None }));
    assert_eq!(next_outcome(&mut replies).await, Outcome::Registered(proto::InterestRegistered { id: 2, after: 0, lapses_at_micros: Some(1_000), after_event: None, lane_cursor: None }));
    register_as(&commands, 3, at_home(), 1);
    assert!(matches!(next_outcome(&mut replies).await, Outcome::Registered(proto::InterestRegistered { id: 3, .. })));
    backend.now.send_replace(99);
    assert!(poll!(replies.next()).is_pending(), "nothing lapses before its time");
    backend.now.send_replace(100);
    let Outcome::Ended(proto::InterestEnded { id: 1, refusal }) = next_outcome(&mut replies).await else {
        panic!("the lapsed interest ends")
    };
    assert!(matches!(refusal_of(refusal), Reason::Unauthorized(_)));
    assert!(matches!(next_outcome(&mut replies).await, Outcome::Ended(proto::InterestEnded { id: 3, .. })));
    assert!(matches!(next_outcome(&mut replies).await, Outcome::AuthorityEnded(proto::AuthorityEnded { handle: 1, .. })));
    backend.head.send_replace(3);
    let Outcome::Page(page) = next_outcome(&mut replies).await else { panic!("the feed goes on") };
    assert_eq!(interests_of(&page), [2]);
    unregister(&commands, 1);
    assert_eq!(next_outcome(&mut replies).await, Outcome::Unregistered(1), "the ended id is no longer live");
}

#[tokio::test]
async fn a_renewal_keeps_the_interest_and_the_feed_position() {
    use proto::{changes_reply::Outcome, refusal::Reason};

    let backend = FeedBackend::at(4);
    backend.grant(b"short", Grant { every_place: false, lapses_at: Some(100), reads_floors: false });
    backend.grant(b"long", Grant { every_place: false, lapses_at: Some(1_000), reads_floors: false });
    let (commands, mut replies) = open_feed(&backend, feed_open(2), 1 << 20);
    admit_test_authority(&commands, &mut replies, 1, b"short").await;
    register_as(&commands, 1, at_home(), 1);
    assert!(matches!(next_outcome(&mut replies).await, Outcome::Registered(proto::InterestRegistered { id: 1, after: 2, .. })));
    register_as(&commands, 2, at_home(), 1);
    assert!(matches!(next_outcome(&mut replies).await, Outcome::Registered(proto::InterestRegistered { id: 2, after: 2, .. })));
    let Outcome::Page(page) = next_outcome(&mut replies).await else { panic!("expected a page") };
    assert_eq!((page.after, page.through.as_ref(), interests_of(&page)), (2, Some(&cut(4)), vec![1, 2]));
    renew(&commands, 1, b"long");
    assert_eq!(next_outcome(&mut replies).await, Outcome::AuthorityRenewed(proto::AuthorityRenewed { handle: 1, lapses_at_micros: Some(1_000) }));
    renew(&commands, 1, b"unknown");
    let Outcome::AuthorityRefused(proto::AuthorityRefused { handle: 1, refusal }) = next_outcome(&mut replies).await else {
        panic!("a renewal under a chain that does not admit the interest is refused")
    };
    assert!(matches!(refusal_of(refusal), Reason::Unauthorized(_)));
    renew(&commands, 9, b"long");
    let Outcome::AuthorityRefused(proto::AuthorityRefused { handle: 9, refusal }) = next_outcome(&mut replies).await else {
        panic!("an id not live is not renewed")
    };
    assert!(matches!(refusal_of(refusal), Reason::InvalidRequest(_)));
    backend.now.send_replace(100);
    assert!(poll!(replies.next()).is_pending(), "the renewed interest no longer lapses at its first leaf's expiry");
    backend.head.send_replace(6);
    let Outcome::Page(page) = next_outcome(&mut replies).await else { panic!("expected a page") };
    assert_eq!((page.after, page.through.as_ref(), interests_of(&page)), (4, Some(&cut(6)), vec![1, 2]), "the renewed interest keeps the feed's position");
    assert!(backend.reads().iter().all(|(after, _)| [2, 4, 6].contains(after)), "no read goes back before the renewal");
    backend.now.send_replace(1_000);
    for id in [1, 2] {
        assert!(matches!(next_outcome(&mut replies).await, Outcome::Ended(ended) if ended.id == id));
    }
    assert!(matches!(next_outcome(&mut replies).await, Outcome::AuthorityEnded(ended) if ended.handle == 1));
}

#[tokio::test]
async fn an_interest_chain_past_its_byte_limit_is_refused_and_the_feed_goes_on() {
    use proto::{changes_reply::Outcome, refusal::Reason};

    let backend = FeedBackend::at(0);
    let (commands, mut replies) = open_feed(&backend, feed_open(0), 1 << 20);
    register_authority(&commands, 1, &vec![b'a'; rtdb_auth::MAX_CAPABILITY_CHAIN_HEADER_BYTES + 1]);
    let Outcome::AuthorityRefused(proto::AuthorityRefused { handle: 1, refusal }) = next_outcome(&mut replies).await else {
        panic!("expected a refused registration")
    };
    let Reason::LimitExceeded(exceeded) = refusal_of(refusal) else { panic!("expected LimitExceeded") };
    assert_eq!(exceeded.kind, proto::refusal::LimitKind::CapabilityChainBytes as i32);
    register(&commands, 1, at_home());
    assert!(matches!(next_outcome(&mut replies).await, Outcome::Registered(_)));
}

#[tokio::test]
async fn a_selection_registration_uses_the_byte_envelope_and_keeps_the_feed_open() {
    use proto::{changes_reply::Outcome, refusal::{LimitKind, Reason}};
    use rtdb_index::read_token::READ_ENVELOPE_BYTES;

    let backend = FeedBackend::at(0);
    let (commands, mut replies) = open_feed(&backend, feed_open(0), CHANGE_FEED_BYTES);
    let mut wide = at_home();
    wide.places.extend((0..100u32).map(|place| Bytes::copy_from_slice(&place.to_be_bytes())));
    register(&commands, 1, wide.clone());
    assert!(matches!(next_outcome(&mut replies).await, Outcome::Registered(_)));

    let places = READ_ENVELOPE_BYTES / rtdb_typed::model::MAX_KEY_BYTES;
    wide.places = vec![Bytes::from(vec![b'p'; rtdb_typed::model::MAX_KEY_BYTES]); places];
    register(&commands, 2, wide);
    let Outcome::InterestRefused(refused) = next_outcome(&mut replies).await else { panic!("expected a refusal") };
    assert_eq!(refused.id, 2);
    let Reason::LimitExceeded(exceeded) = refusal_of(refused.refusal) else { panic!("expected the byte limit") };
    assert_eq!(exceeded.kind, LimitKind::ReadRequestBytes as i32);
    assert_eq!(exceeded.limit, Some(READ_ENVELOPE_BYTES as u64));
    register(&commands, 2, at_home());
    assert!(matches!(next_outcome(&mut replies).await, Outcome::Registered(_)));
}

#[tokio::test]
async fn adapter_hold_without_an_until_is_out_of_window() {
    let reply = TestBackend::new().pin_feed_verb(proto::PinFeedRequest {
            database_id: Bytes::from_static(&DATABASE),
            pin_id: Some(3),
            after: Some(1),
            until_micros: None,
            ..Default::default()
        },
    )
    .await
    .unwrap()
    .reply;
    assert!(matches!(
        reply.outcome,
        Some(proto::pin_feed_reply::Outcome::Refusal(proto::Refusal {
            reason: Some(proto::refusal::Reason::OutOfWindow(_)),
            ..
        }))
    ));
}

#[tokio::test]
async fn hold_and_unhold_refuse_a_rebound_database_before_dispatch() {
    for database_id in [Bytes::from_static(&[8; 16]), Bytes::from_static(&[8; 15])] {
        let hold = DecodedPinFeed::try_from(&proto::PinFeedRequest {
            database_id: database_id.clone(), pin_id: Some(3), after: Some(1), until_micros: Some(23),
            pin_class: rtdb_history::history_pin::PinClass::Read.number(), ..Default::default()
        }).unwrap();
        let unhold = DecodedReleaseFeedPin::try_from(&proto::ReleaseFeedPinRequest {
            database_id: database_id.clone(), pin_id: Some(3), ..Default::default()
        }).unwrap();
        let held = verbs::pin_feed(BOUND, hold, |_, _| async { panic!("dispatched a rebound hold") }).await.unwrap();
        let released = verbs::release_feed_pin(BOUND, unhold, |_| async { panic!("dispatched a rebound unhold") }).await.unwrap();
        assert!(!held.handed_off);
        assert!(!released.handed_off);
        assert_eq!(held.reply.database_id, database_id);
        assert_eq!(released.reply.database_id, database_id);
        let Some(proto::pin_feed_reply::Outcome::Refusal(hold)) = held.reply.outcome else { panic!("expected PinFeed refusal") };
        let Some(proto::release_feed_pin_reply::Outcome::Refusal(unhold)) = released.reply.outcome else { panic!("expected ReleaseFeedPin refusal") };
        assert_eq!(hold.reason, Some(rebound(BOUND)));
        assert_eq!(unhold.reason, Some(rebound(BOUND)));
    }
}

#[test]
fn a_pin_a_release_and_a_floor_that_leave_a_field_out_are_refused_by_its_name() {
    let database_id = Bytes::from_static(&DATABASE);
    let pin = proto::PinFeedRequest { database_id: database_id.clone(), pin_id: Some(0), after: Some(0), ..Default::default() };
    assert!(DecodedPinFeed::try_from(&pin).is_ok());
    let refused = |request| DecodedPinFeed::try_from(&request).err().unwrap().message().to_owned();
    assert_eq!(refused(proto::PinFeedRequest { pin_id: None, ..pin.clone() }), "pin_feed.pin_id is missing");
    assert_eq!(refused(proto::PinFeedRequest { after: None, ..pin }), "pin_feed.after is missing");
    let release = proto::ReleaseFeedPinRequest { database_id: database_id.clone(), ..Default::default() };
    assert_eq!(DecodedReleaseFeedPin::try_from(&release).err().unwrap().message(), "release_feed_pin.pin_id is missing");
    let raise = proto::RaiseFloorRequest { database_id, ..Default::default() };
    assert_eq!(DecodedRaiseFloor::try_from(&raise).err().unwrap().message(), "raise_floor.floor is missing");
}

#[tokio::test]
async fn a_hold_arming_an_invalid_settlement_is_refused_before_dispatch() {
    let hold = DecodedPinFeed::try_from(&proto::PinFeedRequest {
        database_id: Bytes::from_static(&DATABASE), pin_id: Some(3), after: Some(1), until_micros: Some(23), pin_class: rtdb_history::history_pin::PinClass::Durable.number(),
        settlement: Some(proto::PinSettlement { retry_key: None, settles_on: proto::PinSettlesOn::Refusal as i32, fence_micros: Some(20) }),
        ..Default::default()
    }).unwrap();
    let held = verbs::pin_feed(BOUND, hold, |_, _| async { panic!("dispatched a hold with no settling identity") }).await.unwrap();
    let Some(proto::pin_feed_reply::Outcome::Refusal(refusal)) = held.reply.outcome else { panic!("expected PinFeed refusal") };
    assert_eq!(refusal.reason, Some(proto::refusal::Reason::InvalidRequest(Default::default())));
}

#[test]
fn adapter_feed_reply_rejects_mismatched_change_coverage() {
    let open = DecodedChangesOpen::try_from(&feed_open(4)).unwrap();
    let interests = SealedInterests::decode(&[proto::Interest { id: Some(7), target: Some(proto::interest::Target::Selection(proto::Selection { ids_only: true, ..items_selection() })) }]).unwrap().admit(ScopeFilter::Unrestricted).0;
    let mut page = proto::RowChangePage {
        edep_evidence: None,
        certificate: None, frame: None, owner_complete_through: None,
        after: 4,
        through: Some(cut(7)),
        groups: vec![],
        rows: Vec::new(),
        sealed: None,
        after_event: None, through_event: None,
        range_completeness: Vec::new(), inherited: None, left_out: None,
    };
    assert!(data::change_page(&page, &open, 4, None, &interests).is_ok());
    assert!(data::change_page(&page, &open, 3, None, &interests).is_err(), "a page starts at the feed's position");

    page.after = 5;
    assert!(data::change_page(&page, &open, 4, None, &interests).is_err());
    page.after = 4;
    page.through.as_mut().unwrap().database_id = Bytes::from_static(&[2; 16]);
    assert!(data::change_page(&page, &open, 4, None, &interests).is_err());
    page.through = Some(cut(3));
    assert!(data::change_page(&page, &open, 4, None, &interests).is_err(), "a page never ends below its cursor");
    page.through = Some(cut(7));
    let event = |interest, table: &str, event| proto::RowEvent {
        transition: None,
        replaced: 0,
        rows_named_later: false,
        interest: Some(interest),
        table: Some(proto::Table { schema: "app".into(), name: table.into() }),
        place: Bytes::from_static(b"public"),
        id: Bytes::from_static(b"a"),
        event: Some(event),
        before: Vec::new(),
        writer_receipt: Some(proto::ChangeWriterReceipt { write_admission: None, commit: Some(cut(7)), event_key: Bytes::from_static(&[7; 32]) }),
    };
    let group = |events| proto::RowChangeGroup { at: Some(7), events };
    page.groups = vec![group(vec![event(7, "items", proto::row_event::Event::Touched(proto::Empty {}))])];
    assert!(data::change_page(&page, &open, 4, None, &interests).is_ok());
    for invalid in [
        group(vec![]),
        proto::RowChangeGroup { at: None, ..group(vec![event(7, "items", proto::row_event::Event::Touched(proto::Empty {}))]) },
        group(vec![event(8, "items", proto::row_event::Event::Touched(proto::Empty {}))]),
        group(vec![event(7, "foreign", proto::row_event::Event::Touched(proto::Empty {}))]),
        group(vec![event(7, "items", proto::row_event::Event::Put(0))]),
    ] {
        page.groups = vec![invalid];
        assert!(data::change_page(&page, &open, 4, None, &interests).is_err(), "{:?}", page.groups);
    }
}

#[test]
fn adapter_grouped_fallback_rejects_empty_and_duplicate_counter_cells() {
    let add = |id: &'static [u8]| proto::BoundedAdd {
        bound_debits: Default::default(),
        table: Some(items()),
        place: Bytes::from_static(b"public"),
        id: Bytes::from_static(id),
        column: "count".into(),
        delta: Some(1),
        min: Some(0),
        max: Some(10),
        overflow: proto::Overflow::Refuse.into(),
        expires_at_micros: None,
        units_on_create: Vec::new(),
        bindings: Vec::new(),
    };
    let valid = |adds| {
        let mut request = submit(52);
        request.alternative = Some(proto::Alternative {
            condition: Some(proto::alternative::Condition::Adds(
                proto::BoundedAddGroup { adds },
            )),
            on_false: vec![],
        });
        crate::protocol::submit(&request, 0).is_ok()
    };
    assert!(valid(vec![add(b"same"), add(b"else")]));
    assert!(valid(vec![add(b"same"), proto::BoundedAdd {
        place: Bytes::from_static(b"elsewhere"), ..add(b"same")
    }]));
    assert!(!valid(vec![add(b"same"), add(b"same")]));
    assert!(!valid(vec![]));
}

#[tokio::test]
async fn adapter_grouped_fallback_carries_all_assertions_in_one_submit() {
    let backend = TestBackend::new();
    let mut request = submit(52);
    request.alternative = Some(proto::Alternative {
        condition: Some(proto::alternative::Condition::Guards(
            proto::AssertionGroup {
                guards: vec![unchanged(b"a", 27), unchanged(b"c", 30)],
            },
        )),
        on_false: vec![items_put(0)],
    });
    request.mutations = vec![items_put(1)];
    let mut output = backend.clone().submit_session([request.clone()]);
    assert!(output.next().await.unwrap().is_ok());
    assert!(output.next().await.is_none());
    assert_eq!(*backend.started.lock().unwrap(), vec![request]);
}

#[test]
fn adapter_grouped_fallback_rejects_empty_assertions() {
    let mut request = submit(52);
    request.alternative = Some(proto::Alternative {
        condition: Some(proto::alternative::Condition::Guards(
            proto::AssertionGroup { guards: vec![] },
        )),
        on_false: vec![],
    });
    assert!(matches!(crate::protocol::submit(&request, 0), Err(status) if status.code() == tonic::Code::InvalidArgument));
}

fn append_envelope_guard() -> proto::Guard {
    unchanged(b"public", 0)
}

fn append_envelope_put() -> proto::Mutation {
    items_put(0)
}

#[test]
fn append_envelope_counts_group_members_and_both_mutation_arms() {
    use proto::alternative::Condition;

    let guards = APPEND_ENVELOPE.max_guards as usize;
    let mutations = APPEND_ENVELOPE.max_mutations as usize;
    let mut request = submit(52);
    request.guards = vec![append_envelope_guard(); guards - 1];
    request.conditions = guards as u64 - 1;
    request.mutations = vec![append_envelope_put(); mutations - 1];
    request.alternative = Some(proto::Alternative {
        condition: Some(Condition::Guards(proto::AssertionGroup { guards: vec![append_envelope_guard()] })),
        on_false: vec![append_envelope_put()],
    });
    assert!(crate::protocol::submit(&request, 0).unwrap().append_bytes.is_some());

    request.guards.push(append_envelope_guard());
    assert!(crate::protocol::submit(&request, 0).unwrap().append_bytes.is_none());
    request.guards.pop();
    request.mutations.push(append_envelope_put());
    assert!(crate::protocol::submit(&request, 0).unwrap().append_bytes.is_none());
    request.mutations.pop();
    let add = proto::BoundedAdd {
        table: Some(items()), delta: Some(0), min: Some(0), max: Some(0), overflow: proto::Overflow::Refuse.into(),
        ..Default::default()
    };
    request.alternative.as_mut().unwrap().condition =
        Some(Condition::Adds(proto::BoundedAddGroup { adds: vec![add] }));
    assert!(crate::protocol::submit(&request, 0).unwrap().append_bytes.is_none());
}

#[test]
fn append_envelope_bounds_wide_predicate_guards_across_both_arms() {
    let guard = |count: u32| proto::Guard {
        guard: Some(proto::guard::Guard::Absent(proto::Predicate {
            table: Some(items()),
            places: (0..count).map(|id| {
                let mut place = vec![b'p'; rtdb_typed::model::MAX_KEY_BYTES];
                place[..4].copy_from_slice(&id.to_be_bytes());
                Bytes::from(place)
            }).collect(),
            ..Default::default()
        })),
        answer_recipe: Bytes::new(),
    };
    let wide = guard(2100);
    assert!(wide.encoded_len() > APPEND_ENVELOPE.max_bytes_per_operation as usize);
    let mut request = submit(52);
    request.guards = vec![wide.clone()];
    request.conditions = 1;
    let writer = TestBackend::new().bind_writer();
    assert!(crate::protocol::lower_data_submit(&writer, &request, request.encoded_len(), &rtdb_budget::memory::MemoryBudget::new(1 << 26)).is_ok());
    assert!(append::framing(&request, request.encoded_len(), AppendMode::PublicationPart).is_ok());
    request.alternative = Some(proto::Alternative {
        condition: Some(proto::alternative::Condition::Guards(proto::AssertionGroup { guards: vec![wide; 3] })),
        on_false: Vec::new(),
    });
    assert!(crate::protocol::submit(&request, request.encoded_len()).unwrap().append_bytes.is_none());
}

#[test]
fn submit_answer_recipes_use_the_read_envelope_at_the_sealed_boundary() {
    use rtdb_index::read_token::{AnswerReadToken, AnswerRecipeToken, READ_ENVELOPE_BYTES, TokenPayload, TokenSealer};

    crate::protocol::decode::data::require_read_request_budget(READ_ENVELOPE_BYTES).unwrap();
    assert!(crate::protocol::decode::data::require_read_request_budget(READ_ENVELOPE_BYTES + 1).is_err());
    let sealer = TokenSealer::new([2; 16]);
    let key = [7; 32];
    let sealed = sealer.seal::<AnswerReadToken>(0, &key, &[0; AnswerReadToken::MAX_BYTES]).unwrap().into_bytes();
    let recipe = sealer.seal::<AnswerRecipeToken>(0, &key, &vec![0; AnswerRecipeToken::MAX_BYTES]).unwrap().into_bytes();
    assert_eq!(recipe.len(), READ_ENVELOPE_BYTES);
    let answer = |recipe: Bytes| proto::Guard {
        guard: Some(proto::guard::Guard::Answer(Bytes::copy_from_slice(&sealed))),
        answer_recipe: recipe,
    };
    let mut request = submit(52);
    request.guards = vec![answer(Bytes::from(recipe))];
    request.conditions = 1;
    let wire = request.encoded_len();
    assert!(wire > rtdb_typed::submit::SUBMIT_ENVELOPE.max_bytes as usize);
    let writer = TestBackend::new().bind_writer();
    assert!(crate::protocol::lower_data_submit(&writer, &request, wire, &rtdb_budget::memory::MemoryBudget::new(1 << 26)).is_ok());
    assert!(matches!(append::framing(&request, wire, AppendMode::PublicationPart), Err(AppendEnvelopeError::EnvelopeExceeded)));

    request.alternative = Some(proto::Alternative {
        condition: Some(proto::alternative::Condition::Guards(proto::AssertionGroup {
            guards: vec![answer(Bytes::from_static(&[0]))],
        })),
        on_false: Vec::new(),
    });
    assert!(crate::protocol::submit(&request, request.encoded_len()).unwrap().append_bytes.is_none());
}

#[test]
fn append_envelope_caps_flight_bytes() {
    let request = submit(52);
    let limit = APPEND_ENVELOPE.max_bytes as usize;
    assert!(crate::protocol::submit(&request, limit).unwrap().append_bytes.is_some());
    assert!(crate::protocol::submit(&request, limit + 1).unwrap().append_bytes.is_none());
}

/// A submission whose typed rows carry `body` bytes each, one row per entry of `bodies`, in table `app.items`.
fn submit_with_rows(bodies: &[usize]) -> proto::SubmitRequest {
    use rtdb_typed::model::{ColumnDef, ColumnType, Row, TableDef, TableName, ValidTime, Value};

    let def = TableDef {
        table: TableName::new("app", "items").unwrap(),
        columns: vec![ColumnDef { name: "body".into(), ty: ColumnType::Binary, nullable: true, backfill: None }],
        indexes: Vec::new(),
        valid_mode: true.into(),
        expires: true,
        place_by: None,
        domain: None,
    };
    let rows: Vec<Row> = bodies.iter().enumerate().map(|(index, bytes)| Row {
        id: (index as u64).to_be_bytes().to_vec(),
        place: b"public".to_vec(),
        units: Default::default(),
        valid: ValidTime::ALWAYS,
        expires: None,
        columns: [("body".to_owned(), Value::Binary(vec![7; *bytes]))].into(),
    }).collect();
    let table = proto::Table { schema: "app".into(), name: "items".into() };
    proto::SubmitRequest {
        rows: vec![proto::TableRows {
            table: Some(table),
            arrow_ipc: rtdb_adapter_api::typed::rows::encode(&def, &rows, None).unwrap(),
        }],
        ..submit(52)
    }
}

fn app_items_put(row: u32) -> proto::Mutation {
    proto::Mutation {
        bound_debits: Vec::new(),
        op: Some(proto::mutation::Op::Put(proto::Put {
            table: Some(proto::Table { schema: "app".into(), name: "items".into() }), row: Some(row), terms: vec![], generation_units: vec![],
        })),
    }
}

#[test]
fn append_envelope_charges_a_typed_row_each_time_a_put_names_it() {
    use crate::protocol::{DataSubmitError, lower_data_submit};

    let binding = TestBackend::new().bind_writer();
    let mut request = submit_with_rows(&[1 << 20]);
    request.mutations = vec![app_items_put(0)];
    assert!(lower_data_submit(&binding, &request, request.encoded_len(), &rtdb_budget::memory::MemoryBudget::new(1 << 26)).is_ok(), "one put charges its row once");

    request.mutations = vec![app_items_put(0); 2];
    assert!(lower_data_submit(&binding, &request, request.encoded_len(), &rtdb_budget::memory::MemoryBudget::new(1 << 26)).is_ok(), "the request and two charges fit");
    let usage = append::measure(&request, request.encoded_len(), AppendMode::Submission, &rtdb_budget::memory::MemoryBudget::new(1 << 26)).unwrap();
    assert_eq!((usage.guards, usage.mutations), (0, 2));
    assert!(usage.bytes >= request.encoded_len() + (2 << 20));

    request.mutations = vec![app_items_put(0); 7];
    assert!(request.encoded_len() < APPEND_ENVELOPE.max_bytes as usize, "the wire bytes alone fit");
    assert!(matches!(append::measure(&request, request.encoded_len(), AppendMode::Submission, &rtdb_budget::memory::MemoryBudget::new(1 << 26)),
        Err(AppendEnvelopeError::EnvelopeExceeded)));
    assert!(matches!(
        lower_data_submit(&binding, &request, request.encoded_len(), &rtdb_budget::memory::MemoryBudget::new(1 << 26)),
        Err(DataSubmitError::EnvelopeExceeded)
    ), "a row named again is charged again");

    request.mutations = vec![app_items_put(0)];
    request.alternative = Some(proto::Alternative {
        condition: Some(proto::alternative::Condition::Guards(proto::AssertionGroup { guards: vec![append_envelope_guard()] })),
        on_false: vec![app_items_put(0); 6],
    });
    assert!(matches!(
        lower_data_submit(&binding, &request, request.encoded_len(), &rtdb_budget::memory::MemoryBudget::new(1 << 26)),
        Err(DataSubmitError::EnvelopeExceeded)
    ), "both arms are charged");
}

#[test]
fn a_conditionless_false_arm_is_staged_with_the_same_row_charges() {
    use crate::protocol::{DataSubmitError, lower_publication_part};

    let mut request = submit_with_rows(&[1 << 20]);
    request.mutations = vec![app_items_put(0)];
    request.alternative = Some(proto::Alternative {
        condition: None,
        on_false: vec![app_items_put(0)],
    });
    let bytes = request.encoded_len();
    assert!(crate::protocol::submit(&request, bytes).is_err());
    assert!(lower_publication_part(&request, bytes, &rtdb_budget::memory::MemoryBudget::new(1 << 26)).is_ok());

    request.alternative.as_mut().unwrap().on_false.push(app_items_put(0));
    assert!(matches!(
        lower_publication_part(&request, request.encoded_len(), &rtdb_budget::memory::MemoryBudget::new(1 << 26)),
        Err(DataSubmitError::EnvelopeExceeded)
    ));
}

#[test]
fn append_envelope_charges_a_put_with_its_row_against_the_per_operation_limit() {
    use crate::protocol::{DataSubmitError, lower_data_submit};

    let binding = TestBackend::new().bind_writer();
    let limit = APPEND_ENVELOPE.max_bytes_per_operation as usize;
    let mut request = submit_with_rows(&[limit]);
    request.mutations = vec![app_items_put(0)];
    assert!(request.encoded_len() < APPEND_ENVELOPE.max_bytes as usize);
    assert!(crate::protocol::submit(&request, request.encoded_len()).unwrap().append_bytes.is_some(), "the put's own message is small");
    assert!(matches!(
        lower_data_submit(&binding, &request, request.encoded_len(), &rtdb_budget::memory::MemoryBudget::new(1 << 26)),
        Err(DataSubmitError::EnvelopeExceeded)
    ), "a put is charged with the row it names");
}

#[tokio::test]
async fn append_envelope_refusal_skips_backend_and_keeps_the_submit_stream_open() {
    use proto::submit_reply::Outcome;

    let backend = TestBackend::new();
    let mut oversized = submit(52);
    oversized.guards = vec![append_envelope_guard(); APPEND_ENVELOPE.max_guards as usize + 1];
    let mut output = backend.clone().submit_session([oversized, submit(53)]);

    let reply = output.next().await.unwrap().unwrap();
    assert_eq!(reply.database_id, to_wire(BOUND));
    assert!(matches!(reply.outcome, Some(Outcome::Refusal(proto::Refusal {
        reason: Some(proto::refusal::Reason::AppendEnvelopeExceeded(_)),
        recorded_cut: None,
        effect, ..
    })) if effect == proto::refusal::Effect::MayHaveApplied as i32), "Publish may already have ordered this key");
    let reply = output.next().await.unwrap().unwrap();
    assert!(matches!(reply.outcome, Some(Outcome::Validated(_))));
    assert_eq!(backend.started_times(), vec![53]);
    assert!(output.next().await.is_none());
}

#[test]
fn adapter_read_work_has_one_valid_report_per_query_only_when_asked() {
    let (register_version, register_digest) = ungrouped_register();
    let answer = proto::Answer { answer: Some(proto::answer::Answer::Count(1)), ..Default::default() };
    let place_plan = proto::PlanReceipt {
        domain: proto::plan_receipt::PlanDomain::Scan as i32,
        chosen: proto::plan_receipt::PhysicalStrategy::PlaceScan as i32,
        basis: proto::plan_receipt::SelectionBasis::OnlyLegalCandidate as i32,
        rejected: Vec::new(),
    };
    let work = proto::QueryWork {
        access: proto::query_work::AccessPath::PlaceSeek as i32,
        executor: proto::query_work::Executor::TypedPages as i32,
        exact: true,
        plan: Some(place_plan.clone()),
        ..Default::default()
    };
    let mut page = proto::ReadPage {
        answers: vec![answer.clone(), answer],
        register_version,
        register_digest,
        ..Default::default()
    };
    assert!(data::read_page(&page, 2, false).is_ok());
    assert!(data::read_page(&page, 2, true).is_err());
    page.work.push(work.clone());
    assert!(data::read_page(&page, 2, true).is_err());
    page.work.push(work.clone());
    assert!(data::read_page(&page, 2, true).is_ok());
    assert!(data::read_page(&page, 2, false).is_err());
    page.work[1].access = 0;
    assert!(data::read_page(&page, 2, true).is_err());
    page.work[1].access = i32::MAX;
    assert!(data::read_page(&page, 2, true).is_err());

    // Non-Describe completed read must carry a valid, consistent PlanReceipt.
    page.work[1] = work.clone();
    page.work[1].plan = None;
    assert!(data::read_page(&page, 2, true).is_err());
    page.work[1].plan = Some(proto::PlanReceipt {
        domain: proto::plan_receipt::PlanDomain::Group as i32,
        ..place_plan.clone()
    });
    assert!(data::read_page(&page, 2, true).is_err());
    page.work[1].plan = Some(proto::PlanReceipt {
        chosen: proto::plan_receipt::PhysicalStrategy::WholeTableScan as i32,
        ..place_plan.clone()
    });
    assert!(data::read_page(&page, 2, true).is_err());
    page.work[1] = proto::QueryWork { submit: Some(proto::SubmitWork::default()), ..work.clone() };
    assert!(data::read_page(&page, 2, true).is_err());

    // Describe answers legitimately omit PlanReceipt and must reject a non-absent plan.
    let described = proto::Answer {
        answer: Some(proto::answer::Answer::Described(proto::Described::default())),
        ..Default::default()
    };
    let mut describe_page = proto::ReadPage {
        answers: vec![described],
        register_version: page.register_version,
        register_digest: page.register_digest,
        work: vec![proto::QueryWork {
            access: proto::query_work::AccessPath::NoAccess as i32,
            executor: proto::query_work::Executor::TypedPages as i32,
            exact: true,
            plan: None,
            ..Default::default()
        }],
        ..Default::default()
    };
    assert!(data::read_page(&describe_page, 1, true).is_ok());
    describe_page.work[0].plan = Some(place_plan);
    assert!(data::read_page(&describe_page, 1, true).is_err());
}

fn held_page(position: u64) -> proto::ReadPage {
    let (register_version, register_digest) = ungrouped_register();
    proto::ReadPage {
        cut: Some(cut(position)), complete: true, register_version, register_digest, edep_evidence: no_custody(position), ..Default::default()
    }
}

fn held_evidence(byte: u8) -> proto::ReadCutEvidence {
    proto::ReadCutEvidence {
        frame: None,
        anchor: Some(proto::read_cut_evidence::Anchor::Record(
            proto::read_cut_evidence::Record {
                frame_digest: Bytes::from(vec![byte; 32]),
            },
        )),
        sealed: None,
        certificate: None,
    }
}

#[test]
fn adapter_held_read_checks_the_surviving_log_identity() {
    use proto::refusal::{LogRegressed, Reason};

    let reason = |head| Reason::LogRegressed(LogRegressed { head });
    let head = cut(4);
    assert!(data::read_refusal(&reason(Some(head.clone())), Some(&DATABASE)).is_ok());
    assert!(data::read_refusal(&reason(Some(head)), Some(&[9; 16])).is_err());
    assert!(data::read_refusal(&reason(None), Some(&DATABASE)).is_err());
}

#[test]
fn adapter_held_read_checks_its_cut_evidence() {
    let cut = cut(8);
    let anchor = held_evidence(7);
    assert!(fields::read_provenance(&cut, Some(&anchor), true).is_ok());
    assert!(fields::read_provenance(&cut, None, true).is_err(), "asked for, the evidence is present");
    assert!(fields::read_provenance(&cut, None, false).is_ok());
    let genesis = proto::ReadCutEvidence { frame: None, anchor: Some(proto::read_cut_evidence::Anchor::Genesis(proto::Empty {})), sealed: None, certificate: None };
    assert!(fields::read_provenance(&cut, Some(&genesis), true).is_err(), "a genesis anchor names position zero only");
}

#[tokio::test]
async fn a_page_leaves_only_at_the_cut_that_its_read_asks() {
    use rtdb_adapter_api::typed::ReadAt;

    let head = |position| proto::SpeculativeReadHeader {
        generation: Some(rtdb_adapter_api::typed::speculative_generation_to_wire(
            rtdb_value::coord::SpeculativeGeneration { incarnation: [7; 16], generation: 4 },
        )),
        position,
    };
    for (asked, speculative, leaves) in [
        (ReadAt::Head, None, true),
        (ReadAt::Head, Some(8), false),
        (ReadAt::Exact(8), Some(8), false),
        (ReadAt::Exact(7), None, false),
        (ReadAt::AtLeast(8), Some(8), false),
        (ReadAt::AtLeast(7), None, true),
        (ReadAt::AtLeast(9), None, false),
        (ReadAt::Speculative, Some(8), true),
        (ReadAt::Speculative, Some(7), false),
        (ReadAt::Speculative, None, false),
    ] {
        let page = proto::ReadPage { speculative: speculative.map(head), ..held_page(8) };
        let request = proto::ReadRequest {
            identity: Some(proto::read_request::Identity::DatabaseId(Bytes::from_static(&DATABASE))), selector: asked.to_wire(), ..Default::default()
        };
        let evidence = matches!(asked, ReadAt::Exact(_));
        let reader = move |request: DecodedRead| async move {
            assert_eq!(request.cut_evidence, evidence);
            Ok(stream::iter([Ok(page)]).boxed() as ReadStream)
        };
        let answered = read_with(reader, request).next().await.unwrap();
        assert_eq!(answered.is_ok(), leaves, "{asked:?} {speculative:?}");
        if let Err(status) = answered {
            assert_eq!(status.message(), "adapter read answered at another cut than its request asks");
        }
    }
}

#[tokio::test]
async fn adapter_held_read_cannot_change_frame_identity_between_chunks() {
    let request = proto::ReadRequest {
        identity: Some(proto::read_request::Identity::DatabaseId(Bytes::from_static(&DATABASE))),
        selector: Some(rtdb_adapter_api::data::v1::read_request::Selector::At(8)),
        require_cut_evidence: true,
        ..Default::default()
    };
    let segments = SealedSubmits::new(1);
    let (writer, genesis) = &segments.segments[0];
    let chain = logkeeper_contract::chain_base(genesis.id());
    let seal = crate::protocol::seal_evidence::tests::seal(writer, genesis, 7, 8, chain, chain, 8);
    let sealed = crate::protocol::seal_evidence::seal_evidence(genesis, Some(&seal), proto::SealKind::Exact);
    let evidence = |byte| proto::ReadCutEvidence { sealed: Some(sealed.clone()), ..held_evidence(byte) };
    let (first, second) = (evidence(7), evidence(8));
    let expected = first.clone();
    let reader = move |request: DecodedRead| async move {
        assert!(request.cut_evidence);
        let chunks = [(false, first), (true, second)]
            .into_iter()
            .map(|(complete, evidence)| {
                let (register_version, register_digest) = ungrouped_register();
                Ok(proto::ReadPage {
                    cut: Some(cut(8)),
                    complete,
                    evidence: Some(evidence),
                    register_version,
                    register_digest,
                    edep_evidence: no_custody(8),
                    ..Default::default()
                })
            });
        Ok(stream::iter(chunks).boxed() as ReadStream)
    };
    let mut output = read_with(reader, request);
    let reply = output.next().await.unwrap().unwrap();
    assert!(matches!(
        reply.outcome,
        Some(proto::read_reply::Outcome::Page(page))
            if page.evidence == Some(expected) && !page.complete
    ));
    let error = output.next().await.unwrap().unwrap_err();
    assert_eq!(error.code(), tonic::Code::Internal);
    assert_eq!(
        error.message(),
        "adapter read changed its admitted cut or evidence"
    );
    assert!(output.next().await.is_none());
}

#[tokio::test]
async fn adapter_held_read_loss_after_a_page_names_that_log() {
    use proto::refusal::{LogRegressed, Reason};

    for (database, matching) in [(DATABASE, true), ([9; 16], false)] {
        let request = proto::ReadRequest { identity: Some(proto::read_request::Identity::ByName(proto::Empty {})), ..Default::default() };
        let reader = move |_: DecodedRead| async move {
            let (register_version, register_digest) = ungrouped_register();
            let chunks = [
                Ok(proto::ReadPage {
                    cut: Some(cut(8)),
                    register_version,
                    register_digest,
                    edep_evidence: no_custody(8),
                    ..Default::default()
                }),
                Err(Reason::LogRegressed(LogRegressed {
                    head: Some(proto::Cut {
                        database_id: Bytes::copy_from_slice(&database),
                        ..cut(4)
                    }),
                })),
            ];
            Ok(stream::iter(chunks).boxed() as ReadStream)
        };
        let mut output = read_with(reader, request);
        let page = output.next().await.unwrap().unwrap();
        assert!(matches!(
            page.outcome,
            Some(proto::read_reply::Outcome::Page(_))
        ));
        let terminal = output.next().await.unwrap();
        if matching {
            let reply = terminal.unwrap();
            assert!(matches!(
                reply.outcome,
                Some(proto::read_reply::Outcome::Refusal(proto::Refusal {
                    reason: Some(Reason::LogRegressed(LogRegressed { head: Some(head) })),
                    ..
                })) if head == cut(4)
            ));
        } else {
            assert_eq!(
                terminal.unwrap_err().message(),
                "invalid adapter read surviving cut"
            );
        }
        assert!(output.next().await.is_none());
    }
}

fn erase_status_request(erasure: &'static [u8]) -> proto::EraseStatusRequest {
    proto::EraseStatusRequest {
        database_id: Bytes::from_static(&DATABASE),
        erasure: Bytes::from_static(erasure),
        bound: Some(proto::erase_status_request::Bound::AnyEpoch(proto::Empty {})),
        ..Default::default()
    }
}

async fn erase_status_reply(backend: TestBackend, request: proto::EraseStatusRequest) -> Result<proto::EraseStatusReply, Status> {
    verbs::erase_status(BOUND, DecodedEraseStatus::try_from(&request)?, |request| backend.erase_status(request)).await
}

#[tokio::test]
async fn adapter_erase_status_answers_pending_with_its_deadline_and_purged_with_its_receipt() {
    use proto::erase_status_reply::Outcome;

    const ERASURE: &[u8] = &[0, 0, 0, 0, 0, 0, 0, 10, 0, 0, 0, 0, 0, 0, 0, 0];
    let mut backend = TestBackend::new();
    let replica_unavailable = Some(proto::erase_pending::ReplicaUnavailable {
        regions: vec![proto::erase_pending::UnavailableRegion { region: "west".into(), since_micros: Some(51) }],
    });
    let pending = proto::ErasePending {
        erased: Some(cut(10)), target_micros: 86_400_000_051, erase_by_micros: 1_051, family_masked: true, replica_unavailable,
        evidence: Some(proto::AnswerEvidence { cut: Some(cut(12)), ..Default::default() }), requested_micros: Some(-9),
    };
    let losses = proto::HeldLosses {
        counted: vec![proto::held_losses::Kind::NotCopied as i32, proto::held_losses::Kind::Removed as i32],
        losses: vec![proto::held_losses::Loss {
            hold: Bytes::from_static(b"hold"), kind: proto::held_losses::Kind::Removed as i32, versions: Some(3),
        }],
        omitted: Some(0), copies: Some(4), outside: Some(2), unfound: vec![1], unfound_omitted: Some(0), holds_digested: Some(false),
    };
    let holds = proto::EraseHolds {
        holds: vec![proto::erase_holds::Hold {
            held: Some(proto::erase_holds::hold::Held::Wake(proto::erase_holds::Wake { enrollment: Some(Bytes::from_static(&[7; 16])) })),
        }],
        more: Some(false),
    };
    let answer = |status| {
        let holds = matches!(status, EraseStatus::Pending(_)).then(|| holds.clone());
        Some(EraseAnswer { status, held_losses: Some(losses.clone()), holds, issuer_lineage: vec![proto::ReadCutEvidence::default()] })
    };
    backend.erase_status = answer(EraseStatus::Pending(pending.clone()));
    let reply = erase_status_reply(backend.clone(), erase_status_request(ERASURE)).await.unwrap();
    assert_eq!(reply.database_id, to_wire(BOUND));
    assert_eq!(reply.held_losses.as_ref(), Some(&losses), "every status answers what the holds lost");
    assert_eq!(reply.holds.as_ref(), Some(&holds), "a pending erase says what can hold it");
    assert_eq!(reply.outcome, Some(Outcome::Pending(pending)));
    assert_eq!(reply.issuer_lineage, [proto::ReadCutEvidence::default()], "the proof of the issuer comes with the answer");

    let receipt = proto::PurgeReceipt {
        erasure: Bytes::from_static(ERASURE),
        erased: Some(cut(10)),
        requested_micros: Some(-9),
        purged_micros: 900,
        target_micros: 86_400_000_051,
        deadline_micros: 2_592_000_000_051,
        surfaces: vec![proto::SurfacePurge {
            surface: proto::PurgeSurface::Pages as i32,
            status: Some(proto::surface_purge::Status::Deleted(proto::Empty {})),
            deleted_count: 2,
            punctured_count: 0,
            digest: Bytes::from_static(&[7; 32]),
            settled_micros: None,
        }],
        key_posture: Bytes::from_static(&[8; 32]),
        databases: vec![Bytes::from_static(&DATABASE)],
        held: Some(1),
        audit: Bytes::from_static(&[9; 32]),
        seal: Bytes::new(),
        kept_totals: Vec::new(),
        durable_settlement: None,
        family_mask_digest: Bytes::from_static(&[10; 32]),
        retired: None,
        log_holds: Vec::new(),
        lost_regions: Vec::new(),
        key_home: 0,
    };
    let unproven = proto::EraseUnproven {
        erased: Some(cut(10)), target_micros: 86_400_000_051, erase_by_micros: 1_051,
        missing: vec![proto::erase_unproven::Line { kind: proto::erase_unproven::line::Kind::Audit as i32, ..Default::default() }],
        ..Default::default()
    };
    backend.erase_status = answer(EraseStatus::Unproven(unproven.clone()));
    let reply = erase_status_reply(backend.clone(), erase_status_request(ERASURE)).await.unwrap();
    assert_eq!((reply.held_losses.as_ref(), reply.holds.as_ref()), (Some(&losses), None));
    assert_eq!(reply.outcome, Some(Outcome::Unproven(unproven)), "neither pending nor purged");

    backend.erase_status = answer(EraseStatus::Purged(receipt.clone()));
    let reply = erase_status_reply(backend.clone(), erase_status_request(ERASURE)).await.unwrap();
    assert_eq!(reply.held_losses.as_ref(), Some(&losses), "every status answers what the holds lost");
    assert_eq!(reply.holds, None);
    assert_eq!(reply.outcome, Some(Outcome::Purged(receipt.clone())));

    let mut retired = receipt;
    retired.retired = Some(proto::purge_receipt::Retirement {
        floor: 11, digest: Bytes::from_static(&[11; 32]),
    });
    backend.erase_status = answer(EraseStatus::Retired(retired.clone()));
    let reply = erase_status_reply(backend.clone(), erase_status_request(ERASURE)).await.unwrap();
    assert_eq!(reply.held_losses.as_ref(), Some(&losses), "every status answers what the holds lost");
    assert_eq!(reply.outcome, Some(Outcome::Retired(retired)));

    backend.erase_status = None;
    let reply = erase_status_reply(backend, erase_status_request(ERASURE)).await.unwrap();
    assert_eq!(reply.held_losses, None);
    assert!(reply.issuer_lineage.is_empty());
    assert!(matches!(reply.outcome, Some(Outcome::Refusal(proto::Refusal {
        reason: Some(proto::refusal::Reason::NoDecision(_)), ..
    }))));
}

#[tokio::test]
async fn adapter_erase_status_refuses_a_malformed_erasure_id_before_the_backend() {
    let error = erase_status_reply(TestBackend::new(), erase_status_request(&[1; 15])).await.unwrap_err();
    assert_eq!(error.code(), tonic::Code::InvalidArgument);
}

#[tokio::test]
async fn adapter_erase_status_for_a_database_whose_name_was_rebound_is_gone() {
    let mut request = erase_status_request(&[1; 16]);
    request.database_id = Bytes::from_static(&[19; 16]);
    let reply = erase_status_reply(TestBackend::new(), request).await.unwrap();
    assert!(matches!(
        reply.outcome,
        Some(proto::erase_status_reply::Outcome::Refusal(proto::Refusal {
            reason: Some(proto::refusal::Reason::Gone(_)),
            ..
        }))
    ));
}

fn head_query(byte: u8) -> proto::HeadQuery {
    proto::HeadQuery { database_id: Bytes::from(vec![byte; 16]), incarnation_name: None }
}

fn parked(byte: u8) -> proto::HeadEvidence {
    let database_id = Bytes::from(vec![byte; 16]);
    proto::HeadEvidence {
        scope: Some(proto::ServingScope::placed(proto::ScopeRef { database_id: database_id.clone(), writer_epoch: 1 }, "p", "c")),
        cut: Some(proto::Cut { database_id: database_id.clone(), position: Some(0), time_micros: None }),
        database_id: database_id.clone(),
        version: 1,
        head: Some(proto::head_evidence::Head::Parked(proto::ParkedHead {
            through: 0,
            last_masking: Some(0),
            chain: Bytes::from_static(&[0; 32]),
            ..Default::default()
        })),
        frame_digest: None,
        restorable_floor: Some(proto::RestorableFloor {
            cut: Some(proto::Cut { database_id, position: Some(0), time_micros: None }),
            evidence: Some(proto::restorable_floor::Evidence::Genesis(proto::GenesisStart::default())),
            exact_frame: None,
        }),
        birth: None,
        last_restore: None,
        incarnation_generation: None,
        regional_seal: Bytes::new(),
        challenge: None,
        observed_at_micros: None,
    }
}

#[test]
fn a_heads_read_names_each_database_once_and_is_answered_in_its_order() {
    let request = |queries: Vec<proto::HeadQuery>| proto::HeadsRequest { databases: queries, writer_epoch: None, challenge: None };
    assert!(crate::protocol::decode::cell::DecodedHeadsRequest::try_from(&request(vec![head_query(1), head_query(2)])).is_ok());
    assert!(crate::protocol::decode::cell::DecodedHeadsRequest::try_from(&request(vec![head_query(1), head_query(1)])).is_err(), "a database named twice");
    assert!(crate::protocol::decode::cell::DecodedHeadsRequest::try_from(&request((0..=fields::MAX_HEADS).map(|_| head_query(1)).collect())).is_err(), "past the most one read names");
    let asked = request(vec![head_query(1), head_query(2)]);
    assert!(directory::head_evidence(&asked, &[parked(1), parked(2)], &rtdb_history::frame_facts::AlignedFacts).is_ok());
    assert!(directory::head_evidence(&asked, &[parked(2), parked(1)], &rtdb_history::frame_facts::AlignedFacts).is_err(), "out of order");
    assert!(directory::head_evidence(&asked, &[parked(1)], &rtdb_history::frame_facts::AlignedFacts).is_err(), "one evidence per query");
}

#[test]
fn only_a_sealed_head_carries_the_challenge_of_its_request_and_the_time() {
    let challenge = Bytes::from_static(&[7; 32]);
    let judged = |asked: Option<&Bytes>, sealed: bool, echoed: Option<&Bytes>, time: Option<i64>| {
        let request = proto::HeadsRequest { databases: vec![head_query(1)], writer_epoch: None, challenge: asked.cloned() };
        let head = proto::HeadEvidence {
            regional_seal: if sealed { Bytes::from_static(b"seal") } else { Bytes::new() },
            challenge: echoed.cloned(), observed_at_micros: time, ..parked(1)
        };
        directory::head_evidence(&request, &[head], &rtdb_history::frame_facts::AlignedFacts).is_ok()
    };
    let asked = Some(&challenge);
    assert!(judged(asked, true, asked, Some(5)));
    assert!(judged(asked, false, None, None), "a caller without a chain gets no seal and no time");
    assert!(judged(None, true, None, None), "an earlier reader asks for neither");
    assert!(!judged(None, true, asked, Some(5)));
    assert!(!judged(None, true, None, Some(5)));
    assert!(!judged(asked, true, None, None));
    assert!(!judged(asked, true, asked, None));
    assert!(!judged(asked, false, asked, Some(5)));
    assert!(!judged(asked, true, Some(&Bytes::from_static(&[8; 32])), Some(5)));
}

#[test]
fn a_parked_head_refuses_missing_floor_evidence_and_accepts_an_annex_only_version() {
    let request = proto::HeadsRequest { databases: vec![head_query(1)], writer_epoch: None, challenge: None };
    let mut evidence = parked(1);
    evidence.version = 2;
    assert!(directory::head_evidence(&request, std::slice::from_ref(&evidence), &rtdb_history::frame_facts::AlignedFacts).is_ok());
    evidence.restorable_floor = None;
    assert!(directory::head_evidence(&request, &[evidence], &rtdb_history::frame_facts::AlignedFacts).is_err());
}

#[test]
fn heads_refuses_a_missing_or_mismatched_fork_floor() {
    use proto::restorable_floor::Evidence;

    let request = proto::HeadsRequest { databases: vec![head_query(1)], writer_epoch: None, challenge: None };
    let mut evidence = parked(1);
    evidence.cut.as_mut().unwrap().position = Some(8);
    let Some(proto::head_evidence::Head::Parked(head)) = &mut evidence.head else { panic!("expected a parked head") };
    head.through = 8;
    evidence.restorable_floor = Some(proto::RestorableFloor {
        cut: Some(proto::Cut { database_id: evidence.database_id.clone(), position: Some(7), time_micros: Some(70) }),
        evidence: Some(Evidence::ForkBirth(crate::protocol::seal_evidence::tests::birth_evidence([1; 16], [2; 16], 7, Some(70), None))),
        exact_frame: None,
    });
    assert!(directory::head_evidence(&request, std::slice::from_ref(&evidence), &rtdb_history::frame_facts::AlignedFacts).is_ok());
    let mut changed = evidence.clone();
    changed.restorable_floor.as_mut().unwrap().cut.as_mut().unwrap().position = Some(6);
    assert!(directory::head_evidence(&request, &[changed], &rtdb_history::frame_facts::AlignedFacts).is_err());
    evidence.restorable_floor = None;
    let legacy = proto::HeadEvidence::decode(evidence.encode_to_vec().as_slice()).unwrap();
    assert!(directory::head_evidence(&request, &[legacy], &rtdb_history::frame_facts::AlignedFacts).is_err());
}

#[test]
fn heads_validates_created_birth_evidence_and_refuses_mismatches() {
    let request = proto::HeadsRequest { databases: vec![head_query(1)], writer_epoch: None, challenge: None };
    let mut evidence = parked(1);
    evidence.version = 2;
    evidence.scope.as_mut().unwrap().r#ref.as_mut().unwrap().writer_epoch = 2;
    let created = crate::protocol::seal_evidence::tests::created_birth_evidence([1; 16], 2, "p", "c");
    evidence.birth = Some(proto::BirthEvidence { birth: Some(proto::birth_evidence::Birth::Created(created)) });
    assert!(directory::head_evidence(&request, std::slice::from_ref(&evidence), &rtdb_history::frame_facts::AlignedFacts).is_ok());

    let mut wrong_db = evidence.clone();
    wrong_db.birth = Some(proto::BirthEvidence {
        birth: Some(proto::birth_evidence::Birth::Created(
            crate::protocol::seal_evidence::tests::created_birth_evidence([2; 16], 2, "p", "c"),
        )),
    });
    assert!(directory::head_evidence(&request, &[wrong_db], &rtdb_history::frame_facts::AlignedFacts).is_err());

    let mut wrong_cell = evidence.clone();
    wrong_cell.birth = Some(proto::BirthEvidence {
        birth: Some(proto::birth_evidence::Birth::Created(
            crate::protocol::seal_evidence::tests::created_birth_evidence([1; 16], 2, "p", "other"),
        )),
    });
    assert!(directory::head_evidence(&request, &[wrong_cell], &rtdb_history::frame_facts::AlignedFacts).is_err());
}

#[test]
fn heads_proto_discards_reserved_query_and_awake_tags() {
    let query = head_query(1);
    let mut request = query.encode_to_vec();
    request.extend_from_slice(&[0x10, 0x07]);
    assert_eq!(proto::HeadQuery::decode(request.as_slice()).unwrap(), query);

    let awake = proto::AwakeHead { sealed: Some(proto::SealEvidence::default()) };
    let mut evidence = awake.encode_to_vec();
    evidence.extend_from_slice(&[0x12, 0x01, 0x07]);
    assert_eq!(proto::AwakeHead::decode(evidence.as_slice()).unwrap(), awake);
}

#[test]
fn heads_validation_refuses_the_reserved_retired_head_tag() {
    let mut evidence = parked(1);
    evidence.head = None;
    let mut reply = evidence.encode_to_vec();
    reply.extend_from_slice(&[0x2a, 0x00]);
    let reply = proto::HeadEvidence::decode(reply.as_slice()).unwrap();

    assert!(reply.head.is_none());
    let request = proto::HeadsRequest { databases: vec![head_query(1)], writer_epoch: None, challenge: None };
    assert!(directory::head_evidence(&request, &[reply], &rtdb_history::frame_facts::AlignedFacts).is_err());
}

#[test]
fn pool_head_replay_names_one_interval_and_requires_a_sampled_horizon() {
    let interval = proto::FeedKeyInterval { start: Bytes::from_static(b"a"), end: Some(Bytes::from_static(b"b")) };
    let through = proto::PoolWatchPosition {
        cell: "c".into(), pool: "p".into(), intervals: vec![interval.clone()],
        feed_position: rtdb_pool_feed::FeedPosition::default().encode().unwrap().into(), ..Default::default()
    };
    let after = through.clone();
    let request = proto::PoolHeadReplayRequest {
        pool: "p".into(), interval: Some(interval.clone()), after: Some(after.clone()), through: Some(through.clone()),
        continuation: None, writer_epoch: None,
    };
    let decoded = DecodedPoolHeadReplay::try_from(request.clone()).unwrap();
    assert!(decoded.resume.is_none());
    assert_eq!(decoded.through, through);
    assert!(DecodedPoolHeadReplay::try_from(proto::PoolHeadReplayRequest { through: None, ..request.clone() }).is_err());
    assert!(DecodedPoolHeadReplay::try_from(proto::PoolHeadReplayRequest { after: None, ..request.clone() }).is_err());
    assert!(DecodedPoolHeadReplay::try_from(proto::PoolHeadReplayRequest {
        after: None, continuation: Some(through.feed_position.clone()), ..request.clone()
    }).is_err(), "a continuation stands in for no start");
    let mut invalid = request.clone();
    invalid.after.as_mut().unwrap().feed_position.clear();
    assert!(DecodedPoolHeadReplay::try_from(invalid).is_err(), "nor does a start without a position");
    let mut invalid = request.clone();
    invalid.through.as_mut().unwrap().feed_position.clear();
    assert!(DecodedPoolHeadReplay::try_from(invalid).is_err());
    let mut invalid = request.clone();
    invalid.through.as_mut().unwrap().intervals[0].start = Bytes::from_static(b"0");
    assert!(DecodedPoolHeadReplay::try_from(invalid).is_err());
    assert!(DecodedPoolHeadReplay::try_from(proto::PoolHeadReplayRequest {
        continuation: Some(Bytes::from_static(b"not a feed position")), ..request.clone()
    }).is_err());
    let continued = DecodedPoolHeadReplay::try_from(proto::PoolHeadReplayRequest {
        continuation: Some(through.feed_position.clone()), ..request.clone()
    }).unwrap();
    assert!(continued.resume.unwrap().is_empty());
}

#[test]
fn append_envelope_capability_returns_the_admission_contract() {
    let reply = verbs::capabilities();
    assert_eq!(reply.append_envelope, Some(APPEND_ENVELOPE));
    assert_eq!(reply.max_row_deadlines, rtdb_history::row_deadline::MAX_ROW_DEADLINES as u32);
}

#[test]
fn capabilities_state_each_compiled_commit_and_leave_an_unsupplied_one_empty() {
    let reply = verbs::capabilities();
    assert_eq!(reply.revision, option_env!("RTDB_REVISION").unwrap_or_default());
    assert_eq!(reply.logkeeper_revision, option_env!("RTDB_LOGKEEPER_REVISION").unwrap_or_default());
}

#[test]
fn seals_after_requires_a_start_and_the_same_database() {
    use proto::seals_after_request::Start;
    let database_id = head_query(1).database_id;
    let request = proto::SealsAfterRequest {
        database_id: database_id.clone(),
        start: Some(Start::After(proto::SealEvidence {
            segment_id: Bytes::from_static(&[0; 16]), genesis: Bytes::from_static(b"genesis"),
            seal: Bytes::from_static(&[0; logkeeper_contract::BATCH_SEAL_BYTES]), kind: 0,
        })),
        through: Some(proto::Cut { database_id, position: Some(5), time_micros: None }),
        writer_epoch: None,
    };
    let decoded = DecodedSealsAfter::try_from(request.clone()).unwrap();
    assert_eq!(decoded.through.position, 5);
    assert!(decoded.start.is_err());
    let genesis = proto::SealsAfterRequest {
        start: Some(Start::Genesis(proto::GenesisStart {
            segment_id: Bytes::from_static(&[1; 16]), chain_base: Bytes::from_static(&[2; 32]), position: 0,
        })),
        ..request.clone()
    };
    let decoded = DecodedSealsAfter::try_from(genesis.clone()).unwrap();
    assert!(matches!(decoded.start, Ok(rtdb_cell_records::seal_history::HistoryStart::Genesis {
        segment: logkeeper_contract::SegmentId(segment), chain, position: logkeeper_contract::Lsn(0),
    }) if segment.to_be_bytes() == [1; 16] && chain == [2; 32]));
    assert!(DecodedSealsAfter::try_from(proto::SealsAfterRequest { start: None, ..genesis }).is_err());
    let other = proto::SealsAfterRequest { database_id: head_query(2).database_id, ..request };
    assert!(DecodedSealsAfter::try_from(other).is_err());
}

#[test]
fn restore_chain_validates_its_from_marker() {
    let database_id = head_query(1).database_id;
    let request = proto::RestoreChainRequest { database_id: database_id.clone(), from_marker: None, writer_epoch: None };
    assert!(DecodedRestoreChain::try_from(request.clone()).unwrap().from_marker.is_none());
    let marker = DecodedRestoreChain::try_from(proto::RestoreChainRequest { from_marker: Some(5), ..request.clone() }).unwrap();
    assert_eq!(marker.from_marker.unwrap().get(), 5);
    assert!(DecodedRestoreChain::try_from(proto::RestoreChainRequest { from_marker: Some(0), ..request.clone() }).is_err());
    assert!(DecodedRestoreChain::try_from(proto::RestoreChainRequest { database_id: Bytes::from_static(b"short"), ..request }).is_err());
}

#[test]
fn pool_watch_rejects_duplicate_cursors() {
    let intervals = vec![proto::FeedKeyInterval { start: b"a".as_slice().into(), end: Some(b"z".as_slice().into()) }];
    let request = proto::PoolWatchRequest {
        owner_counters: false,
        pool: "p".into(), position: Some(proto::PoolWatchPosition {
            feed_position: rtdb_pool_feed::FeedPosition::default().encode().unwrap().into(),
            intervals: intervals.clone(), cell: "c".into(), pool: "p".into(), ..Default::default()
        }), intervals, databases: Vec::new(), writer_epoch: None, follow: Vec::new(),
    };
    let decoded = DecodedPoolWatch::try_from(request.clone()).unwrap();
    assert_eq!(decoded.feed.pool.as_str(), "p");
    let prior = decoded.feed.prior.unwrap();
    assert_eq!(prior.cell.as_str(), "c");
    assert_eq!(prior.intervals, decoded.feed.intervals);
    assert!(prior.cursor.unwrap().is_empty());

    let cursor = proto::PoolWatchDatabaseCursor {
        database_id: head_query(1).database_id,
        last: Some(proto::SealEvidence {
            segment_id: Bytes::from_static(&[0; 16]), genesis: Bytes::from_static(b"genesis"),
            seal: Bytes::from_static(&[0; logkeeper_contract::BATCH_SEAL_BYTES]), kind: 0,
        }),
        ..Default::default()
    };
    assert!(DecodedPoolWatch::try_from(proto::PoolWatchRequest { databases: vec![cursor.clone()], ..request.clone() }).is_ok());
    let duplicate = proto::PoolWatchRequest { databases: vec![cursor.clone(), cursor.clone()], ..request.clone() };
    assert_eq!(DecodedPoolWatch::try_from(duplicate).unwrap_err().code(), tonic::Code::InvalidArgument);

    let named = |follow| DecodedPoolWatch::try_from(proto::PoolWatchRequest { follow, databases: vec![cursor.clone()], ..request.clone() });
    let ids = |count: u128| (0..count).map(|id| Bytes::copy_from_slice(uuid::Uuid::from_u128(id).as_bytes())).collect::<Vec<_>>();
    assert_eq!(named(vec![cursor.database_id.clone()]).unwrap().follow.len(), 1, "a resumed database can be asked for by id as well");
    assert_eq!(named(ids(1024)).unwrap().follow.len(), 1024);
    for refused in [ids(1025), [ids(1), ids(1)].concat(), vec![Bytes::from_static(b"short")]] {
        assert_eq!(named(refused).unwrap_err().code(), tonic::Code::InvalidArgument);
    }
}

#[test]
fn a_serving_scope_reply_names_its_own_database() {
    let database_id = head_query(3).database_id;
    let scope = |database_id| proto::ServingScope::placed(proto::ScopeRef { database_id, writer_epoch: 1 }, "p", "c");
    assert!(fields::serving_scope_reply(Some(&scope(database_id.clone())), &database_id).is_ok());
    assert!(fields::serving_scope_reply(Some(&scope(head_query(4).database_id)), &database_id).is_err());
    assert!(fields::serving_scope_reply(None, &database_id).is_err());
}

#[test]
fn confirm_scopes_names_up_to_1024_distinct_databases() {
    let ids = (0u128..1024).map(|id| Bytes::copy_from_slice(&id.to_be_bytes())).collect::<Vec<_>>();
    let confirm = |database_ids| DecodedConfirmScopes::try_from(proto::ConfirmScopesRequest { database_ids, writer_epoch: None });
    assert!(confirm(ids.clone()).is_ok());
    let mut oversized = ids.clone();
    oversized.push(Bytes::copy_from_slice(&1024u128.to_be_bytes()));
    assert_eq!(confirm(oversized).unwrap_err().code(), tonic::Code::InvalidArgument);
    assert!(confirm(vec![ids[0].clone(), ids[0].clone()]).is_err(), "a database named twice");
    assert!(confirm(Vec::new()).is_err(), "an empty batch");
    assert!(confirm(vec![Bytes::from_static(&[0; 15])]).is_err());
    assert_eq!(confirm(vec![ids[7].clone(), ids[2].clone()]).unwrap().0,
        [DatabaseId(7u128.to_be_bytes()), DatabaseId(2u128.to_be_bytes())]);
}

#[test]
fn a_logical_census_head_change_carries_its_current_cut_and_a_valid_suspension_identity() {
    use proto::{SuspensionIdentity, logical_census_entry::{HeadChanged, Outcome}};
    let database_id = head_query(1).database_id;
    let request = proto::LogicalCensusQuery { database_id: database_id.clone(), expected_head_version: Some(2), final_at_micros: None };
    let valid_cut = proto::Cut { database_id: database_id.clone(), position: Some(4), time_micros: Some(40) };
    let valid_held = SuspensionIdentity {
        retry_key: Bytes::from_static(&[5; 16]),
        scope: Some(proto::ServingScope::placed(proto::ScopeRef { database_id: database_id.clone(), writer_epoch: 2 }, "p", "c")),
    };
    assert!(directory::logical_census_reply(&request, &Outcome::HeadChanged(HeadChanged {
        current_head_version: 3, register_version: 1, register_digest: vec![4; 32].into(), current_cut: Some(valid_cut.clone()), current_log_cut: None, held: Some(valid_held.clone()),
    })).is_ok());
    assert!(directory::logical_census_reply(&request, &Outcome::HeadChanged(HeadChanged {
        current_head_version: 3, register_version: 1, register_digest: vec![4; 32].into(), current_cut: Some(valid_cut.clone()), current_log_cut: None, held: None,
    })).is_ok());
    assert!(directory::logical_census_reply(&request, &Outcome::HeadChanged(HeadChanged {
        current_head_version: 3, register_version: 1, register_digest: vec![4; 32].into(), current_cut: None, current_log_cut: None, held: None,
    })).is_err());
    assert!(directory::logical_census_reply(&request, &Outcome::HeadChanged(HeadChanged {
        current_head_version: 3, register_version: 1, register_digest: vec![4; 32].into(),
        current_cut: Some(proto::Cut { database_id: database_id.clone(), position: Some(0), time_micros: Some(1) }),
        current_log_cut: None, held: None,
    })).is_err());
    assert!(directory::logical_census_reply(&request, &Outcome::HeadChanged(HeadChanged {
        current_head_version: 3, register_version: 1, register_digest: vec![4; 32].into(), current_cut: Some(valid_cut.clone()),
        current_log_cut: None, held: Some(SuspensionIdentity { retry_key: Bytes::from_static(&[5; 4]), ..valid_held.clone() }),
    })).is_err());
        assert!(directory::logical_census_reply(&request, &Outcome::HeadChanged(HeadChanged {
        current_head_version: 3, register_version: 1, register_digest: vec![4; 32].into(), current_cut: Some(valid_cut),
        current_log_cut: None, held: Some(SuspensionIdentity {
            scope: Some(proto::ServingScope::placed(proto::ScopeRef { database_id, writer_epoch: 0 }, "p", "c")),
            ..valid_held
        }),
    })).is_err());
}

#[test]
fn logical_census_reply_validates_moment_bytes_and_as_of_micros() {
    use proto::{
        CensusTotals, LogicalCensus,
        logical_census::{Contents, Counter, Group, Groups},
        logical_census_entry::Outcome,
    };

    let database_id = head_query(1).database_id;
    let request = proto::LogicalCensusQuery { database_id: database_id.clone(), expected_head_version: Some(2), final_at_micros: None };
    let valid_cut = proto::Cut { database_id: database_id.clone(), position: Some(4), time_micros: Some(40) };
    let moment = |v: u128| Bytes::from(v.to_be_bytes().to_vec());
    let valid_totals = || CensusTotals {
        live_keys: Some(2),
        logical_key_bytes: Some(12),
        logical_value_bytes: Some(34),
        index_bytes: Some(56),
        live_keys_moment: moment(200),
        logical_key_bytes_moment: moment(1_200),
        logical_value_bytes_moment: moment(3_400),
        index_bytes_moment: moment(5_600),
    };
    let valid_groups = || Groups {
        groups: vec![Group { name: "rows".into(), totals: Some(valid_totals()) }],
        ungrouped: Some(valid_totals()),
        counters: vec![Counter { name: "balance".into(), value: Some(-7), moment: moment((-7i128 as u128).wrapping_mul(100)) }],
    };
    let census = |groups| Outcome::Census(LogicalCensus {
        head_version: 2,
        cut: Some(valid_cut.clone()),
        log_cut: None,
        register_version: 1,
        register_digest: vec![4; 32].into(),
        as_of_micros: 500,
        contents: Some(Contents::Groups(groups)),
    });

    assert!(directory::logical_census_reply(&request, &census(valid_groups())).is_ok());

    let mut bad_ungrouped = valid_groups();
    bad_ungrouped.ungrouped.as_mut().unwrap().live_keys_moment = Bytes::from_static(&[0; 8]);
    assert!(directory::logical_census_reply(&request, &census(bad_ungrouped)).is_err());

    let mut bad_group = valid_groups();
    bad_group.groups[0].totals.as_mut().unwrap().index_bytes_moment = Bytes::new();
    assert!(directory::logical_census_reply(&request, &census(bad_group)).is_err());

    let mut lost_total = valid_groups();
    lost_total.groups[0].totals.as_mut().unwrap().index_bytes = None;
    assert!(directory::logical_census_reply(&request, &census(lost_total)).is_err(), "a lost total is no empty group");

    let mut lost_counter = valid_groups();
    lost_counter.counters[0].value = None;
    assert!(directory::logical_census_reply(&request, &census(lost_counter)).is_err());

    let mut bad_counter = valid_groups();
    bad_counter.counters[0].moment = Bytes::from_static(&[1; 15]);
    assert!(directory::logical_census_reply(&request, &census(bad_counter)).is_err());
}

#[test]
fn a_logical_census_without_a_named_head_is_total_or_not_final() {
    use proto::{LogicalCensus, logical_census::{Contents, Groups}, logical_census_entry::{HeadChanged, NotFinal, Outcome}};

    let database_id = head_query(1).database_id;
    let cut = Some(proto::Cut { database_id: database_id.clone(), position: Some(4), time_micros: Some(40) });
    let ask = |final_at_micros| proto::LogicalCensusQuery { database_id: database_id.clone(), expected_head_version: None, final_at_micros };
    let not_final = Outcome::NotFinal(NotFinal { head_version: 7, cut: cut.clone(), as_of_micros: 500 });
    assert!(directory::logical_census_reply(&ask(Some(501)), &not_final).is_ok());
    assert!(directory::logical_census_reply(&ask(Some(500)), &not_final).is_err());
    assert!(directory::logical_census_reply(&ask(None), &not_final).is_err());

    let moment = || Bytes::from_static(&[0; 16]);
    let totals = proto::CensusTotals {
        live_keys: Some(0), logical_key_bytes: Some(0), logical_value_bytes: Some(0), index_bytes: Some(0),
        live_keys_moment: moment(), logical_key_bytes_moment: moment(), logical_value_bytes_moment: moment(), index_bytes_moment: moment(),
    };
    let census = Outcome::Census(LogicalCensus {
        head_version: 7, cut: cut.clone(), log_cut: None, register_version: 1, register_digest: vec![4; 32].into(), as_of_micros: 500,
        contents: Some(Contents::Groups(Groups { groups: vec![], ungrouped: Some(totals), counters: vec![] })),
    });
    assert!(directory::logical_census_reply(&ask(None), &census).is_ok());
    assert!(directory::logical_census_reply(&ask(Some(500)), &census).is_ok());
    assert!(directory::logical_census_reply(&ask(Some(501)), &census).is_err());

    let changed = Outcome::HeadChanged(HeadChanged {
        current_head_version: 7, current_cut: cut, current_log_cut: None, held: None, register_version: 1, register_digest: vec![4; 32].into(),
    });
    assert!(directory::logical_census_reply(&ask(None), &changed).is_err());
}

#[test]
fn logical_census_refuses_unary_frames_and_oversized_or_duplicate_batches() {
    use crate::protocol::decode::data::{CensusBatch, DecodedCensusRequest};

    let decode = |request: &proto::LogicalCensusRequest| CensusBatch::try_from(request).and_then(DecodedCensusRequest::try_from);

    let mut legacy = vec![0x0a, 16];
    legacy.extend([4; 16]);
    legacy.extend([0x10, 1]);
    let retired = proto::LogicalCensusRequest::decode(legacy.as_slice()).unwrap();
    assert!(decode(&retired).is_err());
    let mut batch = proto::LogicalCensusRequest { databases: (1u128..=1024).map(|id| proto::LogicalCensusQuery {
        database_id: id.to_be_bytes().to_vec().into(), expected_head_version: Some(1), final_at_micros: None,
    }).collect() };
    let DecodedCensusRequest(decoded) = decode(&batch).unwrap();
    assert_eq!(decoded.len(), 1024);
    assert_eq!(decoded[0].database, DatabaseId(1u128.to_be_bytes()));
    assert_eq!(decoded[1023].database, DatabaseId(1024u128.to_be_bytes()));
    assert_eq!(decoded[0].expected_head_version.map(std::num::NonZeroU64::get), Some(1));
    batch.databases.push(proto::LogicalCensusQuery {
        database_id: 1025u128.to_be_bytes().to_vec().into(), expected_head_version: Some(1), final_at_micros: None,
    });
    assert!(decode(&batch).is_err());
    batch.databases.pop();
    let expected_head_version = std::mem::replace(&mut batch.databases[1].expected_head_version, Some(0));
    assert!(decode(&batch).is_err());
    batch.databases[1].expected_head_version = expected_head_version;
    batch.databases[1] = batch.databases[0].clone();
    assert!(decode(&batch).is_err());
}

#[test]
fn a_read_asking_for_cut_evidence_gets_the_seal_of_its_cuts_batch() {
    let segments = SealedSubmits::new(1);
    let (signer, genesis) = &segments.segments[0];
    let chain = logkeeper_contract::chain_base(genesis.id());
    let sealed = |last: u64, kind: proto::SealKind| {
        let seal = crate::protocol::seal_evidence::tests::seal(signer, genesis, last - 1, last, chain, chain, last);
        Some(crate::protocol::seal_evidence::seal_evidence(genesis, Some(&seal), kind))
    };
    let evidence = |sealed| proto::ReadCutEvidence { sealed, ..held_evidence(1) };
    let at = cut(3);
    let provenance = |evidence: &proto::ReadCutEvidence| fields::read_provenance(&at, Some(evidence), true);
    let exact = evidence(sealed(3, proto::SealKind::Exact));
    assert!(provenance(&exact).is_ok() && fields::seal_kind(exact.sealed.as_ref(), proto::SealKind::Exact).is_ok());
    assert!(check_read_page_seal(&at, Some(&exact), true, false).is_ok());
    assert!(check_read_page_seal(&at, Some(&exact), true, true).is_err());
    let window = proto::ReadCutEvidence {
        certificate: Some(proto::CutCertificate {
            scan_window: Some(proto::CellWindow { start: Some(3), end: Some(4) }), ..Default::default()
        }),
        ..held_evidence(1)
    };
    assert!(check_read_page_seal(&at, Some(&window), true, true).is_ok());
    assert!(check_read_page_seal(&at, Some(&window), true, false).is_err());
    assert!(check_read_page_seal(&at, Some(&window), false, false).is_ok());
    let genesis_cut = proto::Cut { time_micros: None, ..cut(0) };
    let anchor = proto::ReadCutEvidence {
        anchor: Some(proto::read_cut_evidence::Anchor::Genesis(proto::Empty {})), ..Default::default()
    };
    assert!(check_read_page_seal(&genesis_cut, Some(&anchor), true, false).is_ok());
    assert!(check_read_page_seal(&genesis_cut, Some(&anchor), true, true).is_err());
    assert!(provenance(&evidence(sealed(4, proto::SealKind::Exact))).is_err(), "an exact seal is of the cut's own batch");
    let spanning = crate::protocol::seal_evidence::tests::seal(signer, genesis, 1, 4, chain, chain, 4);
    let inside = evidence(Some(crate::protocol::seal_evidence::seal_evidence(genesis, Some(&spanning), proto::SealKind::Exact)));
    assert!(provenance(&inside).is_ok(), "a cut inside a batch has that batch's exact seal");
    let covering = evidence(sealed(4, proto::SealKind::Covering));
    assert!(check_read_page_seal(&at, Some(&covering), true, false).is_err());
    assert!(fields::seal_kind(covering.sealed.as_ref(), proto::SealKind::Exact).is_err(), "never a covering seal for an exact ask");
    assert!(fields::seal_kind(None, proto::SealKind::Exact).is_err(), "never no seal for an exact ask");
    assert!(!DecodedRead::try_from(&proto::ReadRequest { identity: Some(proto::read_request::Identity::ByName(proto::Empty {})), ..Default::default() }).unwrap().cut_evidence, "a head read carries none unasked");
}

#[tokio::test]
async fn adapter_read_returns_cut_retired_with_the_requested_position() {
    let request = proto::ReadRequest { identity: Some(proto::read_request::Identity::DatabaseId(Bytes::from_static(&DATABASE))), selector: Some(rtdb_adapter_api::data::v1::read_request::Selector::At(5)), ..Default::default() };
    assert!(DecodedRead::try_from(&request).unwrap().cut_evidence);
    let retired = proto::refusal::Reason::CutRetired(proto::refusal::CutRetired { cut: Some(cut(5)) });
    let expected = retired.clone();
    let mut output = read_with(move |_| async move { Err(retired) }, request);
    let reply = output.next().await.unwrap().unwrap();
    assert_eq!(reply.outcome, Some(proto::read_reply::Outcome::Refusal(proto::Refusal {
        edep_evidence: None,
        ..proto::Refusal::new(expected, RefusalEffect::NotApplied)
    })));
    assert!(output.next().await.is_none());
}

#[tokio::test]
async fn undone_read_refusal_sets_not_applied_and_validates_bounds_and_head_last_restore() {
    let id = Bytes::from_static(&DATABASE);
    let undone = proto::refusal::Reason::Undone(proto::refusal::Undone {
        restored_marker: Some(proto::Cut { database_id: id.clone(), position: Some(9), time_micros: Some(50) }),
        cap: Some(proto::Cut { database_id: id.clone(), position: Some(4), time_micros: Some(50) }),
    });
    let expected = undone.clone();
    let request = proto::ReadRequest { identity: Some(proto::read_request::Identity::DatabaseId(id.clone())), selector: Some(rtdb_adapter_api::data::v1::read_request::Selector::At(6)), ..Default::default() };
    let mut output = read_with(move |_| async move { Err(undone) }, request);
    let reply = output.next().await.unwrap().unwrap();
    assert_eq!(reply.outcome, Some(proto::read_reply::Outcome::Refusal(proto::Refusal {
        edep_evidence: None,
        ..proto::Refusal::new(expected.clone(), RefusalEffect::NotApplied)
    })));
    assert!(output.next().await.is_none());

    // data::read_refusal accepts valid Undone and rejects malformed bounds/ids/times.
    assert!(data::read_refusal(&expected, Some(&DATABASE)).is_ok());
    assert!(data::read_refusal(&expected, Some(&[9; 16])).is_err());
    for bad in [
        proto::refusal::Undone { restored_marker: None, cap: Some(cut(4)) },
        proto::refusal::Undone { restored_marker: Some(cut(9)), cap: None },
        proto::refusal::Undone {
            restored_marker: Some(proto::Cut { database_id: id.clone(), position: Some(4), time_micros: Some(50) }),
            cap: Some(proto::Cut { database_id: id.clone(), position: Some(4), time_micros: Some(50) }),
        },
        proto::refusal::Undone {
            restored_marker: Some(proto::Cut { database_id: id.clone(), position: Some(9), time_micros: Some(60) }),
            cap: Some(proto::Cut { database_id: id.clone(), position: Some(4), time_micros: Some(50) }),
        },
        proto::refusal::Undone {
            restored_marker: Some(proto::Cut { database_id: id.clone(), position: Some(9), time_micros: Some(1) }),
            cap: Some(proto::Cut { database_id: id, position: Some(0), time_micros: Some(1) }),
        },
    ] {
        assert!(data::read_refusal(&proto::refusal::Reason::Undone(bad), Some(&DATABASE)).is_err());
    }

    // HeadEvidence.last_restore is rejected on Head::Refusal.
    let mut refused_head = proto::HeadEvidence {
        database_id: Bytes::from(vec![1; 16]),
        head: Some(proto::head_evidence::Head::Refusal(proto::Refusal::new(
            proto::refusal::Reason::Unauthorized(Default::default()),
            RefusalEffect::NotApplied,
        ))),
        ..Default::default()
    };
    let asked = proto::HeadsRequest { databases: vec![head_query(1)], writer_epoch: None, challenge: None };
    assert!(directory::head_evidence(&asked, &[refused_head.clone()], &rtdb_history::frame_facts::AlignedFacts).is_ok());
    refused_head.last_restore = Some(proto::LastRestoreEvidence::default());
    assert!(directory::head_evidence(&asked, &[refused_head.clone()], &rtdb_history::frame_facts::AlignedFacts).is_err());
    refused_head.last_restore = None;
    refused_head.observed_at_micros = Some(1);
    assert!(directory::head_evidence(&asked, &[refused_head], &rtdb_history::frame_facts::AlignedFacts).is_err());
}

/// One watch session over decoded commands, each charged at its encoded size, as the gRPC service serves it.
fn watch<F, Admit>(
    commands: impl Stream<Item = Result<proto::WatchSessionRequest, Status>> + Send + 'static,
    memory: Arc<rtdb_budget::memory::MemoryBudget>,
    subscribe: Admit,
) -> BoxStream<'static, Result<proto::WatchSessionReply, Status>>
where
    F: Future<Output = Outcome<WatchSubscription>> + Send,
    Admit: FnMut(WatchRequest, Arc<rtdb_budget::memory::MemoryBudget>) -> F + Send + 'static,
{
    let commands = commands.map(|command| command.map(|command| {
        let bytes = command.encoded_len();
        (command, bytes)
    }));
    verbs::watch_session(commands, memory, subscribe).map(|result| {
        let (id, frame) = result?;
        crate::cell::service::watch_reply(id, frame, rtdb_effects::system::monotonic(), rtdb_effects::system::wall())
    }).boxed()
}

fn subscribe_command(id: u64, byte: u8) -> proto::WatchSessionRequest {
    let database_id = Bytes::from(vec![byte; 16]);
    proto::WatchSessionRequest {
        subscription_id: id,
        command: Some(proto::watch_session_request::Command::Subscribe(proto::SubscribeRequest {
            database_id: database_id.clone(),
            from: Some(proto::Cut { database_id, position: Some(11), time_micros: None }),
            ..Default::default()
        })),
    }
}

#[tokio::test]
async fn watch_session_admits_the_largest_emitted_database_resume_cursor_with_credentials() {
    use proto::{watch_session_reply::Outcome as Reply, watch_session_request::Command};

    let bound = watch_resume_bytes();
    assert!(bound > 64 << 10);
    let mut command = subscribe_command(u64::MAX, 21);
    let Some(Command::Subscribe(request)) = command.command.as_mut() else { panic!("subscribe command") };
    request.resume_cursor = Bytes::from(vec![1; bound]);
    request.capability_chain = Bytes::from_static(&[0; rtdb_auth::MAX_CAPABILITY_CHAIN_HEADER_BYTES]);
    let from = request.from.as_mut().unwrap();
    from.position = Some(u64::MAX);
    from.time_micros = Some(i64::MIN);
    assert_eq!(command.encoded_len(), WATCH_FRAME_BYTES);
    let mut replies = watch(
        stream::iter([Ok(command)]).chain(stream::pending()),
        rtdb_budget::memory::MemoryBudget::new(1 << 20),
        move |request, _| {
            let WatchRequest::Database(request) = request else { panic!("database subscription") };
            assert_eq!(request.resume_cursor.len(), bound);
            futures::future::ready(Ok(WatchSubscription::Database {
                database_id: request.database_id, events: stream::pending().boxed(),
            }))
        },
    );
    assert!(matches!(replies.next().await.unwrap().unwrap().outcome, Some(Reply::Subscribed(_))));
}

#[tokio::test]
async fn one_watch_session_routes_database_and_pool_feed_subscriptions() {
    use proto::{watch_session_reply::Outcome as Reply, watch_session_request::Command};

    let (input, requests) = futures::channel::mpsc::unbounded();
    let (page_sender, pages) = futures::channel::mpsc::unbounded();
    let mut pages = Some(pages);
    let mut output = watch(
        requests, rtdb_budget::memory::MemoryBudget::new(1 << 20),
        move |request, _| {
            let subscription = match request {
                WatchRequest::Database(request) => {
                    let from = request.from.unwrap();
                    let event = proto::SubscriptionEvent {
                        database_id: request.database_id.clone(), resume_cursor: Bytes::from_static(b"next"),
                        event: Some(proto::subscription_event::Event::Changed(proto::SubscriptionChanged {
                            through: Some(proto::Cut { position: from.position.map(|at| at + 1), ..from }), sealed: None,
                        })),
                    };
                    WatchSubscription::Database {
                        database_id: request.database_id,
                        events: stream::iter([Ok((event, AnswerRelease::for_configured_read()))]).chain(stream::pending()).boxed(),
                    }
                }
                WatchRequest::PoolFeed { selection, capability_chain } => {
                    assert_eq!(selection.feed.pool.as_str(), "p");
                    assert_eq!(capability_chain, Bytes::from_static(b"range credential"));
                    WatchSubscription::PoolFeed(pages.take().unwrap().boxed())
                }
            };
            futures::future::ready(Ok(subscription))
        },
    );
    for (id, byte) in [(1, 21), (2, 22)] {
        input.unbounded_send(Ok(subscribe_command(id, byte))).unwrap();
        let reply = output.next().await.unwrap().unwrap();
        assert_eq!(reply.subscription_id, id);
        assert!(matches!(reply.outcome, Some(Reply::Subscribed(_))));
        let reply = output.next().await.unwrap().unwrap();
        assert_eq!(reply.subscription_id, id);
        let Some(Reply::Event(event)) = reply.outcome else { panic!("expected an event") };
        assert_eq!(&event.database_id[..], &[byte; 16]);
        assert_eq!(event.resume_cursor, Bytes::from_static(b"next"));
        let Some(proto::subscription_event::Event::Changed(changed)) = event.event else { panic!("expected a changed cut") };
        assert_eq!(changed.through.unwrap().position.unwrap(), 12);
    }
    input.unbounded_send(Ok(proto::WatchSessionRequest {
        subscription_id: 1, command: Some(Command::Unsubscribe(proto::Empty {})),
    })).unwrap();
    let reply = output.next().await.unwrap().unwrap();
    assert_eq!(reply.subscription_id, 1);
    assert!(matches!(reply.outcome, Some(Reply::Unsubscribed(_))));

    let selection = pool_feed_selection(1);
    input.unbounded_send(Ok(pool_feed_command(3, selection.clone()))).unwrap();
    let reply = output.next().await.unwrap().unwrap();
    assert_eq!(reply.subscription_id, 3);
    assert!(matches!(reply.outcome, Some(Reply::Subscribed(_))));
    assert!(poll!(output.next()).is_pending());

    let page = proto::PoolWatchPage { position: selection.position, ..Default::default() };
    page_sender.unbounded_send(Ok((Cleared::fixture(page.clone()), AnswerRelease::for_configured_read()))).unwrap();
    let reply = output.next().await.unwrap().unwrap();
    assert_eq!(reply.subscription_id, 3);
    assert_eq!(reply.outcome, Some(Reply::PoolFeed(pool_watch_reply(Ok(page)))));

    let reason = proto::refusal::Reason::CursorExpired(proto::refusal::CursorExpired {
        end: Some(proto::refusal::cursor_expired::End::Anew(cut(17))),
        ..Default::default()
    });
    page_sender.unbounded_send(Err(reason.clone())).unwrap();
    let reply = output.next().await.unwrap().unwrap();
    assert_eq!(reply.subscription_id, 3);
    assert_eq!(reply.outcome, Some(Reply::PoolFeed(pool_watch_reply(Err(reason)))));
    assert!(page_sender.is_closed());
    assert!(poll!(output.next()).is_pending());
}

fn pool_feed_selection(count: usize) -> proto::PoolWatchRequest {
    let intervals: Vec<_> = (0..count).map(|key| proto::FeedKeyInterval {
        start: Bytes::from(vec![key as u8]), end: Some(Bytes::from(vec![key as u8 + 1])),
    }).collect();
    proto::PoolWatchRequest {
        owner_counters: false,
        pool: "p".into(), databases: Vec::new(), writer_epoch: None, follow: Vec::new(),
        position: Some(proto::PoolWatchPosition {
            cell: "c".into(), pool: "p".into(), intervals: intervals.clone(),
            feed_position: rtdb_pool_feed::FeedPosition::default().encode().unwrap().into(),
            ..Default::default()
        }),
        intervals,
    }
}

fn pool_feed_command(id: u64, selection: proto::PoolWatchRequest) -> proto::WatchSessionRequest {
    proto::WatchSessionRequest {
        subscription_id: id,
        command: Some(proto::watch_session_request::Command::PoolFeed(proto::PoolFeedRequest {
            selection: Some(selection), capability_chain: Bytes::from_static(b"range credential"),
        })),
    }
}

#[tokio::test]
async fn watch_session_unsubscribe_releases_a_pending_pool_feed() {
    use proto::{watch_session_reply::Outcome as Reply, watch_session_request::Command};

    let (input, requests) = futures::channel::mpsc::unbounded();
    let (sender, pages) = futures::channel::mpsc::unbounded();
    let mut pages = Some(pages);
    let mut output = watch(
        requests, rtdb_budget::memory::MemoryBudget::new(1 << 20),
        move |_, _| futures::future::ready(Ok(WatchSubscription::PoolFeed(pages.take().unwrap().boxed()))),
    );
    let selection = pool_feed_selection(rtdb_log::feed_key::MAX_FEED_INTERVALS);
    input.unbounded_send(Ok(pool_feed_command(1, selection))).unwrap();
    let reply = output.next().await.unwrap().unwrap();
    assert!(matches!(reply.outcome, Some(Reply::Subscribed(_))));
    assert!(poll!(output.next()).is_pending());
    input.unbounded_send(Ok(proto::WatchSessionRequest {
        subscription_id: 1, command: Some(Command::Unsubscribe(proto::Empty {})),
    })).unwrap();
    let reply = output.next().await.unwrap().unwrap();
    assert_eq!(reply.subscription_id, 1);
    assert!(matches!(reply.outcome, Some(Reply::Unsubscribed(_))));
    assert!(poll!(output.next()).is_pending());
    assert!(sender.is_closed());
}

#[tokio::test]
async fn watch_session_rejects_pool_feed_without_a_bounded_selection_and_position_or_with_a_writer_epoch() {
    let no_position = proto::PoolWatchRequest { position: None, ..pool_feed_selection(1) };
    let writer_bound = proto::PoolWatchRequest { writer_epoch: Some(1), ..pool_feed_selection(1) };
    for selection in [no_position, pool_feed_selection(rtdb_log::feed_key::MAX_FEED_INTERVALS + 1), writer_bound] {
        let mut output = watch(
            stream::iter([Ok(pool_feed_command(1, selection))]),
            rtdb_budget::memory::MemoryBudget::new(1 << 20),
            |_, _| async { panic!("invalid selection reached the backend") },
        );
        assert_eq!(output.next().await.unwrap().unwrap_err().code(), tonic::Code::InvalidArgument);
    }
}

fn changed_event(byte: u8, position: u64) -> proto::SubscriptionEvent {
    let database_id = Bytes::from(vec![byte; 16]);
    proto::SubscriptionEvent {
        database_id: database_id.clone(),
        resume_cursor: Bytes::from(position.to_be_bytes().to_vec()),
        event: Some(proto::subscription_event::Event::Changed(proto::SubscriptionChanged {
            through: Some(proto::Cut { database_id, position: Some(position), time_micros: None }),
            sealed: None,
        })),
    }
}

#[tokio::test]
async fn watch_session_refuses_an_unfunded_subscription_without_closing() {
    use proto::{refusal::{OverloadDimension, Overloaded, Reason}, watch_session_reply::Outcome as Reply};

    let (input, requests) = futures::channel::mpsc::unbounded();
    let mut output = watch(
        requests, rtdb_budget::memory::MemoryBudget::new(4096),
        |_, _| async { panic!("the subscription had no memory reservation") },
    );
    input.unbounded_send(Ok(subscribe_command(1, 21))).unwrap();
    let reply = output.next().await.unwrap().unwrap();
    assert_eq!(reply.subscription_id, 1);
    let expected = Reason::Overloaded(Overloaded { dimension: OverloadDimension::WatchSessionBytes as i32 });
    assert_eq!(watch_bytes_refusal(), expected);
    assert_eq!(reply.outcome, Some(Reply::Refusal(proto::Refusal::new(expected, RefusalEffect::NotApplied))));
    assert!(poll!(output.next()).is_pending());
}

#[tokio::test]
async fn a_full_watch_session_refuses_new_registrations_with_watch_session_bytes_while_existing_ones_deliver() {
    use proto::{refusal::{OverloadDimension, Overloaded, Reason}, watch_session_reply::Outcome as Reply};

    let first_command = subscribe_command(1, 21);
    let registration_bytes = 4096 + 4 * first_command.encoded_len();
    let memory = rtdb_budget::memory::MemoryBudget::new(4096 + registration_bytes);

    let (input, requests) = futures::channel::mpsc::unbounded();
    let (events_tx, events_rx) = futures::channel::mpsc::unbounded();
    let mut events_rx = Some(events_rx);
    let mut output = watch(
        requests,
        memory,
        move |request, _| {
            let subscription = match request {
                WatchRequest::Database(request) => WatchSubscription::Database {
                    database_id: request.database_id,
                    events: events_rx.take().expect("only the first registration fits").boxed(),
                },
                WatchRequest::PoolFeed { .. } => panic!("full session must refuse before admitting pool feed"),
            };
            futures::future::ready(Ok(subscription))
        },
    );

    input.unbounded_send(Ok(first_command)).unwrap();
    let reply = output.next().await.unwrap().unwrap();
    assert_eq!(reply.subscription_id, 1);
    assert!(matches!(reply.outcome, Some(Reply::Subscribed(_))));

    events_tx.unbounded_send(Ok((changed_event(21, 12), AnswerRelease::for_configured_read()))).unwrap();
    let reply = output.next().await.unwrap().unwrap();
    assert_eq!(reply.subscription_id, 1);
    assert_eq!(reply.outcome, Some(Reply::Event(changed_event(21, 12))));

    let expected = Reason::Overloaded(Overloaded {
        dimension: OverloadDimension::WatchSessionBytes as i32,
    });
    input.unbounded_send(Ok(subscribe_command(2, 22))).unwrap();
    let reply = output.next().await.unwrap().unwrap();
    assert_eq!(reply.subscription_id, 2);
    assert_eq!(reply.outcome, Some(Reply::Refusal(proto::Refusal::new(expected.clone(), RefusalEffect::NotApplied))));

    input.unbounded_send(Ok(pool_feed_command(3, pool_feed_selection(1)))).unwrap();
    let reply = output.next().await.unwrap().unwrap();
    assert_eq!(reply.subscription_id, 3);
    assert_eq!(reply.outcome, Some(Reply::Refusal(proto::Refusal::new(expected, RefusalEffect::NotApplied))));

    for position in [13, 14] {
        events_tx.unbounded_send(Ok((changed_event(21, position), AnswerRelease::for_configured_read()))).unwrap();
        let reply = output.next().await.unwrap().unwrap();
        assert_eq!(reply.subscription_id, 1);
        assert_eq!(reply.outcome, Some(Reply::Event(changed_event(21, position))));
    }
    assert!(!events_tx.is_closed());
    assert!(poll!(output.next()).is_pending());
}

#[tokio::test]
async fn watch_session_mid_stream_budget_exhaustion_refuses_only_that_registration_with_watch_session_bytes() {
    use proto::{refusal::{OverloadDimension, Overloaded, Reason}, watch_session_reply::Outcome as Reply};

    let (input, requests) = futures::channel::mpsc::unbounded();
    let (healthy_tx, healthy_rx) = futures::channel::mpsc::unbounded();
    let (exhausted_tx, exhausted_rx) = futures::channel::mpsc::unbounded();
    let mut receivers = std::collections::VecDeque::from([healthy_rx, exhausted_rx]);
    let session_memory = watch_memory(&rtdb_budget::memory::MemoryBudget::new(1 << 20));
    let mut output = watch(
        requests,
        session_memory,
        move |request, _| {
            let WatchRequest::Database(request) = request else { panic!("expected database subscription") };
            let events = receivers.pop_front().unwrap().boxed();
            futures::future::ready(Ok(WatchSubscription::Database { database_id: request.database_id, events }))
        },
    );

    for (id, byte) in [(1, 21), (2, 22)] {
        input.unbounded_send(Ok(subscribe_command(id, byte))).unwrap();
        let reply = output.next().await.unwrap().unwrap();
        assert_eq!(reply.subscription_id, id);
        assert!(matches!(reply.outcome, Some(Reply::Subscribed(_))));
    }

    exhausted_tx.unbounded_send(Err(watch_bytes_refusal())).unwrap();
    let reply = output.next().await.unwrap().unwrap();
    assert_eq!(reply.subscription_id, 2);
    assert_eq!(
        reply.outcome,
        Some(Reply::Refusal(proto::Refusal::new(
            Reason::Overloaded(Overloaded {
                dimension: OverloadDimension::WatchSessionBytes as i32,
            }),
            RefusalEffect::NotApplied,
        )))
    );
    assert!(poll!(output.next()).is_pending());
    assert!(exhausted_tx.is_closed());

    healthy_tx.unbounded_send(Ok((changed_event(21, 12), AnswerRelease::for_configured_read()))).unwrap();
    let reply = output.next().await.unwrap().unwrap();
    assert_eq!(reply.subscription_id, 1);
    assert_eq!(reply.outcome, Some(Reply::Event(changed_event(21, 12))));
    assert!(!healthy_tx.is_closed());

    let share_bytes = rtdb_value::error::Anomaly::overloaded(rtdb_value::error::Overload::ShareBytes, "full");
    assert_eq!(
        watch_subscription_refusal(&share_bytes),
        Reason::Overloaded(Overloaded { dimension: OverloadDimension::ShareBytes as i32 })
    );
    let upstream = rtdb_budget::memory::MemoryBudget::new(1).reserve(2).unwrap_err();
    assert_eq!(watch_subscription_refusal(&upstream), Reason::Busy(proto::refusal::Busy {
        code: upstream.code.name.to_owned(), class: proto::refusal::StorageRefusal::QuotaExceeded.into(),
    }));
}

#[tokio::test]
async fn an_unrefused_watch_registration_persists_across_many_events_until_unsubscribed() {
    use proto::{watch_session_reply::Outcome as Reply, watch_session_request::Command};

    let (input, requests) = futures::channel::mpsc::unbounded();
    let (events_tx, events_rx) = futures::channel::mpsc::unbounded();
    let mut events_rx = Some(events_rx);
    let mut output = watch(
        requests,
        rtdb_budget::memory::MemoryBudget::new(1 << 20),
        move |request, _| {
            let WatchRequest::Database(request) = request else { panic!("expected database subscription") };
            futures::future::ready(Ok(WatchSubscription::Database {
                database_id: request.database_id,
                events: events_rx.take().unwrap().boxed(),
            }))
        },
    );

    input.unbounded_send(Ok(subscribe_command(1, 21))).unwrap();
    let reply = output.next().await.unwrap().unwrap();
    assert_eq!(reply.subscription_id, 1);
    assert!(matches!(reply.outcome, Some(Reply::Subscribed(_))));

    for position in 12..76 {
        events_tx.unbounded_send(Ok((changed_event(21, position), AnswerRelease::for_configured_read()))).unwrap();
        let reply = output.next().await.unwrap().unwrap();
        assert_eq!(reply.subscription_id, 1);
        assert_eq!(reply.outcome, Some(Reply::Event(changed_event(21, position))));
        assert!(!events_tx.is_closed());
    }
    assert!(poll!(output.next()).is_pending());

    events_tx.unbounded_send(Ok((changed_event(21, 76), AnswerRelease::for_configured_read()))).unwrap();
    let reply = output.next().await.unwrap().unwrap();
    assert_eq!(reply.subscription_id, 1);
    assert_eq!(reply.outcome, Some(Reply::Event(changed_event(21, 76))));

    input.unbounded_send(Ok(proto::WatchSessionRequest {
        subscription_id: 1,
        command: Some(Command::Unsubscribe(proto::Empty {})),
    })).unwrap();
    let reply = output.next().await.unwrap().unwrap();
    assert_eq!(reply.subscription_id, 1);
    assert!(matches!(reply.outcome, Some(Reply::Unsubscribed(_))));
    assert!(poll!(output.next()).is_pending());
    assert!(events_tx.is_closed());
}

#[test]
fn an_owner_archive_requires_epochless_scope_and_nested_certificate() {
    let table = proto::Table { schema: "app".into(), name: "bytes".into() };
    let request = proto::SealedChangesRequest {
        database_id: to_wire(BOUND),
        after: 2,
        until: Some(proto::sealed_changes_request::Until::of(Some(5))),
        owner_scope: Some(proto::OwnerScope {
            table: Some(table.clone()), cells: Some(proto::CellWindow { start: Some(6), end: None }), owner_hint: Some(1),
        }),
        interests: vec![proto::Interest { id: Some(1), target: Some(proto::interest::Target::Selection(proto::Selection {
            table: Some(table), ..Default::default()
        })) }],
        ..Default::default()
    };
    let decoded = DecodedSealedChanges::try_from(request.clone()).unwrap();
    let range = decoded.range;
    let (interests, _) = decoded.interests.admit(ScopeFilter::Unrestricted);
    assert_eq!(decoded.owner_scope.unwrap().cells.end, None);
    assert!(DecodedSealedChanges::try_from(proto::SealedChangesRequest {
        writer_epoch: Some(8), ..request
    }).is_err());

    let mut page = proto::RowChangePage {
        after: 2, through: Some(cut(4)),
        owner_complete_through: Some(proto::OwnerCompleteThrough {
            owner: Some(1), epoch: 2, version: 5, certificate: Some(proto::CutCertificate { version: 5, ..Default::default() }),
            ..Default::default()
        }),
        ..Default::default()
    };
    assert!(directory::sealed_change_page(&page, range, &interests).is_ok());
    page.owner_complete_through.as_mut().unwrap().time_micros = Some(0);
    assert!(directory::sealed_change_page(&page, range, &interests).is_err());
    page.owner_complete_through = None;
    page.through = Some(cut(3));
    page.certificate = Some(proto::CutCertificate { version: 3, ..Default::default() });
    assert!(directory::sealed_change_page(&page, range, &interests).is_err());
}

/// A database restored from another region numbers its versions above its log positions, and its ended history says so.
#[test]
fn a_sealed_page_of_an_imported_database_is_judged_by_its_versions() {
    use crate::protocol::seal_evidence::tests::sealed_frame;
    use proto::read_cut_evidence::{Anchor, Record};

    let segments = SealedSubmits::new(1);
    let (signer, genesis) = &segments.segments[0];
    let offset = 100;
    let (sealed, frame) = sealed_frame(signer, genesis, 1, 4, 3, offset);
    let interests = SealedInterests::decode(&[proto::Interest { id: Some(9), target: Some(proto::interest::Target::Selection(proto::Selection {
        table: Some(proto::Table { schema: "app".into(), name: "bytes".into() }), ..Default::default()
    })) }]).unwrap().admit(ScopeFilter::Unrestricted).0;
    let range = SealedChangeRange {
        database: BOUND, after: 101, through: None, limit_groups: 0, indexed: true, owner_scoped: false, pin_id: None,
    };
    let page = |position, frame: Option<proto::FrameEvidence>| proto::RowChangePage {
        after: 101, through: Some(cut(position)), sealed: Some(sealed.clone()), frame, ..Default::default()
    };
    assert!(directory::sealed_change_page(&page(103, Some(frame.clone())), range, &interests).is_ok());
    assert!(directory::sealed_change_page(&page(104, Some(frame.clone())), range, &interests).is_err(), "another version of the batch");
    assert!(directory::sealed_change_page(&page(103, None), range, &interests).is_err(), "the seal names log positions only");

    let read = |position, frame: Option<proto::FrameEvidence>| proto::ReadPage {
        cut: Some(cut(position)), complete: true, register_version: 1, register_digest: Bytes::from_static(&[1; 32]),
        evidence: Some(proto::ReadCutEvidence {
            anchor: Some(Anchor::Record(Record { frame_digest: Bytes::from_static(&[3; 32]) })),
            sealed: Some(sealed.clone()), frame, ..Default::default()
        }),
        ..Default::default()
    };
    assert!(directory::sealed_read_page(&read(103, Some(frame.clone())), &DATABASE, 103, 0, false).is_ok());
    assert!(directory::sealed_read_page(&read(3, Some(frame.clone())), &DATABASE, 3, 0, false).is_err());
    assert!(directory::sealed_read_page(&read(103, None), &DATABASE, 103, 0, false).is_err());

    let pin = |position, digest| proto::SealedChangesRegistryPin { cut: Some(cut(position)), digest: Bytes::from_static(digest) };
    let (next_sealed, next_frame) = sealed_frame(signer, genesis, 1, 4, 4, offset);
    let changed = proto::SealedChangesRegistryChanged {
        prefix: Some(proto::IndexedSealedChangesPage {
            page: Some(page(103, Some(frame))), registry_frontier: Some(pin(103, &[1; 32])), comparison_birth: None,
        }),
        registry_pin: Some(pin(104, &[2; 32])), sealed: Some(next_sealed), frame: Some(next_frame), inherited: None,
    };
    assert!(directory::sealed_registry_changed(&changed, range, &interests).is_ok());
    let unopened = proto::SealedChangesRegistryChanged { frame: None, ..changed.clone() };
    assert!(directory::sealed_registry_changed(&unopened, range, &interests).is_err());
    let doubled = proto::SealedChangesRegistryChanged { inherited: Some(Default::default()), ..changed };
    assert!(directory::sealed_registry_changed(&doubled, range, &interests).is_err(), "one opening for one cut");
}

#[test]
fn a_sealed_changes_reply_carries_an_exact_seal_of_its_cut_and_relays_a_refusal() {
    use crate::protocol::SealedChangeResponse;
    let table = proto::Table { schema: "app".into(), name: "bytes".into() };
    let request = proto::SealedChangesRequest {
        database_id: to_wire(BOUND),
        after: 1,
        until: Some(proto::sealed_changes_request::Until::of(Some(3))),
        limit_groups: 2,
        interests: vec![proto::Interest { id: Some(9), target: Some(proto::interest::Target::Selection(proto::Selection { table: Some(table.clone()), ..Default::default() })) }],
        ..Default::default()
    };
    let interests = || SealedInterests::decode(&request.interests).unwrap().admit(ScopeFilter::Unrestricted).0;
    let range = DecodedSealedChanges::try_from(request.clone()).unwrap().range;
    let bad_bounds = proto::SealedChangesRequest { after: 4, ..request.clone() };
    assert!(DecodedSealedChanges::try_from(bad_bounds).is_err());
    let endless = proto::SealedChangesRequest { until: None, ..request.clone() };
    assert_eq!(DecodedSealedChanges::try_from(endless).err().unwrap().message(), "sealed_changes.until is missing");
    let no_interest = proto::SealedChangesRequest { interests: Vec::new(), ..request.clone() };
    let refusal = crate::protocol::status::decode_status_refusal(&DecodedSealedChanges::try_from(no_interest).err().unwrap()).unwrap();
    assert!(matches!(refusal.reason, Some(proto::refusal::Reason::InvalidRequest(_))), "an empty list exceeds no limit");
    let reused = proto::SealedChangesRequest { interests: [request.interests.clone(), request.interests.clone()].concat(), ..request.clone() };
    assert!(DecodedSealedChanges::try_from(reused).is_err(), "interest ids are distinct");
    let too_many = proto::SealedChangesRequest {
        interests: (0..65).map(|id| proto::Interest { id: Some(id), ..request.interests[0].clone() }).collect(),
        ..request.clone()
    };
    assert!(DecodedSealedChanges::try_from(too_many).is_err(), "a paged read names at most 64 interests");

    let segments = SealedSubmits::new(1);
    let (signer, genesis) = &segments.segments[0];
    let chain = logkeeper_contract::chain_base(genesis.id());
    let seal = |last: u64, kind: proto::SealKind| {
        let batch = crate::protocol::seal_evidence::tests::seal(signer, genesis, last - 1, last, chain, chain, last);
        crate::protocol::seal_evidence::seal_evidence(genesis, Some(&batch), kind)
    };
    let page = |sealed| proto::RowChangePage {
        edep_evidence: None,
        certificate: None, frame: None, owner_complete_through: None,
        after: 1,
        through: Some(cut(3)),
        groups: vec![proto::RowChangeGroup {
            at: Some(3),
            events: vec![proto::RowEvent {
                interest: Some(9),
                table: Some(table.clone()),
                event: Some(proto::row_event::Event::ErasedAddress(proto::Empty {})),
                writer_receipt: Some(proto::ChangeWriterReceipt { write_admission: None, commit: Some(cut(3)), event_key: vec![6; 32].into() }),
                ..Default::default()
            }],
        }],
        rows: Vec::new(),
        sealed,
        after_event: None, through_event: None,
        range_completeness: Vec::new(), inherited: None, left_out: None,
    };

    for invalid in [None, Some(seal(3, proto::SealKind::Covering)), Some(seal(4, proto::SealKind::Exact))] {
        let answer = Ok(RowChangeResponse::Page(page(invalid)));
        assert_eq!(sealed_changes_reply(range, &Default::default(), answer.map(|response| (Cleared::fixture(SealedChangeResponse::Rows(response)), interests(), rtdb_auth::AnswerRelease::for_configured_read()))).unwrap_err().code(), tonic::Code::Internal);
    }

    let answer = Ok(RowChangeResponse::Page(page(Some(seal(3, proto::SealKind::Exact)))));
    let reply = sealed_changes_reply(range, &Default::default(), answer.map(|response| (Cleared::fixture(SealedChangeResponse::Rows(response)), interests(), rtdb_auth::AnswerRelease::for_configured_read()))).unwrap();
    let (reply, release) = reply.into_parts();
    assert!(release.is_some(), "a sealed page leaves only under its release");
    assert_eq!(reply.database_id, request.database_id);
    let Some(proto::sealed_changes_reply::Outcome::Page(returned)) = reply.outcome else {
        panic!("expected sealed changes page");
    };
    assert_eq!(returned.through, Some(cut(3)));
    assert_eq!(returned.sealed.as_ref().unwrap().kind(), proto::SealKind::Exact);
    assert_eq!(returned.groups, page(None).groups);

    let mut invalid_address = returned;
    invalid_address.groups[0].events[0].before.push(0);
    assert!(directory::sealed_change_page(&invalid_address, range, &interests()).is_err());

    let zero_request = SealedChangeRange { after: 0, through: Some(0), ..range };
    let zero_page = proto::RowChangePage {
        edep_evidence: None,
        certificate: None, frame: None, owner_complete_through: None,
        after: 0, through: Some(proto::Cut { database_id: to_wire(BOUND), position: Some(0), time_micros: None }),
        groups: Vec::new(), rows: Vec::new(), sealed: None,
        after_event: None, through_event: None,
        range_completeness: Vec::new(), inherited: None, left_out: None,
    };
    assert!(directory::sealed_change_page(&zero_page, zero_request, &interests()).is_ok());
    let zero_with_seal = proto::RowChangePage { sealed: Some(seal(1, proto::SealKind::Exact)), ..zero_page };
    assert!(directory::sealed_change_page(&zero_with_seal, zero_request, &interests()).is_err());

    let expired = proto::refusal::Reason::BasisRetired(proto::refusal::BasisRetired {
        cause: proto::refusal::RetiredCause::HoldExpired.into(),
        floor: None,
        guard_index: None,
    });
    let restored = Ok(RowChangeResponse::Restored { cap: 1, at: 2, cap_time_micros: None });
    assert!(sealed_changes_reply(range, &Default::default(), restored.map(|response| (Cleared::fixture(SealedChangeResponse::Rows(response)), interests(), rtdb_auth::AnswerRelease::for_configured_read()))).is_ok(), "a cursor in [cap, at) gets the marker");
    let outside = Ok(RowChangeResponse::Restored { cap: 2, at: 3, cap_time_micros: None });
    assert_eq!(sealed_changes_reply(range, &Default::default(), outside.map(|response| (Cleared::fixture(SealedChangeResponse::Rows(response)), interests(), rtdb_auth::AnswerRelease::for_configured_read()))).unwrap_err().code(), tonic::Code::Internal);
    let (reply, release) = sealed_changes_reply(range, &Default::default(), Err(expired.clone())).unwrap().into_parts();
    assert!(release.is_none(), "a refusal carries no answer and takes no release");
    assert_eq!(reply.outcome, Some(proto::sealed_changes_reply::Outcome::Refusal(proto::Refusal::new(expired.clone(), RefusalEffect::NotApplied))));
    let observed = rtdb_typed::read::ReadReport::default();
    observed.observe_cover(Some(4)).unwrap();
    let Some(proto::sealed_changes_reply::Outcome::Refusal(refusal)) =
        sealed_changes_reply(range, &observed, Err(expired)).unwrap().reply().outcome.clone() else { panic!("a refusal") };
    assert_eq!(refusal.admitted_edep().unwrap(), Some((rtdb_adapter_api::evidence::edep::Opening::SingleLog, 4)),
        "the refusal names the erase that refused the page");
}

/// Pool ingress wakes a parked suspended database for erasure on the branches this lowering gives, classified by the
/// one function the writer admits by: a submit asks only erasure iff it has a mutation, every mutation of either branch
/// erases, and its condition adds nothing; a submit that does not lower asks more.
#[test]
fn a_submit_erases_only_iff_its_lowered_branches_have_a_mutation_every_one_an_erase_and_its_condition_adds_nothing() {
    let erase = || proto::Mutation {
        bound_debits: Vec::new(),
        op: Some(proto::mutation::Op::Erase(proto::EraseUnits {
            generation_units: vec![], units: vec![Bytes::from_static(b"subject-unit")], permit_digest: Bytes::from_static(&[7; 32]),
            spared: Some(proto::erase_units::Spared::NoHold(proto::Empty {})),
            requested_micros: None, listed: Some(1),
        })),
    };
    let delete = || proto::Mutation {
        bound_debits: Vec::new(),
        op: Some(proto::mutation::Op::DeleteRow(proto::Delete { row: Some(proto::RowId {
            table: Some(items()), id: Bytes::from_static(b"a"), place: Bytes::from_static(b"public"),
        }), units: Vec::new() })),
    };
    let asks = |mutations: Vec<proto::Mutation>, alternative: Option<proto::Alternative>| {
        let request = proto::SubmitRequest { mutations, alternative, ..submit(1) };
        crate::protocol::lower_submit_branches(&request, &rtdb_budget::memory::MemoryBudget::new(1 << 26))
            .is_ok_and(|(ops, alternative)| rtdb_typed::submit::erases_only(&ops, alternative.as_ref()))
    };
    assert!(asks(vec![erase()], None), "an erase-only submit");
    assert!(asks(vec![erase(), erase()], None), "several erases");
    assert!(!asks(vec![erase(), delete()], None), "an erase beside a delete");
    assert!(!asks(vec![delete()], None), "a delete");
    assert!(!asks(vec![items_put(0)], None), "a put");
    assert!(!asks(Vec::new(), None), "no mutation");
    let guarded = |on_false| Some(proto::Alternative {
        condition: Some(proto::alternative::Condition::Guards(proto::AssertionGroup { guards: vec![unchanged(b"public", 0)] })),
        on_false,
    });
    assert!(asks(vec![erase()], guarded(vec![erase()])), "both branches erase");
    assert!(asks(Vec::new(), guarded(vec![erase()])), "an erase-only alternative with no primary mutation");
    assert!(!asks(Vec::new(), guarded(Vec::new())), "no mutation in either branch");
    assert!(!asks(vec![erase()], guarded(vec![delete()])), "the alternative deletes");
    assert!(!asks(Vec::new(), guarded(vec![delete()])), "an alternative that deletes, with no primary mutation");
    let add = proto::BoundedAdd {
        bound_debits: Default::default(),
        table: Some(items()), place: Bytes::from_static(b"public"), id: Bytes::from_static(b"a"), column: "count".into(),
        delta: Some(1), min: Some(0), max: Some(10), overflow: proto::Overflow::Refuse.into(), expires_at_micros: None,
        units_on_create: Vec::new(),
        bindings: Vec::new(),
    };
    let adds = Some(proto::Alternative {
        condition: Some(proto::alternative::Condition::Adds(proto::BoundedAddGroup { adds: vec![add] })), on_false: vec![erase()],
    });
    assert!(!asks(vec![erase()], adds), "a condition that adds");
}

#[test]
fn an_armed_deadline_page_names_its_pool_table_and_an_ordered_window_and_at_most_128_deadlines() {
    let request = proto::ArmedDeadlinesRequest {
        pool: "pool".into(), not_before_micros: Some(0), through_micros: Some(1_000),
        table: Some(proto::Table { schema: "app".into(), name: "ranges".into() }),
        row_key_prefix: Bytes::from_static(b"timer/"), purpose: "owner".into(), limit: 128,
        ..Default::default()
    };
    assert!(DecodedArmedDeadlines::try_from(request.clone()).is_ok());
    assert!(DecodedArmedDeadlines::try_from(proto::ArmedDeadlinesRequest { purpose: String::new(), ..request.clone() }).is_ok(),
        "an empty purpose selects every purpose");
    for invalid in [
        proto::ArmedDeadlinesRequest { pool: String::new(), ..request.clone() },
        proto::ArmedDeadlinesRequest { table: None, ..request.clone() },
        proto::ArmedDeadlinesRequest { not_before_micros: Some(2_000), ..request.clone() },
        proto::ArmedDeadlinesRequest { not_before_micros: None, ..request.clone() },
        proto::ArmedDeadlinesRequest { through_micros: None, ..request.clone() },
        proto::ArmedDeadlinesRequest { row_key_prefix: Bytes::from(vec![0; 4097]), ..request.clone() },
        proto::ArmedDeadlinesRequest { continuation: Some(Bytes::new()), ..request.clone() },
    ] {
        assert_eq!(DecodedArmedDeadlines::try_from(invalid).unwrap_err().code(), tonic::Code::InvalidArgument);
    }
    assert!(DecodedArmedDeadlines::try_from(proto::ArmedDeadlinesRequest { limit: 129, ..request }).is_err());
}

#[tokio::test]
async fn a_raise_of_a_retired_ancestor_incarnations_floor_reaches_the_descendants_feed_once_under_each_interests_own_authority() {
    use proto::changes_reply::Outcome;

    let backend = FeedBackend::at(9);
    backend.grant(b"custody", Grant { reads_floors: true, ..Grant::default() });
    backend.grant(b"reader", Grant::default());
    *backend.floors.lock().unwrap() = Some(restored_floors(2, 2, 2));
    let (commands, mut replies) = open_feed(&backend, feed_open(9), 1 << 20);
    admit_test_authority(&commands, &mut replies, 1, b"reader").await;
    register_as(&commands, 1, at_home(), 1);
    assert!(matches!(next_outcome(&mut replies).await, Outcome::Registered(_)));
    admit_test_authority(&commands, &mut replies, 2, b"custody").await;
    register_as(&commands, 2, at_home(), 2);
    assert!(matches!(next_outcome(&mut replies).await, Outcome::Registered(_)));
    assert!(poll!(replies.next()).is_pending(), "the baseline floors are not pushed");

    // The raise to 4 lifts the floor of birth, the incarnation the restore at 7 retired, inside its kept history: it
    // reaches the feed of the live incarnation the restore opened, under the one interest whose authority reads floors.
    let raised = restored_floors(4, 4, 4);
    assert_eq!(raised.incarnations[1].floor, Some(cut(4)));
    backend.raise(4, raised.clone());
    assert_eq!(
        next_outcome(&mut replies).await,
        Outcome::FloorsAdvanced(proto::RestorableFloorsAdvanced { at: 9, floors: Some(sealed(raised)), interests: vec![2] }),
    );
    assert!(poll!(replies.next()).is_pending(), "one advance, pushed once");

    // A read finding every floor lowered (a promotable fork born at 3) is no advance.
    backend.raise(5, restored_floors(4, 3, 3));
    assert!(poll!(replies.next()).is_pending());

    // The next raise lifts them again, the retired ancestor's to its restore's cap.
    let capped = restored_floors(6, 6, 5);
    backend.raise(6, capped.clone());
    assert_eq!(
        next_outcome(&mut replies).await,
        Outcome::FloorsAdvanced(proto::RestorableFloorsAdvanced { at: 9, floors: Some(sealed(capped)), interests: vec![2] }),
    );
}

#[tokio::test]
async fn retained_floor_advance_wakes_held_changes_and_registration_can_catch_up() {
    use proto::changes_reply::Outcome;

    let backend = FeedBackend::at(9);
    backend.grant(b"custody", Grant { reads_floors: true, ..Grant::default() });
    backend.grant(b"reader", Grant::default());
    let retained = |collected_before| proto::RetainedFloor {
        floor: Some(cut(7)), collected_before, seal: Bytes::new(),
    };
    backend.retained.send_replace(Some(retained(0)));
    let (commands, mut replies) = open_feed(&backend, feed_open(9), 1 << 20);
    admit_test_authority(&commands, &mut replies, 1, b"reader").await;
    register_as(&commands, 1, at_home(), 1);
    assert!(matches!(next_outcome(&mut replies).await, Outcome::Registered(_)));
    admit_test_authority(&commands, &mut replies, 2, b"custody").await;
    register_as(&commands, 2, at_home(), 2);
    assert!(matches!(next_outcome(&mut replies).await, Outcome::Registered(_)));
    assert!(poll!(replies.next()).is_pending());

    backend.retained.send_replace(Some(retained(6)));
    let signed = proto::RetainedFloor { seal: Bytes::from_static(b"sealed-retained"), ..retained(6) };
    assert_eq!(next_outcome(&mut replies).await, Outcome::RetainedFloorAdvanced(proto::RetainedFloorAdvanced {
        at: 9, retained: Some(signed.clone()), interests: vec![2],
    }));
    backend.retained.send_replace(Some(retained(6)));
    assert!(poll!(replies.next()).is_pending());

    register_as(&commands, 3, at_home(), 2);
    assert!(matches!(next_outcome(&mut replies).await, Outcome::Registered(_)));
    assert_eq!(next_outcome(&mut replies).await, Outcome::RetainedFloorAdvanced(proto::RetainedFloorAdvanced {
        at: 9, retained: Some(signed), interests: vec![3],
    }));
    assert!(poll!(replies.next()).is_pending());
}

#[tokio::test]
async fn a_floor_advance_no_interests_authority_admits_is_not_pushed_whatever_the_opener() {
    let backend = FeedBackend::at(3);
    *backend.floors.lock().unwrap() = Some(restored_floors(2, 2, 2));
    let (commands, mut replies) = open_feed(&backend, feed_open(3), 1 << 20);
    register(&commands, 1, at_home());
    assert!(matches!(next_outcome(&mut replies).await, proto::changes_reply::Outcome::Registered(_)));
    backend.raise(4, restored_floors(4, 4, 4));
    assert!(poll!(replies.next()).is_pending());
}

#[tokio::test]
async fn a_feed_on_a_listener_serving_no_floors_waits_on_no_raise() {
    let backend = FeedBackend::at(3);
    backend.grant(b"custody", Grant { reads_floors: true, ..Grant::default() });
    let (commands, mut replies) = open_feed(&backend, feed_open(3), 1 << 20);
    admit_test_authority(&commands, &mut replies, 1, b"custody").await;
    register_as(&commands, 1, at_home(), 1);
    assert!(matches!(next_outcome(&mut replies).await, proto::changes_reply::Outcome::Registered(_)));
    backend.raise(4, restored_floors(4, 4, 4));
    assert!(poll!(replies.next()).is_pending());
}

#[test]
fn floors_rise_when_the_database_or_a_listed_incarnation_rises_and_never_when_a_fork_lowers_them() {
    let base = restored_floors(4, 4, 4);
    assert!(!verbs::floors_rose(&base, &base));
    assert!(verbs::floors_rose(&base, &restored_floors(5, 5, 5)));
    assert!(!verbs::floors_rose(&base, &restored_floors(4, 3, 3)), "a new promotable fork lowers them");
    assert!(verbs::floors_rose(&restored_floors(4, 3, 3), &base), "its disposal lifts the incarnations, not the database");
    assert!(verbs::floors_rose(&restored_floors(4, 4, 3), &base), "the retired ancestor alone");
}

#[test]
fn a_fired_deadline_page_names_its_pool_table_and_one_purpose_and_at_most_128_dues() {
    let request = proto::FiredDeadlinesRequest {
        pool: "pool".into(), table: Some(proto::Table { schema: "app".into(), name: "ranges".into() }),
        purpose: "owner".into(), row_key_prefix: Bytes::from_static(b"range/"), limit: 128,
        ..Default::default()
    };
    let one_each = proto::FiredDeadlinesRequest { pool: "pool".into(), one_per_database: true, ..Default::default() };
    assert!(DecodedFiredDeadlines::try_from(request.clone()).is_ok());
    assert!(DecodedFiredDeadlines::try_from(one_each.clone()).is_ok(), "one due per database needs no table and no purpose");
    assert!(DecodedFiredDeadlines::try_from(proto::FiredDeadlinesRequest { row_key_prefix: Bytes::new(), ..request.clone() }).is_ok(),
        "an empty prefix selects every row key of the table");
    for invalid in [
        proto::FiredDeadlinesRequest { pool: String::new(), ..request.clone() },
        proto::FiredDeadlinesRequest { table: None, ..request.clone() },
        proto::FiredDeadlinesRequest { table_prefix: request.table.clone(), ..request.clone() },
        proto::FiredDeadlinesRequest {
            table: None, table_prefix: Some(proto::Table { schema: "app".into(), name: String::new() }), ..request.clone()
        },
        proto::FiredDeadlinesRequest { purpose: String::new(), ..request.clone() },
        proto::FiredDeadlinesRequest { purpose: "a/b".into(), ..request.clone() },
        proto::FiredDeadlinesRequest { row_key_prefix: Bytes::from(vec![0; 4097]), ..request.clone() },
        proto::FiredDeadlinesRequest { continuation: Some(Bytes::new()), ..request.clone() },
        proto::FiredDeadlinesRequest { one_per_database: true, ..request.clone() },
        proto::FiredDeadlinesRequest { one_per_database: true, purpose: "owner".into(), ..one_each.clone() },
        proto::FiredDeadlinesRequest { row_key_prefix: Bytes::from_static(b"range/"), ..one_each.clone() },
        proto::FiredDeadlinesRequest { limit: 129, ..one_each.clone() },
    ] {
        assert_eq!(DecodedFiredDeadlines::try_from(invalid).unwrap_err().code(), tonic::Code::InvalidArgument);
    }
    assert!(DecodedFiredDeadlines::try_from(proto::FiredDeadlinesRequest {
        table: None, table_prefix: request.table.clone(), ..request.clone()
    }).is_ok());
    assert!(DecodedFiredDeadlines::try_from(proto::FiredDeadlinesRequest { limit: 129, ..request }).is_err());
}

fn raised(requested: u64, raised_to: u64, clamp: Option<proto::FloorClamp>) -> proto::RaisedFloor {
    proto::RaisedFloor {
        requested,
        raised_to,
        floor: Some(proto::Cut { database_id: Bytes::copy_from_slice(&DATABASE), position: Some(raised_to), time_micros: Some(1) }),
        clamp,
        seal: Bytes::new(),
    }
}

#[tokio::test]
async fn a_raise_answers_where_it_went_and_refuses_an_answer_above_its_ask_or_off_its_clamp() {
    use proto::raise_floor_reply::Outcome;
    let request = proto::RaiseFloorRequest { database_id: Bytes::copy_from_slice(&DATABASE), floor: Some(9), ..Default::default() };
    let decoded = DecodedRaiseFloor::try_from(&request).unwrap();
    let pins = proto::HoldingPins { name: "feed".into(), time_micros: Some(3), expires_micros: Some(8), pins: Some(2) };
    let hold = Some(proto::FloorClamp { holder: proto::FloorHolder::Hold as i32, at: 5, pins: Some(pins.clone()) });
    let answer = raised(9, 5, hold.clone());

    let reply = verbs::raise_floor(BOUND, decoded, |requested| async move {
        assert_eq!(requested, Version(9));
        Ok(answer)
    }).await.unwrap();
    assert!(matches!(reply.outcome, Some(Outcome::Raised(ref answer)) if answer.clamp == hold));

    for wrong in [raised(10, 10, None), raised(9, 10, None), raised(9, 5, None), raised(9, 4, hold),
                  raised(9, 5, Some(proto::FloorClamp { holder: proto::FloorHolder::ForkBirth as i32, at: 5, pins: Some(pins) })),
                  raised(9, 5, Some(proto::FloorClamp { holder: proto::FloorHolder::Hold as i32, at: 5, pins: Some(proto::HoldingPins::default()) })),
                  raised(9, 5, Some(proto::FloorClamp { holder: proto::FloorHolder::Unspecified as i32, at: 5, pins: None }))] {
        assert!(verbs::raise_floor(BOUND, decoded, |_| async move { Ok(wrong) }).await.is_err());
    }
    let other = proto::RaiseFloorRequest { database_id: Bytes::from_static(&[3; 16]), ..request };
    let refused = verbs::raise_floor(BOUND, DecodedRaiseFloor::try_from(&other).unwrap(), |_| async {
        panic!("dispatched a raise for a rebound database")
    }).await.unwrap();
    assert!(matches!(refused.outcome, Some(Outcome::Refusal(_))), "another database is refused before the raise");
    assert!(DecodedRaiseFloor::try_from(&proto::RaiseFloorRequest::default()).is_err(),
        "a malformed database id is an invalid request");
}

#[tokio::test]
async fn stale_keyed_order_is_indeterminate_in_hosted_submit_and_status() {
    use crate::verbs::SubmitSession;
    use crate::protocol::{DecodedSubmit, SubmitAnswer, WriterBinding, receipt_submit};
    use rtdb_typed::submit::{AdapterReceipt, Evidence, Refusal as TypedRefusal, WindowSide};
    use rtdb_value::{coord::{Cut as Basis, DatabaseId, LogId, WriterEpoch}, error::Anomaly, timestamp::Timestamp};
    use crate::protocol::{
        decode_status_refusal, status_from_anomaly,
        proto::{Empty, refusal::{self, Effect, Reason}},
        status::{indeterminate_submit, reason_for_anomaly},
    };

    let database = DatabaseId([4; 16]);
    let writer = WriterBinding { database, db_log: LogId::of(database), epoch: WriterEpoch(1) };
    let request = proto::SubmitRequest {
        database_id: Bytes::copy_from_slice(&database.0),
        retry_identity: Some(proto::RetryKey { kind: Some(proto::retry_key::Kind::Perpetual(Bytes::from_static(&[9; 16]))) }),
        within: Some(proto::HistoryWindow::open()), bound: Some(proto::submit_request::Bound::of(None)), incarnation: Some(proto::submit_request::Incarnation::of(None)), ..Default::default()
    };
    let receipt = |evidence| AdapterReceipt {
        basis: Basis::new(database.0, 8), system_time: Timestamp(40), adapter: Some(evidence),
        reservation_guard: None, admission: None, decision: None, replayed: false,
    };
    let stale = rtdb_tx::transact::reservation_order_refusal(
        rtdb_tx::transact::reservation_restored(database.0, 12, 8, Some(40)),
    );
    let undone = reason_for_anomaly(&stale);
    assert!(matches!(&undone, Reason::Undone(details) if details.cap.as_ref().is_some_and(|cut| cut.position == Some(8))));
    let answers = [
        (Ok(indeterminate_submit(undone.clone())), undone.clone(), Effect::MayHaveApplied),
        (Ok(indeterminate_submit(Reason::Unsupported(refusal::Unsupported { feature: "cut".into() }))),
            Reason::Unsupported(refusal::Unsupported { feature: "cut".into() }), Effect::MayHaveApplied),
        (receipt_submit(database, &receipt(Evidence::Unrecorded(TypedRefusal::IncarnationChanged))),
            Reason::IncarnationChanged(Empty {}), Effect::MayHaveApplied),
        (receipt_submit(database, &receipt(Evidence::Refused(TypedRefusal::OutsideWindow(WindowSide::Late)))),
            Reason::OutsideWindow(refusal::OutsideWindow { side: refusal::outside_window::Side::Late.into() }),
            Effect::NotApplied),
    ];
    for (outcome, reason, effect) in answers {
        let outcome = outcome.map_err(WriteRefused::open);
        let decoded = DecodedSubmit::decode(&request, 128, &rtdb_budget::memory::MemoryBudget::new(1 << 26)).unwrap();
        let answer = SubmitSession::new(writer).submit(decoded, |_, _| std::future::ready(SubmitAnswer { outcome, work: None })).await.unwrap();
        assert_eq!(answer.next.is_none(), effect == Effect::MayHaveApplied, "a later request never overtakes an open one");
        let Some(proto::submit_reply::Outcome::Refusal(refusal)) = answer.reply.outcome else { panic!("expected a refusal") };
        assert_eq!(refusal.effect(), effect);
        assert_eq!(refusal.recorded_cut.as_ref().map(|cut| (cut.database_id.clone(), cut.position, cut.time_micros)),
            (effect == Effect::NotApplied).then(|| (request.database_id.clone(), Some(8), Some(40))));
        assert_eq!(refusal.reason, Some(reason));
    }

    let erased = |answer: proto::AnswerErased| proto::SubmitReply {
        database_id: request.database_id.clone(), outcome: Some(proto::submit_reply::Outcome::AnswerErased(answer)), ..Default::default()
    };
    let bare = proto::AnswerErased {
        cut: Some(proto::Cut { database_id: request.database_id.clone(), position: Some(6), time_micros: None }), ..Default::default()
    };
    let outcome = receipt_submit(database, &receipt(Evidence::Unrecorded(TypedRefusal::RetryUnverifiable {
        position: rtdb_value::coord::Version(6),
    }))).map_err(WriteRefused::open);
    let decoded = DecodedSubmit::decode(&request, 128, &rtdb_budget::memory::MemoryBudget::new(1 << 26)).unwrap();
    let answer = SubmitSession::new(writer).submit(decoded, |_, _| std::future::ready(SubmitAnswer { outcome, work: None })).await.unwrap();
    assert_eq!(answer.reply, erased(bare.clone()), "a decided key is its own outcome, at its own position and not at the head's");
    let timed = proto::AnswerErased { cut: bare.cut.clone().map(|cut| proto::Cut { time_micros: Some(40), ..cut }), ..bare.clone() };
    let unplaced = proto::AnswerErased { cut: bare.cut.clone().map(|cut| proto::Cut { position: Some(0), ..cut }), ..bare.clone() };
    let elsewhere = proto::AnswerErased { cut: bare.cut.clone().map(|cut| proto::Cut { database_id: Bytes::from_static(&[3; 16]), ..cut }), ..bare };
    for wrong in [timed, unplaced, elsewhere] {
        let decoded = DecodedSubmit::decode(&request, 128, &rtdb_budget::memory::MemoryBudget::new(1 << 26)).unwrap();
        let outcome = Ok(crate::protocol::SubmitResult::AnswerErased(wrong));
        assert!(SubmitSession::new(writer).submit(decoded, |_, _| std::future::ready(SubmitAnswer { outcome, work: None })).await.is_err());
    }

    let status = status_from_anomaly(stale, RefusalEffect::NotApplied);
    for converted in [status.clone(), status_after_handoff(Verb::Publish, status)] {
        let refusal = decode_status_refusal(&converted).unwrap();
        assert_eq!(refusal.effect(), Effect::MayHaveApplied);
        assert_eq!(refusal.reason, Some(undone.clone()));
    }
    let cut_read = Anomaly::cut_undone(database.0, 12, 8, Some(40));
    let status = status_from_anomaly(cut_read, RefusalEffect::NotApplied);
    assert_eq!(decode_status_refusal(&status).unwrap(), proto::Refusal::new(undone, RefusalEffect::NotApplied));
}

#[test]
fn arm_observations_round_trip_on_both_wire_arms() {
    let database = DatabaseId([6; 16]);
    let log = LogId::of(database);
    let observed = |byte| tx::Guard::Witnessed { sealed: vec![byte; 32] };
    let request = tx::Submit {
        fence_lineage: None, blinding: None,
        database_id: log.bytes(), retry_key: rtdb_value::retry_identity::RetryIdentity::perpetual([7; 16]).unwrap(), guards: vec![observed(1)], within: None,
        ops: vec![tx::Mutation::Observe(observed(2))],
        alternative: Some(tx::Alternative {
            condition: tx::Condition::Guards(tx::AssertionGroup::new(vec![observed(3)]).unwrap()),
            on_false: vec![tx::Mutation::Observe(observed(4))],
        }),
    };
    let wire = typed_wire::submit_to_wire(&request, database, "ledger-data", None, None).unwrap();
    let lower = DecodedSubmit::decode(&wire, wire.encoded_len(), &rtdb_budget::memory::MemoryBudget::new(1 << 26)).unwrap().order.unwrap().transaction.unwrap();
    assert_eq!(lower.bind(log), request);
    assert!(super::data_features().iter().any(|name| name == "typed.arm-observations"));
}

#[test]
fn tenure_fence_submit_carries_claims_and_returns_committed_noop_values() {
    use rtdb_tx::transact::FencePremises;
    use crate::protocol::receipt_submit;
    use rtdb_typed::fence::{FenceClaim, FenceId, FenceIncarnation, FenceKey, FenceLineage, FenceNamespace, FenceState, FenceValue, FenceWrite};
    use rtdb_value::{coord::{Cut, LogCut, Version}, timestamp::Timestamp};

    let database = DatabaseId([6; 16]);
    let log = LogId::of(database);
    let lineage = FenceLineage::first(DatabaseId([7; 16]));
    let key = FenceKey { lineage, slot: 2 };
    let id = FenceId { namespace: FenceNamespace([5; 32]), key };
    let operation = FenceWrite::Raise { key, value: FenceValue::at(9).unwrap(), issued_under: None };
    let submit = tx::Submit {
        fence_lineage: rtdb_typed::fence::FenceLineageName::new("installation-a"), blinding: None,
        database_id: log.bytes(), retry_key: rtdb_value::retry_identity::RetryIdentity::perpetual([7; 16]).unwrap(), guards: vec![],
        ops: vec![tx::Mutation::Fence(operation)], alternative: None, within: None,
    };
    let wire = typed_wire::submit_to_wire(&submit, database, "ledger-data", None, None).unwrap();
    let claim = FenceClaim { fence: id, value: std::num::NonZeroU64::MIN };
    let incarnation = FenceIncarnation { database, marker: Version(2) };
    let wire = typed_wire::fences::submit_premises(wire, &[claim], Some(incarnation));
    let mut lowered = DecodedSubmit::decode(&wire, wire.encoded_len(), &rtdb_budget::memory::MemoryBudget::new(1 << 26)).unwrap().order.unwrap().transaction.unwrap();
    assert_eq!(std::mem::take(&mut lowered.fences), FencePremises { claims: vec![claim], expected_incarnation: Some(incarnation) });
    assert_eq!(lowered.bind(log).ops, submit.ops);

    let cut = Cut::new(database.0, 12);
    let time = Timestamp(1_000);
    let head = tx::Head { cut: LogCut { log, through: cut.version() }, time: Some(time) };
    let fence = FenceState { fence: id, value: FenceValue::at(9).unwrap(), raised_at: Version(8) };
    let receipt = tx::AdapterReceipt {
        basis: cut, system_time: time, reservation_guard: None, admission: None, decision: None, replayed: false,
        adapter: Some(tx::Evidence::Validated { head, branch: tx::Branch::Primary, fences: Some(vec![fence]) }),
    };
    let Ok(SubmitResult::FenceNoop(answer)) = receipt_submit(database, &receipt) else { panic!("fence no-op") };
    assert_eq!(answer.cut.as_ref().unwrap().position.unwrap(), 12);
    assert_eq!(typed_wire::fences::state(&answer.fences[0]).unwrap(), fence);
    assert!(super::data::applied(&answer, &database.0).is_err());
    assert!(super::data::fence_noop(&answer, &database.0).is_ok());
    for extra in [
        proto::Applied { commit: Some(Default::default()), ..answer.clone() },
        proto::Applied { write_admission: Some(Default::default()), ..answer.clone() },
        proto::Applied { replayed: true, ..answer },
    ] {
        assert!(super::data::fence_noop(&extra, &database.0).is_err());
    }
}

#[test]
fn adapter_read_page_validates_clock_bounds_evidence() {
    let (register_version, register_digest) = ungrouped_register();
    let valid_bounds = rtdb_value::lapse::ClockBounds::new(500_000, 10_000_000, 3_000).unwrap();
    let page = proto::ReadPage {
        cut: Some(cut(1)),
        complete: true,
        register_version,
        register_digest,
        clock_bounds: Some(rtdb_adapter_api::evidence::clock_bounds::encode_unsealed(valid_bounds).unwrap()),
        ..Default::default()
    };
    assert!(data::read_page(&page, 0, false).is_ok());

    let behind_gt_ahead = proto::ReadPage {
        clock_bounds: Some(proto::ClockBoundsEvidence {
            max_behind_us: 2_000_000,
            max_ahead_us: 1_000_000,
            max_rate_ppm: 500,
            seal: Bytes::new(),
        }),
        ..page.clone()
    };
    assert!(data::read_page(&behind_gt_ahead, 0, false).is_err());

    let excessive_rate = proto::ReadPage {
        clock_bounds: Some(proto::ClockBoundsEvidence {
            max_behind_us: 0,
            max_ahead_us: 1_500_000,
            max_rate_ppm: 500_000,
            seal: Bytes::new(),
        }),
        ..page
    };
    assert!(data::read_page(&excessive_rate, 0, false).is_err());
}

#[tokio::test]
async fn read_pin_register_answers_the_bound_register_and_refuses_another_database() {
    use rtdb_history::history_pin::{DEFAULT_PIN_LIMITS, PinAccountOccupancy, PinOccupancy, PinRegister};
    use proto::read_pin_register_reply::Outcome;

    let evidence = proto::AnswerEvidence { cut: Some(cut(5)), ..Default::default() };
    let answer = |accounts: Vec<rtdb_adapter_api::typed::FeedPinAccount>| (proto::PinRegister::from(PinRegister {
        limits: DEFAULT_PIN_LIMITS,
        occupancy: PinOccupancy { read: 1, durable: 192, system: 2 },
        accounts: accounts.into_iter().map(|account| PinAccountOccupancy { holder: account.holder, quota: account.quota, live: 1 })
            .collect(),
        holding: None,
    }), evidence.clone());
    let orders = proto::PinAccount { holder: Bytes::from_static(b"orders"), quota: Some(4) };
    let bound = proto::ReadPinRegisterRequest {
        database_id: Bytes::copy_from_slice(&DATABASE), database: String::new(), accounts: vec![orders.clone()],
    };
    let read = verbs::read_pin_register(BOUND, &bound, |accounts| async move { Ok(answer(accounts)) }).await.unwrap();
    let Some(Outcome::Register(register)) = read.outcome else { panic!("the bound register is read") };
    assert_eq!(read.evidence, Some(evidence.clone()), "the register names the cut it was counted at");
    assert_eq!(register.accounts, vec![proto::PinRegisterAccount { holder: Bytes::from_static(b"orders"), quota: 4, live: 1 }],
        "each named account is answered, in request order");

    let other = proto::ReadPinRegisterRequest { database_id: Bytes::copy_from_slice(&[18; 16]), ..bound.clone() };
    let refused = verbs::read_pin_register(BOUND, &other, |accounts| async move { Ok(answer(accounts)) }).await.unwrap();
    assert!(matches!(refused.outcome, Some(Outcome::Refusal(_))), "a body naming another database never reads the bound register");
    assert!(refused.evidence.is_none());

    let unnamed = proto::ReadPinRegisterRequest { accounts: vec![proto::PinAccount { holder: Bytes::new(), quota: Some(1) }], ..bound };
    assert!(verbs::read_pin_register(BOUND, &unnamed, |accounts| async move { Ok(answer(accounts)) }).await.is_err(),
        "an account with no holder is an invalid request");
}
