use std::sync::{
    Mutex,
    atomic::{AtomicBool, AtomicU64, Ordering},
};

use futures::{poll, stream};
use tokio::sync::Semaphore;

use super::*;

const DATABASE: [u8; 16] = [17; 16];
const BOUND: DatabaseId = DatabaseId(DATABASE);

fn ungrouped_register() -> (u32, Bytes) {
    let register = rtdb_format::census::CensusRegister::ungrouped();
    (register.version(), Bytes::copy_from_slice(&register.digest()))
}

fn schema(verb: &'static str) -> FlightData {
    let schema = Rows::schema();
    let mut frame: FlightData = SchemaAsIpc::new(&schema, &IpcWriteOptions::default()).into();
    frame.flight_descriptor = Some(FlightDescriptor::new_cmd(verb));
    frame
}

#[test]
fn adapter_command_frame_rejects_invalid_submit_schema() {
    let mut first = schema("rtdb.data.v1.submit");
    assert_eq!(verb_from_frame(&first).unwrap(), Verb::Submit);

    first.app_metadata = Bytes::from_static(b"unexpected");
    assert_eq!(
        verb_from_frame(&first).unwrap_err().code(),
        tonic::Code::InvalidArgument
    );

    let wrong = Schema::empty();
    let mut first: FlightData = SchemaAsIpc::new(&wrong, &IpcWriteOptions::default()).into();
    first.flight_descriptor = Some(FlightDescriptor::new_cmd("rtdb.data.v1.submit"));
    assert_eq!(
        verb_from_frame(&first).unwrap_err().code(),
        tonic::Code::InvalidArgument
    );

    first.data_header = Bytes::new();
    assert_eq!(
        verb_from_frame(&first).unwrap_err().code(),
        tonic::Code::InvalidArgument
    );
}

#[test]
fn adapter_command_frame_rejects_an_unknown_descriptor() {
    let first = schema("rtdb.data.v1.unknown");
    assert_eq!(
        verb_from_frame(&first).unwrap_err().code(),
        tonic::Code::Unimplemented
    );
}

fn frame(request: impl Message, rows: Rows) -> Result<FlightData, Status> {
    encode_frame(request, rows, &IpcWriteOptions::default())
}

fn opaque_rows() -> Rows {
    Rows::new(
        RecordBatch::try_new(
            Rows::schema(),
            vec![
                Arc::new(BinaryArray::from_vec(vec![b"\x00\xfe", b"key"])),
                Arc::new(BinaryArray::from_opt_vec(vec![
                    Some(b"\xff\x00\x80"),
                    Some(b""),
                ])),
                Arc::new(Int64Array::new_null(2)),
            ],
        )
        .unwrap(),
    )
    .unwrap()
}

fn submit(tag: i64) -> proto::SubmitRequest {
    let mut key = [0u8; 16];
    key[..8].copy_from_slice(&tag.to_le_bytes());
    proto::SubmitRequest {
        database_id: Bytes::from_static(&DATABASE),
        retry_key: Bytes::copy_from_slice(&key),
        ..Default::default()
    }
}

fn submit_tag(request: &proto::SubmitRequest) -> i64 {
    i64::from_le_bytes(request.retry_key[..8].try_into().unwrap())
}

fn cut(position: u64) -> proto::Cut {
    proto::Cut {
        database_id: Bytes::from_static(&DATABASE),
        position,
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
    change_ready: Option<Arc<AtomicBool>>,
    restored: Option<(u64, u64)>,
    erased: Arc<Mutex<Vec<proto::EraseRequest>>>,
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
            change_ready: None,
            restored: None,
            erased: Default::default(),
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

#[async_trait::async_trait]
impl SubmitBackend for TestBackend {
    fn bind_writer(&self) -> Outcome<WriterBinding> {
        Ok(WriterBinding {
            database: BOUND,
            db_log: KernelDatabaseId([17; 32]),
            epoch: WriterEpoch(self.writer_epoch.load(Ordering::Acquire)),
        })
    }

    async fn submit(
        &self,
        writer: WriterBinding,
        request: proto::SubmitRequest,
        _: Rows,
    ) -> Outcome<SubmitResult> {
        let epoch = self.writer_epoch.load(Ordering::Acquire);
        if writer.epoch != WriterEpoch(epoch) {
            return Err(proto::refusal::Reason::Fenced(proto::refusal::Fenced {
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
            return Ok(SubmitResult::RecordedRefusal {
                cut: cut.clone(),
                reason: reason.clone(),
            });
        }
        Ok(SubmitResult::Validated(proto::Validated {
            cut: Some(cut(time as u64)),
            took_alternative: false,
        }))
    }
}

#[async_trait::async_trait]
impl Backend for TestBackend {
    async fn read(&self, request: proto::ReadRequest) -> Outcome<ReadStream> {
        let chunks = if request.stream_all {
            let rows = opaque_rows();
            [false, true]
                .into_iter()
                .enumerate()
                .map(|(index, complete)| {
                    let position = if complete && self.changed_read_cut {
                        2
                    } else {
                        1
                    };
                    let (register_version, register_digest) = ungrouped_register();
                    Ok((
                        proto::ReadPage {
                            cut: Some(cut(position)),
                            pages: vec![proto::RangePage {
                                rows: 1,
                                resume: None,
                            }],
                            complete,
                            register_version,
                            register_digest,
                            ..Default::default()
                        },
                        Rows(rows.0.slice(index, 1)),
                    ))
                })
                .collect()
        } else {
            let (register_version, register_digest) = ungrouped_register();
            vec![Ok((
                proto::ReadPage {
                    cut: Some(cut(1)),
                    pages: vec![],
                    complete: true,
                    register_version,
                    register_digest,
                    ..Default::default()
                },
                Rows::empty(),
            ))]
        };
        Ok(stream::iter(chunks).boxed())
    }
}

#[async_trait::async_trait]
impl ChangesBackend for TestBackend {
    fn monotonic(&self) -> &dyn rtdb_effects::Monotonic { &crate::protocol::TestClock }

    async fn changes(
        &self,
        request: &proto::ChangesRequest,
        wait: Wait,
    ) -> Outcome<ChangePoll> {
        if let Some((cap, at)) = self.restored {
            return Ok(Poll::Ready(ChangeResponse::Restored {
                cap,
                at,
                cap_time_micros: Some(5),
            }));
        }
        let Some(ready) = &self.change_ready else {
            return Err(proto::refusal::Reason::CursorExpired(
                proto::refusal::CursorExpired { floor: Some(cut(42)), restores: None, keeper_feed_floor: None },
            ));
        };
        if !ready.load(Ordering::Acquire) {
            assert_eq!(wait, Wait::BeforeDeadline);
            return Ok(Poll::Pending { observed: 4 });
        }
        Ok(Poll::Ready(ChangeResponse::Page(
            proto::ChangePage {
                after: request.after,
                through: Some(cut(7)),
                seen: 7,
                admitted_through: 7,
                groups: vec![],
                sealed: None,
            },
            Rows::empty(),
        )))
    }

    async fn wait_for_changes(&self, _: &proto::ChangesRequest, observed: u64) -> Outcome<()> {
        assert_eq!(observed, 4);
        self.change_ready
            .as_ref()
            .unwrap()
            .store(true, Ordering::Release);
        Ok(())
    }
}

#[async_trait::async_trait]
impl HandoffBackend for TestBackend {
    async fn handoff(&self, request: proto::HandoffRequest) -> Outcome<(WriterEpoch, proto::Handoff)> {
        let current = self.writer_epoch.load(Ordering::Acquire);
        if request.from_epoch.is_some_and(|epoch| epoch != current) {
            return Err(proto::refusal::Reason::Fenced(proto::refusal::Fenced {
                epoch: Some(current),
            }));
        }
        if current == u64::MAX {
            return Err(proto::refusal::Reason::EpochExhausted(proto::Empty {}));
        }
        self.writer_epoch
            .store(self.handed_off.epoch, Ordering::Release);
        Ok((WriterEpoch(current), self.handed_off.clone()))
    }
}

#[async_trait::async_trait]
impl HoldBackend for TestBackend {
    async fn hold(&self, request: FeedHoldRequest) -> Outcome<proto::Cut> {
        use rtdb_value::{timestamp::Timestamp, coord::Version};

        assert_eq!(
            request,
            FeedHoldRequest {
                database: BOUND,
                client_id: 3,
                after: Version(1),
                until: Timestamp(99),
            }
        );
        Ok(self.recorded_hold.clone())
    }

    async fn unhold(&self, hold_id: u64) -> Outcome<()> {
        assert_eq!(hold_id, 3);
        Ok(())
    }
}

#[async_trait::async_trait]
impl EraseBackend for TestBackend {
    async fn erase(&self, request: proto::EraseRequest) -> Outcome<proto::EraseRecorded> {
        let mut erased = self.erased.lock().unwrap();
        let original = erased
            .iter()
            .position(|earlier| earlier.retry_key == request.retry_key)
            .unwrap_or_else(|| {
                erased.push(request.clone());
                erased.len() - 1
            });
        if erased[original] != request {
            return Err(proto::refusal::Reason::KeyConflict(proto::Empty {}));
        }
        let position = 10 + original as u64;
        Ok(proto::EraseRecorded {
            cut: Some(cut(position)),
            erase_by_micros: 51 + 1_000,
            resolved: 1,
            unmatched: Vec::new(),
            evidence: Some(held_evidence(position as u8)),
            inflight_micros: 3_600_000_000,
        })
    }
}

#[test]
fn adapter_contract_opaque_values_share_the_received_ipc_buffer() {
    let encoded = frame(submit(51), opaque_rows()).unwrap();
    let flight_body = encoded.data_body.clone();
    let (_, rows) = decode_frame::<proto::SubmitRequest>(encoded).unwrap();
    let row = rows.get(0).unwrap();
    assert_eq!(row.key, b"\x00\xfe");
    assert_eq!(row.value, Some(&b"\xff\x00\x80"[..]));
    assert_eq!(rows.get(1).unwrap().value, Some(&b""[..]));
    for bytes in [row.key, row.value.unwrap()] {
        let offset = bytes.as_ptr() as usize - flight_body.as_ptr() as usize;
        assert_eq!(&flight_body[offset..offset + bytes.len()], bytes);
    }
}

#[tokio::test]
async fn adapter_contract_pipelined_submissions_wait_for_previous_outcome() {
    use proto::submit_reply::Outcome;

    let backend = TestBackend::new();
    let mut output = exchange(
        BOUND,
        backend.clone(),
        schema("rtdb.data.v1.submit"),
        stream::iter([
            frame(submit(51), Rows::empty()),
            frame(submit(52), Rows::empty()),
        ]),
    )
    .unwrap();
    check_schema(&output.next().await.unwrap().unwrap()).unwrap();

    let mut first = output.next();
    assert!(poll!(&mut first).is_pending());
    assert_eq!(backend.started_times(), vec![51]);

    backend.release_first.add_permits(1);
    let reply: proto::SubmitReply = decode_control(first.await.unwrap().unwrap()).unwrap();
    assert!(matches!(reply.outcome, Some(Outcome::Validated(value)) if value.cut == Some(cut(51))));
    assert_eq!(backend.started_times(), vec![51]);

    let reply: proto::SubmitReply = decode_control(output.next().await.unwrap().unwrap()).unwrap();
    assert!(matches!(reply.outcome, Some(Outcome::Validated(value))
        if value.cut == Some(cut(52))));
    assert_eq!(backend.started_times(), vec![51, 52]);
    assert!(output.next().await.is_none());
}

struct SubmitOnly {
    backend: TestBackend,
    admissions: Arc<AtomicU64>,
}

#[async_trait::async_trait]
impl SubmitBackend for SubmitOnly {
    fn bind_writer(&self) -> Outcome<WriterBinding> {
        self.admissions.fetch_add(1, Ordering::Relaxed);
        self.backend.bind_writer()
    }

    async fn submit(
        &self,
        writer: WriterBinding,
        request: proto::SubmitRequest,
        rows: Rows,
    ) -> Outcome<SubmitResult> {
        self.backend.submit(writer, request, rows).await
    }
}

/// Applies every submission at its requested time as its position, sealed in the segment `segments` names for it with
/// the seal of the batch ending there, of the kind the request asked for unless `kind` overrides it.
struct SealedSubmits {
    segments: Vec<(logkeeper_contract::Signer, logkeeper_contract::SegmentGenesis)>,
    kind: Option<proto::SealKind>,
}

impl SealedSubmits {
    fn new(segments: usize) -> Self {
        let segments = (0..segments).map(|index| {
            let signer = logkeeper_contract::Signer::generate();
            let genesis = crate::protocol::seal_evidence::tests::genesis(&signer, 1 + index as u64 * 10, logkeeper_contract::Predecessor::Empty);
            (signer, genesis)
        }).collect();
        Self { segments, kind: None }
    }
}

#[async_trait::async_trait]
impl SubmitBackend for SealedSubmits {
    fn bind_writer(&self) -> Outcome<WriterBinding> {
        TestBackend::new().bind_writer()
    }

    async fn submit(&self, _: WriterBinding, request: proto::SubmitRequest, _: Rows) -> Outcome<SubmitResult> {
        let time = submit_tag(&request);
        let (signer, genesis) = &self.segments[usize::try_from(time / 10).unwrap()];
        let chain = logkeeper_contract::chain_base(genesis.id());
        let last = u64::try_from(time).unwrap();
        let seal = crate::protocol::seal_evidence::tests::seal(signer, genesis, last - 1, last, chain, chain, last);
        Ok(SubmitResult::Applied(proto::Applied {
            cut: Some(proto::Cut { database_id: Bytes::from_static(&DATABASE), position: last, time_micros: Some(time) }),
            took_alternative: false,
            batch_digest: Bytes::from_static(&[9; 32]),
            sealed: Some(crate::protocol::seal_evidence::seal_evidence(genesis, Some(&seal), self.kind.unwrap_or(request.seal_evidence()))),
            saturating_adds: vec![],
            row_deadlines: vec![],
        }))
    }
}

#[tokio::test]
async fn a_submit_exchange_carries_each_segments_genesis_once() {
    use proto::submit_reply::Outcome;

    let mut output = submit_exchange(
        SealedSubmits::new(2),
        schema("rtdb.data.v1.submit"),
        stream::iter([1, 2, 11].map(|time| frame(submit(time), Rows::empty()))),
    )
    .unwrap();
    check_schema(&output.next().await.unwrap().unwrap()).unwrap();
    let mut carried = Vec::new();
    while let Some(reply) = output.next().await {
        let reply: proto::SubmitReply = decode_control(reply.unwrap()).unwrap();
        let Some(Outcome::Applied(applied)) = reply.outcome else { panic!("every submission applies") };
        carried.push(!applied.sealed.unwrap().genesis.is_empty());
    }
    assert_eq!(carried, [true, false, true], "the first reply sealed in each segment carries its genesis");
}

async fn applied_seals(backend: SealedSubmits, kind: proto::SealKind) -> Vec<Result<proto::SealEvidence, tonic::Code>> {
    use proto::submit_reply::Outcome;

    let request = |time| proto::SubmitRequest { seal_evidence: kind.into(), ..submit(time) };
    let mut output = submit_exchange(backend, schema("rtdb.data.v1.submit"), stream::iter([1, 2].map(|time| frame(request(time), Rows::empty())))).unwrap();
    check_schema(&output.next().await.unwrap().unwrap()).unwrap();
    let mut seals = Vec::new();
    while let Some(reply) = output.next().await {
        seals.push(match reply {
            Ok(reply) => match decode_control::<proto::SubmitReply>(reply).unwrap().outcome {
                Some(Outcome::Applied(applied)) => Ok(applied.sealed.unwrap()),
                other => panic!("every submission applies: {other:?}"),
            },
            Err(status) => Err(status.code()),
        });
    }
    seals
}

#[tokio::test]
async fn a_submit_asking_for_an_exact_seal_gets_the_seal_of_its_own_batch() {
    let seals = applied_seals(SealedSubmits::new(1), proto::SealKind::Exact).await;
    for (seal, position) in seals.iter().zip([1, 2]) {
        let seal = seal.as_ref().unwrap();
        assert_eq!(seal.kind(), proto::SealKind::Exact);
        assert_eq!(logkeeper_contract::BatchSeal::decode(&seal.seal).unwrap().last.0, position, "the batch that holds the cut");
    }
    let covering = SealedSubmits { kind: Some(proto::SealKind::Covering), ..SealedSubmits::new(1) };
    assert_eq!(applied_seals(covering, proto::SealKind::Exact).await, [Err(tonic::Code::Internal)], "an exact seal never falls back to a covering one");
}

#[tokio::test]
async fn a_submit_that_asks_for_no_kind_gets_a_covering_seal() {
    assert_eq!(proto::SubmitRequest::default().seal_evidence(), proto::SealKind::Covering);
    let seals = applied_seals(SealedSubmits::new(1), proto::SealKind::Covering).await;
    assert!(seals.iter().all(|seal| seal.as_ref().is_ok_and(|seal| seal.kind() == proto::SealKind::Covering)), "{seals:?}");
}

#[test]
fn an_applied_receipt_sealed_below_its_cut_is_refused() {
    let segments = SealedSubmits::new(1);
    let (signer, genesis) = &segments.segments[0];
    let chain = logkeeper_contract::chain_base(genesis.id());
    let applied = |last: u64| proto::Applied {
        cut: Some(cut(3)),
        took_alternative: false,
        batch_digest: Bytes::from_static(&[9; 32]),
        sealed: Some(crate::protocol::seal_evidence::seal_evidence(genesis, Some(&crate::protocol::seal_evidence::tests::seal(signer, genesis, last - 1, last, chain, chain, last)), proto::SealKind::Covering)),
        saturating_adds: vec![],
        row_deadlines: vec![],
    };
    assert!(validate::applied(&applied(3), &DATABASE).is_ok());
    assert!(validate::applied(&applied(4), &DATABASE).is_ok(), "a covering seal of a later batch end");
    let exact = |last: u64| {
        let mut applied = applied(last);
        applied.sealed.as_mut().unwrap().kind = proto::SealKind::Exact.into();
        applied
    };
    assert!(validate::applied(&exact(3), &DATABASE).is_ok(), "an exact seal of the batch ending at the cut");
    assert!(validate::applied(&exact(4), &DATABASE).is_err(), "an exact seal is of the cut's own batch");
    assert!(validate::applied(&applied(2), &DATABASE).is_err(), "a seal of a batch end below the cut does not cover it");
    let mut other = applied(3);
    other.sealed.as_mut().unwrap().segment_id = Bytes::from_static(&[0; 16]);
    assert!(validate::applied(&other, &DATABASE).is_err(), "the genesis digests to the segment id it names");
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
    let mut invalid_schema = schema("rtdb.data.v1.submit");
    invalid_schema.app_metadata = Bytes::from_static(b"unexpected schema metadata");
    for (first, code) in [
        (schema("rtdb.data.v1.read"), tonic::Code::Unimplemented),
        (invalid_schema, tonic::Code::InvalidArgument),
    ] {
        let error = submit_exchange(submit_only(), first, stream::empty())
            .err()
            .unwrap();
        assert_eq!(error.code(), code);
        assert_eq!(admissions.load(Ordering::Relaxed), 0);
    }

    let mut output = submit_exchange(
        submit_only(),
        schema("rtdb.data.v1.submit"),
        stream::iter([
            frame(submit(51), Rows::empty()),
            frame(submit(52), Rows::empty()),
        ]),
    )
    .unwrap();
    assert_eq!(admissions.load(Ordering::Relaxed), 1);
    check_schema(&output.next().await.unwrap().unwrap()).unwrap();
    let mut first = output.next();
    assert!(poll!(&mut first).is_pending());
    assert_eq!(backend.started_times(), vec![51]);

    backend.release_first.add_permits(1);
    let reply: proto::SubmitReply = decode_control(first.await.unwrap().unwrap()).unwrap();
    assert!(matches!(reply.outcome, Some(Outcome::Validated(value)) if value.cut == Some(cut(51))));
    assert_eq!(backend.started_times(), vec![51]);

    let reply: proto::SubmitReply = decode_control(output.next().await.unwrap().unwrap()).unwrap();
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
        Reason::Fenced(proto::refusal::Fenced { epoch: Some(9) }),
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
        let mut output = exchange(
            BOUND,
            backend.clone(),
            schema("rtdb.data.v1.submit"),
            stream::iter([
                frame(submit(51), Rows::empty()),
                frame(submit(52), Rows::empty()),
            ]),
        )
        .unwrap();
        assert!(output.next().await.unwrap().is_ok());
        let reply: proto::SubmitReply =
            decode_control(output.next().await.unwrap().unwrap()).unwrap();
        assert_eq!(
            reply.outcome,
            Some(proto::submit_reply::Outcome::Refusal(proto::Refusal::for_verb(
                Verb::Submit,
                reason,
                true,
            )))
        );
        assert!(output.next().await.is_none());
        assert_eq!(backend.started_times(), vec![51]);
    }
}

#[tokio::test]
async fn adapter_writer_binding_does_not_follow_a_handoff() {
    let mut backend = TestBackend::new();
    backend.handed_off.cut = Some(cut(54));
    let open = |times: [i64; 2]| {
        exchange(
            BOUND,
            backend.clone(),
            schema("rtdb.data.v1.submit"),
            stream::iter(times.map(|time| frame(submit(time), Rows::empty()))),
        )
        .unwrap()
    };
    let mut idle = open([55, 56]);
    let mut active = open([52, 53]);
    check_schema(&active.next().await.unwrap().unwrap()).unwrap();
    let reply: proto::SubmitReply = decode_control(active.next().await.unwrap().unwrap()).unwrap();
    assert!(matches!(
        reply.outcome,
        Some(proto::submit_reply::Outcome::Validated(_))
    ));

    let handoff = proto::HandoffRequest {
        database_id: Bytes::from_static(&DATABASE),
        from_epoch: Some(7),
    };
    let mut output = exchange(
        BOUND,
        backend.clone(),
        schema("rtdb.data.v1.handoff"),
        stream::iter([frame(handoff, Rows::empty())]),
    )
    .unwrap();
    check_schema(&output.next().await.unwrap().unwrap()).unwrap();
    let reply: proto::HandoffReply = decode_control(output.next().await.unwrap().unwrap()).unwrap();
    assert!(matches!(
        reply.outcome,
        Some(proto::handoff_reply::Outcome::HandedOff(handoff))
            if handoff.epoch == 8 && handoff.cut == Some(cut(54))
    ));

    check_schema(&idle.next().await.unwrap().unwrap()).unwrap();
    for stream in [&mut active, &mut idle] {
        let reply: proto::SubmitReply =
            decode_control(stream.next().await.unwrap().unwrap()).unwrap();
        assert_eq!(
            reply.outcome,
            Some(proto::submit_reply::Outcome::Refusal(proto::Refusal::new(
                proto::refusal::Reason::Fenced(proto::refusal::Fenced { epoch: Some(8) }),
                RefusalEffect::NotApplied,
            )))
        );
        assert!(stream.next().await.is_none());
    }
    assert_eq!(backend.started_times(), vec![52]);

    let mut successor = open([57, 58]);
    check_schema(&successor.next().await.unwrap().unwrap()).unwrap();
    let reply: proto::SubmitReply =
        decode_control(successor.next().await.unwrap().unwrap()).unwrap();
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
    let mut output = exchange(
        BOUND,
        backend.clone(),
        schema("rtdb.data.v1.submit"),
        stream::iter([
            frame(request, Rows::empty()),
            frame(submit(53), Rows::empty()),
        ]),
    )
    .unwrap();
    check_schema(&output.next().await.unwrap().unwrap()).unwrap();
    let reply: proto::SubmitReply = decode_control(output.next().await.unwrap().unwrap()).unwrap();
    assert_eq!(
        reply.outcome,
        Some(proto::submit_reply::Outcome::Refusal(proto::Refusal::new(
            proto::refusal::Reason::Gone(proto::refusal::Gone {
                current_scope: None,
                cause: proto::refusal::GoneCause::Rebound.into(),
                rescope: Some(proto::refusal::Rescope {
                    pool: None,
                    database_id: Some(Bytes::from_static(&DATABASE)),
                    surviving_prefix: None,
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
    request.mutations.push(proto::Mutation {
        op: Some(proto::mutation::Op::Put(proto::Key {
            table: Some(proto::Table {
                schema: "public".into(),
                name: "items".into(),
            }),
            row: 1,
        })),
    });
    let mut output = exchange(
        BOUND,
        backend.clone(),
        schema("rtdb.data.v1.submit"),
        stream::iter([frame(request, Rows::empty())]),
    )
    .unwrap();
    assert!(output.next().await.unwrap().is_ok());
    assert_eq!(
        output.next().await.unwrap().unwrap_err().code(),
        tonic::Code::InvalidArgument
    );
    assert!(backend.started.lock().unwrap().is_empty());
}

async fn one<M: Message + Default>(verb: &'static str, request: impl Message) -> M {
    let mut output = exchange(
        BOUND,
        TestBackend::new(),
        schema(verb),
        stream::iter([frame(request, Rows::empty())]),
    )
    .unwrap();
    check_schema(&output.next().await.unwrap().unwrap()).unwrap();
    let response = decode_control(output.next().await.unwrap().unwrap()).unwrap();
    assert!(output.next().await.is_none());
    response
}

#[tokio::test]
async fn adapter_feed_single_request_verbs_return_typed_replies() {
    let read: proto::ReadReply = one("rtdb.data.v1.read", proto::ReadRequest::default()).await;
    assert!(
        matches!(read.outcome, Some(proto::read_reply::Outcome::Page(page)) if page.cut == Some(cut(1)))
    );
    let changes: proto::ChangesReply = one(
        "rtdb.data.v1.changes",
        proto::ChangesRequest {
            database_id: Bytes::from_static(&DATABASE),
            projection: proto::ChangeProjection::FirstTouch.into(),
            table: Some(proto::Table {
                schema: "public".into(),
                name: "items".into(),
            }),
            ..Default::default()
        },
    )
    .await;
    assert_eq!(
        changes.outcome,
        Some(proto::changes_reply::Outcome::Refusal(proto::Refusal::new(
            proto::refusal::Reason::CursorExpired(proto::refusal::CursorExpired { floor: Some(cut(42)), restores: None, keeper_feed_floor: None }),
            RefusalEffect::NotApplied,
        )))
    );
    let hold: proto::HoldReply = one(
        "rtdb.data.v1.hold",
        proto::HoldRequest {
            database_id: Bytes::from_static(&DATABASE),
            hold_id: 3,
            after: 1,
            until_micros: Some(99),
        },
    )
    .await;
    assert_eq!(
        hold.outcome,
        Some(proto::hold_reply::Outcome::Recorded(cut(2)))
    );
    let unhold: proto::UnholdReply = one(
        "rtdb.data.v1.unhold",
        proto::UnholdRequest { database_id: BOUND.to_wire(), hold_id: 3 },
    ).await;
    assert_eq!(unhold.database_id, BOUND.to_wire());
    assert_eq!(unhold.outcome, Some(proto::unhold_reply::Outcome::Released(proto::Empty {})));
    let handoff: proto::HandoffReply = one(
        "rtdb.data.v1.handoff",
        proto::HandoffRequest {
            database_id: Bytes::from_static(&DATABASE),
            from_epoch: Some(7),
        },
    )
    .await;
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
            from_epoch,
        };
        let mut output = exchange(
            BOUND,
            backend.clone(),
            schema("rtdb.data.v1.handoff"),
            stream::iter([frame(request, Rows::empty())]),
        )
        .unwrap();
        check_schema(&output.next().await.unwrap().unwrap()).unwrap();
        let reply: proto::HandoffReply =
            decode_control(output.next().await.unwrap().unwrap()).unwrap();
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
        assert!(output.next().await.is_none());
    }
}

#[tokio::test]
async fn adapter_handoff_initial_request_rejects_a_non_successor_epoch() {
    for epoch in [42, 44] {
        let mut backend = TestBackend::new();
        backend.writer_epoch.store(42, Ordering::Release);
        backend.handed_off.epoch = epoch;
        let request = proto::HandoffRequest {
            database_id: Bytes::from_static(&DATABASE),
            from_epoch: None,
        };
        let mut output = exchange(
            BOUND,
            backend,
            schema("rtdb.data.v1.handoff"),
            stream::iter([frame(request, Rows::empty())]),
        )
        .unwrap();
        let error = output.next().await.unwrap().unwrap_err();
        assert_eq!(error.code(), tonic::Code::Internal);
        assert_eq!(
            error.message(),
            "adapter handoff did not claim the next epoch"
        );
    }
}

#[tokio::test]
async fn adapter_handoff_rejects_a_genesis_cut_with_an_assigned_time() {
    let mut backend = TestBackend::new();
    backend.handed_off.cut = Some(cut(0));
    let request = proto::HandoffRequest {
        database_id: Bytes::from_static(&DATABASE),
        from_epoch: None,
    };
    let mut output = exchange(
        BOUND,
        backend,
        schema("rtdb.data.v1.handoff"),
        stream::iter([frame(request, Rows::empty())]),
    )
    .unwrap();
    let error = output.next().await.unwrap().unwrap_err();
    assert_eq!(error.code(), tonic::Code::Internal);
    assert_eq!(error.message(), "invalid adapter handoff cut");
}

#[tokio::test]
async fn adapter_handoff_reports_exhaustion_as_a_typed_refusal() {
    let backend = TestBackend::new();
    backend.writer_epoch.store(u64::MAX, Ordering::Release);
    let request = proto::HandoffRequest {
        database_id: Bytes::from_static(&DATABASE),
        from_epoch: None,
    };
    let mut output = exchange(
        BOUND,
        backend,
        schema("rtdb.data.v1.handoff"),
        stream::iter([frame(request, Rows::empty())]),
    )
    .unwrap();
    check_schema(&output.next().await.unwrap().unwrap()).unwrap();
    let reply: proto::HandoffReply = decode_control(output.next().await.unwrap().unwrap()).unwrap();
    assert!(matches!(
        reply.outcome,
        Some(proto::handoff_reply::Outcome::Refusal(proto::Refusal {
            reason: Some(proto::refusal::Reason::EpochExhausted(_)),
            ..
        }))
    ));
    assert!(output.next().await.is_none());
}

#[tokio::test]
async fn adapter_control_replies_reject_a_hold_at_or_before_its_cursor() {
    let mut backend = TestBackend::new();
    backend.recorded_hold = cut(1);
    let request = proto::HoldRequest {
        database_id: Bytes::from_static(&DATABASE),
        hold_id: 3,
        after: 1,
        until_micros: Some(99),
    };
    let mut output = exchange(
        BOUND,
        backend,
        schema("rtdb.data.v1.hold"),
        stream::iter([frame(request, Rows::empty())]),
    )
    .unwrap();
    let error = output.next().await.unwrap().unwrap_err();
    assert_eq!(error.code(), tonic::Code::Internal);
    assert_eq!(error.message(), "adapter hold did not follow its cursor");
}

#[tokio::test]
async fn adapter_control_replies_reject_handoffs_for_another_database_or_epoch() {
    let request = proto::HandoffRequest {
        database_id: Bytes::from_static(&DATABASE),
        from_epoch: Some(7),
    };
    let mut backend = TestBackend::new();
    backend.handed_off.cut.as_mut().unwrap().database_id = Bytes::from_static(&[19; 16]);
    let mut output = exchange(
        BOUND,
        backend,
        schema("rtdb.data.v1.handoff"),
        stream::iter([frame(request.clone(), Rows::empty())]),
    )
    .unwrap();
    let error = output.next().await.unwrap().unwrap_err();
    assert_eq!(error.code(), tonic::Code::Internal);
    assert_eq!(error.message(), "adapter outcome has the wrong database");

    let mut backend = TestBackend::new();
    backend.handed_off.epoch = 7;
    let mut output = exchange(
        BOUND,
        backend,
        schema("rtdb.data.v1.handoff"),
        stream::iter([frame(request, Rows::empty())]),
    )
    .unwrap();
    let error = output.next().await.unwrap().unwrap_err();
    assert_eq!(error.code(), tonic::Code::Internal);
    assert_eq!(
        error.message(),
        "adapter handoff did not claim the next epoch"
    );
}

#[tokio::test]
async fn adapter_contract_guards_and_fallback_stay_in_the_single_submit() {
    let backend = TestBackend::new();
    let mut request = submit(52);
    let table = Some(proto::Table {
        schema: "public".into(),
        name: "items".into(),
    });
    let key = proto::Key {
        table: table.clone(),
        row: 0,
    };
    let guard = proto::Guard {
        predicate: Some(proto::guard::Predicate::Unchanged(proto::Unchanged {
            range: Some(proto::KeyRange {
                table,
                start: Bytes::new(),
                end: None,
            }),
            since: 27,
        })),
    };
    request.guards = vec![guard.clone()];
    request.mutations = vec![proto::Mutation {
        op: Some(proto::mutation::Op::Put(key)),
    }];
    request.alternative = Some(proto::Alternative {
        condition: Some(proto::alternative::Condition::Assert(guard)),
        on_false: vec![],
    });
    let mut output = exchange(
        BOUND,
        backend.clone(),
        schema("rtdb.data.v1.submit"),
        stream::iter([frame(request.clone(), opaque_rows())]),
    )
    .unwrap();
    assert!(output.next().await.unwrap().is_ok());
    assert!(output.next().await.unwrap().is_ok());
    assert!(output.next().await.is_none());
    assert_eq!(*backend.started.lock().unwrap(), vec![request]);
}

#[test]
fn adapter_contract_keys_only_pages_refuse_payload_buffers() {
    let (register_version, register_digest) = ungrouped_register();
    let page = proto::ReadPage {
        cut: Some(cut(1)),
        pages: vec![proto::RangePage {
            rows: 2,
            resume: None,
        }],
        complete: true,
        register_version,
        register_digest,
        ..Default::default()
    };
    assert!(validate::read_page(&page, &opaque_rows(), 1, false).is_ok());
    assert!(validate::read_page(&page, &opaque_rows(), 1, true).is_err());
}

#[tokio::test]
async fn adapter_contract_read_page_requires_valid_register_identity_and_keeps_it_across_chunks() {
    let (register_version, register_digest) = ungrouped_register();
    let valid = proto::ReadPage {
        cut: Some(cut(1)),
        pages: vec![],
        complete: true,
        register_version,
        register_digest: register_digest.clone(),
        ..Default::default()
    };
    assert!(validate::read_page(&valid, &Rows::empty(), 0, false).is_ok());
    assert!(validate::read_page(&proto::ReadPage { register_version: 0, ..valid.clone() }, &Rows::empty(), 0, false).is_err());
    assert!(validate::read_page(&proto::ReadPage { register_digest: Bytes::new(), ..valid.clone() }, &Rows::empty(), 0, false).is_err());
    assert!(validate::read_page(&proto::ReadPage { register_digest: Bytes::from_static(&[1; 31]), ..valid }, &Rows::empty(), 0, false).is_err());

    let edited = rtdb_format::census::CensusRegister::new(2, vec![
        rtdb_format::census::CensusGroup { name: "rows".into(), prefix: b"d/".to_vec() },
    ]).unwrap();
    let second_version = edited.version();
    let second_digest = Bytes::copy_from_slice(&edited.digest());
    let first_digest = register_digest.clone();
    let reader = move |_: proto::ReadRequest| async move {
        let chunks = [
            Ok((
                proto::ReadPage {
                    cut: Some(cut(8)),
                    complete: false,
                    register_version,
                    register_digest: first_digest,
                    ..Default::default()
                },
                Rows::empty(),
            )),
            Ok((
                proto::ReadPage {
                    cut: Some(cut(8)),
                    complete: true,
                    register_version: second_version,
                    register_digest: second_digest,
                    ..Default::default()
                },
                Rows::empty(),
            )),
        ];
        Ok(stream::iter(chunks).boxed() as ReadStream)
    };
    let mut output = read_exchange(
        BOUND,
        reader,
        schema("rtdb.data.v1.read"),
        stream::iter([frame(proto::ReadRequest { stream_all: true, ..Default::default() }, Rows::empty())]),
    )
    .unwrap();
    check_schema(&output.next().await.unwrap().unwrap()).unwrap();
    let reply: proto::ReadReply = decode_control(output.next().await.unwrap().unwrap()).unwrap();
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
        stream_all: true,
        ranges: vec![proto::ReadRange {
            range: Some(proto::KeyRange {
                table: Some(proto::Table {
                    schema: "public".into(),
                    name: "items".into(),
                }),
                ..Default::default()
            }),
            ..Default::default()
        }],
        ..Default::default()
    }
}

#[tokio::test]
async fn adapter_read_entry_keeps_the_general_backend_alive_until_delivery() {
    let backend = TestBackend::new();
    let binding = Arc::downgrade(&backend.writer_epoch);
    let mut output = exchange(
        BOUND,
        backend,
        schema("rtdb.data.v1.read"),
        stream::iter([frame(proto::ReadRequest::default(), Rows::empty())]),
    )
    .unwrap();
    check_schema(&output.next().await.unwrap().unwrap()).unwrap();
    let reply: proto::ReadReply = decode_control(output.next().await.unwrap().unwrap()).unwrap();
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
        database_id: Some(Bytes::from_static(&DATABASE)),
        at: Some(11),
        ..Default::default()
    };
    let reader = {
        let reason = reason.clone();
        let request = request.clone();
        move |received| async move {
            assert_eq!(received, request);
            Err(reason)
        }
    };
    let mut output = read_exchange(
        BOUND,
        reader,
        schema("rtdb.data.v1.read"),
        stream::iter([frame(request, Rows::empty())]),
    )
    .unwrap();
    check_schema(&output.next().await.unwrap().unwrap()).unwrap();
    let reply: proto::ReadReply = decode_control(output.next().await.unwrap().unwrap()).unwrap();
    assert_eq!(
        reply.outcome,
        Some(proto::read_reply::Outcome::Refusal(proto::Refusal::new(
            reason,
            RefusalEffect::NotApplied,
        )))
    );
    assert!(output.next().await.is_none());
}

#[tokio::test]
async fn adapter_contract_ranked_read_streams_multiple_chunks_at_one_cut() {
    let mut output = exchange(
        BOUND,
        TestBackend::new(),
        schema("rtdb.data.v1.read"),
        stream::iter([frame(streamed_read(), Rows::empty())]),
    )
    .unwrap();
    check_schema(&output.next().await.unwrap().unwrap()).unwrap();

    for (key, complete) in [(&b"\x00\xfe"[..], false), (&b"key"[..], true)] {
        let (reply, rows) =
            decode_frame::<proto::ReadReply>(output.next().await.unwrap().unwrap()).unwrap();
        assert!(matches!(
            reply.outcome,
            Some(proto::read_reply::Outcome::Page(page))
                if page.cut == Some(cut(1)) && page.complete == complete
        ));
        assert_eq!(rows.len(), 1);
        assert_eq!(rows.get(0).unwrap().key, key);
    }
    assert!(output.next().await.is_none());
}

#[tokio::test]
async fn adapter_contract_read_cannot_complete_at_a_different_cut() {
    let mut backend = TestBackend::new();
    backend.changed_read_cut = true;
    let mut output = exchange(
        BOUND,
        backend,
        schema("rtdb.data.v1.read"),
        stream::iter([frame(streamed_read(), Rows::empty())]),
    )
    .unwrap();
    assert!(output.next().await.unwrap().is_ok());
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
    let mut output = exchange(
        BOUND,
        backend,
        schema("rtdb.data.v1.submit"),
        stream::iter([frame(submit(52), Rows::empty())]),
    )
    .unwrap();
    check_schema(&output.next().await.unwrap().unwrap()).unwrap();
    let reply: proto::SubmitReply = decode_control(output.next().await.unwrap().unwrap()).unwrap();
    assert_eq!(
        reply.outcome,
        Some(proto::submit_reply::Outcome::Refusal(
            proto::Refusal::recorded(cut(7), reason)
        ))
    );
    assert!(output.next().await.is_none());
}

#[test]
fn adapter_contract_applied_receipt_requires_time_and_frame_digest() {
    let mut applied = proto::Applied {
        cut: Some(cut(1)),
        took_alternative: false,
        batch_digest: Bytes::from_static(&[9; 32]),
        sealed: None,
        saturating_adds: vec![],
        row_deadlines: vec![],
    };
    assert!(validate::applied(&applied, &DATABASE).is_ok());
    let mut untimed = applied.clone();
    untimed.cut.as_mut().unwrap().time_micros = None;
    assert!(validate::applied(&untimed, &DATABASE).is_err());
    applied.batch_digest = Bytes::new();
    assert!(validate::applied(&applied, &DATABASE).is_err());
}

#[tokio::test]
async fn adapter_feed_reply_advances_coverage_in_one_exchange() {
    let mut backend = TestBackend::new();
    backend.change_ready = Some(Arc::new(AtomicBool::new(false)));
    let request = proto::ChangesRequest {
        database_id: Bytes::from_static(&DATABASE),
        after: 2,
        projection: proto::ChangeProjection::FirstTouch.into(),
        table: Some(proto::Table {
            schema: "public".into(),
            name: "items".into(),
        }),
        wait_millis: 1000,
        ..Default::default()
    };
    let mut output = exchange(
        BOUND,
        backend,
        schema("rtdb.data.v1.changes"),
        stream::iter([frame(request, Rows::empty())]),
    )
    .unwrap();
    check_schema(&output.next().await.unwrap().unwrap()).unwrap();
    let reply: proto::ChangesReply = decode_control(output.next().await.unwrap().unwrap()).unwrap();
    assert!(
        matches!(reply.outcome, Some(proto::changes_reply::Outcome::Page(page))
        if page.after == 2 && page.through == Some(cut(7)) && page.groups.is_empty())
    );
    assert!(output.next().await.is_none());
}

fn changes_request(after: u64, through: Option<u64>) -> proto::ChangesRequest {
    proto::ChangesRequest {
        database_id: Bytes::from_static(&DATABASE),
        after,
        through,
        projection: proto::ChangeProjection::Full.into(),
        table: Some(proto::Table {
            schema: "public".into(),
            name: "items".into(),
        }),
        ..Default::default()
    }
}

async fn changes_reply(
    backend: TestBackend,
    request: proto::ChangesRequest,
) -> Result<(proto::ChangesReply, Rows), Status> {
    let mut output = exchange(
        BOUND,
        backend,
        schema("rtdb.data.v1.changes"),
        stream::iter([frame(request, Rows::empty())]),
    )?;
    let first = output.next().await.unwrap()?;
    check_schema(&first)?;
    let reply = decode_frame::<proto::ChangesReply>(output.next().await.unwrap()?)?;
    assert!(output.next().await.is_none());
    Ok(reply)
}

#[tokio::test]
async fn adapter_cursor_inside_a_restored_interval_gets_the_marker_and_never_a_page() {
    use proto::changes_reply::Outcome;

    for through in [Some(10), Some(6), None] {
        let mut backend = TestBackend::new();
        backend.restored = Some((3, 10));
        let (reply, rows) = changes_reply(backend, changes_request(5, through)).await.unwrap();
        assert!(rows.is_empty());
        assert_eq!(
            reply.outcome,
            Some(Outcome::Restored(proto::ChangesRestored {
                cap: Some(3),
                at: Some(10),
                cap_time_micros: Some(5),
            })),
            "a cursor in (cap, at) rebuilds from cap whatever through it asked for"
        );
    }
}

#[tokio::test]
async fn adapter_cursor_at_the_cap_gets_the_marker_and_resumes_after_it_without_rebuilding() {
    use proto::changes_reply::Outcome;

    let mut backend = TestBackend::new();
    backend.restored = Some((3, 6));
    let (reply, _) = changes_reply(backend, changes_request(3, None)).await.unwrap();
    let Some(Outcome::Restored(marker)) = reply.outcome else {
        panic!("expected the restore marker");
    };
    assert!(
        3 <= marker.cap.unwrap(),
        "the cursor has seen nothing the restore undid, so it needs no rebuild"
    );

    let mut backend = TestBackend::new();
    backend.change_ready = Some(Arc::new(AtomicBool::new(true)));
    let (reply, _) = changes_reply(backend, changes_request(marker.at.unwrap(), None)).await.unwrap();
    assert!(
        matches!(reply.outcome, Some(Outcome::Page(page)) if page.after == 6),
        "the cursor resumes after the marker with a page"
    );
}

#[tokio::test]
async fn adapter_restore_reply_rejects_a_marker_for_a_cursor_outside_its_interval() {
    for (cap, at) in [(6, 10), (3, 5)] {
        let mut backend = TestBackend::new();
        backend.restored = Some((cap, at));
        let Err(error) = changes_reply(backend, changes_request(5, Some(10))).await else {
            panic!("expected the invalid restore marker to be rejected");
        };
        assert_eq!(error.code(), tonic::Code::Internal);
        assert_eq!(error.message(), "invalid adapter changes restore position");
    }
}

#[tokio::test]
async fn adapter_changes_for_a_database_whose_name_was_rebound_is_gone() {
    let mut request = changes_request(5, None);
    request.database_id = Bytes::from_static(&[19; 16]);
    let (reply, _) = changes_reply(TestBackend::new(), request).await.unwrap();
    assert!(matches!(
        reply.outcome,
        Some(proto::changes_reply::Outcome::Refusal(proto::Refusal {
            reason: Some(proto::refusal::Reason::Gone(proto::refusal::Gone { cause, rescope: Some(rescope), .. })),
            ..
        })) if cause == proto::refusal::GoneCause::Rebound as i32
            && rescope.database_id.as_deref() == Some(&DATABASE[..])
    ));
}

#[tokio::test]
async fn adapter_hold_without_an_until_is_out_of_window() {
    let reply: proto::HoldReply = one(
        "rtdb.data.v1.hold",
        proto::HoldRequest {
            database_id: Bytes::from_static(&DATABASE),
            hold_id: 3,
            after: 1,
            until_micros: None,
        },
    )
    .await;
    assert!(matches!(
        reply.outcome,
        Some(proto::hold_reply::Outcome::Refusal(proto::Refusal {
            reason: Some(proto::refusal::Reason::OutOfWindow(_)),
            ..
        }))
    ));
}

#[test]
fn adapter_feed_reply_rejects_mismatched_change_coverage() {
    let request = proto::ChangesRequest {
        database_id: Bytes::from_static(&DATABASE),
        after: 4,
        through: Some(8),
        projection: proto::ChangeProjection::Full.into(),
        table: Some(proto::Table {
            schema: "public".into(),
            name: "items".into(),
        }),
        ..Default::default()
    };
    let mut page = proto::ChangePage {
        after: 4,
        through: Some(cut(7)),
        seen: 10,
        admitted_through: 8,
        groups: vec![],
        sealed: None,
    };
    let rows = Rows::empty();
    assert!(validate::change_page(&page, &rows, &request).is_ok());

    page.after = 5;
    assert!(validate::change_page(&page, &rows, &request).is_err());
    page.after = 4;
    page.through.as_mut().unwrap().database_id = Bytes::from_static(&[2; 16]);
    assert!(validate::change_page(&page, &rows, &request).is_err());
    page.through = Some(cut(7));
    page.admitted_through = 9;
    assert!(validate::change_page(&page, &rows, &request).is_err());
    page.admitted_through = 8;
    page.groups.push(proto::ChangeGroup {
        at: 7,
        touches: vec![proto::Touch {
            target: Some(proto::touch::Target::Erase(proto::EraseScope {
                table: Some(proto::Table {
                    schema: "public".into(),
                    name: "foreign".into(),
                }),
                ranges: vec![proto::ByteRange::default()],
            })),
        }],
        matched_ranges: vec![],
    });
    assert!(validate::change_page(&page, &rows, &request).is_err());
}

#[test]
fn adapter_grouped_fallback_rejects_empty_and_duplicate_counter_cells() {
    let rows = Rows::new(
        RecordBatch::try_new(
            Rows::schema(),
            vec![
                Arc::new(BinaryArray::from_vec(vec![b"same", b"same", b"else"])),
                Arc::new(BinaryArray::from_opt_vec(vec![None, None, None])),
                Arc::new(Int64Array::new_null(3)),
            ],
        )
        .unwrap(),
    )
    .unwrap();
    let add = |row| proto::BoundedAdd {
        key: Some(proto::Key {
            table: Some(proto::Table {
                schema: "public".into(),
                name: "items".into(),
            }),
            row,
        }),
        delta: 1,
        min: 0,
        max: 10,
    };
    let valid = |adds| {
        let mut request = submit(52);
        request.alternative = Some(proto::Alternative {
            condition: Some(proto::alternative::Condition::AddGroup(
                proto::BoundedAddGroup { adds },
            )),
            on_false: vec![],
        });
        validate::submit(&request, &rows, 0).is_ok()
    };
    assert!(valid(vec![add(0), add(2)]));
    assert!(!valid(vec![add(0), add(1)]));
    assert!(!valid(vec![]));
}

#[tokio::test]
async fn adapter_grouped_fallback_carries_all_assertions_in_one_submit() {
    fn guard(start: &'static [u8], since: u64) -> proto::Guard {
        proto::Guard {
            predicate: Some(proto::guard::Predicate::Unchanged(proto::Unchanged {
                range: Some(proto::KeyRange {
                    table: Some(proto::Table {
                        schema: "public".into(),
                        name: "items".into(),
                    }),
                    start: Bytes::from_static(start),
                    end: None,
                }),
                since,
            })),
        }
    }
    let backend = TestBackend::new();
    let mut request = submit(52);
    let alternative = proto::Alternative {
        condition: Some(proto::alternative::Condition::AssertAll(
            proto::AssertionGroup {
                guards: vec![guard(b"a", 27), guard(b"c", 30)],
            },
        )),
        on_false: vec![proto::Mutation {
            op: Some(proto::mutation::Op::Put(proto::Key {
                table: Some(proto::Table {
                    schema: "public".into(),
                    name: "items".into(),
                }),
                row: 0,
            })),
        }],
    };
    request.alternative = Some(alternative);
    request.mutations = vec![proto::Mutation {
        op: Some(proto::mutation::Op::Put(proto::Key {
            table: Some(proto::Table {
                schema: "public".into(),
                name: "items".into(),
            }),
            row: 1,
        })),
    }];
    let mut output = exchange(
        BOUND,
        backend.clone(),
        schema("rtdb.data.v1.submit"),
        stream::iter([frame(request.clone(), opaque_rows())]),
    )
    .unwrap();
    check_schema(&output.next().await.unwrap().unwrap()).unwrap();
    assert!(output.next().await.unwrap().is_ok());
    assert!(output.next().await.is_none());
    assert_eq!(*backend.started.lock().unwrap(), vec![request]);
}

#[test]
fn adapter_grouped_fallback_rejects_empty_assertions() {
    let mut request = submit(52);
    request.alternative = Some(proto::Alternative {
        condition: Some(proto::alternative::Condition::AssertAll(
            proto::AssertionGroup { guards: vec![] },
        )),
        on_false: vec![],
    });
    let error = validate::submit(&request, &Rows::empty(), 0).unwrap_err();
    assert!(matches!(error, validate::SubmitError::Malformed(status) if status.code() == tonic::Code::InvalidArgument));
}

fn append_envelope_guard() -> proto::Guard {
    proto::Guard {
        predicate: Some(proto::guard::Predicate::Unchanged(proto::Unchanged {
            range: Some(proto::KeyRange {
                table: Some(proto::Table { schema: "public".into(), name: "items".into() }),
                ..Default::default()
            }),
            since: 0,
        })),
    }
}

fn append_envelope_put() -> proto::Mutation {
    proto::Mutation {
        op: Some(proto::mutation::Op::Put(proto::Key {
            table: Some(proto::Table { schema: "public".into(), name: "items".into() }),
            row: 0,
        })),
    }
}

#[test]
fn append_envelope_counts_group_members_and_both_mutation_arms() {
    use proto::alternative::Condition;
    use validate::SubmitError::EnvelopeExceeded;

    let guards = APPEND_ENVELOPE.max_guards as usize;
    let mutations = APPEND_ENVELOPE.max_mutations as usize;
    let mut request = submit(52);
    request.guards = vec![append_envelope_guard(); guards - 1];
    request.mutations = vec![append_envelope_put(); mutations - 1];
    request.alternative = Some(proto::Alternative {
        condition: Some(Condition::AssertAll(proto::AssertionGroup { guards: vec![append_envelope_guard()] })),
        on_false: vec![append_envelope_put()],
    });
    let rows = opaque_rows();
    assert!(validate::submit(&request, &rows, 0).is_ok());

    request.guards.push(append_envelope_guard());
    assert!(matches!(validate::submit(&request, &rows, 0), Err(EnvelopeExceeded)));
    request.guards.pop();
    request.mutations.push(append_envelope_put());
    assert!(matches!(validate::submit(&request, &rows, 0), Err(EnvelopeExceeded)));
    request.mutations.pop();
    request.alternative.as_mut().unwrap().condition =
        Some(Condition::AddGroup(proto::BoundedAddGroup { adds: vec![proto::BoundedAdd::default()] }));
    assert!(matches!(validate::submit(&request, &rows, 0), Err(EnvelopeExceeded)));
}

#[test]
fn append_envelope_charges_reused_row_bytes_per_operation() {
    use validate::SubmitError::EnvelopeExceeded;

    let mutation = append_envelope_put();
    let rows = |value_bytes| {
        let value = vec![0; value_bytes];
        Rows::new(RecordBatch::try_new(Rows::schema(), vec![
            Arc::new(BinaryArray::from_vec(vec![b"k"])),
            Arc::new(BinaryArray::from_vec(vec![value.as_slice()])),
            Arc::new(Int64Array::new_null(1)),
        ]).unwrap()).unwrap()
    };
    let value_limit = APPEND_ENVELOPE.max_bytes_per_operation as usize - mutation.encoded_len() - 1;
    let mut request = submit(52);
    request.mutations.push(mutation.clone());
    assert!(validate::submit(&request, &rows(value_limit), 0).is_ok());
    assert!(matches!(validate::submit(&request, &rows(value_limit + 1), 0), Err(EnvelopeExceeded)));

    let shared = rows(value_limit * 3 / 4);
    request.mutations.push(mutation.clone());
    assert!(validate::submit(&request, &shared, 0).is_ok());
    request.mutations.push(mutation);
    assert!(matches!(validate::submit(&request, &shared, 0), Err(EnvelopeExceeded)));
}

#[test]
fn append_envelope_caps_flight_bytes() {
    let request = submit(52);
    let rows = Rows::empty();
    let limit = APPEND_ENVELOPE.max_bytes as usize;
    assert!(validate::submit(&request, &rows, limit).is_ok());
    assert!(matches!(validate::submit(&request, &rows, limit + 1), Err(validate::SubmitError::EnvelopeExceeded)));
}

#[tokio::test]
async fn append_envelope_refusal_skips_backend_and_keeps_the_submit_stream_open() {
    use proto::submit_reply::Outcome;

    let backend = TestBackend::new();
    let mut oversized = submit(52);
    oversized.guards = vec![append_envelope_guard(); APPEND_ENVELOPE.max_guards as usize + 1];
    let mut output = submit_exchange(
        backend.clone(),
        schema("rtdb.data.v1.submit"),
        stream::iter([frame(oversized, Rows::empty()), frame(submit(53), Rows::empty())]),
    ).unwrap();
    check_schema(&output.next().await.unwrap().unwrap()).unwrap();

    let reply: proto::SubmitReply = decode_control(output.next().await.unwrap().unwrap()).unwrap();
    assert_eq!(reply.database_id, BOUND.to_wire());
    assert!(matches!(reply.outcome, Some(Outcome::Refusal(proto::Refusal {
        reason: Some(proto::refusal::Reason::AppendEnvelopeExceeded(_)),
        recorded_cut: None,
        effect,
    })) if effect == proto::refusal::Effect::NotApplied as i32));
    let reply: proto::SubmitReply = decode_control(output.next().await.unwrap().unwrap()).unwrap();
    assert!(matches!(reply.outcome, Some(Outcome::Validated(_))));
    assert_eq!(backend.started_times(), vec![53]);
    assert!(output.next().await.is_none());
}

#[test]
fn adapter_read_preparation_arrives_first_when_asked_and_never_changes() {
    use proto::{
        physical_read_estimate::{Compared, Estimate},
        work_bound::Bound,
    };

    let bound = || {
        Some(proto::WorkBound {
            bound: Some(Bound::Unknown(proto::Empty {})),
        })
    };
    let work = proto::PhysicalWork {
        blocks: bound(),
        versions: Some(proto::WorkBound {
            bound: Some(Bound::Exact(3)),
        }),
        object_requests: bound(),
        object_bytes: bound(),
        local_bytes: bound(),
        peer_bytes: bound(),
        decoded_bytes: bound(),
        retained_bytes: bound(),
    };
    let compared = |rows| proto::PhysicalReadEstimate {
        estimate: Some(Estimate::Compared(Compared {
            scan: Some(work.clone()),
            ordered: Some(work.clone()),
            row_upper_bound: rows,
            memory_bytes: 64,
        })),
    };
    let first = compared(3);
    assert!(validate::read_preparation(Some(&first), None, true).is_ok());
    assert!(validate::read_preparation(None, None, true).is_err(), "asked for, the first chunk carries it");
    assert!(validate::read_preparation(Some(&first), None, false).is_err(), "not asked for, it is absent");
    assert!(validate::read_preparation(None, None, false).is_ok());
    assert!(validate::read_preparation(None, Some(&first), true).is_ok(), "a later chunk may omit it");
    assert!(validate::read_preparation(Some(&first), Some(&first), true).is_ok());
    assert!(validate::read_preparation(Some(&compared(4)), Some(&first), true).is_err(), "a repeat is unchanged");
    let mut unbounded = work.clone();
    unbounded.peer_bytes = None;
    let partial = proto::PhysicalReadEstimate {
        estimate: Some(Estimate::Compared(Compared {
            scan: Some(work),
            ordered: Some(unbounded),
            row_upper_bound: 3,
            memory_bytes: 64,
        })),
    };
    assert!(validate::read_preparation(Some(&partial), None, true).is_err(), "every measure names its bound");
}

fn held_evidence(byte: u8) -> proto::ReadCutEvidence {
    proto::ReadCutEvidence {
        anchor: Some(proto::read_cut_evidence::Anchor::Record(
            proto::read_cut_evidence::Record {
                frame_digest: Bytes::from(vec![byte; 32]),
            },
        )),
        sealed: None,
    }
}

#[test]
fn adapter_held_read_checks_the_surviving_log_identity() {
    use proto::refusal::{LogRegressed, Reason};

    let reason = |head| Reason::LogRegressed(LogRegressed { head });
    let head = cut(4);
    assert!(validate::read_refusal(&reason(Some(head.clone())), Some(&DATABASE)).is_ok());
    assert!(validate::read_refusal(&reason(Some(head)), Some(&[9; 16])).is_err());
    assert!(validate::read_refusal(&reason(None), Some(&DATABASE)).is_err());
}

#[test]
fn adapter_held_read_checks_evidence_and_original_row_positions() {
    let cut = cut(8);
    let anchor = held_evidence(7);
    let origins = [
        proto::RowOrigin {
            database_id: None,
            position: 4,
        },
        proto::RowOrigin {
            database_id: Some(Bytes::from_static(&[9; 16])),
            position: 10,
        },
    ];
    assert!(validate::read_provenance(&cut, Some(&anchor), &origins, 2, true, true).is_ok());
    assert!(validate::read_provenance(&cut, None, &origins, 2, true, true).is_err());
    assert!(validate::read_provenance(&cut, Some(&anchor), &origins, 3, true, true).is_err());
    let future = [proto::RowOrigin {
        database_id: None,
        position: 9,
    }];
    assert!(validate::read_provenance(&cut, Some(&anchor), &future, 1, true, true).is_err());
}

#[tokio::test]
async fn adapter_held_read_cannot_change_frame_identity_between_chunks() {
    let request = proto::ReadRequest {
        database_id: Some(Bytes::from_static(&DATABASE)),
        at: Some(8),
        stream_all: true,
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
    let reader = move |request: proto::ReadRequest| async move {
        assert!(request.require_cut_evidence);
        let chunks = [(false, first), (true, second)]
            .into_iter()
            .map(|(complete, evidence)| {
                let (register_version, register_digest) = ungrouped_register();
                Ok((
                    proto::ReadPage {
                        cut: Some(cut(8)),
                        complete,
                        evidence: Some(evidence),
                        register_version,
                        register_digest,
                        ..Default::default()
                    },
                    Rows::empty(),
                ))
            });
        Ok(stream::iter(chunks).boxed() as ReadStream)
    };
    let mut output = read_exchange(
        BOUND,
        reader,
        schema("rtdb.data.v1.read"),
        stream::iter([frame(request, Rows::empty())]),
    )
    .unwrap();
    check_schema(&output.next().await.unwrap().unwrap()).unwrap();
    let reply: proto::ReadReply = decode_control(output.next().await.unwrap().unwrap()).unwrap();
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
        let request = proto::ReadRequest {
            stream_all: true,
            ..Default::default()
        };
        let reader = move |_: proto::ReadRequest| async move {
            let (register_version, register_digest) = ungrouped_register();
            let chunks = [
                Ok((
                    proto::ReadPage {
                        cut: Some(cut(8)),
                        register_version,
                        register_digest,
                        ..Default::default()
                    },
                    Rows::empty(),
                )),
                Err(Reason::LogRegressed(LogRegressed {
                    head: Some(proto::Cut {
                        database_id: Bytes::copy_from_slice(&database),
                        ..cut(4)
                    }),
                })),
            ];
            Ok(stream::iter(chunks).boxed() as ReadStream)
        };
        let mut output = read_exchange(
            BOUND,
            reader,
            schema("rtdb.data.v1.read"),
            stream::iter([frame(request, Rows::empty())]),
        )
        .unwrap();
        check_schema(&output.next().await.unwrap().unwrap()).unwrap();
        let page: proto::ReadReply = decode_control(output.next().await.unwrap().unwrap()).unwrap();
        assert!(matches!(
            page.outcome,
            Some(proto::read_reply::Outcome::Page(_))
        ));
        let terminal = output.next().await.unwrap();
        if matching {
            let reply: proto::ReadReply = decode_control(terminal.unwrap()).unwrap();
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

fn erase_request(retry_key: &'static [u8]) -> proto::EraseRequest {
    proto::EraseRequest {
        database_id: Bytes::from_static(&DATABASE),
        table: Some(proto::Table {
            schema: "public".into(),
            name: "items".into(),
        }),
        retry_key: Bytes::from_static(retry_key),
        permit_digest: Bytes::from_static(&[7; 32]),
        selector: Some(proto::erase_request::Selector::Keys(proto::EraseKeys {
            keys: vec![Bytes::from_static(b"subject")],
            ids: Vec::new(),
        })),
        scope: proto::EraseReach::IssuerAndDescendants.into(),
        expected_head: None,
    }
}

async fn erase_reply(backend: TestBackend, request: proto::EraseRequest) -> proto::EraseReply {
    let mut output = erase_exchange(
        BOUND,
        backend,
        schema("rtdb.data.v1.erase"),
        stream::iter([frame(request, Rows::empty())]),
    )
    .unwrap();
    check_schema(&output.next().await.unwrap().unwrap()).unwrap();
    let reply = decode_control(output.next().await.unwrap().unwrap()).unwrap();
    assert!(output.next().await.is_none());
    reply
}

#[tokio::test]
async fn adapter_erase_retry_returns_the_original_cut_and_erase_by() {
    use proto::erase_reply::Outcome;

    let backend = TestBackend::new();
    let first = erase_reply(backend.clone(), erase_request(b"erase-retry-key-1")).await;
    let other = erase_reply(backend.clone(), erase_request(b"erase-retry-key-2")).await;
    let retried = erase_reply(backend.clone(), erase_request(b"erase-retry-key-1")).await;
    let Some(Outcome::Recorded(recorded)) = first.outcome else {
        panic!("expected a recorded erase");
    };
    assert_eq!(retried.outcome, Some(Outcome::Recorded(recorded.clone())));
    assert_ne!(other.outcome, Some(Outcome::Recorded(recorded)));
    assert_eq!(backend.erased.lock().unwrap().len(), 2);
}

#[test]
fn adapter_erase_reply_names_its_cut_frame_and_genesis_only_for_nothing_resolved_at_position_zero() {
    use proto::read_cut_evidence::{Anchor, Record};

    let recorded = |position, time_micros, resolved, evidence| proto::EraseRecorded {
        cut: Some(proto::Cut { database_id: Bytes::from_static(&DATABASE), position, time_micros }),
        erase_by_micros: 1_051,
        resolved,
        unmatched: Vec::new(),
        evidence,
        inflight_micros: 3_600_000_000,
    };
    let genesis = Some(proto::ReadCutEvidence { anchor: Some(Anchor::Genesis(proto::Empty {})), sealed: None });
    let short = Some(proto::ReadCutEvidence {
        anchor: Some(Anchor::Record(Record { frame_digest: Bytes::from(vec![1; 31]) })),
        sealed: None,
    });
    assert!(validate::erase_recorded(&recorded(10, Some(51), 1, Some(held_evidence(1))), &DATABASE).is_ok());
    assert!(validate::erase_recorded(&recorded(0, None, 0, genesis.clone()), &DATABASE).is_ok());
    for invalid in [
        recorded(10, Some(51), 1, None),
        recorded(10, Some(51), 1, genesis.clone()),
        recorded(10, Some(51), 1, short),
        recorded(0, None, 0, Some(held_evidence(1))),
        recorded(0, None, 1, genesis),
        proto::EraseRecorded { inflight_micros: 0, ..recorded(10, Some(51), 1, Some(held_evidence(1))) },
    ] {
        assert!(validate::erase_recorded(&invalid, &DATABASE).is_err(), "{invalid:?}");
    }
}

#[tokio::test]
async fn adapter_erase_refuses_an_invalid_predicate_before_the_backend() {
    let backend = TestBackend::new();
    for ranges in [
        vec![],
        vec![proto::ByteRange {
            start: Bytes::from_static(b"b"),
            end: Some(Bytes::from_static(b"a")),
        }],
    ] {
        let mut request = erase_request(b"erase-predicate-1");
        request.selector = Some(proto::erase_request::Selector::Predicate(
            proto::ErasePredicate { ranges },
        ));
        let reply = erase_reply(backend.clone(), request).await;
        assert!(matches!(
            reply.outcome,
            Some(proto::erase_reply::Outcome::Refusal(proto::Refusal {
                reason: Some(proto::refusal::Reason::InvalidPredicate(_)),
                ..
            }))
        ));
    }
    assert!(backend.erased.lock().unwrap().is_empty());
}

#[tokio::test]
async fn adapter_erase_for_a_database_whose_name_was_rebound_is_gone() {
    let backend = TestBackend::new();
    let mut request = erase_request(b"erase-rebound-key");
    request.database_id = Bytes::from_static(&[19; 16]);
    let reply = erase_reply(backend.clone(), request).await;
    assert!(matches!(
        reply.outcome,
        Some(proto::erase_reply::Outcome::Refusal(proto::Refusal {
            reason: Some(proto::refusal::Reason::Gone(_)),
            ..
        }))
    ));
    assert!(backend.erased.lock().unwrap().is_empty());
}

#[test]
fn adapter_erase_is_its_own_command_and_lifecycle_belongs_to_the_control_plane() {
    assert_eq!(
        verb_from_frame(&schema("rtdb.data.v1.erase")).unwrap(),
        Verb::Erase
    );
    let rows_schema = Rows::schema();
    for verb in ["create", "drop", "fork", "restore", "seal_terminal", "bind_source", "unbind_source", "suspend", "read_suspension", "resume"] {
        let command = format!("rtdb.cell.v1.{verb}");
        let mut first: FlightData =
            SchemaAsIpc::new(&rows_schema, &IpcWriteOptions::default()).into();
        first.flight_descriptor = Some(FlightDescriptor::new_cmd(command));
        assert!(verb_from_frame(&first).unwrap().is_lifecycle());
        assert_eq!(
            exchange(BOUND, TestBackend::new(), first, stream::empty())
                .err()
                .unwrap()
                .code(),
            tonic::Code::Unimplemented
        );
    }
}

fn head_query(byte: u8) -> proto::HeadQuery {
    proto::HeadQuery { database_id: Bytes::from(vec![byte; 16]) }
}

fn parked(byte: u8) -> proto::HeadEvidence {
    let database_id = Bytes::from(vec![byte; 16]);
    proto::HeadEvidence {
        scope: Some(proto::ServingScope::placed(proto::ScopeRef { database_id: database_id.clone(), writer_epoch: 1 }, "p", "c")),
        cut: Some(proto::Cut { database_id: database_id.clone(), position: 0, time_micros: None }),
        database_id: database_id.clone(),
        version: 1,
        head: Some(proto::head_evidence::Head::Parked(proto::ParkedHead {
            through: 0,
            chain: Bytes::from_static(&[0; 32]),
            ..Default::default()
        })),
        frame_digest: None,
        restorable_floor: Some(proto::RestorableFloor {
            cut: Some(proto::Cut { database_id, position: 0, time_micros: None }),
            evidence: Some(proto::restorable_floor::Evidence::Genesis(proto::GenesisStart::default())),
        }),
        birth: None,
        last_restore: None,
    }
}

#[test]
fn a_heads_read_names_each_database_once_and_is_answered_in_its_order() {
    let request = |queries: Vec<proto::HeadQuery>| proto::HeadsRequest { databases: queries };
    assert!(validate::heads(&request(vec![head_query(1), head_query(2)])).is_ok());
    assert!(validate::heads(&request(vec![head_query(1), head_query(1)])).is_err(), "a database named twice");
    assert!(validate::heads(&request((0..=validate::MAX_HEADS).map(|_| head_query(1)).collect())).is_err(), "past the most one read names");
    let asked = request(vec![head_query(1), head_query(2)]);
    assert!(validate::head_evidence(&asked, &[parked(1), parked(2)]).is_ok());
    assert!(validate::head_evidence(&asked, &[parked(2), parked(1)]).is_err(), "out of order");
    assert!(validate::head_evidence(&asked, &[parked(1)]).is_err(), "one evidence per query");
}

#[test]
fn a_parked_head_refuses_missing_floor_evidence_and_accepts_an_annex_only_version() {
    let request = proto::HeadsRequest { databases: vec![head_query(1)] };
    let mut evidence = parked(1);
    evidence.version = 2;
    assert!(validate::head_evidence(&request, std::slice::from_ref(&evidence)).is_ok());
    evidence.restorable_floor = None;
    assert!(validate::head_evidence(&request, &[evidence]).is_err());
}

#[test]
fn heads_refuses_a_missing_or_mismatched_fork_floor() {
    use proto::restorable_floor::Evidence;

    let request = proto::HeadsRequest { databases: vec![head_query(1)] };
    let mut evidence = parked(1);
    evidence.cut.as_mut().unwrap().position = 8;
    let Some(proto::head_evidence::Head::Parked(head)) = &mut evidence.head else { panic!("expected a parked head") };
    head.through = 8;
    evidence.restorable_floor = Some(proto::RestorableFloor {
        cut: Some(proto::Cut { database_id: evidence.database_id.clone(), position: 7, time_micros: Some(70) }),
        evidence: Some(Evidence::ForkBirth(crate::protocol::seal_evidence::tests::birth_evidence([1; 16], [2; 16], 7, Some(70), None))),
    });
    assert!(validate::head_evidence(&request, std::slice::from_ref(&evidence)).is_ok());
    let mut changed = evidence.clone();
    changed.restorable_floor.as_mut().unwrap().cut.as_mut().unwrap().position = 6;
    assert!(validate::head_evidence(&request, &[changed]).is_err());
    evidence.restorable_floor = None;
    let legacy = proto::HeadEvidence::decode(evidence.encode_to_vec().as_slice()).unwrap();
    assert!(validate::head_evidence(&request, &[legacy]).is_err());
}

#[test]
fn heads_validates_created_birth_evidence_and_refuses_mismatches() {
    let request = proto::HeadsRequest { databases: vec![head_query(1)] };
    let mut evidence = parked(1);
    evidence.version = 2;
    evidence.scope.as_mut().unwrap().r#ref.as_mut().unwrap().writer_epoch = 2;
    let created = crate::protocol::seal_evidence::tests::created_birth_evidence([1; 16], 2, "p", "c");
    evidence.birth = Some(proto::BirthEvidence { birth: Some(proto::birth_evidence::Birth::Created(created)) });
    assert!(validate::head_evidence(&request, std::slice::from_ref(&evidence)).is_ok());

    let mut wrong_db = evidence.clone();
    wrong_db.birth = Some(proto::BirthEvidence {
        birth: Some(proto::birth_evidence::Birth::Created(
            crate::protocol::seal_evidence::tests::created_birth_evidence([2; 16], 2, "p", "c"),
        )),
    });
    assert!(validate::head_evidence(&request, &[wrong_db]).is_err());

    let mut wrong_cell = evidence.clone();
    wrong_cell.birth = Some(proto::BirthEvidence {
        birth: Some(proto::birth_evidence::Birth::Created(
            crate::protocol::seal_evidence::tests::created_birth_evidence([1; 16], 2, "p", "other"),
        )),
    });
    assert!(validate::head_evidence(&request, &[wrong_cell]).is_err());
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
    let request = proto::HeadsRequest { databases: vec![head_query(1)] };
    assert!(validate::head_evidence(&request, &[reply]).is_err());
}

struct ParkedHeads;

#[async_trait::async_trait]
impl HeadsBackend for ParkedHeads {
    async fn grant_roots(&self, request: proto::GrantRootsRequest) -> Outcome<proto::GrantRootSet> {
        assert_eq!(request.pool, "p");
        Ok(proto::GrantRootSet { version: 3, roots: vec![] })
    }

    async fn seals_after(&self, _: proto::SealsAfterRequest) -> Outcome<proto::SealsAfterPage> {
        Ok(proto::SealsAfterPage::default())
    }

    async fn feed_position(&self, request: proto::FeedPositionRequest) -> Outcome<proto::PoolWatchPosition> {
        Ok(proto::PoolWatchPosition {
            pool: request.pool,
            intervals: request.intervals,
            ..Default::default()
        })
    }

    async fn heads(&self, queries: Vec<proto::HeadQuery>) -> Outcome<Vec<proto::HeadEvidence>> {
        Ok(queries.iter().map(|query| parked(query.database_id[0])).collect())
    }

    async fn serving_scope(&self, database_id: Bytes) -> Outcome<proto::ServingScope> {
        Ok(proto::ServingScope::placed(proto::ScopeRef { database_id, writer_epoch: 1 }, "p", "c"))
    }

    async fn pool_watch(&self, request: proto::PoolWatchRequest) -> Outcome<proto::PoolWatchPage> {
        assert_eq!(request.pool, "p");
        Ok(proto::PoolWatchPage { position: request.position, ..Default::default() })
    }

    async fn pool_head_replay(&self, request: proto::PoolHeadReplayRequest) -> Outcome<proto::PoolHeadReplayPage> {
        assert_eq!(request.pool, "p");
        Ok(proto::PoolHeadReplayPage {
            from: request.after, through: request.through, interval: request.interval,
            changes: Vec::new(), remainder: Some(proto::pool_head_replay_page::Remainder::Complete(proto::Empty {})),
            repaired_keeper: None,
        })
    }
}

#[tokio::test]
async fn grant_roots_uses_the_directory_exchange_without_rows() {
    let command = schema("rtdb.cell.v1.grant_roots");
    let request = proto::GrantRootsRequest { pool: "p".into() };
    let mut output = heads_exchange(ParkedHeads, command, stream::iter([frame(request, Rows::empty())])).unwrap();
    check_schema(&output.next().await.unwrap().unwrap()).unwrap();
    let answer: proto::GrantRootsReply = decode_control(output.next().await.unwrap().unwrap()).unwrap();
    assert_eq!(answer.outcome, Some(proto::grant_roots_reply::Outcome::Roots(proto::GrantRootSet { version: 3, roots: vec![] })));
    assert!(output.next().await.is_none());
}

#[tokio::test]
async fn pool_head_replay_echoes_one_interval_and_requires_a_sampled_horizon() {
    let command = schema("rtdb.cell.v1.pool_head_replay");
    let interval = proto::FeedKeyInterval { start: Bytes::from_static(b"a"), end: Some(Bytes::from_static(b"b")) };
    let range = rtdb_log::feed_key::FeedInterval { start: b"a".to_vec(), end: Some(b"b".to_vec()) };
    let after = proto::PoolWatchPosition { cell: "c".into(), pool: "p".into(), intervals: vec![interval.clone()], ..Default::default() };
    let through = proto::PoolWatchPosition {
        head_shards: vec![proto::HeadFeedCursor { shard: rtdb_log::head_feed::summary_cursor(&range), ..Default::default() }],
        ..after.clone()
    };
    let request = proto::PoolHeadReplayRequest {
        pool: "p".into(), interval: Some(interval.clone()), after: Some(after.clone()), through: Some(through.clone()),
        keeper_floor: None, continuation: None,
    };
    assert!(validate::pool_head_replay(&proto::PoolHeadReplayRequest { through: None, ..request.clone() }).is_err());
    let mut invalid = request.clone();
    invalid.through.as_mut().unwrap().head_shards.clear();
    assert!(validate::pool_head_replay(&invalid).is_err());
    let mut invalid = request.clone();
    invalid.through.as_mut().unwrap().intervals[0].start = Bytes::from_static(b"0");
    assert!(validate::pool_head_replay(&invalid).is_err());

    let mut output = heads_exchange(ParkedHeads, command, stream::iter([frame(request, Rows::empty())])).unwrap();
    check_schema(&output.next().await.unwrap().unwrap()).unwrap();
    let reply: proto::PoolHeadReplayReply = decode_control(output.next().await.unwrap().unwrap()).unwrap();
    let Some(proto::pool_head_replay_reply::Outcome::Page(page)) = reply.outcome else { panic!("expected a replay page") };
    assert_eq!((page.interval, page.from, page.through), (Some(interval), Some(after), Some(through)));
    assert_eq!(page.remainder, Some(proto::pool_head_replay_page::Remainder::Complete(proto::Empty {})));
    assert!(output.next().await.is_none());
}

#[tokio::test]
async fn append_envelope_capability_returns_the_admission_contract() {
    let command = schema("rtdb.data.v1.capabilities");
    let request = frame(proto::Empty {}, Rows::empty());
    let mut output = heads_exchange(ParkedHeads, command, stream::iter([request])).unwrap();
    check_schema(&output.next().await.unwrap().unwrap()).unwrap();
    let reply: proto::Capabilities = decode_control(output.next().await.unwrap().unwrap()).unwrap();
    assert_eq!(reply.append_envelope, Some(APPEND_ENVELOPE));
    assert_eq!(reply.max_row_deadlines, rtdb_log::deadline::row::MAX_ROW_DEADLINES as u32);
    assert!(output.next().await.is_none());
}

#[tokio::test]
async fn seals_after_uses_the_directory_exchange_and_requires_the_same_database() {
    use proto::seals_after_request::Start;
    let database_id = head_query(1).database_id;
    let request = proto::SealsAfterRequest {
        database_id: database_id.clone(),
        start: Some(Start::After(proto::SealEvidence {
            segment_id: Bytes::from_static(&[0; 16]), genesis: Bytes::from_static(b"genesis"),
            seal: Bytes::from_static(&[0; logkeeper_contract::BATCH_SEAL_BYTES]), kind: 0,
        })),
        through: Some(proto::Cut { database_id, position: 5, time_micros: None }),
    };
    let command = schema("rtdb.cell.v1.seals_after");
    let mut output = heads_exchange(ParkedHeads, command, stream::iter([frame(request.clone(), Rows::empty())])).unwrap();
    check_schema(&output.next().await.unwrap().unwrap()).unwrap();
    let reply: proto::SealsAfterReply = decode_control(output.next().await.unwrap().unwrap()).unwrap();
    assert_eq!(reply.outcome, Some(proto::seals_after_reply::Outcome::Page(proto::SealsAfterPage::default())));
    assert!(output.next().await.is_none());
    let genesis = proto::SealsAfterRequest {
        start: Some(Start::Genesis(proto::GenesisStart {
            segment_id: Bytes::from_static(&[1; 16]), chain_base: Bytes::from_static(&[2; 32]), position: 0,
        })),
        ..request.clone()
    };
    assert!(validate::seals_after(&genesis).is_ok());
    assert!(validate::seals_after(&proto::SealsAfterRequest { start: None, ..genesis }).is_err());
    let other = proto::SealsAfterRequest { database_id: head_query(2).database_id, ..request };
    assert!(validate::seals_after(&other).is_err());
}

#[tokio::test]
async fn restore_chain_uses_the_directory_exchange_and_validates_from_marker() {
    let database_id = head_query(1).database_id;
    let request = proto::RestoreChainRequest { database_id: database_id.clone(), from_marker: None };
    let command = schema("rtdb.cell.v1.restore_chain");
    let mut output = heads_exchange(ParkedHeads, command, stream::iter([frame(request.clone(), Rows::empty())])).unwrap();
    check_schema(&output.next().await.unwrap().unwrap()).unwrap();
    let reply: proto::RestoreChainReply = decode_control(output.next().await.unwrap().unwrap()).unwrap();
    assert_eq!(
        reply.outcome,
        Some(proto::restore_chain_reply::Outcome::Refusal(proto::Refusal::new(
            proto::refusal::Reason::Unavailable(proto::Empty {}),
            RefusalEffect::NotApplied,
        ))),
    );
    assert!(output.next().await.is_none());
    assert!(validate::restore_chain_request(&request).is_ok());
    assert!(validate::restore_chain_request(&proto::RestoreChainRequest { database_id: database_id.clone(), from_marker: Some(5) }).is_ok());
    assert!(validate::restore_chain_request(&proto::RestoreChainRequest { database_id, from_marker: Some(0) }).is_err());
    assert!(validate::restore_chain_request(&proto::RestoreChainRequest { database_id: Bytes::from_static(b"short"), from_marker: None }).is_err());
}

#[tokio::test]
async fn feed_position_uses_the_directory_exchange() {
    let request = proto::FeedPositionRequest {
        pool: "p".into(), intervals: vec![proto::FeedKeyInterval { start: Bytes::new(), end: None }],
    };
    let command = schema("rtdb.cell.v1.feed_position");
    let mut output = heads_exchange(ParkedHeads, command, stream::iter([frame(request.clone(), Rows::empty())])).unwrap();
    check_schema(&output.next().await.unwrap().unwrap()).unwrap();
    let reply: proto::FeedPositionReply = decode_control(output.next().await.unwrap().unwrap()).unwrap();
    assert_eq!(reply.outcome, Some(proto::feed_position_reply::Outcome::Position(proto::PoolWatchPosition {
        pool: request.pool, intervals: request.intervals, ..Default::default()
    })));
    assert!(output.next().await.is_none());
}

#[tokio::test]
async fn pool_watch_uses_the_directory_exchange_and_rejects_duplicate_cursors() {
    let intervals = vec![proto::FeedKeyInterval { start: b"a".as_slice().into(), end: Some(b"z".as_slice().into()) }];
    let request = proto::PoolWatchRequest {
        pool: "p".into(), position: Some(proto::PoolWatchPosition {
            head_shards: vec![proto::HeadFeedCursor { shard: "610".into(), sequence: 3, through: 8, replay_base: None }],
            intervals: intervals.clone(), cell: "c".into(), pool: "p".into(), ..Default::default()
        }), intervals, databases: Vec::new(),
    };
    let command = || schema("rtdb.cell.v1.pool_watch");
    assert_eq!(exchange(BOUND, TestBackend::new(), command(), stream::empty()).err().unwrap().code(), tonic::Code::Unimplemented);
    let mut output = heads_exchange(ParkedHeads, command(), stream::iter([frame(request.clone(), Rows::empty())])).unwrap();
    check_schema(&output.next().await.unwrap().unwrap()).unwrap();
    let reply: proto::PoolWatchReply = decode_control(output.next().await.unwrap().unwrap()).unwrap();
    assert_eq!(reply.outcome, Some(proto::pool_watch_reply::Outcome::Page(proto::PoolWatchPage {
        position: request.position.clone(), ..Default::default()
    })));
    assert!(output.next().await.is_none());

    let cursor = proto::PoolWatchDatabaseCursor {
        database_id: head_query(1).database_id,
        last: Some(proto::SealEvidence {
            segment_id: Bytes::from_static(&[0; 16]), genesis: Bytes::from_static(b"genesis"),
            seal: Bytes::from_static(&[0; logkeeper_contract::BATCH_SEAL_BYTES]), kind: 0,
        }),
        ..Default::default()
    };
    assert!(validate::pool_watch(&proto::PoolWatchRequest { databases: vec![cursor.clone()], ..request.clone() }).is_ok());
    let duplicate = proto::PoolWatchRequest { databases: vec![cursor.clone(), cursor], ..request };
    let mut output = heads_exchange(ParkedHeads, command(), stream::iter([frame(duplicate, Rows::empty())])).unwrap();
    check_schema(&output.next().await.unwrap().unwrap()).unwrap();
    assert_eq!(output.next().await.unwrap().unwrap_err().code(), tonic::Code::InvalidArgument);
}

#[tokio::test]
async fn a_serving_scope_exchange_names_its_own_database() {
    let database_id = head_query(3).database_id;
    let mut output = heads_exchange(
        ParkedHeads,
        schema("rtdb.cell.v1.serving_scope"),
        stream::iter([frame(proto::ServingScopeRequest { database_id: database_id.clone() }, Rows::empty())]),
    ).unwrap();
    check_schema(&output.next().await.unwrap().unwrap()).unwrap();
    let reply: proto::ServingScopeReply = decode_control(output.next().await.unwrap().unwrap()).unwrap();
    assert_eq!(reply.outcome, Some(proto::serving_scope_reply::Outcome::Scope(proto::ServingScope::placed(
        proto::ScopeRef { database_id, writer_epoch: 1 }, "p", "c",
    ))));
    assert!(output.next().await.is_none());
}

#[tokio::test]
async fn confirm_scopes_answers_each_database_in_order_and_bounds_the_batch() {
    let ids = (0u128..1024).map(|id| Bytes::copy_from_slice(&id.to_be_bytes())).collect::<Vec<_>>();
    let exchange = |database_ids| heads_exchange(
        ParkedHeads, schema("rtdb.cell.v1.confirm_scopes"),
        stream::iter([frame(proto::ConfirmScopesRequest { database_ids }, Rows::empty())]),
    ).unwrap();
    let mut replies = exchange(ids.clone());
    check_schema(&replies.next().await.unwrap().unwrap()).unwrap();
    let reply: proto::ConfirmScopesReply = decode_control(replies.next().await.unwrap().unwrap()).unwrap();
    assert_eq!(reply.scopes.into_iter().map(|scope| scope.database_id).collect::<Vec<_>>(), ids);
    assert!(replies.next().await.is_none());

    let mut oversized = ids.clone();
    oversized.push(Bytes::copy_from_slice(&1024u128.to_be_bytes()));
    let mut replies = exchange(oversized);
    check_schema(&replies.next().await.unwrap().unwrap()).unwrap();
    assert_eq!(replies.next().await.unwrap().unwrap_err().code(), tonic::Code::InvalidArgument);
}

#[tokio::test]
async fn a_heads_exchange_needs_no_database_route() {
    use proto::heads_reply::Outcome;

    assert_eq!(exchange(BOUND, TestBackend::new(), schema("rtdb.cell.v1.heads"), stream::empty()).err().unwrap().code(), tonic::Code::Unimplemented);
    let mut output = heads_exchange(
        ParkedHeads,
        schema("rtdb.cell.v1.heads"),
        stream::iter([frame(proto::HeadsRequest { databases: vec![head_query(3), head_query(4)] }, Rows::empty())]),
    )
    .unwrap();
    check_schema(&output.next().await.unwrap().unwrap()).unwrap();
    let reply: proto::HeadsReply = decode_control(output.next().await.unwrap().unwrap()).unwrap();
    let Some(Outcome::Read(read)) = reply.outcome else { panic!("a heads read") };
    assert_eq!(read.heads, [parked(3), parked(4)]);
}

#[tokio::test]
async fn retained_footprint_uses_the_directory_exchange_without_rows() {
    let command = "rtdb.data.v1.retained_footprint";
    assert_eq!(exchange(BOUND, TestBackend::new(), schema(command), stream::empty()).err().unwrap().code(),
        tonic::Code::Unimplemented);

    let mut output = heads_exchange(ParkedHeads, schema(command), stream::iter([
        frame(proto::RetainedFootprintRequest { databases: vec![head_query(1)] }, Rows::empty()),
    ])).unwrap();
    check_schema(&output.next().await.unwrap().unwrap()).unwrap();
    let reply: proto::RetainedFootprintReply = decode_control(output.next().await.unwrap().unwrap()).unwrap();
    assert_eq!(reply.outcome, Some(proto::retained_footprint_reply::Outcome::Refusal(
        proto::Refusal::new(proto::refusal::Reason::Unavailable(proto::Empty {}), RefusalEffect::NotApplied),
    )));
    assert!(output.next().await.is_none());
}

#[tokio::test]
async fn logical_census_uses_the_directory_exchange_without_rows() {
    let command = "rtdb.data.v1.logical_census";
    assert_eq!(exchange(BOUND, TestBackend::new(), schema(command), stream::empty()).err().unwrap().code(),
        tonic::Code::Unimplemented);

    let request = proto::LogicalCensusRequest { databases: vec![
        proto::LogicalCensusQuery { database_id: head_query(1).database_id, expected_head_version: 1 },
        proto::LogicalCensusQuery { database_id: head_query(2).database_id, expected_head_version: 2 },
    ] };
    let mut output = heads_exchange(ParkedHeads, schema(command), stream::iter([
        frame(request, Rows::empty()),
    ])).unwrap();
    check_schema(&output.next().await.unwrap().unwrap()).unwrap();
    let reply: proto::LogicalCensusReply = decode_control(output.next().await.unwrap().unwrap()).unwrap();
    assert_eq!(reply.outcome, Some(proto::logical_census_reply::Outcome::Refusal(
        proto::Refusal::new(proto::refusal::Reason::Unavailable(proto::Empty {}), RefusalEffect::NotApplied),
    )));
    assert!(output.next().await.is_none());

    use proto::{SuspensionIdentity, logical_census_entry::{HeadChanged, Outcome}};
    let database_id = head_query(1).database_id;
    let request = proto::LogicalCensusQuery { database_id: database_id.clone(), expected_head_version: 2 };
    let valid_cut = proto::Cut { database_id: database_id.clone(), position: 4, time_micros: Some(40) };
    let valid_held = SuspensionIdentity {
        retry_key: Bytes::from_static(&[5; 16]),
        scope: Some(proto::ServingScope::placed(proto::ScopeRef { database_id: database_id.clone(), writer_epoch: 2 }, "p", "c")),
    };
    assert!(validate::logical_census_reply(&request, &Outcome::HeadChanged(HeadChanged {
        current_head_version: 3, register_version: 1, register_digest: vec![4; 32].into(), current_cut: Some(valid_cut.clone()), held: Some(valid_held.clone()),
    })).is_ok());
    assert!(validate::logical_census_reply(&request, &Outcome::HeadChanged(HeadChanged {
        current_head_version: 3, register_version: 1, register_digest: vec![4; 32].into(), current_cut: Some(valid_cut.clone()), held: None,
    })).is_ok());
    assert!(validate::logical_census_reply(&request, &Outcome::HeadChanged(HeadChanged {
        current_head_version: 3, register_version: 1, register_digest: vec![4; 32].into(), current_cut: None, held: None,
    })).is_err());
    assert!(validate::logical_census_reply(&request, &Outcome::HeadChanged(HeadChanged {
        current_head_version: 3, register_version: 1, register_digest: vec![4; 32].into(),
        current_cut: Some(proto::Cut { database_id: database_id.clone(), position: 0, time_micros: Some(1) }),
        held: None,
    })).is_err());
    assert!(validate::logical_census_reply(&request, &Outcome::HeadChanged(HeadChanged {
        current_head_version: 3, register_version: 1, register_digest: vec![4; 32].into(), current_cut: Some(valid_cut.clone()),
        held: Some(SuspensionIdentity { retry_key: Bytes::from_static(&[5; 4]), ..valid_held.clone() }),
    })).is_err());
        assert!(validate::logical_census_reply(&request, &Outcome::HeadChanged(HeadChanged {
        current_head_version: 3, register_version: 1, register_digest: vec![4; 32].into(), current_cut: Some(valid_cut),
        held: Some(SuspensionIdentity {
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
    let request = proto::LogicalCensusQuery { database_id: database_id.clone(), expected_head_version: 2 };
    let valid_cut = proto::Cut { database_id: database_id.clone(), position: 4, time_micros: Some(40) };
    let moment = |v: u128| Bytes::from(v.to_be_bytes().to_vec());
    let valid_totals = || CensusTotals {
        live_keys: 2,
        logical_key_bytes: 12,
        logical_value_bytes: 34,
        index_bytes: 56,
        live_keys_moment: moment(200),
        logical_key_bytes_moment: moment(1_200),
        logical_value_bytes_moment: moment(3_400),
        index_bytes_moment: moment(5_600),
    };
    let valid_groups = || Groups {
        groups: vec![Group { name: "rows".into(), totals: Some(valid_totals()) }],
        ungrouped: Some(valid_totals()),
        counters: vec![Counter { name: "balance".into(), value: -7, moment: moment((-7i128 as u128).wrapping_mul(100)) }],
    };
    let census = |groups| Outcome::Census(LogicalCensus {
        head_version: 2,
        cut: Some(valid_cut.clone()),
        register_version: 1,
        register_digest: vec![4; 32].into(),
        as_of_micros: 500,
        contents: Some(Contents::Groups(groups)),
    });

    assert!(validate::logical_census_reply(&request, &census(valid_groups())).is_ok());

    let mut bad_ungrouped = valid_groups();
    bad_ungrouped.ungrouped.as_mut().unwrap().live_keys_moment = Bytes::from_static(&[0; 8]);
    assert!(validate::logical_census_reply(&request, &census(bad_ungrouped)).is_err());

    let mut bad_group = valid_groups();
    bad_group.groups[0].totals.as_mut().unwrap().index_bytes_moment = Bytes::new();
    assert!(validate::logical_census_reply(&request, &census(bad_group)).is_err());

    let mut bad_counter = valid_groups();
    bad_counter.counters[0].moment = Bytes::from_static(&[1; 15]);
    assert!(validate::logical_census_reply(&request, &census(bad_counter)).is_err());
}

#[test]
fn logical_census_refuses_unary_frames_and_oversized_or_duplicate_batches() {
    let mut legacy = vec![0x0a, 16];
    legacy.extend([4; 16]);
    legacy.extend([0x10, 1]);
    let retired = proto::LogicalCensusRequest::decode(legacy.as_slice()).unwrap();
    assert!(validate::logical_census_request(&retired).is_err());
    let mut batch = proto::LogicalCensusRequest { databases: (1u128..=1024).map(|id| proto::LogicalCensusQuery {
        database_id: id.to_be_bytes().to_vec().into(), expected_head_version: 1,
    }).collect() };
    assert!(validate::logical_census_request(&batch).is_ok());
    batch.databases.push(proto::LogicalCensusQuery {
        database_id: 1025u128.to_be_bytes().to_vec().into(), expected_head_version: 1,
    });
    assert!(validate::logical_census_request(&batch).is_err());
    batch.databases.pop();
    batch.databases[1] = batch.databases[0].clone();
    assert!(validate::logical_census_request(&batch).is_err());
}

#[test]
fn a_read_asking_for_an_exact_seal_gets_the_seal_of_its_cuts_batch_and_the_default_stays_covering() {
    let segments = SealedSubmits::new(1);
    let (signer, genesis) = &segments.segments[0];
    let chain = logkeeper_contract::chain_base(genesis.id());
    let sealed = |last: u64, kind: proto::SealKind| {
        let seal = crate::protocol::seal_evidence::tests::seal(signer, genesis, last - 1, last, chain, chain, last);
        Some(crate::protocol::seal_evidence::seal_evidence(genesis, Some(&seal), kind))
    };
    let evidence = |sealed| proto::ReadCutEvidence { sealed, ..held_evidence(1) };
    let at = cut(3);
    let provenance = |evidence: &proto::ReadCutEvidence| validate::read_provenance(&at, Some(evidence), &[], 0, true, false);
    let exact = evidence(sealed(3, proto::SealKind::Exact));
    assert!(provenance(&exact).is_ok() && validate::seal_kind(exact.sealed.as_ref(), proto::SealKind::Exact).is_ok());
    assert!(provenance(&evidence(sealed(4, proto::SealKind::Exact))).is_err(), "an exact seal is of the cut's own batch");
    let spanning = crate::protocol::seal_evidence::tests::seal(signer, genesis, 1, 4, chain, chain, 4);
    let inside = evidence(Some(crate::protocol::seal_evidence::seal_evidence(genesis, Some(&spanning), proto::SealKind::Exact)));
    assert!(provenance(&inside).is_ok(), "a cut inside a batch has that batch's exact seal");
    let covering = evidence(sealed(4, proto::SealKind::Covering));
    assert!(provenance(&covering).is_ok());
    assert!(validate::seal_kind(covering.sealed.as_ref(), proto::SealKind::Exact).is_err(), "never a covering seal for an exact ask");
    assert!(validate::seal_kind(None, proto::SealKind::Exact).is_err(), "never no seal for an exact ask");
    assert_eq!(proto::ReadRequest::default().seal_evidence(), proto::SealKind::Covering);
    assert!(validate::seal_kind(covering.sealed.as_ref(), proto::ReadRequest::default().seal_evidence()).is_ok());
    let exact_without_evidence = proto::ReadRequest { seal_evidence: proto::SealKind::Exact.into(), ..Default::default() };
    assert!(validate::read(&exact_without_evidence).is_err(), "an exact seal rides the cut evidence");
}

#[tokio::test]
async fn adapter_read_returns_cut_retired_with_the_requested_position() {
    let request = proto::ReadRequest { database_id: Some(Bytes::from_static(&DATABASE)), at: Some(5), ..Default::default() };
    assert_eq!(crate::protocol::read_seal_kind(&request), Some(proto::SealKind::Exact));
    let retired = proto::refusal::Reason::CutRetired(proto::refusal::CutRetired { cut: Some(cut(5)) });
    let expected = retired.clone();
    let mut output = read_exchange(
        BOUND,
        move |_| async move { Err(retired) },
        schema("rtdb.data.v1.read"),
        stream::iter([frame(request, Rows::empty())]),
    ).unwrap();
    check_schema(&output.next().await.unwrap().unwrap()).unwrap();
    let reply: proto::ReadReply = decode_control(output.next().await.unwrap().unwrap()).unwrap();
    assert_eq!(reply.outcome, Some(proto::read_reply::Outcome::Refusal(proto::Refusal::new(expected, RefusalEffect::NotApplied))));
    assert!(output.next().await.is_none());
}

#[tokio::test]
async fn undone_read_refusal_sets_not_applied_and_validates_bounds_and_head_last_restore() {
    let id = Bytes::from_static(&DATABASE);
    let undone = proto::refusal::Reason::Undone(proto::refusal::Undone {
        restored_marker: Some(proto::Cut { database_id: id.clone(), position: 9, time_micros: Some(50) }),
        cap: Some(proto::Cut { database_id: id.clone(), position: 4, time_micros: Some(50) }),
    });
    let expected = undone.clone();
    let request = proto::ReadRequest { database_id: Some(id.clone()), at: Some(6), ..Default::default() };
    let mut output = read_exchange(
        BOUND,
        move |_| async move { Err(undone) },
        schema("rtdb.data.v1.read"),
        stream::iter([frame(request, Rows::empty())]),
    ).unwrap();
    check_schema(&output.next().await.unwrap().unwrap()).unwrap();
    let reply: proto::ReadReply = decode_control(output.next().await.unwrap().unwrap()).unwrap();
    assert_eq!(reply.outcome, Some(proto::read_reply::Outcome::Refusal(proto::Refusal::new(expected.clone(), RefusalEffect::NotApplied))));
    assert!(output.next().await.is_none());

    // validate::read_refusal accepts valid Undone and rejects malformed bounds/ids/times.
    assert!(validate::read_refusal(&expected, Some(&DATABASE)).is_ok());
    assert!(validate::read_refusal(&expected, Some(&[9; 16])).is_err());
    for bad in [
        proto::refusal::Undone { restored_marker: None, cap: Some(cut(4)) },
        proto::refusal::Undone { restored_marker: Some(cut(9)), cap: None },
        proto::refusal::Undone {
            restored_marker: Some(proto::Cut { database_id: id.clone(), position: 4, time_micros: Some(50) }),
            cap: Some(proto::Cut { database_id: id.clone(), position: 4, time_micros: Some(50) }),
        },
        proto::refusal::Undone {
            restored_marker: Some(proto::Cut { database_id: id.clone(), position: 9, time_micros: Some(60) }),
            cap: Some(proto::Cut { database_id: id.clone(), position: 4, time_micros: Some(50) }),
        },
        proto::refusal::Undone {
            restored_marker: Some(proto::Cut { database_id: id.clone(), position: 9, time_micros: Some(1) }),
            cap: Some(proto::Cut { database_id: id, position: 0, time_micros: Some(1) }),
        },
    ] {
        assert!(validate::read_refusal(&proto::refusal::Reason::Undone(bad), Some(&DATABASE)).is_err());
    }

    // HeadEvidence.last_restore is rejected on Head::Refusal.
    let mut refused_head = proto::HeadEvidence {
        database_id: Bytes::from(vec![1; 16]),
        head: Some(proto::head_evidence::Head::Refusal(proto::Refusal::new(
            proto::refusal::Reason::Unauthorized(proto::Empty {}),
            RefusalEffect::NotApplied,
        ))),
        ..Default::default()
    };
    let asked = proto::HeadsRequest { databases: vec![head_query(1)] };
    assert!(validate::head_evidence(&asked, &[refused_head.clone()]).is_ok());
    refused_head.last_restore = Some(proto::LastRestoreEvidence::default());
    assert!(validate::head_evidence(&asked, &[refused_head]).is_err());
}

#[test]
fn a_custody_receipt_carries_only_an_exact_seal_with_its_genesis_inlined() {
    let segments = SealedSubmits::new(1);
    let (signer, genesis) = &segments.segments[0];
    let chain = logkeeper_contract::chain_base(genesis.id());
    let seal = crate::protocol::seal_evidence::tests::seal(signer, genesis, 9, 10, chain, chain, 10);
    let receipt = |sealed: proto::SealEvidence| proto::EraseRecorded {
        cut: Some(proto::Cut { database_id: Bytes::from_static(&DATABASE), position: 10, time_micros: Some(51) }),
        erase_by_micros: 1_051,
        resolved: 1,
        unmatched: Vec::new(),
        evidence: Some(proto::ReadCutEvidence { sealed: Some(sealed), ..held_evidence(1) }),
        inflight_micros: 3_600_000_000,
    };
    let exact = crate::protocol::seal_evidence::seal_evidence(genesis, Some(&seal), proto::SealKind::Exact);
    assert!(validate::erase_recorded(&receipt(exact.clone()), &DATABASE).is_ok());
    let (inlined, verified) = crate::protocol::seal_evidence::decode(&exact, None).unwrap();
    assert!(rtdb_log::writer_seal::VerifiedSeal::verify(&inlined, &verified.unwrap()).is_ok(), "the receipt verifies from its own genesis and seal");
    let covering = crate::protocol::seal_evidence::seal_evidence(genesis, Some(&seal), proto::SealKind::Covering);
    assert!(validate::erase_recorded(&receipt(covering), &DATABASE).is_err(), "a custody receipt never carries a covering seal");
    let bare = proto::SealEvidence { genesis: Bytes::new(), ..exact };
    assert!(validate::erase_recorded(&receipt(bare), &DATABASE).is_err(), "a custody receipt never leaves its genesis to an earlier reply");
}

#[tokio::test]
async fn an_exact_seal_in_a_submit_exchange_always_inlines_its_genesis() {
    let seals = applied_seals(SealedSubmits::new(1), proto::SealKind::Exact).await;
    assert!(seals.iter().all(|seal| seal.as_ref().is_ok_and(|seal| !seal.genesis.is_empty())), "{seals:?}");
}

fn subscribe_command(id: u64, byte: u8) -> proto::WatchSessionRequest {
    let database_id = Bytes::from(vec![byte; 16]);
    proto::WatchSessionRequest {
        subscription_id: id,
        command: Some(proto::watch_session_request::Command::Subscribe(proto::SubscribeRequest {
            database_id: database_id.clone(),
            from: Some(proto::Cut { database_id, position: 11, time_micros: None }),
            ..Default::default()
        })),
    }
}

#[tokio::test]
async fn one_watch_session_routes_database_and_pool_feed_subscriptions() {
    use proto::{watch_session_reply::Outcome as Reply, watch_session_request::Command};

    let (input, requests) = futures::channel::mpsc::unbounded();
    let (page_sender, pages) = futures::channel::mpsc::unbounded();
    let mut pages = Some(pages);
    let mut output = watch_session_exchange(
        schema("rtdb.cell.v1.watch_session"), requests, rtdb_budget::memory::MemoryBudget::new(1 << 20),
        move |request, _| {
            let subscription = match request {
                WatchRequest::Database(request) => {
                    let from = request.from.unwrap();
                    let event = proto::SubscriptionEvent {
                        database_id: request.database_id.clone(), resume_cursor: Bytes::from_static(b"next"),
                        event: Some(proto::subscription_event::Event::Changed(proto::SubscriptionChanged {
                            through: Some(proto::Cut { position: from.position + 1, ..from }), sealed: None,
                        })),
                    };
                    WatchSubscription::Database {
                        database_id: request.database_id,
                        events: stream::iter([Ok(event)]).chain(stream::pending()).boxed(),
                    }
                }
                WatchRequest::PoolFeed { selection, capability_chain } => {
                    assert_eq!(selection.pool, "p");
                    assert_eq!(capability_chain, Bytes::from_static(b"range credential"));
                    WatchSubscription::PoolFeed(pages.take().unwrap().boxed())
                }
            };
            futures::future::ready(Ok(subscription))
        },
    ).unwrap();
    check_schema(&output.next().await.unwrap().unwrap()).unwrap();
    for (id, byte) in [(1, 21), (2, 22)] {
        input.unbounded_send(frame(subscribe_command(id, byte), Rows::empty())).unwrap();
        let reply: proto::WatchSessionReply = decode_control(output.next().await.unwrap().unwrap()).unwrap();
        assert_eq!(reply.subscription_id, id);
        assert!(matches!(reply.outcome, Some(Reply::Subscribed(_))));
        let reply: proto::WatchSessionReply = decode_control(output.next().await.unwrap().unwrap()).unwrap();
        assert_eq!(reply.subscription_id, id);
        let Some(Reply::Event(event)) = reply.outcome else { panic!("expected an event") };
        assert_eq!(&event.database_id[..], &[byte; 16]);
        assert_eq!(event.resume_cursor, Bytes::from_static(b"next"));
        let Some(proto::subscription_event::Event::Changed(changed)) = event.event else { panic!("expected a changed cut") };
        assert_eq!(changed.through.unwrap().position, 12);
    }
    input.unbounded_send(frame(proto::WatchSessionRequest {
        subscription_id: 1, command: Some(Command::Unsubscribe(proto::Empty {})),
    }, Rows::empty())).unwrap();
    let reply: proto::WatchSessionReply = decode_control(output.next().await.unwrap().unwrap()).unwrap();
    assert_eq!(reply.subscription_id, 1);
    assert!(matches!(reply.outcome, Some(Reply::Unsubscribed(_))));

    let selection = pool_feed_selection(1);
    input.unbounded_send(frame(pool_feed_command(3, selection.clone()), Rows::empty())).unwrap();
    let reply: proto::WatchSessionReply = decode_control(output.next().await.unwrap().unwrap()).unwrap();
    assert_eq!(reply.subscription_id, 3);
    assert!(matches!(reply.outcome, Some(Reply::Subscribed(_))));
    assert!(poll!(output.next()).is_pending());

    let page = proto::PoolWatchPage { position: selection.position, ..Default::default() };
    page_sender.unbounded_send(Ok(page.clone())).unwrap();
    let reply: proto::WatchSessionReply = decode_control(output.next().await.unwrap().unwrap()).unwrap();
    assert_eq!(reply.subscription_id, 3);
    assert_eq!(reply.outcome, Some(Reply::PoolFeed(pool_watch_reply(Ok(page)))));

    let reason = proto::refusal::Reason::CursorExpired(proto::refusal::CursorExpired {
        keeper_feed_floor: Some(proto::KeeperFeedCursor {
            birth: 1, successors: Vec::new(),
            owner_id: Bytes::from_static(&[1; 16]), generation: Bytes::from_static(&[2; 16]),
            interval: selection.intervals.first().cloned(), shard: selection.intervals.first().cloned(), seq: 17, source_vector: None,
        }),
        ..Default::default()
    });
    page_sender.unbounded_send(Err(reason.clone())).unwrap();
    let reply: proto::WatchSessionReply = decode_control(output.next().await.unwrap().unwrap()).unwrap();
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
        pool: "p".into(), databases: Vec::new(),
        position: Some(proto::PoolWatchPosition {
            cell: "c".into(), pool: "p".into(), intervals: intervals.clone(),
            head_shards: vec![proto::HeadFeedCursor { shard: format!("~{}", "0".repeat(64)), sequence: 3, through: 3, replay_base: None }],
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
    let mut output = watch_session_exchange(
        schema("rtdb.cell.v1.watch_session"), requests, rtdb_budget::memory::MemoryBudget::new(1 << 20),
        move |_, _| futures::future::ready(Ok(WatchSubscription::PoolFeed(pages.take().unwrap().boxed()))),
    ).unwrap();
    check_schema(&output.next().await.unwrap().unwrap()).unwrap();
    let selection = pool_feed_selection(rtdb_log::feed_key::MAX_FEED_INTERVALS);
    input.unbounded_send(frame(pool_feed_command(1, selection), Rows::empty())).unwrap();
    let reply: proto::WatchSessionReply = decode_control(output.next().await.unwrap().unwrap()).unwrap();
    assert!(matches!(reply.outcome, Some(Reply::Subscribed(_))));
    assert!(poll!(output.next()).is_pending());
    input.unbounded_send(frame(proto::WatchSessionRequest {
        subscription_id: 1, command: Some(Command::Unsubscribe(proto::Empty {})),
    }, Rows::empty())).unwrap();
    let reply: proto::WatchSessionReply = decode_control(output.next().await.unwrap().unwrap()).unwrap();
    assert_eq!(reply.subscription_id, 1);
    assert!(matches!(reply.outcome, Some(Reply::Unsubscribed(_))));
    assert!(poll!(output.next()).is_pending());
    assert!(sender.is_closed());
}

#[tokio::test]
async fn watch_session_rejects_pool_feed_without_a_bounded_selection_and_position() {
    let no_position = proto::PoolWatchRequest { position: None, ..pool_feed_selection(1) };
    for selection in [no_position, pool_feed_selection(rtdb_log::feed_key::MAX_FEED_INTERVALS + 1)] {
        let mut output = watch_session_exchange(
            schema("rtdb.cell.v1.watch_session"),
            stream::iter([frame(pool_feed_command(1, selection), Rows::empty())]),
            rtdb_budget::memory::MemoryBudget::new(1 << 20),
            |_, _| async { panic!("invalid selection reached the backend") },
        ).unwrap();
        check_schema(&output.next().await.unwrap().unwrap()).unwrap();
        assert_eq!(output.next().await.unwrap().unwrap_err().code(), tonic::Code::InvalidArgument);
    }
}

fn changed_event(byte: u8, position: u64) -> proto::SubscriptionEvent {
    let database_id = Bytes::from(vec![byte; 16]);
    proto::SubscriptionEvent {
        database_id: database_id.clone(),
        resume_cursor: Bytes::from(position.to_be_bytes().to_vec()),
        event: Some(proto::subscription_event::Event::Changed(proto::SubscriptionChanged {
            through: Some(proto::Cut { database_id, position, time_micros: None }),
            sealed: None,
        })),
    }
}

#[tokio::test]
async fn watch_session_refuses_an_unfunded_subscription_without_closing() {
    use proto::{refusal::{OverloadDimension, Overloaded, Reason}, watch_session_reply::Outcome as Reply};

    let (input, requests) = futures::channel::mpsc::unbounded();
    let mut output = watch_session_exchange(
        schema("rtdb.cell.v1.watch_session"), requests, rtdb_budget::memory::MemoryBudget::new(4096),
        |_, _| async { panic!("the subscription had no memory reservation") },
    ).unwrap();
    check_schema(&output.next().await.unwrap().unwrap()).unwrap();
    input.unbounded_send(frame(subscribe_command(1, 21), Rows::empty())).unwrap();
    let reply: proto::WatchSessionReply = decode_control(output.next().await.unwrap().unwrap()).unwrap();
    assert_eq!(reply.subscription_id, 1);
    let expected = Reason::Overloaded(Overloaded { dimension: OverloadDimension::WatchSessionBytes as i32 });
    assert_eq!(watch_bytes_refusal(), expected);
    assert_eq!(reply.outcome, Some(Reply::Refusal(proto::Refusal::new(expected, RefusalEffect::NotApplied))));
    assert!(poll!(output.next()).is_pending());
}

#[tokio::test]
async fn a_full_watch_session_refuses_new_registrations_with_watch_session_bytes_while_existing_ones_deliver() {
    use proto::{refusal::{OverloadDimension, Overloaded, Reason}, watch_session_reply::Outcome as Reply};

    let first_frame = frame(subscribe_command(1, 21), Rows::empty()).unwrap();
    let registration_bytes = 4096 + 4 * first_frame.encoded_len();
    let memory = rtdb_budget::memory::MemoryBudget::new(4096 + registration_bytes);

    let (input, requests) = futures::channel::mpsc::unbounded();
    let (events_tx, events_rx) = futures::channel::mpsc::unbounded();
    let mut events_rx = Some(events_rx);
    let mut output = watch_session_exchange(
        schema("rtdb.cell.v1.watch_session"),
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
    ).unwrap();
    check_schema(&output.next().await.unwrap().unwrap()).unwrap();

    input.unbounded_send(Ok(first_frame)).unwrap();
    let reply: proto::WatchSessionReply = decode_control(output.next().await.unwrap().unwrap()).unwrap();
    assert_eq!(reply.subscription_id, 1);
    assert!(matches!(reply.outcome, Some(Reply::Subscribed(_))));

    events_tx.unbounded_send(Ok(changed_event(21, 12))).unwrap();
    let reply: proto::WatchSessionReply = decode_control(output.next().await.unwrap().unwrap()).unwrap();
    assert_eq!(reply.subscription_id, 1);
    assert_eq!(reply.outcome, Some(Reply::Event(changed_event(21, 12))));

    let expected = Reason::Overloaded(Overloaded {
        dimension: OverloadDimension::WatchSessionBytes as i32,
    });
    input.unbounded_send(frame(subscribe_command(2, 22), Rows::empty())).unwrap();
    let reply: proto::WatchSessionReply = decode_control(output.next().await.unwrap().unwrap()).unwrap();
    assert_eq!(reply.subscription_id, 2);
    assert_eq!(reply.outcome, Some(Reply::Refusal(proto::Refusal::new(expected.clone(), RefusalEffect::NotApplied))));

    input.unbounded_send(frame(pool_feed_command(3, pool_feed_selection(1)), Rows::empty())).unwrap();
    let reply: proto::WatchSessionReply = decode_control(output.next().await.unwrap().unwrap()).unwrap();
    assert_eq!(reply.subscription_id, 3);
    assert_eq!(reply.outcome, Some(Reply::Refusal(proto::Refusal::new(expected, RefusalEffect::NotApplied))));

    for position in [13, 14] {
        events_tx.unbounded_send(Ok(changed_event(21, position))).unwrap();
        let reply: proto::WatchSessionReply = decode_control(output.next().await.unwrap().unwrap()).unwrap();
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
    let scoped = Arc::clone(&session_memory);
    let mut output = watch_session_exchange(
        schema("rtdb.cell.v1.watch_session"),
        requests,
        session_memory,
        move |request, _| {
            let WatchRequest::Database(request) = request else { panic!("expected database subscription") };
            let events = receivers.pop_front().unwrap().boxed();
            futures::future::ready(Ok(WatchSubscription::Database { database_id: request.database_id, events }))
        },
    ).unwrap();
    check_schema(&output.next().await.unwrap().unwrap()).unwrap();

    for (id, byte) in [(1, 21), (2, 22)] {
        input.unbounded_send(frame(subscribe_command(id, byte), Rows::empty())).unwrap();
        let reply: proto::WatchSessionReply = decode_control(output.next().await.unwrap().unwrap()).unwrap();
        assert_eq!(reply.subscription_id, id);
        assert!(matches!(reply.outcome, Some(Reply::Subscribed(_))));
    }

    let exhausted = scoped.reserve(usize::MAX).unwrap_err();
    exhausted_tx.unbounded_send(Err(exhausted)).unwrap();
    let reply: proto::WatchSessionReply = decode_control(output.next().await.unwrap().unwrap()).unwrap();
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

    healthy_tx.unbounded_send(Ok(changed_event(21, 12))).unwrap();
    let reply: proto::WatchSessionReply = decode_control(output.next().await.unwrap().unwrap()).unwrap();
    assert_eq!(reply.subscription_id, 1);
    assert_eq!(reply.outcome, Some(Reply::Event(changed_event(21, 12))));
    assert!(!healthy_tx.is_closed());

    let share_bytes = rtdb_value::error::Anomaly::new(rtdb_value::error::AnomalyCategory::Busy, "rtdb/overloaded-share-bytes", "full");
    assert_eq!(
        watch_subscription_refusal(&share_bytes),
        Reason::Overloaded(Overloaded { dimension: OverloadDimension::ShareBytes as i32 })
    );
}

#[tokio::test]
async fn an_unrefused_watch_registration_persists_across_many_events_until_unsubscribed() {
    use proto::{watch_session_reply::Outcome as Reply, watch_session_request::Command};

    let (input, requests) = futures::channel::mpsc::unbounded();
    let (events_tx, events_rx) = futures::channel::mpsc::unbounded();
    let mut events_rx = Some(events_rx);
    let mut output = watch_session_exchange(
        schema("rtdb.cell.v1.watch_session"),
        requests,
        rtdb_budget::memory::MemoryBudget::new(1 << 20),
        move |request, _| {
            let WatchRequest::Database(request) = request else { panic!("expected database subscription") };
            futures::future::ready(Ok(WatchSubscription::Database {
                database_id: request.database_id,
                events: events_rx.take().unwrap().boxed(),
            }))
        },
    ).unwrap();
    check_schema(&output.next().await.unwrap().unwrap()).unwrap();

    input.unbounded_send(frame(subscribe_command(1, 21), Rows::empty())).unwrap();
    let reply: proto::WatchSessionReply = decode_control(output.next().await.unwrap().unwrap()).unwrap();
    assert_eq!(reply.subscription_id, 1);
    assert!(matches!(reply.outcome, Some(Reply::Subscribed(_))));

    for position in 12..76 {
        events_tx.unbounded_send(Ok(changed_event(21, position))).unwrap();
        let reply: proto::WatchSessionReply = decode_control(output.next().await.unwrap().unwrap()).unwrap();
        assert_eq!(reply.subscription_id, 1);
        assert_eq!(reply.outcome, Some(Reply::Event(changed_event(21, position))));
        assert!(!events_tx.is_closed());
    }
    assert!(poll!(output.next()).is_pending());

    events_tx.unbounded_send(Ok(changed_event(21, 76))).unwrap();
    let reply: proto::WatchSessionReply = decode_control(output.next().await.unwrap().unwrap()).unwrap();
    assert_eq!(reply.subscription_id, 1);
    assert_eq!(reply.outcome, Some(Reply::Event(changed_event(21, 76))));

    input.unbounded_send(frame(proto::WatchSessionRequest {
        subscription_id: 1,
        command: Some(Command::Unsubscribe(proto::Empty {})),
    }, Rows::empty())).unwrap();
    let reply: proto::WatchSessionReply = decode_control(output.next().await.unwrap().unwrap()).unwrap();
    assert_eq!(reply.subscription_id, 1);
    assert!(matches!(reply.outcome, Some(Reply::Unsubscribed(_))));
    assert!(poll!(output.next()).is_pending());
    assert!(events_tx.is_closed());
}

#[tokio::test]
async fn sealed_changes_uses_the_directory_exchange_and_enforces_exact_seals() {
    struct SealedBackend(std::sync::Mutex<Option<Outcome<ChangeResponse>>>);

    #[async_trait::async_trait]
    impl HeadsBackend for SealedBackend {
        async fn heads(&self, _: Vec<proto::HeadQuery>) -> Outcome<Vec<proto::HeadEvidence>> { unreachable!() }
        async fn serving_scope(&self, _: Bytes) -> Outcome<proto::ServingScope> { unreachable!() }
        async fn pool_watch(&self, _: proto::PoolWatchRequest) -> Outcome<proto::PoolWatchPage> { unreachable!() }
        async fn pool_head_replay(&self, _: proto::PoolHeadReplayRequest) -> Outcome<proto::PoolHeadReplayPage> { unreachable!() }
        async fn feed_position(&self, _: proto::FeedPositionRequest) -> Outcome<proto::PoolWatchPosition> { unreachable!() }
        async fn seals_after(&self, _: proto::SealsAfterRequest) -> Outcome<proto::SealsAfterPage> { unreachable!() }
        async fn sealed_changes(&self, _: proto::SealedChangesRequest) -> Outcome<ChangeResponse> {
            self.0.lock().unwrap().take().unwrap()
        }
    }

    let table = proto::Table { schema: "public".into(), name: "bytes".into() };
    let request = proto::SealedChangesRequest {
        database_id: database().to_wire(),
        after: 1,
        through: Some(3),
        ranges: Vec::new(),
        projection: proto::ChangeProjection::Full.into(),
        limit_groups: 2,
        table: Some(table.clone()),
    };
    let bad_bounds = proto::SealedChangesRequest { after: 4, ..request.clone() };
    assert!(validate::sealed_changes(&bad_bounds).is_err());
    let no_table = proto::SealedChangesRequest { table: None, ..request.clone() };
    assert!(validate::sealed_changes(&no_table).is_err());

    let segments = SealedSubmits::new(1);
    let (signer, genesis) = &segments.segments[0];
    let chain = logkeeper_contract::chain_base(genesis.id());
    let seal = |last: u64, kind: proto::SealKind| {
        let batch = crate::protocol::seal_evidence::tests::seal(signer, genesis, last - 1, last, chain, chain, last);
        crate::protocol::seal_evidence::seal_evidence(genesis, Some(&batch), kind)
    };
    let page = |sealed| proto::ChangePage {
        after: 1,
        through: Some(cut(3)),
        seen: 3,
        admitted_through: 3,
        groups: Vec::new(),
        sealed,
    };

    for invalid in [None, Some(seal(3, proto::SealKind::Covering)), Some(seal(4, proto::SealKind::Exact))] {
        let backend = SealedBackend(std::sync::Mutex::new(Some(Ok(ChangeResponse::Page(page(invalid), Rows::empty())))));
        let mut output = heads_exchange(
            backend,
            schema("rtdb.data.v1.sealed_changes"),
            stream::iter([frame(request.clone(), Rows::empty())]),
        ).unwrap();
        assert_eq!(output.next().await.unwrap().unwrap_err().code(), tonic::Code::Internal);
    }

    let backend = SealedBackend(std::sync::Mutex::new(Some(Ok(ChangeResponse::Page(
        page(Some(seal(3, proto::SealKind::Exact))),
        Rows::empty(),
    )))));
    let mut output = heads_exchange(
        backend,
        schema("rtdb.data.v1.sealed_changes"),
        stream::iter([frame(request.clone(), Rows::empty())]),
    ).unwrap();
    check_schema(&output.next().await.unwrap().unwrap()).unwrap();
    let (reply, rows) = decode_frame::<proto::SealedChangesReply>(output.next().await.unwrap().unwrap()).unwrap();
    assert!(rows.is_empty());
    assert_eq!(reply.database_id, request.database_id);
    let Some(proto::sealed_changes_reply::Outcome::Page(returned)) = reply.outcome else {
        panic!("expected sealed changes page");
    };
    assert_eq!(returned.through, Some(cut(3)));
    assert_eq!(returned.sealed.as_ref().unwrap().kind(), proto::SealKind::Exact);

    let zero_request = proto::SealedChangesRequest { after: 0, through: Some(0), ..request.clone() };
    let zero_page = proto::ChangePage {
        after: 0, through: Some(proto::Cut { database_id: database().to_wire(), position: 0, time_micros: None }),
        seen: 0, admitted_through: 0, groups: Vec::new(), sealed: None,
    };
    assert!(validate::sealed_change_page(&zero_page, &Rows::empty(), &zero_request).is_ok());
    let zero_with_seal = proto::ChangePage { sealed: Some(seal(1, proto::SealKind::Exact)), ..zero_page };
    assert!(validate::sealed_change_page(&zero_with_seal, &Rows::empty(), &zero_request).is_err());

    let expired = proto::refusal::Reason::BasisRetired(proto::refusal::BasisRetired {
        cause: proto::refusal::RetiredCause::HoldExpired.into(),
        floor: None,
        guard_index: None,
    });
    let backend = SealedBackend(std::sync::Mutex::new(Some(Err(expired.clone()))));
    let mut output = heads_exchange(
        backend,
        schema("rtdb.data.v1.sealed_changes"),
        stream::iter([frame(request, Rows::empty())]),
    ).unwrap();
    check_schema(&output.next().await.unwrap().unwrap()).unwrap();
    let reply: proto::SealedChangesReply = decode_control(output.next().await.unwrap().unwrap()).unwrap();
    assert_eq!(reply.outcome, Some(proto::sealed_changes_reply::Outcome::Refusal(proto::Refusal::new(expired, RefusalEffect::NotApplied))));
}

#[tokio::test]
async fn pending_row_dues_reports_restore_discontinuity_and_last_restore_marker() {
    struct PendingDueBackend(std::sync::Mutex<Option<Outcome<PendingRowDuesResponse>>>);

    #[async_trait::async_trait]
    impl HeadsBackend for PendingDueBackend {
        async fn heads(&self, _: Vec<proto::HeadQuery>) -> Outcome<Vec<proto::HeadEvidence>> { unreachable!() }
        async fn serving_scope(&self, _: Bytes) -> Outcome<proto::ServingScope> { unreachable!() }
        async fn pool_watch(&self, _: proto::PoolWatchRequest) -> Outcome<proto::PoolWatchPage> { unreachable!() }
        async fn pool_head_replay(&self, _: proto::PoolHeadReplayRequest) -> Outcome<proto::PoolHeadReplayPage> { unreachable!() }
        async fn feed_position(&self, _: proto::FeedPositionRequest) -> Outcome<proto::PoolWatchPosition> { unreachable!() }
        async fn seals_after(&self, _: proto::SealsAfterRequest) -> Outcome<proto::SealsAfterPage> { unreachable!() }
        async fn pending_row_dues(&self, _: proto::PendingRowDuesRequest) -> Outcome<PendingRowDuesResponse> {
            self.0.lock().unwrap().take().unwrap()
        }
    }

    let request = proto::PendingRowDuesRequest {
        database_id: database().to_wire(),
        range: None,
        continuation: Some(Bytes::from_static(b"opaque")),
        limit: 4,
    };
    let restored_backend = PendingDueBackend(std::sync::Mutex::new(Some(Ok(PendingRowDuesResponse::Restored {
        cap: 3,
        at: 7,
        cap_time_micros: Some(10_000),
    }))));
    let mut output = heads_exchange(
        restored_backend,
        schema("rtdb.data.v1.pending_row_dues"),
        stream::iter([frame(request.clone(), Rows::empty())]),
    ).unwrap();
    check_schema(&output.next().await.unwrap().unwrap()).unwrap();
    let reply: proto::PendingRowDuesReply = decode_control(output.next().await.unwrap().unwrap()).unwrap();
    assert_eq!(reply.database_id, request.database_id);
    assert_eq!(reply.outcome, Some(proto::pending_row_dues_reply::Outcome::Restored(proto::ChangesRestored {
        cap: Some(3),
        at: Some(7),
        cap_time_micros: Some(10_000),
    })));

    let marker = proto::ChangesRestored { cap: Some(3), at: Some(7), cap_time_micros: Some(10_000) };
    let page = proto::PendingRowDuesPage {
        through: Some(proto::Cut { database_id: request.database_id.clone(), position: 7, time_micros: Some(10_000) }),
        sealed: None,
        terminal: false,
        dues: Vec::new(),
        remainder: Some(proto::pending_row_dues_page::Remainder::Complete(proto::Empty {})),
        last_restore: Some(marker.clone()),
    };
    let page_backend = PendingDueBackend(std::sync::Mutex::new(Some(Ok(PendingRowDuesResponse::Page(page)))));
    let mut output = heads_exchange(
        page_backend,
        schema("rtdb.data.v1.pending_row_dues"),
        stream::iter([frame(proto::PendingRowDuesRequest { continuation: None, ..request }, Rows::empty())]),
    ).unwrap();
    check_schema(&output.next().await.unwrap().unwrap()).unwrap();
    let reply: proto::PendingRowDuesReply = decode_control(output.next().await.unwrap().unwrap()).unwrap();
    let Some(proto::pending_row_dues_reply::Outcome::Page(returned)) = reply.outcome else {
        panic!("expected pending row dues page");
    };
    assert_eq!(returned.last_restore, Some(marker));
}

fn changes_many_db(tag: u8) -> Bytes {
    Bytes::from(vec![tag; 16])
}

fn changes_many_table() -> proto::Table {
    proto::Table {
        schema: "public".into(),
        name: "items".into(),
    }
}

fn changes_many_entry(tag: u8, after: u64) -> proto::ChangesManyEntry {
    proto::ChangesManyEntry {
        database_id: changes_many_db(tag),
        table: Some(changes_many_table()),
        ranges: Vec::new(),
        after,
        projection: proto::ChangeProjection::Full.into(),
    }
}

fn changes_many_page_with_rows(tag: u8, after: u64, at: u64, pairs: &[(&[u8], &[u8])]) -> (proto::ChangePage, Rows) {
    let table = changes_many_table();
    let touches = pairs
        .iter()
        .enumerate()
        .map(|(row, _)| proto::Touch {
            target: Some(proto::touch::Target::Put(proto::Key {
                table: Some(table.clone()),
                row: row as u32,
            })),
        })
        .collect();
    let rows = Rows::from_rows(pairs.iter().map(|(key, value)| Row {
        key,
        value: Some(value),
        counter: None,
    }));
    let page = proto::ChangePage {
        after,
        through: Some(proto::Cut {
            database_id: changes_many_db(tag),
            position: at,
            time_micros: Some(at as i64 * 10),
        }),
        seen: at,
        groups: vec![proto::ChangeGroup {
            at,
            touches,
            matched_ranges: Vec::new(),
        }],
        admitted_through: at,
        sealed: None,
    };
    (page, rows)
}

fn wall_micros_after(delta: Duration) -> i64 {
    let target = std::time::SystemTime::now() + delta;
    let micros = target
        .duration_since(std::time::UNIX_EPOCH)
        .expect("system time after unix epoch")
        .as_micros();
    i64::try_from(micros).expect("microseconds fit i64")
}

#[tokio::test]
async fn changes_many_waits_over_many_idle_databases_and_returns_on_first_match() {
    use std::collections::BTreeMap;

    struct IdlePoolBackend {
        heads: BTreeMap<Bytes, tokio::sync::watch::Sender<u64>>,
        pages: Arc<Mutex<BTreeMap<Bytes, (proto::ChangePage, Rows)>>>,
    }

    #[async_trait::async_trait]
    impl ChangesManyBackend for IdlePoolBackend {
        fn monotonic(&self) -> &dyn rtdb_effects::Monotonic { &crate::protocol::TestClock }
    fn wall(&self) -> &dyn rtdb_effects::WallClock { &crate::protocol::TestClock }

        async fn poll_entry(&self, entry: &proto::ChangesManyEntry, _: u32, wait: Wait) -> Outcome<ChangePoll> {
            if let Some((page, rows)) = self.pages.lock().unwrap().get(&entry.database_id).cloned() {
                return Ok(Poll::Ready(ChangeResponse::Page(page, rows)));
            }
            let seen = *self.heads.get(&entry.database_id).unwrap().borrow();
            if wait == Wait::BeforeDeadline {
                Ok(Poll::Pending { observed: seen })
            } else {
                Ok(Poll::Ready(ChangeResponse::Page(
                    proto::ChangePage {
                        after: entry.after,
                        through: Some(proto::Cut {
                            database_id: entry.database_id.clone(),
                            position: seen,
                            time_micros: Some(50),
                        }),
                        seen,
                        groups: Vec::new(),
                        admitted_through: seen,
                        sealed: None,
                    },
                    Rows::empty(),
                )))
            }
        }

        async fn wait_entry(&self, entry: &proto::ChangesManyEntry, observed: u64) -> Outcome<()> {
            let mut rx = self.heads.get(&entry.database_id).unwrap().subscribe();
            while *rx.borrow_and_update() <= observed {
                if rx.changed().await.is_err() {
                    return Err(proto::refusal::Reason::Unavailable(proto::Empty {}));
                }
            }
            Ok(())
        }
    }

    let mut heads = BTreeMap::new();
    let mut entries = Vec::new();
    for tag in 1u8..=8 {
        let (tx, _) = tokio::sync::watch::channel(5u64);
        heads.insert(changes_many_db(tag), tx);
        entries.push(changes_many_entry(tag, 5));
    }
    let pages = Arc::new(Mutex::new(BTreeMap::new()));
    let wake_tx = heads.get(&changes_many_db(6)).unwrap().clone();
    let wake_pages = Arc::clone(&pages);

    let backend = IdlePoolBackend { heads, pages };
    let request = proto::ChangesManyRequest {
        entries,
        limit: 16,
        wait_until_micros: Some(wall_micros_after(Duration::from_secs(5))),
    };
    let mut output = changes_many_exchange(
        backend,
        schema("rtdb.data.v1.changes_many"),
        stream::iter([frame(request, Rows::empty())]),
    )
    .unwrap();

    let writer = tokio::spawn(async move {
        tokio::task::yield_now().await;
        wake_pages
            .lock()
            .unwrap()
            .insert(changes_many_db(6), changes_many_page_with_rows(6, 5, 6, &[(b"hit", b"val")]));
        let _ = wake_tx.send(6);
    });

    check_schema(&output.next().await.unwrap().unwrap()).unwrap();
    let (reply, rows) = decode_frame::<proto::ChangesManyReply>(output.next().await.unwrap().unwrap()).unwrap();
    assert!(output.next().await.is_none());
    writer.await.unwrap();

    assert_eq!(reply.entries.len(), 1);
    let entry = &reply.entries[0];
    assert_eq!(entry.entry_index, 5);
    assert_eq!(entry.database_id, changes_many_db(6));
    assert_eq!(entry.row_offset, 0);
    assert_eq!(entry.row_count, 1);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows.get(0), Some(Row { key: b"hit", value: Some(b"val"), counter: None }));
    let Some(proto::changes_many_entry_reply::Outcome::Page(page)) = &entry.outcome else {
        panic!("expected a matching change page");
    };
    assert_eq!(page.through.as_ref().unwrap().position, 6);
}

#[tokio::test]
async fn changes_many_refused_entry_does_not_block_other_entries() {
    use proto::{
        changes_many_entry_reply::Outcome as EntryOutcome,
        refusal::{self, Gone, GoneCause, NotResident, Reason, Redirect, Rescope},
    };

    struct MixedBackend;

    #[async_trait::async_trait]
    impl ChangesManyBackend for MixedBackend {
        fn monotonic(&self) -> &dyn rtdb_effects::Monotonic { &crate::protocol::TestClock }
    fn wall(&self) -> &dyn rtdb_effects::WallClock { &crate::protocol::TestClock }

        async fn poll_entry(&self, entry: &proto::ChangesManyEntry, _: u32, _: Wait) -> Outcome<ChangePoll> {
            match entry.database_id[0] {
                1 => Err(Reason::NotResident(NotResident {
                    hint: Some(Redirect {
                        node: Some("node-b".into()),
                        addr: Some("10.0.0.2:443".into()),
                    }),
                })),
                2 => {
                    let (page, rows) = changes_many_page_with_rows(2, 5, 6, &[(b"k2", b"v2")]);
                    Ok(Poll::Ready(ChangeResponse::Page(page, rows)))
                }
                3 => Err(Reason::CursorExpired(refusal::CursorExpired {
                    floor: Some(proto::Cut {
                        database_id: entry.database_id.clone(),
                        position: 10,
                        time_micros: Some(100),
                    }),
                    restores: None,
                    keeper_feed_floor: None,
                })),
                4 => Err(Reason::Gone(Gone {
                    cause: GoneCause::Moved.into(),
                    rescope: Some(Rescope {
                        pool: Some("pool-east".into()),
                        database_id: None,
                        surviving_prefix: None,
                    }),
                    current_scope: None,
                })),
                5 => Ok(Poll::Ready(ChangeResponse::Restored {
                    cap: 2,
                    at: 7,
                    cap_time_micros: Some(42),
                })),
                6 => {
                    let (page, rows) = changes_many_page_with_rows(6, 5, 6, &[(b"k6a", b"v6a"), (b"k6b", b"v6b")]);
                    Ok(Poll::Ready(ChangeResponse::Page(page, rows)))
                }
                7 => Ok(Poll::Pending { observed: 5 }),
                _ => unreachable!(),
            }
        }

        async fn wait_entry(&self, _: &proto::ChangesManyEntry, _: u64) -> Outcome<()> {
            unreachable!("ready and refused entries return immediately without waiting")
        }
    }

    let request = proto::ChangesManyRequest {
        entries: vec![
            changes_many_entry(1, 5),
            changes_many_entry(2, 5),
            changes_many_entry(3, 5),
            changes_many_entry(4, 5),
            changes_many_entry(5, 4),
            changes_many_entry(6, 5),
            changes_many_entry(7, 5),
        ],
        limit: 16,
        wait_until_micros: Some(wall_micros_after(Duration::from_secs(5))),
    };
    let mut output = changes_many_exchange(
        MixedBackend,
        schema("rtdb.data.v1.changes_many"),
        stream::iter([frame(request, Rows::empty())]),
    )
    .unwrap();

    check_schema(&output.next().await.unwrap().unwrap()).unwrap();
    let (reply, rows) = decode_frame::<proto::ChangesManyReply>(output.next().await.unwrap().unwrap()).unwrap();
    assert!(output.next().await.is_none());

    // Idle entry 6 (tag 7) is omitted; all 6 refused/non-empty entries appear in order.
    assert_eq!(reply.entries.iter().map(|entry| entry.entry_index).collect::<Vec<_>>(), vec![0, 1, 2, 3, 4, 5]);
    assert_eq!(rows.len(), 3);
    assert_eq!(rows.get(0), Some(Row { key: b"k2", value: Some(b"v2"), counter: None }));
    assert_eq!(rows.get(1), Some(Row { key: b"k6a", value: Some(b"v6a"), counter: None }));
    assert_eq!(rows.get(2), Some(Row { key: b"k6b", value: Some(b"v6b"), counter: None }));

    assert!(matches!(
        &reply.entries[0].outcome,
        Some(EntryOutcome::Refusal(proto::Refusal {
            reason: Some(Reason::NotResident(NotResident {
                hint: Some(Redirect { node: Some(node), .. }),
            })),
            ..
        })) if node == "node-b"
    ));
    assert_eq!((reply.entries[1].row_offset, reply.entries[1].row_count), (0, 1));
    assert!(matches!(
        &reply.entries[2].outcome,
        Some(EntryOutcome::Refusal(proto::Refusal { reason: Some(Reason::CursorExpired(_)), .. }))
    ));
    assert!(matches!(
        &reply.entries[3].outcome,
        Some(EntryOutcome::Refusal(proto::Refusal { reason: Some(Reason::Gone(gone)), .. }))
            if gone.cause() == GoneCause::Moved
    ));
    assert!(matches!(
        &reply.entries[4].outcome,
        Some(EntryOutcome::Refusal(proto::Refusal { reason: Some(Reason::Undone(undone)), .. }))
            if undone.cap.as_ref().unwrap().position == 2
                && undone.restored_marker.as_ref().unwrap().position == 7
    ));
    assert_eq!((reply.entries[5].row_offset, reply.entries[5].row_count), (1, 2));
    let Some(EntryOutcome::Page(page_5)) = &reply.entries[5].outcome else {
        panic!("expected page for entry 5");
    };
    let shifted_rows: Vec<u32> = page_5.groups[0]
        .touches
        .iter()
        .map(|touch| match touch.target.as_ref().unwrap() {
            proto::touch::Target::Put(key) => key.row,
            _ => panic!("expected Put touch"),
        })
        .collect();
    assert_eq!(shifted_rows, vec![1, 2]);
}

#[tokio::test]
async fn changes_many_refuses_1025th_entry_at_decode() {
    struct CountingBackend(Arc<AtomicU64>);

    #[async_trait::async_trait]
    impl ChangesManyBackend for CountingBackend {
        fn monotonic(&self) -> &dyn rtdb_effects::Monotonic { &crate::protocol::TestClock }
    fn wall(&self) -> &dyn rtdb_effects::WallClock { &crate::protocol::TestClock }

        async fn poll_entry(&self, _: &proto::ChangesManyEntry, _: u32, _: Wait) -> Outcome<ChangePoll> {
            self.0.fetch_add(1, Ordering::Relaxed);
            unreachable!("1025th entry must fail at decode before polling")
        }

        async fn wait_entry(&self, _: &proto::ChangesManyEntry, _: u64) -> Outcome<()> {
            unreachable!()
        }
    }

    let polls = Arc::new(AtomicU64::new(0));
    let request = proto::ChangesManyRequest {
        entries: (0..1025).map(|index| changes_many_entry((index % 250 + 1) as u8, 0)).collect(),
        limit: 16,
        wait_until_micros: None,
    };
    let mut output = changes_many_exchange(
        CountingBackend(Arc::clone(&polls)),
        schema("rtdb.data.v1.changes_many"),
        stream::iter([frame(request, Rows::empty())]),
    )
    .unwrap();

    let status = output.next().await.unwrap().unwrap_err();
    assert_eq!(status.code(), tonic::Code::InvalidArgument);
    let refusal = crate::protocol::decode_status_refusal(&status).expect("typed LimitExceeded refusal");
    assert_eq!(
        refusal.reason,
        Some(proto::refusal::Reason::LimitExceeded(proto::refusal::LimitExceeded {
            kind: proto::refusal::LimitKind::BatchSize.into(),
            limit: Some(1024),
        }))
    );
    assert_eq!(polls.load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn changes_many_masked_rows_never_wake_the_wait() {
    use std::collections::BTreeMap;
    use rtdb_session::feeds::{AdapterChange, AdapterTouch};
    use rtdb_value::timestamp::Timestamp;

    struct MaskedBackend {
        head: tokio::sync::watch::Sender<u64>,
        touches: Arc<Mutex<Vec<AdapterTouch>>>,
        polls: Arc<AtomicU64>,
    }

    #[async_trait::async_trait]
    impl ChangesManyBackend for MaskedBackend {
        fn monotonic(&self) -> &dyn rtdb_effects::Monotonic { &crate::protocol::TestClock }
    fn wall(&self) -> &dyn rtdb_effects::WallClock { &crate::protocol::TestClock }

        async fn poll_entry(&self, entry: &proto::ChangesManyEntry, limit: u32, wait: Wait) -> Outcome<ChangePoll> {
            self.polls.fetch_add(1, Ordering::Relaxed);
            let seen = *self.head.borrow();
            let touches = self.touches.lock().unwrap().clone();
            let times: BTreeMap<u64, Timestamp> = (0..=seen).map(|pos| (pos, Timestamp(pos as i64 * 10))).collect();
            let request = proto::ChangesRequest {
                database_id: entry.database_id.clone(),
                after: entry.after,
                through: None,
                ranges: entry.ranges.clone(),
                projection: proto::ChangeProjection::Full.into(),
                wait_millis: 0,
                limit_groups: limit,
                table: entry.table.clone(),
                require_seal_evidence: false,
                seal_evidence: proto::SealKind::Covering.into(),
            };
            let db = DatabaseId(entry.database_id.as_ref().try_into().unwrap());
            let table = entry.table.as_ref().unwrap();
            match crate::adapter::project_adapter_changes(db, table, &request, seen, seen, &touches, &times, wait)? {
                Poll::Ready((page, rows)) => Ok(Poll::Ready(ChangeResponse::Page(page, rows))),
                Poll::Pending { observed } => Ok(Poll::Pending { observed }),
            }
        }

        async fn wait_entry(&self, _: &proto::ChangesManyEntry, observed: u64) -> Outcome<()> {
            let mut rx = self.head.subscribe();
            while *rx.borrow_and_update() <= observed {
                if rx.changed().await.is_err() {
                    return Err(proto::refusal::Reason::Unavailable(proto::Empty {}));
                }
            }
            Ok(())
        }
    }

    let (head, _) = tokio::sync::watch::channel(5u64);
    let touches = Arc::new(Mutex::new(Vec::<AdapterTouch>::new()));
    let polls = Arc::new(AtomicU64::new(0));
    let backend = MaskedBackend {
        head: head.clone(),
        touches: Arc::clone(&touches),
        polls: Arc::clone(&polls),
    };
    let request = proto::ChangesManyRequest {
        entries: vec![changes_many_entry(9, 5)],
        limit: 16,
        wait_until_micros: Some(wall_micros_after(Duration::from_secs(5))),
    };
    let mut output = changes_many_exchange(
        backend,
        schema("rtdb.data.v1.changes_many"),
        stream::iter([frame(request, Rows::empty())]),
    )
    .unwrap();

    let mut next_frame = Box::pin(output.next());
    // Initial poll sees head = 5 and parks in the wait.
    assert!(poll!(&mut next_frame).is_pending());
    assert_eq!(polls.load(Ordering::Relaxed), 1);

    // Commit 6: invisible row (masked by scope). Head advances, poll re-runs, wait must stay asleep.
    touches.lock().unwrap().push(AdapterTouch {
        at: 6,
        key: b"secret".to_vec(),
        change: AdapterChange::Put(b"hidden".to_vec()),
        visible: false,
        withheld: false,
        latest_erasure: None,
    });
    head.send(6).unwrap();
    for _ in 0..4 {
        assert!(poll!(&mut next_frame).is_pending());
        tokio::task::yield_now().await;
    }
    assert!(polls.load(Ordering::Relaxed) >= 2);

    // Commit 7: erase masks the prior touch at position 6 (`erasure = 7 > at = 6`). Wait must still stay asleep.
    touches.lock().unwrap().push(AdapterTouch {
        at: 6,
        key: b"erased".to_vec(),
        change: AdapterChange::Put(b"gone".to_vec()),
        visible: true,
        withheld: false,
        latest_erasure: Some(7),
    });
    head.send(7).unwrap();
    for _ in 0..4 {
        assert!(poll!(&mut next_frame).is_pending());
        tokio::task::yield_now().await;
    }
    assert!(polls.load(Ordering::Relaxed) >= 3);

    // Commit 8: visible unmasked row wakes the wait and returns immediately.
    touches.lock().unwrap().push(AdapterTouch {
        at: 8,
        key: b"visible".to_vec(),
        change: AdapterChange::Put(b"ok".to_vec()),
        visible: true,
        withheld: false,
        latest_erasure: None,
    });
    head.send(8).unwrap();

    let schema_frame = next_frame.await.unwrap().unwrap();
    check_schema(&schema_frame).unwrap();
    let (reply, rows) = decode_frame::<proto::ChangesManyReply>(output.next().await.unwrap().unwrap()).unwrap();
    assert!(output.next().await.is_none());
    assert_eq!(reply.entries.len(), 1);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows.get(0), Some(Row { key: b"visible", value: Some(b"ok"), counter: None }));
    let Some(proto::changes_many_entry_reply::Outcome::Page(page)) = &reply.entries[0].outcome else {
        panic!("expected visible change page");
    };
    assert_eq!(page.through.as_ref().unwrap().position, 8);
}
