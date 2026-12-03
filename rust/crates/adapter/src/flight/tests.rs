use std::sync::{
    Mutex,
    atomic::{AtomicBool, AtomicU64, Ordering},
};

use futures::{poll, stream};
use tokio::sync::Semaphore;

use super::*;

const INCARNATION: [u8; 32] = [17; 32];

fn schema(verb: &'static str) -> FlightData {
    let mut frame: FlightData = SchemaAsIpc::new(&SCHEMA, &IpcWriteOptions::default()).into();
    frame.flight_descriptor = Some(FlightDescriptor::new_cmd(verb));
    frame
}

#[test]
fn adapter_command_frame_rejects_invalid_submit_schema() {
    let mut first = schema("rtdb.adapter.v1.submit");
    assert_eq!(Verb::from_frame(&first).unwrap(), Verb::Submit);

    first.app_metadata = Bytes::from_static(b"unexpected");
    assert_eq!(
        Verb::from_frame(&first).unwrap_err().code(),
        tonic::Code::InvalidArgument
    );

    let wrong = Schema::empty();
    let mut first: FlightData = SchemaAsIpc::new(&wrong, &IpcWriteOptions::default()).into();
    first.flight_descriptor = Some(FlightDescriptor::new_cmd("rtdb.adapter.v1.submit"));
    assert_eq!(
        Verb::from_frame(&first).unwrap_err().code(),
        tonic::Code::InvalidArgument
    );

    first.data_header = Bytes::new();
    assert_eq!(
        Verb::from_frame(&first).unwrap_err().code(),
        tonic::Code::InvalidArgument
    );
}

#[test]
fn adapter_command_frame_rejects_an_unknown_descriptor() {
    let first = schema("rtdb.adapter.v1.unknown");
    assert_eq!(
        Verb::from_frame(&first).unwrap_err().code(),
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

fn submit(time: i64) -> proto::SubmitRequest {
    proto::SubmitRequest {
        incarnation: Bytes::from_static(&INCARNATION),
        retry_key: Bytes::from_static(b"0123456789abcdef"),
        requested_micros: Some(time),
        ..Default::default()
    }
}

fn cut(position: u64) -> proto::Cut {
    proto::Cut {
        incarnation: Bytes::from_static(&INCARNATION),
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
    restored: Option<(Incarnation, u64, u64)>,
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
            .map(|request| request.requested_micros.unwrap())
            .collect()
    }
}

#[async_trait::async_trait]
impl SubmitBackend for TestBackend {
    fn bind_writer(&self) -> Outcome<WriterBinding> {
        Ok(WriterBinding {
            incarnation: Incarnation(INCARNATION),
            epoch: Epoch(self.writer_epoch.load(Ordering::Acquire)),
        })
    }

    async fn submit(
        &self,
        writer: WriterBinding,
        request: proto::SubmitRequest,
        _: Rows,
    ) -> Outcome<SubmitResult> {
        let epoch = self.writer_epoch.load(Ordering::Acquire);
        if writer.epoch != Epoch(epoch) {
            return Err(proto::refusal::Reason::Fenced(proto::refusal::Fenced {
                epoch: Some(epoch),
            }));
        }
        let time = request.requested_micros.unwrap();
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
            requested_micros: None,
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
                    Ok((
                        proto::ReadPage {
                            cut: Some(cut(position)),
                            pages: vec![proto::RangePage {
                                rows: 1,
                                resume: None,
                            }],
                            complete,
                            ..Default::default()
                        },
                        Rows(rows.0.slice(index, 1)),
                    ))
                })
                .collect()
        } else {
            vec![Ok((
                proto::ReadPage {
                    cut: Some(cut(1)),
                    pages: vec![],
                    complete: true,
                    ..Default::default()
                },
                Rows::empty(),
            ))]
        };
        Ok(stream::iter(chunks).boxed())
    }

    async fn changes(
        &self,
        request: &proto::ChangesRequest,
        wait: ChangeWait,
    ) -> Outcome<ChangePoll> {
        if let Some((incarnation, cap, at)) = self.restored {
            return Ok(Poll::Ready(ChangeResponse::Restored {
                incarnation,
                cap,
                at,
            }));
        }
        let Some(ready) = &self.change_ready else {
            return Err(proto::refusal::Reason::CursorExpired(
                proto::refusal::CursorExpired { floor: 42 },
            ));
        };
        if !ready.load(Ordering::Acquire) {
            assert_eq!(wait, ChangeWait::BeforeDeadline);
            return Ok(Poll::Pending { observed: 4 });
        }
        Ok(Poll::Ready(ChangeResponse::Page(
            proto::ChangePage {
                after: request.after,
                through: Some(cut(7)),
                seen: 7,
                admitted_through: 7,
                groups: vec![],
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

    async fn hold(&self, request: FeedHoldRequest) -> Outcome<proto::Cut> {
        use rtdb_types::{Timestamp, kernel::Pos};

        assert_eq!(
            request,
            FeedHoldRequest {
                incarnation: Incarnation(INCARNATION),
                client_id: 3,
                after: Pos(1),
                until: Timestamp(99),
            }
        );
        Ok(self.recorded_hold.clone())
    }

    async fn handoff(&self, request: proto::HandoffRequest) -> Outcome<(Epoch, proto::Handoff)> {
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
        Ok((Epoch(current), self.handed_off.clone()))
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
        backend.clone(),
        schema("rtdb.adapter.v1.submit"),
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
        if value.cut == Some(cut(52)) && value.requested_micros == Some(52)));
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

#[tokio::test]
async fn adapter_submit_entry_has_one_binding_and_orders_pipelined_frames() {
    use proto::submit_reply::Outcome;

    let backend = TestBackend::new();
    let admissions = Arc::new(AtomicU64::new(0));
    let submit_only = || SubmitOnly {
        backend: backend.clone(),
        admissions: admissions.clone(),
    };
    let mut invalid_schema = schema("rtdb.adapter.v1.submit");
    invalid_schema.app_metadata = Bytes::from_static(b"unexpected schema metadata");
    for (first, code) in [
        (schema("rtdb.adapter.v1.read"), tonic::Code::Unimplemented),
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
        schema("rtdb.adapter.v1.submit"),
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
        Reason::JournalRegressed(proto::refusal::JournalRegressed { head: Some(cut(7)) }),
        Reason::HistoryTruncated(cut(7)),
        Reason::Gone(proto::Empty {}),
        Reason::NotHolder(proto::Empty {}),
    ];

    for reason in refusals {
        let mut backend = TestBackend::new();
        backend.first_refusal = Some(reason.clone());
        backend.release_first.add_permits(1);
        let mut output = exchange(
            backend.clone(),
            schema("rtdb.adapter.v1.submit"),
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
            Some(proto::submit_reply::Outcome::Refusal(refusal(reason)))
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
            backend.clone(),
            schema("rtdb.adapter.v1.submit"),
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
        incarnation: Bytes::from_static(&INCARNATION),
        from_epoch: Some(7),
    };
    let mut output = exchange(
        backend.clone(),
        schema("rtdb.adapter.v1.handoff"),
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
            Some(proto::submit_reply::Outcome::Refusal(refusal(
                proto::refusal::Reason::Fenced(proto::refusal::Fenced { epoch: Some(8) })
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
async fn adapter_writer_binding_rejects_a_submit_for_another_incarnation() {
    let backend = TestBackend::new();
    let mut request = submit(52);
    request.incarnation = Bytes::from_static(&[19; 32]);
    let mut output = exchange(
        backend.clone(),
        schema("rtdb.adapter.v1.submit"),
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
        Some(proto::submit_reply::Outcome::Refusal(refusal(
            proto::refusal::Reason::IncarnationMismatch(proto::Empty {})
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
        backend.clone(),
        schema("rtdb.adapter.v1.submit"),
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
    let read: proto::ReadReply = one("rtdb.adapter.v1.read", proto::ReadRequest::default()).await;
    assert!(
        matches!(read.outcome, Some(proto::read_reply::Outcome::Page(page)) if page.cut == Some(cut(1)))
    );
    let changes: proto::ChangesReply = one(
        "rtdb.adapter.v1.changes",
        proto::ChangesRequest {
            incarnation: Bytes::from_static(&INCARNATION),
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
        Some(proto::changes_reply::Outcome::Refusal(refusal(
            proto::refusal::Reason::CursorExpired(proto::refusal::CursorExpired { floor: 42 }),
        )))
    );
    let hold: proto::HoldReply = one(
        "rtdb.adapter.v1.hold",
        proto::HoldRequest {
            incarnation: Bytes::from_static(&INCARNATION),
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
    let handoff: proto::HandoffReply = one(
        "rtdb.adapter.v1.handoff",
        proto::HandoffRequest {
            incarnation: Bytes::from_static(&INCARNATION),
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
            incarnation: Bytes::from_static(&INCARNATION),
            from_epoch,
        };
        let mut output = exchange(
            backend.clone(),
            schema("rtdb.adapter.v1.handoff"),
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
            incarnation: Bytes::from_static(&INCARNATION),
            from_epoch: None,
        };
        let mut output = exchange(
            backend,
            schema("rtdb.adapter.v1.handoff"),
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
        incarnation: Bytes::from_static(&INCARNATION),
        from_epoch: None,
    };
    let mut output = exchange(
        backend,
        schema("rtdb.adapter.v1.handoff"),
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
        incarnation: Bytes::from_static(&INCARNATION),
        from_epoch: None,
    };
    let mut output = exchange(
        backend,
        schema("rtdb.adapter.v1.handoff"),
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
        incarnation: Bytes::from_static(&INCARNATION),
        hold_id: 3,
        after: 1,
        until_micros: Some(99),
    };
    let mut output = exchange(
        backend,
        schema("rtdb.adapter.v1.hold"),
        stream::iter([frame(request, Rows::empty())]),
    )
    .unwrap();
    let error = output.next().await.unwrap().unwrap_err();
    assert_eq!(error.code(), tonic::Code::Internal);
    assert_eq!(error.message(), "adapter hold did not follow its cursor");
}

#[tokio::test]
async fn adapter_control_replies_reject_handoffs_for_another_incarnation_or_epoch() {
    let request = proto::HandoffRequest {
        incarnation: Bytes::from_static(&INCARNATION),
        from_epoch: Some(7),
    };
    let mut backend = TestBackend::new();
    backend.handed_off.cut.as_mut().unwrap().incarnation = Bytes::from_static(&[19; 32]);
    let mut output = exchange(
        backend,
        schema("rtdb.adapter.v1.handoff"),
        stream::iter([frame(request.clone(), Rows::empty())]),
    )
    .unwrap();
    let error = output.next().await.unwrap().unwrap_err();
    assert_eq!(error.code(), tonic::Code::Internal);
    assert_eq!(error.message(), "adapter outcome has the wrong incarnation");

    let mut backend = TestBackend::new();
    backend.handed_off.epoch = 7;
    let mut output = exchange(
        backend,
        schema("rtdb.adapter.v1.handoff"),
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
        backend.clone(),
        schema("rtdb.adapter.v1.submit"),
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
    let page = proto::ReadPage {
        cut: Some(cut(1)),
        pages: vec![proto::RangePage {
            rows: 2,
            resume: None,
        }],
        complete: true,
        ..Default::default()
    };
    assert!(validate::read_page(&page, &opaque_rows(), 1, false).is_ok());
    assert!(validate::read_page(&page, &opaque_rows(), 1, true).is_err());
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
        backend,
        schema("rtdb.adapter.v1.read"),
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
    let reason = proto::refusal::Reason::JournalRegressed(proto::refusal::JournalRegressed {
        head: Some(cut(7)),
    });
    let request = proto::ReadRequest {
        incarnation: Some(Bytes::from_static(&INCARNATION)),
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
        reader,
        schema("rtdb.adapter.v1.read"),
        stream::iter([frame(request, Rows::empty())]),
    )
    .unwrap();
    check_schema(&output.next().await.unwrap().unwrap()).unwrap();
    let reply: proto::ReadReply = decode_control(output.next().await.unwrap().unwrap()).unwrap();
    assert_eq!(
        reply.outcome,
        Some(proto::read_reply::Outcome::Refusal(refusal(reason)))
    );
    assert!(output.next().await.is_none());
}

#[tokio::test]
async fn adapter_contract_ranked_read_streams_multiple_chunks_at_one_cut() {
    let mut output = exchange(
        TestBackend::new(),
        schema("rtdb.adapter.v1.read"),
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
        backend,
        schema("rtdb.adapter.v1.read"),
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
        backend,
        schema("rtdb.adapter.v1.submit"),
        stream::iter([frame(submit(52), Rows::empty())]),
    )
    .unwrap();
    check_schema(&output.next().await.unwrap().unwrap()).unwrap();
    let reply: proto::SubmitReply = decode_control(output.next().await.unwrap().unwrap()).unwrap();
    assert_eq!(
        reply.outcome,
        Some(proto::submit_reply::Outcome::Refusal(proto::Refusal {
            reason: Some(reason),
            recorded_cut: Some(cut(7)),
        }))
    );
    assert!(output.next().await.is_none());
}

#[test]
fn adapter_contract_applied_receipt_requires_exact_time_and_frame_digest() {
    let mut applied = proto::Applied {
        cut: Some(cut(1)),
        took_alternative: false,
        batch_digest: Bytes::from_static(&[9; 32]),
    };
    assert!(validate::applied(&applied, &INCARNATION, Some(51)).is_ok());
    assert!(validate::applied(&applied, &INCARNATION, Some(52)).is_err());
    applied.batch_digest = Bytes::new();
    assert!(validate::applied(&applied, &INCARNATION, Some(51)).is_err());
}

#[tokio::test]
async fn adapter_feed_reply_advances_coverage_in_one_exchange() {
    let mut backend = TestBackend::new();
    backend.change_ready = Some(Arc::new(AtomicBool::new(false)));
    let request = proto::ChangesRequest {
        incarnation: Bytes::from_static(&INCARNATION),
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
        backend,
        schema("rtdb.adapter.v1.changes"),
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

#[tokio::test]
async fn adapter_restore_reply_names_cap_and_marker_without_rows() {
    use proto::changes_reply::Outcome;

    for (cap, after, at) in [(0, 0, 1), (3, 5, 10)] {
        let mut backend = TestBackend::new();
        backend.restored = Some((Incarnation(INCARNATION), cap, at));
        let request = proto::ChangesRequest {
            incarnation: Bytes::from_static(&INCARNATION),
            after,
            through: Some(at),
            projection: proto::ChangeProjection::Full.into(),
            table: Some(proto::Table {
                schema: "public".into(),
                name: "items".into(),
            }),
            ..Default::default()
        };
        let mut output = exchange(
            backend,
            schema("rtdb.adapter.v1.changes"),
            stream::iter([frame(request, Rows::empty())]),
        )
        .unwrap();
        check_schema(&output.next().await.unwrap().unwrap()).unwrap();

        let (reply, rows) =
            decode_frame::<proto::ChangesReply>(output.next().await.unwrap().unwrap()).unwrap();
        assert!(rows.is_empty());
        assert_eq!(
            reply.outcome,
            Some(Outcome::Restored(proto::Restored {
                cap: Some(cap),
                at: Some(at),
            }))
        );
        assert!(output.next().await.is_none());
    }
}

#[tokio::test]
async fn adapter_restore_reply_rejects_an_unrelated_incarnation_or_interval() {
    let request = proto::ChangesRequest {
        incarnation: Bytes::from_static(&INCARNATION),
        after: 5,
        through: Some(10),
        projection: proto::ChangeProjection::Full.into(),
        table: Some(proto::Table {
            schema: "public".into(),
            name: "items".into(),
        }),
        ..Default::default()
    };
    for restored in [
        (Incarnation([18; 32]), 3, 10),
        (Incarnation(INCARNATION), 6, 10),
        (Incarnation(INCARNATION), 3, 5),
        (Incarnation(INCARNATION), 3, 11),
    ] {
        let mut backend = TestBackend::new();
        backend.restored = Some(restored);
        let mut output = exchange(
            backend,
            schema("rtdb.adapter.v1.changes"),
            stream::iter([frame(request.clone(), Rows::empty())]),
        )
        .unwrap();

        let error = output.next().await.unwrap().unwrap_err();
        assert_eq!(error.code(), tonic::Code::Internal);
        assert_eq!(error.message(), "invalid adapter changes restore position");
        assert!(output.next().await.is_none());
    }
}

#[test]
fn adapter_feed_reply_rejects_mismatched_change_coverage() {
    let request = proto::ChangesRequest {
        incarnation: Bytes::from_static(&INCARNATION),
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
    };
    let rows = Rows::empty();
    assert!(validate::change_page(&page, &rows, &request).is_ok());

    page.after = 5;
    assert!(validate::change_page(&page, &rows, &request).is_err());
    page.after = 4;
    page.through.as_mut().unwrap().incarnation = Bytes::from_static(&[2; 32]);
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
        validate::submit(&request, &rows).is_ok()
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
        backend.clone(),
        schema("rtdb.adapter.v1.submit"),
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
    let error = validate::submit(&request, &Rows::empty()).unwrap_err();
    assert_eq!(error.code(), tonic::Code::InvalidArgument);
}

fn held_evidence(byte: u8) -> proto::ReadCutEvidence {
    proto::ReadCutEvidence {
        anchor: Some(proto::read_cut_evidence::Anchor::Record(
            proto::read_cut_evidence::Record {
                frame_digest: Bytes::from(vec![byte; 32]),
            },
        )),
    }
}

#[test]
fn adapter_held_read_checks_the_surviving_journal_identity() {
    use proto::refusal::{JournalRegressed, Reason};

    let reason = |head| Reason::JournalRegressed(JournalRegressed { head });
    let head = cut(4);
    assert!(validate::read_refusal(&reason(Some(head.clone())), Some(&INCARNATION)).is_ok());
    assert!(validate::read_refusal(&reason(Some(head)), Some(&[9; 32])).is_err());
    assert!(validate::read_refusal(&reason(None), Some(&INCARNATION)).is_err());
}

#[test]
fn adapter_held_read_checks_evidence_and_original_row_positions() {
    let cut = cut(8);
    let anchor = held_evidence(7);
    let origins = [
        proto::RowOrigin {
            incarnation: None,
            position: 4,
        },
        proto::RowOrigin {
            incarnation: Some(Bytes::from_static(&[9; 32])),
            position: 10,
        },
    ];
    assert!(validate::read_provenance(&cut, Some(&anchor), &origins, 2, true, true).is_ok());
    assert!(validate::read_provenance(&cut, None, &origins, 2, true, true).is_err());
    assert!(validate::read_provenance(&cut, Some(&anchor), &origins, 3, true, true).is_err());
    let future = [proto::RowOrigin {
        incarnation: None,
        position: 9,
    }];
    assert!(validate::read_provenance(&cut, Some(&anchor), &future, 1, true, true).is_err());
}

#[tokio::test]
async fn adapter_held_read_cannot_change_frame_identity_between_chunks() {
    let request = proto::ReadRequest {
        incarnation: Some(Bytes::from_static(&INCARNATION)),
        at: Some(8),
        stream_all: true,
        require_cut_evidence: true,
        ..Default::default()
    };
    let reader = |request: proto::ReadRequest| async move {
        assert!(request.require_cut_evidence);
        let chunks = [(false, held_evidence(7)), (true, held_evidence(8))]
            .into_iter()
            .map(|(complete, evidence)| {
                Ok((
                    proto::ReadPage {
                        cut: Some(cut(8)),
                        complete,
                        evidence: Some(evidence),
                        ..Default::default()
                    },
                    Rows::empty(),
                ))
            });
        Ok(stream::iter(chunks).boxed() as ReadStream)
    };
    let mut output = read_exchange(
        reader,
        schema("rtdb.adapter.v1.read"),
        stream::iter([frame(request, Rows::empty())]),
    )
    .unwrap();
    check_schema(&output.next().await.unwrap().unwrap()).unwrap();
    let reply: proto::ReadReply = decode_control(output.next().await.unwrap().unwrap()).unwrap();
    assert!(matches!(
        reply.outcome,
        Some(proto::read_reply::Outcome::Page(page))
            if page.evidence == Some(held_evidence(7)) && !page.complete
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
async fn adapter_held_read_loss_after_a_page_names_that_journal() {
    use proto::refusal::{JournalRegressed, Reason};

    for (incarnation, matching) in [(INCARNATION, true), ([9; 32], false)] {
        let request = proto::ReadRequest {
            stream_all: true,
            ..Default::default()
        };
        let reader = move |_: proto::ReadRequest| async move {
            let chunks = [
                Ok((
                    proto::ReadPage {
                        cut: Some(cut(8)),
                        ..Default::default()
                    },
                    Rows::empty(),
                )),
                Err(Reason::JournalRegressed(JournalRegressed {
                    head: Some(proto::Cut {
                        incarnation: Bytes::copy_from_slice(&incarnation),
                        ..cut(4)
                    }),
                })),
            ];
            Ok(stream::iter(chunks).boxed() as ReadStream)
        };
        let mut output = read_exchange(
            reader,
            schema("rtdb.adapter.v1.read"),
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
                    reason: Some(Reason::JournalRegressed(JournalRegressed { head: Some(head) })),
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
