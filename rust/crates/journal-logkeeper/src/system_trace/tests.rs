use std::str;

use kernel_contract::next::{Identity, MemoryJournal};
use serde_json::json;

use super::*;

#[tokio::test]
async fn overlapping_calls_keep_both_edges_and_lossless_record_bytes() {
    let trace = Trace::new(73);
    let memory = MemoryJournal::default();
    let identity = Identity::from_static("urn:logkeeper:client:trace");
    let writer = memory.handle(identity.clone());
    let reader = memory.reader(identity);
    let writer = trace.session(&writer, 1, Tenure::Writer, true);
    let reader = trace.session(&reader, 2, Tenure::Writer, false);
    let genesis = Genesis::new(Bytes::from_static(b"trace-stream"));
    let stream = genesis.stream_id();
    assert!(stream.0 > u128::from(u64::MAX));
    declare_application(&trace, stream);

    assert_eq!(writer.create(genesis).await.result, Ok(stream));
    assert_eq!(
        writer
            .seal(stream, Epoch(1), Guard::None, None)
            .await
            .result,
        Ok(Lsn(0))
    );

    let record = Bytes::from_static(&[0, 127, 255]);
    let (page, append) = tokio::join!(biased;
        reader.read(stream, Lsn(1), 1, Duration::from_secs(2)),
        writer.append(stream, Epoch(1), Lsn(1), vec![record.clone()], None),
    );
    assert_eq!(append.result, Ok(Lsn(1)));
    assert_eq!(page.result.unwrap().records, vec![(Lsn(1), record)]);
    trace
        .rtdb(
            7,
            Some(9),
            &json!({"kind": "fixture"}),
            &json!([]),
            &[page.reply, append.reply],
        )
        .unwrap();

    let mut buffer = Vec::new();
    trace.write(&mut buffer).unwrap();
    let rows = str::from_utf8(&buffer).unwrap().lines().collect::<Vec<_>>();
    assert_eq!(
        json_row(rows[0]),
        json!({"kind":"start", "version":1, "seed":73})
    );
    assert!(rows[1].contains(&format!("\"stream\":{}", stream.0)));
    assert_eq!(json_row(rows[1])["database"], 9);
    assert!(json_row(rows[1]).get("n").is_none());
    assert!(json_row(rows[2]).get("identity").is_none());
    assert_eq!(
        json_row(rows[1])["members"][0],
        json!({"keeper": 0, "zone": "a"})
    );
    assert!(rows[2].contains(&format!(
        "\"op\":{{\"kind\":\"create\",\"stream\":{}}}",
        stream.0
    )));
    assert_eq!(
        json_row(rows[6])["op"],
        json!({"kind":"read", "from":1, "max":1})
    );
    assert_eq!(json_row(rows[7])["op"]["kind"], "append");
    assert_eq!(
        json_row(rows[8]),
        json!({"seq":8, "kind":"reply", "call":7, "result":{"kind":"position", "lsn":1}})
    );
    assert_eq!(json_row(rows[9])["call"], 6);
    assert_eq!(
        json_row(rows[9])["result"]["records"],
        json!([[1, [0, 127, 255]]])
    );
    assert_eq!(json_row(rows[10])["cause"], json!([9, 8]));
    assert_eq!(json_row(rows[11]), json!({"seq":11, "kind":"finish"}));
}

#[tokio::test]
async fn whole_cell_rows_bind_genesis_and_copies_to_their_append_reply() {
    use kernel_history::{JournalId, KeeperId, kernel};

    let trace = WholeCellTrace::new(88);
    let memory = MemoryJournal::default();
    let writer = memory.handle(Identity::from_static("urn:logkeeper:client:whole-cell"));
    let writer = trace.session(&writer, "process-0", 17, Tenure::Writer, true);
    let genesis = kernel::Genesis {
        journal: JournalId(1),
        creator: [4; 32],
        nonce: 3,
        roster_at: Lsn(0),
        params: kernel::Params {
            n: 5,
            quiet_ms: 20_000,
            quota_bytes: 4096,
            max_record_bytes: 64,
            max_batch_bytes: 256,
        },
        members: (0..5)
            .map(|slot| {
                (
                    kernel::Member {
                        keeper: KeeperId(slot as u128 + 1),
                        key: [slot; 32],
                    },
                    format!("zone-{slot}"),
                )
            })
            .collect(),
    };
    let genesis = Genesis::new(genesis.bytes().unwrap().into());
    let stream = genesis.stream_id();
    let member = |keeper| StreamMember {
        keeper,
        zone: format!("zone-{keeper}"),
    };
    assert!(
        trace
            .declare_keeper_stream(&genesis, StreamRole::Application, Some(9), vec![member(0)])
            .is_err()
    );
    trace
        .declare_keeper_stream(
            &genesis,
            StreamRole::Application,
            Some(9),
            (0..5).map(member).collect(),
        )
        .unwrap();
    writer.create(genesis).await.result.unwrap();
    writer
        .seal(stream, Epoch(1), Guard::None, None)
        .await
        .result
        .unwrap();
    let append = writer
        .append(
            stream,
            Epoch(1),
            Lsn(1),
            vec![Bytes::from_static(b"x"), Bytes::from_static(b"y")],
            None,
        )
        .await;
    assert_eq!(append.result, Ok(Lsn(2)));
    let copies = || {
        vec![
            DurableRecordCopies {
                position: 1,
                members: vec![member(0), member(2), member(4)],
            },
            DurableRecordCopies {
                position: 2,
                members: vec![],
            },
        ]
    };
    assert!(trace.keeper_copies(stream, append.reply, vec![]).is_err());
    let copy_row = trace.keeper_copies(stream, append.reply, copies()).unwrap();
    assert!(trace.keeper_copies(stream, append.reply, copies()).is_err());
    assert!(trace.observe(&json!({"kind":"phase", "seq":1})).is_err());
    assert!(trace.observe(&json!({"kind":"reply"})).is_err());
    trace
        .observe(&json!({
            "kind": "clock",
            "identity": "process-0",
            "clock": "wall",
            "virtual_micros": 20,
            "value_micros": -37,
            "cause": [RowSequence::from(append.reply), copy_row],
        }))
        .unwrap();
    tokio::select! {
        biased;
        _ = writer.read(stream, Lsn(3), 1, Duration::from_secs(2)) => panic!("read past the head completed before cancellation"),
        () = std::future::ready(()) => {}
    }
    let pending = trace.pending_invocations(17);
    assert_eq!(pending.len(), 1);
    trace
        .no_reply(pending[0].call, NoReplyReason::Cancelled)
        .unwrap();

    let contender = memory.handle(Identity::from_static("urn:logkeeper:client:whole-cell"));
    let contender = trace.session(&contender, "process-1", 19, Tenure::Writer, true);
    let quiet_ms = 12_000;
    assert_eq!(
        contender
            .seal(stream, Epoch(2), Guard::Quiet { ms: quiet_ms }, None)
            .await
            .result,
        Err(kernel_contract::next::JournalError::Active { quiet_ms })
    );

    let mut buffer = Vec::new();
    trace.write(&mut buffer).unwrap();
    let jsonl = str::from_utf8(&buffer).unwrap();
    assert!(stream.0 > u128::from(u64::MAX));
    for index in [1, 2, 6, 8] {
        assert_eq!(stream_number(jsonl.lines().nth(index).unwrap()), stream.0);
    }
    let rows = jsonl.lines().map(json_row).collect::<Vec<_>>();
    assert_eq!(rows[0], json!({"kind":"start", "version":2, "seed":88}));
    assert_eq!(rows[1]["n"], 5);
    assert_eq!(rows[1]["backend"], json!({"kind":"keepers"}));
    assert_eq!(rows[1]["segment"], json!({"base":0, "prev":null}));
    assert_eq!(rows[1]["authorization"], "legacy_identity");
    assert_eq!(rows[1].get("writer"), Some(&Json::Null));
    assert_eq!(rows[1].get("reader"), Some(&Json::Null));
    assert_eq!(
        rows[1]["limits"],
        json!({"max_record":64, "max_batch_bytes":256, "quota":4096})
    );
    assert_eq!(rows[6]["identity"], "process-0");
    assert_eq!(rows[6].get("principal"), Some(&Json::Null));
    assert_eq!(rows[8]["kind"], "copies");
    assert_eq!(rows[8]["reply"], 7);
    assert_eq!(
        rows[8]["records"][0]["members"].as_array().unwrap().len(),
        3
    );
    assert_eq!(rows[8]["records"][1], json!({"position":2, "members":[]}));
    assert_eq!(rows[9]["kind"], "clock");
    assert_eq!(rows[9]["seq"], 9);
    assert_eq!(rows[9]["value_micros"], -37);
    assert_eq!(rows[9]["cause"], json!([7, 8]));
    assert_eq!(rows[10]["op"], json!({"kind":"read", "from":3, "max":1}));
    assert_eq!(
        rows[11],
        json!({
            "kind":"reply", "seq":11, "call":10, "result":{"kind":"no_reply", "reason":"cancelled"}
        })
    );
    assert_eq!(
        rows[13],
        json!({"kind":"reply", "seq":13, "call":12, "result":{"kind":"active", "quiet_ms":12_000}})
    );
    assert_eq!(rows[14], json!({"seq":14, "kind":"finish"}));
}

fn stream_number(row: &str) -> u128 {
    #[derive(serde::Deserialize)]
    struct StreamRow {
        stream: u128,
    }
    serde_json::from_str::<StreamRow>(row).unwrap().stream
}

fn json_row(row: &str) -> serde_json::Value {
    serde_json::from_str(row).unwrap()
}

#[tokio::test]
async fn whole_cell_legacy_heads_and_caller_loss_keep_their_native_shapes() {
    use journal_contract::{self as legacy, Journal as _};
    use journal_history::{JournalId, KeeperId, Member};

    let trace = WholeCellTrace::new(89);
    let writer_identity = legacy::Identity::from_static("urn:logkeeper:client:legacy-trace");
    let ensemble = [1_u8, 2, 3].map(|id| Member {
        keeper: KeeperId(u128::from(id)),
        key: [id; 32],
        attestation: None,
    });
    let genesis = journal_history::genesis(
        JournalId(1),
        &writer_identity,
        0,
        journal_history::LinkIndex(0),
        &ensemble,
    );
    let stream = genesis.stream_id();
    let limits = legacy::reference::Limits::default();
    trace
        .declare_legacy_keeper_stream(
            &genesis,
            StreamRole::Application,
            Some(9),
            StreamLimits {
                max_record_bytes: limits.max_record_bytes,
                max_append_bytes: limits.max_append_bytes,
                quota_bytes: limits.stream_quota_bytes,
            },
            ensemble
                .iter()
                .enumerate()
                .map(|(index, member)| {
                    (
                        member.keeper,
                        StreamMember {
                            keeper: index as u64,
                            zone: format!("zone-{index}"),
                        },
                    )
                })
                .collect(),
        )
        .unwrap();

    let memory = legacy::reference::MemoryJournal::new(limits);
    let writer = memory.handle(writer_identity);
    let start = |proposal, op| trace.legacy_call(stream, "process-0", proposal, op, None);
    start(3, LegacyOperation::Create { stream })
        .returned(
            writer
                .create(genesis)
                .await
                .map(|stream| LegacyValue::Stream { stream }),
        )
        .unwrap();
    let epoch = legacy::Epoch(1);
    start(3, LegacyOperation::Seal { epoch })
        .returned(
            writer
                .seal(stream, epoch)
                .await
                .map(|lsn| LegacyValue::Position { lsn }),
        )
        .unwrap();
    let at = legacy::Lsn(1);
    let records = vec![Bytes::from_static(&[0, 255])];
    let reply = start(
        3,
        LegacyOperation::Append {
            epoch,
            at,
            records: records.clone(),
        },
    )
    .returned(
        writer
            .append(stream, epoch, at, records)
            .await
            .map(|lsn| LegacyValue::Position { lsn }),
    )
    .unwrap();
    assert!(trace.legacy_keeper_copies(stream, reply, vec![]).is_err());
    trace
        .legacy_keeper_copies(
            stream,
            reply,
            vec![DurableRecordCopies {
                position: 1,
                members: vec![],
            }],
        )
        .unwrap();
    start(3, LegacyOperation::Head)
        .returned(
            writer
                .head(stream)
                .await
                .map(|lsn| LegacyValue::Position { lsn }),
        )
        .unwrap();
    let lost = start(
        4,
        LegacyOperation::Read {
            from: legacy::Lsn(1),
            max: 1,
        },
    );
    let pending = trace.pending_invocations(4);
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].stream, stream.0);
    trace
        .no_reply(lost.sequence(), NoReplyReason::ProcessLost)
        .unwrap();
    assert!(trace.pending_invocations(4).is_empty());
    assert!(
        trace
            .no_reply(lost.sequence(), NoReplyReason::ProcessLost)
            .is_err()
    );
    assert!(
        lost.returned(Err(legacy::JournalError::Unavailable))
            .is_err()
    );

    let mut buffer = Vec::new();
    trace.write(&mut buffer).unwrap();
    let jsonl = str::from_utf8(&buffer).unwrap();
    let rows = jsonl.lines().map(json_row).collect::<Vec<_>>();
    assert_eq!(rows[1]["contract"], "legacy");
    assert_eq!(rows[1]["n"], 3);
    assert!(stream.0 > u128::from(u64::MAX));
    assert_eq!(stream_number(jsonl.lines().nth(1).unwrap()), stream.0);
    assert_eq!(
        rows[1]["limits"],
        json!({
            "max_record": limits.max_record_bytes,
            "max_batch_bytes": limits.max_append_bytes,
            "quota": limits.stream_quota_bytes,
        })
    );
    assert_eq!(
        rows[9]["session"],
        json!({"proposal":3, "tenure":"writer", "authorized":null})
    );
    assert_eq!(
        rows[6]["op"],
        json!({"kind":"append", "epoch":1, "at":1, "records":[[0, 255]]})
    );
    assert_eq!(rows[8]["reply"], 7);
    assert_eq!(rows[9]["op"], json!({"kind":"head", "mode":"linearizable"}));
    assert_eq!(rows[10]["result"], json!({"kind":"position", "lsn":1}));
    assert_eq!(
        rows[12],
        json!({
            "kind":"reply", "seq":12, "call":11, "result":{"kind":"no_reply", "reason":"process_lost"}
        })
    );
    assert_eq!(rows[13], json!({"kind":"finish", "seq":13}));
}

#[test]
fn whole_cell_legacy_pending_call_prevents_writing_a_seed() {
    let trace = WholeCellTrace::new(89);
    let stream = journal_contract::StreamId(42);
    trace.legacy_call(stream, "process-0", 3, LegacyOperation::Head, None);

    let mut buffer = Vec::new();
    assert!(trace.write(&mut buffer).is_err());
    assert!(buffer.is_empty());
}

#[tokio::test]
async fn refused_calls_emit_the_actual_reply() {
    let trace = Trace::new(0);
    let memory = MemoryJournal::default();
    let writer = memory.handle(Identity::from_static("urn:logkeeper:client:trace"));
    let writer = trace.session(&writer, 1, Tenure::Writer, true);
    let genesis = Genesis::new(Bytes::from_static(b"trace-refusal"));
    let stream = genesis.stream_id();
    let epoch = Epoch(1);
    declare_application(&trace, stream);
    writer.create(genesis).await.result.unwrap();
    let claim = trace
        .rtdb(
            7,
            Some(9),
            &json!({"kind":"claim"}),
            &json!([{"kind":"claim", "epoch":1}]),
            &[],
        )
        .unwrap();
    writer
        .seal(stream, epoch, Guard::None, Some(claim.request(0)))
        .await
        .result
        .unwrap();
    assert_eq!(
        writer.end(stream, epoch, Lsn(1)).await.result,
        Err(kernel_contract::next::JournalError::Conflict { head: Lsn(0) })
    );

    let mut buffer = Vec::new();
    trace.write(&mut buffer).unwrap();
    let rows = str::from_utf8(&buffer).unwrap().lines().collect::<Vec<_>>();
    assert_eq!(json_row(rows[5])["request"], json!([4, 0]));
    assert_eq!(
        json_row(rows[8]),
        json!({"seq":8, "kind":"reply", "call":7, "result":{"kind":"conflict", "head":0}})
    );
}

#[tokio::test]
async fn cancelled_call_prevents_a_finished_trace() {
    let trace = Trace::new(0);
    let memory = MemoryJournal::default();
    let writer = memory.handle(Identity::from_static("urn:logkeeper:client:trace"));
    let writer = trace.session(&writer, 1, Tenure::Writer, true);
    let genesis = Genesis::new(Bytes::from_static(b"trace-cancel"));
    let stream = genesis.stream_id();
    declare_application(&trace, stream);
    writer.create(genesis).await.result.unwrap();
    tokio::select! {
        biased;
        _ = writer.read(stream, Lsn(1), 1, Duration::from_secs(2)) => panic!("empty stream completed a waiting read"),
        () = std::future::ready(()) => {}
    }

    let mut buffer = Vec::new();
    assert_eq!(
        trace.write(&mut buffer).unwrap_err().to_string(),
        "a journal call has no reply"
    );
    assert!(buffer.is_empty());
}

fn declare_application(trace: &Trace, stream: StreamId) {
    let members = [(0, "a"), (1, "b"), (2, "c")]
        .into_iter()
        .map(|(keeper, zone)| StreamMember {
            keeper,
            zone: zone.into(),
        })
        .collect();
    trace.declare_stream(
        stream,
        StreamRole::Application,
        Some(9),
        Limits::default(),
        members,
    );
}
