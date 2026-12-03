use std::str;

use bytes::Bytes;
use serde_json::json;

use super::*;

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
    #[derive(serde::Deserialize)]
    struct StreamRow {
        stream: u128,
    }
    let declaration: StreamRow = serde_json::from_str(jsonl.lines().nth(1).unwrap()).unwrap();
    assert_eq!(declaration.stream, stream.0);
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
