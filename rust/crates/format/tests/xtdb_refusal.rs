//! Behavioural spec: dev/doc/db.allium (XtdbRefusesRtdbExtensionRecords).
use std::collections::{BTreeMap, BTreeSet};

use prost::{Message, bytes::Bytes};
use rtdb_format::envelope::{
    ReplicaBody, ReplicaEnvelope, ReplicaFrame, SourceBody, SourceMessage, replica_uses_extension, source_uses_extension,
};
use rtdb_format::generated::xtdb::log::proto as pb;
use rtdb_format::{PROTOBUF_LOG_HEADER, RTDB_EXTENSION_LOG_HEADER, XTDB_REFUSAL_PREFIX};
use rtdb_types::{BlockIndex, StorageEpoch, StorageVersion, Term, TermSequence};

const LOG_PROTO: &str = include_str!("../proto/xtdb/log/proto/log.proto");
const REPLICA_PROTO: &str = include_str!("../proto/xtdb/log/proto/replica-log.proto");

/// The field numbers of each message the fork shares with XTDB, as upstream (0b9fa440f2) declares them,
/// less the block-catalog records RTDB retired: TriesAdded, BlockUploaded and BlockBoundary.
const UPSTREAM: &[(&str, &str, &[u32])] = &[
    (LOG_PROTO, "SourceLogMessage", &[1, 3, 4, 6]),
    (LOG_PROTO, "Tx", &[1, 2, 3, 4, 5, 6]),
    (LOG_PROTO, "FlushBlock", &[2]),
    (LOG_PROTO, "TemporalMetadata", &[1, 2, 3, 4, 5, 6]),
    (LOG_PROTO, "TrieMetadata", &[1, 2]),
    (LOG_PROTO, "AttachDatabase", &[1, 2]),
    (LOG_PROTO, "DetachDatabase", &[1]),
    (REPLICA_PROTO, "ReplicaLogMessage", &[1, 5, 6, 7, 8, 9]),
    (REPLICA_PROTO, "TriesDeleted", &[1, 2]),
    (REPLICA_PROTO, "ResolvedTx", &[1, 2, 3, 4, 5, 6, 7, 8, 9]),
    (REPLICA_PROTO, "NoOp", &[1]),
    (REPLICA_PROTO, "OversizedMessage", &[1, 2, 3, 4]),
];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Fork {
    /// Setting the field frames the record or file for XTDB to refuse.
    Framed,
    /// XTDB loses nothing by ignoring the field, so a record or file carrying only it stays readable by XTDB.
    Annotation(&'static str),
}

/// Every field the fork adds to a message it shares with XTDB.
const FORK_FIELDS: &[(&str, u32, Fork)] = &[
    ("SourceLogMessage", 1000, Fork::Framed),
    ("SourceLogMessage", 1001, Fork::Framed),
    ("SourceLogMessage", 1002, Fork::Framed),
    ("Tx", 1000, Fork::Framed),
    ("Tx", 1001, Fork::Framed),
    ("Tx", 1002, Fork::Framed),
    ("Tx", 1003, Fork::Framed),
    ("Tx", 1004, Fork::Framed),
    ("ReplicaLogMessage", 1000, Fork::Framed),
    ("ReplicaLogMessage", 1001, Fork::Framed),
    ("ReplicaLogMessage", 1002, Fork::Framed),
    ("ResolvedTx", 1000, Fork::Framed),
    ("ResolvedTx", 1001, Fork::Framed),
    ("ResolvedTx", 1002, Fork::Framed),
    ("ResolvedTx", 1003, Fork::Framed),
    ("ResolvedTx", 1004, Fork::Framed),
    ("NoOp", 1000, Fork::Framed),
    ("NoOp", 1001, Fork::Framed),
    ("OversizedMessage", 1000, Fork::Annotation("the digest of the payload, which XTDB fetches by its key")),
    ("OversizedMessage", 1001, Fork::Framed),
];


/// The field numbers a `.proto` file declares for `message`, oneof members included.
fn declared_fields(proto: &str, message: &str) -> BTreeSet<u32> {
    let opening = format!("message {message} {{");
    let start = proto.find(&opening).unwrap_or_else(|| panic!("{message} is not declared")) + opening.len();
    let mut depth = 1;
    let end = start + proto[start..].char_indices().find(|&(_, c)| {
        match c { '{' => depth += 1, '}' => depth -= 1, _ => {} }
        depth == 0
    }).unwrap().0;
    proto[start..end].lines().map(str::trim)
        .filter(|line| !line.starts_with("//") && !line.starts_with("reserved") && !line.starts_with("option") && line.ends_with(';'))
        .filter_map(|line| line.split('[').next()?.split_once('=').map(|(_, number)| number.trim().trim_end_matches(';').trim().parse::<u32>().unwrap()))
        .collect()
}

#[test]
fn every_field_the_fork_adds_to_a_shared_message_is_framed_or_a_named_annotation() {
    let mut classified = BTreeMap::<&str, BTreeSet<u32>>::new();
    for (message, field, _) in FORK_FIELDS { assert!(classified.entry(*message).or_default().insert(*field)); }
    for (proto, message, upstream) in UPSTREAM {
        let declared = declared_fields(proto, message);
        let upstream = upstream.iter().copied().collect::<BTreeSet<_>>();
        assert!(declared.is_superset(&upstream), "{message} lost an upstream field");
        let added = declared.difference(&upstream).copied().collect::<BTreeSet<_>>();
        assert_eq!(added, classified.remove(message).unwrap_or_default(), "{message}: classify each added field in FORK_FIELDS");
    }
    assert!(classified.is_empty(), "classified fields of unshared messages: {classified:?}");
}

/// The first field number RTDB may give a field it adds to a message XTDB declares.
const FORK_FIELD_FLOOR: u32 = 1000;

#[test]
fn every_field_the_fork_adds_to_a_shared_message_is_numbered_above_upstreams_range() {
    // The leader clock lease (NoOp 4) is outside the rule only until its deletion lands.
    let low = FORK_FIELDS.iter().filter(|(message, field, _)| *field < FORK_FIELD_FLOOR)
        .map(|(message, field, _)| (*message, *field)).collect::<Vec<_>>();
    assert!(low.is_empty(), "number these from {FORK_FIELD_FLOOR}, so a field upstream adds next cannot collide: {low:?}");
}

fn framed_fields() -> BTreeSet<(&'static str, u32)> {
    FORK_FIELDS.iter().filter(|(_, _, fork)| *fork == Fork::Framed).map(|(message, field, _)| (*message, *field)).collect()
}

fn annotation_fields() -> BTreeSet<(&'static str, u32)> {
    FORK_FIELDS.iter().filter(|(_, _, fork)| matches!(fork, Fork::Annotation(_))).map(|(message, field, _)| (*message, *field)).collect()
}

fn resolved(edit: impl FnOnce(&mut pb::ResolvedTx)) -> ReplicaBody {
    let mut tx = pb::ResolvedTx { tx_id: Some(1), system_time_micros: Some(0), committed: Some(true), src_msg_id: Some(1), ..Default::default() };
    edit(&mut tx);
    ReplicaBody::ResolvedTx(tx)
}

fn oversized(edit: impl FnOnce(&mut pb::OversizedMessage)) -> ReplicaBody {
    let mut message = pb::OversizedMessage {
        storage_version: Some(6), storage_epoch: Some(0), block_index: Some(1), payload_id: Some("payload".into()), ..Default::default()
    };
    edit(&mut message);
    ReplicaBody::OversizedMessage(message)
}

fn artefacts_added() -> pb::ArtefactsAdded {
    pb::ArtefactsAdded { storage_version: Some(6), storage_epoch: Some(0), table_name: Some("public/docs".into()), ..Default::default() }
}

fn envelope(message: ReplicaBody) -> ReplicaEnvelope {
    ReplicaEnvelope { term: Term(3), term_sequence: Some(TermSequence(5)), message }
}

/// Replica records that use an RTDB-only feature, each with the fork field it exercises, if any.
fn extension_replica_bodies() -> Vec<(Option<(&'static str, u32)>, ReplicaBody)> {
    vec![
        (Some(("ReplicaLogMessage", 1000)), ReplicaBody::ArtefactsAdded(artefacts_added())),
        (Some(("ReplicaLogMessage", 1001)), ReplicaBody::ArtefactsRemoved(pb::ArtefactsRemoved::default())),
        (Some(("ReplicaLogMessage", 1002)), ReplicaBody::TablesRetired(pb::TablesRetired { table_names: vec!["rtdb_owned_v1/docs".into()], as_of_micros: Some(7) })),
        (Some(("ResolvedTx", 1000)), resolved(|tx| tx.placed_attempt = Some(vec![1; 96].into()))),
        (Some(("ResolvedTx", 1002)), resolved(|tx| tx.search_delta = Some(vec![1].into()))),
        (Some(("ResolvedTx", 1003)), resolved(|tx| tx.placed_slot_terminal = Some(vec![1].into()))),
        (Some(("ResolvedTx", 1004)), resolved(|tx| tx.placed_direct_admission = Some(vec![1].into()))),
        (None, resolved(|tx| tx.table_data = [("xt/idempotency_receipts".to_owned(), vec![1].into())].into_iter().collect())),
        (Some(("NoOp", 1000)), ReplicaBody::NoOp(pb::NoOp { placed_slot_reservation: Some(vec![1].into()), ..Default::default() })),
        (Some(("NoOp", 1001)), ReplicaBody::NoOp(pb::NoOp { src_msg_id: Some(4), serving_record: Some(vec![1].into()), ..Default::default() })),
        (None, ReplicaBody::TriesDeleted(pb::TriesDeleted { table_name: Some("public/docs".into()), trie_keys: vec!["l01-rc-b00-e01".into()] })),
        (None, ReplicaBody::TriesDeleted(pb::TriesDeleted { table_name: Some("public/docs".into()), trie_keys: vec!["l00-rc-b02".into()] })),
        (None, ReplicaBody::TriesDeleted(pb::TriesDeleted { table_name: Some("rtdb_owned_v1/docs".into()), trie_keys: vec!["l01-rc-b00".into()] })),
        // A key XTDB cannot parse is refused rather than passed through.
        (None, ReplicaBody::TriesDeleted(pb::TriesDeleted { table_name: Some("public/docs".into()), trie_keys: vec!["l01-rc-b00-x".into()] })),
        (Some(("OversizedMessage", 1001)), oversized(|message| {
            message.storage_version = Some(-1);
            message.publication = Some(pb::ReplicaPayloadPublication { storage_version: Some(6), ..Default::default() });
        })),
    ]
}

/// Source records that use an RTDB-only feature, each with the fork field it exercises, if any.
fn extension_source_bodies() -> Vec<(Option<(&'static str, u32)>, SourceBody)> {
    let tx = || pb::Tx { tx_ops: Some(vec![1].into()), default_tz: Some("UTC".into()), ..Default::default() };
    vec![
        (Some(("SourceLogMessage", 1000)), SourceBody::ArtefactsAdded(artefacts_added())),
        (Some(("SourceLogMessage", 1001)), SourceBody::ArtefactsRemoved(pb::ArtefactsRemoved::default())),
        (Some(("SourceLogMessage", 1002)), SourceBody::ServingTransact(vec![9; 16].into())),
        (Some(("Tx", 1000)), SourceBody::Tx(pb::Tx { idempotency_guard: Some(pb::IdempotencyGuard { submitted_at_micros: Some(1), after_bootstrap: Some(false) }), ..tx() })),
        (Some(("Tx", 1001)), SourceBody::Tx(pb::Tx { replay_submission: Some(pb::ReplaySubmission::default()), ..tx() })),
        (Some(("Tx", 1002)), SourceBody::Tx(pb::Tx { placed_attempt_seed: Some(vec![0; 8].into()), ..tx() })),
        (Some(("Tx", 1003)), SourceBody::Tx(pb::Tx { bounded_retry: Some(pb::BoundedRetry { nonce: Some(vec![b'0'; 32]), not_after_micros: Some(2) }), ..tx() })),
        (Some(("Tx", 1004)), SourceBody::Tx(pb::Tx { direct_placed_commit: Some(true), ..tx() })),
    ]
}

#[test]
fn every_framed_fork_field_has_an_extension_sample() {
    let covered = extension_replica_bodies().into_iter().map(|(field, _)| field)
        .chain(extension_source_bodies().into_iter().map(|(field, _)| field))
        .chain([Some(("ResolvedTx", 1001))])
        .flatten().collect::<BTreeSet<_>>();
    assert_eq!(covered, framed_fields());
}

#[test]
fn a_resolved_transaction_with_an_acceptance_stage_is_framed() {
    // RTDB's decoder checks the stage against the rest of the record, so this sample stays out of the round trip.
    assert!(replica_uses_extension(&resolved(|tx| tx.acceptance_stage = Some(pb::AcceptanceStage::default()))));
}

#[test]
fn records_with_only_annotations_keep_xtdb_framing_byte_for_byte() {
    let replica = [
        (None, resolved(|_| ())),
        (None, ReplicaBody::TriesDeleted(pb::TriesDeleted { table_name: Some("public/docs".into()), trie_keys: vec!["l01-rc-b00".into()] })),
        (Some(("OversizedMessage", 1000)), oversized(|message| message.payload_sha256 = Some(vec![5; 32].into()))),
        (None, ReplicaBody::NoOp(pb::NoOp { src_msg_id: Some(4), ..Default::default() })),
    ];
    let mut covered = BTreeSet::new();
    for (field, message) in replica {
        covered.extend(field);
        assert!(!replica_uses_extension(&message), "{message:?}");
        let stamped = envelope(message);
        let mut expected = vec![PROTOBUF_LOG_HEADER];
        pb::ReplicaLogMessage { term_id: Some(3), term_seq: Some(5), message: Some(stamped.message.clone()) }.encode(&mut expected).unwrap();
        assert_eq!(stamped.encode(), expected);
        assert_eq!(stamped.encoded_len(), expected.len());
    }

    for body in [
        SourceBody::Tx(pb::Tx { tx_ops: Some(vec![1, 2].into()), default_tz: Some("UTC".into()), ..Default::default() }),
        SourceBody::FlushBlock(pb::FlushBlock { expected_block_idx: Some(1) }),
    ] {
        assert!(!source_uses_extension(&body));
        assert_eq!(SourceMessage::Protobuf(body).encode().unwrap()[0], PROTOBUF_LOG_HEADER);
    }

    assert_eq!(covered, annotation_fields());
}

#[test]
fn an_extension_replica_record_fails_xtdbs_parser_and_reads_as_itself_to_rtdb() {
    for (_, message) in extension_replica_bodies() {
        assert!(replica_uses_extension(&message), "{message:?}");
        let stamped = envelope(message);
        let encoded = stamped.encode();
        assert_eq!(encoded[..2], [RTDB_EXTENSION_LOG_HEADER, XTDB_REFUSAL_PREFIX[0]]);
        assert_eq!(stamped.encoded_len(), encoded.len());

        let mut body = Vec::new();
        ReplicaEnvelope::encode_body(stamped.term, stamped.term_sequence, &stamped.message, &mut body);
        assert_eq!(body, encoded);

        // XTDB skips the header byte and parses the rest; a zero tag fails any protobuf parser.
        assert!(pb::ReplicaLogMessage::decode(&encoded[1..]).is_err());

        assert_eq!(ReplicaEnvelope::decode(&encoded).unwrap(), Some(stamped.clone()));
        assert_eq!(ReplicaFrame::decode_bytes(Bytes::from(encoded.clone())).unwrap().into_envelope(), Some(stamped.clone()));
        assert_eq!(ReplicaFrame::has_external_payload(&encoded).unwrap(), matches!(stamped.message, ReplicaBody::OversizedMessage(_)));
    }
}

#[test]
fn replica_records_framed_before_the_extension_header_still_decode() {
    for (_, message) in extension_replica_bodies() {
        let stamped = envelope(message);
        let mut legacy = vec![PROTOBUF_LOG_HEADER];
        pb::ReplicaLogMessage { term_id: Some(3), term_seq: Some(5), message: Some(stamped.message.clone()) }.encode(&mut legacy).unwrap();
        assert_eq!(ReplicaEnvelope::decode(&legacy).unwrap(), Some(stamped));
    }
}

#[test]
fn an_extension_replica_header_without_its_refusal_prefix_is_rejected() {
    let (_, message) = extension_replica_bodies().remove(2);
    let mut unprefixed = vec![RTDB_EXTENSION_LOG_HEADER];
    pb::ReplicaLogMessage { term_id: Some(3), term_seq: Some(5), message: Some(message) }.encode(&mut unprefixed).unwrap();
    assert!(ReplicaEnvelope::decode(&unprefixed).is_err());
    assert!(ReplicaFrame::decode_bytes(Bytes::copy_from_slice(&unprefixed)).is_err());
    assert!(ReplicaFrame::has_external_payload(&unprefixed).is_err());
    assert!(ReplicaEnvelope::decode(&[RTDB_EXTENSION_LOG_HEADER]).is_err());
    assert!(ReplicaFrame::decode_bytes(Bytes::from_static(&[RTDB_EXTENSION_LOG_HEADER])).is_err());
}

#[test]
fn an_offloaded_extension_record_unwraps_from_its_proxy() {
    let (_, message) = extension_replica_bodies().remove(2);
    let payload = envelope(message);
    let bytes = payload.encode();
    let proxy = payload.offloaded(StorageVersion(6), StorageEpoch(0), BlockIndex(1), "retired".into(), &bytes);
    assert!(!replica_uses_extension(&proxy.message));
    assert_eq!(proxy.encode()[0], PROTOBUF_LOG_HEADER);
    assert_eq!(proxy.unwrap_payload(&bytes).unwrap(), payload);
    assert_eq!(proxy.unwrap_payload_bytes(Bytes::from(bytes)).unwrap(), payload);
}

#[test]
fn an_extension_source_record_takes_a_header_xtdb_rejects() {
    for (_, body) in extension_source_bodies() {
        assert!(source_uses_extension(&body), "{body:?}");
        let message = SourceMessage::Protobuf(body.clone());
        let encoded = message.encode().unwrap();
        assert_eq!(encoded[0], RTDB_EXTENSION_LOG_HEADER);
        assert!(![0xff, 2, 3].contains(&encoded[0]), "XTDB's source decoder accepts only these headers");
        assert_eq!(encoded.len(), message.encoded_len());

        let mut plain = vec![PROTOBUF_LOG_HEADER];
        pb::SourceLogMessage { message: Some(body) }.encode(&mut plain).unwrap();
        assert_eq!(encoded[1..], plain[1..]);

        assert_eq!(SourceMessage::decode(&encoded).unwrap(), Some(message.clone()));
        assert_eq!(SourceMessage::decode_bytes(Bytes::from(encoded.clone())).unwrap(), Some(message.clone()));
        assert_eq!(SourceMessage::decode(&plain).unwrap(), Some(message.clone()));
        assert_eq!(
            SourceMessage::is_transaction_encoded(&encoded).unwrap(),
            matches!(message, SourceMessage::Protobuf(SourceBody::ServingTransact(_) | SourceBody::Tx(_))),
        );
    }
}

/// The same bytes are pinned against the Kotlin decoders in `core/src/test/kotlin/xtdb/api/log/RtdbExtensionRefusalTest.kt`.
#[test]
fn xtdb_reads_these_exact_bytes() {
    let retired = envelope(ReplicaBody::TablesRetired(pb::TablesRetired { table_names: vec!["a/b".into()], as_of_micros: Some(7) }));
    // Field 1002 length-delimited is the key 0xd2 0x3e; field 1000 and 1002 varints are 0xc0 0x3e and 0xd0 0x3e.
    assert_eq!(retired.encode(), [0x04, 0x00, 0xd2, 0x3e, 0x07, 0x0a, 0x03, b'a', b'/', b'b', 0x10, 0x07, 0x38, 0x03, 0x48, 0x05]);
    assert_eq!(SourceMessage::Protobuf(SourceBody::ServingTransact(vec![9, 9].into())).encode().unwrap(), [0x04, 0xd2, 0x3e, 0x02, 0x09, 0x09]);
}
