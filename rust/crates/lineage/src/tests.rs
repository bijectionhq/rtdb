use bytes::Bytes;
use rtdb_stream_journal::{Epoch, Journal as _, StreamJournal, testing::{self, Cluster, Options}};
use super::*;

const AUTHORITY: Uuid = Uuid::from_u128(1);
const PREDECESSOR: Binding = Binding { incarnation: Uuid::from_u128(2), revision: 1 };
const SUCCESSOR: Binding = Binding { incarnation: Uuid::from_u128(3), revision: 2 };
const DATABASE: &str = "xtdb";
const PRINCIPAL: &str = "urn:logkeeper:client:lineage";

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn signed_settlement_verifies_the_root_bound_application_cut() {
    use rtdb_stream_journal::history::TimedOriginal;

    let application = Cluster::in_memory(Options::new([PRINCIPAL]).timed()).await.unwrap();
    let application_journal = StreamJournal::for_cluster(&application, PRINCIPAL).unwrap();
    let stream = application_journal.create(testing::genesis(&application, 8)).await.unwrap();
    assert_ne!(stream.0, PREDECESSOR.incarnation.as_u128());
    application_journal.seal(stream, Epoch(1)).await.unwrap();
    let payload = Bytes::from_static(b"timed funded effect");
    let authorization = SignedAuthorization {
        journal: application_journal.anchor().journal().0,
        stream,
        writer_epoch: Epoch(1),
        at: Lsn(1),
        payload_sha256: Sha256::digest(&payload).into(),
        timing: AuthorizedTiming {
            exclusive_cutoff_micros: i64::MAX / 2,
            receiver_certificate_sha256: application.receiver_certificate_sha256().unwrap(),
        },
    };
    let inclusion = application_journal.append_timed_original(TimedOriginal {
        stream,
        epoch: authorization.writer_epoch,
        at: authorization.at,
        payload_sha256: authorization.payload_sha256,
        exclusive_cutoff_micros: authorization.timing.exclusive_cutoff_micros,
        receiver_certificate_sha256: authorization.timing.receiver_certificate_sha256,
    }, payload).await.unwrap();
    let binding = ApplicationStream { stream, anchor: application_journal.anchor() };
    let source = SignedApplicationCut::verify(&inclusion.cut(), binding).unwrap();
    let segment = SignedLineageSegment {
        authority: AUTHORITY,
        database: DATABASE.into(),
        predecessor: PREDECESSOR,
        successor: SUCCESSOR,
        source,
        previous: None,
    };
    let control = Cluster::in_memory(Options::new([PRINCIPAL])).await.unwrap();
    let control_journal = StreamJournal::for_cluster(&control, PRINCIPAL).unwrap();
    let control_stream = control_journal.create(testing::genesis(&control, 9)).await.unwrap();
    control_journal.seal(control_stream, Epoch(1)).await.unwrap();
    let floor = serde_json::to_vec(&serde_json::json!({
        "version": ACTIVATION_RECORD_VERSION,
        "binding": PREDECESSOR,
        "signed_floor": SignedLineageFloor { authority: AUTHORITY, database: DATABASE.into(), binding: PREDECESSOR, source },
    })).unwrap();
    let record = serde_json::to_vec(&serde_json::json!({
        "version": ACTIVATION_RECORD_VERSION,
        "binding": SUCCESSOR,
        "publication": { "predecessor": PREDECESSOR, "signed_segment": segment },
    })).unwrap();
    control_journal.append(control_stream, Epoch(1), Lsn(1), vec![Bytes::from(floor.clone()), Bytes::from(record.clone())]).await.unwrap();
    let floor = PublicationProof {
        control_record: floor,
        control_inclusion: control_journal.inclusion(control_stream, Lsn(1), Lsn(2)).await.unwrap(),
    };
    let proof = PublicationProof {
        control_record: record,
        control_inclusion: control_journal.inclusion(control_stream, Lsn(2), Lsn(2)).await.unwrap(),
    };
    let selected = SettlementCut { predecessor: PREDECESSOR, successor: SUCCESSOR, end: source.through };
    let control = ControlStream { stream: control_stream, anchor: control_journal.anchor() };
    let verify = |authorization, proof, inclusion, selected| {
        verify_signed_settlement(AUTHORITY, DATABASE, control, binding, PREDECESSOR, authorization, proof, inclusion, selected)
    };
    assert_eq!(verify(authorization, None, None, Some(selected)).unwrap(), Settlement::Pending);
    assert_eq!(verify(authorization, Some(&proof), None, Some(selected)).unwrap(), Settlement::Pending);
    assert_eq!(verify(authorization, Some(&proof), Some(&inclusion), Some(selected)).unwrap(), Settlement::Capture);
    assert_eq!(verify(authorization, Some(&floor), Some(&inclusion), None).unwrap(), Settlement::Capture);
    let replacement = SignedAuthorization { payload_sha256: [5; 32], ..authorization };
    assert_eq!(verify(replacement, Some(&floor), Some(&inclusion), None).unwrap(), Settlement::Release);
    let timing = AuthorizedTiming { exclusive_cutoff_micros: authorization.timing.exclusive_cutoff_micros - 1, ..authorization.timing };
    let conflicting = SignedAuthorization { timing, ..authorization };
    assert!(verify(conflicting, Some(&proof), Some(&inclusion), Some(selected)).is_err());
    assert_eq!(verify(SignedAuthorization { at: Lsn(2), ..authorization }, Some(&proof), None, Some(selected)).unwrap(), Settlement::Release);
    assert_eq!(verify(SignedAuthorization { at: Lsn(2), ..authorization }, Some(&floor), None, None).unwrap(), Settlement::Pending);
    assert!(verify(authorization, Some(&proof), Some(&inclusion), Some(SettlementCut { end: Lsn(2), ..selected })).is_err());
    assert!(verify_signed_settlement(
        AUTHORITY, DATABASE, control, ApplicationStream { stream, anchor: control.anchor }, PREDECESSOR, authorization,
        Some(&proof), Some(&inclusion), Some(selected),
    ).is_err());

    let wire = serde_json::to_value(authorization).unwrap();
    assert_eq!(wire["stream"], rtdb_stream_journal::text::stream_to_text(stream));
    assert_eq!(serde_json::from_value::<SignedAuthorization>(wire).unwrap(), authorization);
}
