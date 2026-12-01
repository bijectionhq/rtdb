use std::{collections::BTreeSet, net::Ipv4Addr, num::NonZeroU64, sync::Arc, time::Duration};

use rtdb_crypt::FileKms;
use rtdb_db::{ActivationScope, MultiDatabase, MultiOptions, Role};
use rtdb_lineage::{ApplicationStream, SignedApplicationCut};
use rtdb_node::{Clock, MultiServing, SystemClock};
use rtdb_storage::MemoryStore;
use rtdb_stream_journal::{Journal, Lsn, StreamJournal, testing::{Cluster, FaultJournal, Options}};
use rtdb_tx::transact::{Cell, Op, Outcome, Row, Transact, Window};
use rtdb_types::{EntityId, MemoryBudget, PhysicalObjectVersion, S3ObjectNamespace, StructFields, TableRef, Value, rtdb_v1::MAIN_BRANCH};
use uuid::Uuid;

use super::{HostedDurability, LossPolicy, PreparedDelta, PreparedWatermark, SourceAdmission};
use crate::multi::activation::{Binding, HostedPreparation, HostedReservation, recovery::{Intent, Operation, PlannedRecovery}, testing::Control};

#[test]
fn prepared_source_drain_resumes_older_admission_records() {
    let attempt = Uuid::from_u128(1);
    let original = serde_json::json!({"checking": attempt});
    let with_expiry = serde_json::json!({"checking": {"attempt": attempt, "grant_expiry": 5000}});
    let with_drain = serde_json::json!({"checking": {"attempt": attempt, "grant_expiry": 5000, "is_drained": true}});
    let original = serde_json::from_slice::<SourceAdmission>(&serde_json::to_vec(&original).unwrap()).unwrap();
    assert_eq!(original, SourceAdmission::Checking { attempt, grant_expiry: None, is_drained: false });
    let with_expiry = serde_json::from_slice::<SourceAdmission>(&serde_json::to_vec(&with_expiry).unwrap()).unwrap();
    let with_drain_state = serde_json::from_slice::<SourceAdmission>(&serde_json::to_vec(&with_drain).unwrap()).unwrap();
    let SourceAdmission::Checking { attempt: observed, grant_expiry: Some(expiry), is_drained: false } = with_expiry
    else { panic!("expected the recorded deadline to survive"); };
    assert_eq!(observed, attempt);
    assert_eq!(with_drain_state, SourceAdmission::Checking { attempt, grant_expiry: Some(expiry), is_drained: true });
    assert_eq!(serde_json::to_value(with_drain_state).unwrap(), with_drain);
}

#[tokio::test]
async fn prepared_source_drain_waits_for_an_admitted_append_and_refuses_a_stale_attempt() {
    const NAME: &str = "prepared-drain";
    const PRINCIPAL: &str = "urn:logkeeper:client:prepared-drain";
    let control = Control::start().await;
    let identity = Uuid::new_v4();
    let (source_cell, destination_cell) = (Uuid::new_v4(), Uuid::new_v4());
    let mut source = control.authority(identity).await;
    Arc::get_mut(&mut source).unwrap().serving_cell = Some(source_cell);
    let mut destination = control.authority(identity).await;
    Arc::get_mut(&mut destination).unwrap().serving_cell = Some(destination_cell);
    let source_cluster = Cluster::in_memory(Options::new([PRINCIPAL]).timed()).await.unwrap();
    let destination_cluster = Cluster::in_memory(Options::new([PRINCIPAL])).await.unwrap();
    let journal = Arc::new(StreamJournal::for_cluster(&source_cluster, PRINCIPAL).unwrap());
    let target_journal = StreamJournal::for_cluster(&destination_cluster, PRINCIPAL).unwrap();
    let source_media = HostedDurability::fixture(journal.anchor());
    let target_media = HostedDurability::new(target_journal.anchor(), Uuid::new_v4(), [2; 32]).unwrap();
    let reservation = HostedReservation { installation: Uuid::new_v4(), org: "shop".into(), attempt: NonZeroU64::MIN };
    source.ensure_control_stream(NAME).await.unwrap();
    let HostedPreparation::NeedsCommissioning(genesis) = source.prepare_reserved_hosted_application(
        NAME, &journal, source_media, reservation.clone(),
    ).await.unwrap() else { panic!("expected a new incarnation"); };
    let stream = genesis.stream_id();
    let binding = Binding { incarnation: Uuid::from_u128(stream.0), revision: 1 };
    let node = Ipv4Addr::LOCALHOST.into();
    let fault = Arc::new(FaultJournal::new(journal.clone()));
    let temp = tempfile::tempdir().unwrap();
    let vault = temp.path().join("vault");
    FileKms::create_directory(&vault).unwrap();
    let keys = Arc::new(FileKms::open(&vault, || SystemClock.now().0).unwrap());
    let database = MultiDatabase::new(MultiOptions {
        database: binding.incarnation, stream, node, lease_micros: 10_000_000, drift_micros: 100_000,
    }, fault.clone(), Arc::new(MemoryStore::default()), keys, Arc::new(|| SystemClock.now())).unwrap()
        .with_keeper_clock(journal.clone())
        .with_activation_scope(ActivationScope::for_cell(identity, NAME, Some(source_cell)).unwrap()).unwrap()
        .with_stream_genesis(genesis).unwrap();
    database.create().await.unwrap();
    source.commission_bound_application(NAME, binding, &journal).await.unwrap();
    let database = database.with_serving_authority(source.serving_authority_for_cell(NAME, binding, Some(source_cell)).unwrap());
    let driver = Arc::new(MultiServing::new(database, MemoryBudget::new(32 << 20)).with_residence_gate());
    let Role::Writer(epoch) = driver.tick(&BTreeSet::from([node])).await.unwrap() else { panic!("expected a source writer"); };

    let operation = Operation { predecessor: binding, operation_id: Uuid::new_v4() };
    let intent = Intent { operation, destination_cell: Some(destination_cell), loss_policy: LossPolicy::Lossless };
    let budget = PreparedDelta { records: 64, bytes: 64 << 10, objects: 0 };
    destination.plan_recovery(NAME, intent, PlannedRecovery { expires_at_micros: SystemClock.now().0 + 60_000_000, budget }).await.unwrap();
    let placement = destination.prepare_hosted_recovery_placement(
        NAME, reservation.installation, &reservation.org, operation, &target_journal, target_media,
    ).await.unwrap();
    destination.record_hosted_standby(NAME, operation, &placement, target_media).await.unwrap();
    let head = journal.head(stream).await.unwrap();
    let cut = SignedApplicationCut::verify(&journal.cut(stream, head).await.unwrap(), ApplicationStream { stream, anchor: journal.anchor() }).unwrap();
    let watermark = PreparedWatermark { cut, bytes: 1, version: PhysicalObjectVersion {
        namespace: S3ObjectNamespace { bucket: "prepared-drain-fixture".into(), endpoint: None, region: None },
        key: "base".into(), version: "one".into(),
    }};
    destination.record_prepared_watermark(NAME, operation, budget, watermark.clone()).await.unwrap();
    let SourceAdmission::Checking { attempt: prior, .. } = destination.begin_delta_reservation(NAME, operation, &watermark, true).await.unwrap()
    else { panic!("expected the initial pause"); };
    destination.queue_prepared_source_drain(NAME, operation, prior).await.unwrap();
    let stale = source.hosted_source_drain_work(&mut Default::default()).await.unwrap().pop().unwrap();
    assert_eq!(destination.finish_delta_reservation(NAME, operation, &watermark, prior, None).await.unwrap(), SourceAdmission::Refreshing);

    let at = Lsn(head.0 + 1);
    let gate = fault.gate_append_reply(stream, epoch, at);
    let append = tokio::spawn({
        let driver = driver.clone();
        async move {
            driver.transact_local(Transact {
                key: vec![7; 16], require: Vec::new(), window: Window::default(), guards: Vec::new(),
                ops: vec![Op::Put { branch: MAIN_BRANCH.into(), table: TableRef::new("public", "writes"), if_absent: false,
                    rows: vec![Row { id: EntityId::Integer(1), valid: None, custody_group: None, protected_columns: Vec::new(),
                        custody_payload: None, cells: StructFields::from([("value".into(), Cell::Value(Value::I64(1)))]) }] }],
                otherwise: Vec::new(), requires: Vec::new(), custody_request_digest: None, request_memory: None,
            }, None).await.unwrap()
        }
    });
    let held = tokio::time::timeout(Duration::from_secs(2), gate.reached()).await.unwrap().unwrap();
    assert_eq!(held.result(), &Ok(at));
    let SourceAdmission::Checking { attempt: current, .. } = destination.begin_delta_reservation(NAME, operation, &watermark, true).await.unwrap()
    else { panic!("expected the new pause"); };
    assert_ne!(current, prior);
    assert!(source.record_prepared_source_drained(&stale, source_media).await.is_err());
    destination.queue_prepared_source_drain(NAME, operation, current).await.unwrap();
    let work = source.hosted_source_drain_work(&mut Default::default()).await.unwrap().into_iter()
        .find(|work| work.prepared_attempt == Some(current)).unwrap();
    let mut fence = tokio::spawn({
        let journal = journal.clone();
        async move { destination.fence_delta_admission(NAME, operation, current, &journal).await.unwrap() }
    });
    let mut release = tokio::spawn(async move { driver.close_residence().await.unwrap() });
    assert!(tokio::time::timeout(Duration::from_millis(100), &mut release).await.is_err());
    assert!(tokio::time::timeout(Duration::from_millis(100), &mut fence).await.is_err());
    assert!(held.deliver());
    assert_eq!(append.await.unwrap().outcome, Outcome::Then);
    release.await.unwrap();
    source.record_prepared_source_drained(&work, source_media).await.unwrap();
    source.record_prepared_source_drained(&work, source_media).await.unwrap();
    let reserved = tokio::time::timeout(Duration::from_secs(2), fence).await.unwrap().unwrap();
    assert!(reserved.through >= at);
}
