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

#[tokio::test]
async fn funded_delta_cancellation_resumes_the_exact_pause_and_excludes_delayed_commands() {
    use bytes::Bytes;
    use rtdb_stream_journal::{Epoch, GrantChange, GrantOutcome, WriterRoster};
    use crate::multi::activation::testing::fast;

    const NAME: &str = "funded-delta";
    const WORKER: &str = "urn:logkeeper:client:funded-delta-worker";
    const ADMIN: &str = "urn:logkeeper:client:funded-delta-admin";
    let control = Control::start().await;
    let identity = Uuid::new_v4();
    let (source_cell, destination_cell) = (Uuid::new_v4(), Uuid::new_v4());
    let mut source = fast(control.authority(identity).await);
    Arc::get_mut(&mut source).unwrap().serving_cell = Some(source_cell);
    let mut destination = fast(control.authority(identity).await);
    Arc::get_mut(&mut destination).unwrap().serving_cell = Some(destination_cell);
    let source_cluster = Cluster::in_memory(Options::new([WORKER, ADMIN])).await.unwrap();
    let destination_cluster = Cluster::in_memory(Options::new([WORKER])).await.unwrap();
    let worker = StreamJournal::for_cluster(&source_cluster, WORKER).unwrap();
    let standby = worker.new_proposer().unwrap();
    let admin = StreamJournal::for_cluster(&source_cluster, ADMIN).unwrap();
    let target = StreamJournal::for_cluster(&destination_cluster, WORKER).unwrap();
    let source_media = HostedDurability::fixture(worker.anchor());
    let target_media = HostedDurability::new(target.anchor(), Uuid::new_v4(), [2; 32]).unwrap();
    let reservation = HostedReservation { installation: Uuid::new_v4(), org: "funded".into(), attempt: NonZeroU64::MIN };
    let HostedPreparation::NeedsCommissioning(genesis) = source.prepare_reserved_hosted_application(
        NAME, &worker, source_media, reservation.clone(),
    ).await.unwrap() else { panic!("expected application genesis"); };
    let stream = worker.create(genesis).await.unwrap();
    let binding = Binding { incarnation: Uuid::from_u128(stream.0), revision: 1 };
    let cut = worker.stabilize_writer_grant(stream).await.unwrap();
    let acquire = GrantChange::Acquire { elapsed: 0, expires: 100, handoff: None };
    assert!(matches!(worker.change_writer_grant(&cut, 1, acquire).await, Ok(GrantOutcome::Applied(_))));
    worker.append(stream, Epoch(1), Lsn(1), vec![Bytes::from_static(b"source")]).await.unwrap();
    source.commission_bound_application(NAME, binding, &worker).await.unwrap();
    let roster = WriterRoster::new(worker.grant_actor(), standby.grant_actor(), [7; 32], admin.funding_authority()).unwrap();
    let cut = worker.ordered_writer_cut(stream).await.unwrap();
    assert!(matches!(worker.change_writer_grant(&cut, 2, GrantChange::SetRoster(roster)).await, Ok(GrantOutcome::Applied(_))));
    source.commission_writer_funding(NAME, binding, &worker, admin.funding_authority()).await.unwrap();
    let cut = SignedApplicationCut::verify(&worker.cut(stream, Lsn(1)).await.unwrap(),
        ApplicationStream { stream, anchor: worker.anchor() }).unwrap();
    let watermark = PreparedWatermark { cut, bytes: 1, version: PhysicalObjectVersion {
        namespace: S3ObjectNamespace { bucket: "funded-delta-fixture".into(), endpoint: None, region: None },
        key: "base".into(), version: "one".into(),
    }};
    let budget = PreparedDelta { records: 64, bytes: 64 << 10, objects: 0 };
    for (pause_order, reflect_pause) in [(1, true), (3, false)] {
        let operation = Operation { predecessor: binding, operation_id: Uuid::new_v4() };
        let intent = Intent { operation, destination_cell: Some(destination_cell), loss_policy: LossPolicy::Lossless };
        destination.plan_recovery(NAME, intent, PlannedRecovery { expires_at_micros: SystemClock.now().0 + 60_000_000, budget }).await.unwrap();
        let placement = destination.prepare_hosted_recovery_placement(
            NAME, reservation.installation, &reservation.org, operation, &target, target_media,
        ).await.unwrap();
        destination.record_hosted_standby(NAME, operation, &placement, target_media).await.unwrap();
        destination.record_prepared_watermark(NAME, operation, budget, watermark.clone()).await.unwrap();
        let SourceAdmission::Checking { attempt, .. } = destination.begin_delta_reservation(NAME, operation, &watermark, false).await.unwrap()
        else { panic!("expected a funded pause"); };
        if reflect_pause {
            assert_eq!(destination.fence_delta_admission(NAME, operation, attempt, &admin).await.unwrap(), cut);
            assert_eq!(admin.verified_writer_grant(stream).await.unwrap().unwrap().pause, Some(attempt.as_u128()));
            assert!(worker.append(stream, Epoch(1), Lsn(2), vec![Bytes::from_static(b"paused")]).await.is_err());
        }
        assert_eq!(destination.cancel_recovery(NAME, operation).await.unwrap_err().code, "rtdb/recovery-resume-pending");
        let restarted = fast(control.authority(identity).await);
        assert!(restarted.finish_funded_delta_resume(NAME, operation, &worker).await.is_err());
        let admin = StreamJournal::for_cluster(&source_cluster, ADMIN).unwrap();
        assert!(restarted.finish_funded_delta_resume(NAME, operation, &admin).await.unwrap());
        assert!(restarted.recovery_status(NAME, operation).await.is_err());
        let restored = admin.stabilize_writer_grant(stream).await.unwrap();
        assert_eq!(restored.grant().admission_order, pause_order + 1);
        assert_eq!(restored.grant().pause, None);
        let delayed = admin.change_writer_grant(&restored, attempt.as_u128(), GrantChange::Pause { order: pause_order }).await.unwrap();
        if reflect_pause {
            assert!(matches!(delayed, GrantOutcome::Applied(_)));
        } else {
            assert_eq!(delayed, GrantOutcome::Changed);
        }
        assert_eq!(admin.verified_writer_grant(stream).await.unwrap().unwrap().pause, None);
    }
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
