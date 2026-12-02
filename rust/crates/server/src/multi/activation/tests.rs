use std::{
    collections::BTreeSet,
    sync::atomic::{AtomicU64, Ordering},
};

use rtdb_stream_journal::{
    HistoryInclusion, Journal, JournalTrustAnchor, Page, StreamJournal,
    testing::{Call, Fault, FaultJournal},
};
use rtdb_types::Timestamp;
use tokio::sync::Notify;

use super::{
    recovery::{Intent, LossPolicy, Operation, Status},
    testing::{self, Control, OPERATOR, PEER},
    *,
};

const NAME: &str = "xtdb";

#[tokio::test]
async fn a_regional_wake_publishes_only_its_committed_writer_and_refences_a_replaced_claim() {
    use rtdb_stream_journal::testing::{Cluster, Options};

    let control = Control::start().await;
    let identity = Uuid::new_v4();
    let source_cell = Uuid::new_v4();
    let destination_cell = Uuid::new_v4();
    let replacement_cell = Uuid::new_v4();
    let mut source = testing::fast(control.authority(identity).await);
    let mut destination = testing::fast(control.authority_as(PEER, identity).await);
    let mut replacement = testing::fast(control.authority_as(PEER, identity).await);
    Arc::get_mut(&mut source).unwrap().serving_cell = Some(source_cell);
    Arc::get_mut(&mut destination).unwrap().serving_cell = Some(destination_cell);
    Arc::get_mut(&mut replacement).unwrap().serving_cell = Some(replacement_cell);
    let cluster = Cluster::in_memory(Options::new([OPERATOR, PEER])).await.unwrap();
    let journal = StreamJournal::for_cluster(&cluster, OPERATOR).unwrap();
    let competitor = StreamJournal::for_cluster(&cluster, PEER).unwrap();
    let media = HostedDurability::fixture(journal.anchor());
    let installation = Uuid::new_v4();
    let reservation = HostedReservation { installation, org: "acme".into(), attempt: NonZeroU64::MIN };
    let HostedPreparation::NeedsCommissioning(genesis) = source
        .prepare_reserved_hosted_application(NAME, &journal, media, reservation).await.unwrap()
    else { panic!("expected commissioning"); };
    let stream = journal.create(genesis).await.unwrap();
    let binding = Binding { incarnation: Uuid::from_u128(stream.0), revision: 1 };
    journal.seal(stream, Epoch(1)).await.unwrap();
    journal.append(stream, Epoch(1), Lsn(1), vec![Bytes::from_static(b"acknowledged")]).await.unwrap();
    source.commission_bound_application(NAME, binding, &journal).await.unwrap();

    let park = HostedParkOrder { operation_id: Uuid::new_v4(), binding, cell: source_cell, serving_epoch: 0 };
    let wake = HostedWakeOrder { operation_id: Uuid::new_v4(), attempt: NonZeroU64::MIN, park, cell: destination_cell };
    destination.prepare_hosted_wake(NAME, installation, "acme", wake, &journal, media).await.unwrap();
    let cut = destination.park_hosted_for_move(NAME, installation, "acme", wake, &journal, media).await.unwrap();
    let fence = journal.verified_writer_epoch(stream).await.unwrap();
    assert!(destination.start_hosted_wake(NAME, installation, "acme", wake, &journal, media).await.unwrap());
    assert!(destination.active_hosted_binding(NAME, installation, "acme").await.unwrap().is_none());
    let public = destination.wake_serving_authority(NAME, binding, 1, wake.operation_id).unwrap();
    assert!(public.acquire().await.is_err());
    let writer_epoch = Epoch(fence.0 + 1);
    assert!(destination.complete_hosted_wake(NAME, installation, "acme", wake, &journal, media, writer_epoch).await.is_err());

    let (a, b) = tokio::join!(journal.seal(stream, writer_epoch), competitor.seal(stream, writer_epoch));
    let first = match (a, b) {
        (Ok(at), Err(JournalError::Fenced { .. })) if at == cut.through => &journal,
        (Err(JournalError::Fenced { .. }), Ok(at)) if at == cut.through => &competitor,
        other => panic!("expected exactly one claimant: {other:?}"),
    };
    assert_eq!(first.seal(stream, writer_epoch).await.unwrap(), cut.through);
    first.append(stream, writer_epoch, Lsn(cut.through.0 + 1), vec![Bytes::from_static(b"first lease")]).await.unwrap();
    assert!(destination.start_hosted_wake(NAME, installation, "acme", wake, &journal, media).await.unwrap());
    assert!(destination.active_hosted_binding(NAME, installation, "acme").await.unwrap().is_none());

    let next = HostedWakeOrder { operation_id: Uuid::new_v4(), attempt: NonZeroU64::new(2).unwrap(), park, cell: replacement_cell };
    let order = HostedWakeReplacement { previous: wake, next };
    replacement.replace_hosted_wake(NAME, installation, "acme", order, &journal, media).await.unwrap();
    replacement.replace_hosted_wake(NAME, installation, "acme", order, &journal, media).await.unwrap();
    assert!(destination.complete_hosted_wake(NAME, installation, "acme", wake, &journal, media, writer_epoch).await.is_err());
    assert!(matches!(first.seal(stream, writer_epoch).await, Err(JournalError::Fenced { .. })));
    let replacement_fence = journal.verified_writer_epoch(stream).await.unwrap();
    assert!(replacement_fence > writer_epoch);
    assert_eq!(source.hosted_park_state(NAME, installation, "acme").await.unwrap().unwrap().through, Some(cut.through));
    assert_eq!(source.park_hosted(NAME, installation, "acme", park, &journal, media).await.unwrap(), cut);
    assert!(replacement.start_hosted_wake(NAME, installation, "acme", next, &journal, media).await.unwrap());
    let competing_epoch = Epoch(replacement_fence.0 + 2);
    competitor.seal(stream, competing_epoch).await.unwrap();
    assert!(replacement.complete_hosted_wake(NAME, installation, "acme", next, &journal, media, competing_epoch).await.is_err());
    replacement.retry_starting_wake(NAME, installation, "acme", next, &journal, media).await.unwrap();
    let retried_fence = journal.verified_writer_epoch(stream).await.unwrap();
    assert!(retried_fence > competing_epoch);
    assert!(replacement.start_hosted_wake(NAME, installation, "acme", next, &journal, media).await.unwrap());
    let successor_epoch = Epoch(retried_fence.0 + 1);
    let end = competitor.seal(stream, successor_epoch).await.unwrap();
    competitor.append(stream, successor_epoch, Lsn(end.0 + 1), vec![Bytes::from_static(b"replacement lease")]).await.unwrap();
    for _ in 0..2 {
        assert_eq!(replacement.complete_hosted_wake(NAME, installation, "acme", next, &journal, media, successor_epoch).await.unwrap(), 1);
    }
    let active = replacement.active_hosted_binding(NAME, installation, "acme").await.unwrap().unwrap();
    assert_eq!((active.cell, active.binding, active.serving_operation), (replacement_cell, binding, Some(next.operation_id)));
    let page = journal.read(stream, Lsn(1), 1, Duration::ZERO).await.unwrap();
    assert_eq!(page.records[0].1, Bytes::from_static(b"acknowledged"));
}

#[tokio::test]
async fn hosted_park_and_wake_fence_each_serving_epoch_of_the_same_stream() {
    use rtdb_stream_journal::testing::{Cluster, Options};

    let control = Control::start().await;
    let identity = Uuid::new_v4();
    let source_cell = Uuid::new_v4();
    let target_cell = Uuid::new_v4();
    let mut source = testing::fast(control.authority(identity).await);
    Arc::get_mut(&mut source).unwrap().serving_cell = Some(source_cell);
    let mut source_reader = control.reader(identity).await;
    let source_ticks = Arc::new(AtomicU64::new(0));
    let reader = Arc::get_mut(&mut source_reader).unwrap();
    reader.serving_cell = Some(source_cell);
    reader.clock = manual_clock(source_ticks.clone(), Arc::new(Notify::new()));
    let mut target = testing::fast(control.authority_as(PEER, identity).await);
    Arc::get_mut(&mut target).unwrap().serving_cell = Some(target_cell);
    let cluster = Cluster::in_memory(Options::new([OPERATOR])).await.unwrap();
    let journal = StreamJournal::for_cluster(&cluster, OPERATOR).unwrap();
    let media = HostedDurability::fixture(journal.anchor());
    let installation = Uuid::new_v4();
    let org = "acme";
    let reservation = HostedReservation { installation, org: org.to_owned(), attempt: NonZeroU64::MIN };
    let HostedPreparation::NeedsCommissioning(genesis) = source
        .prepare_reserved_hosted_application(NAME, &journal, media, reservation).await.unwrap()
    else { panic!("expected a new installation"); };
    let stream = journal.create(genesis).await.unwrap();
    let binding = Binding { incarnation: Uuid::from_u128(stream.0), revision: 1 };
    journal.seal(stream, Epoch(1)).await.unwrap();
    journal.append(stream, Epoch(1), Lsn(1), vec![Bytes::from_static(b"commissioned")]).await.unwrap();
    source.commission_bound_application(NAME, binding, &journal).await.unwrap();
    let (commissioned_head, _) = source.read(NAME).await.unwrap();
    let first_source_activation = source.last_cell_activation(NAME, source_cell, commissioned_head).await.unwrap().unwrap();
    let old_source = source_reader.serving_authority_at(NAME, binding, 0).unwrap();
    old_source.acquire().await.unwrap();
    assert!(source_reader.unplaced_serving_authority(NAME, binding).unwrap().acquire().await.is_err());
    journal.append(stream, Epoch(1), Lsn(2), vec![Bytes::from_static(b"source write")]).await.unwrap();

    let park = HostedParkOrder { operation_id: Uuid::new_v4(), binding, cell: source_cell, serving_epoch: 0 };
    let (a, b) = tokio::join!(
        target.park_hosted(NAME, installation, org, park, &journal, media),
        source.park_hosted(NAME, installation, org, park, &journal, media),
    );
    let cut = a.unwrap();
    assert_eq!(b.unwrap(), cut);
    assert_eq!((cut.stream, cut.through), (stream, Lsn(2)));
    assert_eq!(source.active_hosted_binding(NAME, installation, org).await.unwrap(), None);
    assert!(matches!(journal.append(stream, Epoch(1), Lsn(3), vec![Bytes::from_static(b"late")]).await,
        Err(JournalError::Fenced { .. })));
    source_ticks.store(clock::DRAIN_WINDOW.as_micros() as u64, Ordering::SeqCst);
    assert!(old_source.acquire().await.is_err());

    let mut target = testing::fast(control.authority_as(PEER, identity).await);
    Arc::get_mut(&mut target).unwrap().serving_cell = Some(target_cell);
    let wake = HostedWakeOrder { attempt: std::num::NonZeroU64::MIN, operation_id: Uuid::new_v4(), park, cell: target_cell };
    let wrong_media = HostedDurability::new(journal.anchor(), Uuid::new_v4(), [1; 32]).unwrap();
    assert!(target.wake_hosted(NAME, installation, org, wake, &journal, wrong_media).await.is_err());
    assert!(source.wake_hosted(NAME, installation, org, wake, &journal, media).await.is_err());
    assert_eq!(target.wake_hosted(NAME, installation, org, wake, &journal, media).await.unwrap(), 1);
    assert_eq!(target.wake_hosted(NAME, installation, org, wake, &journal, media).await.unwrap(), 1);
    let (target_head, _) = target.read(NAME).await.unwrap();
    assert_eq!(target.last_cell_activation(NAME, target_cell, target_head).await.unwrap(), Some(target_head));
    assert_eq!(target.last_cell_activation(NAME, source_cell, target_head).await.unwrap(), Some(first_source_activation));
    assert_eq!(source.serving_application(NAME, journal.anchor()).await.unwrap(), None);
    let selected = target.serving_application(NAME, journal.anchor()).await.unwrap().unwrap();
    assert_eq!((selected.binding, selected.custody_cell, selected.minimum_head), (binding, Some(source_cell), Lsn(2)));
    let active = source.active_hosted_binding(NAME, installation, org).await.unwrap().unwrap();
    assert_eq!((active.binding, active.cell, active.serving_epoch), (binding, target_cell, 1));
    let mut target_reader = control.reader(identity).await;
    let target_ticks = Arc::new(AtomicU64::new(0));
    let reader = Arc::get_mut(&mut target_reader).unwrap();
    reader.serving_cell = Some(target_cell);
    reader.clock = manual_clock(target_ticks.clone(), Arc::new(Notify::new()));
    let target_grant = target_reader.serving_authority_at(NAME, binding, selected.serving_epoch).unwrap();
    target_grant.acquire().await.unwrap();
    journal.seal(stream, Epoch(3)).await.unwrap();
    journal.append(stream, Epoch(3), Lsn(3), vec![Bytes::from_static(b"target write")]).await.unwrap();
    journal.seal(stream, Epoch(4)).await.unwrap();

    let park_again = HostedParkOrder { operation_id: Uuid::new_v4(), binding, cell: target_cell, serving_epoch: 1 };
    let failed_cell = Uuid::new_v4();
    let mut failed = testing::fast(control.authority_as(PEER, identity).await);
    Arc::get_mut(&mut failed).unwrap().serving_cell = Some(failed_cell);
    let failed_wake = HostedWakeOrder { operation_id: Uuid::new_v4(), attempt: NonZeroU64::MIN, park: park_again, cell: failed_cell };
    failed.prepare_hosted_wake(NAME, installation, org, failed_wake, &journal, media).await.unwrap();
    let staging = target.hosted_park_state(NAME, installation, org).await.unwrap().unwrap();
    assert!(!staging.closing);
    assert_eq!(staging.selected_wake, Some(failed_wake));
    let next_cell = Uuid::new_v4();
    let mut next = testing::fast(control.authority_as(PEER, identity).await);
    Arc::get_mut(&mut next).unwrap().serving_cell = Some(next_cell);
    let next_wake = HostedWakeOrder { operation_id: Uuid::new_v4(), attempt: NonZeroU64::new(2).unwrap(), park: park_again, cell: next_cell };
    next.replace_hosted_wake(NAME, installation, org, HostedWakeReplacement { previous: failed_wake, next: next_wake }, &journal, media).await.unwrap();
    assert!(failed.park_hosted_for_move(NAME, installation, org, failed_wake, &journal, media).await.is_err());
    assert_eq!(target.active_hosted_binding(NAME, installation, org).await.unwrap().unwrap().cell, target_cell);
    let parked_cut = next.park_hosted_for_move(NAME, installation, org, next_wake, &journal, media).await.unwrap();
    assert_eq!(parked_cut.through, Lsn(3));
    assert!(matches!(journal.append(stream, Epoch(4), Lsn(4), vec![Bytes::from_static(b"late epoch without writes")]).await,
        Err(JournalError::Fenced { .. })));
    let return_home = HostedWakeOrder { attempt: NonZeroU64::new(3).unwrap(), operation_id: Uuid::new_v4(), park: park_again, cell: source_cell };
    let replacement = HostedWakeReplacement { previous: next_wake, next: return_home };
    assert!(next.hosted_wake_excluded(NAME, installation, org, next_wake).await.unwrap().is_none());
    source.replace_hosted_wake(NAME, installation, org, replacement, &journal, media).await.unwrap();
    source.replace_hosted_wake(NAME, installation, org, replacement, &journal, media).await.unwrap();
    assert!(next.hosted_wake_excluded(NAME, installation, org, next_wake).await.unwrap().is_some());
    assert!(next.wake_hosted(NAME, installation, org, next_wake, &journal, media).await.is_err());
    assert_eq!(source.park_hosted(NAME, installation, org, park_again, &journal, media).await.unwrap(), parked_cut);
    assert_eq!(source.wake_hosted(NAME, installation, org, return_home, &journal, media).await.unwrap(), 2);
    let (returned_head, _) = source.read(NAME).await.unwrap();
    assert_eq!(source.last_cell_activation(NAME, source_cell, returned_head).await.unwrap(), Some(returned_head));
    assert_eq!(source.last_cell_activation(NAME, target_cell, returned_head).await.unwrap(), Some(target_head));
    let stale_retirement = TransitionRead::Predecessor { cell: source_cell, publication: Some(first_source_activation) };
    assert_eq!(source.change_with_preparation(NAME, stale_retirement, |_, _| panic!("retirement uses an earlier activation"), |_| Ok(None))
        .await.unwrap_err().code, "rtdb/activation-conflict");
    assert!(target.wake_hosted(NAME, installation, org, wake, &journal, media).await.is_err());
    target_ticks.store(clock::DRAIN_WINDOW.as_micros() as u64, Ordering::SeqCst);
    assert!(target_grant.acquire().await.is_err());
    assert_eq!(old_source.acquire().await.unwrap_err().code, "rtdb/activation-fenced");
    source_reader.serving_authority_at(NAME, binding, 2).unwrap().acquire().await.unwrap();
    assert_eq!(source.park_hosted(NAME, installation, org, park, &journal, media).await.unwrap(), cut);
    let reused_id = HostedParkOrder { serving_epoch: 2, ..park };
    assert!(source.park_hosted(NAME, installation, org, reused_id, &journal, media).await.is_err());
    assert_eq!(source.active_hosted_binding(NAME, installation, org).await.unwrap().unwrap().serving_epoch, 2);

    let final_park = HostedParkOrder { operation_id: Uuid::new_v4(), serving_epoch: 2, ..park };
    let final_cut = source.park_hosted(NAME, installation, org, final_park, &journal, media).await.unwrap();
    let operation = Operation { predecessor: binding, operation_id: Uuid::new_v4() };
    let intent = Intent { operation, destination_cell: Some(target_cell), loss_policy: LossPolicy::Lossless };
    let begun = target.begin_recovery(NAME, intent, None).await.unwrap();
    assert!(matches!(begun, Status::Pending { sealed_source: Some(sealed), grants_closed: true, .. } if sealed == final_cut));
    let (source_app, floor) = target.hosted_recovery_source(NAME, operation, source_cell, journal.anchor()).await.unwrap();
    assert_eq!(floor, Some(final_cut));
    assert_eq!(source_app.minimum_head, final_cut.through);
    let stale_wake = HostedWakeOrder { attempt: std::num::NonZeroU64::MIN, operation_id: Uuid::new_v4(), park: final_park, cell: target_cell };
    assert!(target.wake_hosted(NAME, installation, org, stale_wake, &journal, media).await.is_err());
}

#[tokio::test]
async fn serving_application_uses_the_commissioned_stream_without_the_application_root() {
    use rtdb_stream_journal::{StreamJournal, testing::{Cluster, Options, genesis}};

    const PRINCIPAL: &str = "urn:logkeeper:client:serving-application";
    let control = Control::start().await;
    let identity = Uuid::new_v4();
    let cell = Uuid::new_v4();
    let mut operator = testing::fast(control.authority(identity).await);
    Arc::get_mut(&mut operator).unwrap().serving_cell = Some(cell);
    let deployment = Uuid::new_v4();
    let cluster = Cluster::in_memory(Options::new([PRINCIPAL])).await.unwrap();
    let journal = Arc::new(StreamJournal::for_cluster(&cluster, PRINCIPAL).unwrap());
    let durability = HostedDurability::fixture(journal.anchor());
    let mut contender = control.authority_as(PEER, identity).await;
    Arc::get_mut(&mut contender).unwrap().serving_cell = Some(cell);
    let (prepared, raced) = tokio::join!(
        operator.prepare_hosted_application(NAME, deployment, &journal, durability),
        contender.prepare_hosted_application(NAME, deployment, &journal, durability),
    );
    let prepared = prepared.unwrap();
    assert_eq!(raced.unwrap(), prepared);
    let HostedPreparation::NeedsCommissioning(prepared) = prepared else { panic!("no stream exists yet"); };
    let stream = prepared.stream_id();
    let binding = Binding { incarnation: Uuid::from_u128(stream.0), revision: 1 };
    assert_ne!(deployment, binding.incarnation);
    assert_eq!(operator.binding(NAME).await.unwrap(), binding);
    assert_eq!(journal.head(stream).await, Err(JournalError::NotFound));
    assert!(operator.prepare_hosted_application(NAME, Uuid::new_v4(), &journal, durability).await.is_err());
    drop(operator);
    drop(contender);

    let mut operator = testing::fast(control.authority_as(PEER, identity).await);
    Arc::get_mut(&mut operator).unwrap().serving_cell = Some(cell);
    let other_objects = HostedDurability::new(journal.anchor(), Uuid::from_u128(2), [1; 32]).unwrap();
    let other_keys = HostedDurability::new(journal.anchor(), Uuid::from_u128(1), [2; 32]).unwrap();
    for changed in [other_objects, other_keys] {
        assert_eq!(operator.prepare_hosted_application(NAME, deployment, &journal, changed).await.unwrap_err().code,
            "rtdb/activation-conflict");
    }
    let resumed = operator.prepare_hosted_application(NAME, deployment, &journal, durability).await.unwrap();
    assert_eq!(resumed, HostedPreparation::NeedsCommissioning(prepared.clone()));
    assert_eq!(journal.create(prepared).await.unwrap(), stream);
    journal.seal(stream, Epoch(1)).await.unwrap();
    journal.append(stream, Epoch(1), Lsn(1), vec![Bytes::from_static(b"commissioned")]).await.unwrap();

    assert_eq!(operator.serving_application(NAME, journal.anchor()).await.unwrap(), None);
    let foreign = journal.create(genesis(&cluster, 21)).await.unwrap();
    journal.seal(foreign, Epoch(1)).await.unwrap();
    journal.append(foreign, Epoch(1), Lsn(1), vec![Bytes::from_static(b"unselected")]).await.unwrap();
    assert!(operator.publish_signed_lineage_floor(NAME, binding, &journal, foreign, Lsn(1)).await.is_err());
    operator.commission_bound_application(NAME, binding, &journal).await.unwrap();
    assert_eq!(
        operator.prepare_hosted_application(NAME, deployment, &journal, durability).await.unwrap(),
        HostedPreparation::Commissioned,
    );

    let mut reader = control.reader(identity).await;
    assert_eq!(reader.serving_application(NAME, journal.anchor()).await.unwrap(), None);
    Arc::get_mut(&mut reader).unwrap().serving_cell = Some(cell);
    let selected = reader.serving_application(NAME, journal.anchor()).await.unwrap().unwrap();
    assert_eq!(selected, ServingApplication {
        binding, stream, minimum_head: Lsn(1), custody_cell: Some(cell), serving_epoch: 0, durability: Some(durability),
        handoff_fence: None, starting: None, funding_authority: None, funded_placement: None, portable_pages: false,
    });
    selected.require_commissioned_namespaces(Uuid::from_u128(1), [1; 32]).unwrap();
    assert!(selected.require_commissioned_namespaces(Uuid::from_u128(2), [1; 32]).is_err());
    assert!(selected.require_commissioned_namespaces(Uuid::from_u128(1), [2; 32]).is_err());
    assert!(reader.serving_application(NAME, &control.anchor()).await.is_err());
    let operation = Operation { predecessor: binding, operation_id: Uuid::new_v4() };
    let intent = Intent { operation, destination_cell: Some(cell), loss_policy: LossPolicy::Lossless };
    operator.begin_recovery(NAME, intent, None).await.unwrap();
    let source = recovery::PredecessorStream::Hosted(cell);
    assert!(operator.seal_signed_source(NAME, operation, &journal, source).await.is_err());
    operator.freeze_recovery(NAME, operation).await.unwrap();
    assert_eq!(reader.serving_application(NAME, journal.anchor()).await.unwrap(), None);
    let wrong_cell = recovery::PredecessorStream::Hosted(Uuid::new_v4());
    assert!(operator.seal_signed_source(NAME, operation, &journal, wrong_cell).await.is_err());

    let through = Lsn(2);
    journal.append(stream, Epoch(1), through, vec![Bytes::from_static(b"admitted before freeze")]).await.unwrap();
    let sealed = operator.seal_signed_source(NAME, operation, &journal, source).await.unwrap();
    assert!(matches!(sealed, Status::Pending { sealed_source: Some(cut), .. }
        if cut.stream == stream && cut.through == through));
    assert!(matches!(
        journal.append(stream, Epoch(1), Lsn(3), vec![Bytes::from_static(b"late")]).await,
        Err(JournalError::Fenced { .. }),
    ));
}

#[cfg(all(unix, feature = "backup-object-holds"))]
#[tokio::test]
async fn hosted_recovery_selects_one_genesis_and_retains_it_after_supersession() {
    use rtdb_stream_journal::testing::{Cluster, Options};

    const PRINCIPAL: &str = "urn:logkeeper:client:recovery-genesis";
    let control = Control::start().await;
    let source = Cluster::in_memory(Options::new([PRINCIPAL])).await.unwrap();
    let destination = Cluster::in_memory(Options::new([PRINCIPAL])).await.unwrap();
    let source = StreamJournal::for_cluster(&source, PRINCIPAL).unwrap();
    let destination = StreamJournal::for_cluster(&destination, PRINCIPAL).unwrap();
    let target_media = HostedDurability::new(destination.anchor(), Uuid::from_u128(2), [2; 32]).unwrap();
    let identity = Uuid::new_v4();
    let cell = Uuid::new_v4();
    let mut operator = control.authority(identity).await;
    Arc::get_mut(&mut operator).unwrap().serving_cell = Some(Uuid::new_v4());
    operator.prepare_hosted_application(NAME, Uuid::new_v4(), &source, HostedDurability::fixture(source.anchor())).await.unwrap();
    let predecessor = operator.binding(NAME).await.unwrap();
    let operation = Operation { predecessor, operation_id: Uuid::new_v4() };
    let intent = Intent { operation, destination_cell: Some(cell), loss_policy: LossPolicy::AcceptUnknownTail };
    assert!(matches!(operator.begin_recovery(NAME, intent, None).await.unwrap(), Status::Pending { candidate: None, .. }));
    operator.freeze_recovery(NAME, operation).await.unwrap();
    assert!(operator.prepare_hosted_destination(NAME, operation, &destination, target_media).await.is_err());

    let mut left = control.authority(identity).await;
    Arc::get_mut(&mut left).unwrap().serving_cell = Some(cell);
    let mut right = control.authority_as(PEER, identity).await;
    Arc::get_mut(&mut right).unwrap().serving_cell = Some(cell);
    assert!(left.prepare_hosted_destination(NAME, operation, &destination, HostedDurability::fixture(destination.anchor())).await.is_err());
    let (selected, retry) = tokio::join!(
        left.prepare_hosted_destination(NAME, operation, &destination, target_media),
        right.prepare_hosted_destination(NAME, operation, &destination, target_media),
    );
    let selected = selected.unwrap();
    assert_eq!(retry.unwrap(), selected);
    let incarnation = Uuid::from_u128(selected.stream.genesis.stream_id().0);
    assert!(matches!(left.recovery_status(NAME, operation).await.unwrap(), Status::Pending { candidate: Some(candidate), .. } if candidate == incarnation));
    assert!(left.prepare_hosted_destination(NAME, operation, &source, HostedDurability::fixture(source.anchor())).await.is_err());
    assert_eq!(destination.head(selected.stream.genesis.stream_id()).await, Err(JournalError::NotFound));

    let replacement = Operation { predecessor, operation_id: Uuid::new_v4() };
    left.begin_recovery(NAME, Intent { operation: replacement, ..intent }, Some(operation.operation_id)).await.unwrap();
    let newer = Operation { predecessor, operation_id: Uuid::new_v4() };
    left.begin_recovery(NAME, Intent { operation: newer, ..intent }, Some(replacement.operation_id)).await.unwrap();
    assert!(left.prepare_hosted_destination(NAME, operation, &destination, target_media).await.is_err());
    let reopened = control.authority(identity).await;
    assert_eq!(reopened.begin_recovery(NAME, intent, Some(newer.operation_id)).await.unwrap_err().code, "rtdb/activation-conflict");
    let settlement = reopened.require_custody_release(NAME, operation, Some(cell), incarnation).await.unwrap();
    assert!(matches!(settlement, recovery::CustodySettlement::Abandoned(Some(genesis)) if genesis == selected));
    assert!(reopened.require_custody_release(NAME, operation, Some(cell), Uuid::new_v4()).await.is_err());
}

fn manual_clock(micros: Arc<AtomicU64>, sampled: Arc<Notify>) -> Arc<ElapsedClock> {
    Arc::new(move || {
        let time = micros.load(Ordering::SeqCst);
        sampled.notify_one();
        Some(Duration::from_micros(time))
    })
}

#[tokio::test]
async fn a_retirement_fence_is_terminal_for_its_exact_binding() {
    use rtdb_stream_journal::{StreamJournal, testing::{Cluster, Options}};

    const APPLICATION: &str = "urn:logkeeper:client:retirement-binding";
    let control = Control::start().await;
    let application = Cluster::in_memory(Options::new([APPLICATION])).await.unwrap();
    let journal = StreamJournal::for_cluster(&application, APPLICATION).unwrap();
    let identity = Uuid::new_v4();
    let cell = Uuid::new_v4();
    let mut operator = control.authority(identity).await;
    Arc::get_mut(&mut operator).unwrap().serving_cell = Some(cell);
    let deployment = Uuid::new_v4();
    operator.prepare_hosted_application(NAME, deployment, &journal, HostedDurability::fixture(journal.anchor())).await.unwrap();
    let binding = operator.binding(NAME).await.unwrap();
    assert!(operator.serving_authority(NAME, binding).unwrap().acquire().await.is_ok());
    let epoch = NonZeroU64::new(7).unwrap();
    assert!(operator.schedule_retirement(NAME, binding.incarnation, epoch).await.is_err());
    let wrong_cell = control.authority_as(PEER, identity).await;
    assert!(wrong_cell.schedule_retirement(NAME, deployment, epoch).await.is_err());
    assert_eq!(operator.scheduled_retirement(NAME, deployment).await.unwrap(), None);
    assert_eq!(operator.schedule_retirement(NAME, deployment, epoch).await.unwrap(), epoch);
    drop(operator);

    let mut operator = control.authority_as(PEER, identity).await;
    Arc::get_mut(&mut operator).unwrap().serving_cell = Some(cell);
    let status = operator.status(NAME).await.unwrap();
    assert_eq!(status.binding, binding);
    assert!(status.grants_closed);
    assert_eq!(operator.scheduled_retirement(NAME, deployment).await.unwrap(), Some(epoch));
    let later = NonZeroU64::new(13).unwrap();
    assert_eq!(operator.schedule_retirement(NAME, deployment, later).await.unwrap(), epoch);
    assert_eq!(history(&operator, NAME).await.len(), 2);
    let intent = |predecessor| Intent {
        operation: Operation { predecessor, operation_id: Uuid::new_v4() },
        destination_cell: Some(cell),
        loss_policy: LossPolicy::AcceptUnknownTail,
    };
    assert_eq!(operator.begin_recovery(NAME, intent(binding), None).await.unwrap_err().code, "rtdb/activation-conflict");
    assert_eq!(operator.serving_authority(NAME, binding).unwrap().acquire().await.unwrap_err().code, "rtdb/activation-fenced");

    let recovering_deployment = Uuid::new_v4();
    operator.prepare_hosted_application("recovering", recovering_deployment, &journal, HostedDurability::fixture(journal.anchor())).await.unwrap();
    let recovering = operator.binding("recovering").await.unwrap();
    operator.begin_recovery("recovering", intent(recovering), None).await.unwrap();
    assert!(operator.schedule_retirement("recovering", recovering_deployment, epoch).await.is_err());
    let status = operator.status("recovering").await.unwrap();
    assert!(!status.grants_closed);
    assert_eq!(operator.scheduled_retirement("recovering", recovering_deployment).await.unwrap(), None);
}

/// Every record of a control stream, decoded, from position 1.
async fn history(authority: &ActivationAuthority, name: &str) -> Vec<State> {
    let stream = authority.control_stream(name).unwrap();
    let journal = &authority.shard(name).await.unwrap().journal;
    let head = journal.head(stream).await.unwrap();
    let page = journal
        .read(stream, Lsn(1), 1024, Duration::ZERO)
        .await
        .unwrap();
    assert_eq!(page.floor, Lsn(1), "a control stream is never trimmed");
    assert_eq!(page.head, head);
    page.records
        .iter()
        .enumerate()
        .map(|(index, (at, bytes))| {
            assert_eq!(at.0, index as u64 + 1, "contiguous");
            serde_json::from_slice(bytes).unwrap()
        })
        .collect()
}

#[tokio::test]
async fn commissioned_initial_grants_are_bound_to_the_hosted_cell() {
    use rtdb_stream_journal::{StreamJournal, testing::{Cluster, Options}};

    const APPLICATION: &str = "urn:logkeeper:client:hosted-grants";
    let control = Control::start().await;
    let application = Cluster::in_memory(Options::new([APPLICATION])).await.unwrap();
    let journal = StreamJournal::for_cluster(&application, APPLICATION).unwrap();
    let cell = Uuid::new_v4();
    let identity = Uuid::new_v4();
    let deployment = Uuid::new_v4();
    let mut authority = control.authority(identity).await;
    Arc::get_mut(&mut authority).unwrap().serving_cell = Some(cell);
    let prepared = authority.prepare_hosted_application(NAME, deployment, &journal, HostedDurability::fixture(journal.anchor())).await.unwrap();
    assert_eq!(authority.prepare_hosted_application(NAME, deployment, &journal, HostedDurability::fixture(journal.anchor())).await.unwrap(), prepared);
    let status = authority.status(NAME).await.unwrap();
    assert_eq!(status.destination_cell, Some(cell));
    let incarnation = status.binding.incarnation;
    assert!(authority.bootstrap(NAME, incarnation).await.is_err());
    assert!(authority.serving_authority(NAME, status.binding).unwrap().acquire().await.is_ok());

    drop(authority);
    let peer = control.authority_as(PEER, identity).await;
    assert_eq!(peer.status(NAME).await.unwrap().destination_cell, Some(cell));
    assert!(peer.serving_authority(NAME, status.binding).unwrap().acquire().await.is_err());
}

#[tokio::test]
async fn hosted_disposal_fences_recovery_and_retains_the_exact_terminal_on_restart() {
    let files = tempfile::tempdir().unwrap();
    let path = files.path().join("authority");
    let cell = Uuid::new_v4();
    let identity = Uuid::new_v4();
    let incarnation = Uuid::new_v4();
    let mut authority = ActivationAuthority::open_local(&path, identity).await.unwrap();
    Arc::get_mut(&mut authority).unwrap().serving_cell = Some(cell);
    let epoch = NonZeroU64::new(2).unwrap();
    let binding = Binding { incarnation, revision: 1 };
    assert_eq!(authority.schedule_retirement(NAME, incarnation, epoch).await.unwrap(), epoch);
    assert_eq!(authority.schedule_retirement(NAME, incarnation, NonZeroU64::new(3).unwrap()).await.unwrap(), epoch);
    assert!(authority.schedule_retirement(NAME, Uuid::new_v4(), epoch).await.is_err());
    assert!(authority.serving_authority(NAME, binding).unwrap().acquire().await.is_err());
    let operation = recovery::Operation { predecessor: binding, operation_id: Uuid::new_v4() };
    assert!(authority.begin_recovery(NAME, recovery::Intent {
        operation, destination_cell: Some(cell), loss_policy: recovery::LossPolicy::AcceptUnknownTail,
    }, None).await.is_err());
    let (_, record) = authority.read(NAME).await.unwrap();
    let wire = serde_json::to_value(record.unwrap()).unwrap();
    assert_eq!(wire["retirement_epoch"], 2);
    assert!(wire.get("retirement_plan").is_none());
    let pending: State = serde_json::from_value(wire).unwrap();
    assert_eq!(pending.retirement.unwrap().epoch, epoch);
    assert!(pending.retirement.unwrap().plan.is_none());

    let plan = HostedDisposalPlan::Uncommissioned { stream: None };
    authority.authorize_uncommissioned_disposal(NAME, incarnation, None).await.unwrap();
    drop(authority);

    let mut authority = ActivationAuthority::open_local(&path, identity).await.unwrap();
    Arc::get_mut(&mut authority).unwrap().serving_cell = Some(cell);
    assert_eq!(authority.scheduled_retirement(NAME, incarnation).await.unwrap(), Some(epoch));
    assert_eq!(authority.read(NAME).await.unwrap().1.unwrap().retirement.unwrap().plan, Some(plan));
    assert!(authority.authorize_uncommissioned_disposal(NAME, incarnation, Some(StreamId(1))).await.is_err());
    assert_eq!(authority.read(NAME).await.unwrap().1.unwrap().retirement.unwrap().plan, Some(plan));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn bootstrap_binds_the_control_stream_once_and_is_idempotent() {
    let control = Control::start().await;
    let identity = Uuid::new_v4();
    let operator = control.authority(identity).await;
    let incarnation = Uuid::new_v4();

    let binding = operator.bootstrap(NAME, incarnation).await.unwrap();
    assert_eq!(
        binding,
        Binding {
            incarnation,
            revision: 1
        }
    );
    let stream = operator.control_stream(NAME).unwrap();
    assert_eq!(operator.shard(NAME).await.unwrap().journal.head(stream).await.unwrap(), Lsn(1));

    // The same bootstrap, by this operator or a racing one, finds its work done.
    let peer = control.authority_as(PEER, identity).await;
    assert_eq!(
        operator.bootstrap(NAME, incarnation).await.unwrap(),
        binding
    );
    assert_eq!(peer.bootstrap(NAME, incarnation).await.unwrap(), binding);
    assert_eq!(
        peer.control_stream(NAME).unwrap(),
        stream,
        "one binding wins"
    );
    assert_eq!(
        operator.shard(NAME).await.unwrap().journal.head(stream).await.unwrap(),
        Lsn(1),
        "no second record"
    );

    // Another incarnation is refused, and changes nothing.
    assert_eq!(
        operator
            .bootstrap(NAME, Uuid::new_v4())
            .await
            .unwrap_err()
            .code,
        "rtdb/activation-conflict"
    );
    assert_eq!(operator.shard(NAME).await.unwrap().journal.head(stream).await.unwrap(), Lsn(1));

    // Racing first bootstraps of a new database agree on one stream and one record.
    let (a, b) = (
        control.authority(identity).await,
        control.authority_as(PEER, identity).await,
    );
    let first = Uuid::new_v4();
    let (from_a, from_b) = tokio::join!(a.bootstrap("racing", first), b.bootstrap("racing", first));
    assert_eq!(from_a.unwrap(), from_b.unwrap());
    assert_eq!(history(&a, "racing").await.len(), 1);
    assert_eq!(
        a.control_stream("racing").unwrap(),
        b.control_stream("racing").unwrap()
    );
    assert_ne!(a.control_stream("racing").unwrap(), stream);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_operators_racing_change_produce_one_append_per_position() {
    let control = Control::start().await;
    let identity = Uuid::new_v4();
    let (first, second) = (
        control.authority(identity).await,
        control.authority_as(PEER, identity).await,
    );
    first.bootstrap(NAME, Uuid::new_v4()).await.unwrap();

    let changes_count = 6;
    let changes = (0..changes_count).map(|index| {
        let operator = if index % 2 == 0 {
            first.clone()
        } else {
            second.clone()
        };
        tokio::spawn(async move {
            operator
                .change(NAME, |state| {
                    let mut next = state.unwrap().clone();
                    next.grants_closed = !next.grants_closed;
                    Ok(Some(next))
                })
                .await
        })
    });
    for change in changes {
        change.await.unwrap().unwrap();
    }

    let states = history(&first, NAME).await;
    assert_eq!(
        states.len(),
        1 + changes_count,
        "one append per change, one change per position"
    );
    for (before, after) in states.iter().zip(&states[1..]) {
        assert_eq!(after.grants_closed, !before.grants_closed);
    }
    assert!(!states.last().unwrap().grants_closed);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_crash_between_seal_and_append_is_resealed_by_the_next_change() {
    let control = Control::start().await;
    let identity = Uuid::new_v4();
    let operator = control.authority(identity).await;
    operator.bootstrap(NAME, Uuid::new_v4()).await.unwrap();
    let stream = operator.control_stream(NAME).unwrap();
    let head = operator.shard(NAME).await.unwrap().journal.head(stream).await.unwrap();

    // An operator sealed the next epoch and crashed before its append.
    let crashed = control.journal(PEER);
    let crashed_epoch = Epoch(operator.shard(NAME).await.unwrap().epoch_hint(stream).0 + 1);
    assert_eq!(crashed.seal(stream, crashed_epoch).await, Ok(head));
    assert!(matches!(
        operator.shard(NAME).await.unwrap()
            .journal
            .append(
                stream,
                operator.shard(NAME).await.unwrap().epoch_hint(stream),
                Lsn(head.0 + 1),
                vec![Bytes::from_static(b"{}")]
            )
            .await,
        Err(JournalError::Fenced { .. })
    ));
    assert_eq!(
        operator.shard(NAME).await.unwrap().journal.head(stream).await.unwrap(),
        head,
        "the crashed change committed nothing"
    );

    // A fresh operator knows no epoch. Its change finds the seal and seals above it.
    let fresh = control.authority_as(PEER, identity).await;
    assert_eq!(fresh.shard(NAME).await.unwrap().epoch_hint(stream), Epoch(0));
    let binding = fresh.status(NAME).await.unwrap().binding;
    fresh.close_grants(NAME, binding).await.unwrap();
    assert!(fresh.shard(NAME).await.unwrap().epoch_hint(stream) > crashed_epoch);
    assert_eq!(fresh.shard(NAME).await.unwrap().journal.head(stream).await.unwrap(), Lsn(head.0 + 1));
    assert!(fresh.status(NAME).await.unwrap().grants_closed);

    // The operator whose epoch was taken over re-seals on its next change too.
    let intent = Intent {
        operation: Operation { predecessor: binding, operation_id: Uuid::new_v4() },
        destination_cell: None,
        loss_policy: LossPolicy::AcceptUnknownTail,
    };
    let status = operator.begin_recovery(NAME, intent, None).await.unwrap();
    assert!(matches!(status, Status::Pending { intent: recorded, .. } if recorded == intent));
    assert_eq!(
        operator.shard(NAME).await.unwrap().journal.head(stream).await.unwrap(),
        Lsn(head.0 + 2)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn archived_publication_reads_the_control_history() {
    let control = Control::start().await;
    let identity = Uuid::new_v4();
    let authority = testing::fast(control.authority(identity).await);
    let first = authority.bootstrap(NAME, Uuid::new_v4()).await.unwrap();
    assert!(
        authority
            .archived_publication(NAME, first)
            .await
            .unwrap()
            .is_none()
    );

    let second = testing::recover(&authority, NAME, first, 5).await;
    let third = testing::recover(&authority, NAME, second, 9).await;
    assert_eq!((second.revision, third.revision), (2, 3));
    let reopened = control.authority(identity).await;
    assert_eq!(reopened.history_id(NAME, third).await.unwrap().uuid(), third.incarnation);
    let stream = reopened.control_stream(NAME).unwrap();
    let (head, state) = reopened.read(NAME).await.unwrap();
    let state = state.unwrap();
    assert!(reopened.retired_incarnation(NAME, stream, head, &state, first.incarnation).await.unwrap());
    assert!(reopened.retired_incarnation(NAME, stream, head, &state, second.incarnation).await.unwrap());
    assert!(!reopened.retired_incarnation(NAME, stream, head, &state, third.incarnation).await.unwrap());
    let original = Basis::new(*first.incarnation.as_bytes(), 5);
    assert_eq!(reopened.translate_read_floor(NAME, third, original).await.unwrap(),
        Basis::new(*third.incarnation.as_bytes(), original.position()));
    assert_eq!(reopened.translate_exact_basis(NAME, third, original).await.unwrap_err().code,
        "rtdb/basis-history-replaced");
    assert_eq!(reopened.translate_read_floor(NAME, third, Basis::new(*first.incarnation.as_bytes(), 6))
        .await.unwrap_err().code, "rtdb/basis-unavailable");
    let reused = Binding { incarnation: first.incarnation, revision: third.revision + 1 };
    let attempted = reopened.change(NAME, |state| {
        let state = state.unwrap();
        let mut publication = state.publication.clone().unwrap();
        publication.predecessor = third;
        publication.signed_segment.predecessor = third;
        publication.signed_segment.successor = reused;
        Ok(Some(reopened.install_binding(state, &publication, reused.incarnation)?))
    }).await;
    assert_eq!(attempted.unwrap_err().code, "rtdb/activation-conflict");

    // The state holds the latest publication, and the history holds the others.
    let first_publication = authority
        .archived_publication(NAME, first)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        (
            first_publication.predecessor,
            first_publication.operation.is_nil()
        ),
        (first, false)
    );
    assert_eq!(
        first_publication.signed_segment.successor,
        second
    );
    let second_publication = authority
        .archived_publication(NAME, second)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        second_publication.signed_segment.successor,
        third
    );
    assert!(matches!(
        authority.recovery_status_for_predecessor(NAME, first).await.unwrap(),
        Status::Published { binding, .. } if binding == second
    ));
    let first_operation = Operation { predecessor: first, operation_id: first_publication.operation };
    assert!(matches!(
        authority.recovery_status(NAME, first_operation).await.unwrap(),
        Status::Published { binding, intent, .. } if binding == second && intent.operation == first_operation
    ));
    let different_operation = Operation { operation_id: Uuid::new_v4(), ..first_operation };
    assert_eq!(authority.recovery_status(NAME, different_operation).await.unwrap_err().code, "rtdb/activation-conflict");
    let different_predecessor = Binding { incarnation: Uuid::new_v4(), ..first };
    assert!(authority.archived_publication(NAME, different_predecessor).await.unwrap().is_none());
    assert!(
        authority
            .archived_publication(
                NAME,
                Binding {
                    incarnation: Uuid::new_v4(),
                    revision: 7
                }
            )
            .await
            .unwrap()
            .is_none()
    );

    // Nothing was trimmed: the first record is still the bootstrap, and each
    // revision's publication is at the position of the record that published it.
    let states = history(&authority, NAME).await;
    assert_eq!(states[0].binding, first);
    assert!(states[0].publication.is_none());
    let published = states
        .iter()
        .position(|state| state.binding == second)
        .unwrap();
    assert_eq!(
        states[published].publication.as_ref(),
        Some(&first_publication)
    );
    assert_eq!(states[published - 1].binding, first);
    assert!(states.iter().any(|state| state.binding == third));

    // Its proof is the inclusion of that record's own position, whatever
    // follows it, and verifies against the control stream and journal anchor.
    let (proof_stream, proof) = authority.lineage_publication_proof(NAME, first).await.unwrap();
    let stream = authority.control_stream(NAME).unwrap();
    let anchor = control.anchor();
    let leaf = proof.control_inclusion.verify(&anchor).unwrap();
    assert_eq!(proof_stream, stream);
    assert_eq!(leaf.stream, stream);
    assert_eq!(leaf.at.0 as usize, published + 1);
    assert_eq!(leaf.payload_sha256, <[u8; 32]>::from(Sha256::digest(&proof.control_record)));
    let state: State = serde_json::from_slice(&proof.control_record).unwrap();
    assert_eq!(state.publication.as_ref(), Some(&first_publication));
    assert_eq!(state.publication.unwrap().signed_segment.source.through, Lsn(5));
    assert!(proof.control_inclusion.verify(&Control::start().await.anchor()).is_err());

    let (later_stream, later) = authority.lineage_publication_proof(NAME, second).await.unwrap();
    assert_eq!(later_stream, stream);
    let leaf = later.control_inclusion.verify(&anchor).unwrap();
    assert_eq!(leaf.payload_sha256, <[u8; 32]>::from(Sha256::digest(&later.control_record)));
    let state: State = serde_json::from_slice(&later.control_record).unwrap();
    assert_eq!(state.publication.as_ref(), Some(&second_publication));
    let segment = state.publication.unwrap().signed_segment;
    assert_eq!((segment.predecessor, segment.successor, segment.source.through), (second, third, Lsn(9)));
    assert_eq!(segment.previous, Some(first_publication.signed_segment.digest()));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn grants_renew_until_closed_and_a_reader_cannot_change_them() {
    let control = Control::start().await;
    let identity = Uuid::new_v4();
    let operator = control.authority(identity).await;
    let incarnation = Uuid::new_v4();
    let binding = operator.bootstrap(NAME, incarnation).await.unwrap();
    let stream = operator.control_stream(NAME).unwrap();

    let serving = operator.serving_authority(NAME, binding).unwrap();
    serving.acquire().await.unwrap().check().unwrap();
    serving.acquire().await.unwrap().check().unwrap();
    assert_eq!(
        operator.shard(NAME).await.unwrap().journal.head(stream).await.unwrap(),
        Lsn(1),
        "a grant renews without writing"
    );
    assert_eq!(
        operator
            .serving_authority(NAME, Binding { incarnation: Uuid::new_v4(), ..binding })
            .unwrap()
            .acquire()
            .await
            .unwrap_err()
            .code,
        "rtdb/activation-fenced"
    );

    // A reader of the same streams sees the same state and cannot change it.
    let reader = control.reader(identity).await;
    assert_eq!(reader.binding(NAME).await.unwrap(), binding);
    reader
        .serving_authority(NAME, binding)
        .unwrap()
        .acquire()
        .await
        .unwrap();
    for refused in [
        reader.bootstrap(NAME, incarnation).await.map(drop),
        reader.close_grants(NAME, binding).await,
    ] {
        assert_eq!(refused.unwrap_err().code, "rtdb/activation-operator");
    }
    assert!(!operator.status(NAME).await.unwrap().grants_closed);

    operator.close_grants(NAME, binding).await.unwrap();
    operator.close_grants(NAME, binding).await.unwrap();
    assert_eq!(
        operator.shard(NAME).await.unwrap().journal.head(stream).await.unwrap(),
        Lsn(2),
        "closing twice is one change"
    );
    assert!(reader.status(NAME).await.unwrap().grants_closed);
    assert_eq!(
        operator
            .serving_authority(NAME, binding)
            .unwrap()
            .acquire()
            .await
            .unwrap_err()
            .code,
        "rtdb/activation-fenced"
    );
    // The permit issued before the close stays good for its window.
    serving.acquire().await.unwrap().check().unwrap();

    // Closing for a stale binding is refused.
    let stale = Binding {
        revision: 9,
        ..binding
    };
    assert_eq!(
        operator.close_grants(NAME, stale).await.unwrap_err().code,
        "rtdb/activation-conflict"
    );
}

struct MeasuredJournal {
    journal: FaultJournal<StreamJournal>,
    payload_bytes: AtomicU64,
}

impl Journal for MeasuredJournal {
    fn create(&self, genesis: Genesis) -> BoxFuture<'_, rtdb_stream_journal::Result<StreamId>> {
        self.journal.create(genesis)
    }

    fn seal(
        &self,
        stream: StreamId,
        epoch: Epoch,
    ) -> BoxFuture<'_, rtdb_stream_journal::Result<Lsn>> {
        self.journal.seal(stream, epoch)
    }

    fn append(
        &self,
        stream: StreamId,
        epoch: Epoch,
        at: Lsn,
        records: Vec<Bytes>,
    ) -> BoxFuture<'_, rtdb_stream_journal::Result<Lsn>> {
        self.journal.append(stream, epoch, at, records)
    }

    fn read(
        &self,
        stream: StreamId,
        from: Lsn,
        max: usize,
        wait: Duration,
    ) -> BoxFuture<'_, rtdb_stream_journal::Result<Page>> {
        Box::pin(async move {
            let page = self.journal.read(stream, from, max, wait).await?;
            let bytes = page
                .records
                .iter()
                .map(|(_, record)| record.len() as u64)
                .sum();
            self.payload_bytes.fetch_add(bytes, Ordering::Relaxed);
            Ok(page)
        })
    }

    fn head(&self, stream: StreamId) -> BoxFuture<'_, rtdb_stream_journal::Result<Lsn>> {
        self.journal.head(stream)
    }

    fn trim(
        &self,
        stream: StreamId,
        epoch: Epoch,
        through: Lsn,
    ) -> BoxFuture<'_, rtdb_stream_journal::Result<()>> {
        self.journal.trim(stream, epoch, through)
    }

    fn delete(&self, stream: StreamId) -> BoxFuture<'_, rtdb_stream_journal::Result<()>> {
        self.journal.delete(stream)
    }
}

impl ControlJournal for MeasuredJournal {
    fn open_keyed(&self, key: rtdb_stream_journal::StreamKey) -> BoxFuture<'_, rtdb_stream_journal::Result<StreamId>> {
        self.journal.inner().open_keyed(key)
    }

    fn inclusion(
        &self,
        stream: StreamId,
        at: Lsn,
        size: Lsn,
    ) -> BoxFuture<'_, rtdb_stream_journal::Result<Option<HistoryInclusion>>> {
        ControlJournal::inclusion(self.journal.inner().as_ref(), stream, at, size)
    }

    fn anchor(&self) -> Option<&JournalTrustAnchor> {
        Some(self.journal.inner().anchor())
    }
}

#[tokio::test]
async fn bootstrap_rereads_after_a_transient_head_seal_and_lost_append_reply() {
    let control = Control::start().await;
    let identity = Uuid::new_v4();
    let journal = Arc::new(MeasuredJournal {
        journal: FaultJournal::new(control.journal(OPERATOR)),
        payload_bytes: AtomicU64::new(0),
    });
    let root = control.namespace();
    let operator = ActivationAuthority::with_access(journal.clone(), root.stream_id(), root, identity, Access::Operator)
        .await.unwrap();
    journal.journal.inject(Call::Head, Fault::Unavailable);
    journal.journal.inject(Call::Seal, Fault::Unavailable);
    journal.journal.inject(Call::Append, Fault::DropReply);
    let incarnation = Uuid::new_v4();
    assert_eq!(operator.bootstrap(NAME, incarnation).await.unwrap(), Binding { incarnation, revision: 1 });
    assert_eq!(journal.journal.calls(Call::Append), 1);
    assert_eq!(history(&operator, NAME).await.len(), 1);
}

#[tokio::test]
async fn activation_renewal_reuses_payload_only_after_fresh_head_and_retention_reads() {
    let control = Control::start().await;
    let identity = Uuid::new_v4();
    let operator = control.authority(identity).await;
    let incarnation = Uuid::new_v4();
    let binding = operator.bootstrap(NAME, incarnation).await.unwrap();
    let journal = Arc::new(MeasuredJournal {
        journal: FaultJournal::new(control.journal(PEER)),
        payload_bytes: AtomicU64::new(0),
    });
    let root = control.namespace();
    let mut reader = ActivationAuthority::with_access(
        journal.clone(),
        root.stream_id(),
        root,
        identity,
        Access::Reader,
    )
    .await
    .unwrap();
    let micros = Arc::new(AtomicU64::new(0));
    Arc::get_mut(&mut reader).unwrap().clock =
        manual_clock(micros.clone(), Arc::new(Notify::new()));
    assert_eq!(reader.control_stream(NAME).unwrap(), operator.control_stream(NAME).unwrap());
    assert_eq!(journal.journal.calls(Call::Head), 0);
    assert_eq!(journal.journal.calls(Call::Read), 0);
    let heads = journal.journal.calls(Call::Head);
    let reads = journal.journal.calls(Call::Read);
    let bytes = journal.payload_bytes.load(Ordering::Relaxed);

    let serving = reader.serving_authority(NAME, binding).unwrap();
    let old_permit = serving.acquire().await.unwrap();
    let cold_bytes = journal.payload_bytes.load(Ordering::Relaxed);
    assert!(cold_bytes > bytes);
    assert_eq!(journal.journal.calls(Call::Head), heads + 1);
    assert_eq!(journal.journal.calls(Call::Read), reads + 1);

    micros.store(
        (HOLDER_WINDOW - RENEW_AHEAD).as_micros() as u64,
        Ordering::SeqCst,
    );
    let renewed = tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let permit = serving.acquire().await.unwrap();
            if permit.remaining().unwrap() == HOLDER_WINDOW {
                break permit;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    assert_eq!(old_permit.remaining().unwrap(), RENEW_AHEAD);
    assert_eq!(journal.journal.calls(Call::Head), heads + 2);
    assert_eq!(journal.journal.calls(Call::Read), reads + 2);
    assert_eq!(journal.payload_bytes.load(Ordering::Relaxed), cold_bytes);

    micros.fetch_add(HOLDER_WINDOW.as_micros() as u64, Ordering::SeqCst);
    assert!(renewed.check().is_err());
    journal.journal.inject(Call::Head, Fault::Unavailable);
    assert_eq!(
        serving.acquire().await.unwrap_err().code,
        "rtdb/activation-unavailable"
    );
    assert_eq!(journal.journal.calls(Call::Read), reads + 2);
    journal.journal.inject(Call::Read, Fault::Unavailable);
    assert_eq!(
        serving.acquire().await.unwrap_err().code,
        "rtdb/activation-unavailable"
    );
}

#[tokio::test]
async fn activation_renewal_rechecks_closed_grants_and_a_successor_revision() {
    let control = Control::start().await;
    let identity = Uuid::new_v4();
    let operator = testing::fast(control.authority(identity).await);
    let mut reader = control.reader(identity).await;
    let micros = Arc::new(AtomicU64::new(0));
    Arc::get_mut(&mut reader).unwrap().clock =
        manual_clock(micros.clone(), Arc::new(Notify::new()));

    let initial = operator.bootstrap(NAME, Uuid::new_v4()).await.unwrap();
    let serving = reader.serving_authority(NAME, initial).unwrap();
    let old_permit = serving.acquire().await.unwrap();
    let other_residence = reader.serving_authority(NAME, initial).unwrap();
    other_residence.acquire().await.unwrap();
    operator.close_grants(NAME, initial).await.unwrap();
    assert_eq!(operator.binding(NAME).await.unwrap(), initial);
    old_permit.check().unwrap();
    micros.store(HOLDER_WINDOW.as_micros() as u64, Ordering::SeqCst);
    assert!(old_permit.check().is_err());
    assert_eq!(
        serving.acquire().await.unwrap_err().code,
        "rtdb/activation-fenced"
    );

    let successor = testing::recover(&operator, NAME, initial, 3).await;
    assert_eq!(successor.revision, initial.revision + 1);
    assert_eq!(
        other_residence.acquire().await.unwrap_err().code,
        "rtdb/activation-fenced"
    );
    reader
        .serving_authority(NAME, successor)
        .unwrap()
        .acquire()
        .await
        .unwrap();
}

#[tokio::test]
async fn activation_refuses_an_unsigned_revision_for_the_same_incarnation() {
    let control = Control::start().await;
    let identity = Uuid::new_v4();
    let operator = control.authority(identity).await;
    let mut reader = control.reader(identity).await;
    let micros = Arc::new(AtomicU64::new(0));
    Arc::get_mut(&mut reader).unwrap().clock =
        manual_clock(micros.clone(), Arc::new(Notify::new()));

    let original = operator.bootstrap(NAME, Uuid::new_v4()).await.unwrap();
    let serving = reader.serving_authority(NAME, original).unwrap();
    let old_grant = serving.acquire().await.unwrap();
    operator.close_grants(NAME, original).await.unwrap();
    micros.store(clock::DRAIN_WINDOW.as_micros() as u64, Ordering::SeqCst);
    assert!(old_grant.check().is_err());

    let next = Binding { revision: original.revision + 1, ..original };
    let error = operator.change(NAME, |state| {
        let mut state = state.unwrap().clone();
        assert!(state.grants_closed);
        state.binding = next;
        state.grants_closed = false;
        Ok(Some(state))
    }).await.unwrap_err();

    assert_eq!(error.code, "rtdb/activation-state");
    assert_eq!(operator.binding(NAME).await.unwrap(), original);
    assert_eq!(serving.acquire().await.unwrap_err().code, "rtdb/activation-fenced");
}

#[tokio::test]
async fn activation_renewal_refuses_a_trimmed_head_at_the_same_position() {
    let directory = tempfile::tempdir().unwrap();
    let mut operator =
        ActivationAuthority::open_local(&directory.path().join("activation"), Uuid::new_v4())
            .await
            .unwrap();
    let micros = Arc::new(AtomicU64::new(0));
    Arc::get_mut(&mut operator).unwrap().clock =
        manual_clock(micros.clone(), Arc::new(Notify::new()));
    let initial = operator.bootstrap(NAME, Uuid::new_v4()).await.unwrap();
    let serving = operator
        .serving_authority(NAME, initial)
        .unwrap();
    serving.acquire().await.unwrap();

    let stream = operator.control_stream(NAME).unwrap();
    let epoch = operator.shard(NAME).await.unwrap().epoch_hint(stream);
    let head = operator.shard(NAME).await.unwrap().journal.head(stream).await.unwrap();
    operator.shard(NAME).await.unwrap().journal.trim(stream, epoch, head).await.unwrap();
    assert_eq!(operator.shard(NAME).await.unwrap().journal.head(stream).await.unwrap(), head);
    micros.store(HOLDER_WINDOW.as_micros() as u64, Ordering::SeqCst);
    assert_eq!(
        serving.acquire().await.unwrap_err().code,
        "rtdb/activation-state"
    );
}

#[test]
fn a_record_has_one_version() {
    let state = State::initial(Uuid::new_v4(), None);
    let recorded = serde_json::to_value(&state).unwrap();
    assert_eq!(recorded["version"], ACTIVATION_RECORD_VERSION);
    assert_eq!(
        serde_json::from_value::<State>(recorded.clone()).unwrap(),
        state
    );
    for (field, value) in [
        ("version", serde_json::json!(2)),
        ("lineage_base_version", serde_json::json!(2)),
        ("funded", serde_json::json!({})),
    ] {
        let mut other = recorded.clone();
        other[field] = value;
        assert!(serde_json::from_value::<State>(other).is_err(), "{field}");
    }
}

#[test]
fn custody_only_rises() {
    assert!(Custody::Unused < Custody::Intent && Custody::Intent < Custody::Journal);
    assert!(Custody::Journal < Custody::Hosted);
    let mut state = State::initial(Uuid::new_v4(), None);
    state.custody = Custody::Journal;
    let recorded = serde_json::to_value(&state).unwrap();
    assert_eq!(recorded["custody"], "journal");
    assert_eq!(serde_json::from_value::<State>(recorded).unwrap(), state);
    assert!(
        serde_json::to_value(State::initial(Uuid::new_v4(), None))
            .unwrap()
            .get("custody")
            .is_none()
    );
}

#[tokio::test]
async fn recovery_grant_drain_survives_restart_only_after_commit() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("activation");
    let micros = Arc::new(AtomicU64::new(1_000_000));
    let sampled = Arc::new(Notify::new());
    let identity = Uuid::new_v4();
    let mut authority = ActivationAuthority::open_local(&path, identity)
        .await
        .unwrap();
    Arc::get_mut(&mut authority).unwrap().clock = manual_clock(micros.clone(), sampled.clone());
    let predecessor = Uuid::new_v4();
    let incumbent = authority.bootstrap(NAME, predecessor).await.unwrap();
    let serving = authority.serving_authority(NAME, incumbent).unwrap();
    let old_grant = serving.acquire().await.unwrap();
    let stream = authority.control_stream(NAME).unwrap();
    assert_eq!(authority.shard(NAME).await.unwrap().journal.head(stream).await.unwrap(), Lsn(1));

    let operation = Operation {
        predecessor: incumbent,
        operation_id: Uuid::new_v4(),
    };
    let intent = Intent {
        operation,
        destination_cell: None,
        loss_policy: LossPolicy::AcceptUnknownTail,
    };
    let Status::Pending {
        candidate: Some(successor),
        ..
    } = authority.begin_recovery(NAME, intent, None).await.unwrap()
    else {
        panic!("expected a pending recovery")
    };
    assert_eq!(
        successor,
        authority
            .successor_incarnation(NAME, incumbent, operation.operation_id)
            .unwrap()
    );
    authority
        .record_recovery_installation(
            NAME,
            operation,
            testing::installed(&authority, NAME, incumbent, successor, 3),
        )
        .await
        .unwrap();
    assert_eq!(
        authority
            .serving_authority(NAME, Binding { incarnation: successor, revision: incumbent.revision + 1 })
            .unwrap()
            .acquire()
            .await
            .unwrap_err()
            .code,
        "rtdb/activation-fenced"
    );
    authority.freeze_recovery(NAME, operation).await.unwrap();
    assert_eq!(
        authority
            .serving_authority(NAME, incumbent)
            .unwrap()
            .acquire()
            .await
            .unwrap_err()
            .code,
        "rtdb/activation-fenced"
    );
    old_grant.check().unwrap();

    let started = Arc::new(Notify::new());
    let first_clock = manual_clock(micros.clone(), started.clone());
    drop(serving);
    Arc::get_mut(&mut authority).unwrap().clock = first_clock;
    let publishing = {
        let authority = authority.clone();
        tokio::spawn(async move { authority.publish_recovery(NAME, operation).await })
    };
    started.notified().await;
    let holder_end = 1_000_000 + u64::try_from(HOLDER_WINDOW.as_micros()).unwrap();
    micros.store(holder_end - 1, Ordering::SeqCst);
    old_grant.check().unwrap();
    micros.store(holder_end, Ordering::SeqCst);
    assert_eq!(
        old_grant.check().unwrap_err().code,
        "rtdb/activation-fenced"
    );
    assert_eq!(authority.binding(NAME).await.unwrap(), incumbent);
    assert!(!publishing.is_finished());
    publishing.abort();
    assert!(publishing.await.unwrap_err().is_cancelled());
    drop(authority);

    let started = Arc::new(Notify::new());
    let mut authority = ActivationAuthority::open_local(&path, identity)
        .await
        .unwrap();
    Arc::get_mut(&mut authority).unwrap().clock = manual_clock(micros.clone(), started.clone());
    let restarted = {
        let authority = authority.clone();
        tokio::spawn(async move { authority.wait_recovery_grants_drained(NAME, operation).await })
    };
    started.notified().await;
    let drain = u64::try_from(clock::DRAIN_WINDOW.as_micros()).unwrap();
    micros.store(holder_end + drain - 1, Ordering::SeqCst);
    assert_eq!(authority.binding(NAME).await.unwrap(), incumbent);
    assert!(!restarted.is_finished());
    micros.store(holder_end + drain, Ordering::SeqCst);
    tokio::time::timeout(Duration::from_secs(1), restarted)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(authority.binding(NAME).await.unwrap(), incumbent);
    drop(authority);

    let mut authority = ActivationAuthority::open_local(&path, identity).await.unwrap();
    Arc::get_mut(&mut authority).unwrap().clock = Arc::new(|| None);
    let Status::Published { binding: active, .. } = authority.publish_recovery(NAME, operation).await.unwrap() else {
        panic!("expected a published recovery")
    };
    assert_eq!(
        active,
        Binding {
            incarnation: successor,
            revision: 2
        }
    );
    let Status::Published { binding: again, .. } =
        authority.publish_recovery(NAME, operation).await.unwrap()
    else {
        panic!("expected the published recovery again")
    };
    assert_eq!(again, active);
    assert_eq!(
        authority
            .close_grants(NAME, incumbent)
            .await
            .unwrap_err()
            .code,
        "rtdb/activation-conflict"
    );
    Arc::get_mut(&mut authority).unwrap().clock = manual_clock(micros, Arc::new(Notify::new()));
    authority
        .serving_authority(NAME, active)
        .unwrap()
        .acquire()
        .await
        .unwrap();
}

#[tokio::test]
async fn recovery_grant_drain_is_scoped_to_the_exact_operation() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("activation");
    let identity = Uuid::new_v4();
    let mut authority = ActivationAuthority::open_local(&path, identity).await.unwrap();
    let predecessor = authority.bootstrap(NAME, Uuid::new_v4()).await.unwrap();
    let first = Operation { predecessor, operation_id: Uuid::new_v4() };
    let intent = Intent { operation: first, destination_cell: None, loss_policy: LossPolicy::AcceptUnknownTail };
    authority.begin_recovery(NAME, intent, None).await.unwrap();
    assert_eq!(authority.wait_recovery_grants_drained(NAME, first).await.unwrap_err().code, "rtdb/activation-conflict");
    authority.freeze_recovery(NAME, first).await.unwrap();

    let started = Arc::new(Notify::new());
    let micros = Arc::new(AtomicU64::new(0));
    Arc::get_mut(&mut authority).unwrap().clock = manual_clock(micros.clone(), started.clone());
    let draining = {
        let authority = authority.clone();
        tokio::spawn(async move { authority.wait_recovery_grants_drained(NAME, first).await })
    };
    started.notified().await;
    micros.store(clock::DRAIN_WINDOW.as_micros() as u64, Ordering::SeqCst);
    tokio::time::timeout(Duration::from_secs(1), draining).await.unwrap().unwrap().unwrap();

    let second = Operation { predecessor, operation_id: Uuid::new_v4() };
    let Status::Pending { candidate: Some(successor), .. } = authority.begin_recovery(
        NAME, Intent { operation: second, ..intent }, Some(first.operation_id),
    ).await.unwrap() else { panic!("expected a pending recovery") };
    authority.record_recovery_installation(
        NAME, second, testing::installed(&authority, NAME, predecessor, successor, 3),
    ).await.unwrap();
    Arc::get_mut(&mut authority).unwrap().clock = Arc::new(|| None);
    assert_eq!(authority.wait_recovery_grants_drained(NAME, first).await.unwrap_err().code, "rtdb/activation-conflict");
    assert_eq!(authority.publish_recovery(NAME, second).await.unwrap_err().code, "rtdb/activation-clock");
    assert_eq!(authority.binding(NAME).await.unwrap(), predecessor);
}

#[tokio::test]
async fn a_delayed_renewal_cannot_refresh_its_request_timestamp() {
    let directory = tempfile::tempdir().unwrap();
    let mut authority =
        ActivationAuthority::open_local(&directory.path().join("activation"), Uuid::new_v4())
            .await
            .unwrap();
    let incarnation = Uuid::new_v4();
    let binding = authority.bootstrap(NAME, incarnation).await.unwrap();
    let stream = authority.control_stream(NAME).unwrap();
    let clock_samples = AtomicU64::new(0);
    Arc::get_mut(&mut authority).unwrap().clock = Arc::new(move || {
        let sample = clock_samples.fetch_add(1, Ordering::SeqCst);
        Some(if sample == 0 {
            Duration::ZERO
        } else {
            HOLDER_WINDOW
        })
    });
    assert_eq!(
        authority
            .serving_authority(NAME, binding)
            .unwrap()
            .acquire()
            .await
            .unwrap_err()
            .code,
        "rtdb/activation-fenced"
    );
    assert_eq!(authority.shard(NAME).await.unwrap().journal.head(stream).await.unwrap(), Lsn(1));
}

#[tokio::test]
async fn a_local_authority_is_the_same_protocol_on_a_reference_journal() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("activation");
    let identity = Uuid::new_v4();
    let operator = ActivationAuthority::open_local(&path, identity)
        .await
        .unwrap();
    let incarnation = Uuid::new_v4();
    let binding = operator.bootstrap(NAME, incarnation).await.unwrap();
    operator.close_grants(NAME, binding).await.unwrap();
    // A local authority keeps no signed history, so it proves nothing.
    assert_eq!(
        operator
            .lineage_publication_proof(NAME, binding)
            .await
            .unwrap_err()
            .code,
        "rtdb/activation-unavailable"
    );
    drop(operator);

    let reopened = ActivationAuthority::open_local(&path, identity)
        .await
        .unwrap();
    assert_eq!(reopened.binding(NAME).await.unwrap(), binding);
    assert!(reopened.status(NAME).await.unwrap().grants_closed);
    assert_eq!(
        reopened.bootstrap(NAME, incarnation).await.unwrap(),
        binding,
        "the same bootstrap again is idempotent"
    );
    assert_eq!(
        reopened
            .bootstrap(NAME, Uuid::new_v4())
            .await
            .unwrap_err()
            .code,
        "rtdb/activation-conflict"
    );
}

#[test]
fn successor_incarnations_are_derived_from_the_database_not_a_stream() {
    let (authority, other) = (Uuid::from_u128(1), Uuid::from_u128(2));
    let predecessor = Binding {
        incarnation: Uuid::from_u128(3),
        revision: 1,
    };
    let operation = Uuid::from_u128(4);
    let derived = successor_incarnation(authority, NAME, predecessor, operation, None).unwrap();
    assert_eq!(
        derived,
        successor_incarnation(authority, NAME, predecessor, operation, None).unwrap()
    );
    for different in [
        successor_incarnation(other, NAME, predecessor, operation, None).unwrap(),
        successor_incarnation(authority, "other", predecessor, operation, None).unwrap(),
        successor_incarnation(
            authority,
            NAME,
            Binding {
                revision: 2,
                ..predecessor
            },
            operation,
            None,
        )
        .unwrap(),
        successor_incarnation(authority, NAME, predecessor, Uuid::from_u128(5), None).unwrap(),
        successor_incarnation(
            authority,
            NAME,
            predecessor,
            operation,
            Some(Uuid::from_u128(6)),
        )
        .unwrap(),
    ] {
        assert_ne!(different, derived);
    }
    assert!(successor_incarnation(authority, NAME, predecessor, Uuid::nil(), None).is_err());
    assert!(successor_incarnation(authority, "", predecessor, operation, None).is_err());
}

#[test]
fn retained_client_handle_cannot_serve_after_successor_publication() {
    std::thread::Builder::new()
        .stack_size(rtdb_node::WORKER_STACK_BYTES)
        .spawn(|| {
            tokio::runtime::Builder::new_multi_thread()
                .thread_stack_size(rtdb_node::WORKER_STACK_BYTES)
                .enable_all()
                .build()
                .unwrap()
                .block_on(guarded_client());
        })
        .unwrap()
        .join()
        .unwrap();
}

async fn guarded_client() {
    use rtdb_columnar::MemoryBudget;
    use rtdb_crypt::Generation;
    use rtdb_db::DeploymentRetirement;
    use rtdb_stream_journal::{JournalTrustAnchor, testing::{self as journal_testing, Cluster, Options}};
    use rtdb_tx::transact::{Outcome, PHYSICAL_ERASURE, ROW_CUSTODY, Transact};
    use tokio_util::sync::CancellationToken;

    let data = tempfile::tempdir().unwrap();
    const PRINCIPAL: &str = "urn:logkeeper:client:activation-test";
    let mut keepers = Cluster::start(Options::new([PRINCIPAL]).timed())
        .await
        .unwrap();
    keepers.credentials(PRINCIPAL).unwrap();
    let root_genesis = journal_testing::genesis(&keepers, 1);
    let application_journal = super::super::DevelopmentStreamJournal::bound(JournalFile {
        url: keepers.url(),
        anchor: JournalTrustAnchor::read(&keepers.anchor_file()).unwrap(),
        tls_dir: keepers.credentials_dir(PRINCIPAL),
        root: root_genesis.stream_id(),
        root_genesis,
        stream_quota_bytes: None,
    });
    let authority = ActivationAuthority::open_local(&data.path().join("authority"), Uuid::new_v4())
        .await
        .unwrap();
    let incumbent = Uuid::new_v4();
    let original = authority.bootstrap("xtdb", incumbent).await.unwrap();
    let limit = 256 << 20;
    let mut config =
        crate::config::NodeConfiguration::from_yaml_with_environment("", &|_| None, false).unwrap();
    config.flight_sql = None;
    let memory = MemoryBudget::new(config.node_options(limit).unwrap().execution_memory_bytes);
    let runtime = super::super::MultiRuntime::development_with_activation(
        &data.path().join("source"),
        &mut config,
        memory.clone(),
        Some(incumbent),
        Some(application_journal),
        Some(authority.clone()),
    )
    .await
    .unwrap();
    let (handle, driver) = crate::ServerDriver::open_with_multi(config, limit, memory, &runtime)
        .await
        .unwrap();
    let server = tokio::spawn(driver.run());
    let stop = CancellationToken::new();
    tokio::select! {
        value = runtime.await_development_writer(handle.node(), incumbent) => { value.unwrap(); }
        result = runtime.drive(handle.node(), &stop) => panic!("Multi stopped before readiness: {result:?}"),
    }
    let attached = handle.node().catalog().database("xtdb").unwrap();
    let retained = attached.serving_driver().unwrap();
    let transaction = |key| Transact {
        custody_request_digest: None,
        request_memory: None,
        key: vec![key; 16],
        require: vec![],
        window: Default::default(),
        guards: vec![],
        requires: vec![],
        otherwise: vec![],
        ops: vec![],
    };
    let receipt = retained.transact(transaction(21), &stop).await.unwrap();
    assert_eq!(receipt.outcome, Outcome::Then);
    assert!(!retained.features().contains(&ROW_CUSTODY));
    assert!(!retained.features().contains(&PHYSICAL_ERASURE));
    assert!(!retained.supports_funded_transact().await);
    assert!(!retained.supports_funded_appointment().await);
    assert_eq!(
        retained
            .export_checkpoint(Uuid::new_v4(), receipt.basis, None, &stop)
            .await
            .unwrap_err()
            .code,
        "rtdb/activation-effects",
    );
    assert_eq!(
        retained.reconcile_custody(&stop).await.unwrap_err().code,
        "rtdb/activation-effects",
    );
    assert_eq!(
        runtime
            .ready_driver("xtdb", incumbent)
            .await
            .unwrap()
            .retire_deployment()
            .await
            .unwrap_err()
            .code,
        "rtdb/activation-effects",
    );
    retained
        .check_read_delivery(None, &BTreeSet::new(), &stop)
        .await
        .unwrap();

    let retired_database = Uuid::new_v4();
    let generation = Generation {
        database: retired_database,
        number: 1,
    };
    runtime.kms.create(generation).await.unwrap();
    runtime
        .catalog
        .reserve("retiring", retired_database)
        .await
        .unwrap();
    runtime
        .catalog
        .mark_ready("retiring", retired_database)
        .await
        .unwrap();
    let retiring = runtime
        .catalog
        .mark_retiring(
            "retiring",
            DeploymentRetirement {
                incarnation: retired_database,
                terminal: Lsn(1),
                generation: generation.number,
                lease_until: 0,
            },
            Timestamp(0),
        )
        .await
        .unwrap();
    runtime.tick(handle.node()).await.unwrap();
    runtime.kms.check_readable(generation).await.unwrap();
    assert!(runtime.catalog.read().await.unwrap()["retiring"].status == retiring.status);

    // A recovery replaces the incarnation, and the retained handle fails closed.
    let operation = Operation {
        predecessor: original,
        operation_id: Uuid::new_v4(),
    };
    let intent = Intent {
        operation,
        destination_cell: None,
        loss_policy: LossPolicy::AcceptUnknownTail,
    };
    let Status::Pending { candidate: Some(candidate), .. } = authority
        .begin_recovery("xtdb", intent, None)
        .await
        .unwrap()
    else {
        panic!("expected a pending recovery")
    };
    authority
        .record_recovery_installation(
            "xtdb",
            operation,
            testing::installed(&authority, "xtdb", original, candidate, 3),
        )
        .await
        .unwrap();
    authority.freeze_recovery("xtdb", operation).await.unwrap();
    let published = tokio::time::timeout(
        Duration::from_secs(10),
        authority.publish_recovery("xtdb", operation),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(
        matches!(published, Status::Published { binding, .. } if binding.incarnation == candidate)
    );
    assert_eq!(
        retained
            .transact(transaction(22), &stop)
            .await
            .unwrap_err()
            .code,
        "rtdb/activation-fenced",
    );
    assert_eq!(
        retained
            .check_read_delivery(None, &BTreeSet::new(), &stop)
            .await
            .unwrap_err()
            .code,
        "rtdb/activation-fenced",
    );
    drop(attached);
    handle.shutdown();
    server.await.unwrap().unwrap();
    drop(handle);
    runtime.close().await;
    keepers.shutdown().await.unwrap();
}
