use std::num::NonZeroU64;

use rtdb_tx::transact::FenceAdmission;
use rtdb_typed::{
    fence::{FenceId, FenceIssuer, FenceKey, FenceLineage, FenceNamespace, FenceValue, FenceWrite, LineageStamp},
    submit::Mutation,
};
use rtdb_value::coord::DatabaseId;

use super::{expiring::{PRINCIPAL, applied, judged, typed}, placed, *};

#[tokio::test]
async fn tenure_fence_edits_fold_at_homes_version_on_live_and_replayed_owners() {
    let (database, mut home, mut owner) = placed::defined().await;
    let shard = ShardId(2);
    let lineage = FenceLineage::first(DatabaseId([7; 16]));
    let namespace = FenceNamespace::of_principal(PRINCIPAL);
    let issuer = FenceIssuer { store_epoch: 0, generation: NonZeroU64::MIN, lineage };
    let current_lineage = LineageStamp::new(issuer, Default::default(), lineage).unwrap();
    let fence = FenceId { namespace, key: FenceKey { lineage, slot: 1 } };
    let value = FenceValue::At(NonZeroU64::new(9).unwrap());
    let raise = Mutation::Fence(FenceWrite::Raise { key: fence.key, value, issued_under: Some(issuer) });
    let confirm = Mutation::Fence(FenceWrite::Confirm { lineage, issued_under: issuer });
    let ShardRequest::Plain(request) = typed(&home, 31, vec![], vec![raise, confirm]) else { unreachable!() };
    let incarnation = home.head().meta.fence_incarnation();
    let request = request.with_fence_admission(FenceAdmission {
        incarnation, namespace, enrolled: [lineage.ledger].into_iter().collect(), current_lineage,
    }).unwrap().with_fence_read_count(0).unwrap();

    let mut misrouted = request.clone();
    misrouted.anchor = Place::At([0x80, 0, 0, 0]);
    assert!(crate::is_moved(&owner.transact(&[misrouted]).await.remove(0).unwrap_err()));
    assert!(owner.head().meta.fence_floors().get(fence).is_none());
    let base = owner.head().clone();
    assert!(applied(&judged(&mut home, ShardRequest::Plain(request)).await));
    let version = Version(home.head().cut().basis.position());

    owner.catch_up().await.unwrap();
    let floors = owner.head().meta.fence_floors();
    let point = floors.get(fence).unwrap();
    assert_eq!((point.value, point.raised_at), (value, version));
    assert!(floors.confirms(fence, incarnation));

    let globals = crate::multi::topology::global_records(database.log.as_ref(), Version(base.cut().basis.position()), version).await.unwrap();
    let mut replayed = crate::write::receipt::placed_state(base, MemoryBudget::new(1 << 20));
    let buffers = Arc::new(rtdb_unit_store::cache::BufferPool::new(Arc::clone(&database.store), 1 << 20, rtdb_effects::system::monotonic()));
    crate::owner::actor::exact::fold_exact(&mut replayed, &buffers, &[], &globals, version, shard).await.unwrap();
    assert_eq!(replayed.head().meta.fence_floors(), floors);

    use rtdb_fold_persisted::history::FencesEnrolled;
    use rtdb_tx::transact::FencePremises;
    use rtdb_typed::{fence::{FenceClaim, FenceRefusal}, submit::{Evidence, Refusal}};
    let event = FencesEnrolled { incarnation, open: NonZeroU64::new(HOME_EPOCH.0).unwrap(),
        tags: [((namespace, lineage.ledger), issuer)].into_iter().collect(),
    };
    database.home.publish_fences_enrolled(database.home.begin_fence_read(), &home.head().meta, &event).await.unwrap();
    let far = placed::name_in(owner.head().snapshot().lineage_keys(), 0x80);
    let custody = |owner: &ShardWriter, retry, id: &[u8]| {
        let ShardRequest::Plain(request) =
            placed::anchored(owner, typed(owner, retry, vec![], vec![placed::put(&far, id)]))
        else { unreachable!() };
        ShardRequest::Plain(request.with_fence_premises(FencePremises {
            claims: vec![FenceClaim { fence, value: NonZeroU64::new(9).unwrap() }],
            expected_incarnation: Some(incarnation),
        }).unwrap())
    };
    let admitted = custody(&owner, 34, b"admitted");
    assert!(applied(&judged(&mut owner, admitted).await));

    database.home.drain_fence_grants().unwrap();
    let replacement = FencesEnrolled { tags: Default::default(), ..event };
    database.home.publish_fences_enrolled(
        database.home.begin_fence_read(), &home.head().meta, &replacement,
    ).await.unwrap();
    let stale = custody(&owner, 35, b"stale");
    assert!(matches!(judged(&mut owner, stale).await,
        Evidence::Unrecorded(Refusal::Fence(FenceRefusal::FencesUnenrolled { .. }))));
    assert!(owner.head().meta.fence_floors().claim_enrollment(namespace, lineage.ledger).is_none());
    assert!(!placed::written_at(&owner, &far, b"stale").await);
}

#[tokio::test]
async fn tenure_fence_claims_during_store_outage_are_retryable_and_plain_batches_proceed() {
    use rtdb_tx::transact::FencePremises;
    use rtdb_typed::fence::FenceClaim;

    let (database, _home, mut owner) = placed::defined().await;
    let far = placed::name_in(owner.head().snapshot().lineage_keys(), 0x80);
    let ShardRequest::Plain(request) =
        placed::anchored(&owner, typed(&owner, 32, vec![], vec![placed::put(&far, b"claimed")]))
    else { unreachable!() };
    let fence = FenceId {
        namespace: FenceNamespace::of_principal(PRINCIPAL),
        key: FenceKey { lineage: FenceLineage::first(DatabaseId([7; 16])), slot: 1 },
    };
    let claim = request.with_fence_premises(FencePremises {
        claims: vec![FenceClaim { fence, value: NonZeroU64::MIN }], expected_incarnation: None,
    }).unwrap();
    use rtdb_typed::{fence::FenceRefusal, submit::{Evidence, Refusal}};
    let waiting = judged(&mut owner, ShardRequest::Plain(claim.clone())).await;
    assert!(matches!(waiting, Evidence::Unrecorded(Refusal::Fence(FenceRefusal::FencesUnenrolled { .. }))));
    database.home.fence_registers_unavailable(database.home.begin_fence_read()).unwrap();
    let refused = owner.transact(&[claim]).await.remove(0).unwrap_err();
    assert_eq!(refused.code, rtdb_typed::errors::FENCE_REGISTERS_UNAVAILABLE);
    assert!(!placed::written_at(&owner, &far, b"claimed").await);

    let plain = placed::anchored(&owner, typed(&owner, 33, vec![], vec![placed::put(&far, b"plain")]));
    assert!(applied(&judged(&mut owner, plain).await));
    assert!(placed::written_at(&owner, &far, b"plain").await);
}
