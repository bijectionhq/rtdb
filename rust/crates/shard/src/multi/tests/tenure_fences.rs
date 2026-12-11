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
    }).unwrap();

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
    let mut replayed = TransactState::new(base, MemoryBudget::new(1 << 20));
    let buffers = Arc::new(rtdb_unit_store::cache::BufferPool::new(Arc::clone(&database.store), 1 << 20, rtdb_effects::system::monotonic()));
    crate::owner::reads::exact::fold_exact(&mut replayed, &buffers, &[], &globals, version, shard).await.unwrap();
    assert_eq!(replayed.head().meta.fence_floors(), floors);
}
