use super::*;
use crate::multi::own::own_log::MemoryShardDatabases;

fn custody() -> (HeldCustody, Arc<MemoryShardDatabases>) {
    let databases = Arc::new(MemoryShardDatabases::new());
    let owners = BTreeMap::from([(ShardId(1), Uuid::from_u128(11)), (ShardId(2), Uuid::from_u128(12))]);
    (HeldCustody::new(databases.clone(), Uuid::from_u128(10), owners), databases)
}

fn parts() -> BTreeMap<ShardId, Vec<u8>> {
    BTreeMap::from([(ShardId::HOME, b"home ranges ".to_vec()), (ShardId(1), b"one ranges ".to_vec()), (ShardId(2), b"two ranges".to_vec())])
}

/// SHARD-v2 R42, R66: each owner holds its own part, framed as a part, in its own database, and home the manifest naming
/// that database; the set redeems as the one record its parts join into, in shard order. Written unrun.
#[tokio::test]
async fn a_set_is_placed_across_owners_and_redeems_as_one_record() {
    let (custody, databases) = custody();
    let address = custody.hold(5, parts()).await.unwrap();
    let (manifest, record) = custody.redeem(address).await.unwrap();
    assert_eq!(record, b"home ranges one ranges two ranges", "every owner's part, in shard order");
    assert_eq!(manifest.part(1).unwrap().database, Uuid::from_u128(11));
    let at_owner = databases.held(Uuid::from_u128(11)).unwrap().get(manifest.part(1).unwrap().handle).await.unwrap();
    assert_eq!(at_owner.as_ref(), HeldManifest::frame_part(b"one ranges ").as_slice(), "a part is framed as a part");
    assert!(custody.redeem(AnswerHandle::from_body(5, b"never held")).await.is_err());
}

/// SHARD-v2 R42: a set lapses at every owner at once when the authoritative floor passes its cut, and one at the floor is kept.
/// Written unrun.
#[tokio::test]
async fn a_floor_retires_the_manifest_and_every_part_together() {
    let (custody, _databases) = custody();
    let old = custody.hold(4, parts()).await.unwrap();
    let kept = custody.hold(6, parts()).await.unwrap();
    custody.retire_before(Version(6)).await.unwrap();
    assert!(custody.redeem(old).await.is_err(), "below the floor: lapsed at home and every owner");
    assert!(custody.redeem(kept).await.is_ok(), "at the floor: retained");
}

/// SHARD-v2 R42, R66: a part that is missing at one owner (lost, or purged by an erase there) refuses the whole set, which is never
/// redeemed partly. Written unrun.
#[tokio::test]
async fn a_set_with_a_missing_part_is_refused_whole() {
    let (custody, databases) = custody();
    let address = custody.hold(5, parts()).await.unwrap();
    databases.held(Uuid::from_u128(12)).unwrap().purge().await.unwrap();
    assert!(custody.redeem(address).await.is_err());
}

/// SHARD-v2 R53: the family purge retires only the placed sets an erase reaches, judged whole through home's manifest, with
/// every part; an unrelated set held at the same cut stays redeemable. Written unrun.
#[tokio::test]
async fn the_purge_retires_only_the_sets_an_erase_reaches() {
    let (custody, databases) = custody();
    let reached = custody.hold(5, BTreeMap::from([(ShardId::HOME, b"erased ".to_vec()), (ShardId(1), b"unit".to_vec())])).await.unwrap();
    let unrelated = custody.hold(5, parts()).await.unwrap();
    for database in [10, 11, 12].map(Uuid::from_u128) {
        databases.held(database).unwrap().purge_matching(|record| Ok(record.starts_with(b"erased unit"))).await.unwrap();
    }
    assert!(custody.redeem(reached).await.is_err(), "the reached set is retired");
    assert!(custody.redeem(unrelated).await.is_ok(), "the unrelated set is kept, every part with it");
}

/// ix-placeset SHARD handoff: a Publish's answer guard opens at rest through the same custody. A record one log served is
/// answered as is, and a placed set whose joined record carries no admitted dependencies is refused, never judged as
/// premise-free. Written unrun; the held-body tag bytes are a guessed fixture of `rtdb_typed::recorded_answer`.
#[tokio::test]
async fn a_publish_opens_held_answers_at_rest_under_the_scoped_premise() {
    use rtdb_tx::transact::AnswerHolds as _;
    let (custody, databases) = custody();
    let whole = b"rtdb.held-answer\x02 one log's record".to_vec();
    let single = AnswerHandle::from_body(5, &whole);
    databases.held(Uuid::from_u128(10)).unwrap().put(single, whole.clone()).await.unwrap();
    let heads = BTreeMap::from([(ShardId::HOME, HeadState::empty(
        rtdb_value::coord::SpaceId([3; 32]), rtdb_fold_persisted::history::DbHead::genesis([1; 16]), &rtdb_unit_store::memory::writer(),
        rtdb_fold_persisted::catalog::PageCache::new(rtdb_budget::memory::MemoryBudget::new(1 << 20)),
        rtdb_format::trie::TrieConfig::default(), rtdb_keys::memory::lineage_keys(),
    ))]);
    let resting = RestingAnswers { custody: custody.clone(), heads };
    assert_eq!(resting.redeem(single).await.unwrap().as_ref(), whole.as_slice());
    let placed = custody.hold(5, parts()).await.unwrap();
    assert!(resting.redeem(placed).await.is_err(), "a placed record is judged through its own premise");
}

/// ix-placeset SHARD handoff: a certified reader judges a placed record over the heads it follows by the one rule a writer at
/// rest uses; a joined record that carries no admitted dependencies is refused, never judged premise-free. Written unrun; the
/// head is the guessed empty fixture above.
#[tokio::test]
async fn a_certified_reader_judges_a_placed_record_over_the_heads_it_follows() {
    let (custody, _databases) = custody();
    let address = custody.hold(5, parts()).await.unwrap();
    let (manifest, record) = custody.redeem(address).await.unwrap();
    let followed = vec![(ShardId::HOME, HeadState::empty(
        rtdb_value::coord::SpaceId([3; 32]), rtdb_fold_persisted::history::DbHead::genesis([1; 16]), &rtdb_unit_store::memory::writer(),
        rtdb_fold_persisted::catalog::PageCache::new(rtdb_budget::memory::MemoryBudget::new(1 << 20)),
        rtdb_format::trie::TrieConfig::default(), rtdb_keys::memory::lineage_keys(),
    ), Version(5))];
    assert!(judge_held_record(&manifest, &record, followed.iter().map(|(_, head, _)| head)).is_err());
}

/// SHARD-v2 R42: a set survives the retirement of an owner it names: home adopts the owner's part before its database is
/// swept, and the adopted part lapses with home's floor. Written unrun.
#[tokio::test]
async fn a_set_survives_its_owners_retirement_until_the_floor() {
    let (custody, databases) = custody();
    let address = custody.hold(5, parts()).await.unwrap();
    custody.adopt(Uuid::from_u128(12)).await.unwrap();
    databases.held(Uuid::from_u128(12)).unwrap().purge().await.unwrap();
    let (_, record) = custody.redeem(address).await.unwrap();
    assert_eq!(record, b"home ranges one ranges two ranges", "the retired owner's part is read from home");
    custody.retire_before(Version(6)).await.unwrap();
    assert!(custody.redeem(address).await.is_err(), "and lapses with the floor");
}
