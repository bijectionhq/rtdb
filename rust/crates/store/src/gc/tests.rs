use super::*;
use crate::objects::key;

const DATABASE: Uuid = Uuid::from_u128(99);
const PIN: Uuid = Uuid::from_u128(100);

fn file(epoch: u64, seq: u64) -> ObjectId {
    ObjectId {
        database: DATABASE,
        kind: ObjectKind::File,
        epoch,
        seq,
        digest: [0x35; 32],
    }
}

fn tx(objects: Vec<ObjectId>) -> Record {
    Record::Tx { payload: vec![], objects }
}

#[test]
fn gc_delayed_upload_and_delete_cannot_reach_a_successor_publication() {
    let zombie = file(1, 0);
    let unrelated = file(1, 1);
    let live = file(1, 2);
    let replacement = file(2, 0);
    let at_seal = Reachability::from_records(DATABASE, 2, &[tx(vec![live])], [], []).unwrap();
    let [zombie_key, unrelated_key, replacement_key, live_key] =
        [zombie, unrelated, replacement, live].map(|id| key(id).unwrap());

    for upload_delay in 0..8 {
        for scan_delay in 0..8 {
            let mut listed = vec![&unrelated_key, &replacement_key, &live_key];
            if upload_delay <= scan_delay {
                listed.push(&zombie_key);
            }
            let deletion = at_seal.plan_gc(listed);
            assert!(deletion.keys().contains(&unrelated_key));
            assert_eq!(deletion.keys().contains(&zombie_key), upload_delay <= scan_delay);
            assert!(at_seal.validate_publication([replacement, live]).is_ok());
            assert!(at_seal.validate_publication([zombie]).is_err());

            let successor =
                Reachability::from_records(DATABASE, 3, &[tx(vec![replacement, live])], [], []).unwrap();
            for key in deletion.keys() {
                assert!(!successor.contains(key.as_str().parse().unwrap()));
            }
            assert_eq!(successor.plan_gc([&zombie_key, &replacement_key, &live_key]).keys(), &[zombie_key.clone()]);
        }
    }
}

#[test]
fn gc_never_plans_a_catalog_object_under_a_retained_root() {
    let page = key(file(1, 9)).unwrap();
    let reached = Reachability::from_records(DATABASE, 2, &[], [page.clone()], []).unwrap();
    assert!(reached.contains_key(&page));
    assert!(reached.plan_gc([&page]).keys().is_empty());
}

#[test]
fn gc_keeps_held_objects_from_before_the_floor() {
    let held = file(1, 4);
    let reached = Reachability::from_records(DATABASE, 2, &[], [], [held]).unwrap();
    assert!(reached.plan_gc([&key(held).unwrap()]).keys().is_empty());
}

#[test]
fn gc_keeps_a_pinned_object_until_its_unpin_is_retained() {
    let pinned = ObjectId { kind: ObjectKind::Manifest, ..file(1, 5) };
    let pin = Record::Pin(Pin { id: PIN, manifest: pinned, until: None });
    let pinned_key = key(pinned).unwrap();
    let held = Reachability::from_records(DATABASE, 2, &[pin.clone()], [], []).unwrap();
    assert!(held.plan_gc([&pinned_key]).keys().is_empty());
    let released = Reachability::from_records(DATABASE, 2, &[pin, Record::Unpin { id: PIN }], [], []).unwrap();
    assert_eq!(released.plan_gc([&pinned_key]).keys(), &[pinned_key]);
}

#[test]
fn gc_timed_decisions_preserve_dependencies_of_the_retained_tx() {
    let pending = file(1, 0);
    let key = key(pending).unwrap();
    for decision in [Record::Settle { tx_lsn: 4 }, Record::Refuse { tx_lsn: 4 }] {
        let retained = [tx(vec![pending]), decision];
        let roots = Reachability::from_records(DATABASE, 2, &retained, [], []).unwrap();
        assert!(roots.plan_gc([&key]).keys().is_empty());
    }
}

#[tokio::test]
async fn gc_executes_idempotent_exact_key_deletes() {
    let store = crate::MemoryStore::default();
    let old = key(file(1, 0)).unwrap();
    let current = key(file(2, 0)).unwrap();
    for key in [&old, &current] {
        store.put(key, bytes::Bytes::from_static(b"object")).await.unwrap();
    }
    let reached = Reachability::from_records(DATABASE, 2, &[], [], []).unwrap();
    let listed = store.list(None).await.unwrap();
    let plan = reached.plan_gc(listed.iter().map(|record| &record.key));
    plan.execute(&store).await.unwrap();
    plan.execute(&store).await.unwrap();
    assert!(store.get(&old).await.is_err());
    assert_eq!(store.get(&current).await.unwrap(), b"object"[..]);
}
