//! A single owner drives an in-memory family. The constants are disposable example identities.
//! Run with cargo run -p rtdb-typed-memory --example family.
use std::collections::BTreeMap;

use rtdb_typed::submit::{Evidence, Mutation, Submit};
use rtdb_typed_memory::memory::{ForkShare, LocalClock, MemoryDatabase, SubmitOrder, family::{Families, KeptCopy}};
use rtdb_value::{
    coord::{DatabaseId, LogId}, error::Anomaly, labels::DecisionVisibility,
    retry_identity::RetryIdentity, timestamp::Timestamp,
};

fn main() -> Result<(), Anomaly> {
    let (root, prior, next) = ([1; 16], [2; 16], [3; 16]);
    let mut families = Families::default();
    let db = MemoryDatabase::create(root, [1; 32]);
    families.register_root(&db, None)?;

    let write = |n: u8| Submit {
        database_id: LogId::of(DatabaseId(root)).bytes(),
        retry_key: RetryIdentity::perpetual([n; 16]).unwrap(),
        fence_lineage: None, blinding: None, guards: vec![], alternative: None, within: None,
        ops: vec![Mutation::SetGlobal { key: b"current".to_vec(), value_digest: [n; 32] }],
    };
    let visibility = DecisionVisibility::unrestricted();
    let mut members = BTreeMap::from([(root, db)]);
    for n in [1, 2, 2] {
        let clock = LocalClock::external(Timestamp(i64::from(n)));
        let (ordered, settlement) = families.submit(root, &mut members, &write(n), [4; 32], &visibility, clock)?;
        assert!(matches!(ordered, Ok(SubmitOrder::Settled(Evidence::Applied { .. }))));
        assert!(settlement.deferred.is_empty());
    }
    assert_eq!(families.epoch(), 3); // one birth and two distinct decisions
    let mut db = members.remove(&root).unwrap();

    let before = families.epoch();
    let current = db.family_cut();
    let unchanged = families.restore(&mut db, current, None)?;
    assert!(unchanged.marker.is_none() && unchanged.copy.is_none());
    assert_eq!(families.epoch(), before);
    let first = rtdb_typed_memory::memory::family::transition::FamilyCut {
        database: root, position: 1, time: Some(Timestamp(1)),
    };
    let restored = families.restore(&mut db, first, Some(KeptCopy { id: prior, token_key: [2; 32] }))?;
    let marker = restored.marker.unwrap();
    let mut copy = restored.copy.unwrap();
    assert_eq!(families.head_at(root, before), Some(2));
    assert_eq!(families.head_at(prior, before), None);
    assert_eq!(families.head_at(prior, families.epoch()), Some(3));

    let child = families.fork(&db, marker.basis.position(), KeptCopy { id: next, token_key: [3; 32] }, ForkShare::Continue)?;
    assert_eq!(families.head_at(next, families.epoch()), Some(child.cut().basis.position()));
    let closing = db.family_cut();
    assert!(families.seal_successor(&mut db, closing, prior, rtdb_typed_memory::memory::family::transition::TerminalRetention::NONE).is_err());
    assert!(families.seal_successor(&mut db, closing, next, rtdb_typed_memory::memory::family::transition::TerminalRetention::NONE).is_err());
    let lower = LocalClock::Logical.witness(child.family_cut().time).unwrap();
    families.attach_fork_at(&child, lower)?;
    assert_eq!(families.next_reservation(), None);
    families.seal_successor(&mut db, closing, next, rtdb_typed_memory::memory::family::transition::TerminalRetention::NONE).unwrap();
    assert!(db.submit(&write(4), [4; 32], &visibility, Timestamp(4)).is_err());

    families.drop_member(&mut copy)?;
    assert!(families.descends_from(next, root));
    Ok(())
}
