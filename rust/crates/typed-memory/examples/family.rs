//! A single owner drives an in-memory family. The constants are disposable example identities.
//! Run with cargo run -p rtdb-typed-memory --example family.
use rtdb_typed::submit::{Evidence, Mutation, Submit};
use rtdb_typed_memory::memory::{ForkShare, MemoryDatabase, family::{Families, KeptCopy}};
use rtdb_value::{
    coord::{DatabaseId, LogId}, error::Anomaly, labels::DecisionVisibility,
    retry_identity::RetryIdentity, timestamp::Timestamp,
};

fn main() -> Result<(), Anomaly> {
    let (root, prior, next) = ([1; 16], [2; 16], [3; 16]);
    let mut families = Families::default();
    let mut db = MemoryDatabase::create(root, [1; 32]);
    families.begin()?.birth(root, None, 0)?;

    let write = |n: u8| Submit {
        database_id: LogId::of(DatabaseId(root)).bytes(),
        retry_key: RetryIdentity::perpetual([n; 16]).unwrap(),
        fence_lineage: None, blinding: None, guards: vec![], alternative: None, within: None,
        ops: vec![Mutation::SetGlobal { key: b"current".to_vec(), value_digest: [n; 32] }],
    };
    let visibility = DecisionVisibility::unrestricted();
    for n in 1..=2 {
        let mut turn = families.begin()?;
        assert!(matches!(db.submit(&write(n), [4; 32], &visibility, Timestamp(i64::from(n))), Ok(Evidence::Applied { .. })));
        turn.observe(root, db.cut().basis.position(), db.retained_floor().0)?;
    }

    let before = families.epoch();
    let mut turn = families.begin()?;
    let (marker, copy) = db.restore_with_copy(1, Timestamp(3), Some(KeptCopy { id: prior, token_key: [2; 32] }))?;
    let mut copy = copy.unwrap();
    turn.observe(root, marker.basis.position(), db.retained_floor().0)?;
    turn.birth(prior, Some(root), copy.cut().basis.position())?;
    assert_eq!(families.head_at(root, before), Some(2));
    assert_eq!(families.head_at(prior, before), None);
    assert_eq!(families.head_at(prior, families.epoch()), Some(3));

    let mut turn = families.begin()?;
    let child = db.fork_with_birth(next, marker.basis.position(), [3; 32], ForkShare::Continue)?;
    turn.birth(next, Some(root), child.cut().basis.position())?;
    assert!(db.seal_to(marker.basis.position(), prior).is_err());
    db.seal_to(marker.basis.position(), next)?;
    assert!(db.submit(&write(4), [4; 32], &visibility, Timestamp(4)).is_err());

    assert!(families.retire(prior));
    copy.drop_database();
    assert!(families.descends_from(next, root));
    Ok(())
}
