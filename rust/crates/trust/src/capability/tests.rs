use super::*;

const DB: [u8; 16] = [4; 16];
const SUBJECT_KEY: KeyDigest = [9; 32];

fn cell() -> CellName {
    CellName::try_from("cell".to_owned()).unwrap()
}

fn pool() -> PoolName {
    PoolName::try_from("pool".to_owned()).unwrap()
}

fn root_id(name: &str) -> RootId {
    RootId::try_from(name.to_owned()).unwrap()
}

fn signer(seed: u8) -> PoolSigner {
    PoolSigner::new(1, &[seed; 32])
}

fn single(s: &PoolSigner) -> RootRule {
    RootRule::Single { key: s.public_key().clone() }
}

fn range(start: &[u8], end: &[u8]) -> Coverage {
    Coverage::KeyRanges { ranges: vec![KeyRange::bounded(start.to_vec(), end.to_vec()).unwrap()] }
}

fn db_coverage(id: [u8; 16], birth_key: &[u8], labels: LabelCoverage) -> Coverage {
    Coverage::Database { id, birth_key: birth_key.to_vec(), labels }
}

fn register_root(rule: RootRule, coverage: Coverage, rights: RightSet) -> RootSet {
    RootSet::genesis()
        .apply(RootTransition::Register {
            id: root_id("custodian"),
            ceiling: RootCeiling { coverage, rights },
            rule,
        })
        .unwrap()
}

fn delegated_chain(
    root_signer: &PoolSigner,
    delegate_signer: &PoolSigner,
    first_coverage: Coverage,
    first_rights: RightSet,
    leaf_coverage: Coverage,
    leaf_rights: RightSet,
    first_expiry: i64,
    leaf_expiry: i64,
) -> Chain {
    let root = RootRef::Operator(root_id("custodian"));
    let first = Signed::sign(
        &Delegation {
            cell: cell(),
            pool: pool(),
            root: root.clone(),
            root_version: 1,
            parent_digest: [0; 32],
            delegate: delegate_signer.public_key().clone(),
            coverage: first_coverage,
            rights: first_rights,
            expires_at: Timestamp(first_expiry),
        },
        root_signer,
    )
    .unwrap();
    let parent_digest = Chain::link_digest(std::slice::from_ref(&first));
    let leaf = Signed::sign(
        &Leaf {
            cell: cell(),
            pool: pool(),
            root: root.clone(),
            root_version: 1,
            parent_digest,
            subject_key: SUBJECT_KEY,
            coverage: leaf_coverage,
            rights: leaf_rights,
            expires_at: Timestamp(leaf_expiry),
        },
        delegate_signer,
    )
    .unwrap();
    Chain::new(cell(), pool(), root, 1, vec![vec![first]], vec![leaf]).unwrap()
}

#[test]
fn admits_a_canonical_cose_chain_and_checks_pure_birth_key_and_label_coverage() {
    let root_signer = signer(1);
    let delegate_signer = signer(2);
    let roots = register_root(single(&root_signer), Coverage::Pool, RightSet::ALL);
    let labels = LabelCoverage::Only(LabelScope {
        read: BTreeSet::from([b"a".to_vec(), b"b".to_vec()]),
        write: BTreeSet::from([b"a".to_vec()]),
    });
    let chain = delegated_chain(
        &root_signer,
        &delegate_signer,
        range(&[10], &[20]),
        RightSet::only(Right::Read).with(Right::Write),
        db_coverage(DB, &[10], labels.clone()),
        RightSet::only(Right::Read),
        100,
        80,
    );
    let encoded = chain.encode_cbor();
    let decoded = Chain::decode_cbor(&encoded).unwrap();
    assert_eq!(decoded, chain);

    let leaf = decoded.verify(&roots, SUBJECT_KEY, Timestamp(20)).unwrap();
    assert_eq!(leaf.rights, RightSet::only(Right::Read));
    assert!(leaf.coverage.admits(AccessTarget::Database {
        id: DB,
        birth_key: &[10],
        labels: &LabelCoverage::Only(LabelScope {
            read: BTreeSet::from([b"a".to_vec()]),
            write: BTreeSet::new(),
        }),
    }));
    assert!(!leaf.coverage.admits(AccessTarget::Database {
        id: DB,
        birth_key: &[10],
        labels: &LabelCoverage::All,
    }));
    assert!(!leaf.coverage.admits(AccessTarget::Database {
        id: DB,
        birth_key: &[11],
        labels: &labels,
    }));
    assert!(!leaf.coverage.admits(AccessTarget::Database {
        id: [5; 16],
        birth_key: &[10],
        labels: &labels,
    }));
    assert!(decoded.verify(&roots, [8; 32], Timestamp(20)).is_err());
    assert!(decoded.verify(&roots, SUBJECT_KEY, Timestamp(80)).is_err());
}

#[test]
fn refuses_coverage_rights_and_expiry_widening_across_links() {
    let root_signer = signer(1);
    let delegate_signer = signer(2);
    let roots = register_root(single(&root_signer), Coverage::Pool, RightSet::only(Right::Read).with(Right::ReadFootprint));

    let wider_coverage = delegated_chain(
        &root_signer,
        &delegate_signer,
        range(&[10], &[20]),
        RightSet::only(Right::Read),
        Coverage::Pool,
        RightSet::only(Right::Read),
        100,
        80,
    );
    assert!(wider_coverage.verify(&roots, SUBJECT_KEY, Timestamp(20)).is_err());

    let wider_rights = delegated_chain(
        &root_signer,
        &delegate_signer,
        Coverage::Pool,
        RightSet::only(Right::ReadFootprint),
        Coverage::Pool,
        RightSet::only(Right::ReadFootprint).with(Right::Read),
        100,
        80,
    );
    assert!(wider_rights.verify(&roots, SUBJECT_KEY, Timestamp(20)).is_err());

    let longer_expiry = delegated_chain(
        &root_signer,
        &delegate_signer,
        Coverage::Pool,
        RightSet::only(Right::Read),
        range(&[10], &[20]),
        RightSet::only(Right::Read),
        80,
        100,
    );
    assert!(longer_expiry.verify(&roots, SUBJECT_KEY, Timestamp(20)).is_err());
}

#[test]
fn threshold_root_requires_k_distinct_signers_and_enforces_eight_link_bound() {
    let k1 = signer(1);
    let k2 = signer(2);
    let k3 = signer(3);
    let rule = RootRule::Threshold {
        k: 2,
        keys: vec![k1.public_key().clone(), k2.public_key().clone(), k3.public_key().clone()],
    };
    let roots = register_root(rule, Coverage::Pool, RightSet::only(Right::Read));
    let root = RootRef::Operator(root_id("custodian"));
    let leaf = Leaf {
        cell: cell(),
        pool: pool(),
        root: root.clone(),
        root_version: 1,
        parent_digest: [0; 32],
        subject_key: SUBJECT_KEY,
        coverage: Coverage::Pool,
        rights: RightSet::only(Right::Read),
        expires_at: Timestamp(100),
    };
    let s1 = Signed::sign(&leaf, &k1).unwrap();
    let s2 = Signed::sign(&leaf, &k2).unwrap();

    let duplicate = Chain::single_leaf(cell(), pool(), root.clone(), 1, vec![s1.clone(), s1.clone()]).unwrap();
    assert!(duplicate.verify(&roots, SUBJECT_KEY, Timestamp(10)).is_err());

    let distinct = Chain::single_leaf(cell(), pool(), root.clone(), 1, vec![s1, s2]).unwrap();
    assert!(distinct.verify(&roots, SUBJECT_KEY, Timestamp(10)).is_ok());

    let mut delegations = Vec::new();
    let mut parent = [0u8; 32];
    let mut current_key = signer(10);
    let single_roots = register_root(single(&current_key), Coverage::Pool, RightSet::only(Right::Read));
    for hop in 0..MAX_DELEGATIONS {
        let next_key = signer(20 + hop as u8);
        let link = Signed::sign(
            &Delegation {
                cell: cell(),
                pool: pool(),
                root: root.clone(),
                root_version: 1,
                parent_digest: parent,
                delegate: next_key.public_key().clone(),
                coverage: Coverage::Pool,
                rights: RightSet::only(Right::Read),
                expires_at: Timestamp(100),
            },
            &current_key,
        )
        .unwrap();
        parent = Chain::link_digest(std::slice::from_ref(&link));
        delegations.push(vec![link]);
        current_key = next_key;
    }
    let final_leaf = Signed::sign(
        &Leaf {
            cell: cell(),
            pool: pool(),
            root: root.clone(),
            root_version: 1,
            parent_digest: parent,
            subject_key: SUBJECT_KEY,
            coverage: Coverage::Pool,
            rights: RightSet::only(Right::Read),
            expires_at: Timestamp(100),
        },
        &current_key,
    )
    .unwrap();
    let eight_links = Chain::new(cell(), pool(), root.clone(), 1, delegations.clone(), vec![final_leaf.clone()]).unwrap();
    assert!(eight_links.verify(&single_roots, SUBJECT_KEY, Timestamp(10)).is_ok());
    delegations.push(delegations[0].clone());
    assert!(Chain::new(cell(), pool(), root, 1, delegations, vec![final_leaf]).is_err());
}

#[test]
fn root_set_transitions_enforce_product_order_widening_and_cose_rotation() {
    let k1 = signer(1);
    let k2 = signer(2);
    let initial_ceiling = RootCeiling {
        coverage: db_coverage(DB, &[15], LabelCoverage::All),
        rights: RightSet::only(Right::Read),
    };
    let set = RootSet::genesis()
        .apply(RootTransition::Register {
            id: root_id("custodian"),
            ceiling: initial_ceiling.clone(),
            rule: single(&k1),
        })
        .unwrap();
    assert_eq!(set.version(), 1);
    assert!(set
        .apply(RootTransition::Widen { id: root_id("custodian"), ceiling: initial_ceiling.clone() })
        .is_err());
    assert!(set
        .apply(RootTransition::Widen {
            id: root_id("custodian"),
            ceiling: RootCeiling { coverage: range(&[20], &[30]), rights: RightSet::only(Right::Read) },
        })
        .is_err());
    let widened_ceiling = RootCeiling {
        coverage: range(&[10], &[20]),
        rights: RightSet::only(Right::Read).with(Right::ReadFootprint),
    };
    let widened = set
        .apply(RootTransition::Widen { id: root_id("custodian"), ceiling: widened_ceiling.clone() })
        .unwrap();
    assert_eq!(widened.version(), 2);

    let mut rotation = Rotation {
        root_id: root_id("custodian"),
        version: 3,
        ceiling: widened_ceiling,
        rule: single(&k2),
        signatures: Vec::new(),
    };
    let statement = rotation.statement(&cell(), &pool()).unwrap();
    rotation.signatures.push(Signed::sign(&statement, &k1).unwrap().into_bytes());
    let rotated = widened
        .apply(RootTransition::Rotate { cell: cell(), pool: pool(), rotation })
        .unwrap();
    assert_eq!(rotated.version(), 3);
    assert_eq!(rotated.root(&root_id("custodian")).unwrap().rule(), &single(&k2));

    let removed = rotated.apply(RootTransition::Remove { id: root_id("custodian") }).unwrap();
    assert_eq!(removed.version(), 4);
    assert!(removed.roots().is_empty());
}
