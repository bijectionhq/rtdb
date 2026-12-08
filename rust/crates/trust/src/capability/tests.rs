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
            access: None,
        },
        root_signer,
    )
    .unwrap();
    let parent_digest = Chain::link_digest(&first);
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
            access: None,
        },
        delegate_signer,
    )
    .unwrap();
    Chain::new(cell(), pool(), root, 1, vec![first], leaf).unwrap()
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
fn a_chain_has_one_signature_per_link_and_at_most_eight_links() {
    let root = RootRef::Operator(root_id("custodian"));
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
                access: None,
            },
            &current_key,
        )
        .unwrap();
        parent = Chain::link_digest(&link);
        delegations.push(link);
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
            access: None,
        },
        &current_key,
    )
    .unwrap();
    let eight_links = Chain::new(cell(), pool(), root.clone(), 1, delegations.clone(), final_leaf.clone()).unwrap();
    assert!(eight_links.verify(&single_roots, SUBJECT_KEY, Timestamp(10)).is_ok());
    assert_eq!(Chain::decode_cbor(&eight_links.encode_cbor()).unwrap(), eight_links);
    delegations.push(delegations[0].clone());
    assert!(Chain::new(cell(), pool(), root, 1, delegations, final_leaf).is_err());
}

#[test]
fn a_threshold_root_rule_no_longer_decodes() {
    let k1 = signer(1);
    let rule = serde_json::json!({
        "kind": "threshold",
        "k": 1,
        "keys": [serde_json::to_value(k1.public_key()).unwrap()],
    });
    assert!(serde_json::from_value::<RootRule>(rule).is_err());
    let mut encoder = Encoder::new(Vec::new());
    encoder.array(3).unwrap().u8(1).unwrap().u64(1).unwrap().array(1).unwrap().bytes(k1.public_key().spki()).unwrap();
    assert!(decode_rule(&mut Decoder::new(&encoder.into_writer())).is_none());
}

fn assignment_roots(key: &PoolSigner) -> RootSet {
    RootSet::genesis()
        .apply(RootTransition::Register {
            id: root_id(crate::access::ASSIGNMENT_ROOT),
            ceiling: RootCeiling { coverage: Coverage::Pool, rights: RightSet::DATABASE_ALL.with(Right::HandoffWriter) },
            rule: single(key),
        })
        .unwrap()
}

fn assigned_chain(
    root_signer: &PoolSigner,
    process: &PoolSigner,
    delegation_access: Option<Access>,
    leaf_coverage: Coverage,
    leaf_access: Option<Access>,
) -> Chain {
    let root = RootRef::Operator(root_id(crate::access::ASSIGNMENT_ROOT));
    let first = Signed::sign(
        &Delegation {
            cell: cell(),
            pool: pool(),
            root: root.clone(),
            root_version: 1,
            parent_digest: [0; 32],
            delegate: process.public_key().clone(),
            coverage: range(&[10], &[20]),
            rights: RightSet::DATABASE_ALL.with(Right::HandoffWriter),
            expires_at: Timestamp(100),
            access: delegation_access,
        },
        root_signer,
    )
    .unwrap();
    let leaf = Signed::sign(
        &Leaf {
            cell: cell(),
            pool: pool(),
            root: root.clone(),
            root_version: 1,
            parent_digest: Chain::link_digest(&first),
            subject_key: SUBJECT_KEY,
            coverage: leaf_coverage,
            rights: RightSet::DATABASE_ALL.with(Right::HandoffWriter),
            expires_at: Timestamp(80),
            access: leaf_access,
        },
        process,
    )
    .unwrap();
    Chain::new(cell(), pool(), root, 1, vec![first], leaf).unwrap()
}

#[test]
fn an_assigned_chain_carries_access_on_every_link_never_wider_than_its_parent() {
    let root_signer = signer(1);
    let process = signer(2);
    let roots = assignment_roots(&root_signer);
    let read_write = Access::READ.union(Access::WRITE);

    let narrowed = assigned_chain(&root_signer, &process, Some(read_write), range(&[12], &[14]), Some(Access::READ));
    assert_eq!(Chain::decode_cbor(&narrowed.encode_cbor()).unwrap(), narrowed);
    let leaf = narrowed.verify(&roots, SUBJECT_KEY, Timestamp(20)).unwrap();
    assert_eq!(leaf.access, Some(Access::READ));

    let wider = assigned_chain(&root_signer, &process, Some(Access::READ), range(&[12], &[14]), Some(read_write));
    assert!(wider.verify(&roots, SUBJECT_KEY, Timestamp(20)).is_err());
    let leaf_without = assigned_chain(&root_signer, &process, Some(Access::READ), range(&[12], &[14]), None);
    assert!(leaf_without.verify(&roots, SUBJECT_KEY, Timestamp(20)).is_err());
    let delegation_without = assigned_chain(&root_signer, &process, None, range(&[12], &[14]), Some(Access::READ));
    assert!(delegation_without.verify(&roots, SUBJECT_KEY, Timestamp(20)).is_err());
}

#[test]
fn access_is_a_tenth_link_element_only_when_present_and_refused_under_other_roots() {
    let root_signer = signer(1);
    let leaf = |access| Leaf {
        cell: cell(),
        pool: pool(),
        root: RootRef::Operator(root_id("custodian")),
        root_version: 1,
        parent_digest: [0; 32],
        subject_key: SUBJECT_KEY,
        coverage: Coverage::Pool,
        rights: RightSet::only(Right::Read),
        expires_at: Timestamp(100),
        access,
    };
    let plain = leaf(None).encode_cbor();
    let assigned = leaf(Some(Access::SHAPE)).encode_cbor();
    assert_eq!(plain[0], 0x89);
    assert_eq!(assigned[0], 0x8a);
    assert_eq!(&assigned[1..assigned.len() - 1], &plain[1..]);
    assert_eq!(*assigned.last().unwrap(), 4);
    assert_eq!(Leaf::decode_cbor(&assigned), Some(leaf(Some(Access::SHAPE))));
    let mut zero = assigned.clone();
    *zero.last_mut().unwrap() = 0;
    assert_eq!(Leaf::decode_cbor(&zero), None);

    let roots = register_root(single(&root_signer), Coverage::Pool, RightSet::ALL);
    let signed = Signed::sign(&leaf(Some(Access::READ)), &root_signer).unwrap();
    let chain = Chain::single_leaf(cell(), pool(), RootRef::Operator(root_id("custodian")), 1, signed).unwrap();
    assert!(chain.verify(&roots, SUBJECT_KEY, Timestamp(20)).is_err());
}

#[test]
fn the_assignment_root_covers_the_pool() {
    let key = signer(1);
    assert!(RootSet::genesis()
        .apply(RootTransition::Register {
            id: root_id(crate::access::ASSIGNMENT_ROOT),
            ceiling: RootCeiling { coverage: range(&[1], &[2]), rights: RightSet::only(Right::Read) },
            rule: single(&key),
        })
        .is_err());
    assert_eq!(assignment_roots(&key).version(), 1);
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
        signature: Vec::new(),
    };
    let statement = rotation.statement(&cell(), &pool()).unwrap();
    rotation.signature = Signed::sign(&statement, &k1).unwrap().into_bytes();
    let rotated = widened
        .apply(RootTransition::Rotate { cell: cell(), pool: pool(), rotation })
        .unwrap();
    assert_eq!(rotated.version(), 3);
    assert_eq!(rotated.root(&root_id("custodian")).unwrap().rule(), &single(&k2));

    let removed = rotated.apply(RootTransition::Remove { id: root_id("custodian") }).unwrap();
    assert_eq!(removed.version(), 4);
    assert!(removed.roots().is_empty());
}
