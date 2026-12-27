use super::*;

const DB: [u8; 16] = [4; 16];
const SUBJECT_KEY: KeyDigest = [9; 32];

fn cell() -> CellName {
    CellName::try_from("cell".to_owned()).unwrap()
}

fn pool() -> PoolName {
    PoolName::try_from("pool".to_owned()).unwrap()
}

/// The roots a node of `pool()` admits under: `set` as the cell's grant roots, and no pool signer.
fn in_pool(set: &RootSet) -> PoolRoots {
    PoolRoots::new(cell(), pool(), set.clone(), None)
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
            ceiling: RootCeiling { pool_ceiling: crate::capability::PoolCeiling::CellWide, coverage, rights },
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
    let first = Delegation {
        pool_ceiling: crate::capability::PoolCeiling::CellWide,
        cell: cell(),
        root: root.clone(),
        root_version: 1,
        parent_digest: [0; 32],
        delegate: delegate_signer.public_key().clone(),
        coverage: first_coverage,
        rights: first_rights,
        expires_at: Timestamp(first_expiry),
        access: None,
    };
    let parent_digest = Chain::link_digest(&first);
    let first = Signed::sign(&first, root_signer).unwrap();
    let leaf = Signed::sign(
        &Leaf {
            pool_ceiling: crate::capability::PoolCeiling::CellWide,
            cell: cell(),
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
    Chain::delegated(cell(), root, 1, first, Vec::new(), leaf).unwrap()
}

#[test]
fn admits_a_canonical_cose_chain_and_checks_pure_birth_key_and_label_coverage() {
    let root_signer = signer(1);
    let delegate_signer = signer(2);
    let roots = register_root(single(&root_signer), Coverage::Cell, RightSet::ALL);
    let labels = LabelCoverage::Only(ScopeGrant {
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

    let leaf = decoded.verify(&in_pool(&roots), SUBJECT_KEY, Timestamp(20)).unwrap();
    assert_eq!(leaf.rights, RightSet::only(Right::Read));
    assert!(leaf.coverage.admits(AccessTarget::Database {
        id: DB,
        birth_key: &[10],
        labels: &LabelCoverage::Only(ScopeGrant {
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
    assert!(decoded.verify(&in_pool(&roots), [8; 32], Timestamp(20)).is_err());
    assert!(decoded.verify(&in_pool(&roots), SUBJECT_KEY, Timestamp(80)).is_err());
}

#[test]
fn refuses_coverage_rights_and_expiry_widening_across_links() {
    let root_signer = signer(1);
    let delegate_signer = signer(2);
    let roots = register_root(single(&root_signer), Coverage::Cell, RightSet::only(Right::Read).with(Right::ReadFootprint));

    let wider_coverage = delegated_chain(
        &root_signer,
        &delegate_signer,
        range(&[10], &[20]),
        RightSet::only(Right::Read),
        Coverage::Cell,
        RightSet::only(Right::Read),
        100,
        80,
    );
    assert!(wider_coverage.verify(&in_pool(&roots), SUBJECT_KEY, Timestamp(20)).is_err());

    let wider_rights = delegated_chain(
        &root_signer,
        &delegate_signer,
        Coverage::Cell,
        RightSet::only(Right::ReadFootprint),
        Coverage::Cell,
        RightSet::only(Right::ReadFootprint).with(Right::Read),
        100,
        80,
    );
    assert!(wider_rights.verify(&in_pool(&roots), SUBJECT_KEY, Timestamp(20)).is_err());

    let longer_expiry = delegated_chain(
        &root_signer,
        &delegate_signer,
        Coverage::Cell,
        RightSet::only(Right::Read),
        range(&[10], &[20]),
        RightSet::only(Right::Read),
        80,
        100,
    );
    assert!(longer_expiry.verify(&in_pool(&roots), SUBJECT_KEY, Timestamp(20)).is_err());
}

#[test]
fn a_delegate_signs_each_later_link_and_a_chain_has_at_most_eight_links() {
    let root = RootRef::Operator(root_id("custodian"));
    let mut delegations = Vec::new();
    let mut parent = [0u8; 32];
    let mut current_key = signer(10);
    let single_roots = register_root(single(&current_key), Coverage::Cell, RightSet::only(Right::Read));
    for hop in 0..MAX_DELEGATIONS {
        let next_key = signer(20 + hop as u8);
        let link = Delegation {
            pool_ceiling: crate::capability::PoolCeiling::CellWide,
            cell: cell(),
            root: root.clone(),
            root_version: 1,
            parent_digest: parent,
            delegate: next_key.public_key().clone(),
            coverage: Coverage::Cell,
            rights: RightSet::only(Right::Read),
            expires_at: Timestamp(100),
            access: None,
        };
        parent = Chain::link_digest(&link);
        delegations.push(Signed::sign(&link, &current_key).unwrap());
        current_key = next_key;
    }
    let final_leaf = Signed::sign(
        &Leaf {
            pool_ceiling: crate::capability::PoolCeiling::CellWide,
            cell: cell(),
            root: root.clone(),
            root_version: 1,
            parent_digest: parent,
            subject_key: SUBJECT_KEY,
            coverage: Coverage::Cell,
            rights: RightSet::only(Right::Read),
            expires_at: Timestamp(100),
            access: None,
        },
        &current_key,
    )
    .unwrap();
    let first = delegations[0].clone();
    let rest = delegations[1..].to_vec();
    let eight_links =
        Chain::delegated(cell(), root.clone(), 1, first.clone(), rest.clone(), final_leaf.clone()).unwrap();
    assert_eq!(eight_links.delegation_count(), MAX_DELEGATIONS);
    assert!(eight_links.verify(&in_pool(&single_roots), SUBJECT_KEY, Timestamp(10)).is_ok());
    assert_eq!(Chain::decode_cbor(&eight_links.encode_cbor()).unwrap(), eight_links);
    let mut nine = rest;
    nine.push(delegations[1].clone());
    assert!(Chain::delegated(cell(), root, 1, first, nine, final_leaf).is_err());
}

fn threshold(k: usize, signers: &[&PoolSigner]) -> RootRule {
    RootRule::Threshold(ThresholdRule::new(k, signers.iter().map(|s| s.public_key().clone()).collect()).unwrap())
}

fn custodian_leaf(rights: RightSet) -> Leaf {
    Leaf {
        pool_ceiling: crate::capability::PoolCeiling::CellWide,
        cell: cell(),
        root: RootRef::Operator(root_id("custodian")),
        root_version: 1,
        parent_digest: [0; 32],
        subject_key: SUBJECT_KEY,
        coverage: Coverage::Cell,
        rights,
        expires_at: Timestamp(100),
        access: None,
    }
}

fn root_signed_leaf(leaf: &Leaf, signers: &[&PoolSigner]) -> Result<Chain> {
    let signatures = signers.iter().map(|s| Signed::sign(leaf, *s).unwrap()).collect();
    Chain::single_leaf(cell(), leaf.root.clone(), 1, RootSigned::new(signatures)?)
}

#[test]
fn a_threshold_root_admits_k_distinct_signers_and_refuses_k_minus_one() {
    let (k1, k2, k3) = (signer(1), signer(2), signer(3));
    let roots = register_root(threshold(2, &[&k1, &k2, &k3]), Coverage::Cell, RightSet::only(Right::Read));
    let leaf = custodian_leaf(RightSet::only(Right::Read));

    let one = root_signed_leaf(&leaf, &[&k2]).unwrap();
    assert!(one.verify(&in_pool(&roots), SUBJECT_KEY, Timestamp(10)).is_err());

    for pair in [[&k1, &k2], [&k3, &k1], [&k2, &k3]] {
        let two = root_signed_leaf(&leaf, &pair).unwrap();
        assert_eq!(Chain::decode_cbor(&two.encode_cbor()).unwrap(), two);
        assert_eq!(two.verify(&in_pool(&roots), SUBJECT_KEY, Timestamp(10)).unwrap(), leaf);
    }
    let all = root_signed_leaf(&leaf, &[&k1, &k2, &k3]).unwrap();
    assert!(all.verify(&in_pool(&roots), SUBJECT_KEY, Timestamp(10)).is_ok());

    let outsider = signer(4);
    let with_outsider = root_signed_leaf(&leaf, &[&k1, &outsider]).unwrap();
    assert!(with_outsider.verify(&in_pool(&roots), SUBJECT_KEY, Timestamp(10)).is_err());

    let other = Signed::sign(&custodian_leaf(RightSet::only(Right::Read).with(Right::ReadFootprint)), &k2).unwrap();
    let split = RootSigned::new(vec![Signed::sign(&leaf, &k1).unwrap(), other]).unwrap();
    let split = Chain::single_leaf(cell(), leaf.root.clone(), 1, split).unwrap();
    assert!(split.verify(&in_pool(&roots), SUBJECT_KEY, Timestamp(10)).is_err());
}

/// A P-256 key in PKCS #8, whose scalar is 32 bytes of 9.
const P256_KEY: &[u8] = &[
    0x30, 0x81, 0x87, 0x02, 0x01, 0x00, 0x30, 0x13, 0x06, 0x07, 0x2a, 0x86, 0x48, 0xce, 0x3d, 0x02,
    0x01, 0x06, 0x08, 0x2a, 0x86, 0x48, 0xce, 0x3d, 0x03, 0x01, 0x07, 0x04, 0x6d, 0x30, 0x6b, 0x02,
    0x01, 0x01, 0x04, 0x20, 0x09, 0x09, 0x09, 0x09, 0x09, 0x09, 0x09, 0x09, 0x09, 0x09, 0x09, 0x09,
    0x09, 0x09, 0x09, 0x09, 0x09, 0x09, 0x09, 0x09, 0x09, 0x09, 0x09, 0x09, 0x09, 0x09, 0x09, 0x09,
    0x09, 0x09, 0x09, 0x09, 0xa1, 0x44, 0x03, 0x42, 0x00, 0x04, 0x71, 0x35, 0xfa, 0x4f, 0xd9, 0x3a,
    0x09, 0xdc, 0xe9, 0x8b, 0xbf, 0x68, 0x1b, 0x4b, 0xfc, 0xf5, 0x0e, 0x7c, 0x0d, 0x63, 0x54, 0xe6,
    0x2a, 0xfb, 0x0b, 0xff, 0x2a, 0x34, 0x29, 0x61, 0x78, 0x65, 0xed, 0x4c, 0x1f, 0x02, 0xdd, 0xb9,
    0x02, 0x3e, 0xe5, 0x6a, 0x55, 0x7e, 0x51, 0x5d, 0x6a, 0x9d, 0xc6, 0x6c, 0x11, 0xf2, 0x20, 0x96,
    0x0d, 0xe5, 0x94, 0x33, 0x4d, 0xf5, 0x88, 0x77, 0x67, 0x24,
];

#[test]
fn one_required_signature_does_not_excuse_a_conflicting_second_signature() {
    let (a, b) = (signer(1), signer(2));
    let rule = threshold(1, &[&a, &b]);
    let first = custodian_leaf(RightSet::only(Right::Read));
    let other = custodian_leaf(RightSet::only(Right::Write));
    let signed = RootSigned::new(vec![Signed::sign(&first, &a).unwrap(), Signed::sign(&other, &b).unwrap()]).unwrap();
    assert!(rule.verify(&signed).is_none());
}

#[test]
fn a_threshold_root_refuses_a_duplicate_signer() {
    let leaf = custodian_leaf(RightSet::only(Right::Read));
    let once = Signed::sign(&leaf, &signer(1)).unwrap();
    assert!(RootSigned::new(vec![once.clone(), once]).is_err());

    let p256 = SigningKey::from_pkcs8(P256_KEY).unwrap();
    let k2 = signer(2);
    let roots = register_root(
        RootRule::Threshold(ThresholdRule::new(2, vec![p256.public_key().clone(), k2.public_key().clone()]).unwrap()),
        Coverage::Cell,
        RightSet::only(Right::Read),
    );
    let first = Signed::sign(&leaf, &p256).unwrap();
    let second = Signed::sign(&leaf, &p256).unwrap();
    assert_ne!(first, second, "ECDSA signs the same content twice with different bytes");
    let duplicate = RootSigned::new(vec![first.clone(), second]).unwrap();
    let duplicate = Chain::single_leaf(cell(), leaf.root.clone(), 1, duplicate).unwrap();
    assert!(duplicate.verify(&in_pool(&roots), SUBJECT_KEY, Timestamp(10)).is_err());

    let distinct = RootSigned::new(vec![first, Signed::sign(&leaf, &k2).unwrap()]).unwrap();
    let distinct = Chain::single_leaf(cell(), leaf.root.clone(), 1, distinct).unwrap();
    assert!(distinct.verify(&in_pool(&roots), SUBJECT_KEY, Timestamp(10)).is_ok());
}

#[test]
fn a_threshold_rule_is_valid_by_construction_and_canonical() {
    let (k1, k2, k3) = (signer(1), signer(2), signer(3));
    assert!(ThresholdRule::new(0, vec![k1.public_key().clone(), k2.public_key().clone()]).is_err());
    assert!(ThresholdRule::new(3, vec![k1.public_key().clone(), k2.public_key().clone()]).is_err());
    assert!(ThresholdRule::new(1, vec![k1.public_key().clone()]).is_err(), "one key is the single rule");
    assert!(ThresholdRule::new(1, vec![k1.public_key().clone(), k1.public_key().clone()]).is_err());
    let many = (0..=MAX_KEYS as u8).map(|seed| signer(100 + seed).public_key().clone()).collect();
    assert!(ThresholdRule::new(1, many).is_err());

    let keys = |signers: [&PoolSigner; 3]| signers.map(|s| s.public_key().clone()).to_vec();
    let forward = ThresholdRule::new(2, keys([&k1, &k2, &k3])).unwrap();
    let backward = ThresholdRule::new(2, keys([&k3, &k2, &k1])).unwrap();
    assert_eq!(forward, backward);
    let rule = RootRule::Threshold(forward);
    let json = serde_json::to_value(&rule).unwrap();
    assert_eq!(json["kind"], "threshold");
    assert_eq!(serde_json::from_value::<RootRule>(json).unwrap(), rule);
    let invalid = serde_json::json!({"kind": "threshold", "k": 3, "keys": [k1.public_key(), k2.public_key()]});
    assert!(serde_json::from_value::<RootRule>(invalid).is_err());

    let mut encoder = Writer::new();
    encode_rule(&mut encoder, &rule);
    assert_eq!(decode_rule(&mut Reader::new(&encoder.finish())), Some(rule));
    let mut one_key = Writer::new();
    one_key.array(3).u8(1).u64(1).array(1).bytes(k1.public_key().spki());
    assert!(decode_rule(&mut Reader::new(&one_key.finish())).is_none());
}

#[test]
fn a_single_root_admits_exactly_its_one_signature_in_the_single_key_encoding() {
    let k1 = signer(1);
    let k2 = signer(2);
    let roots = register_root(single(&k1), Coverage::Cell, RightSet::only(Right::Read));
    let leaf = custodian_leaf(RightSet::only(Right::Read));
    let signed = Signed::sign(&leaf, &k1).unwrap();
    let chain = Chain::single_leaf(cell(), leaf.root.clone(), 1, signed.clone()).unwrap();
    assert_eq!(chain.verify(&in_pool(&roots), SUBJECT_KEY, Timestamp(10)).unwrap(), leaf);

    let mut expected = Writer::new();
    expected.array(5).str("cell");
    encode_root_ref(&mut expected, &leaf.root);
    expected.u64(1).array(0).bytes(signed.as_bytes());
    assert_eq!(chain.encode_cbor(), expected.finish());

    let two = root_signed_leaf(&leaf, &[&k1, &k2]).unwrap();
    assert!(two.verify(&in_pool(&roots), SUBJECT_KEY, Timestamp(10)).is_err());
    let mut one_in_an_array = Writer::new();
    one_in_an_array.array(5).str("cell");
    encode_root_ref(&mut one_in_an_array, &leaf.root);
    one_in_an_array.u64(1).array(0).array(1).bytes(signed.as_bytes());
    assert!(Chain::decode_cbor(&one_in_an_array.finish()).is_err());
}

#[test]
fn a_threshold_root_signs_the_first_delegation_and_its_digest_ignores_how_many_signed() {
    let (k1, k2) = (signer(1), signer(2));
    let delegate = signer(3);
    let roots = register_root(threshold(2, &[&k1, &k2]), Coverage::Cell, RightSet::only(Right::Read));
    let root = RootRef::Operator(root_id("custodian"));
    let first = Delegation {
        pool_ceiling: crate::capability::PoolCeiling::CellWide,
        cell: cell(),
        root: root.clone(),
        root_version: 1,
        parent_digest: [0; 32],
        delegate: delegate.public_key().clone(),
        coverage: Coverage::Cell,
        rights: RightSet::only(Right::Read),
        expires_at: Timestamp(100),
        access: None,
    };
    let leaf = Leaf { parent_digest: Chain::link_digest(&first), ..custodian_leaf(RightSet::only(Right::Read)) };
    let signed_first =
        RootSigned::new(vec![Signed::sign(&first, &k1).unwrap(), Signed::sign(&first, &k2).unwrap()]).unwrap();
    let signed_leaf = Signed::sign(&leaf, &delegate).unwrap();
    let chain = Chain::delegated(cell(), root.clone(), 1, signed_first, Vec::new(), signed_leaf.clone()).unwrap();
    assert_eq!(Chain::decode_cbor(&chain.encode_cbor()).unwrap(), chain);
    assert!(chain.verify(&in_pool(&roots), SUBJECT_KEY, Timestamp(10)).is_ok());

    let one_signer =
        Chain::delegated(cell(), root, 1, Signed::sign(&first, &k1).unwrap(), Vec::new(), signed_leaf).unwrap();
    assert!(one_signer.verify(&in_pool(&roots), SUBJECT_KEY, Timestamp(10)).is_err());
}

#[test]
fn externally_signed_threshold_chain_matches_synchronous_chain_bytes() {
    let (k1, k2) = (signer(1), signer(2));
    let roots = register_root(threshold(2, &[&k1, &k2]), Coverage::Cell, RightSet::only(Right::Read));
    let leaf = custodian_leaf(RightSet::only(Right::Read));
    let prepared = Signed::prepare(&leaf, SignatureAlgorithm::Ed25519).unwrap();
    let signatures = [&k2, &k1].map(|signer| {
        prepared.attach(&signer.sign_cose(prepared.signing_bytes()).unwrap()).unwrap()
    });
    let external = Chain::single_leaf(
        cell(), leaf.root.clone(), 1, RootSigned::new(signatures.into()).unwrap(),
    )
    .unwrap();

    assert_eq!(external.encode_cbor(), root_signed_leaf(&leaf, &[&k1, &k2]).unwrap().encode_cbor());
    assert_eq!(external.verify(&in_pool(&roots), SUBJECT_KEY, Timestamp(10)).unwrap(), leaf);
}

#[test]
fn leafless_prefix_verifies_round_trips_and_extends_to_a_complete_chain() {
    let (issuer, cosigner, delegate, next) = (signer(1), signer(2), signer(3), signer(4));
    let rights = RightSet::only(Right::Read);
    let roots = in_pool(&register_root(threshold(2, &[&issuer, &cosigner]), Coverage::Cell, rights));
    let first = Delegation {
        pool_ceiling: crate::capability::PoolCeiling::CellWide,
        cell: cell(),
        root: RootRef::Operator(root_id("custodian")),
        root_version: 1,
        parent_digest: [0; 32],
        delegate: delegate.public_key().clone(),
        coverage: Coverage::Cell,
        rights,
        expires_at: Timestamp(2 * MAX_LEAF_MICROS),
        access: None,
    };
    let signed_first = RootSigned::new(vec![
        Signed::sign(&first, &cosigner).unwrap(),
        Signed::sign(&first, &issuer).unwrap(),
    ])
    .unwrap();
    let prefix = Prefix::new(cell(), first.root.clone(), 1, signed_first.clone()).unwrap();
    let bytes = prefix.encode_cbor();
    let received = Prefix::decode_cbor(&bytes).unwrap();
    assert_eq!(received, prefix);
    assert_eq!(received.unverified_delegations().unwrap(), [first.clone()]);
    assert_eq!(received.verify(&roots, Timestamp(10)).unwrap(), first);
    assert!(received.verify(&roots, first.expires_at).is_err());
    assert!(Chain::decode_cbor(&bytes).is_err());

    let child = Delegation {
        parent_digest: Chain::link_digest(&first),
        delegate: next.public_key().clone(),
        coverage: db_coverage(DB, b"birth", LabelCoverage::All),
        expires_at: Timestamp(100),
        ..first.clone()
    };
    let signed_child = Signed::sign(&child, &delegate).unwrap();
    let extended = received.clone().delegate(signed_child.clone()).unwrap();
    let extended = Prefix::decode_cbor(&extended.encode_cbor()).unwrap();
    assert_eq!(extended.unverified_delegations().unwrap(), [first.clone(), child.clone()]);
    assert_eq!(extended.verify(&roots, Timestamp(10)).unwrap(), child);

    let wrong_key = received.clone().delegate(Signed::sign(&child, &issuer).unwrap()).unwrap();
    assert!(wrong_key.verify(&roots, Timestamp(10)).is_err());
    let wider = Delegation { rights: rights.with(Right::Write), ..child.clone() };
    let wider = received.delegate(Signed::sign(&wider, &delegate).unwrap()).unwrap();
    assert!(wider.verify(&roots, Timestamp(10)).is_err());

    let leaf = Leaf {
        parent_digest: Chain::link_digest(&child),
        coverage: child.coverage.clone(),
        ..custodian_leaf(rights)
    };
    let signed_leaf = Signed::sign(&leaf, &next).unwrap();
    let finished = extended.clone().finish(signed_leaf.clone()).unwrap();
    let synchronous = Chain::delegated(cell(), first.root, 1, signed_first, vec![signed_child], signed_leaf).unwrap();
    assert_eq!(finished.encode_cbor(), synchronous.encode_cbor());
    assert_eq!(finished.unverified_leaf().unwrap(), leaf);
    assert_eq!(finished.verify(&roots, SUBJECT_KEY, Timestamp(10)).unwrap(), leaf);
    let member = delegate.public_key().digest();
    assert_eq!(finished.verify_member(&roots, SUBJECT_KEY, Timestamp(10)).unwrap().1, Some(member));
    assert_ne!(member, next.public_key().digest());
    assert!(finished.verify_member(&roots, SUBJECT_KEY, child.expires_at).is_err());
    let replacement_leaf = Leaf { subject_key: [8; 32], ..leaf };
    let replacement = extended.finish(Signed::sign(&replacement_leaf, &next).unwrap()).unwrap();
    assert!(replacement.verify_member(&roots, SUBJECT_KEY, Timestamp(10)).is_err());
    assert_eq!(replacement.verify_member(&roots, [8; 32], Timestamp(10)).unwrap().1, Some(member));
    assert!(Prefix::decode_cbor(&finished.encode_cbor()).is_err());
}

#[test]
fn prefix_refuses_noncanonical_empty_and_oversized_encodings() {
    let root = RootRef::Operator(root_id("custodian"));
    let signed = Signed::<Delegation>::from_bytes(&[0]).unwrap();
    let prefix = Prefix::new(cell(), root.clone(), 1, signed.clone()).unwrap();
    let bytes = prefix.encode_cbor();
    let mut overlong_array = vec![0x98, 4];
    overlong_array.extend_from_slice(&bytes[1..]);
    assert!(Prefix::decode_cbor(&overlong_array).is_err());
    let mut trailing = bytes;
    trailing.push(0);
    assert!(Prefix::decode_cbor(&trailing).is_err());

    let mut empty = Writer::new();
    empty.array(4);
    Coordinates::new(cell(), root.clone(), 1).unwrap().encode(&mut empty);
    empty.array(0);
    assert!(Prefix::decode_cbor(&empty.finish()).is_err());
    assert!(Prefix::decode_cbor(&vec![0; MAX_CHAIN_BYTES + 1]).is_err());
    assert!(Prefix::new(cell(), root.clone(), 0, signed.clone()).is_err());
    assert!(Prefix::new(cell(), RootRef::PoolSigner { pool: pool() }, 1, signed.clone()).is_err());

    let mut full = prefix;
    for _ in 1..MAX_DELEGATIONS {
        full = full.delegate(signed.clone()).unwrap();
    }
    assert!(full.delegate(signed).is_err());
    let large = vec![0; MAX_CHAIN_BYTES / 2];
    let signed = Signed::<Delegation>::from_bytes(&large).unwrap();
    let prefix = Prefix::new(cell(), root, 1, signed.clone()).unwrap();
    assert!(prefix.clone().delegate(signed).is_err());
    assert!(prefix.finish(Signed::<Leaf>::from_bytes(&large).unwrap()).is_err());
}

#[test]
fn capability_v3_matches_golden_vectors_and_rejects_v2_signatures() {
    let vectors: serde_json::Value =
        serde_json::from_str(include_str!("../../testdata/capability-v3.json")).unwrap();
    let retired: serde_json::Value =
        serde_json::from_str(include_str!("../../testdata/capability-v2.json")).unwrap();
    let (assignment_key, k1, k2, delegate) = (signer(7), signer(1), signer(2), signer(3));
    let rights = RightSet::only(Right::Read).with(Right::ReadProtected);
    let assignment_access = Access::from_bits(3).unwrap();
    let assignment_issuers = [&assignment_key];
    let threshold_issuers = [&k1, &k2];
    let cases = [
        ("assignment", ASSIGNMENT_ROOT, single(&assignment_key), assignment_issuers.as_slice(),
            rights.with(Right::Write), 1_000, Some(assignment_access), PoolCeiling::CellWide),
        ("operator_threshold", "usher", threshold(2, &threshold_issuers), threshold_issuers.as_slice(),
            RightSet::ALL, 300_000_010, None, PoolCeiling::only(pool())),
    ];
    for (name, root_name, rule, issuers, delegation_rights, delegation_expiry, access, pool_ceiling) in cases {
        let expected = &vectors[name];
        let prefix_bytes = URL_SAFE_NO_PAD.decode(expected["prefix_cbor_base64url"].as_str().unwrap()).unwrap();
        let chain_bytes = URL_SAFE_NO_PAD.decode(expected["chain_cbor_base64url"].as_str().unwrap()).unwrap();
        let id = root_id(root_name);
        let roots = RootSet::genesis().apply(RootTransition::Register {
            id: id.clone(),
            ceiling: RootCeiling { pool_ceiling: crate::capability::PoolCeiling::CellWide, coverage: Coverage::Cell, rights: RightSet::ALL },
            rule,
        }).unwrap();
        let roots = in_pool(&roots);
        let old_chain = URL_SAFE_NO_PAD.decode(retired[name]["chain_cbor_base64url"].as_str().unwrap()).unwrap();
        assert!(Chain::decode_cbor(&old_chain).and_then(|chain| chain.verify(&roots, SUBJECT_KEY, Timestamp(20))).is_err(), "{name}");
        let root = RootRef::Operator(id);
        let coverage = db_coverage(DB, &DB, LabelCoverage::All);
        let delegation = Delegation {
            pool_ceiling: pool_ceiling.clone(),
            cell: cell(),
            root: root.clone(),
            root_version: 1,
            parent_digest: [0; 32],
            delegate: delegate.public_key().clone(),
            coverage: coverage.clone(),
            rights: delegation_rights,
            expires_at: Timestamp(delegation_expiry),
            access,
        };
        let parent_digest = Chain::link_digest(&delegation);
        let digest_hex: String = parent_digest.iter().map(|byte| format!("{byte:02x}")).collect();
        assert_eq!(digest_hex, expected["parent_digest_hex"].as_str().unwrap(), "{name}");
        let leaf = Leaf {
            pool_ceiling,
            cell: cell(),
            root: root.clone(),
            root_version: 1,
            parent_digest,
            subject_key: SUBJECT_KEY,
            coverage,
            rights,
            expires_at: Timestamp(100),
            access: access.map(|_| Access::from_bits(1).unwrap()),
        };
        let prepared = Signed::prepare(&delegation, SignatureAlgorithm::Ed25519).unwrap();
        let signatures = issuers.iter().map(|issuer| {
            prepared.attach(&issuer.sign_cose(prepared.signing_bytes()).unwrap()).unwrap()
        }).collect();
        let prefix = Prefix::new(cell(), root, 1, RootSigned::new(signatures).unwrap()).unwrap();
        assert_eq!(prefix.encode_cbor(), prefix_bytes, "{name}");
        let decoded_prefix = Prefix::decode_cbor(&prefix_bytes).unwrap();
        assert_eq!(decoded_prefix.verify(&roots, Timestamp(20)).unwrap(), delegation, "{name}");
        assert_eq!(decoded_prefix.finish(Signed::sign(&leaf, &delegate).unwrap()).unwrap().encode_cbor(), chain_bytes, "{name}");
        let decoded_chain = Chain::decode_cbor(&chain_bytes).unwrap();
        assert_eq!(decoded_chain.encode_cbor(), chain_bytes, "{name}");
        assert_eq!(decoded_chain.verify(&roots, SUBJECT_KEY, Timestamp(20)).unwrap(), leaf, "{name}");
    }
}

#[test]
fn root_ceiling_recognizes_live_rights_and_refuses_retired_bits() {
    let ceiling = RootCeiling { pool_ceiling: crate::capability::PoolCeiling::CellWide, coverage: Coverage::Cell, rights: RightSet::ALL };
    let mut encoder = Writer::new();
    encode_ceiling(&mut encoder, &ceiling);
    let bytes = encoder.finish();
    assert_eq!(bytes, [0x84, 1, 0x81, 0, 0x81, 0, 0x18, 0x7f]);
    assert_eq!(decode_ceiling(&mut Reader::new(&bytes)), Some(ceiling));
    assert_eq!(decode_ceiling(&mut Reader::new(&[0x82, 0x81, 0, 0x18, 0x7f])), None);
    assert_eq!(decode_ceiling(&mut Reader::new(&[0x84, 1, 0x81, 0, 0x81, 0, 0x18, 0x80])), None);
    assert_eq!(decode_ceiling(&mut Reader::new(&[0x84, 1, 0x81, 0, 0x81, 0, 0x19, 0x01, 0x00])), None);
}

#[test]
fn signed_pool_lists_require_nonempty_increasing_unique_names() {
    let b = PoolName::try_from("b".to_owned()).unwrap();
    let a = PoolName::try_from("a".to_owned()).unwrap();
    let canonical = PoolCeiling::Pools { pools: NonemptyPools::try_from(vec![b, a.clone()]).unwrap() };
    let mut encoder = Writer::new();
    encode_pool_ceiling(&mut encoder, &canonical);
    let bytes = encoder.finish();
    assert_eq!(bytes, [0x82, 1, 0x82, 0x61, b'a', 0x61, b'b']);
    assert_eq!(decode_pool_ceiling(&mut Reader::new(&bytes)), Some(canonical));
    for rejected in [
        [0x82, 1, 0x82, 0x61, b'a', 0x61, b'a'].as_slice(),
        [0x82, 1, 0x82, 0x61, b'b', 0x61, b'a'].as_slice(),
        [0x82, 1, 0x80].as_slice(),
    ] {
        assert_eq!(decode_pool_ceiling(&mut Reader::new(rejected)), None);
    }
    assert!(NonemptyPools::try_from(vec![a.clone(), a]).is_err());
}

#[test]
fn a_fresh_capability_admission_cannot_widen_the_signed_pool_ceiling() {
    let operator = signer(1);
    let delegate = signer(2);
    let rights = RightSet::only(Right::Read);
    let home = in_pool(&register_root(single(&operator), Coverage::Cell, rights));
    let remote_pool = PoolName::try_from("remote".to_owned()).unwrap();
    let remote = PoolRoots::new(home.cell().clone(), remote_pool.clone(), home.roots().clone(), None);
    let allowed_pool = PoolCeiling::only(pool());
    let root = RootRef::Operator(root_id("custodian"));
    let signed = |parent_pool: PoolCeiling, leaf_pool| {
        let parent = Delegation {
            pool_ceiling: parent_pool, cell: cell(), root: root.clone(), root_version: 1,
            parent_digest: [0; 32], delegate: delegate.public_key().clone(), coverage: Coverage::Cell,
            rights, expires_at: Timestamp(100), access: None,
        };
        let leaf = Leaf {
            pool_ceiling: leaf_pool, parent_digest: Chain::link_digest(&parent),
            ..custodian_leaf(rights)
        };
        Chain::delegated(cell(), root.clone(), 1, Signed::sign(&parent, &operator).unwrap(), Vec::new(),
            Signed::sign(&leaf, &delegate).unwrap()).unwrap()
    };

    let exact = signed(allowed_pool.clone(), allowed_pool.clone());
    assert!(exact.verify(&home, SUBJECT_KEY, Timestamp(20)).is_ok());
    assert!(exact.verify(&remote, SUBJECT_KEY, Timestamp(20)).is_err());
    assert!(signed(allowed_pool.clone(), PoolCeiling::CellWide).verify(&home, SUBJECT_KEY, Timestamp(20)).is_err());
    assert!(signed(allowed_pool, PoolCeiling::only(remote_pool)).verify(&remote, SUBJECT_KEY, Timestamp(20)).is_err());

    let portable = signed(PoolCeiling::CellWide, PoolCeiling::CellWide);
    assert!(portable.verify(&home, SUBJECT_KEY, Timestamp(20)).is_ok());
    assert!(portable.verify(&remote, SUBJECT_KEY, Timestamp(20)).is_ok());
}

#[test]
fn a_threshold_rotation_needs_k_distinct_signers_of_the_current_rule() {
    let (k1, k2, k3) = (signer(1), signer(2), signer(3));
    let ceiling = RootCeiling { pool_ceiling: crate::capability::PoolCeiling::CellWide, coverage: Coverage::Cell, rights: RightSet::only(Right::Read) };
    let id = root_id("custodian");
    let set = register_root(threshold(2, &[&k1, &k2, &k3]), Coverage::Cell, RightSet::only(Right::Read));
    let rotation = |signers: &[&PoolSigner]| {
        let mut rotation = Rotation {
            root_id: id.clone(),
            from_version: 1,
            ceiling: ceiling.clone(),
            rule: single(&k3),
            signatures: Vec::new(),
        };
        let statement = rotation.statement(&cell()).unwrap();
        rotation.signatures = signers.iter().map(|s| Signed::sign(&statement, *s).unwrap().into_detached().unwrap()).collect();
        rotation
    };
    for insufficient in [rotation(&[&k1]), rotation(&[&k1, &k1])] {
        assert!(matches!(set.rotate(&cell(), &insufficient), Err(error) if error.code == crate::errors::ROOT_ROTATION_SIGNATURES));
    }
    let signed = rotation(&[&k2, &k1]);
    let other_cell = CellName::try_from("other".to_owned()).unwrap();
    assert!(matches!(set.rotate(&other_cell, &signed), Err(error) if error.code == crate::errors::ROOT_ROTATION_SIGNATURES));
    let RotationDecision::Publish(rotated) = set.rotate(&cell(), &signed).unwrap() else { panic!("expected publication") };
    assert_eq!(rotated.root(&id).unwrap().rule(), &single(&k3));
    assert!(matches!(rotated.rotate(&cell(), &signed), Ok(RotationDecision::Replay(2))));
    assert!(matches!(rotated.rotate(&cell(), &rotation(&[&k1])), Err(error) if error.code == crate::errors::ROOT_ROTATION_SIGNATURES));
    let other = rotated.apply(RootTransition::Register { id: root_id("other"), ceiling, rule: single(&k1) }).unwrap();
    assert!(matches!(other.rotate(&cell(), &signed), Ok(RotationDecision::Replay(2))));
}

fn assignment_roots(key: &PoolSigner) -> RootSet {
    RootSet::genesis()
        .apply(RootTransition::Register {
            id: root_id(crate::access::ASSIGNMENT_ROOT),
            ceiling: RootCeiling { pool_ceiling: crate::capability::PoolCeiling::CellWide, coverage: Coverage::Cell, rights: RightSet::DATABASE_ALL.with(Right::HandoffWriter) },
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
    let first = Delegation {
        pool_ceiling: crate::capability::PoolCeiling::CellWide,
        cell: cell(),
        root: root.clone(),
        root_version: 1,
        parent_digest: [0; 32],
        delegate: process.public_key().clone(),
        coverage: range(&[10], &[20]),
        rights: RightSet::DATABASE_ALL.with(Right::HandoffWriter),
        expires_at: Timestamp(100),
        access: delegation_access,
    };
    let leaf = Signed::sign(
        &Leaf {
            pool_ceiling: crate::capability::PoolCeiling::CellWide,
            cell: cell(),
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
    Chain::delegated(cell(), root, 1, Signed::sign(&first, root_signer).unwrap(), Vec::new(), leaf).unwrap()
}

#[test]
fn an_assigned_chain_carries_access_on_every_link_never_wider_than_its_parent() {
    let root_signer = signer(1);
    let process = signer(2);
    let roots = assignment_roots(&root_signer);
    let read_write = Access::READ.union(Access::WRITE);

    let narrowed = assigned_chain(&root_signer, &process, Some(read_write), range(&[12], &[14]), Some(Access::READ));
    assert_eq!(Chain::decode_cbor(&narrowed.encode_cbor()).unwrap(), narrowed);
    let leaf = narrowed.verify(&in_pool(&roots), SUBJECT_KEY, Timestamp(20)).unwrap();
    assert_eq!(leaf.access, Some(Access::READ));

    let wider = assigned_chain(&root_signer, &process, Some(Access::READ), range(&[12], &[14]), Some(read_write));
    assert!(wider.verify(&in_pool(&roots), SUBJECT_KEY, Timestamp(20)).is_err());
    let every_other = Access::from_bits(0x17ff & !Access::DROP.bits()).unwrap();
    let gained = assigned_chain(&root_signer, &process, Some(every_other), range(&[12], &[14]), Some(Access::DROP));
    assert!(gained.verify(&in_pool(&roots), SUBJECT_KEY, Timestamp(20)).is_err(), "a link that cannot drop passes no such right on");
    let leaf_without = assigned_chain(&root_signer, &process, Some(Access::READ), range(&[12], &[14]), None);
    assert!(leaf_without.verify(&in_pool(&roots), SUBJECT_KEY, Timestamp(20)).is_err());
    let delegation_without = assigned_chain(&root_signer, &process, None, range(&[12], &[14]), Some(Access::READ));
    assert!(delegation_without.verify(&in_pool(&roots), SUBJECT_KEY, Timestamp(20)).is_err());
}

#[test]
fn access_is_a_tenth_link_element_only_when_present_and_refused_under_other_roots() {
    let root_signer = signer(1);
    let leaf = |access| Leaf {
        pool_ceiling: crate::capability::PoolCeiling::CellWide,
        cell: cell(),
        root: RootRef::Operator(root_id("custodian")),
        root_version: 1,
        parent_digest: [0; 32],
        subject_key: SUBJECT_KEY,
        coverage: Coverage::Cell,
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

    let roots = register_root(single(&root_signer), Coverage::Cell, RightSet::ALL);
    let signed = Signed::sign(&leaf(Some(Access::READ)), &root_signer).unwrap();
    let chain = Chain::single_leaf(cell(), RootRef::Operator(root_id("custodian")), 1, signed).unwrap();
    assert!(chain.verify(&in_pool(&roots), SUBJECT_KEY, Timestamp(20)).is_err());
}

#[test]
fn the_assignment_root_covers_the_cell() {
    let key = signer(1);
    assert!(RootSet::genesis()
        .apply(RootTransition::Register {
            id: root_id(crate::access::ASSIGNMENT_ROOT),
            ceiling: RootCeiling { pool_ceiling: crate::capability::PoolCeiling::CellWide, coverage: range(&[1], &[2]), rights: RightSet::only(Right::Read) },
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
        pool_ceiling: crate::capability::PoolCeiling::CellWide,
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
            ceiling: RootCeiling { pool_ceiling: crate::capability::PoolCeiling::CellWide, coverage: range(&[20], &[30]), rights: RightSet::only(Right::Read) },
        })
        .is_err());
    let widened_ceiling = RootCeiling {
        pool_ceiling: crate::capability::PoolCeiling::CellWide,
        coverage: range(&[10], &[20]),
        rights: RightSet::only(Right::Read).with(Right::ReadFootprint),
    };
    let widened = set
        .apply(RootTransition::Widen { id: root_id("custodian"), ceiling: widened_ceiling.clone() })
        .unwrap();
    assert_eq!(widened.version(), 2);

    let mut rotation = Rotation {
        root_id: root_id("custodian"),
        from_version: 2,
        ceiling: widened_ceiling,
        rule: single(&k2),
        signatures: Vec::new(),
    };
    let statement = rotation.statement(&cell()).unwrap();
    rotation.signatures = vec![Signed::sign(&statement, &k1).unwrap().into_detached().unwrap()];
    let RotationDecision::Publish(rotated) = widened.rotate(&cell(), &rotation).unwrap()
        else { panic!("expected publication") };
    assert_eq!(rotated.version(), 3);
    assert_eq!(rotated.root(&root_id("custodian")).unwrap().rule(), &single(&k2));

    let removed = rotated.apply(RootTransition::Remove { id: root_id("custodian") }).unwrap();
    assert_eq!(removed.version(), 4);
    assert!(removed.roots().is_empty());
}

#[test]
fn a_chain_under_a_cell_root_admits_in_every_pool_of_the_cell() {
    let root_signer = signer(1);
    let set = register_root(single(&root_signer), Coverage::Cell, RightSet::only(Right::Read));
    let leaf = custodian_leaf(RightSet::only(Right::Read));
    let chain = root_signed_leaf(&leaf, &[&root_signer]).unwrap();
    for name in ["pool-a", "pool-b", "pool-c"] {
        let pool = PoolName::try_from(name.to_owned()).unwrap();
        assert_eq!(
            chain.verify_member(&PoolRoots::new(cell(), pool, set.clone(), None), SUBJECT_KEY, Timestamp(10)).unwrap(),
            (leaf.clone(), Some(SUBJECT_KEY)),
        );
    }
    assert!(chain.verify(&in_pool(&RootSet::genesis()), SUBJECT_KEY, Timestamp(10)).is_err());
}

#[test]
fn a_pool_signer_chain_admits_only_in_the_pool_it_names() {
    let issuer = PoolSigner::new(1, &[5; 32]);
    let chain = issuer.issue(&cell(), &pool(), DB, vec![1], SUBJECT_KEY, Timestamp(10)).unwrap();
    assert_eq!(chain.root(), &RootRef::PoolSigner { pool: pool() });
    let own = PoolRoots::new(cell(), pool(), RootSet::genesis(), Some(issuer.slot()));
    assert_eq!(chain.verify_member(&own, SUBJECT_KEY, Timestamp(10)).unwrap().1, None);
    let other = PoolRoots::new(cell(), PoolName::try_from("other".to_owned()).unwrap(), RootSet::genesis(), Some(issuer.slot()));
    assert!(chain.verify(&other, SUBJECT_KEY, Timestamp(10)).is_err());
    assert_eq!(Chain::decode_cbor(&chain.encode_cbor()).unwrap(), chain);
}

#[test]
fn equal_root_names_versions_and_signing_keys_do_not_cross_cells() {
    let operator = signer(1);
    let pool_signer = signer(2);
    let read = RightSet::only(Right::Read);
    let roots = register_root(single(&operator), Coverage::Cell, read);
    let foreign = PoolRoots::new(CellName::try_from("elsewhere".to_owned()).unwrap(), pool(), roots.clone(), Some(pool_signer.slot()));
    let local = PoolRoots::new(cell(), pool(), roots, Some(pool_signer.slot()));

    let named_root = root_signed_leaf(&custodian_leaf(read), &[&operator]).unwrap();
    let pool_root = pool_signer.issue(&cell(), &pool(), DB, vec![1], SUBJECT_KEY, Timestamp(10)).unwrap();
    for chain in [named_root, pool_root] {
        assert!(chain.verify(&local, SUBJECT_KEY, Timestamp(10)).is_ok());
        assert!(chain.verify(&foreign, SUBJECT_KEY, Timestamp(10)).is_err());
    }
}

#[test]
fn a_leaf_living_more_than_five_minutes_past_admission_is_refused() {
    let root_signer = signer(1);
    let roots = register_root(single(&root_signer), Coverage::Cell, RightSet::only(Right::Read));
    let now = Timestamp(1_000);
    let lasting = |micros: i64| {
        let leaf = Leaf { expires_at: Timestamp(now.0 + micros), ..custodian_leaf(RightSet::only(Right::Read)) };
        root_signed_leaf(&leaf, &[&root_signer]).unwrap()
    };
    assert!(lasting(MAX_LEAF_MICROS).verify(&in_pool(&roots), SUBJECT_KEY, now).is_ok());
    assert!(lasting(MAX_LEAF_MICROS + 1).verify(&in_pool(&roots), SUBJECT_KEY, now).is_err());
    assert!(lasting(24 * 3_600_000_000).verify(&in_pool(&roots), SUBJECT_KEY, now).is_err());
    assert!(
        lasting(MAX_LEAF_MICROS + 1).verify(&in_pool(&roots), SUBJECT_KEY, Timestamp(now.0 + 1)).is_ok(),
        "the bound is the leaf's remaining life when admitted",
    );

    let delegate = signer(2);
    let read = RightSet::only(Right::Read);
    let delegated = |micros: i64| delegated_chain(
        &root_signer, &delegate, Coverage::Cell, read, Coverage::Cell, read, now.0 + micros, now.0 + MAX_LEAF_MICROS,
    );
    assert!(delegated(MAX_CAPABILITY_HORIZON_MICROS).verify(&in_pool(&roots), SUBJECT_KEY, now).is_ok(), "only the leaf is per use");
    let beyond = delegated(MAX_CAPABILITY_HORIZON_MICROS + 1);
    assert!(beyond.verify(&in_pool(&roots), SUBJECT_KEY, now).is_err(), "no delegation is for longer than the horizon");
    assert!(beyond.verify(&in_pool(&roots), SUBJECT_KEY, Timestamp(now.0 + 1)).is_ok());
}

#[test]
fn a_leaf_bound_to_another_spki_digest_is_refused() {
    let root_signer = signer(1);
    let roots = register_root(single(&root_signer), Coverage::Cell, RightSet::only(Right::Read));
    let client = SigningKey::from_pkcs8(P256_KEY).unwrap();
    let other = SigningKey::from_ed25519_seed(&[9; 32]);
    let leaf = Leaf { subject_key: client.public_key().digest(), ..custodian_leaf(RightSet::only(Right::Read)) };
    let chain = root_signed_leaf(&leaf, &[&root_signer]).unwrap();
    assert!(chain.verify(&in_pool(&roots), client.public_key().digest(), Timestamp(10)).is_ok());
    assert!(chain.verify(&in_pool(&roots), other.public_key().digest(), Timestamp(10)).is_err());
}

#[test]
fn only_whole_cell_coverage_admits_the_cell_wide_route_read() {
    let key = b"birth".to_vec();
    assert!(Coverage::Cell.admits(AccessTarget::Cell));
    assert!(!Coverage::KeyRanges { ranges: vec![KeyRange::bounded(Vec::new(), vec![0xff; 32]).unwrap()] }.admits(AccessTarget::Cell));
    assert!(!Coverage::Database { id: [1; 16], birth_key: key, labels: LabelCoverage::All }.admits(AccessTarget::Cell));
}

#[test]
fn a_grant_reaches_a_target_and_covers_a_grant_by_one_rule() {
    let range = |start: &[u8], end: Option<&[u8]>| KeyRange::new(start.to_vec(), end.map(<[u8]>::to_vec)).unwrap();
    let labels = |names: &[&[u8]]| LabelCoverage::Only(ScopeGrant {
        read: names.iter().map(|name| name.to_vec()).collect(), write: Default::default(),
    });
    let database = |id: u8, key: &[u8], labels: LabelCoverage| Coverage::Database { id: [id; 16], birth_key: key.to_vec(), labels };
    let two = Coverage::KeyRanges { ranges: vec![range(b"b", Some(b"d")), range(b"d", Some(b"f"))] };
    let all = || LabelCoverage::All;
    for (outer, inner, covered) in [
        (Coverage::Cell, two.clone(), true),
        (two.clone(), Coverage::Cell, false),
        (two.clone(), Coverage::KeyRanges { ranges: vec![range(b"d", Some(b"e"))] }, true),
        (two.clone(), Coverage::KeyRanges { ranges: vec![range(b"c", Some(b"e"))] }, false),
        (two.clone(), Coverage::KeyRanges { ranges: vec![range(b"e", None)] }, false),
        (two.clone(), database(1, b"d", labels(&[b"x"])), true),
        (two.clone(), database(1, b"f", all()), false),
        (database(1, b"d", all()), two, false),
        (database(1, b"d", all()), database(1, b"d", labels(&[b"x"])), true),
        (database(1, b"d", labels(&[b"x"])), database(1, b"d", all()), false),
        (database(1, b"d", labels(&[b"x"])), database(1, b"d", labels(&[b"x", b"y"])), false),
        (database(1, b"d", all()), database(2, b"d", all()), false),
        (database(1, b"d", all()), database(1, b"e", all()), false),
    ] {
        assert_eq!(outer.contains(&inner), covered, "{outer:?} {inner:?}");
        let target = match &inner {
            Coverage::Cell => AccessTarget::Pool,
            Coverage::KeyRanges { ranges } => AccessTarget::Feed(ranges),
            Coverage::Database { id, birth_key, labels } => AccessTarget::Database { id: *id, birth_key, labels },
        };
        assert_eq!(outer.admits(target), covered, "{outer:?} {inner:?}");
    }
    assert!(!database(1, b"d", labels(&[b"x"])).admits(AccessTarget::FeedOf { id: [1; 16], birth_key: b"d" }));
}

#[test]
fn a_last_link_that_names_more_than_its_delegate_has_is_refused() {
    let (root_signer, delegate_signer) = (signer(1), signer(2));
    let read = RightSet::only(Right::Read);
    let roots = register_root(single(&root_signer), Coverage::Cell, read);
    let labels = |read: &[&[u8]], write: &[&[u8]]| LabelCoverage::Only(ScopeGrant {
        read: read.iter().map(|label| label.to_vec()).collect(), write: write.iter().map(|label| label.to_vec()).collect(),
    });
    let held = db_coverage(DB, &[10], labels(&[b"a", b"c"], &[b"a"]));
    for (coverage, admitted) in [
        (held.clone(), true),
        (db_coverage(DB, &[10], labels(&[b"c"], &[])), true),
        (db_coverage(DB, &[10], labels(&[b"a", b"b"], &[])), false),
        (db_coverage(DB, &[10], labels(&[b"a"], &[b"c"])), false),
        (db_coverage(DB, &[10], LabelCoverage::All), false),
        (db_coverage([5; 16], &[10], labels(&[b"a"], &[])), false),
        (db_coverage(DB, &[11], labels(&[b"a"], &[])), false),
        (Coverage::Cell, false),
    ] {
        let chain = delegated_chain(&root_signer, &delegate_signer, held.clone(), read, coverage.clone(), read, 100, 80);
        assert_eq!(chain.verify(&in_pool(&roots), SUBJECT_KEY, Timestamp(20)).is_ok(), admitted, "{coverage:?}");
    }
}

#[test]
fn a_join_of_versions_is_reached_only_with_both() {
    let versions = |cell, signer| RootVersions { cell, signer };
    let joined = versions(3, 1).join(versions(2, 4));
    assert_eq!(joined, versions(3, 4));
    assert!(joined.reach(versions(3, 1)) && joined.reach(versions(2, 4)));
    assert!(!versions(3, 3).reach(joined) && !versions(2, 9).reach(joined));
}

#[test]
fn a_ceiling_that_restricts_a_whole_kind_is_refused() {
    let ceiling = |pools: &str, coverage: &str| {
        serde_json::from_str::<RootCeiling>(&format!(r#"{{"pool_ceiling":{pools},"coverage":{coverage},"rights":["read"]}}"#))
    };
    let (every_pool, whole_cell) = (r#"{"kind":"cell_wide"}"#, r#"{"kind":"cell"}"#);
    let whole = ceiling(every_pool, whole_cell).unwrap();
    assert_eq!((whole.pool_ceiling, whole.coverage), (PoolCeiling::CellWide, Coverage::Cell));
    assert!(ceiling(r#"{"kind":"cell_wide","pools":["pool"]}"#, whole_cell).is_err());
    assert!(ceiling(every_pool, r#"{"kind":"cell","ranges":[]}"#).is_err());

    let labels = |text: &str| serde_json::from_str::<LabelCoverage>(text);
    assert_eq!(labels(r#"{"kind":"all"}"#).unwrap(), LabelCoverage::All);
    assert_eq!(labels(r#"{"kind":"only","read":[],"write":[]}"#).unwrap(), LabelCoverage::Only(ScopeGrant::default()));
    for refused in [r#"{"kind":"all","read":[],"write":[]}"#, r#"{"kind":"only","read":[],"write":[],"except":[]}"#] {
        assert!(labels(refused).is_err(), "{refused}");
    }
}

/// A capability of `delegate` under `root`, which is the custodian's or the assignment's.
fn prefix_of(root_name: &str, delegate: &PoolSigner, coverage: Coverage, rights: RightSet, access: Option<Access>, expires_at: i64) -> Prefix {
    let root = RootRef::Operator(root_id(root_name));
    let first = Delegation {
        pool_ceiling: PoolCeiling::CellWide, cell: cell(), root: root.clone(), root_version: 1, parent_digest: [0; 32],
        delegate: delegate.public_key().clone(), coverage, rights, expires_at: Timestamp(expires_at), access,
    };
    Prefix::new(cell(), root, 1, Signed::sign(&first, &signer(1)).unwrap()).unwrap()
}

fn read_grant(scopes: &[&[u8]], deadline: i64) -> ReadGrant {
    ReadGrant {
        database: DB, birth_key: vec![10], scopes: scopes.iter().map(|scope| scope.to_vec()).collect(), holder: SUBJECT_KEY,
        deadline: Timestamp(deadline),
    }
}

const PROTECTED: RightSet = RightSet::only(Right::Read).with(Right::ReadProtected);

#[test]
fn a_narrowed_token_reads_one_database_under_its_scopes_and_nothing_else() {
    let delegate = signer(2);
    let now = Timestamp(20);
    let custodian = register_root(single(&signer(1)), Coverage::Cell, RightSet::ALL);
    let assignment = assignment_roots(&signer(1));
    let wide = Access::READ.union(Access::WRITE);
    for (roots, prefix, access) in [
        (&custodian, prefix_of("custodian", &delegate, range(&[10], &[20]), RightSet::DATABASE_ALL, None, 1_000), None),
        (&assignment, prefix_of(crate::access::ASSIGNMENT_ROOT, &delegate, range(&[10], &[20]), RightSet::DATABASE_ALL, Some(wide), 1_000), Some(Access::READ)),
    ] {
        let chain = prefix.narrow_to_read(&delegate, read_grant(&[b"a", b"b"], 500), now).unwrap();
        let leaf = Chain::decode_cbor(&chain.encode_cbor()).unwrap().verify(&in_pool(roots), SUBJECT_KEY, now).unwrap();
        assert_eq!((leaf.rights, leaf.access, leaf.expires_at), (PROTECTED, access, Timestamp(500)));
        let labels = LabelCoverage::Only(ScopeGrant { read: BTreeSet::from([b"a".to_vec(), b"b".to_vec()]), write: BTreeSet::new() });
        assert_eq!(leaf.coverage, db_coverage(DB, &[10], labels));
        assert!(chain.verify(&in_pool(roots), [8; 32], now).is_err());
    }
}

#[test]
fn a_narrowed_token_ends_with_its_deadline_its_parent_or_the_life_that_a_slow_clock_admits() {
    let delegate = signer(2);
    let roots = in_pool(&register_root(single(&signer(1)), Coverage::Cell, RightSet::ALL));
    let now = Timestamp(1_000_000_000);
    let far = now.0 + 10 * MAX_LEAF_MICROS;
    let ends = |parent: i64, deadline: i64| {
        prefix_of("custodian", &delegate, Coverage::Cell, PROTECTED, None, parent)
            .narrow_to_read(&delegate, read_grant(&[], deadline), now)
            .map(|chain| (chain.verify(&roots, SUBJECT_KEY, Timestamp(now.0 - 30_000_000)).unwrap().expires_at.0 - now.0) / 1_000_000)
    };
    assert_eq!(ends(far, now.0 + 5_000_000).unwrap(), 5);
    assert_eq!(ends(now.0 + 7_000_000, far).unwrap(), 7);
    assert_eq!(ends(far, far).unwrap(), 270);
    assert!(ends(far, now.0).is_err());
    assert!(ends(now.0, far).is_err());
}

#[test]
fn a_capability_that_permits_less_than_the_grant_gives_no_token() {
    let delegate = signer(2);
    let now = Timestamp(20);
    let narrow = |prefix: Prefix, key: &PoolSigner, grant: ReadGrant| prefix.narrow_to_read(key, grant, now).is_ok();
    let held = |coverage, rights| prefix_of("custodian", &delegate, coverage, rights, None, 1_000);
    let only = |scope: &[u8]| LabelCoverage::Only(ScopeGrant { read: BTreeSet::from([scope.to_vec()]), write: BTreeSet::new() });
    let grant = || read_grant(&[b"a"], 500);

    assert!(narrow(held(Coverage::Cell, PROTECTED), &delegate, grant()));
    assert!(narrow(held(db_coverage(DB, &[11], only(b"a")), PROTECTED), &delegate, grant()), "the capability states the birth key");
    assert!(!narrow(held(Coverage::Cell, PROTECTED), &signer(3), grant()));
    assert!(!narrow(held(Coverage::Cell, RightSet::only(Right::Read)), &delegate, grant()));
    assert!(!narrow(held(range(&[11], &[20]), PROTECTED), &delegate, grant()));
    assert!(!narrow(held(db_coverage([5; 16], &[10], LabelCoverage::All), PROTECTED), &delegate, grant()));
    assert!(!narrow(held(db_coverage(DB, &[10], only(b"b")), PROTECTED), &delegate, grant()));
    assert!(!narrow(held(Coverage::Cell, PROTECTED), &delegate, read_grant(&[b""], 500)));
    assert!(!narrow(held(Coverage::Cell, PROTECTED), &delegate, ReadGrant { database: [0; 16], ..grant() }));

    let assigned = |access| prefix_of(crate::access::ASSIGNMENT_ROOT, &delegate, Coverage::Cell, PROTECTED, access, 1_000);
    assert!(!narrow(assigned(Some(Access::WRITE)), &delegate, grant()));
    assert!(!narrow(assigned(None), &delegate, grant()));
    assert!(!narrow(prefix_of("custodian", &delegate, Coverage::Cell, PROTECTED, Some(Access::READ), 1_000), &delegate, grant()));
}
