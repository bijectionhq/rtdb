use super::*;

const DB: [u8; 16] = [4; 16];
const CERT: [u8; 32] = [9; 32];

fn key(seed: u8) -> Ed25519KeyPair { Ed25519KeyPair::from_seed_unchecked(&[seed; 32]).unwrap() }

fn public(key: &Ed25519KeyPair) -> PublicKey {
    PublicKey::from_raw(SignatureAlgorithm::Ed25519, key.public_key().as_ref()).unwrap()
}

fn single(key: &Ed25519KeyPair) -> RootRule { RootRule::Single { key: public(key) } }

fn root(rule: RootRule, maximum_scope: Scope) -> Root { Root { version: 1, definition: RootDefinition { maximum_scope, rule } } }

fn link(scope: Scope, expiry: i64, delegate: Option<PublicKey>, cert: Option<[u8; 32]>) -> Link {
    Link {
        scope, expires_at_micros: expiry, delegate, signatures: Vec::new(),
        cnf: cert.map(|cert| Confirmation { thumbprint: URL_SAFE_NO_PAD.encode(cert) }),
    }
}

fn chain(links: Vec<Link>) -> Chain {
    Chain { cell: "cell".into(), pool: "pool".into(), root_id: "custodian".into(), root_version: 1, links }
}

fn sign(key: &Ed25519KeyPair, id: Option<String>, bytes: &[u8]) -> Signature {
    Signature { key_id: id, signature: key.sign(bytes).as_ref().to_vec() }
}

fn interval() -> Scope { Scope::FeedKey { start: vec![10], end: vec![20] } }

fn delegated(first_scope: Scope, leaf_scope: Scope, first_expiry: i64, leaf_expiry: i64, bound: [u8; 32]) -> Chain {
    let signer = key(1);
    let next = key(2);
    let mut chain = chain(vec![
        link(first_scope, first_expiry, Some(public(&next)), Some(bound)),
        link(leaf_scope, leaf_expiry, None, Some(CERT)),
    ]);
    chain.links[0].signatures = vec![sign(&signer, None, &chain.signing_bytes(0).unwrap())];
    chain.links[1].signatures = vec![sign(&next, None, &chain.signing_bytes(1).unwrap())];
    chain
}

#[test]
fn admits_a_valid_chain_and_checks_the_immutable_database_key() {
    let root = root(single(&key(1)), Scope::Pool);
    let chain = delegated(interval(), Scope::DatabaseId { database_id: DB }, 100, 80, CERT);
    assert_eq!(chain.admit(&root, Target::Database(DB, &[10]), CERT, Timestamp(20)), Some(Timestamp(80)));
    assert_eq!(chain.admit(&root, Target::Database(DB, &[20]), CERT, Timestamp(20)), None);
    assert_eq!(chain.admit(&root, Target::Database([5; 16], &[10]), CERT, Timestamp(20)), None);
}

#[test]
fn footprint_delegates_only_footprint_within_its_coverage() {
    let footprint = |scope| Scope::Footprint { scope: Box::new(scope) };
    let database = Scope::DatabaseId { database_id: DB };
    let root = root(single(&key(1)), footprint(interval()));
    let chain = delegated(footprint(interval()), footprint(database.clone()), 100, 80, CERT);
    let now = Timestamp(20);
    assert_eq!(chain.admit(&root, Target::Footprint(DB, &[10]), CERT, now), Some(Timestamp(80)));
    assert!(chain.admit(&root, Target::Footprint(DB, &[20]), CERT, now).is_none());
    assert!(chain.admit(&root, Target::Footprint([5; 16], &[10]), CERT, now).is_none());
    assert!(chain.admit(&root, Target::Database(DB, &[10]), CERT, now).is_none());
    assert!(chain.admit(&root, Target::GrantRoots, CERT, now).is_none());
    let escalation = delegated(footprint(interval()), database, 100, 80, CERT);
    assert!(escalation.admit(&root, Target::Database(DB, &[10]), CERT, now).is_none());
    assert!(escalation.admit(&root, Target::GrantRoots, CERT, now).is_none());
}

#[test]
fn footprint_interval_refuses_the_feed_it_covers() {
    let root = root(single(&key(1)), interval());
    let scope = Scope::Footprint { scope: Box::new(interval()) };
    let chain = delegated(scope.clone(), scope, 100, 80, CERT);
    let ranges = [FeedInterval { start: vec![10], end: Some(vec![20]) }];
    let now = Timestamp(20);
    let feed = Target::Feed(&ranges);

    assert!(interval().admits(feed));
    assert_eq!(chain.admit(&root, feed, CERT, now), None);
    assert_eq!(chain.admit(&root, Target::Database(DB, &[10]), CERT, now), None);
    assert_eq!(chain.admit(&root, Target::GrantRoots, CERT, now), None);
    assert_eq!(chain.admit(&root, Target::Footprint(DB, &[10]), CERT, now), Some(Timestamp(80)));
    assert_eq!(chain.admit(&root, Target::Footprint(DB, &[20]), CERT, now), None);
}

#[test]
fn a_database_delegated_from_an_interval_can_discover_pool_roots() {
    let root = root(single(&key(1)), interval());
    let mut chain = delegated(interval(), Scope::DatabaseId { database_id: DB }, 100, 80, CERT);
    assert_eq!(chain.admit(&root, Target::GrantRoots, CERT, Timestamp(20)), Some(Timestamp(80)));
    assert!(chain.admit(&root, Target::GrantRoots, [0; 32], Timestamp(20)).is_none());
    chain.links[1].signatures[0].signature[0] ^= 1;
    assert!(chain.admit(&root, Target::GrantRoots, CERT, Timestamp(20)).is_none());
}

#[test]
fn refuses_scope_and_expiry_widening() {
    let root = root(single(&key(1)), Scope::Pool);
    let target = Target::Database(DB, &[12]);
    let wider = delegated(interval(), Scope::Pool, 100, 80, CERT);
    assert_eq!(wider.admit(&root, target, CERT, Timestamp(20)), None);
    let longer = delegated(Scope::Pool, interval(), 80, 100, CERT);
    assert_eq!(longer.admit(&root, target, CERT, Timestamp(20)), None);
    let outside = root_with_interval();
    assert_eq!(longer.admit(&outside, target, CERT, Timestamp(20)), None);
}

fn root_with_interval() -> Root { root(single(&key(1)), interval()) }

#[test]
fn refuses_expired_links_and_certificate_mismatches() {
    let root = root(single(&key(1)), Scope::Pool);
    let target = Target::Database(DB, &[12]);
    let valid = delegated(Scope::Pool, interval(), 100, 80, CERT);
    assert_eq!(valid.admit(&root, target, CERT, Timestamp(100)), None);
    assert_eq!(valid.admit(&root, target, CERT, Timestamp(80)), None);
    assert_eq!(valid.admit(&root, target, [8; 32], Timestamp(20)), None);
    let mismatched_parent = delegated(Scope::Pool, interval(), 100, 80, [8; 32]);
    assert_eq!(mismatched_parent.admit(&root, target, CERT, Timestamp(20)), None);
}

#[test]
fn a_due_ticket_authorizes_only_its_database_and_certificate_until_expiry() {
    let signer = PoolSigner::new(1, &[2; 32]);
    let ticket = signer.issue("cell", "pool", DB, CERT, Timestamp(0)).unwrap();
    let root = signer.root();
    assert!(ticket.admit(&root, Target::Database(DB, &[0]), CERT, Timestamp(1)).is_some());
    assert!(ticket.admit(&root, Target::Database([5; 16], &[0]), CERT, Timestamp(1)).is_none());
    assert!(ticket.admit(&root, Target::Database(DB, &[0]), [5; 32], Timestamp(1)).is_none());
    assert!(ticket.admit(&root, Target::Database(DB, &[0]), CERT, Timestamp(DUE_TICKET_MICROS)).is_none());
}

#[test]
fn operator_edits_cannot_use_the_reserved_due_root() {
    let due = PoolSigner::new(1, &[2; 32]).root();
    let current = RootSet::default().activate_signer(due.clone()).unwrap();
    let register = |name: &str| RootTransition::Edit {
        version: 2,
        edit: RootEdit::Register { root_id: name.into(), definition: due.definition.clone() },
        database: None,
    };
    let next = current.apply(register("operator")).unwrap();
    assert_eq!(next.roots[DUE_ROOT_ID], due);
    assert!(current.apply(register(DUE_ROOT_ID)).is_none());
    assert!(current.activate_signer(PoolSigner::new(3, &[3; 32]).root()).is_none());
    assert!(current.activate_signer(PoolSigner::new(2, &[2; 32]).root()).is_none());
}

fn quorum() -> RootRule {
    RootRule::KOfN { k: 4, keys: (1..=5).map(|id| {
        NamedKey { key_id: id.to_string(), key: public(&key(id)) }
    }).collect() }
}

fn four_signatures(bytes: &[u8]) -> Vec<Signature> {
    (1..=4).map(|id| sign(&key(id), Some(id.to_string()), bytes)).collect()
}

#[test]
fn accepts_four_distinct_signatures_and_rejects_three_duplicates_or_unknown_keys() {
    let root = root(quorum(), Scope::Pool);
    let mut chain = chain(vec![link(interval(), 100, None, Some(CERT))]);
    let target = Target::Database(DB, &[12]);
    let signed = chain.signing_bytes(0).unwrap();
    chain.links[0].signatures = four_signatures(&signed);
    assert!(chain.admit(&root, target, CERT, Timestamp(20)).is_some());
    let json = serde_json::to_vec(&root).unwrap();
    assert_eq!(serde_json::from_slice::<Root>(&json).unwrap(), root);
    let fourth = chain.links[0].signatures.pop().unwrap();
    assert!(chain.admit(&root, target, CERT, Timestamp(20)).is_none());
    let duplicate = chain.links[0].signatures[0].clone();
    chain.links[0].signatures.push(duplicate);
    assert!(chain.admit(&root, target, CERT, Timestamp(20)).is_none());
    chain.links[0].signatures[3] = Signature { key_id: Some("absent".into()), ..fourth };
    assert!(chain.admit(&root, target, CERT, Timestamp(20)).is_none());
}

#[test]
fn rejects_impossible_thresholds_and_shared_key_material_at_registration() {
    let RootRule::KOfN { keys, .. } = quorum() else { unreachable!() };
    let mut shared = keys.clone();
    shared[1].key = keys[0].key.clone();
    for (k, keys) in [(0, keys.clone()), (6, keys), (4, shared)] {
        let edit = RootEdit::Register {
            root_id: "root".into(),
            definition: root(RootRule::KOfN { k, keys }, Scope::Pool).definition,
        };
        assert!(RootSet::default().apply(RootTransition::Edit { version: 1, edit, database: None }).is_none());
    }
}

#[test]
fn signs_p256_links_with_der_signatures() {
    use aws_lc_rs::{rand::SystemRandom, signature::{ECDSA_P256_SHA256_ASN1_SIGNING, EcdsaKeyPair}};
    let random = SystemRandom::new();
    let pkcs8 = EcdsaKeyPair::generate_pkcs8(&ECDSA_P256_SHA256_ASN1_SIGNING, &random).unwrap();
    let signer = EcdsaKeyPair::from_pkcs8(&ECDSA_P256_SHA256_ASN1_SIGNING, pkcs8.as_ref()).unwrap();
    let key = PublicKey::from_raw(SignatureAlgorithm::EcdsaP256Sha256, signer.public_key().as_ref()).unwrap();
    let root = root(RootRule::Single { key }, Scope::Pool);
    let mut chain = chain(vec![link(interval(), 100, None, Some(CERT))]);
    let bytes = chain.signing_bytes(0).unwrap();
    chain.links[0].signatures = vec![Signature { key_id: None, signature: signer.sign(&random, &bytes).unwrap().as_ref().to_vec() }];
    assert!(chain.admit(&root, Target::Database(DB, &[10]), CERT, Timestamp(20)).is_some());
}

#[test]
fn rotation_replaces_only_the_named_root_at_the_next_version_and_kills_its_grants() {
    let register = |version, name: &str, definition| RootTransition::Edit {
        version, edit: RootEdit::Register { root_id: name.into(), definition }, database: None,
    };
    let current = RootSet::default()
        .apply(register(1, "custodian", root(quorum(), interval()).definition)).unwrap()
        .apply(register(2, "other", root(single(&key(7)), Scope::Pool).definition)).unwrap();
    let mut old = chain(vec![link(interval(), 100, None, Some(CERT))]);
    old.links[0].signatures = four_signatures(&old.signing_bytes(0).unwrap());
    let target = Target::Database(DB, &[12]);
    assert!(old.admit(&current.roots["custodian"], target, CERT, Timestamp(20)).is_some());

    let rotation = |version, maximum_scope| {
        let mut rotation = Rotation { root_id: "custodian".into(), version,
            definition: RootDefinition { maximum_scope, rule: single(&key(6)) }, signatures: Vec::new() };
        let statement = rotation.statement("cell", "pool").unwrap();
        rotation.signatures = (1..=4).map(|id| {
            let signer = PoolSigner::new(1, &[id; 32]);
            let signature = Signed::sign(&statement, &signer).unwrap().into_bytes();
            Signature { key_id: Some(id.to_string()), signature }
        }).collect();
        rotation
    };
    assert!(current.rotate("cell", "pool", &rotation(4, interval())).is_none());
    assert!(current.rotate("cell", "pool", &rotation(3, Scope::Pool)).is_none());
    assert!(current.rotate("cell", "other-pool", &rotation(3, interval())).is_none());

    let signed = rotation(3, interval());
    let mut unendorsed = signed.clone();
    unendorsed.signatures.pop();
    assert!(current.rotate("cell", "pool", &unendorsed).is_none());
    let mut retired = signed.clone();
    let mut obsolete = b"rtdb/capability-rotation/v1\0".to_vec();
    obsolete.extend(serde_json::to_vec(&("cell", "pool", &retired.root_id, retired.version, &retired.definition)).unwrap());
    retired.signatures = four_signatures(&obsolete);
    assert!(current.rotate("cell", "pool", &retired).is_none());
    let next = current.rotate("cell", "pool", &signed).unwrap();
    assert_eq!(next.roots["other"], current.roots["other"]);
    assert!(next.rotate("cell", "pool", &signed).is_none());
    assert!(old.admit(&next.roots["custodian"], target, CERT, Timestamp(20)).is_none());
    let mut renewed = old;
    renewed.root_version = 3;
    renewed.links[0].signatures = vec![sign(&key(6), None, &renewed.signing_bytes(0).unwrap())];
    assert!(renewed.admit(&next.roots["custodian"], target, CERT, Timestamp(20)).is_some());
}

#[test]
fn root_encoding_retains_its_key_fields_and_refuses_invalid_points() {
    let signer = key(1);
    let point = signer.public_key().as_ref();
    let expected = serde_json::json!({"algorithm": "ed25519", "public_key": point});
    assert_eq!(serde_json::to_value(public(&signer)).unwrap(), expected);
    assert_eq!(serde_json::from_value::<PublicKey>(expected).unwrap(), public(&signer));

    let mut invalid_point = vec![0; 65];
    invalid_point[0] = 4;
    assert!(serde_json::from_value::<PublicKey>(serde_json::json!({
        "algorithm": "ecdsa-p256-sha256",
        "public_key": invalid_point,
    })).is_err());
}
