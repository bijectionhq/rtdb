use super::*;

const CERTIFICATE_LOCATOR: &str = "recovery/family/window/certificate";

fn bucket() -> Bucket {
    let database = Uuid::from_u128(1);
    Bucket {
        domain: "test".into(),
        database,
        founder: Uuid::from_u128(2),
        class: "small".into(),
        epoch: NonZeroU64::MIN,
        start: Timestamp(10),
        expires_at: Timestamp(40),
        regional_keys: [("east", 1), ("west", 2)].map(|(region, number)| RegionalKey {
            region: region.into(), generation: Generation { database, number },
        }),
        escrow: Generation { database, number: 3 },
    }
}

fn window() -> Window {
    Window { width_micros: NonZeroU64::new(10).unwrap(), window_micros: NonZeroU64::new(30).unwrap() }
}

fn object(locator: &str, first: u64, last: u64, sealed: &[u8]) -> Object {
    Object {
        locator: locator.to_owned(), first, last,
        sha256: Sha256::digest(sealed).into(),
        size: NonZeroU64::new(sealed.len() as u64).unwrap(),
    }
}

#[test]
fn the_unqualified_recovery_gate_cannot_be_opened() {
    assert!(RecoveryActivation::require().is_err());
}

#[test]
fn exact_inventory_covers_one_bucket_and_rejects_a_gap_or_expiry_change() {
    let mut body = CertificateBody {
        bucket: bucket(), writer_epoch: NonZeroU64::MIN, through: 7, through_time: Timestamp(19),
        base: object("recovery/family/window/base", 2, 2, b"base"), base_marks: vec![],
        suffix: vec![object("recovery/family/window/first", 3, 5, b"first"), object("recovery/family/window/second", 6, 7, b"second")],
        certified: HeadIdentity { revision: 3, digest: [3; 32] },
    };
    assert!(body.check(window(), CERTIFICATE_LOCATOR).is_ok());
    body.suffix[1].first = 7;
    assert!(body.check(window(), CERTIFICATE_LOCATOR).is_err());
    body.suffix[1].first = 6;
    body.through_time = Timestamp(20);
    assert!(body.check(window(), CERTIFICATE_LOCATOR).is_err());
    body.through_time = Timestamp(19);
    body.bucket.expires_at = Timestamp(41);
    assert!(body.check(window(), CERTIFICATE_LOCATOR).is_err());
}

#[test]
fn recovery_inventory_rejects_objects_outside_its_readable_prefix() {
    let mut body = CertificateBody {
        bucket: bucket(), writer_epoch: NonZeroU64::MIN, through: 3, through_time: Timestamp(19),
        base: object("recovery/family/window/base", 2, 2, b"base"), base_marks: vec![],
        suffix: vec![object("recovery/family/window/chunks/first", 3, 3, b"first")],
        certified: HeadIdentity { revision: 3, digest: [3; 32] },
    };
    assert!(body.check(window(), CERTIFICATE_LOCATOR).is_ok());
    assert!(body.check(window(), "certificate").is_err());
    assert!(body.check(window(), "recovery/family/other/certificate").is_err());

    for locator in ["recovery/family/window-other/first", "recovery/family/window/../first", CERTIFICATE_LOCATOR] {
        body.suffix[0].locator = locator.to_owned();
        assert!(body.check(window(), CERTIFICATE_LOCATOR).is_err(), "{locator}");
    }
}

#[test]
fn keeper_tenure_covers_only_its_database_domain_and_half_open_cut() {
    let bucket = bucket();
    let mut body = CertificateBody {
        writer_epoch: NonZeroU64::MIN, through: 7, through_time: Timestamp(19),
        base: object("base", 7, 7, b"base"), base_marks: vec![], suffix: vec![],
        certified: HeadIdentity { revision: 3, digest: [3; 32] }, bucket,
    };
    let mut tenure = Tenure {
        domain: StorageDomain::new("test").unwrap(), database: body.bucket.database,
        epoch: NonZeroU64::MIN, start: 7, end: 8,
        signer: PublicKey::from_raw(rtdb_crypto::SignatureAlgorithm::Ed25519, &[4; 32]).unwrap(),
    };
    assert!(tenure.covers(&body));
    body.through = 8;
    assert!(!tenure.covers(&body));
    body.through = 7;
    tenure.database = Uuid::from_u128(17);
    assert!(!tenure.covers(&body));
    tenure.database = body.bucket.database;
    tenure.domain = StorageDomain::new("other").unwrap();
    assert!(!tenure.covers(&body));
}

#[test]
fn the_live_opening_checks_bucket_identity_policy_and_witnessed_expiry() {
    let bucket = bucket();
    let mut live = EligibleBucket {
        bucket: bucket.clone(), window: window(), witnessed_now: bucket.start,
        signed_restorable_floor: 2, key: DataKey::new([7; 32]),
    };
    assert!(live.check(&bucket).is_ok());

    let mut other = bucket.clone();
    other.regional_keys[0].generation.number += 10;
    assert!(live.check(&other).is_err());

    live.window.window_micros = NonZeroU64::new(31).unwrap();
    assert!(live.check(&bucket).is_err());
    live.window = window();

    live.witnessed_now = Timestamp::MIN;
    assert!(live.check(&bucket).is_err());
    live.witnessed_now = Timestamp(bucket.start.0 - 1);
    assert!(live.check(&bucket).is_err());
    live.witnessed_now = Timestamp(bucket.expires_at.0 - 1);
    assert!(live.check(&bucket).is_ok());
    live.witnessed_now = bucket.expires_at;
    let expired = live.check(&bucket).unwrap_err();
    assert!(expired.is(&Kind::NotFound(NotFoundKind::KeyExpired)));
}

#[test]
fn recovery_object_copies_are_bound_to_the_exact_bucket_and_locator() {
    let active = RecoveryActivation(());
    let key = DataKey::new([7; 32]);
    let bucket = bucket();
    let sealed = seal_object(&active, &bucket, "base", &key, b"base image").unwrap();
    let object = object("base", 2, 2, &sealed);
    assert_eq!(&**open_object(&active, &bucket, &object, &key, &sealed).unwrap(), b"base image");

    let mut other_bucket = bucket.clone();
    other_bucket.regional_keys[0].generation.number += 10;
    assert!(open_object(&active, &other_bucket, &object, &key, &sealed).is_err());
    let mut other_object = object.clone();
    other_object.locator = "closure".into();
    assert!(open_object(&active, &bucket, &other_object, &key, &sealed).is_err());
    let mut modified = sealed;
    modified[0] ^= 1;
    assert!(open_object(&active, &bucket, &object, &key, &modified).is_err());
}

#[test]
fn the_issuer_target_requires_the_entire_committed_chain_after_the_base() {
    let base = IssuerMark { issuer: Uuid::from_u128(42), position: 100, chain: [7; 32] };
    let first = ClosureLink { before: base, position: 110, effect: [11; 32] };
    let second = ClosureLink { before: first.after().unwrap(), position: 130, effect: [13; 32] };
    let target = second.after().unwrap();
    assert!(verify_issuer_interval(base, target, &[first, second]).is_ok());
    assert!(verify_issuer_interval(base, target, &[first]).is_err());
    assert!(verify_issuer_interval(base, target, &[second]).is_err());
    let different = ClosureLink { effect: [21; 32], ..first };
    assert!(verify_issuer_interval(base, target, &[different, second]).is_err());
}

#[test]
fn replica_reports_unavailable_regions_and_waits_for_escrow_and_material() {
    use RegionalSettlement::{Pending, TombstoneAndIssuedMaterialSettled, UnavailableSince};

    let bucket = bucket();
    let mut progress = [BucketSettlement {
        bucket: &bucket,
        regional: [TombstoneAndIssuedMaterialSettled, UnavailableSince(Timestamp(33))],
        escrow_irreversibly_expired: false,
        other_issued_material_settled: true,
    }];
    assert_eq!(ReplicaSettlement::from_frozen_shipments(&progress), ReplicaSettlement::Pending);
    progress[0].escrow_irreversibly_expired = true;
    progress[0].other_issued_material_settled = false;
    assert_eq!(ReplicaSettlement::from_frozen_shipments(&progress), ReplicaSettlement::Pending);
    progress[0].other_issued_material_settled = true;
    progress[0].regional[0] = Pending;
    assert_eq!(ReplicaSettlement::from_frozen_shipments(&progress), ReplicaSettlement::Pending);
    progress[0].regional[0] = TombstoneAndIssuedMaterialSettled;
    assert_eq!(
        ReplicaSettlement::from_frozen_shipments(&progress),
        ReplicaSettlement::UnavailableRegions(BTreeMap::from([("west".into(), Timestamp(33))])),
    );
    progress[0].regional[1] = TombstoneAndIssuedMaterialSettled;
    assert_eq!(ReplicaSettlement::from_frozen_shipments(&progress), ReplicaSettlement::Settled);

    let day = 86_400_000_000;
    let policy = Window { width_micros: NonZeroU64::new(day).unwrap(), window_micros: NonZeroU64::new(7 * day).unwrap() };
    assert_eq!(policy.available_region_settlement_bound(NonZeroU64::new(2 * day).unwrap()).unwrap(), 10 * day);
    assert!(policy.available_region_settlement_bound(NonZeroU64::MAX).is_err());
}

#[tokio::test]
async fn only_the_entire_witnessed_cell_vector_can_be_certified() {
    use cell::{BarrierDatabase, CellBarrier, CellManifest, CoverageJournal, DatabaseCut, ShippedDatabaseCut, publish_cell_cut};
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct Journal {
        members: Vec<BarrierDatabase>,
        published: AtomicUsize,
    }

    #[async_trait]
    impl CoverageJournal for Journal {
        async fn barrier(&self, cell: &str, barrier: NonZeroU64) -> Result<CellBarrier> {
            Ok(CellBarrier {
                cell: cell.into(), source_region: "east".into(), partner_region: "west".into(),
                prefix: "recovery/east/7".into(), barrier, databases: self.members.clone(),
            })
        }

        async fn publish(&self, manifest: &CellManifest, digest: [u8; 32]) -> Result<IssuerMark> {
            assert_eq!(manifest.digest()?, digest);
            self.published.fetch_add(1, Ordering::SeqCst);
            Ok(IssuerMark { issuer: Uuid::from_u128(41), position: 0, chain: [0; 32] })
        }
    }

    let cut = |id| {
        let mut bucket = bucket();
        let database = Uuid::from_u128(id);
        bucket.database = database;
        for key in &mut bucket.regional_keys { key.generation.database = database; }
        bucket.escrow.database = database;
        DatabaseCut {
            bucket, writer_epoch: NonZeroU64::MIN, covered_position: 7, covered_time: Timestamp(19),
            certificate_locator: format!("recovery/east/7/{id}/certificate"), certificate_digest: [7; 32],
        }
    };
    let (a, b) = (cut(1), cut(2));
    let journal = Journal { members: vec![BarrierDatabase::from(&a), BarrierDatabase::from(&b)], published: AtomicUsize::new(0) };
    let active = RecoveryActivation(());
    let barrier = NonZeroU64::new(7).unwrap();

    assert!(publish_cell_cut(&active, "source", barrier, vec![ShippedDatabaseCut(a.clone())], &journal).await.is_err());
    let other = DatabaseCut { covered_position: 8, ..b.clone() };
    assert!(publish_cell_cut(&active, "source", barrier, vec![ShippedDatabaseCut(a.clone()), ShippedDatabaseCut(other)], &journal).await.is_err());
    assert_eq!(journal.published.load(Ordering::SeqCst), 0);

    let manifest = publish_cell_cut(&active, "source", barrier, vec![ShippedDatabaseCut(b.clone()), ShippedDatabaseCut(a.clone())], &journal)
        .await.unwrap().manifest;
    assert_eq!(manifest.databases, [a, b]);
    assert_eq!(journal.published.load(Ordering::SeqCst), 1);
}
