use rtdb_value::error::{Kind, NotFoundKind, public};
use super::*;
use rtdb_effects::deterministic::{Seed, SeededEntropy};
use rtdb_recovery_proof::{Generation, HeldRows, Window, cell::LiveBucket};
use rtdb_storage_encoding::coord::{Cut, Version};

use rtdb_crypto::{SigningKey, signed::Signable as _};

/// A pool signer's key.
struct TestWriter(SigningKey);

impl Signer for TestWriter {
    fn sign(&self, _: &[u8]) -> Result<Vec<u8>> {
        panic!("certificates must use COSE signing")
    }

    fn sign_cose(&self, message: &[u8]) -> Result<[u8; 64]> {
        self.0.sign_cose(message)
    }

    fn public_key(&self) -> &PublicKey { self.0.public_key() }
}

fn test_writer(seed: u8) -> TestWriter {
    TestWriter(SigningKey::from_ed25519_seed(&[seed; 32]))
}

const CERTIFICATE_LOCATOR: &str = "recovery/family/window/certificate";
const PUBLISHED_CERTIFICATE: &str = "recovery/family/window/database/certificate";
const PUBLISHED_BASE: &str = "recovery/family/window/database/base";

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

fn eligible(bucket: &Bucket, window: Window, witnessed_now: Timestamp, restorable_floor: u64, key: DataKey) -> EligibleBucket {
    EligibleBucket::opened(LiveBucket { bucket: bucket.clone(), window, restorable_floor: Version(restorable_floor) }, witnessed_now, key)
}

fn window() -> Window {
    Window { width_micros: NonZeroU64::new(10).unwrap(), window_micros: NonZeroU64::new(30).unwrap() }
}

fn object(locator: &str, first: u64, last: u64, plain: &[u8]) -> Object {
    Object::describe(locator.to_owned(), first, last, plain).unwrap()
}

/// Each region's bucket generation derives its own key in these fixtures.
fn regional_key(region: &str) -> DataKey {
    DataKey::new(if region == "east" { [7; 32] } else { [8; 32] })
}

#[test]
fn the_unqualified_recovery_gate_cannot_be_opened() {
    assert!(RecoveryActivation::require().is_err());
}

#[test]
fn exact_inventory_covers_one_bucket_and_rejects_a_gap_or_expiry_change() {
    let mut body = CertificateBody {
        open_erase: None,
        held_rows: rtdb_recovery_proof::HeldRows::NotKnown,
        bucket: bucket(), writer_epoch: NonZeroU64::MIN, through: 7, through_version: 45, through_time: Timestamp(19),
        bucket_time: Timestamp(19),
        base: object("recovery/family/window/base", 2, 2, b"base"),
        suffix: vec![object("recovery/family/window/first", 3, 5, b"first"), object("recovery/family/window/second", 6, 7, b"second")],
        certified: HeadIdentity { revision: 3, digest: [3; 32] },
    };
    assert!(body.check(window(), CERTIFICATE_LOCATOR).is_ok());
    for (open_erase, admitted) in [(None, true), (Some(1), true), (Some(45), true), (Some(0), false), (Some(46), false)] {
        let named = CertificateBody { open_erase, ..body.clone() };
        assert_eq!(named.check(window(), CERTIFICATE_LOCATOR).is_ok(), admitted, "an open erase lies in the certified cut: {open_erase:?}");
        assert_eq!(CertificateBody::decode_cbor(&named.encode_cbor()), Some(named));
    }
    body.suffix[1].first = 7;
    assert!(body.check(window(), CERTIFICATE_LOCATOR).is_err());
    body.suffix[1].first = 6;
    body.through_time = Timestamp(20);
    assert!(body.check(window(), CERTIFICATE_LOCATOR).is_err());
    body.through_time = Timestamp(19);
    body.bucket.expires_at = Timestamp(41);
    assert!(body.check(window(), CERTIFICATE_LOCATOR).is_err());
}

#[tokio::test]
async fn recovery_image_requires_the_exact_log_cut_and_retirement_coverage_at_the_certified_head() {
    #[derive(Clone, Copy)]
    struct Image {
        physical: Lsn,
        logical: TimedCut,
        has_retirement: bool,
    }

    impl RecoveryImage for Image {
        fn cut(&self) -> (Lsn, TimedCut) { (self.physical, self.logical) }
        fn apply_closure(&mut self, _: Uuid, _: u64, _: &[u8]) -> Result<()> { unreachable!() }
        fn certified_basis_covers_retirement(&self, effect: [u8; 32]) -> Result<bool> {
            Ok(self.has_retirement && effect == [5; 32])
        }
    }

    #[async_trait]
    impl RecoveryImageBuilder for Image {
        type Image = Self;
        async fn build(&self, _: &Bucket, _: &Object, _: &[Object], _: Vec<Zeroizing<Vec<u8>>>) -> Result<Self> {
            Ok(*self)
        }
    }

    struct Authority;
    #[async_trait]
    impl RecoveryAuthority for Authority {
        async fn eligible_bucket(&self, _: &Bucket) -> Result<EligibleBucket> { unreachable!() }
        async fn open_regional_bucket(&self, _: &Bucket, _: &RegionalKey) -> Result<EligibleBucket> { unreachable!() }
        async fn tenure(&self, _: &Bucket, _: NonZeroU64, _: u64) -> Result<Tenure> { unreachable!() }
        async fn committed_state(&self, _: &FamilyHeader) -> Result<CommittedRecoveryState> {
            Ok(CommittedRecoveryState { issuer_marks: BTreeMap::new(), retired_effects: vec![[5; 32]] })
        }
        async fn closure_interval(&self, _: IssuerMark, _: IssuerMark) -> Result<Vec<ClosureReplay>> { unreachable!() }
        async fn register_exposure(&self, _: RecoveryExposure<'_>) -> Result<Exposure> { unreachable!() }
        async fn inherited_lineage(&self, _: &Bucket, _: rtdb_domain::time::TimeWindow) -> Result<LineageKey> { unreachable!() }
    }

    let bucket = bucket();
    let family = FamilyAddress { domain: StorageDomain::new(bucket.domain.as_str()).unwrap(), founder: bucket.founder };
    let revision = FamilyHeader::successor(family, None, [3; 32], [4; 32]).unwrap();
    let body = CertificateBody {
        open_erase: None,
        held_rows: rtdb_recovery_proof::HeldRows::NotKnown,
        bucket,
        writer_epoch: NonZeroU64::MIN,
        through: 7,
        through_version: 45,
        through_time: Timestamp(19),
        bucket_time: Timestamp(19),
        base: object("recovery/family/window/base", 7, 7, b"base"),
        suffix: vec![],
        certified: revision.identity(),
    };
    let chain = [revision];
    let image = Image {
        physical: Lsn(7),
        logical: TimedCut { basis: Cut::new(*body.bucket.database.as_bytes(), 45), system_time: body.through_time },
        has_retirement: true,
    };
    assert!(check_recovery_image(&body, &chain, vec![], &image, &Authority).await.is_ok());

    let wrong_lsn = Image { physical: Lsn(6), ..image };
    assert!(check_recovery_image(&body, &chain, vec![], &wrong_lsn, &Authority).await.is_err());
    let wrong_database = Image { logical: TimedCut { basis: Cut::new([9; 16], 45), ..image.logical }, ..image };
    assert!(check_recovery_image(&body, &chain, vec![], &wrong_database, &Authority).await.is_err());
    let wrong_time = Image { logical: TimedCut { system_time: Timestamp(18), ..image.logical }, ..image };
    assert!(check_recovery_image(&body, &chain, vec![], &wrong_time, &Authority).await.is_err());

    let missing = Image { has_retirement: false, ..image };
    let result = check_recovery_image(&body, &chain, vec![], &missing, &Authority).await;
    assert!(matches!(result, Err(error) if error.has_detail(public::CUT_RETIRED)));
}

#[test]
fn recovery_inventory_rejects_objects_outside_its_readable_prefix() {
    let mut body = CertificateBody {
        open_erase: None,
        held_rows: rtdb_recovery_proof::HeldRows::NotKnown,
        bucket: bucket(), writer_epoch: NonZeroU64::MIN, through: 3, through_version: 45, through_time: Timestamp(19),
        bucket_time: Timestamp(19),
        base: object("recovery/family/window/base", 2, 2, b"base"),
        suffix: vec![object("recovery/family/window/chunks/first", 3, 3, b"first")],
        certified: HeadIdentity { revision: 3, digest: [3; 32] },
    };
    assert!(body.check(window(), CERTIFICATE_LOCATOR).is_ok());
    assert!(body.check(window(), "certificate").is_err());
    assert!(body.check(window(), "recovery/family/other/certificate").is_err());

    let mut alias = body.clone();
    alias.base.locator = "custody/v1/base".into();
    alias.suffix[0].locator = "custody/v1/first".into();
    assert!(alias.check(window(), "custody/v1/certificate").is_err());

    for locator in ["recovery/family/window-other/first", "recovery/family/window/../first", CERTIFICATE_LOCATOR] {
        body.suffix[0].locator = locator.to_owned();
        assert!(body.check(window(), CERTIFICATE_LOCATOR).is_err(), "{locator}");
    }
}

#[tokio::test]
async fn certificate_retry_reseals_the_first_regions_signed_winner_under_the_partner_generation() {
    use parking_lot::Mutex;
    use std::sync::atomic::{AtomicBool, Ordering};

    struct Custody {
        partner_available: AtomicBool,
        stored: Mutex<BTreeMap<String, Vec<u8>>>,
        opening: Arc<Mutex<(Timestamp, u64)>>,
        after_partner_read: Option<(Timestamp, u64)>,
    }

    #[async_trait]
    impl RecoveryCustody for Custody {
        async fn register_shipment(&self, _: &CertificateBody, _: &str) -> Result<()> { unreachable!() }

        async fn create(&self, destination: RegisteredDestination<'_>, sealed: &[u8]) -> Result<()> {
            let region = destination.region();
            assert_eq!(destination.locator(), PUBLISHED_CERTIFICATE);
            if region == "west" && !self.partner_available.load(Ordering::SeqCst) {
                return Err(fault("Test region unavailable"));
            }
            if let std::collections::btree_map::Entry::Vacant(slot) = self.stored.lock().entry(region.to_owned()) {
                slot.insert(sealed.to_vec());
                return Ok(());
            }
            Err(fault("Test create-only conflict"))
        }

        async fn read_sealed(&self, _: &Bucket, region: &str, locator: &str) -> Result<Vec<u8>> {
            assert_eq!(locator, PUBLISHED_CERTIFICATE);
            let sealed = self.stored.lock().get(region).cloned().ok_or_else(|| fault("Test certificate absent"))?;
            if let ("west", Some(opening)) = (region, self.after_partner_read) {
                *self.opening.lock() = opening;
            }
            Ok(sealed)
        }
    }

    struct Authority {
        signer: PublicKey,
        opening: Arc<Mutex<(Timestamp, u64)>>,
    }

    impl Authority {
        fn opening(&self, bucket: &Bucket, region: &str) -> EligibleBucket {
            let (witnessed_now, signed_restorable_floor) = *self.opening.lock();
            eligible(bucket, window(), witnessed_now, signed_restorable_floor, regional_key(region))
        }
    }

    #[async_trait]
    impl RecoveryAuthority for Authority {
        async fn eligible_bucket(&self, bucket: &Bucket) -> Result<EligibleBucket> {
            Ok(self.opening(bucket, "east"))
        }

        async fn tenure(&self, bucket: &Bucket, epoch: NonZeroU64, _: u64) -> Result<Tenure> {
            Ok(Tenure {
                domain: StorageDomain::new(bucket.domain.as_str())?, database: bucket.database, epoch,
                start: 5, end: 9, signers: vec![self.signer.clone()],
            })
        }

        async fn open_regional_bucket(&self, bucket: &Bucket, region: &RegionalKey) -> Result<EligibleBucket> {
            assert!(bucket.regional_keys.contains(region));
            Ok(self.opening(bucket, &region.region))
        }
        async fn committed_state(&self, _: &FamilyHeader) -> Result<CommittedRecoveryState> {
            Ok(CommittedRecoveryState { issuer_marks: BTreeMap::new(), retired_effects: vec![] })
        }
        async fn closure_interval(&self, _: IssuerMark, _: IssuerMark) -> Result<Vec<ClosureReplay>> { unreachable!() }
        async fn register_exposure(&self, _: RecoveryExposure<'_>) -> Result<Exposure> { unreachable!() }
        async fn inherited_lineage(&self, _: &Bucket, _: rtdb_domain::time::TimeWindow) -> Result<LineageKey> { unreachable!() }
    }

    let active = RecoveryActivation(());
    let entropy = SeededEntropy::new(Seed(47));
    let writer = test_writer(4);
    let opening = Arc::new(Mutex::new((Timestamp(25), 2)));
    let writer_key = writer.public_key().clone();
    let authority = Authority { signer: writer_key.clone(), opening: opening.clone() };
    let custody = Custody {
        partner_available: AtomicBool::new(false), stored: Mutex::default(), opening, after_partner_read: None,
    };
    let bucket = bucket();
    let family = FamilyAddress { domain: StorageDomain::new(bucket.domain.as_str()).unwrap(), founder: bucket.founder };
    let header = FamilyHeader::successor(family.clone(), None, [3; 32], [4; 32]).unwrap();
    let sealed_base = seal_object(&active, &entropy, &bucket, PUBLISHED_BASE, &regional_key("east"), b"base").unwrap();
    let body = CertificateBody {
        open_erase: None,
        held_rows: rtdb_recovery_proof::HeldRows::NotKnown,
        bucket, writer_epoch: NonZeroU64::MIN, through: 7, through_version: 45, through_time: Timestamp(18),
        bucket_time: Timestamp(18),
        base: object(PUBLISHED_BASE, 7, 7, b"base"), suffix: vec![], certified: header.identity(),
    };
    fn candidate<'a>(entropy: &'a dyn Entropy, body: CertificateBody, writer: &TestWriter, custody: &'a Custody) -> CertifiedShipment<'a> {
        let certificate = Signed::sign(&body, writer).unwrap();
        CertifiedShipment { custody, entropy, body, locator: PUBLISHED_CERTIFICATE.into(), signed: certificate.as_bytes().to_vec() }
    }

    struct Refuse;
    impl Entropy for Refuse {
        fn fill_bytes(&self, _: &mut [u8]) -> std::result::Result<(), bijection_effects::EntropyFailed> {
            Err(bijection_effects::EntropyFailed)
        }
    }
    let refused = candidate(&Refuse, body.clone(), &writer, &custody);
    assert!(refused.publish(&active, &authority).await.is_err());
    assert!(custody.stored.lock().is_empty());

    let first = candidate(&entropy, body.clone(), &writer, &custody);
    let other = test_writer(5);
    let wrongly_signed = Signed::sign(&body, &other).unwrap();
    let live = authority.open_regional_bucket(&body.bucket, &body.bucket.regional_keys[0]).await.unwrap();
    let sealed = seal_object(&active, &entropy, &body.bucket, PUBLISHED_CERTIFICATE, live.key(), wrongly_signed.as_bytes()).unwrap();
    let tenure = authority.tenure(&body.bucket, body.writer_epoch, body.through).await.unwrap();
    assert!(open_certificate(&active, &body.bucket, &live, &tenure, PUBLISHED_CERTIFICATE, &sealed).is_err());
    assert!(first.publish(&active, &authority).await.is_err());
    let east = custody.stored.lock().get("east").cloned().unwrap();
    assert_eq!(custody.stored.lock().len(), 1);
    let open_in = |region: &str, sealed: &[u8]| open_bucket_record(&body.bucket, PUBLISHED_CERTIFICATE, &regional_key(region), sealed);
    assert_eq!(open_in("east", &east).unwrap().as_slice(), first.signed.as_slice());
    assert!(open_in("west", &east).is_err(), "the first region seals under its own generation only");

    custody.partner_available.store(true, Ordering::SeqCst);
    let different = candidate(&entropy, CertificateBody { through_time: Timestamp(19), bucket_time: Timestamp(19), ..body.clone() }, &writer, &custody);
    assert!(different.publish(&active, &authority).await.is_err());
    assert!(!custody.stored.lock().contains_key("west"));

    let retry = candidate(&entropy, body.clone(), &writer, &custody);
    let settled = retry.publish(&active, &authority).await.unwrap().into_cut();
    assert_eq!(settled.certificate_digest, <[u8; 32]>::from(Sha256::digest(&first.signed)));
    let west = custody.stored.lock().get("west").cloned().unwrap();
    assert_eq!(custody.stored.lock().get("east"), Some(&east), "the first region's durable winner is never replaced");
    assert_ne!(west, east, "the partner holds its own seal, not a byte copy");
    assert_eq!(open_in("west", &west).unwrap().as_slice(), first.signed.as_slice());
    assert!(open_in("east", &west).is_err());

    let source_sealed_partner = Custody {
        partner_available: AtomicBool::new(true),
        stored: Mutex::new(BTreeMap::from([(
            "west".to_owned(),
            seal_object(&active, &entropy, &body.bucket, PUBLISHED_CERTIFICATE, &regional_key("east"), &first.signed).unwrap(),
        )])),
        opening: Arc::new(Mutex::new((Timestamp(25), 2))),
        after_partner_read: None,
    };
    assert!(candidate(&entropy, body.clone(), &writer, &source_sealed_partner).publish(&active, &authority).await.is_err(),
        "a partner copy sealed under the source region's generation never counts as the partner's");

    let confirmed = confirm_shipped_cut(&active, settled.clone(), &custody, &authority).await.unwrap();
    assert_eq!(confirmed.into_cut(), settled, "the coordinator confirms the holder's cut from both regions");
    for altered in [
        cell::DatabaseCut { certificate_digest: [9; 32], ..settled.clone() },
        cell::DatabaseCut { covered_time: Timestamp(19), ..settled.clone() },
        cell::DatabaseCut { covered_version: 46, ..settled.clone() },
        cell::DatabaseCut { open_erase: Some(3), ..settled.clone() },
        cell::DatabaseCut { held_rows: HeldRows::None, ..settled.clone() },
        cell::DatabaseCut { writer_epoch: NonZeroU64::new(2).unwrap(), ..settled.clone() },
    ] {
        assert!(confirm_shipped_cut(&active, altered, &custody, &authority).await.is_err(),
            "a cut the regions' certificate does not name is never confirmed");
    }
    assert!(confirm_shipped_cut(&active, settled.clone(), &source_sealed_partner, &authority).await.is_err(),
        "a cut the two regions do not both hold under their own generations is never confirmed");

    struct Tip(Option<HeadIdentity>);
    #[async_trait]
    impl FamilyWitnessRead for Tip {
        async fn read_index(&self, _: &FamilyAddress) -> Result<Option<HeadIdentity>> { Ok(self.0) }
        async fn committed_at(&self, _: &FamilyAddress, _: u64) -> Result<HeadIdentity> { unreachable!() }
    }
    let same = Tip(Some(header.identity()));
    let moved = Tip(Some(HeadIdentity { revision: 2, digest: [2; 32] }));
    for (time, tip, kept) in [(19, &same, true), (20, &same, false), (19, &moved, false), (19, &Tip(None), false)] {
        let confirmed = confirm_unchanged_cut(&active, settled.clone(), Timestamp(time), tip, &custody, &authority).await.unwrap();
        assert_eq!(confirmed.map(cell::ShippedDatabaseCut::into_cut), kept.then(|| settled.clone()),
            "an image is kept in the width of its bucket and under its family head");
    }
    let open = cell::DatabaseCut { open_erase: Some(3), ..settled.clone() };
    assert!(confirm_unchanged_cut(&active, open, Timestamp(19), &same, &custody, &authority).await.unwrap().is_none(),
        "an image that no import accepts is made anew, so that the first one after the receipt covers the database");
    let altered = cell::DatabaseCut { certificate_digest: [9; 32], ..settled.clone() };
    assert!(confirm_unchanged_cut(&active, altered, Timestamp(19), &same, &custody, &authority).await.is_err());

    check_read_of_shipped_certificate(&active, &authority, family, header, settled, east, first.signed, sealed_base, &body).await;

    for (after_partner_read, expected) in [
        ((body.bucket.expires_at, body.through), Kind::NotFound(NotFoundKind::KeyExpired).code()),
        ((body.through_time, body.through_version + 1), public::CUT_RETIRED.code()),
    ] {
        let opening = Arc::new(Mutex::new((body.bucket_time, 2)));
        let authority = Authority { signer: writer_key.clone(), opening: opening.clone() };
        let custody = Custody {
            partner_available: AtomicBool::new(true),
            stored: Mutex::default(),
            opening,
            after_partner_read: Some(after_partner_read),
        };
        let result = candidate(&entropy, body.clone(), &writer, &custody).publish(&active, &authority).await;
        assert!(matches!(result, Err(error) if error.code.public_code() == expected));
        assert_eq!(custody.stored.lock().len(), 2);
    }
}

async fn check_read_of_shipped_certificate(
    active: &RecoveryActivation, authority: &dyn RecoveryAuthority, family: FamilyAddress, header: FamilyHeader,
    cut: cell::DatabaseCut, sealed: Vec<u8>, signed: Vec<u8>, sealed_base: Vec<u8>, body: &CertificateBody,
) {
    use parking_lot::Mutex;
    use std::{collections::VecDeque, sync::atomic::{AtomicUsize, Ordering}};

    struct Region {
        header: FamilyHeader,
        reads_with_quorum: AtomicUsize,
        registration: Mutex<Vec<u8>>,
    }

    #[async_trait]
    impl FamilyWitnessRead for Region {
        async fn read_index(&self, _: &FamilyAddress) -> Result<Option<HeadIdentity>> {
            self.reads_with_quorum.fetch_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1))
                .map_err(|_| Anomaly::from_code(KEY_HOME, "Test quorum lost"))?;
            Ok(Some(self.header.identity()))
        }

        async fn committed_at(&self, _: &FamilyAddress, revision: u64) -> Result<HeadIdentity> {
            assert_eq!(revision, self.header.identity().revision);
            Ok(self.header.identity())
        }
    }

    #[async_trait]
    impl FamilyMaterialRead for Region {
        fn region(&self) -> &str { "east" }

        async fn read_registration(&self, certificate: &str) -> Result<Vec<u8>> {
            assert_eq!(certificate, PUBLISHED_CERTIFICATE);
            Ok(self.registration.lock().clone())
        }

        async fn read_header(&self, _: &FamilyAddress, head: HeadIdentity) -> Result<Vec<u8>> {
            assert_eq!(head, self.header.identity());
            Ok(self.header.encode())
        }
    }

    struct Objects(BTreeMap<String, Vec<u8>>);
    #[async_trait]
    impl RecoveryRead for Objects {
        async fn get(&self, locator: &str) -> Result<Vec<u8>> {
            self.0.get(locator).cloned().ok_or_else(|| Anomaly::from_code(
                public::MISSING_OBJECT.code(), "Missing required certificate object",
            ))
        }
    }

    struct Publications(Mutex<VecDeque<std::result::Result<Option<CommittedCertificatePublication>, CertificateReadRefusal>>>);

    #[async_trait]
    impl CertificatePublications for Publications {
        async fn newest_eligible(
            &self, _: &FamilyAddress, _: Uuid, _: NonZeroU64, _: TimeWindow,
        ) -> std::result::Result<Option<CommittedCertificatePublication>, CertificateReadRefusal> {
            self.0.lock().pop_front().expect("scripted publication-journal read")
        }
    }

    #[derive(Clone, Copy)]
    struct Image(TimedCut);
    impl RecoveryImage for Image {
        fn cut(&self) -> (Lsn, TimedCut) { (Lsn(7), self.0) }
        fn apply_closure(&mut self, _: Uuid, _: u64, _: &[u8]) -> Result<()> { unreachable!() }
        fn certified_basis_covers_retirement(&self, _: [u8; 32]) -> Result<bool> { unreachable!() }
    }

    #[async_trait]
    impl RecoveryImageBuilder for Image {
        type Image = Self;
        async fn build(&self, _: &Bucket, _: &Object, _: &[Object], objects: Vec<Zeroizing<Vec<u8>>>) -> Result<Self> {
            assert_eq!(objects.len(), 1);
            assert_eq!(objects[0].as_slice(), b"base");
            Ok(*self)
        }
    }

    let database = cut.bucket.database;
    let image = Image(TimedCut { basis: Cut::new(*database.as_bytes(), 45), system_time: cut.covered_time });
    let mut objects = Objects(BTreeMap::from([
        (cut.certificate_locator.clone(), sealed.clone()), (PUBLISHED_BASE.into(), sealed_base),
    ]));
    let publication = CommittedCertificatePublication { revision: NonZeroU64::MIN, cut };
    let same_selection = || Ok(Some(publication.clone()));
    let publications = Publications(Mutex::new(VecDeque::from([same_selection(), same_selection()])));
    let clock = cell::keeper_rounds::KeeperSteps { next: std::sync::atomic::AtomicI64::new(1), step: 1 };

    let regional = Arc::new(Region {
        header, reads_with_quorum: AtomicUsize::new(2),
        registration: Mutex::new(custody::registration(body, PUBLISHED_CERTIFICATE).unwrap()),
    });
    let regional_family = RegionalFamilyRead::new(family, regional.clone(), regional.clone());
    let checked = regional_family.read_certificate(active, database, NonZeroU64::MIN,
        CertificateReadPorts { publications: &publications, clock: &clock, reader: &objects, authority, builder: &image }).await.unwrap().unwrap();
    assert_eq!(checked.cut(), image.0);
    assert_eq!(checked.covered_log_position(), Lsn(7));
    assert_eq!(checked.certificate(), signed.as_slice());
    assert_eq!(checked.checked_head(), regional.header.identity());
    assert_eq!(checked.bucket_end(), Timestamp(20));
    assert_eq!(regional.reads_with_quorum.load(Ordering::SeqCst), 0);

    let newer = CommittedCertificatePublication { revision: NonZeroU64::new(2).unwrap(), ..publication.clone() };
    *publications.0.lock() = VecDeque::from([same_selection(), Ok(Some(newer.clone())), Ok(Some(newer))]);
    regional.reads_with_quorum.store(4, Ordering::SeqCst);
    let checked = regional_family.read_certificate(active, database, NonZeroU64::MIN,
        CertificateReadPorts { publications: &publications, clock: &clock, reader: &objects, authority, builder: &image }).await.unwrap().unwrap();
    assert_eq!(checked.cut(), image.0);
    assert_eq!(regional.reads_with_quorum.load(Ordering::SeqCst), 0);

    let mut different = publication.clone();
    different.cut.certificate_digest = [0; 32];
    *publications.0.lock() = VecDeque::from([same_selection(), Ok(Some(different))]);
    regional.reads_with_quorum.store(2, Ordering::SeqCst);
    let refused = regional_family.read_certificate(active, database, NonZeroU64::MIN,
        CertificateReadPorts { publications: &publications, clock: &clock, reader: &objects, authority, builder: &image }).await;
    assert!(matches!(refused, Err(CertificateReadRefusal::Integrity(_))));

    let unresolved = Err(CertificateReadRefusal::Unavailable(Anomaly::from_code(KEY_HOME, "Newer publication outcome is unknown")));
    *publications.0.lock() = VecDeque::from([same_selection(), unresolved]);
    regional.reads_with_quorum.store(2, Ordering::SeqCst);
    let refused = regional_family.read_certificate(active, database, NonZeroU64::MIN,
        CertificateReadPorts { publications: &publications, clock: &clock, reader: &objects, authority, builder: &image }).await;
    assert!(matches!(refused, Err(CertificateReadRefusal::Unavailable(_))));

    *publications.0.lock() = VecDeque::from([same_selection(), same_selection()]);
    regional.reads_with_quorum.store(1, Ordering::SeqCst);
    let refused = regional_family.read_certificate(active, database, NonZeroU64::MIN,
        CertificateReadPorts { publications: &publications, clock: &clock, reader: &objects, authority, builder: &image }).await;
    assert!(matches!(refused, Err(CertificateReadRefusal::Unavailable(error)) if error.code == KEY_HOME));

    *publications.0.lock() = VecDeque::from([same_selection(), same_selection()]);
    regional.reads_with_quorum.store(2, Ordering::SeqCst);
    let registered = std::mem::take(&mut *regional.registration.lock());
    let refused = regional_family.read_certificate(active, database, NonZeroU64::MIN,
        CertificateReadPorts { publications: &publications, clock: &clock, reader: &objects, authority, builder: &image }).await;
    assert!(matches!(refused, Err(CertificateReadRefusal::Integrity(_))));
    *regional.registration.lock() = registered;

    *publications.0.lock() = VecDeque::from([same_selection(), same_selection()]);
    regional.reads_with_quorum.store(2, Ordering::SeqCst);
    objects.0.remove(PUBLISHED_BASE);
    let refused = regional_family.read_certificate(active, database, NonZeroU64::MIN,
        CertificateReadPorts { publications: &publications, clock: &clock, reader: &objects, authority, builder: &image }).await;
    assert!(matches!(refused, Err(CertificateReadRefusal::Integrity(error)) if error.has_detail(public::MISSING_OBJECT)));

    *publications.0.lock() = VecDeque::from([Ok(None)]);
    let absence = regional_family.read_certificate(active, database, NonZeroU64::MIN,
        CertificateReadPorts { publications: &publications, clock: &clock, reader: &objects, authority, builder: &image }).await.unwrap();
    assert!(absence.is_none());
}

#[test]
fn keeper_tenure_covers_only_its_database_domain_and_half_open_cut() {
    let bucket = bucket();
    let mut body = CertificateBody {
        open_erase: None,
        held_rows: rtdb_recovery_proof::HeldRows::NotKnown,
        writer_epoch: NonZeroU64::MIN, through: 7, through_version: 45, through_time: Timestamp(19),
        bucket_time: Timestamp(19),
        base: object("base", 7, 7, b"base"), suffix: vec![],
        certified: HeadIdentity { revision: 3, digest: [3; 32] }, bucket,
    };
    let mut tenure = Tenure {
        domain: StorageDomain::new("test").unwrap(), database: body.bucket.database,
        epoch: NonZeroU64::MIN, start: 7, end: 8,
        signers: vec![PublicKey::from_raw(rtdb_crypto::SignatureAlgorithm::Ed25519, &[4; 32]).unwrap()],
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
fn a_sealed_certificate_checks_cose_signer_tenure_and_inventory() {
    let writer = test_writer(7);
    let active = RecoveryActivation(());
    let entropy = SeededEntropy::new(Seed(47));
    let bucket = bucket();
    let live = eligible(&bucket, window(), bucket.start, 2, DataKey::new([7; 32]));
    let mut tenure = Tenure {
        domain: StorageDomain::new(bucket.domain.clone()).unwrap(),
        database: bucket.database, epoch: NonZeroU64::MIN, start: 2, end: 4,
        signers: vec![test_writer(3).public_key().clone(), writer.public_key().clone()],
    };
    let mut body = CertificateBody {
        open_erase: None,
        held_rows: rtdb_recovery_proof::HeldRows::NotKnown,
        bucket: bucket.clone(), writer_epoch: NonZeroU64::MIN, through: 3, through_version: 45, through_time: bucket.start,
        bucket_time: bucket.start,
        base: object("recovery/family/window/base", 2, 2, b"base"),
        suffix: vec![object("recovery/family/window/frames", 3, 3, b"frames")],
        certified: HeadIdentity { revision: 3, digest: [3; 32] },
    };
    let seal = |signed: &[u8]| seal_object(&active, &entropy, &bucket, CERTIFICATE_LOCATOR, live.key(), signed).unwrap();
    let signed = Signed::sign(&body, &writer).unwrap();
    let sealed = seal(signed.as_bytes());
    let open = |tenure: &Tenure, sealed: &[u8]| {
        open_certificate(&active, &bucket, &live, tenure, CERTIFICATE_LOCATOR, sealed).map(|(body, _)| body)
    };
    assert_eq!(open(&tenure, &sealed).unwrap(), body);
    assert_eq!(open_certificate(&active, &bucket, &live, &tenure, CERTIFICATE_LOCATOR, &sealed).unwrap().1, signed.as_bytes());

    tenure.end = body.through;
    assert!(open(&tenure, &sealed).is_err());
    tenure.end = 4;
    let mut tampered = signed.into_bytes();
    *tampered.last_mut().unwrap() ^= 1;
    assert!(open(&tenure, &seal(&tampered)).is_err());

    body.suffix[0].locator = "recovery/other/window/frames".into();
    let signed = Signed::sign(&body, &writer).unwrap();
    assert!(open(&tenure, &seal(signed.as_bytes())).is_err());
}

/// The same key's signature over other bytes, as for another system or purpose, never opens as a certificate, and neither does
/// the certificate that a key outside the tenure signed.
#[test]
fn a_certificate_opens_only_as_a_certificate_of_a_key_of_its_tenure() {
    struct Bare(TestWriter, &'static [u8]);
    impl Signer for Bare {
        fn sign(&self, _: &[u8]) -> Result<Vec<u8>> { unreachable!() }
        fn sign_cose(&self, message: &[u8]) -> Result<[u8; 64]> {
            self.0.0.sign_cose(&[self.1, message].concat())
        }
        fn public_key(&self) -> &PublicKey { self.0.public_key() }
    }
    let active = RecoveryActivation(());
    let entropy = SeededEntropy::new(Seed(47));
    let bucket = bucket();
    let live = eligible(&bucket, window(), bucket.start, 2, DataKey::new([7; 32]));
    let writer = test_writer(7);
    let tenure = Tenure {
        domain: StorageDomain::new(bucket.domain.clone()).unwrap(),
        database: bucket.database, epoch: NonZeroU64::MIN, start: 2, end: 4,
        signers: vec![test_writer(3).public_key().clone(), writer.public_key().clone()],
    };
    let body = CertificateBody {
        open_erase: None,
        held_rows: rtdb_recovery_proof::HeldRows::NotKnown,
        bucket: bucket.clone(), writer_epoch: NonZeroU64::MIN, through: 3, through_version: 45, through_time: bucket.start,
        bucket_time: bucket.start,
        base: object("recovery/family/window/base", 2, 2, b"base"),
        suffix: vec![object("recovery/family/window/frames", 3, 3, b"frames")],
        certified: HeadIdentity { revision: 3, digest: [3; 32] },
    };
    let open = |signer: &dyn Signer| {
        let signed = Signed::sign(&body, signer).unwrap();
        let sealed = seal_object(&active, &entropy, &bucket, CERTIFICATE_LOCATOR, live.key(), signed.as_bytes()).unwrap();
        open_certificate(&active, &bucket, &live, &tenure, CERTIFICATE_LOCATOR, &sealed).map(|(body, _)| body)
    };
    assert_eq!(open(&writer).unwrap(), body);
    assert!(open(&test_writer(8)).is_err());
    for context in [&b"rtdb/another-purpose/v1\0"[..], logkeeper_contract::SignKind::Batch.context(), logkeeper_contract::SignKind::Checkpoint.context()] {
        assert!(open(&Bare(test_writer(7), context)).is_err(), "{context:?}");
    }
}

#[test]
fn the_live_opening_checks_bucket_identity_policy_and_witnessed_expiry() {
    let bucket = bucket();
    let at = |window: Window, now: Timestamp| eligible(&bucket, window, now, 2, DataKey::new([7; 32]));
    let live = at(window(), bucket.start);
    assert!(live.check(&bucket).is_ok());

    let mut other = bucket.clone();
    other.regional_keys[0].generation.number += 10;
    assert!(live.check(&other).is_err());

    let longer = Window { window_micros: NonZeroU64::new(31).unwrap(), ..window() };
    assert!(at(longer, bucket.start).check(&bucket).is_err());

    assert!(at(window(), Timestamp::MIN).check(&bucket).is_err());
    assert!(at(window(), Timestamp(bucket.start.0 - 1)).check(&bucket).is_err());
    assert!(at(window(), Timestamp(bucket.expires_at.0 - 1)).check(&bucket).is_ok());
    let expired = at(window(), bucket.expires_at).check(&bucket).unwrap_err();
    assert!(expired.is(&Kind::NotFound(NotFoundKind::KeyExpired)));
}

#[test]
fn a_live_recovery_bucket_cannot_offer_a_cut_below_the_signed_floor() {
    let bucket = bucket();
    let with_floor = |floor: u64, now: Timestamp| eligible(&bucket, window(), now, floor, DataKey::new([7; 32]));
    let live = with_floor(7, Timestamp(25));
    assert!(live.check_cut(&bucket, Version(7)).is_ok());
    assert!(live.check_cut(&bucket, Version(8)).is_ok());
    assert!(live.check_cut(&bucket, Version(6)).unwrap_err().has_detail(public::CUT_RETIRED));

    let raised = with_floor(8, Timestamp(25));
    assert!(raised.check_cut(&bucket, Version(7)).unwrap_err().has_detail(public::CUT_RETIRED));
    let expired = with_floor(8, bucket.expires_at);
    assert!(expired.check_cut(&bucket, Version(8)).unwrap_err().is(&Kind::NotFound(NotFoundKind::KeyExpired)));
}

#[test]
fn recovery_object_copies_are_bound_to_the_exact_bucket_and_locator() {
    let active = RecoveryActivation(());
    let entropy = SeededEntropy::new(Seed(47));
    let key = DataKey::new([7; 32]);
    let bucket = bucket();
    let sealed = seal_object(&active, &entropy, &bucket, "base", &key, b"base image").unwrap();
    let replay = SeededEntropy::new(Seed(47));
    assert_eq!(seal_object(&active, &replay, &bucket, "base", &key, b"base image").unwrap(), sealed);
    let object = object("base", 2, 2, b"base image");
    assert_eq!(&**open_object(&active, &bucket, &object, &key, &sealed).unwrap(), b"base image");
    let resealed = seal_object(&active, &entropy, &bucket, "base", &key, b"base image").unwrap();
    assert_ne!(resealed, sealed);
    assert_eq!(&**open_object(&active, &bucket, &object, &key, &resealed).unwrap(), b"base image",
        "the inventory names the plaintext, so every seal of it opens");
    let other_plain = seal_object(&active, &entropy, &bucket, "base", &key, b"base imagf").unwrap();
    assert!(open_object(&active, &bucket, &object, &key, &other_plain).is_err());
    assert!(open_object(&active, &bucket, &object, &DataKey::new([8; 32]), &sealed).is_err(),
        "another region's generation does not open this region's seal");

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

    let mut progress = [BucketSettlement {
        bucket: bucket(),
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
    progress[0].regional[1] = UnavailableSince(Timestamp::MIN);
    assert_eq!(ReplicaSettlement::from_frozen_shipments(&progress), ReplicaSettlement::Pending);
    progress[0].regional[1] = TombstoneAndIssuedMaterialSettled;
    assert_eq!(ReplicaSettlement::from_frozen_shipments(&progress), ReplicaSettlement::Settled);

    let day = 86_400_000_000;
    let policy = Window { width_micros: NonZeroU64::new(day).unwrap(), window_micros: NonZeroU64::new(7 * day).unwrap() };
    assert_eq!(policy.available_region_settlement_bound(NonZeroU64::new(2 * day).unwrap()).unwrap(), 10 * day);
    assert!(policy.available_region_settlement_bound(NonZeroU64::MAX).is_err());
}

#[tokio::test]
async fn a_pass_certifies_only_cuts_of_its_barrier_and_names_the_databases_that_it_missed() {
    use cell::{CoverageJournal, ShippedDatabaseCut, publish_cell_cut};
    use rtdb_recovery_proof::cell::{BarrierDatabase, CellBarrier, CellManifest, DatabaseCut};
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct Journal {
        members: Vec<BarrierDatabase>,
        previous: Option<CellManifest>,
        published: AtomicUsize,
    }

    #[async_trait]
    impl CoverageJournal for Journal {
        async fn barrier(&self, cell: &str, barrier: NonZeroU64) -> Result<CellBarrier> {
            Ok(CellBarrier {
                cell: cell.into(), source_region: "east".into(), partner_region: "west".into(),
                prefix: "recovery/east".into(), barrier, census: Timestamp(19), databases: self.members.clone(), parked: Default::default(),
                unread: Default::default(),
            })
        }

        async fn newest(&self, _: &str) -> Result<Option<CellManifest>> { Ok(self.previous.clone()) }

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
            open_erase: None,
            held_rows: rtdb_recovery_proof::HeldRows::NotKnown,
            bucket, writer_epoch: NonZeroU64::MIN, covered_position: 7, covered_version: 45, covered_time: Timestamp(19),
            bucket_time: Timestamp(19),
            certificate_locator: format!("recovery/east/{:020}/{id}/certificate", 7), certificate_digest: [7; 32],
        }
    };
    let (a, b) = (cut(1), cut(2));
    let mut journal = Journal {
        members: vec![BarrierDatabase::from(&a), BarrierDatabase::from(&b)], previous: None, published: AtomicUsize::new(0),
    };
    let active = RecoveryActivation(());
    let barrier = NonZeroU64::new(7).unwrap();

    let nothing = publish_cell_cut(&active, "source", barrier, Vec::new(), &journal).await.unwrap_err();
    assert!(nothing.has_detail(public::UNCERTIFIED_COVERAGE));
    let other = DatabaseCut { covered_position: 8, ..b.clone() };
    assert!(publish_cell_cut(&active, "source", barrier, vec![ShippedDatabaseCut::for_test(a.clone()), ShippedDatabaseCut::for_test(other)], &journal).await.is_err());
    assert_eq!(journal.published.load(Ordering::SeqCst), 0);

    let manifest = publish_cell_cut(&active, "source", barrier, vec![ShippedDatabaseCut::for_test(b.clone()), ShippedDatabaseCut::for_test(a.clone())], &journal)
        .await.unwrap().manifest;
    assert_eq!(manifest.databases, [a.clone(), b.clone()]);
    assert!(manifest.behind.is_empty());
    assert_eq!(journal.published.load(Ordering::SeqCst), 1);

    // The next pass misses one database, which has no cut from before, and then one that has.
    let alone = publish_cell_cut(&active, "source", barrier, vec![ShippedDatabaseCut::for_test(a.clone())], &journal).await.unwrap().manifest;
    assert_eq!((alone.databases.as_slice(), &alone.behind), ([a.clone()].as_slice(), &[(b.bucket.database, None)].into()));
    journal.previous = Some(CellManifest { barrier: NonZeroU64::new(5).unwrap(), census: Timestamp(12), ..manifest });
    let kept = publish_cell_cut(&active, "source", barrier, vec![ShippedDatabaseCut::for_test(a.clone())], &journal).await.unwrap().manifest;
    assert_eq!(kept.databases, [a.clone(), b.clone()]);
    assert_eq!(kept.behind, [(b.bucket.database, Some(Timestamp(12)))].into());
    assert_eq!(kept.census_of(b.bucket.database), Some(Timestamp(12)));

    // A later pass finds both at the same commit. It certifies the cuts of the newest point again, and no other earlier one.
    let later = NonZeroU64::new(8).unwrap();
    let again = async |cuts: [&DatabaseCut; 2]| {
        let shipped = cuts.map(|cut| ShippedDatabaseCut::for_test(cut.clone())).into();
        publish_cell_cut(&active, "source", later, shipped, &journal).await
    };
    let unchanged = again([&a, &b]).await.unwrap().manifest;
    assert_eq!((unchanged.databases.as_slice(), unchanged.behind.len()), ([a.clone(), b.clone()].as_slice(), 0));
    let stale = DatabaseCut { certificate_digest: [8; 32], ..b.clone() };
    assert!(again([&a, &stale]).await.is_err());
}

#[test]
fn a_stale_cell_certificate_is_refused_for_recovery() {
    use rtdb_recovery_proof::{
        cell::{CellCertificate, CellManifest, CellRecoveryView, DatabaseCut, LiveBucket, WriterGeneration},
        verified::{verify_cell_cut, verify_latest_cell_cut},
    };

    let bucket = bucket();
    let manifest = CellManifest {
        cell: "source".into(),
        source_region: "east".into(),
        partner_region: "west".into(),
        prefix: "recovery/east/7".into(),
        barrier: NonZeroU64::new(7).unwrap(),
        census: Timestamp(19),
        databases: vec![DatabaseCut {
            open_erase: None,
            held_rows: rtdb_recovery_proof::HeldRows::NotKnown,
            bucket: bucket.clone(), writer_epoch: NonZeroU64::MIN, covered_position: 7, covered_version: 45, covered_time: Timestamp(19),
            bucket_time: Timestamp(19),
            certificate_locator: "recovery/east/7/1/certificate".into(), certificate_digest: [7; 32],
        }],
        behind: Default::default(),
    };
    let digest = manifest.digest().unwrap();
    let before = IssuerMark { issuer: Uuid::from_u128(41), position: 1, chain: [1; 32] };
    let head = ClosureLink { before, position: 2, effect: digest }.after().unwrap();
    let certificate = CellCertificate { manifest, before, successors: Vec::new() };
    let view = |now: i64, floor: u64, latest: [u8; 32]| CellRecoveryView {
        cell: "source".into(),
        head,
        now: Timestamp(now),
        latest: Some(latest),
        live_buckets: vec![LiveBucket { bucket: bucket.clone(), window: window(), restorable_floor: Version(floor) }],
        writer: WriterGeneration::Serving { generation: NonZeroU64::MIN, admitted_loss: None },
    };

    assert!(verify_latest_cell_cut(&certificate, "source", &view(25, 45, digest)).is_ok(),
        "the floor is a version, and the cut at log position 7 has the version 45");
    assert!(verify_cell_cut(&certificate, "other", &view(25, 7, digest)).is_err());
    let mut foreign = view(25, 7, digest);
    foreign.cell = "other".into();
    assert!(verify_cell_cut(&certificate, "source", &foreign).is_err());
    let mut missing = view(25, 45, digest);
    missing.live_buckets.clear();
    let error = verify_cell_cut(&certificate, "source", &missing).err().unwrap();
    assert!(error.is(&Kind::NotFound(NotFoundKind::KeyExpired)));
    let mut duplicated = view(25, 46, digest);
    duplicated.live_buckets.extend(view(25, 45, digest).live_buckets);
    let error = verify_cell_cut(&certificate, "source", &duplicated).err().unwrap();
    assert_eq!(error.code, rtdb_recovery_proof::errors::RECOVERY_EVIDENCE);
    let selected = verify_cell_cut(&certificate, "source", &view(25, 45, digest)).unwrap();
    assert_eq!(selected.living().map(|(cut, at)| (cut.bucket.database, at)).collect::<Vec<_>>(), [(bucket.database, Timestamp(19))]);
    assert!(selected.certified(Uuid::nil()).is_err());
    let mut inconsistent = certificate.clone();
    inconsistent.manifest.behind.insert(bucket.database, None);
    assert!(inconsistent.manifest.digest().is_err());
    let mut repeated = certificate.clone();
    repeated.manifest.databases.extend(certificate.manifest.databases.iter().cloned());
    assert!(repeated.manifest.digest().is_err());
    let expired = verify_cell_cut(&certificate, "source", &view(40, 7, digest)).err().unwrap();
    assert!(expired.is(&Kind::NotFound(NotFoundKind::KeyExpired)), "the certified bucket expired");
    let retired = verify_cell_cut(&certificate, "source", &view(25, 46, digest)).err().unwrap();
    assert!(retired.has_detail(public::CUT_RETIRED), "the cut fell below the signed floor");
    assert!(verify_latest_cell_cut(&certificate, "source", &view(25, 7, [9; 32])).is_err(), "a later publication superseded it");
    let advanced = IssuerMark { position: 3, ..head };
    assert!(verify_cell_cut(&certificate, "source", &CellRecoveryView { head: advanced, ..view(25, 7, digest) }).is_err(),
        "the witness moved past the certificate without its successor links");
}

#[test]
fn exposure_requires_a_named_replacement_in_the_fenced_cell_and_region() {
    use rtdb_recovery_proof::cell::cell_step::exposure_bound;
    assert!(exposure_bound(true, 1, true));
    assert!(!exposure_bound(false, 1, true));
    assert!(!exposure_bound(true, 0, true));
    assert!(!exposure_bound(true, 1, false));
}

#[test]
fn regional_open_cannot_splice_database_and_generation_or_name_escrow() {
    use rtdb_recovery_proof::cell::cell_step::regional_generation;
    let listed = |key| regional_generation(key, (7, 1), (8, 2));
    assert!(listed((7, 1)));
    assert!(listed((8, 2)));
    assert!(!listed((7, 2)));
    assert!(!listed((8, 1)));
    assert!(!regional_generation((7, 3), (7, 1), (7, 2)));
}

#[test]
fn a_manifest_refuses_only_an_entirely_failed_nonempty_set_in_manifest_order() {
    use rtdb_recovery_proof::cell::cell_step::collective_refusal;
    assert_eq!(collective_refusal::<u64, u8>(&[]), None);
    assert_eq!(collective_refusal(&[Ok(9), Err(2)]), None);
    assert_eq!(collective_refusal(&[Err(3), Err(2), Ok(9)]), None);
    assert_eq!(collective_refusal::<u64, _>(&[Err(3), Err(2)]), Some(&3));
}

#[test]
fn manifest_selection_needs_a_publication_matching_every_byte() {
    use rtdb_recovery_proof::cell::cell_step::manifest_selected;
    let digest = [0; 32];
    assert!(!manifest_selected(None, &digest));
    assert!(manifest_selected(Some(&digest), &digest));
    for at in 0..32 {
        let mut other = digest;
        other[at] = 1;
        assert!(!manifest_selected(Some(&other), &digest));
    }
}
