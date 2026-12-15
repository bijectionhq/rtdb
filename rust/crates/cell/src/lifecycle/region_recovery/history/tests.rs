use std::{
    collections::BTreeSet,
    num::NonZeroU64,
    sync::atomic::{AtomicUsize, Ordering},
};

use rtdb_blob::{StorageRoot, memory::MemoryBlobStore};
use rtdb_domain::tenant::{ExplicitCeiling, ExplicitCeilings, ExtendedRights, TenantSelector, TenantSelectors};
use rtdb_history::lineage::ForkPoint;
use rtdb_keys::family_head::recovery::{
    Bucket, Generation, Object, RecoveryImage, RecoveryImageBuilder, RegionalKey,
    cell::{BirthBinding, RegionLoss, WriterFence},
    image::{CertifiedImage, CertifiedImageBuilder, FounderBound, ImageBase, ImageBirth, ImageRecord, ImageSuffix},
};
use rtdb_unit_store::unit_store::{PlaintextTier, UnitStore};
use rtdb_value::coord::{Cut, TimedCut};
use sha2::{Digest as _, Sha256};

use super::*;

const SOURCE: Uuid = Uuid::from_u128(1);
const REPLACEMENT: Uuid = Uuid::from_u128(20);
const CONDUCTOR: [u8; 32] = [7; 32];
/// The family founder's stale-work bound the source Cell's Control held at capture.
const CERTIFIED_BOUND: FounderBound = FounderBound::Declared(30);

fn realm(name: &str) -> CellName {
    CellName::try_from(name.to_owned()).unwrap()
}

fn bucket() -> Bucket {
    Bucket {
        domain: "test".into(),
        database: SOURCE,
        founder: Uuid::from_u128(2),
        class: "small".into(),
        epoch: NonZeroU64::MIN,
        start: Timestamp(10),
        expires_at: Timestamp(40),
        regional_keys: [("east", 1), ("west", 2)].map(|(region, number)| RegionalKey {
            region: region.into(),
            generation: Generation { database: SOURCE, number },
        }),
        escrow: Generation { database: SOURCE, number: 3 },
    }
}

/// The source's birth: a restricted audience whose stable Conductor key holds an explicit Erase ceiling.
fn restricted() -> ImageAccess {
    let conductor = TenantSelector::CapabilityKey { cell: realm("source"), key_digest: CONDUCTOR };
    let identities = TenantSelectors::try_from(BTreeSet::from([conductor.clone()])).unwrap();
    let ceilings = ExplicitCeilings::declared(
        vec![ExplicitCeiling { identity: conductor, rights: ExtendedRights { erase: true, export: false } }], &identities,
    ).unwrap();
    ImageAccess::Restricted { identities, ceilings }
}

async fn image(class: ImageClass, access: ImageAccess) -> CertifiedImage {
    image_of(class, access, [3; 32]).await
}

/// An image of the same cut whose base object, and so its inventoried digest, differs with `catalog_root`.
async fn image_of(class: ImageClass, access: ImageAccess, catalog_root: [u8; 32]) -> CertifiedImage {
    let base = ImageBase {
        database: SOURCE,
        position: 4,
        cut: TimedCut { basis: Cut::new(*SOURCE.as_bytes(), 9), system_time: Timestamp(12) },
        issuer_marks: Vec::new(),
        retired_effects: Vec::new(),
        catalog_root,
        root_publish: b"publish".to_vec(),
        units: Vec::new(),
        birth: ImageBirth { realm: realm("source"), class, access },
        founder: CERTIFIED_BOUND,
    }.encode().unwrap();
    let suffix = ImageSuffix {
        database: SOURCE,
        records: vec![ImageRecord { position: 5, version: 10, system_time: Timestamp(13), batch: vec![1].into() }],
    }.encode().unwrap();
    let entry = |locator: &str, first: u64, last: u64, plain: &[u8]| Object {
        locator: locator.into(), sha256: Sha256::digest(plain).into(), size: NonZeroU64::new(plain.len() as u64).unwrap(), first, last,
    };
    let base_entry = entry("recovery/east/7/1/base", 4, 4, base.as_slice());
    let suffix_entry = entry("recovery/east/7/1/suffix-5", 5, 5, suffix.as_slice());
    CertifiedImageBuilder.build(&bucket(), &base_entry, &[suffix_entry], vec![base, suffix]).await.unwrap()
}

fn point(image: &CertifiedImage) -> ForkPoint {
    ForkPoint { cut: image.cut().1, filter: None }
}

/// The founder of the source's fork family, as the certified bucket names it.
const FOUNDER: Uuid = Uuid::from_u128(2);

/// A replacement root that counts its births and, like the storage plane, finds the inherited lineage already held.
struct CountingRoot {
    units: Arc<UnitStore>,
    births: AtomicUsize,
}

#[async_trait]
impl ReplacementRoot for CountingRoot {
    async fn bear(&self, birth: &ReplacementBirth<'_>) -> Result<[u8; 32]> {
        assert_eq!(rtdb_lineage::lineage_secrets::lineage_of(&self.units, birth.replacement).await?, birth.binding.lineage);
        self.births.fetch_add(1, Ordering::SeqCst);
        Ok(Sha256::digest(birth.replacement.as_bytes()).into())
    }
}

struct Fixture {
    history: ImportedHistory,
    records: ControlRecords,
    units: Arc<UnitStore>,
    families: KeyHomeLineageSecrets,
    root: Arc<CountingRoot>,
}

async fn fixture() -> Fixture {
    let (opened, _) = MemoryBlobStore::new("partner").open_with_retirement(&StorageRoot::root()).unwrap();
    let keyrings = futures::executor::block_on(rtdb_keys::memory::memory_keyrings(Arc::new(rtdb_keys::memory::ManualLeaseClock::default()))).unwrap();
    let records = ControlRecords::new(opened.registers.clone());
    let (units, _) = UnitStore::open_provider(opened, keyrings, PlaintextTier::Off).unwrap();
    let units = Arc::new(units);
    let families = KeyHomeLineageSecrets::new(Arc::clone(&units), Arc::clone(units.keys().lineages()));
    let root = Arc::new(CountingRoot { units: Arc::clone(&units), births: AtomicUsize::new(0) });
    let founders = FounderCommission { control: partner_control().await, pool: Pool::new("partner") };
    let history = ImportedHistory::new(
        RegisterStore::in_memory(), Cell::new("partner"), records.clone(), Arc::clone(&units), families.clone(), founders,
        Arc::clone(&root) as Arc<dyn ReplacementRoot>,
    );
    Fixture { history, records, units, families, root }
}

/// This Cell's Control member identity, which signs the re-established founder entry.
async fn partner_control() -> rtdb_identity::NodeIdentity {
    use rtdb_identity::{NodeIdentity, NodeSubject, PoolAddress, UrnSubjectCodec, local::LocalAuthority};
    let wall = rtdb_effects::system::wall();
    let ca = LocalAuthority::new(wall.clone(), std::time::Duration::from_secs(60), UrnSubjectCodec::logkeeper()).unwrap();
    let subject = NodeSubject::member(
        rtdb_domain::names::NodeId::new(Uuid::from_u128(1)).unwrap(), PoolAddress::control("partner").unwrap(),
    );
    NodeIdentity::obtain(&ca.caller(subject), ca.trust(), wall.now().to_system_time().unwrap()).await.unwrap()
}

/// The source family's lineage key, as the recovery authority opens it behind the settled fence.
fn lineage(founder: Uuid) -> LineageKey {
    LineageKey::new(founder, rtdb_keys::keyrings::Key32::new([6; 32]))
}

fn proof(digest: [u8; 32]) -> DeclaredLossBirth {
    DeclaredLossBirth {
        binding: BirthBinding {
            fence: WriterFence {
                loss: RegionLoss {
                    operation: Uuid::from_u128(4),
                    source_cell: "source".into(),
                    replacement_cell: "partner".into(),
                    partner_region: "west".into(),
                    manifest_digest: [3; 32],
                    expected_writer_generation: NonZeroU64::MIN,
                },
                generation: NonZeroU64::new(2).unwrap(),
                reader_expires_at: Timestamp(30),
            },
            source_database: SOURCE,
            covered_position: 5,
            covered_version: 10,
            database_certificate_digest: [9; 32],
            replacement_database: REPLACEMENT,
            replacement_birth_digest: digest,
        },
        signature: vec![1],
    }
}

static INHERITED: std::sync::LazyLock<LineageKey> = std::sync::LazyLock::new(|| lineage(FOUNDER));

fn birth<'a>(image: &'a CertifiedImage, replacement: Uuid) -> ReplacementBirth<'a> {
    ReplacementBirth {
        source: SOURCE, replacement, point: point(image), binding: image.binding([9; 32]), image, lineage: &INHERITED,
    }
}

#[tokio::test]
async fn an_exact_retry_of_a_birth_returns_the_first_digest_and_bears_once() {
    let fixture = fixture().await;
    let image = image(ImageClass::Data, ImageAccess::Open).await;
    let first = fixture.history.bear(birth(&image, REPLACEMENT)).await.unwrap();
    let again = fixture.history.bear(birth(&image, REPLACEMENT)).await.unwrap();
    assert_eq!(first, again);
    assert_eq!(fixture.root.births.load(Ordering::SeqCst), 1);

    let mut later = birth(&image, REPLACEMENT);
    later.point.cut.system_time = Timestamp(14);
    let refused = fixture.history.bear(later).await.unwrap_err();
    assert!(refused.is(&Kind::Conflict(ConflictKind::Fenced)));
}

#[tokio::test]
async fn a_replacement_serves_nothing_before_it_is_admitted() {
    let fixture = fixture().await;
    let image = image(ImageClass::Data, restricted()).await;
    let digest = fixture.history.bear(birth(&image, REPLACEMENT)).await.unwrap();
    let cell = Cell::new("partner");
    assert!(fixture.records.binding(&cell, Db(REPLACEMENT)).await.unwrap().is_none(), "a born replacement has no binding");

    assert!(fixture.history.admit(REPLACEMENT, &proof([0; 32])).await.is_err(), "another birth digest is refused");
    assert!(fixture.records.binding(&cell, Db(REPLACEMENT)).await.unwrap().is_none());

    fixture.history.admit(REPLACEMENT, &proof(digest)).await.unwrap();
    fixture.history.admit(REPLACEMENT, &proof(digest)).await.unwrap();
    let binding = fixture.records.binding(&cell, Db(REPLACEMENT)).await.unwrap().expect("an admitted replacement is bound");
    assert!(binding.birth.inherits_founder(), "the replacement succeeds its source within the inherited family");
    assert_eq!(binding.birth.succeeds, Some(Db(SOURCE)));
}

#[tokio::test]
async fn a_replacement_keeps_the_source_explicit_ceilings_and_its_erase_grant() {
    let fixture = fixture().await;
    let image = image(ImageClass::Data, restricted()).await;
    let digest = fixture.history.bear(birth(&image, REPLACEMENT)).await.unwrap();
    fixture.history.admit(REPLACEMENT, &proof(digest)).await.unwrap();
    let binding = fixture.records.binding(&Cell::new("partner"), Db(REPLACEMENT)).await.unwrap().unwrap();
    let ImageAccess::Restricted { ceilings: source, .. } = restricted() else { unreachable!() };
    let ceilings = binding.access.explicit_ceilings();
    assert_eq!(ceilings.entries().len(), source.entries().len());
    assert_eq!(ceilings.rights_of(&realm("partner"), CONDUCTOR), source.rights_of(&realm("source"), CONDUCTOR));
    assert!(ceilings.rights_of(&realm("partner"), CONDUCTOR).erase);
    assert!(binding.access.admits(Some(rtdb_domain::tenant::TenantMember::CapabilityKey {
        cell: &realm("partner"), key_digest: CONDUCTOR,
    })));
}

#[tokio::test]
async fn a_replacement_inherits_the_certified_source_lineage_under_this_cell_key_home() {
    let fixture = fixture().await;
    let image = image(ImageClass::Data, ImageAccess::Open).await;
    assert!(!fixture.families.holds(FOUNDER).await.unwrap());
    fixture.history.bear(birth(&image, REPLACEMENT)).await.unwrap();
    assert_eq!(rtdb_lineage::lineage_secrets::lineage_of(&fixture.units, REPLACEMENT).await.unwrap(), FOUNDER);
    assert_eq!(rtdb_lineage::lineage_secrets::family_root(&fixture.units, REPLACEMENT).await.unwrap(), Some(FOUNDER),
        "the replacement roots the inherited family here, so its disposal destroys the family key");
    assert!(fixture.families.holds(FOUNDER).await.unwrap());
    assert!(!rtdb_lineage::lineage_secrets::has_birth(&fixture.units, FOUNDER).await.unwrap(), "the founder is never born here");
    assert!(!rtdb_lineage::lineage_secrets::has_birth(&fixture.units, SOURCE).await.unwrap(), "the source is never born here");
}

#[tokio::test]
async fn a_replacement_re_establishes_its_family_founder_bound_from_the_certified_image() {
    use rtdb_tx::founder_authority::StaleWorkBound;
    let fixture = fixture().await;
    let cell = Cell::new("partner");
    let image = image(ImageClass::Data, ImageAccess::Open).await;
    let undeclared = rtdb_value::error::Kind::NotFound(rtdb_value::error::NotFoundKind::FounderUndeclared);
    assert!(fixture.records.founder_authority(&cell, Db(FOUNDER)).await.unwrap_err().is(&undeclared));
    let digest = fixture.history.bear(birth(&image, REPLACEMENT)).await.unwrap();
    let founder = fixture.records.founder_authority(&cell, Db(FOUNDER)).await.unwrap();
    assert_eq!(founder.stale_work_bound(), StaleWorkBound::Declared(30), "the certified bound, never a caller's");
    assert_eq!(founder.founder(), *FOUNDER.as_bytes());
    fixture.history.bear(birth(&image, REPLACEMENT)).await.unwrap();
    assert_eq!(fixture.records.founder_authority(&cell, Db(FOUNDER)).await.unwrap(), founder, "a retry keeps the entry");
    fixture.history.admit(REPLACEMENT, &proof(digest)).await.unwrap();
    let read = fixture.records.member_founder_authority(&cell, &fixture.units, Db(REPLACEMENT)).await.unwrap();
    assert_eq!(read, founder, "ReadStaleWorkBound resolves the replacement to its inherited founder here");
}

#[tokio::test]
async fn a_lineage_key_for_another_family_is_refused_before_anything_is_written() {
    let fixture = fixture().await;
    let image = image(ImageClass::Data, ImageAccess::Open).await;
    let foreign = lineage(Uuid::from_u128(77));
    let birth = ReplacementBirth { lineage: &foreign, ..birth(&image, REPLACEMENT) };
    assert_eq!(fixture.history.bear(birth).await.unwrap_err().code, rtdb_keys::errors::KEY_HOME_FAULT);
    assert_eq!(fixture.root.births.load(Ordering::SeqCst), 0);
    assert!(!fixture.families.holds(Uuid::from_u128(77)).await.unwrap());
    assert!(!rtdb_lineage::lineage_secrets::has_birth(&fixture.units, REPLACEMENT).await.unwrap());
}

#[tokio::test]
async fn a_replacement_refuses_a_family_key_other_than_the_one_this_cell_holds() {
    let fixture = fixture().await;
    let image = image(ImageClass::Data, ImageAccess::Open).await;
    fixture.families.adopt(&LineageKey::new(FOUNDER, rtdb_keys::keyrings::Key32::new([1; 32]))).await.unwrap();
    assert!(fixture.history.bear(birth(&image, REPLACEMENT)).await.is_err());
    assert_eq!(fixture.root.births.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn a_ledger_is_never_succeeded_from_regional_history() {
    let fixture = fixture().await;
    let image = image(ImageClass::Ledger, ImageAccess::Open).await;
    let refused = fixture.history.bear(birth(&image, REPLACEMENT)).await.unwrap_err();
    assert_eq!(refused.code, rtdb_cell_records::errors::LEDGER_CLASS);
    assert_eq!(fixture.root.births.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn a_birth_whose_binding_disagrees_with_its_image_is_refused_before_the_storage_plane() {
    let fixture = fixture().await;
    let image = image(ImageClass::Data, ImageAccess::Open).await;
    let mut foreign_base = birth(&image, REPLACEMENT);
    foreign_base.binding.base_digest = [0; 32];
    assert_eq!(fixture.history.bear(foreign_base).await.unwrap_err().code, rtdb_keys::errors::KEY_HOME_FAULT);
    let mut foreign_cut = birth(&image, REPLACEMENT);
    foreign_cut.binding.cut.system_time = Timestamp(14);
    assert_eq!(fixture.history.bear(foreign_cut).await.unwrap_err().code, rtdb_keys::errors::KEY_HOME_FAULT);
    assert_eq!(fixture.root.births.load(Ordering::SeqCst), 0);
    assert!(fixture.history.births.read(&fixture.history.birth_key(REPLACEMENT).unwrap()).await.unwrap().is_none());
}

#[tokio::test]
async fn a_retry_from_another_base_or_certificate_is_fenced() {
    let fixture = fixture().await;
    let image = image(ImageClass::Data, ImageAccess::Open).await;
    fixture.history.bear(birth(&image, REPLACEMENT)).await.unwrap();

    let rebased = image_of(ImageClass::Data, ImageAccess::Open, [4; 32]).await;
    assert_eq!(rebased.cut(), image.cut());
    let refused = fixture.history.bear(birth(&rebased, REPLACEMENT)).await.unwrap_err();
    assert!(refused.is(&Kind::Conflict(ConflictKind::Fenced)));

    let mut recertified = birth(&image, REPLACEMENT);
    recertified.binding = image.binding([8; 32]);
    let refused = fixture.history.bear(recertified).await.unwrap_err();
    assert!(refused.is(&Kind::Conflict(ConflictKind::Fenced)));
    assert_eq!(fixture.root.births.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn a_cell_pool_catalog_root_data_database_is_born_and_admitted_like_any_data_database() {
    let fixture = fixture().await;
    let image = image(ImageClass::Data, ImageAccess::Closed).await;
    let digest = fixture.history.bear(birth(&image, REPLACEMENT)).await.unwrap();
    fixture.history.admit(REPLACEMENT, &proof(digest)).await.unwrap();
    let binding = fixture.records.binding(&Cell::new("partner"), Db(REPLACEMENT)).await.unwrap().expect("admitted");
    assert_eq!(binding.birth.class, DatabaseClass::Data);
    assert_eq!(binding.birth.birth_access, None, "a Cell-pool database serves no tenant before or after recovery");
    assert!(matches!(binding.access, rtdb_database::serving::AttachmentAccess::Closed));
    assert!(binding.birth.inherits_founder(), "the replacement inherits the source's family founder");
}
