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
    image::{CertifiedImage, CertifiedImageBuilder, ImageBase, ImageBirth, ImageRecord, ImageSuffix},
};
use rtdb_unit_store::unit_store::{PlaintextTier, UnitStore};
use rtdb_value::coord::{Cut, TimedCut};
use sha2::{Digest as _, Sha256};

use super::*;

const SOURCE: Uuid = Uuid::from_u128(1);
const REPLACEMENT: Uuid = Uuid::from_u128(20);
const CONDUCTOR: [u8; 32] = [7; 32];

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

/// A replacement root that founds the replacement's lineage under `founder` and counts its births.
struct CountingRoot {
    units: Arc<UnitStore>,
    founder: Uuid,
    births: AtomicUsize,
}

#[async_trait]
impl ReplacementRoot for CountingRoot {
    async fn bear(&self, birth: &ReplacementBirth<'_>) -> Result<[u8; 32]> {
        if self.founder != birth.replacement {
            rtdb_lineage::lineage_secrets::write_birth(&self.units, self.founder, self.founder).await?;
        }
        rtdb_lineage::lineage_secrets::write_birth(&self.units, birth.replacement, self.founder).await.or_else(|error| {
            if self.births.load(Ordering::SeqCst) > 0 { Ok(()) } else { Err(error) }
        })?;
        self.births.fetch_add(1, Ordering::SeqCst);
        Ok(Sha256::digest(birth.replacement.as_bytes()).into())
    }
}

struct Fixture {
    history: ImportedHistory,
    records: ControlRecords,
    root: Arc<CountingRoot>,
}

fn fixture(founder: Uuid) -> Fixture {
    let (opened, _) = MemoryBlobStore::new("partner").open_with_retirement(&StorageRoot::root()).unwrap();
    let keyrings = futures::executor::block_on(rtdb_keys::memory::memory_keyrings(Arc::new(rtdb_keys::memory::ManualLeaseClock::default()))).unwrap();
    let records = ControlRecords::new(opened.registers.clone());
    let (units, _) = UnitStore::open_provider(opened, keyrings, PlaintextTier::Off).unwrap();
    let units = Arc::new(units);
    let root = Arc::new(CountingRoot { units: Arc::clone(&units), founder, births: AtomicUsize::new(0) });
    let history = ImportedHistory::new(
        RegisterStore::in_memory(), Cell::new("partner"), records.clone(), units, Arc::clone(&root) as Arc<dyn ReplacementRoot>,
    );
    Fixture { history, records, root }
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
            database_certificate_digest: [9; 32],
            replacement_database: REPLACEMENT,
            replacement_birth_digest: digest,
        },
        signature: vec![1],
    }
}

fn birth<'a>(image: &'a CertifiedImage, replacement: Uuid) -> ReplacementBirth<'a> {
    ReplacementBirth { source: SOURCE, replacement, point: point(image), binding: image.binding([9; 32]), image }
}

#[tokio::test]
async fn an_exact_retry_of_a_birth_returns_the_first_digest_and_bears_once() {
    let fixture = fixture(REPLACEMENT);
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
    let fixture = fixture(REPLACEMENT);
    let image = image(ImageClass::Data, restricted()).await;
    let digest = fixture.history.bear(birth(&image, REPLACEMENT)).await.unwrap();
    let cell = Cell::new("partner");
    assert!(fixture.records.binding(&cell, Db(REPLACEMENT)).await.unwrap().is_none(), "a born replacement has no binding");

    assert!(fixture.history.admit(REPLACEMENT, &proof([0; 32])).await.is_err(), "another birth digest is refused");
    assert!(fixture.records.binding(&cell, Db(REPLACEMENT)).await.unwrap().is_none());

    fixture.history.admit(REPLACEMENT, &proof(digest)).await.unwrap();
    fixture.history.admit(REPLACEMENT, &proof(digest)).await.unwrap();
    let binding = fixture.records.binding(&cell, Db(REPLACEMENT)).await.unwrap().expect("an admitted replacement is bound");
    assert!(!binding.birth.inherits_founder());
}

#[tokio::test]
async fn a_replacement_keeps_the_source_explicit_ceilings_and_its_erase_grant() {
    let fixture = fixture(REPLACEMENT);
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
async fn a_replacement_founds_fresh_keys_and_never_the_source_lineage() {
    let fixture = fixture(SOURCE);
    let image = image(ImageClass::Data, ImageAccess::Open).await;
    let refused = fixture.history.bear(birth(&image, REPLACEMENT)).await.unwrap_err();
    assert_eq!(refused.code, rtdb_keys::errors::KEY_HOME_FAULT);
    assert!(fixture.history.births.read(&fixture.history.birth_key(REPLACEMENT).unwrap()).await.unwrap().is_none());
}

#[tokio::test]
async fn a_ledger_is_never_succeeded_from_regional_history() {
    let fixture = fixture(REPLACEMENT);
    let image = image(ImageClass::Ledger, ImageAccess::Open).await;
    let refused = fixture.history.bear(birth(&image, REPLACEMENT)).await.unwrap_err();
    assert_eq!(refused.code, rtdb_cell_records::errors::LEDGER_CLASS);
    assert_eq!(fixture.root.births.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn a_birth_whose_binding_disagrees_with_its_image_is_refused_before_the_storage_plane() {
    let fixture = fixture(REPLACEMENT);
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
    let fixture = fixture(REPLACEMENT);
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
    let fixture = fixture(REPLACEMENT);
    let image = image(ImageClass::Data, ImageAccess::Closed).await;
    let digest = fixture.history.bear(birth(&image, REPLACEMENT)).await.unwrap();
    fixture.history.admit(REPLACEMENT, &proof(digest)).await.unwrap();
    let binding = fixture.records.binding(&Cell::new("partner"), Db(REPLACEMENT)).await.unwrap().expect("admitted");
    assert_eq!(binding.birth.class, DatabaseClass::Data);
    assert_eq!(binding.birth.birth_access, None, "a Cell-pool database serves no tenant before or after recovery");
    assert!(matches!(binding.access, rtdb_database::serving::AttachmentAccess::Closed));
    assert!(!binding.birth.inherits_founder());
}
