use std::{collections::BTreeSet, num::NonZeroU64, sync::atomic::{AtomicI64, Ordering}};

use parking_lot::Mutex;

use rtdb_blob::{StorageRoot, memory::MemoryBlobStore};
use rtdb_domain::tenant::{ExplicitCeiling, ExplicitCeilings, ExtendedRights, TenantSelector, TenantSelectors};
use rtdb_history::lineage::ForkPoint;
use rtdb_domain::names::CellName;
use rtdb_keys::family_head::recovery::{
    Bucket, CertificateReadRefusal, Generation, Object, RecoveryImage,
    RecoveryImageBuilder, RegionalKey,
    cell::{BirthBinding, RegionLoss, WriterFence, keeper_rounds::KeeperAt},
    image::{
        CertifiedImage, CertifiedImageBuilder, FounderBound, ImageAccess, ImageBase, ImageBinding, ImageBirth, ImageLineage,
        ImageRecord, ImageSuffix,
    },
};
use rtdb_keys::keyrings::LineageKey;
use rtdb_keys::family_head::recovery::replaced::{DestroyedRegion, ReplacedRegion, ReplacedRegions, SignedDestroyedRegion};
use rtdb_lineage::lineage_secrets::{KeyHomeLineageSecrets, RegionDestruction, region_destruction, replaced_regions};
use rtdb_unit_store::unit_store::{PlaintextTier, UnitStore};
use rtdb_value::coord::{Cut, TimedCut};
use sha2::{Digest as _, Sha256};

use super::*;
use crate::lifecycle::region_recovery::partner::{PartnerCertificate, PartnerCertificateRequest, ReplacementPlane};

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

async fn image(lineage_policy: ImageLineage, access: ImageAccess) -> Arc<CertifiedImage> {
    image_of(lineage_policy, access, [3; 32], ReplacedRegions::default(), Vec::new()).await
}

/// An image of the same cut whose base object, and so its inventoried digest, differs with `catalog_root`.
async fn image_of(
    lineage_policy: ImageLineage, access: ImageAccess, catalog_root: [u8; 32], replaced: ReplacedRegions, destroyed: Vec<DestroyedRegion>,
) -> Arc<CertifiedImage> {
    let base = ImageBase {
        database: SOURCE,
        position: 4,
        cut: TimedCut { basis: Cut::new(*SOURCE.as_bytes(), 9), system_time: Timestamp(12) },
        retired_effects: Vec::new(),
        catalog_root,
        root_publish: b"publish".to_vec(),
        deadlines: b"deadlines".to_vec().into(),
        open_erases: b"open erases".to_vec().into(),
        units: Vec::new(),
        birth: ImageBirth { custody: rtdb_history::disposal::Custody::Managed, realm: realm("source"), lineage_policy, access, statement: rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap(),
            audience_seed: rtdb_history::lineage::AudienceSeed::new([0x5c; 32]) },
        founder: CERTIFIED_BOUND,
        replaced,
        destroyed,
    }.encode(&rtdb_keys::family_head::recovery::image::ImageSalt::FIXTURE).unwrap();
    let suffix = ImageSuffix {
        database: SOURCE,
        records: vec![ImageRecord { position: 5, version: 10, system_time: Timestamp(13), batch: vec![1].into() }],
    }.encode(&rtdb_keys::family_head::recovery::image::ImageSalt::FIXTURE).unwrap();
    let entry = |locator: &str, first: u64, last: u64, plain: &[u8]| Object {
        locator: locator.into(), sha256: Sha256::digest(plain).into(), size: NonZeroU64::new(plain.len() as u64).unwrap(), first, last,
    };
    let base_entry = entry("recovery/east/7/1/base", 4, 4, base.as_slice());
    let suffix_entry = entry("recovery/east/7/1/suffix-5", 5, 5, suffix.as_slice());
    Arc::new(CertifiedImageBuilder.build(&bucket(), &base_entry, &[suffix_entry], vec![base, suffix]).await.unwrap())
}

fn point(image: &CertifiedImage) -> ForkPoint {
    ForkPoint { cut: image.cut().1, filter: None }
}

/// The founder of the source's fork family, as the certified bucket names it.
const FOUNDER: Uuid = Uuid::from_u128(2);

/// A replacement root that records the replacements it bore and, like the storage plane, finds the inherited lineage
/// already held. An exact retry returns the first digest.
struct CountingRoot {
    units: Arc<UnitStore>,
    born: Mutex<BTreeSet<Uuid>>,
}

impl CountingRoot {
    fn births(&self) -> usize {
        self.born.lock().len()
    }
}

#[async_trait]
impl ReplacementRoot for CountingRoot {
    async fn reopen(&self, replacement: Uuid, _: &ImageBinding, _: &CertifiedImage) -> Result<[u8; 32]> {
        assert!(self.born.lock().contains(&replacement));
        Ok(Sha256::digest(replacement.as_bytes()).into())
    }

    async fn inherit(&self, replacement: Uuid, founder: Uuid, replaced: &ReplacedRegions) -> Result<()> {
        rtdb_lineage::lineage_secrets::inherit_birth(&self.units, replacement, founder, replaced).await
    }

    async fn bear(&self, birth: &ReplacementBirth<'_>) -> Result<[u8; 32]> {
        assert_eq!(rtdb_lineage::lineage_secrets::lineage_of(&self.units, birth.replacement).await?, birth.binding.lineage);
        self.born.lock().insert(birth.replacement);
        Ok(Sha256::digest(birth.replacement.as_bytes()).into())
    }
}

/// One birth the designated recovery node bears from its checked image on Control's next request.
struct Staged {
    image: Arc<CertifiedImage>,
    point: ForkPoint,
    binding: ImageBinding,
    lineage: LineageKey,
}

/// The designated recovery node, in process: its storage plane bears the staged birth.
struct StagedNode {
    plane: ReplacementPlane,
    staged: Mutex<Option<Staged>>,
    opened_pool: Mutex<Pool>,
}

#[async_trait]
impl PartnerNode for StagedNode {
    async fn arm_import(&self, _: Uuid, _: Uuid, _: i64) -> Result<()> { Ok(()) }

    async fn is_spent(&self, _: Uuid) -> Result<bool> { Ok(false) }

    async fn give_up(&self, _: &ReleaseOrder) -> Result<Option<Uuid>> { unreachable!("no test of the birth records frees a source") }

    async fn open_writer(&self, replacement: Uuid, source: rtdb_value::coord::TimedCut, root: [u8; 32], terms: rtdb_history::lineage::BirthTerms) -> Result<rtdb_cell_records::records::ServingScope> {
        assert_eq!(source, TimedCut { basis: Cut::new(SOURCE.into_bytes(), 10), system_time: Timestamp(13) });
        assert_eq!(root, <[u8; 32]>::from(Sha256::digest(replacement.as_bytes())));
        assert_eq!(terms.statement, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap());
        Ok(rtdb_cell_records::records::ServingScope {
            r#ref: rtdb_cell_records::records::ScopeRef { database_id: Db(replacement), writer_epoch: 1 },
            cell: Cell::new("partner"), pool: self.opened_pool.lock().clone(),
        })
    }

    async fn read_certificate(
        &self, _: &PartnerCertificateRequest,
    ) -> std::result::Result<PartnerCertificate, CertificateReadRefusal> {
        unreachable!("the birth records never read a certificate")
    }

    async fn record_destroyed(&self, database: Uuid, statement: SignedDestroyedRegion) -> Result<RegionDestruction> {
        self.plane.record_destroyed(database, statement, Timestamp(50)).await
    }

    async fn bear(&self, request: &PartnerBirthRequest) -> Result<PartnerBirth> {
        let Staged { image, point, binding, lineage } = self.staged.lock().take().expect("a staged birth");
        let loss = &request.fence.loss;
        let lost = ReplacedRegion::new(&loss.source_cell, loss.operation, "east", point.cut.system_time, point.cut.system_time).unwrap();
        self.plane.bear(ReplacementBirth {
            source: request.source, lost: &lost, replacement: request.replacement, point, binding, image: &image, lineage: &lineage,
        }).await
    }
}

struct Fixture {
    history: ImportedHistory,
    node: Arc<StagedNode>,
    records: ControlRecords,
    units: Arc<UnitStore>,
    families: KeyHomeLineageSecrets,
    root: Arc<CountingRoot>,
    /// What the keepers answer. The images of the family end at the time of the certified cut.
    clock: Arc<AtomicI64>,
}

impl Fixture {
    /// Control asks the node to bear `staged` for `intent`.
    async fn bear(&self, staged: Staged, intent: &ImportIntent) -> Result<[u8; 32]> {
        *self.node.staged.lock() = Some(staged);
        self.history.reserve(intent, Timestamp(40)).await?;
        self.history.bear(intent).await
    }
}

async fn fixture() -> Fixture {
    let (opened, _) = MemoryBlobStore::new("partner").open_with_retirement(&StorageRoot::root()).unwrap();
    let keyrings = rtdb_keys::memory::memory_keyrings(Arc::new(rtdb_keys::memory::ManualLeaseClock::default())).unwrap();
    let records = ControlRecords::new(opened.registers.clone());
    let (units, _) = UnitStore::open_provider(opened, keyrings, PlaintextTier::Off).unwrap();
    let units = Arc::new(units.with_statement_roots(Arc::new(
        rtdb_cell_records::records::ControlStatementCheck::new(records.clone(), Cell::new("partner")),
    )));
    let families = KeyHomeLineageSecrets::new(Arc::clone(&units), Arc::clone(units.keys().lineages()));
    let root = Arc::new(CountingRoot { units: Arc::clone(&units), born: Mutex::new(BTreeSet::new()) });
    let clock = Arc::new(AtomicI64::new(0));
    let plane = ReplacementPlane::new(
        realm("partner"), Arc::clone(&units), families.clone(), Arc::clone(&root) as Arc<dyn ReplacementRoot>,
        Arc::new(KeeperAt(Arc::clone(&clock))),
    );
    let node = Arc::new(StagedNode { plane, staged: Mutex::new(None), opened_pool: Mutex::new(Pool::new("partner")) });
    let founders = FounderCommission { control: partner_control().await, pool: Pool::new("partner") };
    let history = ImportedHistory::new(
        RegisterStore::in_memory(), Cell::new("partner"), records.clone(), founders, Arc::clone(&node) as Arc<dyn PartnerNode>,
    );
    Fixture { history, node, records, units, families, root, clock }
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

fn fence() -> WriterFence {
    proof([0; 32]).binding.fence
}

/// Control's import intent for `replacement`, bound to the database certificate digest `certificate`.
fn intent_for(replacement: Uuid, certificate: [u8; 32]) -> ImportIntent {
    ImportIntent {
        fence: fence(), source: SOURCE, replacement, covered_position: 5, covered_version: 10,
        database_certificate_digest: certificate,
    }
}

fn intent() -> ImportIntent {
    intent_for(REPLACEMENT, [9; 32])
}

fn birth(image: &Arc<CertifiedImage>) -> Staged {
    Staged { image: Arc::clone(image), point: point(image), binding: image.binding([9; 32]), lineage: lineage(FOUNDER) }
}

#[tokio::test]
async fn an_exact_retry_of_a_birth_returns_the_first_digest_and_bears_once() {
    let fixture = fixture().await;
    let image = image(ImageLineage::Mutable, ImageAccess::Open).await;
    let first = fixture.bear(birth(&image), &intent()).await.unwrap();
    let again = fixture.bear(birth(&image), &intent()).await.unwrap();
    assert_eq!(first, again);
    assert_eq!(fixture.root.births(), 1);

    let key = fixture.history.birth_key(REPLACEMENT).unwrap();
    let born = fixture.history.births.read(&key).await.unwrap().unwrap().value;
    let mut changed = born.clone();
    changed.committed_birth_digest[0] ^= 1;
    assert!(settled(&born, &changed).unwrap_err().is(&Kind::Conflict(ConflictKind::Fenced)));

    let mut later = birth(&image);
    later.point.cut.system_time = Timestamp(14);
    assert!(fixture.bear(later, &intent()).await.is_err(), "a birth at another cut than its binding is refused");
    assert_eq!(fixture.root.births(), 1);
}

/// The source was itself a replacement. Its own source stays outstanding here, and each statement ends one wait.
#[tokio::test]
async fn a_second_loss_keeps_the_first_region_until_each_is_stated_destroyed() {
    let fixture = fixture().await;
    let earlier = ReplacedRegion::new("first", Uuid::from_u128(3), "west", Timestamp(5), Timestamp(5)).unwrap();
    let carried = ReplacedRegions::default().followed_by(earlier.clone()).unwrap();
    let image = image_of(ImageLineage::Mutable, ImageAccess::Open, [3; 32], carried.clone(), Vec::new()).await;
    fixture.bear(birth(&image), &intent()).await.unwrap();
    let source = ReplacedRegion::new("source", Uuid::from_u128(4), "east", point(&image).cut.system_time, point(&image).cut.system_time).unwrap();
    let regions = replaced_regions(&fixture.units, REPLACEMENT).await.unwrap();
    assert_eq!(regions, carried.followed_by(source.clone()).unwrap());

    let statement = async |cell: &str, loss| fixture.history.sign_destroyed(DestroyedRegion {
        source_cell: cell.into(), loss: Uuid::from_u128(loss), replacement_cell: "partner".into(), statement: "Closed.".into(),
        holds: rtdb_lineage::lineage_secrets::RegionHoldDecision::Released { statement: [9; 32] },
        carried_from: None,
    }).await.unwrap();
    let foreign = DestroyedRegion {
        source_cell: "source".into(), loss: Uuid::from_u128(4), replacement_cell: "partner".into(), statement: "Closed.".into(),
        holds: rtdb_lineage::lineage_secrets::RegionHoldDecision::Released { statement: [9; 32] },
        carried_from: None,
    };
    let stranger = partner_control().await;
    let elsewhere = ControlRecords::on(RegisterStore::in_memory());
    let forged = elsewhere.sign_destroyed_region(&Cell::new("partner"), foreign, &stranger).await.unwrap();
    assert!(fixture.node.record_destroyed(REPLACEMENT, forged).await.is_err(), "the Cell's trust history certified another Control");
    let mut altered = statement("source", 4).await;
    altered.destroyed.statement = "Seen to be open.".into();
    assert!(fixture.node.record_destroyed(REPLACEMENT, altered).await.is_err());
    assert!(region_destruction(&fixture.units, &source).await.unwrap().is_none());
    fixture.node.record_destroyed(REPLACEMENT, statement("source", 4).await).await.unwrap();
    assert!(region_destruction(&fixture.units, &source).await.unwrap().is_some());
    assert!(region_destruction(&fixture.units, &earlier).await.unwrap().is_none(), "the first region still holds its copies");
    fixture.node.record_destroyed(REPLACEMENT, statement("first", 3).await).await.unwrap();
    assert!(region_destruction(&fixture.units, &earlier).await.unwrap().is_some());
}

/// The source's Control was told that its own source is destroyed. The second import keeps that, under its own signature.
#[tokio::test]
async fn an_import_takes_over_the_statements_that_its_image_carries() {
    let fixture = fixture().await;
    let earlier = ReplacedRegion::new("first", Uuid::from_u128(3), "west", Timestamp(5), Timestamp(5)).unwrap();
    let told = DestroyedRegion {
        source_cell: "first".into(), loss: Uuid::from_u128(3), replacement_cell: "source".into(), statement: "Closed.".into(),
        holds: rtdb_lineage::lineage_secrets::RegionHoldDecision::Released { statement: [9; 32] },
        carried_from: None,
    };
    let carried = ReplacedRegions::default().followed_by(earlier.clone()).unwrap();
    let image = image_of(ImageLineage::Mutable, ImageAccess::Open, [3; 32], carried, vec![told.clone()]).await;
    fixture.bear(birth(&image), &intent()).await.unwrap();
    let held = region_destruction(&fixture.units, &earlier).await.unwrap().expect("the statement came with the image");
    assert_eq!(held.statement().destroyed(), &told.carried_to("partner"));
    let source = ReplacedRegion::new("source", Uuid::from_u128(4), "east", point(&image).cut.system_time, point(&image).cut.system_time).unwrap();
    assert!(region_destruction(&fixture.units, &source).await.unwrap().is_none(), "nobody spoke of the source itself");
}

#[tokio::test]
async fn a_replacement_serves_nothing_before_it_is_admitted() {
    let fixture = fixture().await;
    let image = image(ImageLineage::Mutable, restricted()).await;
    let digest = fixture.bear(birth(&image), &intent()).await.unwrap();
    let cell = Cell::new("partner");
    assert!(fixture.records.binding(&cell, Db(REPLACEMENT)).await.unwrap().is_none(), "a born replacement has no binding");
    assert!(fixture.records.read_route(&Cell::new("partner"), Db(REPLACEMENT)).await.unwrap().is_none());

    let mut changed = point(&image).cut;
    changed.system_time = Timestamp(14);
    assert!(fixture.history.admit(changed, &proof(digest)).await.is_err());
    changed = point(&image).cut;
    changed.basis = Cut::new(SOURCE.into_bytes(), 5);
    assert!(fixture.history.admit(changed, &proof(digest)).await.is_err());
    assert!(fixture.history.admit(point(&image).cut, &proof([0; 32])).await.is_err(), "another birth digest is refused");
    assert!(fixture.records.binding(&cell, Db(REPLACEMENT)).await.unwrap().is_none());

    fixture.history.admit(point(&image).cut, &proof(digest)).await.unwrap();
    fixture.history.admit(point(&image).cut, &proof(digest)).await.unwrap();
    let binding = fixture.records.binding(&cell, Db(REPLACEMENT)).await.unwrap().expect("an admitted replacement is bound");
    assert_eq!(fixture.records.read_route(&Cell::new("partner"), Db(REPLACEMENT)).await.unwrap().unwrap().value.pool, Pool::new("partner"));
    assert!(binding.birth.inherits_founder(), "the replacement succeeds its source within the inherited family");
    assert_eq!(binding.birth.succeeds, Some(Db(SOURCE)));
}

#[tokio::test]
async fn a_replacement_keeps_the_source_explicit_ceilings_and_its_erase_grant() {
    let fixture = fixture().await;
    let image = image(ImageLineage::Mutable, restricted()).await;
    let digest = fixture.bear(birth(&image), &intent()).await.unwrap();
    fixture.history.admit(point(&image).cut, &proof(digest)).await.unwrap();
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
    let image = image(ImageLineage::Mutable, ImageAccess::Open).await;
    assert!(!fixture.families.holds(FOUNDER).await.unwrap());
    fixture.bear(birth(&image), &intent()).await.unwrap();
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
    let image = image(ImageLineage::Mutable, ImageAccess::Open).await;
    let undeclared = rtdb_value::error::Kind::NotFound(rtdb_value::error::NotFoundKind::FounderUndeclared);
    assert!(fixture.records.founder_authority(&cell, Db(FOUNDER)).await.unwrap_err().is(&undeclared));
    let digest = fixture.bear(birth(&image), &intent()).await.unwrap();
    let founder = fixture.records.founder_authority(&cell, Db(FOUNDER)).await.unwrap();
    assert_eq!(founder.stale_work_bound(), StaleWorkBound::Declared(30), "the certified bound, never a caller's");
    assert_eq!(founder.founder(), *FOUNDER.as_bytes());
    fixture.bear(birth(&image), &intent()).await.unwrap();
    assert_eq!(fixture.records.founder_authority(&cell, Db(FOUNDER)).await.unwrap(), founder, "a retry keeps the entry");
    fixture.history.admit(point(&image).cut, &proof(digest)).await.unwrap();
    let read = fixture.records.member_founder_authority(&cell, &fixture.units, Db(REPLACEMENT)).await.unwrap();
    assert_eq!(read, founder, "ReadStaleWorkBound resolves the replacement to its inherited founder here");
}

#[tokio::test]
async fn a_lineage_key_for_another_family_is_refused_before_anything_is_written() {
    let fixture = fixture().await;
    let image = image(ImageLineage::Mutable, ImageAccess::Open).await;
    let foreign = lineage(Uuid::from_u128(77));
    let birth = Staged { lineage: foreign, ..birth(&image) };
    assert_eq!(fixture.bear(birth, &intent()).await.unwrap_err().code, rtdb_keys::errors::KEY_HOME_FAULT);
    assert_eq!(fixture.root.births(), 0);
    assert!(!fixture.families.holds(Uuid::from_u128(77)).await.unwrap());
    assert!(!rtdb_lineage::lineage_secrets::has_birth(&fixture.units, REPLACEMENT).await.unwrap());
}

#[tokio::test]
async fn a_replacement_refuses_a_family_key_other_than_the_one_this_cell_holds() {
    let fixture = fixture().await;
    let image = image(ImageLineage::Mutable, ImageAccess::Open).await;
    fixture.families.adopt(&LineageKey::new(FOUNDER, rtdb_keys::keyrings::Key32::new([1; 32]))).await.unwrap();
    assert!(fixture.bear(birth(&image), &intent()).await.is_err());
    assert_eq!(fixture.root.births(), 0);
}

/// The first attempt records its birth and stops before the keepers answer. The images end, and the disposal of the family's
/// last member can destroy the key from then on. The repeat reads the clock again, adopts nothing and bears nothing.
#[tokio::test]
async fn an_import_that_recorded_its_birth_goes_on_only_before_the_images_end() {
    let fixture = fixture().await;
    let image = image(ImageLineage::Mutable, ImageAccess::Open).await;
    let end = point(&image).cut.system_time;
    let source = ReplacedRegion::new("source", Uuid::from_u128(4), "east", end, end).unwrap();
    fixture.root.inherit(REPLACEMENT, FOUNDER, &ReplacedRegions::default().followed_by(source).unwrap()).await.unwrap();

    fixture.clock.store(end.0, Ordering::SeqCst);
    for _ in 0..2 {
        assert!(fixture.bear(birth(&image), &intent()).await.is_err());
        assert_eq!(fixture.root.births(), 0);
        assert!(!fixture.families.holds(FOUNDER).await.unwrap(), "a refused import holds no key");
    }
    assert!(rtdb_lineage::lineage_secrets::has_birth(&fixture.units, REPLACEMENT).await.unwrap(), "its timer ends it unborn");

    fixture.clock.store(end.0 - 1, Ordering::SeqCst);
    fixture.bear(birth(&image), &intent()).await.unwrap();
    assert!(fixture.families.holds(FOUNDER).await.unwrap());
}

#[tokio::test]
async fn an_immutable_lineage_is_never_succeeded_from_regional_history() {
    let fixture = fixture().await;
    let image = image(ImageLineage::Immutable, ImageAccess::Open).await;
    let refused = fixture.bear(birth(&image), &intent()).await.unwrap_err();
    assert_eq!(refused.code, rtdb_cell_records::errors::IMMUTABLE_LINEAGE);
    assert_eq!(fixture.root.births(), 0);
}

#[tokio::test]
async fn a_birth_whose_binding_disagrees_with_its_image_is_refused_before_the_storage_plane() {
    let fixture = fixture().await;
    let image = image(ImageLineage::Mutable, ImageAccess::Open).await;
    let mut foreign_base = birth(&image);
    foreign_base.binding.base_digest = [0; 32];
    assert_eq!(fixture.bear(foreign_base, &intent()).await.unwrap_err().code, rtdb_keys::errors::KEY_HOME_FAULT);
    let mut foreign_cut = birth(&image);
    foreign_cut.binding.cut.system_time = Timestamp(14);
    assert_eq!(fixture.bear(foreign_cut, &intent()).await.unwrap_err().code, rtdb_keys::errors::KEY_HOME_FAULT);
    assert_eq!(fixture.root.births(), 0);
    assert!(fixture.history.births.read(&fixture.history.birth_key(REPLACEMENT).unwrap()).await.unwrap().is_none());
}

#[tokio::test]
async fn control_records_no_birth_for_another_certificate_or_version() {
    let fixture = fixture().await;
    let image = image(ImageLineage::Mutable, ImageAccess::Open).await;
    let key = fixture.history.birth_key(REPLACEMENT).unwrap();
    let later = ImportIntent { covered_version: 11, ..intent() };
    for request in [later, intent_for(REPLACEMENT, [8; 32])] {
        let refused = fixture.bear(birth(&image), &request).await.unwrap_err();
        assert_eq!(refused.code, rtdb_keys::errors::KEY_HOME_FAULT);
        assert!(fixture.history.births.read(&key).await.unwrap().is_none());
    }
    fixture.bear(birth(&image), &intent()).await.unwrap();
    assert!(fixture.history.births.read(&key).await.unwrap().is_some());
}

#[tokio::test]
async fn a_retry_from_another_base_or_certificate_is_fenced() {
    let fixture = fixture().await;
    let image = image(ImageLineage::Mutable, ImageAccess::Open).await;
    fixture.bear(birth(&image), &intent()).await.unwrap();

    let rebased = image_of(ImageLineage::Mutable, ImageAccess::Open, [4; 32], ReplacedRegions::default(), Vec::new()).await;
    assert_eq!(rebased.cut(), image.cut());
    let refused = fixture.bear(birth(&rebased), &intent()).await.unwrap_err();
    assert!(refused.is(&Kind::Conflict(ConflictKind::Fenced)));

    let mut recertified = birth(&image);
    recertified.binding = image.binding([8; 32]);
    let refused = fixture.bear(recertified, &intent_for(REPLACEMENT, [8; 32])).await.unwrap_err();
    assert!(refused.is(&Kind::Conflict(ConflictKind::Fenced)));
    assert_eq!(fixture.root.births(), 1);
}

#[tokio::test]
async fn a_cell_pool_catalog_root_data_database_is_born_and_admitted_like_any_data_database() {
    let fixture = fixture().await;
    let image = image(ImageLineage::Mutable, ImageAccess::Closed).await;
    let digest = fixture.bear(birth(&image), &intent()).await.unwrap();
    fixture.history.admit(point(&image).cut, &proof(digest)).await.unwrap();
    let binding = fixture.records.binding(&Cell::new("partner"), Db(REPLACEMENT)).await.unwrap().expect("admitted");
    assert_eq!(binding.birth.lineage_policy, LineagePolicy::Mutable);
    assert_eq!(binding.birth.custody, rtdb_history::disposal::Custody::Managed);
    assert_eq!(binding.birth.birth_access, None, "a Cell-pool database serves no tenant before or after recovery");
    assert!(matches!(binding.access, rtdb_database::serving::AttachmentAccess::Closed));
    assert_eq!(fixture.records.read_route(&Cell::new("partner"), Db(REPLACEMENT)).await.unwrap().unwrap().value.pool, Pool::new("partner"));
    assert!(binding.birth.inherits_founder(), "the replacement inherits the source's family founder");
}

#[tokio::test]
async fn a_failed_handoff_leaves_the_reservation_for_an_exact_retry() {
    let fixture = fixture().await;
    let image = image(ImageLineage::Mutable, ImageAccess::Open).await;
    let digest = fixture.bear(birth(&image), &intent()).await.unwrap();
    let cell = Cell::new("partner");
    let db = Db(REPLACEMENT);
    *fixture.node.opened_pool.lock() = Pool::new("other");
    assert!(fixture.history.admit(point(&image).cut, &proof(digest)).await.is_err());
    assert!(fixture.records.named(&cell, db).await.unwrap().is_some());
    assert!(fixture.records.read_route(&cell, db).await.unwrap().is_none());
    *fixture.node.opened_pool.lock() = Pool::new("partner");
    fixture.history.admit(point(&image).cut, &proof(digest)).await.unwrap();
    let route = fixture.records.read_route(&cell, db).await.unwrap().unwrap().value;
    fixture.records.forget_route(&cell, &route.pool, db, route.stamp()).await.unwrap();
    let later = fixture.records.reserve_import(&cell, &route.pool, db).await.unwrap();
    assert_ne!(later.incarnation(), route.incarnation);
    assert!(fixture.history.admit(point(&image).cut, &proof(digest)).await.is_err());
    assert!(fixture.records.read_route(&cell, db).await.unwrap().is_none());
}

#[tokio::test]
async fn another_named_birth_with_the_same_source_and_access_cannot_publish() {
    let fixture = fixture().await;
    let image = image(ImageLineage::Mutable, ImageAccess::Open).await;
    let digest = fixture.bear(birth(&image), &intent()).await.unwrap();
    let cell = Cell::new("partner");
    let db = Db(REPLACEMENT);
    let other = NamedRecord {
        birth_access: Some(TenantAccess::Open), succeeds: Some(Db(SOURCE)), ..NamedRecord::new("other", rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap())
    };
    let refused = fixture.records.create_named(&cell, db, &other).await.unwrap_err();
    assert_eq!(refused.code, rtdb_cell_records::errors::CLAIMED_ID_TAKEN);
    assert!(fixture.records.named(&cell, db).await.unwrap().is_none(), "the refused birth leaves no record");
    fixture.history.admit(point(&image).cut, &proof(digest)).await.unwrap();
    assert!(fixture.records.read_route(&cell, db).await.unwrap().is_some());
}

/// An id that a database has or had is not free, and the reservation of one is given up.
#[tokio::test]
async fn a_used_id_is_not_free_for_an_import() {
    let fixture = fixture().await;
    let (cell, db) = (Cell::new("partner"), Db(REPLACEMENT));
    assert!(fixture.history.is_free(REPLACEMENT).await.unwrap());
    fixture.history.reserve(&intent(), Timestamp(40)).await.unwrap();
    let held = fixture.history.reserved(REPLACEMENT).await.unwrap().unwrap();
    fixture.history.release(REPLACEMENT, &held).await.unwrap();
    assert!(!fixture.records.birth_reserved(&cell, db).await.unwrap());
    fixture.records.create_named(&cell, db, &NamedRecord::new("orders", rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap())).await.unwrap();
    assert!(!fixture.history.is_free(REPLACEMENT).await.unwrap());
}

#[tokio::test]
async fn an_import_whose_reservation_is_gone_is_not_admitted() {
    let fixture = fixture().await;
    let image = image(ImageLineage::Mutable, ImageAccess::Open).await;
    let digest = fixture.bear(birth(&image), &intent()).await.unwrap();
    let (cell, db) = (Cell::new("partner"), Db(REPLACEMENT));
    let held = fixture.history.reserved(REPLACEMENT).await.unwrap().unwrap();
    fixture.history.release(REPLACEMENT, &held).await.unwrap();
    assert!(fixture.history.bear(&intent()).await.is_err(), "no birth makes a reservation without its timer");
    assert!(fixture.history.admit(point(&image).cut, &proof(digest)).await.is_err());
    assert!(fixture.records.read_route(&cell, db).await.unwrap().is_none());
}
