use std::{collections::BTreeSet, num::NonZeroU64, sync::atomic::{AtomicUsize, Ordering}};

use parking_lot::Mutex;
use rtdb_keys::family_head::recovery::{
    Bucket, ClosureLink, Generation, IssuerMark, RegionalKey, Window,
    cell::{
        CellCertificate, CellManifest, CellRecoveryView, DatabaseCut, LiveBucket, ReaderGrant, RegionLoss, WriterFence, WriterGeneration,
        verify_cell_cut,
    },
};
use rtdb_value::timestamp::Timestamp;
use sha2::{Digest as _, Sha256};

use super::*;

const SOURCE: Uuid = Uuid::from_u128(1);
const REPLACEMENT: Uuid = Uuid::from_u128(20);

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

fn certificate() -> CellCertificate {
    let manifest = CellManifest {
        cell: "source".into(),
        source_region: "east".into(),
        partner_region: "west".into(),
        prefix: "recovery/east/7".into(),
        barrier: NonZeroU64::new(7).unwrap(),
        census: Timestamp(14),
        databases: vec![DatabaseCut {
            open_erase: None,
            bucket: bucket(),
            writer_epoch: NonZeroU64::MIN,
            covered_position: 6,
            covered_version: 11,
            covered_time: Timestamp(14),
            bucket_time: Timestamp(14),
            certificate_locator: "recovery/east/7/1/certificate".into(),
            certificate_digest: [7; 32],
        }],
        behind: Default::default(),
    };
    CellCertificate { manifest, before: IssuerMark { issuer: Uuid::from_u128(41), position: 1, chain: [1; 32] }, successors: Vec::new() }
}

fn view(certificate: &CellCertificate) -> CellRecoveryView {
    let digest = certificate.manifest.digest().unwrap();
    CellRecoveryView {
        cell: "source".into(),
        head: ClosureLink { before: certificate.before, position: 2, effect: digest }.after().unwrap(),
        now: Timestamp(25),
        latest: Some(digest),
        live_buckets: vec![LiveBucket {
            bucket: bucket(),
            window: Window { width_micros: NonZeroU64::new(10).unwrap(), window_micros: NonZeroU64::new(30).unwrap() },
            restorable_floor: rtdb_value::coord::Version(0),
        }],
        writer: WriterGeneration::Retired(ReaderGrant { fence: fence(certificate, 12), expires_at: Timestamp(30) }),
    }
}

fn fence(certificate: &CellCertificate, operation: u128) -> WriterFence {
    WriterFence {
        loss: RegionLoss {
            operation: Uuid::from_u128(operation),
            source_cell: "source".into(),
            replacement_cell: "partner".into(),
            partner_region: "west".into(),
            manifest_digest: certificate.manifest.digest().unwrap(),
            expected_writer_generation: NonZeroU64::new(4).unwrap(),
        },
        generation: NonZeroU64::new(5).unwrap(),
    }
}

fn import_intent(fence: WriterFence, replacement: Uuid) -> ImportIntent {
    ImportIntent { fence, source: SOURCE, replacement, covered_position: 6, covered_version: 11, database_certificate_digest: [7; 32] }
}

#[derive(Default)]
struct History {
    /// The key that the Cell's trust history certifies now.
    control: Mutex<Vec<u8>>,
    births: AtomicUsize,
    /// The ids that a database has or had.
    used: Mutex<BTreeSet<Uuid>>,
    /// The id that an ordinary birth takes right before the import reserves its route.
    born_late: Mutex<Option<Uuid>>,
    reserved: Mutex<BTreeSet<Uuid>>,
    /// The ids that no birth gets any more.
    spent: Mutex<BTreeSet<Uuid>>,
    admitted: Mutex<Vec<(Uuid, DeclaredLossBirth)>>,
}

#[async_trait]
impl ReplacementHistory for History {
    async fn is_free(&self, replacement: Uuid) -> Result<bool> {
        Ok(!self.used.lock().contains(&replacement))
    }

    async fn reserve(&self, intent: &ImportIntent, _: Timestamp) -> Result<()> {
        self.reserved.lock().insert(intent.replacement);
        if let Some(late) = self.born_late.lock().take() { self.used.lock().insert(late); }
        Ok(())
    }

    async fn reserved(&self, replacement: Uuid) -> Result<Option<PoolReference>> {
        let held = self.reserved.lock().contains(&replacement);
        Ok(held.then(|| serde_json::from_value(serde_json::json!({ "pool": "recovery", "admitted": replacement })).unwrap()))
    }

    async fn is_spent(&self, replacement: Uuid) -> Result<bool> { Ok(self.spent.lock().contains(&replacement)) }

    async fn release(&self, replacement: Uuid, held: &PoolReference) -> Result<()> {
        assert_eq!(self.reserved(replacement).await?.as_ref().unwrap_or(held), held);
        self.reserved.lock().remove(&replacement);
        Ok(())
    }

    async fn bear(&self, intent: &ImportIntent) -> Result<[u8; 32]> {
        assert_eq!((intent.source, intent.database_certificate_digest, intent.covered_position), (SOURCE, [7; 32], 6));
        if self.spent.lock().contains(&intent.replacement) { return Err(used_id(intent.replacement)); }
        self.births.fetch_add(1, Ordering::SeqCst);
        Ok(Sha256::digest(intent.replacement.as_bytes()).into())
    }

    async fn certify(&self) -> Result<CertifiedControl> {
        Ok(CertifiedControl { trust_revision: NonZeroU64::MIN, certificate_chain: Vec::new(), spki: self.control.lock().clone() })
    }

    async fn certified_key(&self, control: &CertifiedControl) -> Result<PublicKey> {
        PublicKey::from_spki(&control.spki)
    }

    async fn sign_destroyed(&self, _: DestroyedRegion) -> Result<SignedDestroyedRegion> {
        unreachable!("no installer test states a region destroyed")
    }

    async fn admit(&self, source: rtdb_value::coord::TimedCut, proof: &DeclaredLossBirth) -> Result<()> {
        assert_eq!(source.basis, rtdb_value::coord::Cut::new(SOURCE.into_bytes(), 11));
        assert_eq!(source.system_time, Timestamp(14));
        self.admitted.lock().push((proof.binding.replacement_database, proof.clone()));
        Ok(())
    }
}

fn installer(history: Arc<History>) -> RegionalReplacementInstaller {
    installer_over(RegionImports::new(RegisterStore::in_memory(), "partner".into()), history)
}

/// An installer over `imports` whose Control has a new key.
fn installer_over(imports: RegionImports, history: Arc<History>) -> RegionalReplacementInstaller {
    let signer = rtdb_identity::NodeKey::generate().unwrap().signer();
    *history.control.lock() = signer.spki();
    RegionalReplacementInstaller::new(imports, history, signer)
}

/// What the witness answers when it is asked which replacement it names.
struct Exposures(Result<Option<Uuid>>);

#[async_trait]
impl rtdb_keys::family_head::recovery::cell::CellCoverageRead for Exposures {
    async fn latest(&self, _: &str) -> Result<Option<(CellCertificate, CellRecoveryView)>> { unreachable!("a release reads no certificate") }
}

#[async_trait]
impl CellRecoveryRead for Exposures {
    async fn read_index(&self, _: &CellManifest) -> Result<CellRecoveryView> { unreachable!("a release reads no view") }

    async fn exposed(&self, _: &str, _: Uuid, source: Uuid) -> Result<Option<Uuid>> {
        assert_eq!(source, SOURCE);
        self.0.clone()
    }
}

/// The id of a bound import is spent before its birth. Only an operator frees the source, and only while the witness is known to
/// name nothing for it. Another import then binds it, and the first id never comes back.
#[tokio::test]
async fn a_source_is_freed_from_a_replacement_that_can_never_be_born() {
    let certificate = certificate();
    let view = view(&certificate);
    let cut = verify_cell_cut(&certificate, "source", &view).unwrap();
    let history = Arc::new(History::default());
    let installer = installer(history.clone());
    let intent = import_intent(fence(&certificate, 12), REPLACEMENT);
    let order = ReleaseOrder { source_cell: "source".into(), operation: Uuid::from_u128(12), source: SOURCE, replacement: REPLACEMENT };
    let (clear, named) = (Exposures(Ok(None)), Exposures(Ok(Some(REPLACEMENT))));
    assert!(installer.release(&order, &clear).await.is_err(), "nothing is bound");

    history.spent.lock().insert(REPLACEMENT);
    assert!(installer.install(&intent, &cut).await.is_err());
    let successor = import_intent(fence(&certificate, 12), Uuid::from_u128(77));
    assert!(installer.install(&successor, &cut).await.is_err(), "the source is bound to the first id");

    history.spent.lock().clear();
    assert!(installer.release(&order, &clear).await.is_err(), "the replacement can still be born");
    history.spent.lock().insert(REPLACEMENT);
    assert!(installer.release(&order, &named).await.is_err());
    assert!(installer.release(&order, &Exposures(Err(unsettled()))).await.is_err(), "a silent witness counts as one that names it");
    assert!(installer.release(&ReleaseOrder { operation: Uuid::from_u128(13), ..order.clone() }, &clear).await.is_err());
    assert!(history.reserved.lock().contains(&REPLACEMENT), "a refused release gives nothing back");

    for _ in 0..2 { installer.release(&order, &clear).await.unwrap(); }
    assert!(!history.reserved.lock().contains(&REPLACEMENT));
    assert!(installer.install(&intent, &cut).await.is_err());
    let proof = installer.install(&successor, &cut).await.unwrap();
    assert_eq!(proof.binding.replacement_database, Uuid::from_u128(77));
    assert!(installer.release(&order, &clear).await.is_err(), "the source is bound again");
    assert_eq!(history.births.load(Ordering::SeqCst), 1);
}

/// The birth is settled, the process stops before the admission, and the Control that retries has another key.
#[tokio::test]
async fn a_settled_birth_is_admitted_after_the_key_of_its_control_was_replaced() {
    let certificate = certificate();
    let view = view(&certificate);
    let cut = verify_cell_cut(&certificate, "source", &view).unwrap();
    let history = Arc::new(History::default());
    let first = installer(history.clone());
    let intent = import_intent(fence(&certificate, 12), REPLACEMENT);
    let proof = first.install(&intent, &cut).await.unwrap();

    let later = installer_over(first.imports.clone(), history.clone());
    assert_ne!(later.control_key().spki(), first.control_key().spki());
    assert_eq!(later.install(&intent, &cut).await.unwrap(), proof);
    assert_eq!(later.signer_of(&intent, &proof).await.unwrap().unwrap().spki(), first.control_key().spki());
    let digest = Sha256::digest(REPLACEMENT.as_bytes()).into();
    let forged = proof.binding.clone().sign(&cut, later.signer.as_ref()).unwrap();
    assert!(later.admit(&intent, &cut, &view, digest, forged).await.is_err(), "it is not the receipt that settled");
    later.admit(&intent, &cut, &view, digest, proof.clone()).await.unwrap();
    assert_eq!(history.admitted.lock().as_slice(), &[(REPLACEMENT, proof)]);
}

#[tokio::test]
async fn replaying_the_same_birth_returns_the_recorded_receipt_without_a_second_birth() {
    let certificate = certificate();
    let view = view(&certificate);
    let cut = verify_cell_cut(&certificate, "source", &view).unwrap();
    let history = Arc::new(History::default());
    let installer = installer(history.clone());
    let intent = import_intent(fence(&certificate, 12), REPLACEMENT);

    assert!(installer.installed(&intent).await.unwrap().is_none());
    let first = installer.install(&intent, &cut).await.unwrap();
    let point = ForkPoint {
        cut: rtdb_value::coord::TimedCut { basis: rtdb_value::coord::Cut::new(SOURCE.into_bytes(), 11), system_time: Timestamp(14) },
        filter: None,
    };
    let genesis = |root| rtdb_history::lineage::ForkedBirth::imported(REPLACEMENT.into(), SOURCE.into(), point, root, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]))).unwrap();
    let records = &installer.imports.records;
    let cell = Cell::new("partner");
    let db = Db(REPLACEMENT);
    let pool = rtdb_cell_records::records::Pool::new("recovery");
    let born = BornReplacement {
        enrollment: records.reserve_import(&cell, &pool, db).await.unwrap(),
        source: SOURCE, version: 11, time: Timestamp(14), committed_birth_digest: first.binding.replacement_birth_digest,
        binding: [9; 32], access: None, statement: rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap(),
        audience_seed: rtdb_history::lineage::AudienceSeed::new([0x5c; 32]),
    };
    let births = Register::new(records.store().clone(), ControlFamily::RegionImport.declaration());
    let key = BornReplacement::key(&births, "partner", REPLACEMENT).unwrap();
    births.create(&key, &born).await.unwrap();
    let selected = genesis(first.binding.replacement_birth_digest);
    assert!(installer.imports.restore_birth(selected, "recovery").await.unwrap_err().prior_use_unknown());
    records.create_imported(&cell, db, &born.named(REPLACEMENT), &born.enrollment).await.unwrap();
    assert!(installer.imports.restore_birth(selected, "recovery").await.is_err());
    records.publish_import(&cell, db, &born.enrollment).await.unwrap();
    assert!(installer.imports.restore_birth(selected, "other").await.is_err());
    let mut later = point;
    later.cut.system_time = Timestamp(15);
    let altered = rtdb_history::lineage::ForkedBirth::imported(
        REPLACEMENT.into(), SOURCE.into(), later, first.binding.replacement_birth_digest, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32])),
    ).unwrap();
    assert!(installer.imports.restore_birth(altered, "recovery").await.is_err());
    let opened = installer.imports.restore_birth(selected, "recovery").await.unwrap();
    assert_eq!(opened, first);
    let absent = RegionImports::new(RegisterStore::in_memory(), "partner".into());
    assert!(absent.restore_birth(selected, "recovery").await.is_err());
    assert!(installer.imports.restore_birth(genesis([8; 32]), "recovery").await.is_err());
    assert_eq!(first.binding.fence.generation.get(), 5, "bound to the lost writer generation plus one");
    assert!(history.admitted.lock().is_empty());

    let replayed = installer.install(&intent, &cut).await.unwrap();
    let observed = installer.installed(&intent).await.unwrap().unwrap();
    assert_eq!(history.births.load(Ordering::SeqCst), 1);
    for receipt in [replayed, observed] {
        assert_eq!(receipt, first);
        installer.admit(&intent, &cut, &view, Sha256::digest(REPLACEMENT.as_bytes()).into(), receipt).await.unwrap();
    }
    assert_eq!(history.admitted.lock().as_slice(), &[(REPLACEMENT, first.clone()), (REPLACEMENT, first)]);
}

#[tokio::test]
async fn a_second_birth_against_a_different_fence_or_mapping_is_refused() {
    let certificate = certificate();
    let view = view(&certificate);
    let cut = verify_cell_cut(&certificate, "source", &view).unwrap();
    let history = Arc::new(History::default());
    let installer = installer(history.clone());
    installer.install(&import_intent(fence(&certificate, 12), REPLACEMENT), &cut).await.unwrap();

    let fenced = Kind::Conflict(ConflictKind::Fenced);
    let other_fence = import_intent(fence(&certificate, 13), REPLACEMENT);
    assert!(installer.installed(&other_fence).await.err().unwrap().is(&fenced));
    assert!(installer.install(&other_fence, &cut).await.err().unwrap().is(&fenced));

    let mut later_generation = fence(&certificate, 12);
    later_generation.generation = NonZeroU64::new(6).unwrap();
    assert!(installer.install(&import_intent(later_generation, REPLACEMENT), &cut).await.err().unwrap().is(&fenced));

    let other_replacement = import_intent(fence(&certificate, 12), Uuid::from_u128(21));
    assert!(installer.install(&other_replacement, &cut).await.err().unwrap().is(&fenced));
    assert_eq!(history.births.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn an_intent_that_disagrees_with_the_certificate_is_refused_before_any_claim() {
    let certificate = certificate();
    let view = view(&certificate);
    let cut = verify_cell_cut(&certificate, "source", &view).unwrap();
    let history = Arc::new(History::default());
    let installer = installer(history.clone());
    let intent = import_intent(fence(&certificate, 12), REPLACEMENT);

    let shifted = ImportIntent { covered_position: 5, ..import_intent(fence(&certificate, 12), REPLACEMENT) };
    let reversioned = ImportIntent { covered_version: 6, ..import_intent(fence(&certificate, 12), REPLACEMENT) };
    assert!(installer.install(&reversioned, &cut).await.is_err(), "the intent names another version");
    assert!(installer.install(&shifted, &cut).await.is_err(), "the intent names another covered position");
    let resealed = ImportIntent { database_certificate_digest: [8; 32], ..import_intent(fence(&certificate, 12), REPLACEMENT) };
    assert!(installer.install(&resealed, &cut).await.is_err(), "the intent names another certificate");

    assert!(installer.installed(&intent).await.unwrap().is_none());
    assert_eq!(history.births.load(Ordering::SeqCst), 0);
    installer.install(&intent, &cut).await.unwrap();
}

#[tokio::test]
async fn settled_birth_requires_the_same_history_and_fence_before_admission() {
    let certificate = certificate();
    let mut view = view(&certificate);
    let cut = verify_cell_cut(&certificate, "source", &view).unwrap();
    let history = Arc::new(History::default());
    let installer = installer(history.clone());
    let intent = import_intent(fence(&certificate, 12), REPLACEMENT);
    let proof = installer.install(&intent, &cut).await.unwrap();

    assert!(installer.admit(&intent, &cut, &view, [8; 32], proof.clone()).await.is_err());
    let mut corrupted = proof.clone();
    corrupted.signature.clear();
    assert!(installer.admit(&intent, &cut, &view, Sha256::digest(REPLACEMENT.as_bytes()).into(), corrupted).await.is_err());
    let other = import_intent(fence(&certificate, 13), REPLACEMENT);
    let signed = other.bind_birth(proof.binding.replacement_birth_digest).sign(&cut, installer.signer.as_ref()).unwrap();
    assert!(installer.admit(&intent, &cut, &view, Sha256::digest(REPLACEMENT.as_bytes()).into(), signed).await.is_err());
    view.writer = WriterGeneration::Retired(ReaderGrant { fence: other.fence, expires_at: Timestamp(30) });
    assert!(installer.admit(&intent, &cut, &view, Sha256::digest(REPLACEMENT.as_bytes()).into(), proof.clone()).await.is_err());
    view.live_buckets.clear();
    assert!(verify_cell_cut(&certificate, "source", &view).is_err());
    assert!(history.admitted.lock().is_empty());
    assert_eq!(installer.installed(&intent).await.unwrap(), Some(proof));
}

#[tokio::test]
async fn stale_settler_can_recover_only_the_exact_installed_root() {
    let certificate = certificate();
    let view = view(&certificate);
    let cut = verify_cell_cut(&certificate, "source", &view).unwrap();
    let installer = installer(Arc::new(History::default()));
    let intent = import_intent(fence(&certificate, 12), REPLACEMENT);
    let Told::<_, Tag, [u8; 32], _, _>::Taken(claim) = installer.imports.take(&intent).await.unwrap() else { panic!("a new claim") };
    assert_eq!(claim.value.standing, ClaimStanding::Open);
    let Found::Bound(prior) = installer.imports.bind(&intent).await.unwrap() else { panic!("a new import") };
    let winner = installer.install(&intent, &cut).await.unwrap();
    let control = installer.history.certify().await.unwrap();
    let receipt = |proof| InstalledBirth { proof, control: control.clone() };
    let replay = installer.imports.settle(&intent, &prior, receipt(winner.clone())).await.unwrap();
    assert_eq!(replay.proof, winner);
    let competing = intent.bind_birth([8; 32]).sign(&cut, installer.signer.as_ref()).unwrap();
    assert!(installer.imports.settle(&intent, &prior, receipt(competing)).await.is_err());
    assert_eq!(installer.installed(&intent).await.unwrap(), Some(winner));
}

/// An id that is used binds nothing, so the source is imported under another one. That is so for an id that was used before the
/// import, and for one that another birth took between the first look and the reservation.
#[tokio::test]
async fn a_used_replacement_id_leaves_the_source_free_for_another_one() {
    let certificate = certificate();
    let view = view(&certificate);
    let cut = verify_cell_cut(&certificate, "source", &view).unwrap();
    let (first, second) = (Uuid::from_u128(21), Uuid::from_u128(22));
    let history = Arc::new(History::default());
    history.used.lock().insert(first);
    let installer = installer(history.clone());
    let taken = Kind::Forbidden(rtdb_value::error::ForbiddenKind::IdTaken);
    let refused = installer.install(&import_intent(fence(&certificate, 12), first), &cut).await.unwrap_err();
    assert!(refused.is(&taken) && !refused.prior_use_unknown());
    assert!(installer.imports.claims.read(&installer.imports.claim_key(first).unwrap()).await.unwrap().is_none(), "nothing was written");

    *history.born_late.lock() = Some(second);
    for _ in 0..2 {
        assert!(installer.install(&import_intent(fence(&certificate, 12), second), &cut).await.unwrap_err().is(&taken));
        assert!(history.reserved.lock().is_empty(), "the route is given up");
    }
    let claim = installer.imports.claims.read(&installer.imports.claim_key(second).unwrap()).await.unwrap().unwrap().value;
    assert!(matches!(claim.standing, ClaimStanding::GivenBack { reservation: Some(_) }));
    assert_eq!(history.births.load(Ordering::SeqCst), 0);
    installer.install(&import_intent(fence(&certificate, 12), REPLACEMENT), &cut).await.unwrap();
}

/// Two operators import one source under two ids. The loser gives its id back, and the import that stands keeps its own, also
/// when it is asked for under another fence.
#[tokio::test]
async fn the_loser_of_two_imports_gives_its_id_back() {
    let certificate = certificate();
    let view = view(&certificate);
    let cut = verify_cell_cut(&certificate, "source", &view).unwrap();
    let history = Arc::new(History::default());
    let installer = installer(history.clone());
    let loser = import_intent(fence(&certificate, 12), Uuid::from_u128(21));
    let Told::<_, Tag, [u8; 32], _, _>::Taken(claim) = installer.imports.take(&loser).await.unwrap() else { panic!("a new claim") };
    history.reserve(&loser, Timestamp(40)).await.unwrap();
    assert!(matches!(installer.imports.vouch::<[u8; 32]>(&loser, claim).await.unwrap(), Told::Vouched));
    assert!(matches!(installer.imports.give_back(history.as_ref(), &loser, Why::Used).await.unwrap(), Given::Vouched), "its attempt may still bind it");

    let winner = import_intent(fence(&certificate, 12), REPLACEMENT);
    installer.install(&winner, &cut).await.unwrap();
    assert!(installer.install(&loser, &cut).await.unwrap_err().is(&Kind::Conflict(ConflictKind::Fenced)));
    assert_eq!(*history.reserved.lock(), BTreeSet::from([REPLACEMENT]));
    assert!(installer.install(&import_intent(fence(&certificate, 13), REPLACEMENT), &cut).await.is_err());
    assert_eq!(*history.reserved.lock(), BTreeSet::from([REPLACEMENT]), "the import that stands is not touched");
}
