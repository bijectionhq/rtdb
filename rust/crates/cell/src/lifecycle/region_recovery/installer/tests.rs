use std::{num::NonZeroU64, sync::atomic::{AtomicUsize, Ordering}};

use parking_lot::Mutex;
use rtdb_keys::family_head::recovery::{
    Bucket, ClosureLink, Generation, IssuerMark, RecoveryImageBuilder, RegionalKey, Window,
    cell::{CellCertificate, CellManifest, CellRecoveryView, DatabaseCut, LiveBucket, RegionLoss, verify_cell_cut},
    image::{CertifiedImageBuilder, FounderBound, ImageAccess, ImageBase, ImageBirth, ImageClass, ImageRecord, ImageSuffix},
};
use rtdb_keys::family_head::recovery::{LineageKey, Object};

/// The source family's lineage key, as the recovery authority opens it for the certified bucket's founder.
fn lineage() -> LineageKey {
    LineageKey::new(Uuid::from_u128(2), rtdb_keys::keyrings::Key32::new([6; 32]))
}
use rtdb_value::{coord::{Cut, TimedCut}, timestamp::Timestamp};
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
        databases: vec![DatabaseCut {
            bucket: bucket(),
            writer_epoch: NonZeroU64::MIN,
            covered_position: 6,
            covered_version: 11,
            covered_time: Timestamp(14),
            certificate_locator: "recovery/east/7/1/certificate".into(),
            certificate_digest: [7; 32],
        }],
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
            restorable_floor: 0,
        }],
        fence: None,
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
        reader_expires_at: Timestamp(30),
    }
}

fn import_intent(fence: WriterFence, replacement: Uuid) -> ImportIntent {
    ImportIntent { fence, source: SOURCE, replacement, covered_position: 6, covered_version: 11, database_certificate_digest: [7; 32] }
}

async fn image(last_time: i64) -> CertifiedImage {
    let base = ImageBase {
        database: SOURCE,
        position: 4,
        cut: TimedCut { basis: Cut::new(*SOURCE.as_bytes(), 9), system_time: Timestamp(12) },
        issuer_marks: Vec::new(),
        retired_effects: Vec::new(),
        catalog_root: [3; 32],
        root_publish: b"publish".to_vec(),
        units: Vec::new(),
        birth: ImageBirth {
            realm: rtdb_domain::names::CellName::try_from("source".to_owned()).unwrap(),
            class: ImageClass::Data,
            access: ImageAccess::Open,
        },
        founder: FounderBound::Undeclared,
    }.encode().unwrap();
    let record = |position: u64, version: u64, time: i64| ImageRecord {
        position, version, system_time: Timestamp(time), batch: vec![1, 2, 3].into(),
    };
    let suffix = ImageSuffix { database: SOURCE, records: vec![record(5, 10, 13), record(6, 11, last_time)] }.encode().unwrap();
    let entry = |locator: &str, first: u64, last: u64, plain: &[u8]| Object {
        locator: locator.into(), sha256: Sha256::digest(plain).into(), size: NonZeroU64::new(plain.len() as u64).unwrap(), first, last,
    };
    let base_entry = entry("recovery/east/7/1/base", 4, 4, base.as_slice());
    let suffix_entry = entry("recovery/east/7/1/suffix-5", 5, 6, suffix.as_slice());
    CertifiedImageBuilder.build(&bucket(), &base_entry, &[suffix_entry], vec![base, suffix]).await.unwrap()
}

#[derive(Default)]
struct History {
    births: AtomicUsize,
    admitted: Mutex<Vec<(Uuid, DeclaredLossBirth)>>,
}

#[async_trait]
impl ReplacementHistory for History {
    async fn bear(&self, birth: ReplacementBirth<'_>) -> Result<[u8; 32]> {
        assert_eq!(birth.point.cut.basis, Cut::new(*SOURCE.as_bytes(), 11));
        assert_eq!(birth.image.suffix().len(), 2);
        assert_eq!((birth.binding.source, birth.binding.certificate_digest, birth.binding.position), (SOURCE, [7; 32], 6));
        assert_eq!(birth.binding, birth.image.binding([7; 32]));
        assert_eq!(birth.lineage.founder(), birth.binding.lineage);
        self.births.fetch_add(1, Ordering::SeqCst);
        Ok(Sha256::digest(birth.replacement.as_bytes()).into())
    }

    async fn admit(&self, replacement: Uuid, proof: &DeclaredLossBirth) -> Result<()> {
        self.admitted.lock().push((replacement, proof.clone()));
        Ok(())
    }
}

fn installer(history: Arc<History>) -> RegionalReplacementInstaller {
    let imports = RegionImports::new(RegisterStore::in_memory(), "partner".into());
    RegionalReplacementInstaller::new(imports, history, rtdb_identity::NodeKey::generate().unwrap().signer())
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
    let first = installer.install(&intent, &cut, image(14).await, lineage()).await.unwrap();
    assert_eq!(first.proof.binding.fence.generation.get(), 5, "bound to the lost writer generation plus one");
    first.proof.verify_installation("partner", REPLACEMENT, first.committed_birth_digest, installer.signing_key()).unwrap();

    let replayed = installer.install(&intent, &cut, image(14).await, lineage()).await.unwrap();
    let observed = installer.installed(&intent).await.unwrap().unwrap();
    assert_eq!(history.births.load(Ordering::SeqCst), 1);
    for receipt in [&replayed, &observed] {
        assert_eq!(receipt.committed_birth_digest, first.committed_birth_digest);
        assert_eq!(receipt.proof, first.proof);
    }
    assert!(history.admitted.lock().iter().all(|(replacement, proof)| *replacement == REPLACEMENT && *proof == first.proof));
}

#[tokio::test]
async fn a_second_birth_against_a_different_fence_or_mapping_is_refused() {
    let certificate = certificate();
    let view = view(&certificate);
    let cut = verify_cell_cut(&certificate, "source", &view).unwrap();
    let history = Arc::new(History::default());
    let installer = installer(history.clone());
    installer.install(&import_intent(fence(&certificate, 12), REPLACEMENT), &cut, image(14).await, lineage()).await.unwrap();

    let fenced = Kind::Conflict(ConflictKind::Fenced);
    let other_fence = import_intent(fence(&certificate, 13), REPLACEMENT);
    assert!(installer.installed(&other_fence).await.err().unwrap().is(&fenced));
    assert!(installer.install(&other_fence, &cut, image(14).await, lineage()).await.err().unwrap().is(&fenced));

    let mut later_generation = fence(&certificate, 12);
    later_generation.generation = NonZeroU64::new(6).unwrap();
    assert!(installer.install(&import_intent(later_generation, REPLACEMENT), &cut, image(14).await, lineage()).await.err().unwrap().is(&fenced));

    let other_replacement = import_intent(fence(&certificate, 12), Uuid::from_u128(21));
    assert!(installer.install(&other_replacement, &cut, image(14).await, lineage()).await.err().unwrap().is(&fenced));
    assert_eq!(history.births.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn an_image_or_intent_that_disagrees_with_the_certificate_is_refused_before_any_claim() {
    let certificate = certificate();
    let view = view(&certificate);
    let cut = verify_cell_cut(&certificate, "source", &view).unwrap();
    let history = Arc::new(History::default());
    let installer = installer(history.clone());
    let intent = import_intent(fence(&certificate, 12), REPLACEMENT);

    assert!(installer.install(&intent, &cut, image(13).await, lineage()).await.is_err(), "the image ends at another cut time");
    let shifted = ImportIntent { covered_position: 5, ..import_intent(fence(&certificate, 12), REPLACEMENT) };
    let reversioned = ImportIntent { covered_version: 6, ..import_intent(fence(&certificate, 12), REPLACEMENT) };
    assert!(installer.install(&reversioned, &cut, image(14).await, lineage()).await.is_err(), "the intent names another version");
    assert!(installer.install(&shifted, &cut, image(14).await, lineage()).await.is_err(), "the intent names another covered position");
    let resealed = ImportIntent { database_certificate_digest: [8; 32], ..import_intent(fence(&certificate, 12), REPLACEMENT) };
    assert!(installer.install(&resealed, &cut, image(14).await, lineage()).await.is_err(), "the intent names another certificate");

    assert!(installer.installed(&intent).await.unwrap().is_none());
    assert_eq!(history.births.load(Ordering::SeqCst), 0);
    installer.install(&intent, &cut, image(14).await, lineage()).await.unwrap();
}
