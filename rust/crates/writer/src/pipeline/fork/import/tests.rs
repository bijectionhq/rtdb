//! RG-833 regression cases for the replacement's imported birth image (unrun: implementation only).

use std::num::NonZeroU64;

use futures::StreamExt;
use rtdb_domain::names::CellName;
use rtdb_keys::family_head::recovery::{
    Bucket, Generation, Object, RecoveryImageBuilder, RegionalKey,
    image::{CertifiedImageBuilder, FounderBound, ImageAccess, ImageBase, ImageBirth, ImageClass},
};
use rtdb_tx::transact::{Cell as TxCell, Effects, GuardedWrite, Row, RowEffect, Window};
use rtdb_value::{coord::TimedCut, id::{EntityId, TableRef}, ordered::StructFields, timestamp::Timestamp, value::Value};
use sha2::{Digest as _, Sha256};
use uuid::Uuid;

use super::*;
use crate::image_export::ExportCut;
use crate::test_support::{Cell, DATABASE};

const REPLACEMENT: Uuid = Uuid::from_u128(0x323456789abcdef0123456789abcdef0);

fn docs() -> TableRef { TableRef::new("public", "docs") }

fn put(key: u8, id: i64, text: &str) -> GuardedWrite {
    GuardedWrite {
        adapter: None,
        request_digest: None,
        request_memory: None, client_admission_tag: None, write_admission: None, anchor: Default::default(),
        key: vec![key; 16],
        require: vec![],
        window: Window::default(),
        guards: vec![],
        then: Effects::from(RowEffect::Put {
            table: docs(),
            rows: vec![Row {
                id: EntityId::Integer(id),
                valid: None,
                cells: StructFields::from([("text".into(), TxCell::Value(Value::Utf8(text.into())))]),
            }],
            if_absent: false,
        }),
        otherwise: Effects::default(),
        requires: vec![],
    }
}

/// The source's committed cut at its keeper head, as a recovery barrier certifies it.
async fn committed_cut(cell: &Cell) -> ExportCut {
    let log = cell.logs.observer(DATABASE);
    let head = log.head().await.unwrap();
    cell.storage.committed_cut(log, head).await.unwrap()
}

/// The certified image of the source at `at`, as the replacement Cell's builder opens it from the shipped objects.
async fn certified(cell: &Cell, at: ExportCut) -> CertifiedImage {
    let log = cell.logs.observer(DATABASE);
    let head = log.head().await.unwrap();
    let exported = cell.storage.export_image(log, head, at).await.unwrap();
    let base = ImageBase {
        database: DATABASE,
        position: exported.base.position,
        cut: exported.base.cut,
        issuer_marks: Vec::new(),
        retired_effects: Vec::new(),
        catalog_root: exported.base.catalog_root,
        root_publish: exported.base.root_publish.clone(),
        units: exported.base.units.clone(),
        founder: FounderBound::Unregistered,
        birth: ImageBirth { realm: CellName::try_from("source".to_owned()).unwrap(), class: ImageClass::Data, access: ImageAccess::Open },
    }.encode().unwrap();
    let entry = |locator: String, first: u64, last: u64, plain: &[u8]| Object {
        locator, sha256: Sha256::digest(plain).into(), size: NonZeroU64::new(plain.len() as u64).unwrap(), first, last,
    };
    let base_entry = entry("recovery/base".into(), exported.base.position, exported.base.position, base.as_slice());
    let mut objects = vec![base];
    let mut entries = Vec::new();
    for extent in &exported.suffix {
        let bytes = extent.encode().unwrap();
        entries.push(entry(format!("recovery/suffix-{}", extent.first().unwrap()), extent.first().unwrap(), extent.last().unwrap(), bytes.as_slice()));
        objects.push(bytes);
    }
    let bucket = Bucket {
        domain: "test".into(),
        database: DATABASE,
        founder: DATABASE,
        class: "small".into(),
        epoch: NonZeroU64::MIN,
        start: Timestamp(0),
        expires_at: Timestamp(i64::MAX),
        regional_keys: [("east", 1), ("west", 2)].map(|(region, number)| RegionalKey {
            region: region.into(),
            generation: Generation { database: DATABASE, number },
        }),
        escrow: Generation { database: DATABASE, number: 3 },
    };
    CertifiedImageBuilder.build(&bucket, &base_entry, &entries, objects).await.unwrap()
}

/// A source with a flushed base and a committed suffix above it, certified at its committed head.
async fn source() -> (Cell, CertifiedImage, Vec<rtdb_tx::transact::Receipt>) {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let mut receipts = vec![writer.apply_transaction(&put(1, 1, "flushed")).await.unwrap()];
    writer.flush_writer().flush().await.unwrap().expect("live rows are due");
    receipts.push(writer.apply_transaction(&put(2, 2, "suffix")).await.unwrap());
    receipts.push(writer.apply_transaction(&put(3, 1, "rewritten")).await.unwrap());
    let image = certified(&cell, committed_cut(&cell).await).await;
    // The replacement joins the source's fork family, as the regional import's inheritance makes it do.
    rtdb_lineage::lineage_secrets::write_birth(cell.store.as_ref(), REPLACEMENT, DATABASE).await.unwrap();
    (cell, image, receipts)
}

/// Every row of `table` `database` reads at `cut` with its newest version a put, with every version's system time.
async fn rows_at(database: &WriterCore, table: TableRef, cut: TimedCut) -> Vec<(Vec<u8>, Vec<(Timestamp, rtdb_format::event::StoredOperation)>)> {
    use rtdb_catalog::{Limits, UnpublishedBudget};
    use rtdb_fold_persisted::persisted::ReadKey;
    let head = database.head();
    let range = ReadKey::Range { table: table.clone(), lo: Vec::new(), hi: Vec::new() };
    let mut admission = UnpublishedBudget::new(Limits { unpublished_bytes: 16 << 20, l0_files_per_table: 64 }).unwrap().admit(0, 0).unwrap();
    let events = rtdb_fold_persisted::persisted::prefetch(&head, &database.buffers, &std::collections::BTreeSet::from([range]), cut, &mut admission).await.unwrap();
    events.range(&table, &[], &[]).unwrap().iter().map(|(key, versions)| {
        (key.clone(), versions.iter().map(|version| (version.system_from, version.operation.clone())).collect())
    }).collect()
}

#[tokio::test]
async fn a_sealed_replacement_reads_equal_the_image_at_the_cut() {
    let (cell, image, _) = source().await;
    let binding = image.binding([9; 32]);
    let cold = cell.storage.import_image(REPLACEMENT, &image, &binding).await.unwrap();
    cell.logs.bear(REPLACEMENT, &cold).await.unwrap();

    let source = cell.reader(DATABASE).await;
    let replacement = cell.writer(REPLACEMENT, 1).await;
    let at_source = rows_at(&source, docs(), source.head().cut()).await;
    assert!(!at_source.is_empty());
    let at_replacement = rows_at(&replacement, docs(), replacement.head().cut()).await;
    assert_eq!(at_replacement, at_source, "every row and version the image holds at the cut");
    // No object the replacement reads is one of the source's: its files and pages are its own.
    let ColdRoot::Imported(imported) = cold.decode().unwrap() else { panic!("an imported birth root") };
    let names = cell.storage.object_names(REPLACEMENT).await.unwrap();
    let files = rtdb_fold_persisted::catalog::BoundedCatalog::reachable_files(
        imported.catalog_root(), Arc::clone(&cell.store), names, Arc::clone(cell.storage.page_cache()), cell.storage.head_codec(),
    );
    futures::pin_mut!(files);
    let source_units: std::collections::BTreeSet<_> = image.base().units.iter().map(|unit| unit.name.clone()).collect();
    while let Some(descriptor) = files.next().await {
        for name in descriptor.unwrap().object_names() {
            let key = rtdb_value::object::published_object_key(name).unwrap();
            assert!(!source_units.contains(&key), "{key} is a source object");
        }
    }
}

#[tokio::test]
async fn the_suffix_fold_preserves_versions_and_times() {
    let (cell, image, receipts) = source().await;
    let binding = image.binding([9; 32]);
    let cold = cell.storage.import_image(REPLACEMENT, &image, &binding).await.unwrap();
    let ColdRoot::Imported(imported) = cold.decode().unwrap() else { panic!("an imported birth root") };
    let last = receipts.last().unwrap();
    assert_eq!(imported.birth_version(), last.basis.version());
    assert_eq!(imported.root_publish.t_through, last.system_time);
    assert_eq!(imported.root_publish.through, RootLsn(0));

    cell.logs.bear(REPLACEMENT, &cold).await.unwrap();
    let mut replacement = cell.writer(REPLACEMENT, 1).await;
    let cut = replacement.head().cut();
    assert_eq!((cut.basis.database_id(), cut.basis.version(), cut.system_time),
        (*REPLACEMENT.as_bytes(), last.basis.version(), last.system_time));
    // Its own history continues the source's versions above the cut.
    let next = replacement.apply_transaction(&put(4, 4, "own")).await.unwrap();
    assert!(next.basis.version() > last.basis.version());
    assert!(next.system_time >= last.system_time);
    // Every version below the cut keeps the version and time the source committed it at.
    let source = cell.reader(DATABASE).await;
    for receipt in &receipts {
        let at = TimedCut { basis: rtdb_value::coord::Cut::new(*REPLACEMENT.as_bytes(), receipt.basis.version().0), system_time: receipt.system_time };
        let source_at = TimedCut { basis: receipt.basis, system_time: receipt.system_time };
        assert_eq!(rows_at(&replacement, docs(), at).await, rows_at(&source, docs(), source_at).await);
    }
}

#[tokio::test]
async fn an_exact_retry_of_a_birth_root_is_idempotent() {
    let (cell, image, _) = source().await;
    let binding = image.binding([9; 32]);
    let cold = cell.storage.import_image(REPLACEMENT, &image, &binding).await.unwrap();
    cell.logs.bear(REPLACEMENT, &cold).await.unwrap();
    rtdb_fold_persisted::durable_roots::put_birth_root(cell.store.as_ref(), REPLACEMENT, &cold, None).await.unwrap();
    // A second projection of the same image writes new objects, so its root is another birth and is refused.
    let again = cell.storage.import_image(REPLACEMENT, &image, &binding).await.unwrap();
    assert!(rtdb_fold_persisted::durable_roots::put_birth_root(cell.store.as_ref(), REPLACEMENT, &again, None).await.is_err());
    assert_eq!(rtdb_fold_persisted::durable_roots::birth_object(cell.store.as_ref(), REPLACEMENT).await.unwrap(), Some(cold));
}

#[tokio::test]
async fn a_base_digest_mismatch_is_refused() {
    let (cell, image, _) = source().await;
    let binding = ImageBinding { base_digest: [0xee; 32], ..image.binding([9; 32]) };
    let refused = cell.storage.import_image(REPLACEMENT, &image, &binding).await.unwrap_err();
    assert_eq!(refused.code, Kind::Incorrect(IncorrectKind::Invalid).code());
    let shifted = ImageBinding { cut: TimedCut { system_time: Timestamp(binding.cut.system_time.0 + 1), ..binding.cut }, ..image.binding([9; 32]) };
    assert!(cell.storage.import_image(REPLACEMENT, &image, &shifted).await.is_err());
    assert!(rtdb_fold_persisted::durable_roots::birth_object(cell.store.as_ref(), REPLACEMENT).await.unwrap().is_none());
}

#[tokio::test]
async fn erasure_of_the_replacement_reaches_every_imported_object() {
    let (cell, image, _) = source().await;
    let binding = image.binding([9; 32]);
    let cold = cell.storage.import_image(REPLACEMENT, &image, &binding).await.unwrap();
    cell.logs.bear(REPLACEMENT, &cold).await.unwrap();
    let ColdRoot::Imported(imported) = cold.decode().unwrap() else { panic!("an imported birth root") };
    // The newest durable root a member's erasure and collection walk is the imported catalog, named for the replacement.
    let newest = rtdb_fold_persisted::durable_roots::newest_cold(cell.store.as_ref(), REPLACEMENT).await.unwrap();
    assert_eq!(newest, Some(ColdRoot::Imported(imported.clone())));
    let names = cell.storage.object_names(REPLACEMENT).await.unwrap();
    let files = rtdb_fold_persisted::catalog::BoundedCatalog::reachable_files(
        imported.catalog_root(), Arc::clone(&cell.store), names.clone(), Arc::clone(cell.storage.page_cache()), cell.storage.head_codec(),
    );
    futures::pin_mut!(files);
    let mut reached = 0;
    while let Some(descriptor) = files.next().await {
        for name in descriptor.unwrap().object_names() {
            let key = rtdb_blob::key::ObjectKey::new(rtdb_value::object::published_object_key(name).unwrap()).unwrap();
            assert!(cell.stored(&key).await, "the imported catalog reaches {key}");
            reached += 1;
        }
    }
    assert!(reached > 0, "the replacement's rows are in files the imported catalog names");
}

#[tokio::test]
async fn collection_never_collects_imported_objects_while_they_are_reachable() {
    let (cell, image, _) = source().await;
    let binding = image.binding([9; 32]);
    let cold = cell.storage.import_image(REPLACEMENT, &image, &binding).await.unwrap();
    cell.logs.bear(REPLACEMENT, &cold).await.unwrap();
    let reader = cell.reader(REPLACEMENT).await;
    let before = rows_at(&reader, docs(), reader.head().cut()).await;
    // Collection walks the replacement's imported catalog as its current root, so none of its objects goes.
    for _ in 0..2 {
        rtdb_erasure::Reclamation::over(&cell.passes, cell.keeper_time(REPLACEMENT))
            .collect_db(&cell.logs.observer(REPLACEMENT)).await.unwrap();
    }
    let replacement = cell.reader(REPLACEMENT).await;
    assert_eq!(rows_at(&replacement, docs(), replacement.head().cut()).await, before);
}
