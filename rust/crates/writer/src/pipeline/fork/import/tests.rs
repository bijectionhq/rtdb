//! RG-833 regression cases for the replacement's imported birth image (unrun: implementation only).

use std::num::NonZeroU64;

use futures::StreamExt;
use rtdb_history::commit_proof::CommitRequirement;
use rtdb_domain::names::CellName;
use rtdb_keys::family_head::{
    FamilyAddress, FamilyHeader, HeadIdentity,
    erase_seal::{AppendGroup, SealMaterial, SealPreparation, SealRefusal, SourceIssuance, StandingErase, TargetClosure, TargetEvidence},
    recovery::{
        Bucket, CertificateBody, ClosureReplay, CommittedRecoveryState, EligibleBucket, Exposure, Generation, IssuerMark,
        Object, RecoveryAuthority, RecoveryExposure, RecoveryImage as _, RecoveryImageBuilder, RegionalKey, Tenure,
        family_state::{FamilyEraseEffect, RegionalFamilyMaterial},
        image::{CertifiedImageBuilder, FounderBound, ImageAccess, ImageBase, ImageBirth, ImageClass},
    },
};
use rtdb_tx::transact::{Cell as TxCell, Effects, GuardedWrite, Row, RowEffect, Window};
use rtdb_value::{coord::TimedCut, id::{EntityId, TableRef}, ordered::StructFields, timestamp::Timestamp, value::Value};
use sha2::{Digest as _, Sha256};
use uuid::Uuid;

use super::*;
use crate::image_export::ExportCut;
use crate::test_support::{Cell, DATABASE};

const REPLACEMENT: Uuid = Uuid::from_u128(0x323456789abcdef0123456789abcdef0);

fn replacement_realm() -> CellName { CellName::try_from("replacement".to_owned()).unwrap() }

fn docs() -> TableRef { TableRef::new("public", "docs") }

fn put(key: u8, id: i64, text: &str) -> GuardedWrite {
    GuardedWrite {
        adapter: None,
        request_digest: None,
        request_memory: None, client_admission_tag: None, write_admission: None, anchor: Default::default(),
        key: rtdb_value::retry_identity::RetryIdentity::perpetual([key.max(1); 16]).unwrap(),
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
    let (body, objects) = image_objects(cell, at, HeadIdentity { revision: 1, digest: [0; 32] }).await;
    CertifiedImageBuilder.build(&body.bucket, &body.base, &body.suffix, objects).await.unwrap()
}

async fn image_objects(
    cell: &Cell, at: ExportCut, certified: HeadIdentity,
) -> (CertificateBody, Vec<zeroize::Zeroizing<Vec<u8>>>) {
    let log = cell.logs.observer(DATABASE);
    let head = log.head().await.unwrap();
    let exported = cell.storage.export_image(log, head, at).await.unwrap();
    let base = ImageBase {
        database: DATABASE,
        position: exported.base.position,
        cut: exported.base.cut,
        retired_effects: Vec::new(),
        catalog_root: exported.base.catalog_root,
        root_publish: exported.base.root_publish.clone(),
        units: exported.base.units.clone(),
        deadlines: exported.deadlines.clone(),
        open_erases: exported.open_erases.clone(),
        founder: FounderBound::Unregistered,
        replaced: Default::default(),
        destroyed: Vec::new(),
        birth: ImageBirth { custody: rtdb_history::disposal::Custody::Managed, realm: CellName::try_from("source".to_owned()).unwrap(), class: ImageClass::Data, access: ImageAccess::Open,
            statement: rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap(),
            audience_seed: rtdb_history::lineage::AudienceSeed::new([0x5c; 32]) },
    }.encode(&rtdb_keys::family_head::recovery::image::ImageSalt::FIXTURE).unwrap();
    let entry = |locator: String, first: u64, last: u64, plain: &[u8]| Object {
        locator, sha256: Sha256::digest(plain).into(), size: NonZeroU64::new(plain.len() as u64).unwrap(), first, last,
    };
    let base_entry = entry("recovery/base".into(), exported.base.position, exported.base.position, base.as_slice());
    let mut objects = vec![base];
    let mut entries = Vec::new();
    for extent in &exported.suffix {
        let bytes = extent.encode(&rtdb_keys::family_head::recovery::image::ImageSalt::FIXTURE).unwrap();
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
    let through_version = exported.suffix.last().and_then(|extent| extent.records.last())
        .map_or(exported.base.cut.basis.version().0, |record| record.version);
    (CertificateBody {
        open_erase: None,
        held_rows: rtdb_keys::family_head::recovery::HeldRows::NotKnown,
        bucket, writer_epoch: NonZeroU64::new(at.writer_epoch.0).unwrap(),
        through: at.position.0, through_version, through_time: at.recorded_time,
        bucket_time: at.recorded_time,
        base: base_entry, suffix: entries, certified,
    }, objects)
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
    (cell, image, receipts)
}

/// A separate recovery domain, with the fixture family's key adopted before its replacement is born.
async fn partner() -> Cell {
    use rtdb_keys::keyrings::{Key32, LineageKey};

    let cell = Cell::new();
    let lineage = LineageKey::new(DATABASE, Key32::new([6; 32]));
    cell.storage.units().keys().lineages().adopt_recovered(&lineage).await.unwrap();
    let lost = rtdb_lineage::lineage_secrets::ReplacedRegion::new("east-cell", Uuid::from_u128(0xe1), "east", Timestamp(13), Timestamp(13)).unwrap();
    let region = rtdb_lineage::lineage_secrets::ReplacedRegions::default().followed_by(lost).unwrap();
    rtdb_lineage::lineage_secrets::inherit_birth(cell.store.as_ref(), REPLACEMENT, DATABASE, &region).await.unwrap();
    cell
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

/// How many rows of `table` have a put as their newest version, in what `database` reads at its head.
async fn shown(database: &WriterCore, table: &TableRef) -> usize {
    use rtdb_format::event::StoredOperation;
    rows_at(database, table.clone(), database.head().cut()).await.iter()
        .filter(|(_, versions)| matches!(versions.first(), Some((_, StoredOperation::Put(_))))).count()
}

/// How many puts of `table` stand in what `database` stores at its head, read under no mask at all.
async fn stored_puts(database: &WriterCore, table: &TableRef) -> usize {
    let head = database.head().without_masks();
    let (cut, memory) = (head.cut(), rtdb_budget::memory::MemoryBudget::new(64 << 20));
    let rows = rtdb_fold_persisted::persisted::whole_rows_at_cut(
        &head, &database.buffers, &memory, table, cut.basis.position(), cut.system_time).await.unwrap().rows;
    rows.batches().flat_map(|batch| batch.headers()).filter(|row| row.op == rtdb_value::time::EventOp::Put).count()
}

/// The keys of every file that the catalog of `imported` reaches.
async fn imported_files(cell: &Cell, imported: &rtdb_fold_persisted::durable_roots::ImportedRoot) -> Vec<rtdb_blob::key::ObjectKey> {
    let names = cell.storage.object_names(REPLACEMENT).await.unwrap();
    let files = rtdb_fold_persisted::catalog::BoundedCatalog::reachable_files(
        imported.catalog_root(), Arc::clone(&cell.store), names, Arc::clone(cell.storage.page_cache()), cell.storage.head_codec(),
    );
    futures::pin_mut!(files);
    let mut keys = Vec::new();
    while let Some(descriptor) = files.next().await {
        for name in descriptor.unwrap().object_names() {
            keys.push(rtdb_blob::key::ObjectKey::new(rtdb_value::object::published_object_key(name).unwrap()).unwrap());
        }
    }
    keys
}

#[tokio::test]
async fn a_sealed_replacement_reads_equal_the_image_at_the_cut() {
    let (source_cell, image, _) = source().await;
    let cell = partner().await;
    let binding = image.binding([9; 32]);
    let cold = cell.storage.import_image(REPLACEMENT, &image, &binding, &replacement_realm()).await.unwrap();
    cell.logs.bear(REPLACEMENT, &cold).await.unwrap();

    let source = source_cell.reader(DATABASE).await;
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

/// The replacement's first root covers frames of a log that still starts at its birth. The next opening checks that root
/// against the image the birth names, whose admitted schemas no frame of this log repeats.
#[tokio::test]
async fn a_replacement_reopens_from_its_first_root_over_its_whole_log() {
    let (_source_cell, image, _) = source().await;
    let cell = partner().await;
    let cold = cell.storage.import_image(REPLACEMENT, &image, &image.binding([9; 32]), &replacement_realm()).await.unwrap();
    cell.logs.bear(REPLACEMENT, &cold).await.unwrap();
    let mut replacement = cell.writer(REPLACEMENT, 1).await;
    assert!(!replacement.head().meta.admitted_schemas().is_empty());
    replacement.apply_transaction(&put(4, 4, "own")).await.unwrap();
    replacement.flush_writer().flush().await.unwrap().expect("live rows are due");
    let served = rows_at(&replacement, docs(), replacement.head().cut()).await;
    drop(replacement);
    let reopened = cell.writer(REPLACEMENT, 1).await;
    assert_eq!(rows_at(&reopened, docs(), reopened.head().cut()).await, served);
}

/// The image carries the row addresses its source signed, each under the source's id. The replacement opens over them, signs
/// its own commits under its own id, and opens again from its own root.
#[tokio::test]
async fn a_replacement_opens_with_the_addresses_its_source_signed() {
    use rtdb_value::coord::Version;
    use crate::test_support::typed_docs::{self, apply, define};

    let held = |head: &rtdb_fold_persisted::head::HeadState| {
        head.meta.index().row_addresses(Version(1)..=Version(u64::MAX))
            .map(|commit| (Uuid::from_bytes(commit.database()), commit.version())).collect::<Vec<_>>()
    };
    let source_cell = Cell::new();
    source_cell.create(DATABASE).await;
    let mut writer = source_cell.writer(DATABASE, 1).await;
    let epoch = writer.authority().unwrap();
    writer.writes().admit_schemas(epoch).await.unwrap();
    // Only a typed row is addressed by its place and its id, so only typed writes are signed here.
    apply(&mut writer, DATABASE, 100, define()).await;
    let mut expected = vec![(DATABASE, apply(&mut writer, DATABASE, 1, typed_docs::put(b"left", 1, "flushed", None)).await.basis.version())];
    writer.flush_writer().flush().await.unwrap().expect("live rows are due");
    expected.push((DATABASE, apply(&mut writer, DATABASE, 2, typed_docs::put(b"left", 2, "suffix", None)).await.basis.version()));
    assert_eq!(held(&writer.head()), expected, "the source signs each commit");
    let from = writer.head().meta.index().addresses_signed_from().unwrap();
    let image = certified(&source_cell, committed_cut(&source_cell).await).await;

    let cell = partner().await;
    let cold = cell.storage.import_image(REPLACEMENT, &image, &image.binding([9; 32]), &replacement_realm()).await.unwrap();
    cell.logs.bear(REPLACEMENT, &cold).await.unwrap();
    let mut replacement = cell.writer(REPLACEMENT, 1).await;
    assert_eq!(held(&replacement.head()), expected);
    expected.push((REPLACEMENT, apply(&mut replacement, REPLACEMENT, 3, typed_docs::put(b"left", 3, "own", None)).await.basis.version()));
    replacement.flush_writer().flush().await.unwrap().expect("live rows are due");
    drop(replacement);
    let reopened = cell.writer(REPLACEMENT, 1).await;
    assert_eq!(held(&reopened.head()), expected);
    assert_eq!(reopened.head().meta.index().addresses_signed_from(), Some(from));
}

/// The replacement is born at its source's time floor, without the versions the source could prune, and its log records no
/// position floor. The batch times it inherits show a feed from position 0 that the floor passed a version
/// (`rtdb_database::feeds`, `floor_drops_a_version`).
#[tokio::test]
async fn a_replacement_keeps_its_sources_time_floor_and_the_batch_times_below_it() {
    use rtdb_fold_persisted::persisted::{first_surviving_version_at_or_after, surviving_data_time};

    let source_cell = Cell::new();
    source_cell.create(DATABASE).await;
    let mut writer = source_cell.writer(DATABASE, 1).await;
    writer.set_history_window(std::time::Duration::from_micros(1)).await.unwrap();
    source_cell.at(1_000_000);
    let first = writer.apply_transaction(&put(1, 1, "pruned")).await.unwrap();
    source_cell.at(2_000_000);
    let last = writer.apply_transaction(&put(2, 1, "kept")).await.unwrap();
    writer.flush_writer().flush().await.unwrap().expect("live rows are due");
    let floor = writer.history_floor().unwrap();
    assert!(first.system_time < floor && floor <= last.system_time);
    let image = certified(&source_cell, committed_cut(&source_cell).await).await;

    let cell = partner().await;
    let cold = cell.storage.import_image(REPLACEMENT, &image, &image.binding([9; 32]), &replacement_realm()).await.unwrap();
    cell.logs.bear(REPLACEMENT, &cold).await.unwrap();
    let replacement = cell.writer(REPLACEMENT, 1).await;
    assert_eq!(replacement.history_floor().unwrap(), floor);
    let recorded = rtdb_log::restorable_floor::RestorableFloor::from_head(&cell.logs.observer(REPLACEMENT).head().await.unwrap()).unwrap();
    assert_eq!(recorded.position, 0, "the birth records no position floor");
    let head = replacement.head();
    let reached = first_surviving_version_at_or_after(&head, &replacement.buffers, floor).await.unwrap().unwrap();
    assert_eq!(reached, last.basis.version());
    let below = rtdb_value::coord::Version(reached.0 - 1);
    assert_eq!(surviving_data_time(&head, &replacement.buffers, below).await.unwrap(), Some(first.system_time));
}

/// The replacement's log holds no frame of the cut it was born at. Its birth record opens that cut, and says of an earlier one only that it was inherited.
#[tokio::test]
async fn a_replacement_opens_the_cut_it_was_born_at_by_its_birth_record() {
    use crate::cut_evidence::{CutOpening, PositionHolder};

    let (source_cell, image, _) = source().await;
    let born = source_cell.reader(DATABASE).await.head().cut().basis.position();
    let cell = partner().await;
    let cold = cell.storage.import_image(REPLACEMENT, &image, &image.binding([9; 32]), &replacement_realm()).await.unwrap();
    cell.logs.bear(REPLACEMENT, &cold).await.unwrap();
    let mut replacement = cell.writer(REPLACEMENT, 1).await;
    replacement.apply_transaction(&put(4, 4, "own")).await.unwrap();

    let Some(CutOpening::Birth(birth)) = replacement.write_view().read_cut_opening(born).await.unwrap() else { panic!("the birth record") };
    let forked = birth.forked(&rtdb_history::frame_facts::AlignedFacts).unwrap().unwrap();
    let point = forked.point().unwrap();
    assert_eq!((point.cut.basis.database_id(), point.cut.basis.position()), (DATABASE.into_bytes(), born));
    assert!(forked.imported_root().is_some());

    let Some(CutOpening::Inherited { through, .. }) = replacement.write_view().read_cut_opening(born - 1).await.unwrap() else { panic!("inherited") };
    assert_eq!(through.0, born);
    let last = replacement.head().cut().basis.position();
    let later = replacement.write_view().read_cut_opening(last).await.unwrap();
    assert!(matches!(later, Some(CutOpening::Frame(_))), "its own commits have frames of their own");

    let source = PositionHolder::Ancestor(Some(rtdb_value::coord::DatabaseId::from_uuid(DATABASE)));
    assert_eq!(replacement.write_view().position_holder(born - 1).await.unwrap(), source, "the database of the lost region");
    assert_eq!(replacement.write_view().position_holder(born).await.unwrap(), source);
    assert_eq!(replacement.write_view().position_holder(last).await.unwrap(), PositionHolder::Own);
}

/// The replacement's log positions start near zero and its versions continue the source's. The signed tip of an answer
/// states the versions, also from a writer that has written nothing itself.
#[tokio::test]
async fn the_signed_tip_of_a_replacement_reaches_its_versions() {
    use rtdb_history::frame_facts::{AlignedFacts, FrameFacts};

    let (_, image, _) = source().await;
    let cell = partner().await;
    let cold = cell.storage.import_image(REPLACEMENT, &image, &image.binding([9; 32]), &replacement_realm()).await.unwrap();
    cell.logs.bear(REPLACEMENT, &cold).await.unwrap();
    let mut replacement = cell.writer(REPLACEMENT, 1).await;
    replacement.apply_transaction(&put(4, 4, "own")).await.unwrap();
    for epoch in [1, 2] {
        if epoch == 2 {
            drop(replacement);
            replacement = cell.writer(REPLACEMENT, 2).await;
        }
        let state = replacement.state();
        let (head, version) = (state.head, state.stream.version(state.head).unwrap());
        assert!(version.0 > head.0);
        let tip = replacement.write_view().committed_tip().await.unwrap().unwrap();
        assert_eq!(tip.through, version);
        let seal = tip.seal.seal.unwrap();
        assert!(seal.holds(head) && seal.commit >= head);
        let opened = tip.frame.as_ref().expect("an import opens its version line").verify(&tip.seal, head).unwrap();
        assert_eq!(AlignedFacts.home_version(&opened).unwrap(), version);
    }
}

/// The source flushed one table and only wrote the other. The replacement holds the row, the receipt and the batch time
/// of the one no flush ever wrote.
#[tokio::test]
async fn a_replacement_holds_a_table_its_source_never_flushed() {
    let source_cell = Cell::new();
    source_cell.create(DATABASE).await;
    let mut writer = source_cell.writer(DATABASE, 1).await;
    let mut other = put(1, 1, "flushed");
    let RowEffect::Put { table, .. } = &mut other.then.rows[0] else { unreachable!() };
    *table = TableRef::new("public", "notes");
    writer.apply_transaction(&other).await.unwrap();
    writer.flush_writer().flush().await.unwrap().expect("live rows are due");
    let once = writer.apply_transaction(&put(2, 2, "once")).await.unwrap();
    assert!(writer.head().catalog().flushed(&docs()).is_none(), "no flush wrote the table");
    let image = certified(&source_cell, committed_cut(&source_cell).await).await;

    let cell = partner().await;
    let cold = cell.storage.import_image(REPLACEMENT, &image, &image.binding([9; 32]), &replacement_realm()).await.unwrap();
    cell.logs.bear(REPLACEMENT, &cold).await.unwrap();
    let mut replacement = cell.writer(REPLACEMENT, 1).await;
    assert_eq!(rows_at(&replacement, docs(), replacement.head().cut()).await.len(), 1);
    let time = rtdb_fold_persisted::persisted::surviving_data_time(&replacement.head(), &replacement.buffers, once.basis.version()).await.unwrap();
    assert_eq!(time, Some(once.system_time));
    let replay = replacement.apply_transaction(&put(2, 2, "once")).await.unwrap();
    assert!(replay.replayed);
    assert_eq!(replay.basis.position(), once.basis.position());
}

/// F5-6 and the projection's caps (Phase 5 lane 08, unrun): a replacement of a source restored in place serves none of the rows
/// the restore undid and refuses their keys at their recorded positions, whether the marker is in the image's base or its
/// suffix. Control: a key below the cap replays.
#[tokio::test]
async fn a_replacement_of_a_restored_source_keeps_undone_rows_gone_and_undone_keys_used() {
    for flushed in [false, true] {
        let source_cell = Cell::new();
        source_cell.create(DATABASE).await;
        let mut writer = source_cell.writer(DATABASE, 1).await;
        let kept = writer.apply_transaction(&put(1, 1, "kept")).await.unwrap();
        let undone = writer.apply_transaction(&put(2, 2, "undone")).await.unwrap();
        source_cell.reach(undone.system_time.0 + 1_000);
        writer.forks().restore_to(kept.system_time).await.unwrap();
        writer.apply_transaction(&put(3, 3, "after")).await.unwrap();
        if flushed { writer.flush_writer().flush().await.unwrap().expect("live rows are due"); }
        let image = certified(&source_cell, committed_cut(&source_cell).await).await;

        let cell = partner().await;
        let cold = cell.storage.import_image(REPLACEMENT, &image, &image.binding([9; 32]), &replacement_realm()).await.unwrap();
        cell.logs.bear(REPLACEMENT, &cold).await.unwrap();
        let source = source_cell.reader(DATABASE).await;
        let mut replacement = cell.writer(REPLACEMENT, 1).await;
        let rows = rows_at(&replacement, docs(), replacement.head().cut()).await;
        assert_eq!(rows.len(), 2, "the undone row is in neither");
        assert_eq!(rows, rows_at(&source, docs(), source.head().cut()).await);
        assert!(replacement.head().meta.fork_caps().is_empty(), "its own files carry no cap");

        let refused = replacement.apply_transaction(&put(2, 2, "undone")).await.unwrap_err();
        assert_eq!(refused.code, Kind::Conflict(rtdb_value::error::ConflictKind::RetryUnverifiable {
            position: undone.basis.position(),
        }).code());
        let replay = replacement.apply_transaction(&put(1, 1, "kept")).await.unwrap();
        assert!(replay.replayed);
        assert_eq!(replay.basis.position(), kept.basis.position());
    }
}

#[tokio::test]
async fn imported_boundary_orders_six_files_and_keeps_the_covered_cut() {
    use crate::due::{DueReporter, DueSet, ReportPosition, RowDeadlineDue};
    use crate::pipeline::writer::{Planned, TransactionOrder};
    use rtdb_fold_persisted::sections::{CatalogPublish, FlushCut, RootPublish};
    use rtdb_typed::model::{ColumnDef, ColumnType, PlaceBy, TableDef, TableName};
    use rtdb_typed::submit::{self as adapter, Mutation, Submit};
    use rtdb_value::coord::{DatabaseId, LogId};

    #[derive(Default)]
    struct Timers(std::sync::Mutex<Vec<RowDeadlineDue>>);

    impl DueReporter for Timers {
        fn report<'a>(&'a self, _: Uuid, _: ReportPosition, _: &'a DueSet) -> futures::future::BoxFuture<'a, Result<()>> {
            Box::pin(async { Ok(()) })
        }

        fn arm_row_deadline<'a>(&'a self, _: Uuid, due: &'a RowDeadlineDue) -> futures::future::BoxFuture<'a, Result<()>> {
            self.0.lock().unwrap().push(due.clone());
            Box::pin(async { Ok(()) })
        }
        fn record_fired_row_deadline<'a>(&'a self, _: Uuid, _: &'a crate::due::RowDeadlineDue) -> futures::future::BoxFuture<'a, Result<()>> { Box::pin(async { Ok(()) }) }
        fn reconcile_row_deadlines<'a>(&'a self, _: Uuid, _: crate::due::HeadRead<'a, crate::due::HeldDeadlines>) -> futures::future::BoxFuture<'a, Result<()>> { Box::pin(async { Ok(()) }) }
        fn row_deadlines_ended<'a>(&'a self, _: Uuid, _: &'a [crate::due::RowDeadlineDue], _: crate::due::HeadRead<'a, std::collections::BTreeSet<Uuid>>) -> futures::future::BoxFuture<'a, Result<()>> { Box::pin(async { Ok(()) }) }
        fn clear_ended_row_deadlines<'a>(
            &'a self, _: &'a str, _: Uuid, _: Option<&'a rtdb_log::DatabaseLog>,
            _: rtdb_log::deadline::CopyBasis<&'a rtdb_row_deadlines::ErasedPlaces>, _: &'a std::sync::Arc<rtdb_budget::memory::MemoryBudget>,
        ) -> futures::future::BoxFuture<'a, Result<rtdb_log::deadline::ReviewedCopies>> {
            Box::pin(async { Ok(rtdb_log::deadline::ReviewedCopies { left: rtdb_log::deadline::EndedCopies::Cleared, damaged: Default::default() }) })
        }
    }

    let typed = |database: Uuid, key: u8, ops| GuardedWrite::adapter([4; 32], Submit {
        database_id: LogId::of(DatabaseId::from(database)).bytes(),
        retry_key: rtdb_value::retry_identity::RetryIdentity::perpetual([key; 16]).unwrap(),
        fence_lineage: None, blinding: None, guards: vec![], ops, alternative: None, within: None,
    });
    let table = TableName::new("sys", "kernel_funded").unwrap();
    let source = Cell::new();
    source.create(DATABASE).await;
    let mut issuer = source.writer(DATABASE, 1).await;
    let definition = typed(DATABASE, 1, vec![Mutation::Define(TableDef {
        table: table.clone(),
        columns: vec![ColumnDef { name: "value".into(), ty: ColumnType::Binary, nullable: false, backfill: None }],
        indexes: vec![], valid_mode: false.into(), expires: false, place_by: Some(PlaceBy::place()), domain: None,
    })]);
    issuer.apply_transaction(&definition).await.unwrap();
    issuer.flush_writer().flush().await.unwrap().unwrap();
    let base = issuer.apply_transaction(&put(2, 1, "source")).await.unwrap();
    let image = certified(&source, committed_cut(&source).await).await;
    let cell = partner().await;
    let cold = cell.storage.import_image(REPLACEMENT, &image, &image.binding([9; 32]), &replacement_realm()).await.unwrap();
    cell.logs.bear(REPLACEMENT, &cold).await.unwrap();
    let mut first = cell.writer(REPLACEMENT, 1).await;
    assert_eq!(first.state().head, Lsn(1));
    let offset = base.basis.position();
    assert_eq!(first.state().version_at(Lsn(1)).unwrap(), Version(offset + 1));
    let timers = Arc::new(Timers::default());
    first.options.due_reporter = Some(timers.clone());
    let material = |id: &[u8]| Mutation::Put {
        table: table.clone(),
        row: adapter::PutRow {
            id: id.to_vec(), place: b"public".to_vec(), units: Default::default(), bound_debits: Default::default(),
            valid_from: None, valid_to: None, expires: None,
            columns: [("value".into(), adapter::Term::Value(rtdb_typed::model::Value::Binary(id.to_vec())))].into(),
        },
    };
    let authorization = typed(REPLACEMENT, 3, vec![
        material(b"authorization"), material(b"recovery"),
        Mutation::RowDeadline(adapter::RowDeadlineEdit {
            address: adapter::RowDeadlineAddress {
                key: adapter::Key { table: table.table_ref(), bytes: rtdb_value::place::row_key(b"public", b"recovery").into() },
                role: "recover".into(),
            },
            edit: rtdb_history::row_deadline::Edit::SetAtCommit { plus_micros: 10_000_000 },
        }),
    ]);
    fn empty_fallback(key: u8) -> GuardedWrite {
        let mut sibling = put(key, 2, "unselected");
        sibling.guards.push(rtdb_tx::transact::Guard::Version {
            table: docs(), id: EntityId::Integer(2), valid_at: None, expect: rtdb_tx::transact::Version::Present,
        });
        sibling
    }
    async fn pair(cell: &Cell, writer: &mut WriterCore, decision: &GuardedWrite, key: u8) -> Vec<rtdb_tx::transact::Receipt> {
        let sibling = empty_fallback(key);
        let mut writes = Vec::new();
        let claims = rtdb_unit_store::crypt::tokens::VerifiedClaims::default();
        let time = writer.head().cut().system_time.0;
        for request in [decision, &sibling] {
            cell.reach(time + 1 + writes.len() as i64);
            let Planned::Append(write) = writer.writes().decide_one(
                request, TransactionOrder::Local, &claims, None, rtdb_tx::adapter::FreshPremises::NONE,
            ).await.unwrap() else { panic!("both keyed decisions append") };
            writes.push(write);
        }
        let authority = writer.authority().unwrap();
        writer.writes().commit_group(authority, writes).await.unwrap().receipts()
    }
    let receipts = pair(&cell, &mut first, &authorization, 4).await;
    assert_eq!(receipts.len(), 2);
    assert_eq!(timers.0.lock().unwrap().len(), 1);
    assert_eq!(receipts[0].basis.version(), Version(offset + 2));
    assert_eq!(receipts[1].basis.version(), Version(offset + 3));
    let frame = first.write_view().adapter_exact_seal(&receipts[0], CommitRequirement::Standard).await.unwrap().unwrap();
    frame.verify().unwrap();
    assert_eq!(frame.position().unwrap(), Lsn(2));
    let packet = frame.witness.seal.unwrap();
    assert_eq!((packet.previous_last, packet.last), (Lsn(1), Lsn(3)));
    drop(first);

    let mut second = cell.writer(REPLACEMENT, 2).await;
    assert_eq!(second.state().head, Lsn(4));
    assert_eq!(second.flush_writer().flush().await.unwrap(), Some(Lsn(11)));
    let state = second.state();
    let entries: Vec<_> = state.retained_entries(Lsn(4), Lsn(11)).unwrap().map(|(_, sections)| sections).collect();
    let frontier = receipts[1].basis.version();
    assert_eq!(entries[0].decode_section::<FlushCut>().unwrap(), Some(FlushCut::Boundary {
        end: RootLsn(3), through_tx: Some(frontier),
    }));
    let names = [
        TableRef::new("rtdb", "batches"), TableRef::new("rtdb", "receipts"), TableRef::new("rtdb", "row_deadlines"),
        table.table_ref(), TableRef::new("sys", "kernel_funded$changes"), TableRef::new("sys", "kernel_funded$places"),
    ];
    let head = second.head();
    for (entry, name) in entries[1..7].iter().zip(&names) {
        let published = entry.decode_section::<CatalogPublish>().unwrap().unwrap().0;
        assert_eq!(head.catalog().table_catalog().table_of(published.publication().table_oid), Some(name));
        assert_eq!(published.publication().tail.unwrap().1, frontier);
    }
    let root = entries[7].decode_section::<RootPublish>().unwrap().unwrap().0;
    assert_eq!((root.through, root.frontier, root.t_through), (RootLsn(3), frontier, receipts[1].system_time));
    // The flush answers the position of its root, and the record that the root is covered follows it.
    assert_eq!(state.head, Lsn(12));
    assert_eq!(state.version_at(state.head).unwrap(), Version(offset + 12));
    let retry = second.apply_transaction(&authorization).await.unwrap();
    assert!(retry.replayed);
    assert_eq!(retry.basis, receipts[0].basis);
    assert_eq!(second.state().head, Lsn(12));
    let terminal = typed(REPLACEMENT, 5, vec![material(b"terminal")]);
    let closed = pair(&cell, &mut second, &terminal, 6).await;
    assert_eq!(closed[0].basis.version(), Version(offset + 13));
    let live = second.write_view().adapter_exact_seal(&closed[0], CommitRequirement::Standard).await.unwrap().unwrap();
    live.verify().unwrap();
    assert_eq!(live.position().unwrap(), Lsn(13));
    let end = live.witness.seal.unwrap();
    assert_eq!((end.previous_last, end.last), (Lsn(12), Lsn(14)));
    let reader = cell.reader(REPLACEMENT).await;
    assert_eq!(reader.head().cut().basis, closed[1].basis);
    assert_eq!(rows_at(&reader, table.table_ref(), reader.head().cut()).await.len(), 3);

    let claim = typed(REPLACEMENT, 7, vec![material(b"claim")]);
    let mark = typed(REPLACEMENT, 8, vec![material(b"mark")]);
    async fn live_packet(cell: &Cell, position: u64, previous: u64, last: u64) {
        let log = cell.logs.observer(REPLACEMENT);
        let observed = log.observe_head().await.unwrap();
        let frame = rtdb_fold_persisted::history::evidence::live_frame(&log, &observed, Lsn(position))
            .await.unwrap().unwrap();
        frame.verify().unwrap();
        let packet = frame.witness.seal.unwrap();
        assert_eq!((packet.previous_last, packet.last), (Lsn(previous), Lsn(last)));
    }

    async fn dispatch(
        cell: &Cell, mut writer: WriterCore, claim: &GuardedWrite, mark: &GuardedWrite, at: u64,
    ) {
        cell.reach(writer.head().cut().system_time.0 + 1);
        let claimed = writer.apply_transaction(claim).await.unwrap();
        let seal = writer.write_view().adapter_exact_seal(&claimed, CommitRequirement::Standard).await.unwrap().unwrap();
        assert_eq!(seal.position().unwrap(), Lsn(at));
        cell.reach(claimed.system_time.0 + 1);
        drop(writer.apply_transaction(mark).await.unwrap());
        drop(writer);

        let reopened = cell.reader(REPLACEMENT).await;
        assert_eq!(reopened.state().head, Lsn(at + 1));
        live_packet(cell, at + 1, at, at + 1).await;
    }
    Box::pin(dispatch(&cell, second, &claim, &mark, 15)).await;

    Box::pin(async {
        use crate::pipeline::flush::Trigger;
        let other = partner().await;
        let cold = other.storage.import_image(REPLACEMENT, &image, &image.binding([9; 32]), &replacement_realm()).await.unwrap();
        other.logs.bear(REPLACEMENT, &cold).await.unwrap();
        let mut first = other.writer(REPLACEMENT, 1).await;
        let armed = Arc::new(Timers::default());
        first.options.due_reporter = Some(armed.clone());
        other.reach(receipts[0].system_time.0);
        let auth = first.apply_transaction(&authorization).await.unwrap();
        assert_eq!(auth.basis, receipts[0].basis);
        assert_eq!(armed.0.lock().unwrap().len(), 1);
        let single = first.write_view().adapter_exact_seal(&auth, CommitRequirement::Standard).await.unwrap().unwrap();
        single.verify().unwrap();
        let packet = single.witness.seal.unwrap();
        assert_eq!((packet.previous_last, packet.last), (Lsn(1), Lsn(2)));
        drop(first);

        let mut next = other.writer(REPLACEMENT, 2).await;
        assert_eq!(next.state().head, Lsn(3));
        let epoch = next.authority().unwrap();
        let upload = next.flush_writer().begin_cut(epoch, Trigger::Park).await.unwrap().unwrap();
        other.reach(receipts[1].system_time.0);
        let sibling = next.apply_transaction(&empty_fallback(4)).await.unwrap();
        assert_eq!(sibling.basis.version(), Version(offset + 4));
        let files = upload.upload().await.unwrap();
        assert_eq!(files.publications.len(), names.len());
        for ((file, _), name) in files.publications.iter().zip(&names) {
            let publication = file.publication();
            assert_eq!(next.head().catalog().table_catalog().table_of(publication.table_oid), Some(name));
            assert_eq!(publication.tail.unwrap().1, auth.basis.version());
        }
        let cut = next.flush_writer().append_tables(epoch, files).await.unwrap().unwrap();
        assert_eq!(next.state().head, Lsn(10));
        let stored = next.flush_writer().stage_root(epoch, &cut).await.unwrap().unwrap().0;
        let root = stored.named();
        assert_eq!((root.through, root.frontier, root.t_through), (RootLsn(2), auth.basis.version(), auth.system_time));
        assert_eq!(next.writes().append_root_record(epoch, stored).await.unwrap(), Some(Lsn(11)));
        drop(next);
        live_packet(&other, 7, 4, 10).await;

        let mut third = other.writer(REPLACEMENT, 3).await;
        assert_eq!(third.state().head, Lsn(12));
        assert_eq!(third.flush_writer().flush().await.unwrap(), Some(Lsn(15)));
        live_packet(&other, 13, 12, 14).await;
        {
            let state = third.state();
            let entries: Vec<_> = state.retained_entries(Lsn(12), Lsn(15)).unwrap().map(|(_, sections)| sections).collect();
            assert_eq!(entries[0].decode_section::<FlushCut>().unwrap(), Some(FlushCut::Boundary {
                end: RootLsn(11), through_tx: Some(sibling.basis.version()),
            }));
            for (entry, name) in entries[1..3].iter().zip(&names[..2]) {
                let file = entry.decode_section::<CatalogPublish>().unwrap().unwrap().0;
                let publication = file.publication();
                assert_eq!(third.head().catalog().table_catalog().table_of(publication.table_oid), Some(name));
                assert_eq!(publication.tail, Some((auth.basis.version(), sibling.basis.version())));
            }
            let root = entries[3].decode_section::<RootPublish>().unwrap().unwrap().0;
            assert_eq!((root.through, root.frontier, root.t_through), (RootLsn(11), Version(offset + 11), sibling.system_time));
        }
        let retry = third.apply_transaction(&authorization).await.unwrap();
        assert!(retry.replayed);
        assert_eq!(retry.basis, auth.basis);
        other.reach(closed[0].system_time.0);
        drop(third.apply_transaction(&terminal).await.unwrap());
        other.reach(closed[1].system_time.0);
        let last = third.apply_transaction(&empty_fallback(6)).await.unwrap();
        assert_eq!(last.basis.version(), Version(offset + 18));
        let reopened = other.reader(REPLACEMENT).await;
        assert_eq!(reopened.head().cut().basis, last.basis);
        let retry = third.apply_transaction(&terminal).await.unwrap();
        assert!(retry.replayed);
        assert_eq!(retry.basis.version(), Version(offset + 17));
        let live = third.write_view().adapter_exact_seal(&retry, CommitRequirement::Standard).await.unwrap().unwrap();
        live.verify().unwrap();
        let packet = live.witness.seal.unwrap();
        assert_eq!((packet.previous_last, packet.last), (Lsn(16), Lsn(17)));
        assert_eq!(rows_at(&reopened, table.table_ref(), reopened.head().cut()).await.len(), 3);
        dispatch(&other, third, &claim, &mark, 19).await;
    }).await;
}

#[tokio::test]
async fn the_suffix_fold_preserves_versions_and_times() {
    let (source_cell, image, receipts) = source().await;
    let cell = partner().await;
    let binding = image.binding([9; 32]);
    let cold = cell.storage.import_image(REPLACEMENT, &image, &binding, &replacement_realm()).await.unwrap();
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
    let source = source_cell.reader(DATABASE).await;
    for receipt in &receipts {
        let at = TimedCut { basis: rtdb_value::coord::Cut::new(*REPLACEMENT.as_bytes(), receipt.basis.version().0), system_time: receipt.system_time };
        let source_at = TimedCut { basis: receipt.basis, system_time: receipt.system_time };
        assert_eq!(rows_at(&replacement, docs(), at).await, rows_at(&source, docs(), source_at).await);
    }
}

#[tokio::test]
async fn resuming_an_import_before_adoption_keeps_base_and_suffix_decisions_across_handoff() {
    let (_source_cell, image, receipts) = source().await;
    let cell = partner().await;
    let binding = image.binding([9; 32]);
    let staged = cell.storage.import_image(REPLACEMENT, &image, &binding, &replacement_realm()).await.unwrap();
    // The import writes no birth: its caller does, `ImportedRoots::bear` in rtdb-cell.
    rtdb_fold_persisted::durable_roots::put_birth_root(cell.store.as_ref(), REPLACEMENT, &staged, None).await.unwrap();
    let rival = image.binding([8; 32]);
    let refused = cell.storage.import_image(REPLACEMENT, &image, &rival, &replacement_realm()).await.unwrap_err();
    assert_eq!(refused.code, Kind::Conflict(rtdb_value::error::ConflictKind::Fenced).code());
    let resumed = cell.storage.import_image(REPLACEMENT, &image, &binding, &replacement_realm()).await.unwrap();
    assert_eq!(resumed, staged);
    cell.logs.bear(REPLACEMENT, &resumed).await.unwrap();

    let mut first = cell.writer(REPLACEMENT, 1).await;
    let epoch = first.authority().unwrap().epoch;
    let local = first.apply_transaction(&put(4, 4, "local")).await.unwrap();
    assert_eq!(local.basis.database_id(), *REPLACEMENT.as_bytes());
    let mut second = cell.writer(REPLACEMENT, 2).await;
    assert!(second.authority().unwrap().epoch.0 > epoch.0);
    let head = second.head().cut();
    for (request, original) in [
        (put(1, 1, "flushed"), &receipts[0]),
        (put(2, 2, "suffix"), &receipts[1]),
        (put(3, 1, "rewritten"), &receipts[2]),
        (put(4, 4, "local"), &local),
    ] {
        let found = second.writes().tx_status(&request.key).await.unwrap();
        assert!(found.same_recorded_decision(original));
        let replay = second.apply_transaction(&request).await.unwrap();
        assert!(replay.replayed);
        assert!(replay.same_recorded_decision(original));
    }
    let conflict = second.apply_transaction(&put(2, 2, "changed")).await.unwrap_err();
    assert_eq!(conflict.code.name, "rtdb/idempotency-key");
    assert_eq!(second.head().cut(), head);
}

#[tokio::test]
async fn an_exact_retry_of_a_birth_root_is_idempotent() {
    let (_source_cell, mut image, _) = source().await;
    let cell = partner().await;
    let binding = image.binding([9; 32]);
    let cold = cell.storage.import_image(REPLACEMENT, &image, &binding, &replacement_realm()).await.unwrap();
    cell.logs.bear(REPLACEMENT, &cold).await.unwrap();
    rtdb_fold_persisted::durable_roots::put_birth_root(cell.store.as_ref(), REPLACEMENT, &cold, None).await.unwrap();
    let again = cell.storage.import_image(REPLACEMENT, &image, &binding, &replacement_realm()).await.unwrap();
    assert_eq!(again, cold);
    let another = image.binding([8; 32]);
    let refusal = cell.storage.import_image(REPLACEMENT, &image, &another, &replacement_realm()).await.unwrap_err();
    assert_eq!(refusal.code, Kind::Conflict(rtdb_value::error::ConflictKind::Fenced).code());
    let erase = FamilyEraseEffect {
        t_e: Timestamp(5), erase_by: Timestamp(50), inflight_micros: 3_600_000_000, units: [[0x0d; 32]].into(),
    };
    image.apply_closure(Uuid::from_u128(0x5eed), 7, &erase.encode().unwrap()).unwrap();
    assert_eq!(image.binding([9; 32]), binding);
    let refusal = cell.storage.import_image(REPLACEMENT, &image, &binding, &replacement_realm()).await.unwrap_err();
    assert_eq!(refusal.code, Kind::Conflict(rtdb_value::error::ConflictKind::Fenced).code());
    assert_eq!(rtdb_fold_persisted::durable_roots::birth_object(cell.store.as_ref(), REPLACEMENT).await.unwrap(), Some(cold));
}

#[tokio::test]
async fn a_base_digest_mismatch_is_refused() {
    let (_source_cell, image, _) = source().await;
    let cell = partner().await;
    let binding = ImageBinding { base_digest: [0xee; 32], ..image.binding([9; 32]) };
    let refused = cell.storage.import_image(REPLACEMENT, &image, &binding, &replacement_realm()).await.unwrap_err();
    assert_eq!(refused.code, Kind::Incorrect(IncorrectKind::Invalid).code());
    let shifted = ImageBinding { cut: TimedCut { system_time: Timestamp(binding.cut.system_time.0 + 1), ..binding.cut }, ..image.binding([9; 32]) };
    assert!(cell.storage.import_image(REPLACEMENT, &image, &shifted, &replacement_realm()).await.is_err());
    assert!(rtdb_fold_persisted::durable_roots::birth_object(cell.store.as_ref(), REPLACEMENT).await.unwrap().is_none());
}

#[tokio::test]
async fn erasure_of_the_replacement_reaches_every_imported_object() {
    let (_source_cell, image, _) = source().await;
    let cell = partner().await;
    let binding = image.binding([9; 32]);
    let cold = cell.storage.import_image(REPLACEMENT, &image, &binding, &replacement_realm()).await.unwrap();
    cell.logs.bear(REPLACEMENT, &cold).await.unwrap();
    let ColdRoot::Imported(imported) = cold.decode().unwrap() else { panic!("an imported birth root") };
    // The newest durable root a member's erasure and collection walk is the imported catalog, named for the replacement.
    let newest = rtdb_fold_persisted::durable_roots::newest_cold(cell.store.as_ref(), REPLACEMENT).await.unwrap();
    assert_eq!(newest, Some(ColdRoot::Imported(imported.clone())));
    let reached = imported_files(&cell, &imported).await;
    for key in &reached { assert!(cell.stored(key).await, "the imported catalog reaches {key}"); }
    assert!(!reached.is_empty(), "the replacement's rows are in files the imported catalog names");
}

#[tokio::test]
async fn collection_never_collects_imported_objects_while_they_are_reachable() {
    let (_source_cell, image, _) = source().await;
    let cell = partner().await;
    let binding = image.binding([9; 32]);
    let cold = cell.storage.import_image(REPLACEMENT, &image, &binding, &replacement_realm()).await.unwrap();
    cell.logs.bear(REPLACEMENT, &cold).await.unwrap();
    let reader = cell.reader(REPLACEMENT).await;
    let before = rows_at(&reader, docs(), reader.head().cut()).await;
    // Collection walks the replacement's imported catalog as its current root, so none of its objects goes.
    for _ in 0..2 {
        rtdb_erasure::Reclamation::over(&cell.passes, cell.keeper_time(REPLACEMENT)).with_retirement(&cell.key_retirement)
            .collect_db(&cell.logs.observer(REPLACEMENT)).await.unwrap();
    }
    let replacement = cell.reader(REPLACEMENT).await;
    assert_eq!(rows_at(&replacement, docs(), replacement.head().cut()).await, before);
}

/// An awake replacement that was never lost registers the catalog it was born on under its own name, and no lineage names
/// another owner of it. So collection keeps every imported file: before the first root of its own, after it, and while a
/// fork reads them.
#[tokio::test]
async fn collection_keeps_the_imported_files_of_an_awake_replacement_and_of_its_fork() {
    use rtdb_fold_persisted::{durable_roots::put_birth_root, persisted::history::ForkFrom};
    use rtdb_reclaim_ledger::collection::CollectionRecords;
    use crate::test_support::CHILD;

    let (_source_cell, image, _) = source().await;
    let cell = partner().await;
    let store = cell.store.as_ref();
    let cold = cell.storage.import_image(REPLACEMENT, &image, &image.binding([9; 32]), &replacement_realm()).await.unwrap();
    cell.logs.bear(REPLACEMENT, &cold).await.unwrap();
    let ColdRoot::Imported(imported) = cold.decode().unwrap() else { panic!("an imported birth root") };
    let imported = imported_files(&cell, &imported).await;
    assert!(!imported.is_empty());
    let collected = async |database: Uuid| {
        rtdb_erasure::Reclamation::over(&cell.passes, cell.keeper_time(database)).with_retirement(&cell.key_retirement)
            .collect_db(&cell.logs.observer(database)).await.unwrap();
        for key in &imported { assert!(cell.stored(key).await, "a pass over {database} deleted {key}"); }
    };

    let mut replacement = cell.writer(REPLACEMENT, 1).await;
    let register = CollectionRecords::new(store).read_root_register(REPLACEMENT).await.unwrap().unwrap();
    assert!(register.protected().any(|&(at, _)| at == 0), "the opening registered the imported catalog");
    assert_eq!(rtdb_lineage::lineage::incoming_birth_catalog(store, REPLACEMENT).await.unwrap(), None);
    collected(REPLACEMENT).await;
    assert_eq!(shown(&replacement, &docs()).await, 2);

    replacement.apply_transaction(&put(4, 4, "own")).await.unwrap();
    replacement.flush_writer().flush().await.unwrap().expect("live rows are due");
    assert!(CollectionRecords::new(store).has_published_root(REPLACEMENT).await.unwrap());
    assert_eq!(rtdb_lineage::lineage::incoming_birth_catalog(store, REPLACEMENT).await.unwrap(), None);
    collected(REPLACEMENT).await;
    assert_eq!(shown(&replacement, &docs()).await, 3);

    let picked = replacement.forks().fork_root(CHILD, ForkFrom::Head).await.unwrap();
    let terms = rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]));
    let birth = replacement.forks().shared_birth(CHILD, &picked, rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW, None, terms).await.unwrap();
    put_birth_root(store, CHILD, &birth, None).await.unwrap();
    cell.logs.observer(CHILD).adopt_fork(birth.root.clone(), birth.basis.clone()).await.unwrap();
    for database in [REPLACEMENT, CHILD] { collected(database).await; }
    assert_eq!(shown(&cell.reader(CHILD).await, &docs()).await, 3);
}

#[tokio::test]
async fn a_suffix_publishing_a_flush_whose_root_the_export_does_not_find_ships_its_files_with_the_closure() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.apply_transaction(&put(1, 1, "base")).await.unwrap();
    writer.flush_writer().flush().await.unwrap().expect("live rows are due");
    writer.apply_transaction(&put(2, 2, "pending")).await.unwrap();
    writer.flush_writer().flush().await.unwrap().expect("live rows are due");
    writer.apply_transaction(&put(3, 3, "suffix")).await.unwrap();
    let at = committed_cut(&cell).await;
    let expected = {
        let source = cell.reader(DATABASE).await;
        rows_at(&source, docs(), source.head().cut()).await
    };
    // The second flush's root object is not there yet, as for a flush still pending: the newest root at or below the
    // cut is the first flush's, and the suffix above it holds the second flush's catalog publications.
    let roots = rtdb_fold_persisted::durable_roots::root_objects(cell.store.as_ref(), DATABASE).await.unwrap();
    let (pending, _) = roots.last().unwrap();
    cell.lose(pending).await;
    let image = certified(&cell, at).await;
    let base = rtdb_fold_persisted::durable_roots::newest_object_through(cell.store.as_ref(), DATABASE, Some(at.position))
        .await.unwrap().unwrap();
    assert_eq!(image.base().position, base.through.0, "the base is the newest root the export finds");
    assert!(!image.suffix().is_empty());

    let cell = partner().await;
    let cold = cell.storage.import_image(REPLACEMENT, &image, &image.binding([9; 32]), &replacement_realm()).await.unwrap();
    cell.logs.bear(REPLACEMENT, &cold).await.unwrap();
    let replacement = cell.reader(REPLACEMENT).await;
    assert_eq!(rows_at(&replacement, docs(), replacement.head().cut()).await, expected,
        "the suffix folds over the shipped closure, the pending flush's files included");
}

/// The source archived a row's first version. The image ships the archive, whether its base root names the manifest or only
/// the suffix record that installed it, and the replacement holds every version in files of its own.
#[tokio::test]
async fn an_image_ships_the_archive_and_its_replacement_holds_every_archived_version() {
    const DAY: i64 = 86_400_000_000;
    for rooted in [false, true] {
        let source = Cell::new();
        source.create(DATABASE).await;
        let mut writer = source.writer(DATABASE, 1).await;
        writer.set_history_window(std::time::Duration::from_secs(90 * 86_400)).await.unwrap();
        for (key, day) in [(1, 10), (2, 11), (3, 40)] {
            source.at(day * DAY);
            writer.apply_transaction(&put(key, if day == 40 { 2 } else { 1 }, "version")).await.unwrap();
            if day == 10 { continue; }
            source.at(day * DAY + 120_000_000);
            writer.flush_writer().flush().await.unwrap().unwrap();
        }
        crate::pipeline::flush::publication_tests::archive_aged_runs(&source, &mut writer).await;
        if rooted {
            writer.apply_transaction(&put(4, 3, "later")).await.unwrap();
            writer.flush_writer().flush().await.unwrap().unwrap();
        }
        let head = writer.head();
        let archived: Vec<_> = head.meta.archived_manifests().map(|summary| summary.manifest_key.as_str().to_owned()).collect();
        assert!(!archived.is_empty());
        let memory = rtdb_budget::memory::MemoryBudget::new(64 << 20);
        let cut = head.cut();
        let held = rtdb_fold_persisted::persisted::whole_rows_at_cut(
            &head, &writer.buffers, &memory, &docs(), cut.basis.position(), cut.system_time).await.unwrap().rows.row_count();

        let image = certified(&source, committed_cut(&source).await).await;
        for manifest in &archived {
            assert!(image.base().units.iter().any(|unit| unit.name == *manifest), "rooted: {rooted}");
        }
        let cell = partner().await;
        let cold = cell.storage.import_image(REPLACEMENT, &image, &image.binding([9; 32]), &replacement_realm()).await.unwrap();
        cell.logs.bear(REPLACEMENT, &cold).await.unwrap();
        let replacement = cell.reader(REPLACEMENT).await;
        let head = replacement.head();
        assert!(head.meta.cold_index().is_empty());
        let cut = head.cut();
        let imported = rtdb_fold_persisted::persisted::whole_rows_at_cut(
            &head, &replacement.buffers, &memory, &docs(), cut.basis.position(), cut.system_time).await.unwrap().rows.row_count();
        assert_eq!(imported, held, "rooted: {rooted}");
    }
}

#[tokio::test]
async fn a_replacement_imported_into_a_partner_domain_reads_equal_the_image_and_holds_no_source_object() {
    let (cell, image, receipts) = source().await;
    let expected = {
        let source = cell.reader(DATABASE).await;
        rows_at(&source, docs(), source.head().cut()).await
    };
    let source_units: std::collections::BTreeSet<String> = image.base().units.iter().map(|unit| unit.name.clone()).collect();
    // The source's storage domain and key home are lost with its Cell; only the certified image survives.
    drop(cell);

    // The partner Cell's own storage domain, leaf and key home. Both fixtures derive the same lineage secret, which
    // stands in for the source family key the partner adopts under its own key home.
    let partner = partner().await;
    let store = partner.store.as_ref();
    assert!(!rtdb_lineage::lineage_secrets::has_birth(store, DATABASE).await.unwrap(), "the source was never born here");
    let binding = image.binding([9; 32]);
    let cold = partner.storage.import_image(REPLACEMENT, &image, &binding, &replacement_realm()).await.unwrap();
    partner.logs.bear(REPLACEMENT, &cold).await.unwrap();
    assert_eq!(rtdb_lineage::lineage_secrets::lineage_of(store, REPLACEMENT).await.unwrap(), DATABASE,
        "the replacement inherits the family founded in the lost Cell");

    let mut replacement = partner.writer(REPLACEMENT, 1).await;
    assert_eq!(rows_at(&replacement, docs(), replacement.head().cut()).await, expected);
    for name in &source_units {
        let key = rtdb_blob::key::ObjectKey::new(name.as_str()).unwrap();
        assert!(!partner.stored(&key).await, "{name} is a source object in the partner domain");
    }
    let last = receipts.last().unwrap();
    let next = replacement.apply_transaction(&put(4, 4, "partner")).await.unwrap();
    assert!(next.basis.version() > last.basis.version());
    replacement.flush_writer().flush().await.unwrap().expect("live rows are due");
    let reopened = partner.reader(REPLACEMENT).await;
    assert_eq!(rows_at(&reopened, docs(), TimedCut {
        basis: rtdb_value::coord::Cut::new(*REPLACEMENT.as_bytes(), last.basis.version().0), system_time: last.system_time,
    }).await, expected, "the partner's own root keeps the imported history at the cut");
}

/// An imported database's versions run ahead of its log positions, and a filtered child is born at the version of its root.
/// The parent's erase must neither refuse the birth nor reach the child's catalog, and its rows are gone from the child.
/// The filter is staged under the unit of the birth record, which lies above its log position, so the first seat opens it.
#[tokio::test]
async fn a_filtered_fork_of_an_imported_parent_is_born_at_the_version_of_its_root() {
    use rtdb_fold_persisted::{durable_roots::put_birth_root, persisted::history::ForkFrom};
    use rtdb_history::fork_filter::{ForkFilter, ForkFilterEntry};
    use rtdb_value::place::Selector;
    use crate::test_support::{CHILD, typed_docs::{self, apply, define, erase, table}};

    const UNIT: &[u8] = b"unit/erased";
    let kept = |id: u8| typed_docs::put(b"left", id, "kept", None);
    let source_cell = Cell::new();
    source_cell.create(DATABASE).await;
    let mut writer = source_cell.writer(DATABASE, 1).await;
    apply(&mut writer, DATABASE, 100, define()).await;
    apply(&mut writer, DATABASE, 1, typed_docs::put(b"left", 1, "erased", Some(UNIT))).await;
    for id in 2..=40 {
        apply(&mut writer, DATABASE, id, kept(id)).await;
    }
    writer.flush_writer().flush().await.unwrap().expect("live rows are due");
    let image = certified(&source_cell, committed_cut(&source_cell).await).await;

    let cell = partner().await;
    let cold = cell.storage.import_image(REPLACEMENT, &image, &image.binding([9; 32]), &replacement_realm()).await.unwrap();
    cell.logs.bear(REPLACEMENT, &cold).await.unwrap();
    let mut parent = cell.writer(REPLACEMENT, 1).await;
    cell.reach(parent.head().cut().system_time.0.max(0) + 1);
    apply(&mut parent, REPLACEMENT, 41, erase(UNIT)).await;
    let erased = parent.head().catalog().last_erase(&table()).expect("the erase is recorded on the table");
    let last = apply(&mut parent, REPLACEMENT, 42, kept(42)).await;
    let cut = TimedCut { basis: last.basis, system_time: last.system_time };
    parent.flush_writer().park().await.unwrap();

    let mut parked = cell.storage.reader_state(REPLACEMENT).await.unwrap();
    parked.forks().load_newest_root().await.unwrap();
    let origin = parked.forks().cold_fork_point(CHILD, ForkFrom::Position(cut.basis.position())).await.unwrap();
    let filter = ForkFilter::new(vec![ForkFilterEntry::new(table(), Selector::Family(b"left".to_vec()), None).unwrap()]).unwrap();
    let birth = parked.forks()
        .filtered_birth(CHILD, &origin, rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW, &filter, cut, None, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]))).await.unwrap();
    let ColdRoot::Fork(fork) = birth.decode().unwrap() else { panic!("a fork birth") };
    assert!(fork.at < erased.0 && erased <= fork.frontier, "the erase at {} lies between the log position {} and the version {:?} of the root",
        erased.0, fork.at, fork.frontier);
    put_birth_root(cell.store.as_ref(), CHILD, &birth, None).await.unwrap();
    cell.logs.observer(CHILD).adopt_fork(birth.root.clone(), birth.basis.clone()).await.unwrap();

    let child = cell.reader(CHILD).await;
    assert_eq!(child.head().catalog().last_erase(&table()), None);
    let rows = rows_at(&child, table(), child.head().cut()).await;
    assert_eq!(rows.len(), 40, "every row but the erased one");
    let first = rtdb_value::coord::Version(fork.frontier.0 + 1);
    assert_eq!(child.head().meta.index().addresses_signed_from(), Some(first), "its line goes on from the version of its root");
    let mut seated = cell.writer(CHILD, 1).await;
    let own = apply(&mut seated, CHILD, 43, kept(43)).await;
    assert!(own.basis.version() >= first, "no version of the child names a row of its parent");
    assert_eq!(rows_at(&seated, table(), seated.head().cut()).await.len(), 41);
}

struct SealAdmission;

#[async_trait::async_trait]
impl SealMaterial for SealAdmission {
    async fn open_target(
        &self, _: &FamilyHeader, _: &AppendGroup, _: Option<&StandingErase>,
    ) -> std::result::Result<TargetEvidence, SealRefusal> {
        Ok(TargetEvidence { retired_through: None, witnessed_lower: Some(Timestamp(10)), closure: TargetClosure::Open })
    }

    async fn prepare_sources(
        &self, _: &FamilyHeader, _: &AppendGroup, _: &std::collections::BTreeSet<SourceIssuance>, _: Option<&StandingErase>,
    ) -> std::result::Result<[u8; 32], SealRefusal> { unreachable!() }
}

struct PartnerEvidence(Arc<RegionalFamilyMaterial>);

#[async_trait::async_trait]
impl RecoveryAuthority for PartnerEvidence {
    async fn eligible_bucket(&self, _: &Bucket) -> Result<EligibleBucket> { unreachable!() }
    async fn open_regional_bucket(&self, _: &Bucket, _: &RegionalKey) -> Result<EligibleBucket> { unreachable!() }
    async fn tenure(&self, _: &Bucket, _: NonZeroU64, _: u64) -> Result<Tenure> { unreachable!() }
    async fn committed_state(&self, header: &FamilyHeader) -> Result<CommittedRecoveryState> {
        Ok(self.0.state(header.family(), header.state_root()).await?.recovery_state())
    }
    async fn closure_interval(&self, base: IssuerMark, target: IssuerMark) -> Result<Vec<ClosureReplay>> {
        self.0.closure_interval(base, target).await
    }
    async fn register_exposure(&self, _: RecoveryExposure<'_>) -> Result<Exposure> { unreachable!() }
    async fn inherited_lineage(&self, _: &Bucket, _: logkeeper_contract::OnlineBounds) -> Result<rtdb_keys::keyrings::LineageKey> { unreachable!() }
}

#[tokio::test]
async fn a_certified_image_replays_a_sealed_ledger_erase_and_its_replacement_owes_it_from_birth() {
    use std::{collections::BTreeSet, time::Duration};
    use rtdb_erase_ledger::erase_ledger::entry;
    use rtdb_keys::{
        StorageDomain,
        family_head::{
            erase_seal::{SealPoint, activation_for_test},
            recovery::{
                RegionalFamilyRead, check_recovery_image_for_test,
                family_state::{FamilyHeads, RegionalMedium},
                witness::{RecoveryWitness, WitnessTime, memory::MemoryWitnessTable},
            },
        },
    };
    use rtdb_typed::submit::{EraseUnits, Evidence, Mutation, Submit};
    use rtdb_value::{coord::{DatabaseId, LogId, WriterEpoch}, unit_digest::UnitDigest};

    let (source_cell, _, _) = source().await;
    let at = committed_cut(&source_cell).await;
    let table = MemoryWitnessTable::new(["east", "west", "third"]);
    let witness = |region| Arc::new(RecoveryWitness::new(
        table.replica(region),
        WitnessTime::new(rtdb_effects::manual::SharedWall::over(source_cell.time.clone()), Duration::ZERO),
    ));
    let material = |region: &str| Arc::new(RegionalFamilyMaterial::new(
        RegionalMedium::new(region.to_owned(), Arc::new(keyhome::MemoryKeyBucket::new(region))).unwrap(),
    ));
    let recovery = material("west");
    let heads = FamilyHeads::new(witness("east"), material("east"), recovery.clone()).unwrap();
    let domain = source_cell.storage.domain_name();
    let family = FamilyAddress { domain: StorageDomain::new(domain).unwrap(), founder: DATABASE };
    let active = activation_for_test();
    let (_, before) = heads.founded(&family).await.unwrap();

    let mut issuer = source_cell.writer(DATABASE, 1).await;
    let database = DatabaseId::from(DATABASE);
    let log = LogId::of(database);
    let epoch = issuer.writes().adapter_writer().await.unwrap().epoch;
    let raw_units = [b"unit/erase-seal".to_vec(), b"unit/erase-seal-other".to_vec()];
    let unit = UnitDigest::of(&raw_units[0]).0;
    let other = UnitDigest::of(&raw_units[1]).0;
    source_cell.reach(issuer.head().cut().system_time.0.max(0) + 1);
    let receipt = issuer.writes().adapter_submit(epoch, [4; 32], Submit {
        fence_lineage: None, blinding: None, database_id: log.bytes(), retry_key: rtdb_value::retry_identity::RetryIdentity::perpetual([9; 16]).unwrap(), guards: vec![],
        ops: vec![Mutation::Erase(EraseUnits { units: raw_units.into(), permit: [7; 32], hold: None, requested_at: None })],
        alternative: None, within: None,
    }, rtdb_value::labels::DecisionVisibility::unrestricted()).await.unwrap();
    assert!(matches!(receipt.adapter, Some(Evidence::Applied { .. })));
    let ledger = issuer.erasure().ledger();
    let position = Version(*ledger.listed().await.unwrap().last().unwrap());
    let recorded = entry(source_cell.store.as_ref(), domain, DATABASE, position.0).await.unwrap();
    let first = issuer.state().stream.lsn(position).unwrap().0;
    let group = AppendGroup {
        database, log, tenure: WriterEpoch(epoch),
        first: RootLsn(first), end_exclusive: RootLsn(first + 1), admit_before: Timestamp(30),
        effect: [42; 32], units: [UnitDigest(unit), UnitDigest(other)].into(),
    };
    let prepared = ledger.prepare_family_erase_seal(&active, &heads, &SealAdmission, group, position, BTreeSet::new())
        .await.unwrap();
    let SealPreparation::Commit(prepared) = prepared else { panic!("the erase must commit a family closure") };
    let SealPoint::Committed { predecessor, committed } = heads.commit_erase_seal(&active, &prepared).await.unwrap().point()
    else { panic!("the witness must settle the erase seal") };
    assert_eq!(predecessor, before.identity());

    let (body, objects) = image_objects(&source_cell, at, committed).await;
    let chain = RegionalFamilyRead::new(family, witness("west"), recovery.clone()).recovery_chain(body.certified).await.unwrap();
    let image = check_recovery_image_for_test(&body, &chain, objects, &CertifiedImageBuilder, &PartnerEvidence(recovery))
        .await.unwrap();
    let [closure] = image.closures() else { panic!("the image must replay the family erase") };
    assert_eq!((closure.issuer, closure.position), (DATABASE, position.0));
    assert_eq!(closure.erase, FamilyEraseEffect {
        t_e: recorded.t_e, erase_by: recorded.erase_by, inflight_micros: recorded.inflight_micros,
        units: [other, unit].into(),
    });
    assert_eq!(recorded.units, BTreeSet::from([other, unit]).into_iter().collect::<Vec<_>>());

    let cell = partner().await;
    let cold = cell.storage.import_image(REPLACEMENT, &image, &image.binding([9; 32]), &replacement_realm()).await.unwrap();
    let ColdRoot::Imported(imported) = cold.decode().unwrap() else { panic!("an imported birth root") };
    assert_eq!(imported.owed, image.closures().to_vec(), "the birth root carries the erases the image applied");

    // An image above the erase names it for its receipt, and one below it does not.
    let open = |base: &ImageBase| rtdb_erase_ledger::carried::ImageErases::decode(&base.open_erases).unwrap().own;
    assert!(open(image.base()).is_empty());
    let above = committed_cut(&source_cell).await;
    let (_, objects) = image_objects(&source_cell, above, committed).await;
    let named = open(&ImageBase::decode(&objects[0]).unwrap());
    let [open] = named.as_slice() else { panic!("the image names the open erase") };
    let erase = &open.erase;
    assert_eq!((erase.position, erase.t_e, erase.erase_by), (position.0, recorded.t_e, recorded.erase_by));
    assert_eq!(erase.erase_ordinals, recorded.erase_ordinals);
    let alone = rtdb_erase_ledger::carried::ImageErases { own: vec![open.clone()], ..Default::default() };
    assert_eq!(alone.answered(DATABASE, image.closures()), Ok(vec![erase.clone()]));
    assert!([&b"unit/erase-seal"[..], &unit].iter().all(|secret| !objects[0].windows(secret.len()).any(|bytes| bytes == *secret)),
        "the base object names no unit of the erase, in clear or as its digest");
    cell.logs.bear(REPLACEMENT, &cold).await.unwrap();

    let reader = cell.reader(REPLACEMENT).await;
    assert!(reader.erasure_reader.reading().unwrap().erasures().closes_in_memory(&unit), "reads admit the owed erase under the family mask from birth");

    let mut replacement = cell.writer(REPLACEMENT, 1).await;
    let pending = Arc::clone(replacement.erasure_reader.reading().expect("the wake merged the imported mask").erasures());
    assert!(pending.closes_in_memory(&unit) && pending.closes_in_memory(&other));
    let unresolved = pending.unresolved();
    assert_eq!(unresolved.len(), 1);
    assert_eq!((unresolved[0].issuer, unresolved[0].position), (DATABASE.into_bytes(), position.0));
    let before_resolution = replacement.head().cut().basis.version();
    cell.pass_writes_of(&replacement);
    replacement.erasure_work().hold_family_closure().await.unwrap();
    let held = Arc::clone(replacement.erasure_reader.reading().unwrap().erasures());
    let resolved = held.first_resolution(DATABASE.into_bytes(), position.0).unwrap();
    assert!(before_resolution < resolved && resolved <= replacement.head().cut().basis.version());
    assert!(held.unresolved().is_empty(), "the writer resolves every erase it was born owing before it serves");
    assert!(held.closes_in_memory(&unit));
    replacement.erasure_work().require_family_resolved().unwrap();

    // Past its first root of its own, its own ledger's resolution keeps the unit closed.
    replacement.apply_transaction(&put(4, 4, "own")).await.unwrap();
    replacement.flush_writer().flush().await.unwrap().expect("live rows are due");
    let reopened = cell.reader(REPLACEMENT).await;
    let after = Arc::clone(reopened.erasure_reader.reading().unwrap().erasures());
    assert!(after.closes_in_memory(&unit) && after.unresolved().is_empty());
}

/// The source commits an erase by unit and is lost before the family head holds it. No replacement is born.
/// An image whose family head holds the erase at another version, or without one of its units, is refused too. A newer base
/// root that covers the erase changes nothing, because the image names it as open.
#[tokio::test]
async fn an_image_whose_newest_erase_the_family_head_does_not_hold_bears_no_replacement() {
    use rtdb_typed::submit::{EraseUnits, Evidence, Mutation, Submit};
    use rtdb_value::{coord::{DatabaseId, LogId}, unit_digest::UnitDigest};

    let (source_cell, _, _) = source().await;
    let mut issuer = source_cell.writer(DATABASE, 1).await;
    let epoch = issuer.writes().adapter_writer().await.unwrap().epoch;
    source_cell.reach(issuer.head().cut().system_time.0.max(0) + 1);
    let raw = [b"unit/unsealed".to_vec(), b"unit/unsealed-other".to_vec()];
    let units = raw.each_ref().map(|unit| UnitDigest::of(unit).0);
    let receipt = issuer.writes().adapter_submit(epoch, [4; 32], Submit {
        fence_lineage: None, blinding: None, database_id: LogId::of(DatabaseId::from(DATABASE)).bytes(),
        retry_key: rtdb_value::retry_identity::RetryIdentity::perpetual([9; 16]).unwrap(), guards: vec![],
        ops: vec![Mutation::Erase(EraseUnits { units: raw.into(), permit: [7; 32], hold: None, requested_at: None })],
        alternative: None, within: None,
    }, rtdb_value::labels::DecisionVisibility::unrestricted()).await.unwrap();
    assert!(matches!(receipt.adapter, Some(Evidence::Applied { .. })));
    let at = *issuer.erasure().ledger().listed().await.unwrap().last().unwrap();
    let recorded = rtdb_erase_ledger::erase_ledger::entry(
        source_cell.store.as_ref(), source_cell.storage.domain_name(), DATABASE, at,
    ).await.unwrap();
    let effect = |units: &[[u8; 32]]| FamilyEraseEffect {
        t_e: recorded.t_e, erase_by: recorded.erase_by, inflight_micros: recorded.inflight_micros, units: units.iter().copied().collect(),
    }.encode().unwrap();
    let sealed = |issuer, position, units: &[[u8; 32]]| Some((issuer, position, effect(units)));
    // An image stands on the newest root of its time, so those with the erase in their suffix are made before the next root.
    let cut = committed_cut(&source_cell).await;
    let mut above = Vec::new();
    for _ in 0..5 { above.push(certified(&source_cell, cut).await); }
    issuer.forks().retained_root(None).await.unwrap();
    let cut = committed_cut(&source_cell).await;
    let mut covered = Vec::new();
    for _ in 0..2 { covered.push(certified(&source_cell, cut).await); }
    let stands_above = |image: &CertifiedImage| image.suffix().iter().any(|record| record.version == at);
    assert!(above.iter().all(stands_above), "the base root is older than the erase");
    assert!(covered.iter().all(|image| !stands_above(image) && image.base().cut.basis.version().0 >= at), "the base root holds the erase");

    let seals = [
        (None, false),
        (sealed(DATABASE, at, &units[..1]), false),
        (sealed(DATABASE, at - 1, &units), false),
        (sealed(Uuid::from_u128(0x5eed), at, &units), false),
        (sealed(DATABASE, at, &units), true),
        (None, false),
        (sealed(DATABASE, at, &units), true),
    ];
    for (mut image, (sealed, admitted)) in above.into_iter().chain(covered).zip(seals) {
        if let Some((issuer, position, effect)) = &sealed { image.apply_closure(*issuer, *position, effect).unwrap(); }
        let cell = partner().await;
        let born = cell.storage.import_image(REPLACEMENT, &image, &image.binding([9; 32]), &replacement_realm()).await;
        assert_eq!(born.as_ref().err().map(|refused| refused.code.clone()), (!admitted).then_some(crate::errors::RECOVERY_ERASE_UNSEALED));
        // The import writes no birth: its caller does, `ImportedRoots::bear` in rtdb-cell.
        assert!(birth_object(cell.store.as_ref(), REPLACEMENT).await.unwrap().is_none(), "admitted: {admitted}");
    }
}

/// P4-1 (unrun). The source flushed one row of a unit and holds another in its suffix, and nothing purged the erase of the
/// unit. Read under no mask at all, the replacement's own files hold neither row's cells. Control: without the erase they
/// hold both.
#[tokio::test]
async fn a_replacement_writes_no_cell_that_an_unpurged_erase_closed() {
    use rtdb_typed::{model::{ColumnDef, ColumnType, TableDef, TableName}, submit::{self as adapter, Mutation, Submit}};
    use rtdb_value::coord::{DatabaseId, LogId};

    let raw = b"unit/unpurged".to_vec();
    let table = TableName::new("app", "notes").unwrap();
    let typed = |key: u8, op| GuardedWrite::adapter([4; 32], Submit {
        database_id: LogId::of(DatabaseId::from(DATABASE)).bytes(),
        retry_key: rtdb_value::retry_identity::RetryIdentity::perpetual([key; 16]).unwrap(),
        fence_lineage: None, blinding: None, guards: vec![], ops: vec![op], alternative: None, within: None,
    });
    let definition = || Mutation::Define(TableDef {
        table: table.clone(),
        columns: vec![ColumnDef { name: "text".into(), ty: ColumnType::Utf8, nullable: false, backfill: None }],
        indexes: vec![], valid_mode: false.into(), expires: false, place_by: None, domain: None,
    });
    let note = |key: u8, unit: &[u8]| typed(key, Mutation::Put {
        table: table.clone(),
        row: adapter::PutRow {
            id: vec![key], place: b"notes".to_vec(), units: [unit.to_vec()].into(), bound_debits: Default::default(),
            valid_from: None, valid_to: None, expires: None,
            columns: [("text".into(), adapter::Term::Value(rtdb_typed::model::Value::Utf8("secret".into())))].into(),
        },
    });
    for erased in [true, false] {
        let source = Cell::new();
        source.create(DATABASE).await;
        let mut writer = source.writer(DATABASE, 1).await;
        writer.apply_transaction(&typed(9, definition())).await.unwrap();
        writer.apply_transaction(&note(1, &raw)).await.unwrap();
        writer.apply_transaction(&note(2, b"unit/kept")).await.unwrap();
        writer.flush_writer().flush().await.unwrap().expect("live rows are due");
        writer.apply_transaction(&note(3, &raw)).await.unwrap();
        let mut image = certified(&source, committed_cut(&source).await).await;
        if erased {
            let units = [rtdb_value::unit_digest::UnitDigest::of(&raw).0].into();
            let erase = FamilyEraseEffect { t_e: Timestamp(5), erase_by: Timestamp(50), inflight_micros: 3_600_000_000, units };
            image.apply_closure(DATABASE, 7, &erase.encode().unwrap()).unwrap();
        }

        let cell = partner().await;
        let cold = cell.storage.import_image(REPLACEMENT, &image, &image.binding([9; 32]), &replacement_realm()).await.unwrap();
        cell.logs.bear(REPLACEMENT, &cold).await.unwrap();
        let replacement = cell.reader(REPLACEMENT).await;
        assert_eq!(stored_puts(&replacement, &table.table_ref()).await, if erased { 1 } else { 3 }, "erased: {erased}");
    }
}

#[tokio::test]
async fn a_sealed_replacement_that_never_flushed_holds_its_birth_owed_erases() {
    let (_source_cell, mut image, _) = source().await;
    let cell = partner().await;
    let unit = [0x0d; 32];
    let erase = FamilyEraseEffect { t_e: Timestamp(5), erase_by: Timestamp(50), inflight_micros: 3_600_000_000, units: [unit].into() };
    image.apply_closure(Uuid::from_u128(0x5eed), 7, &erase.encode().unwrap()).unwrap();
    let cold = cell.storage.import_image(REPLACEMENT, &image, &image.binding([9; 32]), &replacement_realm()).await.unwrap();
    cell.logs.bear(REPLACEMENT, &cold).await.unwrap();
    cell.end(REPLACEMENT).await;

    let head = cell.logs.head(REPLACEMENT).await.unwrap();
    assert!(
        matches!(&head.value, logkeeper_contract::Head::End { root: Some(_), .. }),
        "the replacement ends retaining its imported birth root",
    );
    use crate::pipeline::seat::TerminalRead;
    let ColdRoot::Imported(imported) = cold.decode().unwrap() else { panic!("an imported birth root") };
    for read in [TerminalRead::RetainedOnly, TerminalRead::EndedMember] {
        let mut sealed = cell.storage.reader_state(REPLACEMENT).await.unwrap();
        sealed.seat_lifecycle().open_terminal_reader(cell.logs.observer(REPLACEMENT), head.clone(), read).await.unwrap();
        let held = Arc::clone(sealed.erasure_reader.reading().unwrap().erasures());
        assert!(held.closes_in_memory(&unit), "a sealed reader admits the owed erase under the family mask");
        assert!(!held.unresolved().is_empty(), "no writer of its own ever resolved it");
        assert_eq!(sealed.unresolved_birth_erases(sealed.head().cut().basis.version()).unwrap(), imported.owed, "a root recovered from this history carries the debt");
    }

    let mut broken = head;
    let logkeeper_contract::Head::End { root: Some(bytes), .. } = &mut broken.value else { unreachable!() };
    *bytes = Default::default();
    let mut reader = cell.storage.reader_state(REPLACEMENT).await.unwrap();
    let error = reader.seat_lifecycle().open_terminal_reader(
        cell.logs.observer(REPLACEMENT), broken, TerminalRead::EndedMember,
    ).await.unwrap_err();
    assert_eq!(error.code, rtdb_fold_persisted::errors::ROOT_MALFORMED);
    assert!(reader.seat.opening_root.is_none());
    assert!(reader.seat.register.is_none());
}

const SUCCESSOR: Uuid = Uuid::from_u128(0x423456789abcdef0123456789abcdef0);
const OWED_UNIT: [u8; 32] = [0x0d; 32];

/// An imported database that `owes` the erase of [`OWED_UNIT`] and was recovered without a writer: its Cell, its log, the
/// checkpoint of the recovered root and what that root owes.
async fn recovered_boundary(owes: bool) -> (
    Cell, rtdb_log::DatabaseLog, logkeeper_contract::Checkpoint, Vec<rtdb_keys::family_head::recovery::image::AppliedClosure>,
) {
    let (_source_cell, image, _) = source().await;
    recovered_over(image, OWED_UNIT, owes).await
}

/// [`recovered_boundary`] of a database imported from `image`, which owes the erase of `unit` where `owes`.
async fn recovered_over(mut image: CertifiedImage, unit: [u8; 32], owes: bool) -> (
    Cell, rtdb_log::DatabaseLog, logkeeper_contract::Checkpoint, Vec<rtdb_keys::family_head::recovery::image::AppliedClosure>,
) {
    use logkeeper_contract::{Next, Sealed};

    let cell = partner().await;
    if owes {
        let erase = FamilyEraseEffect { t_e: Timestamp(5), erase_by: Timestamp(50), inflight_micros: 3_600_000_000, units: [unit].into() };
        image.apply_closure(Uuid::from_u128(0x5eed), 7, &erase.encode().unwrap()).unwrap();
    }
    let cold = cell.storage.import_image(REPLACEMENT, &image, &image.binding([9; 32]), &replacement_realm()).await.unwrap();
    let ColdRoot::Imported(imported) = cold.decode().unwrap() else { panic!("an imported birth root") };
    assert_eq!(imported.owed.len(), usize::from(owes));
    cell.logs.bear(REPLACEMENT, &cold).await.unwrap();

    // The seat opens and appends its genesis; only the served open resolves the owed erase.
    let interrupted = cell.writer(REPLACEMENT, 1).await;
    let initial = Arc::clone(interrupted.erasure_reader.reading().unwrap().erasures());
    assert_eq!((initial.closes_in_memory(&unit), initial.unresolved().len()), (owes, usize::from(owes)));
    drop(interrupted);
    let log = cell.logs.database_log(std::sync::Arc::new(cell.logs.handle(1)), REPLACEMENT);
    let version = log.head().await.unwrap().version;
    let next = Next::Hot { checkpoint: None, last_allowed: None };
    let Sealed::Hot { writer, .. } = crate::cell_logs::seal_after_quiet(&log, version, next).await.unwrap()
    else { panic!("a seal to Hot installs a writer") };
    drop(writer);

    let observed = log.observe_head().await.unwrap();
    let recovered = cell.storage.writerless_boundary(log.clone(), &observed).await.unwrap();
    let object = rtdb_fold_persisted::durable_roots::newest_object(cell.store.as_ref(), REPLACEMENT).await.unwrap().unwrap();
    let ColdRoot::Root(root) = object.decode().unwrap() else { panic!("a root of the replacement's own") };
    assert_eq!((object.through, &root.owed), (recovered.through, &imported.owed));
    let reader = cell.storage.recorded_reader_state_at_head(log.clone(), observed.into_head()).await.unwrap();
    let held = Arc::clone(reader.erasure_reader.reading().unwrap().erasures());
    assert_eq!((held.closes_in_memory(&unit), held.unresolved().len()), (owes, usize::from(owes)), "the recovered root masks the debt it owes");
    (cell, log, recovered, root.owed)
}

/// F01-2. The replacement's first writer stops before it resolves the family erase it was born owing, and the segment
/// that replaced its own has no writer. The recovered root hides the unit and still owes the erase, and so does the
/// declared-loss successor born on it. The control was born owing nothing.
#[tokio::test]
async fn a_boundary_recovery_hands_an_unresolved_imported_erase_to_the_loss_successor() {
    for owes in [true, false] {
        let (cell, log, recovered, owed) = recovered_boundary(owes).await;
        restore_unwoken_fork(&cell, &owed, OWED_UNIT).await;

        let (born, _) = cell.storage.reader_state(REPLACEMENT).await.unwrap().forks()
            .fork_lost(&log, &recovered, SUCCESSOR, Timestamp(1_000), None, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]))).await.unwrap();
        assert_eq!(born.decode().unwrap().owed(), owed, "the successor is born owing what the lost database owed");
    }
}

/// The first writer stops after its genesis, and the next one opens its segment with a boundary cut, above which it resolves
/// the erase the database was born owing. The root at the boundary lies below the resolution, so it still owes the erase.
#[tokio::test]
async fn the_boundary_root_of_a_writer_carries_the_erase_it_resolves_above_the_boundary() {
    use rtdb_fold_persisted::durable_roots::{newest_root, root_objects};

    let (_source_cell, mut image, _) = source().await;
    let cell = partner().await;
    let erase = FamilyEraseEffect { t_e: Timestamp(5), erase_by: Timestamp(50), inflight_micros: 3_600_000_000, units: [OWED_UNIT].into() };
    image.apply_closure(Uuid::from_u128(0x5eed), 7, &erase.encode().unwrap()).unwrap();
    let cold = cell.storage.import_image(REPLACEMENT, &image, &image.binding([9; 32]), &replacement_realm()).await.unwrap();
    let ColdRoot::Imported(imported) = cold.decode().unwrap() else { panic!("an imported birth root") };
    cell.logs.bear(REPLACEMENT, &cold).await.unwrap();
    let interrupted = cell.writer(REPLACEMENT, 1).await;
    let boundary = interrupted.state().head;
    drop(interrupted);

    let mut next = cell.writer(REPLACEMENT, 2).await;
    cell.pass_writes_of(&next);
    next.flush_writer().flush().await.unwrap();
    let roots: Vec<_> = root_objects(cell.store.as_ref(), REPLACEMENT).await.unwrap().into_iter()
        .filter_map(|(_, root)| match root.unwrap() { ColdRoot::Root(root) => Some(root), _ => None }).collect();
    let at_boundary = roots.iter().find(|root| root.through == boundary).expect("the boundary cut published its root");
    assert_eq!(at_boundary.owed, imported.owed);

    next.erasure_work().hold_family_closure().await.unwrap();
    assert!(next.erasure_reader.reading().unwrap().erasures().unresolved().is_empty());
    next.apply_transaction(&put(4, 4, "own")).await.unwrap();
    next.flush_writer().flush().await.unwrap().expect("live rows are due");
    let newest = newest_root(cell.store.as_ref(), REPLACEMENT).await.unwrap().unwrap();
    assert!(newest.through > boundary && newest.owed.is_empty(), "a root above the resolution owes nothing");
}

/// An imported database owes the erase of a unit, and one fork is born before it resolves that erase and one after. Then it
/// erases a second unit, whose row stands in the files that both forks read. Neither fork shows an erased row in its own
/// name: not before the parent resolves, not after, and not from its own first root.
///
/// The first fork is born on a root below the resolution and owes the erase. The second is born on the parent's newest root.
/// That one lies above the resolution, so it owes nothing, however far below it the fork is cut. The ledger of the parent
/// closes both units for it.
#[tokio::test]
async fn a_fork_of_an_imported_parent_shows_no_erased_row_whenever_the_parent_resolved() {
    use rtdb_fold_persisted::{durable_roots::put_birth_root, persisted::history::ForkFrom};
    use rtdb_value::unit_digest::UnitDigest;
    use crate::test_support::{CHILD, SIBLING, typed_docs::{self, apply, define, erase, table}};

    const OWED: &[u8] = b"unit/owed";
    const LATER: &[u8] = b"unit/later";
    async fn born(cell: &Cell, child: Uuid, at: u64) -> Vec<rtdb_keys::family_head::recovery::image::AppliedClosure> {
        let terms = rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]));
        let (birth, basis) = cell.storage.reader_state(REPLACEMENT).await.unwrap().forks()
            .fork_cold(child, ForkFrom::Position(at), rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW, terms).await.unwrap();
        put_birth_root(cell.store.as_ref(), child, &birth, None).await.unwrap();
        cell.logs.observer(child).adopt_fork(birth.root.clone(), basis).await.unwrap();
        birth.decode().unwrap().owed().to_vec()
    }

    let source_cell = Cell::new();
    source_cell.create(DATABASE).await;
    let mut writer = source_cell.writer(DATABASE, 1).await;
    apply(&mut writer, DATABASE, 100, define()).await;
    apply(&mut writer, DATABASE, 1, typed_docs::put(b"left", 1, "owed", Some(OWED))).await;
    apply(&mut writer, DATABASE, 2, typed_docs::put(b"left", 2, "later", Some(LATER))).await;
    let last = apply(&mut writer, DATABASE, 3, typed_docs::put(b"left", 3, "kept", None)).await;
    writer.flush_writer().flush().await.unwrap().expect("live rows are due");
    let image = certified(&source_cell, committed_cut(&source_cell).await).await;
    let at = image.binding([9; 32]).cut.basis.position();
    assert!(at >= last.basis.position());

    let (cell, _, _, owed) = recovered_over(image, UnitDigest::of(OWED).0, true).await;
    assert_eq!(born(&cell, SIBLING, at).await, owed, "no writer resolved the erase yet");
    let mut early = cell.reader(SIBLING).await;
    assert_eq!(shown(&early, &table()).await, 2, "before its parent resolves");

    let mut parent = cell.writer(REPLACEMENT, 2).await;
    cell.pass_writes_of(&parent);
    parent.erasure_work().hold_family_closure().await.unwrap();
    assert!(parent.erasure_reader.reading().unwrap().erasures().unresolved().is_empty());
    early.erasure_work().refresh_ledgers_now().await.unwrap();
    assert_eq!(shown(&early, &table()).await, 2, "after its parent resolved");
    cell.pass_writes_of(&parent);
    apply(&mut parent, REPLACEMENT, 4, erase(LATER)).await;
    apply(&mut parent, REPLACEMENT, 5, typed_docs::put(b"left", 5, "the parent's own", None)).await;
    parent.flush_writer().park().await.unwrap();
    drop(early);

    assert!(born(&cell, CHILD, at).await.is_empty(), "the root that it is born on lies above the resolution");
    for child in [SIBLING, CHILD] {
        let reader = cell.reader(child).await;
        let held = Arc::clone(reader.erasure_reader.reading().unwrap().erasures());
        assert!([OWED, LATER].iter().all(|unit| held.closes_in_memory(&UnitDigest::of(unit).0)));
        assert_eq!(shown(&reader, &table()).await, 1, "{child} from birth");
        assert_eq!(stored_puts(&reader, &table()).await, 2,
            "the import wrote no cell of the first unit, and only the mask hides the row of the second");
        drop(reader);

        let mut writer = cell.writer(child, 1).await;
        cell.pass_writes_of(&writer);
        writer.erasure_work().hold_family_closure().await.unwrap();
        apply(&mut writer, child, 6, typed_docs::put(b"left", 6, "own", None)).await;
        assert_eq!(shown(&writer, &table()).await, 2, "{child} seated");
        writer.flush_writer().flush().await.unwrap().expect("live rows are due");
        drop(writer);
        assert_eq!(shown(&cell.reader(child).await, &table()).await, 2, "{child} from its own first root");
    }
}

/// The first writer of a database has woken and committed nothing. No frame and no signed birth states the version line, and
/// a fork at the newest version still finds the position it is at, on the line that the birth root states.
#[tokio::test]
async fn a_fork_point_of_a_woken_database_is_on_the_line_of_its_birth_root() {
    use logkeeper_contract::{Head, Lsn};
    use rtdb_value::coord::Version;
    use crate::{WriterHandle, runtime::{BaseCapabilities, ForkRequest}};

    async fn at(cell: &Cell, database: Uuid, version: Version) -> Result<Lsn> {
        let woken = Arc::new(WriterHandle::new(cell.writer(database, 1).await));
        let runtime = BaseCapabilities::authenticated(woken).await?.open()?;
        let log = cell.logs.observer(database);
        let observed = log.observe_head().await.unwrap();
        assert!(matches!(observed.head.value, Head::Hot { .. }) && observed.birth(&log.db).unwrap().is_none());
        runtime.lifecycle.fork(ForkRequest::Position { log: &log, observed: &observed, version }).await
    }

    let (_source_cell, image, _) = source().await;
    let cell = partner().await;
    let cold = cell.storage.import_image(REPLACEMENT, &image, &image.binding([9; 32]), &replacement_realm()).await.unwrap();
    cell.logs.bear(REPLACEMENT, &cold).await.unwrap();
    let ColdRoot::Imported(imported) = cold.decode().unwrap() else { panic!("an imported birth root") };
    assert!(imported.birth_version() > Version(0));
    assert_eq!(at(&cell, REPLACEMENT, imported.birth_version()).await.unwrap(), Lsn(0));

    let empty = Cell::new();
    empty.create(DATABASE).await;
    assert_eq!(at(&empty, DATABASE, Version(0)).await.unwrap(), Lsn(0), "a new, empty database starts at zero");
}

/// A parked fork of a database whose versions run ahead of its log stands at the version of its root before its first
/// commit, so a read at its head takes in every row of the parent, and its first commit follows that version.
#[tokio::test]
async fn a_fork_of_an_imported_database_reads_every_inherited_row_before_and_after_its_first_commit() {
    use rtdb_fold_persisted::{durable_roots::put_birth_root, persisted::history::ForkFrom};
    use rtdb_value::coord::Version;
    use crate::test_support::CHILD;

    let (_source_cell, image, _) = source().await;
    let cell = partner().await;
    let cold = cell.storage.import_image(REPLACEMENT, &image, &image.binding([9; 32]), &replacement_realm()).await.unwrap();
    cell.logs.bear(REPLACEMENT, &cold).await.unwrap();
    let mut parent = cell.writer(REPLACEMENT, 1).await;
    parent.apply_transaction(&put(4, 3, "own")).await.unwrap();
    let last = parent.head().cut();
    let expected = rows_at(&parent, docs(), last).await;
    parent.flush_writer().park().await.unwrap();

    let terms = rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]));
    let (birth, basis) = cell.storage.reader_state(REPLACEMENT).await.unwrap().forks()
        .fork_cold(CHILD, ForkFrom::Head, rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW, terms).await.unwrap();
    let ColdRoot::Fork(fork) = birth.decode().unwrap() else { panic!("a fork birth") };
    assert!(fork.frontier.0 > fork.at, "the versions of an import run ahead of its log");
    assert!(fork.frontier >= last.basis.version());
    let wrong = ColdImage::of(&ColdRoot::Fork(rtdb_fold_persisted::durable_roots::ForkRoot {
        frontier: Version(fork.frontier.0 + 1), ..fork.clone()
    }), basis.clone()).unwrap();
    assert!(put_birth_root(cell.store.as_ref(), CHILD, &wrong, None).await.is_err(), "the root covers another version");
    put_birth_root(cell.store.as_ref(), CHILD, &birth, None).await.unwrap();
    cell.logs.observer(CHILD).adopt_fork(birth.root.clone(), birth.basis.clone()).await.unwrap();

    let mut unseated = cell.storage.reader_state(CHILD).await.unwrap();
    unseated.forks().load_birth_root().await.unwrap();
    unseated.refresh().await.unwrap();
    assert_eq!(unseated.head().cut().basis.version(), fork.frontier);
    assert_eq!(rows_at(&unseated, docs(), unseated.head().cut()).await, expected, "before its first commit");

    let mut child = cell.writer(CHILD, 1).await;
    assert_eq!(rows_at(&child, docs(), child.head().cut()).await, expected);
    let own = child.apply_transaction(&put(5, 4, "child")).await.unwrap();
    assert!(own.basis.version() > fork.frontier, "no version of the child names a row of its parent");
    assert_eq!(rows_at(&child, docs(), child.head().cut()).await.len(), expected.len() + 1);
}

async fn restore_unwoken_fork(
    cell: &Cell, owed: &[rtdb_keys::family_head::recovery::image::AppliedClosure], unit: [u8; 32],
) {
    use logkeeper_contract::{Next, SealEnvelope, Sealed};
    use rtdb_fold_persisted::{durable_roots::put_birth_root, persisted::history::ForkFrom};
    use rtdb_history::lineage::restore::RestoreScopeChange;
    use rtdb_value::coord::TerminalCut;
    use crate::recovery::Won;
    use crate::test_support::CHILD;

    let owes = !owed.is_empty();
    let (image, basis) = cell.storage.reader_state(REPLACEMENT).await.unwrap()
        .forks().fork_cold(CHILD, ForkFrom::Head, rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]))).await.unwrap();
    assert_eq!(image.decode().unwrap().owed(), owed);
    if owes {
        let ColdRoot::Fork(mut changed) = image.decode().unwrap() else { panic!("a fork root") };
        changed.owed.clear();
        let stripped = ColdImage::of(&ColdRoot::Fork(changed), basis.clone()).unwrap();
        assert!(put_birth_root(cell.store.as_ref(), CHILD, &stripped, None).await.is_err());
    }
    put_birth_root(cell.store.as_ref(), CHILD, &image, None).await.unwrap();
    let child = cell.logs.scoped_log(1, CHILD);
    let born = child.adopt_fork(image.root.clone(), basis).await.unwrap();

    let mut unseated = cell.storage.reader_state(CHILD).await.unwrap();
    unseated.forks().load_birth_root().await.unwrap();
    unseated.refresh().await.unwrap();
    assert_eq!(unseated.erasure_reader.reading().unwrap().erasures().closes_in_memory(&unit), owes, "a read of the parked birth root masks the debt");
    let inherited = unseated.head().meta.inherited_birth_version().unwrap();

    let scope = RestoreScopeChange {
        database: CHILD.into_bytes(), retry_digest: [8; 32], kept_database: None,
        predecessor_epoch: child.observe_head().await.unwrap().writer_epoch.0, successor_epoch: born.version.0 + 1,
        pool: child.db.pool.name.as_str().into(), cell: child.db.cell.as_str().into(), cut_time_micros: None, proof: None,
    };
    let to = TerminalCut { position: inherited.0, time_micros: None };
    let mut restorer = cell.storage.reader_state(CHILD).await.unwrap();
    let (head, rewind) = restorer.forks().restore_cold_cut(&child, to, born.version, scope, Some(11), None).await.unwrap();
    assert!(rewind.is_none(), "the restore stamped the head");
    let restored = ColdImage::of_cold_head(&head.value).unwrap();
    let ColdRoot::Root(root) = restored.decode().unwrap() else { panic!("a root of its own") };
    assert_eq!(root.owed, owed, "no writer resolved the erase, so the restored root still owes it");

    let mut unseated = cell.storage.reader_state(CHILD).await.unwrap();
    unseated.forks().load_newest_root().await.unwrap();
    unseated.refresh().await.unwrap();
    let held = Arc::clone(unseated.erasure_reader.reading().unwrap().erasures());
    assert_eq!((held.closes_in_memory(&unit), held.unresolved().len()), (owes, usize::from(owes)));

    let next = Next::Hot { checkpoint: None, last_allowed: None };
    let Sealed::Hot { head: seated, writer } = child.heads().seal(SealEnvelope::new(&child.db, head.version, next)).await.unwrap()
    else { panic!("a seal to Hot installs a writer") };
    let mut woken = cell.storage.writer_state(CHILD).await.unwrap();
    woken.seat_lifecycle().open_writer(Won {
        log: child, writer, version: seated.version, root: restored, tail: Vec::new(),
    }).await.unwrap();
    woken.erasure_work().hold_family_closure().await.unwrap();
    let held = Arc::clone(woken.erasure_reader.reading().unwrap().erasures());
    assert_eq!((held.closes_in_memory(&unit), held.unresolved().len()), (owes, 0), "its first writer resolves the erase it was born owing");
    let through = woken.head().cut().basis.version();
    for debt in owed {
        let resolved = held.first_resolution(debt.issuer.into_bytes(), debt.position).unwrap();
        assert!(inherited < resolved && resolved <= through);
    }
}

/// P6-07 (unrun). A replacement acknowledges an erase and is lost before it flushes, and so is its successor. The erase
/// hides the row from each successor before anything is rewritten, and from a fork of the last one. Control: the same
/// chain without the erase serves the row, and either way the row nobody erased stays.
#[tokio::test]
async fn an_erase_of_a_lost_replacement_reaches_every_unflushed_successor_and_its_fork() {
    use rtdb_fold_persisted::{durable_roots::{put_birth_root, put_unflushed_loss_successor}, persisted::history::ForkFrom};

    async fn visible(database: &WriterCore) -> usize { shown(database, &docs()).await }
    let ancestry = |database: &WriterCore| database.head().meta.ancestors().iter()
        .map(|ancestor| (Uuid::from_bytes(ancestor.database_id), ancestor.forked_at)).collect::<Vec<_>>();
    let [first, second, fork] = [0x4001, 0x4002, 0x4003].map(Uuid::from_u128);

    for erased in [true, false] {
        let (_source_cell, image, _) = source().await;
        let cell = partner().await;
        let cold = cell.storage.import_image(REPLACEMENT, &image, &image.binding([9; 32]), &replacement_realm()).await.unwrap();
        let ColdRoot::Imported(imported) = cold.decode().unwrap() else { panic!("an imported birth root") };
        let at = imported.birth_version().0;
        cell.logs.bear(REPLACEMENT, &cold).await.unwrap();
        let mut lost = cell.writer(REPLACEMENT, 1).await;
        if erased {
            let erase = RowEffect::Erase { table: docs(), ids: vec![EntityId::Integer(1)], permit_digest: None };
            cell.erase(&mut lost, &GuardedWrite { then: Effects::from(erase), ..put(4, 1, "") }).await.unwrap();
        }
        drop(lost);

        let mut chain = vec![(REPLACEMENT, at)];
        for successor in [first, second] {
            let predecessor = chain[0].0;
            let witnessed = cell.logs.keeper_time(predecessor).witness().await.unwrap();
            let (born, _) = put_unflushed_loss_successor(cell.store.as_ref(), predecessor, successor, witnessed, None).await.unwrap();
            cell.logs.bear(successor, &born).await.unwrap();
            let mut writer = cell.writer(successor, 1).await;
            writer.erasure_work().refresh_ledgers_now().await.unwrap();
            assert_eq!(ancestry(&writer), chain, "each lost database shares the line through the certified cut");
            assert_eq!(visible(&writer).await, if erased { 1 } else { 2 }, "{successor} erased: {erased}");
            chain.insert(0, (successor, at));
        }

        let mut writer = cell.writer(second, 1).await;
        writer.apply_transaction(&put(5, 3, "own")).await.unwrap();
        assert_eq!(visible(&writer).await, if erased { 2 } else { 3 });
        let picked = writer.forks().fork_root(fork, ForkFrom::Head).await.unwrap();
        let birth = writer.forks().shared_birth(fork, &picked, rtdb_fold_persisted::meta::DEFAULT_HISTORY_WINDOW, None, rtdb_history::lineage::BirthStatement::new([0x5a; 32]).unwrap().over(rtdb_history::lineage::Audience::Closed, rtdb_history::lineage::AudienceSalt::new([0x5c; 32]))).await.unwrap();
        put_birth_root(cell.store.as_ref(), fork, &birth, None).await.unwrap();
        cell.logs.observer(fork).adopt_fork(birth.root.clone(), birth.basis.clone()).await.unwrap();
        let mut forked = cell.writer(fork, 1).await;
        forked.erasure_work().refresh_ledgers_now().await.unwrap();
        assert_eq!(ancestry(&forked)[1..], chain[1..], "the fork reads the imported files through the same losses");
        assert_eq!(visible(&forked).await, if erased { 2 } else { 3 });
    }
}

/// A replacement is lost before it cut a root of its own, once after a writer opened on it and once before any did. The
/// loss finds its birth as the durable point, and its imported files stay until the successor that reads them has a root.
#[tokio::test]
async fn a_lost_replacement_without_a_root_keeps_its_files_for_the_successor_that_reads_them() {
    use logkeeper_contract::{DurablePoint, Next, SealEnvelope, Sealed};
    use rtdb_erasure::{LossReleaseRefusal, Reclamation};
    use rtdb_fold_persisted::durable_roots::{durable_point, put_unflushed_loss_successor};
    use rtdb_reclaim_ledger::collection::CollectionRecords;
    use crate::test_support::CHILD;

    for opened in [true, false] {
        let (_source_cell, image, _) = source().await;
        let cell = partner().await;
        let store = cell.store.as_ref();
        let records = CollectionRecords::new(store);
        let cold = cell.storage.import_image(REPLACEMENT, &image, &image.binding([9; 32]), &replacement_realm()).await.unwrap();
        cell.logs.bear(REPLACEMENT, &cold).await.unwrap();
        if opened {
            drop(cell.writer(REPLACEMENT, 1).await);
        } else {
            let log = cell.logs.observer(REPLACEMENT);
            let version = log.head().await.unwrap().version;
            let next = Next::Hot { checkpoint: None, last_allowed: None };
            let sealed = log.heads().seal(SealEnvelope::new(&log.db, version, next)).await.unwrap();
            assert!(matches!(sealed, Sealed::Hot { .. }));
        }
        assert_eq!(records.read_root_register(REPLACEMENT).await.unwrap().is_some(), opened);
        let (point, _) = durable_point(store, REPLACEMENT).await.unwrap().unwrap();
        assert!(matches!(point, DurablePoint::Empty), "no root object stands for the imported catalog");

        let witnessed = cell.logs.keeper_time(REPLACEMENT).witness().await.unwrap();
        let (born, _) = put_unflushed_loss_successor(store, REPLACEMENT, CHILD, witnessed, None).await.unwrap();
        cell.logs.bear(CHILD, &born).await.unwrap();
        let lost = cell.logs.declare_loss(REPLACEMENT, CHILD, 0).await.unwrap();
        drop(cell.writer(CHILD, 1).await);
        assert!(records.has_registered_root(CHILD).await.unwrap() && !records.has_published_root(CHILD).await.unwrap());

        let release = async || Reclamation::over(&cell.passes, cell.keeper_time(REPLACEMENT))
            .with_retirement(&cell.key_retirement).release_lost(lost).await;
        assert_eq!(release().await.unwrap_err(),
            LossReleaseRefusal::Await(rtdb_reclaim::AwaitReason::SuccessorUnrooted { successor: CHILD }));
        let mut successor = cell.writer(CHILD, 1).await;
        let inherited = rows_at(&successor, docs(), successor.head().cut()).await;
        assert_eq!(inherited.len(), 2, "the successor reads the imported rows");

        successor.apply_transaction(&put(4, 4, "own")).await.unwrap();
        successor.flush_writer().flush().await.unwrap().expect("live rows are due");
        assert!(records.has_published_root(CHILD).await.unwrap());
        release().await.unwrap();
        drop(successor);
        let reopened = cell.writer(CHILD, 2).await;
        assert_eq!(rows_at(&reopened, docs(), reopened.head().cut()).await.len(), 3);
    }
}

/// P6-07 (unrun). A replacement restores to the certified cut it was born at, and a later writer replays that marker. The
/// receipt of a parked restore to the same floor is judged in `rtdb_tx::restore_proof`.
#[tokio::test]
async fn a_replacement_restores_to_its_certified_cut_and_replays_it() {
    let (_source_cell, image, _) = source().await;
    let cell = partner().await;
    let cold = cell.storage.import_image(REPLACEMENT, &image, &image.binding([9; 32]), &replacement_realm()).await.unwrap();
    cell.logs.bear(REPLACEMENT, &cold).await.unwrap();
    let mut replacement = cell.writer(REPLACEMENT, 1).await;
    let born = rows_at(&replacement, docs(), replacement.head().cut()).await;
    let cut = replacement.head().cut().system_time;
    let own = replacement.apply_transaction(&put(4, 4, "own")).await.unwrap();
    cell.reach(own.system_time.0 + 1_000);
    replacement.forks().restore_to(cut).await.unwrap();
    assert_eq!(rows_at(&replacement, docs(), replacement.head().cut()).await, born);
    drop(replacement);
    let reopened = cell.writer(REPLACEMENT, 1).await;
    assert_eq!(rows_at(&reopened, docs(), reopened.head().cut()).await, born);
}

/// The birth root retires like any other, and then nothing shows at which version the replacement's own line began.
#[tokio::test]
async fn a_replacement_whose_birth_root_retired_enters_its_erases_and_opens_again() {
    let (_source_cell, image, _) = source().await;
    let cell = partner().await;
    let cold = cell.storage.import_image(REPLACEMENT, &image, &image.binding([9; 32]), &replacement_realm()).await.unwrap();
    cell.logs.bear(REPLACEMENT, &cold).await.unwrap();
    let mut writer = cell.writer(REPLACEMENT, 1).await;
    writer.apply_transaction(&put(4, 4, "own")).await.unwrap();
    writer.flush_writer().flush().await.unwrap().expect("live rows are due");
    cell.lose(rtdb_fold_persisted::durable_roots::birth_object_path(REPLACEMENT).unwrap().key()).await;
    let erase = RowEffect::Erase { table: docs(), ids: vec![EntityId::Integer(1)], permit_digest: None };
    cell.erase(&mut writer, &GuardedWrite { then: Effects::from(erase), ..put(5, 1, "") }).await.unwrap();
    writer.flush_writer().flush().await.unwrap();
    drop(writer);
    cell.writer(REPLACEMENT, 2).await;
}

#[tokio::test]
async fn the_imported_restore_floor_needs_the_committed_birth_object() {
    let (_source_cell, image, _) = source().await;
    let cell = partner().await;
    let cold = cell.storage.import_image(REPLACEMENT, &image, &image.binding([9; 32]), &replacement_realm()).await.unwrap();
    cell.logs.bear(REPLACEMENT, &cold).await.unwrap();
    let writer = cell.writer(REPLACEMENT, 1).await;
    let log = cell.logs.observer(REPLACEMENT);
    let observed = log.observe_head().await.unwrap();
    let (floor, _) = writer.fork_history().restore_floor(&log, &observed).await.unwrap();
    assert_eq!(floor.position, image.cut().1.basis.version().0);
    let path = rtdb_fold_persisted::durable_roots::birth_object_path(REPLACEMENT).unwrap();
    cell.lose(path.key()).await;
    let error = writer.fork_history().restore_floor(&log, &observed).await.unwrap_err();
    assert_eq!(error.code.name, crate::BIRTH_EVIDENCE_MISSING);
}
