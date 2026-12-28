//! The builds of a database's intrinsic entity history, one for each live trie, and the records that a trie outgrew.
//! `jobs/domain.rs` offers and runs them as jobs.

#[path = "derived_lane_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod derived_lane_step;

use rtdb_unit_store::unit_store::UnitStore;
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
};

use rtdb_budget::memory::MemoryBudget;
use rtdb_format_keys::table_keys::{BUILT_IN_ARTEFACT_ORDINAL, TrieKey};
use rtdb_fold_persisted::{PartitionValue, persisted::{data_told, metadata_told}};
use rtdb_catalog::{
    Decision, Retirement,
    derived::{
        DerivedPublisher, StagedDerived,
        entity_history::{DESCRIPTOR as ENTITY_HISTORY_DESCRIPTOR, EntityHistoryBuilder},
    },
    io::{publish_derived_file, read_event_page},
};
use rtdb_format::entity_history as history_format;
use rtdb_format_keys::derived::{BuildId, DerivedOrigin, OwnerView};
use rtdb_schema_vocab::index_declaration::KindId;
use rtdb_format::trie::proto::ArtefactRecord;
use rtdb_scratch::{ScratchFile, ScratchRegion};
use rtdb_unit_store::{HeldView, ReadContext};
use {rtdb_value::error::Result, rtdb_storage_encoding::id::TableRef};
use bijection_effects::{Monotonic, run_offloaded};
use tokio_util::sync::CancellationToken;

use crate::{
    SnapshotSource,
    merge::{PrimaryData, RETAINED_INPUT_METADATA_BYTES, open_metadata, primary_data_budget},
};

/// One intrinsic entity-history build for a live trie under its admitted owner view.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DerivedJob {
    pub table: TableRef,
    pub trie: TrieKey,
    pub owner_view: OwnerView,
}

/// Plans one intrinsic entity-history build for each live trie without a covering record.
pub fn plan_derived_jobs(snapshot: &PartitionValue) -> Vec<DerivedJob> {
    let catalog = snapshot.trie_catalog();
    snapshot.table_catalog().entries().flat_map(|entry| {
        catalog.current_tries(&entry.table).into_iter()
            .filter(|trie| derived_lane_step::needs_build(trie.covers_derived(
                ENTITY_HISTORY_DESCRIPTOR.id, DerivedOrigin::Intrinsic, ENTITY_HISTORY_DESCRIPTOR.format,
            )))
            .map(|trie| DerivedJob { table: entry.table.clone(), trie: trie.key.clone(), owner_view: trie.owner_view() })
    }).collect()
}

/// Retires superseded intrinsic records and the retired SQL pack kinds.
pub fn uncovered_records(snapshot: &PartitionValue) -> BTreeMap<TableRef, Vec<Retirement>> {
    let mut retirements: BTreeMap<TableRef, BTreeSet<Retirement>> = BTreeMap::new();
    for entry in snapshot.table_catalog().entries() {
        for trie in snapshot.trie_catalog().iter_tries(&entry.table) {
            let resolved_view = trie.owner_view();
            for (record, object) in trie.derived_files() {
                if !should_retire(record, &resolved_view) { continue; }
                retirements.entry(entry.table.clone()).or_default().insert(Retirement::File(object.name));
            }
        }
    }
    retirements.into_iter().map(|(table, set)| (table, set.into_iter().collect())).collect()
}

fn should_retire(record: &ArtefactRecord, view: &OwnerView) -> bool {
    let Ok(kind) = record.kind().parse::<KindId>() else { return false };
    if kind != ENTITY_HISTORY_DESCRIPTOR.id {
        return rtdb_fold_persisted::index::sql::maintained_kind(&kind);
    }
    derived_lane_step::retire_history(
        record.typed_format_generation().map(|format| format.get()), ENTITY_HISTORY_DESCRIPTOR.format.get(),
        &record.typed_owner_view() == view, record.definition_ordinal(), BUILT_IN_ARTEFACT_ORDINAL,
    )
}

async fn stage_owner_history(
    job: &DerivedJob,
    snapshot: &PartitionValue,
    store: &Arc<UnitStore>,
    memory: &Arc<MemoryBudget>,
    monotonic: &Arc<dyn Monotonic>,
    scratch_dir: &std::path::Path,
    cancellation: &CancellationToken,
) -> Result<(ScratchFile, Vec<u8>)> {
    let entry = snapshot.table_catalog().require_entry(&job.table)?;
    let trie_key = &job.trie;
    let owner_digest = history_format::owner(&entry.slug, trie_key);
    let catalog_entry = snapshot.trie_catalog().trie(&job.table, trie_key)
        .ok_or_else(|| crate::invalid("The intrinsic history job's trie is absent from its capture"))?;
    let key = catalog_entry.data_key();
    let of_data = |error| data_told(store, &key, error);
    let expected = catalog_entry.data_object();
    if let Some(expected) = &expected {
        store.prefetch_sealed(&key, expected).await.map_err(|error| of_data(error.into()))?;
    }
    let size = match expected.and_then(|expected| expected.length) {
        Some(length) => length,
        None => store.head(&key).await?.size,
    };
    let metadata_key = catalog_entry.metadata_key();
    let metadata_size = match catalog_entry.metadata_file_size {
        Some(length) => length,
        None => store.head(&metadata_key).await?.size,
    };
    // There is at most one plaintext copy of each input. Leave room for scratch sealing and its block framing.
    let scratch_limit = derived_lane_step::scratch_limit(size, metadata_size);
    let spill = ScratchRegion::in_directory(store.keys().entropy().as_ref(), scratch_dir, scratch_limit).map_err(crate::invalid)?;
    let metadata_object = catalog_entry.metadata_object()
        .ok_or_else(|| crate::invalid("The intrinsic history job's metadata object records no digest"))?;
    let metadata = open_metadata(
        store, &metadata_key, &metadata_object, &spill, metadata_size, memory,
        &memory.scope_with_limit(derived_lane_step::metadata_budget(RETAINED_INPUT_METADATA_BYTES, memory.limit_bytes())), cancellation, None,
    ).await.map_err(|error| metadata_told(store, &metadata_key, error))?;
    let input = PrimaryData::cached(
        store, &key, expected.as_ref(), &spill, size,
        memory, &primary_data_budget(memory), cancellation, monotonic,
    ).await.map_err(of_data)?;
    let mem = Arc::clone(memory);
    let token = cancellation.clone();
    let parent = scratch_dir.to_owned();
    let entropy = Arc::clone(store.keys().entropy());
    let work = move || {
        input.read(&mem, &token, |mut input| {
            input.hold_to(&metadata, &mem)?;
            write_history(entropy.as_ref(), &parent, &mut input.reader, owner_digest, &mem, &token)
        })
    };
    // All that the build reads is the data file.
    run_offloaded(monotonic.as_ref(), work).await.map_err(of_data)
}

fn write_history(
    entropy: &dyn bijection_effects::Entropy,
    parent: &std::path::Path,
    reader: &mut rtdb_format::EventFile,
    owner: [u8; 32],
    memory: &Arc<MemoryBudget>,
    token: &CancellationToken,
) -> Result<(ScratchFile, Vec<u8>)> {
    let pages = (0..reader.page_count()).map(|page| {
        if token.is_cancelled() { return Err(crate::closed()); }
        let number = u32::try_from(page).map_err(crate::invalid)?;
        Ok((number, read_event_page(reader, page, memory)?))
    });
    let output = ScratchRegion::new(entropy, parent, u64::MAX).and_then(|region| region.create()).map_err(crate::invalid)?;
    let (output, receipt) = EntityHistoryBuilder.build(output, owner, pages, memory)?;
    let file = output.finish().map_err(crate::invalid)?;
    if token.is_cancelled() { return Err(crate::closed()); }
    Ok((file, receipt.encode()))
}

/// Builds intrinsic history and publishes through the same pinned owner view.
///
/// Publishes only while `over` still matches the database's resolved view of the owner (X8''', X8''''); a build whose
/// view was superseded meanwhile publishes nothing and answers `None`. The catalog's decision on the publication is
/// returned, so the caller decides which outcomes it accepts.
pub async fn build_derived_job(
    job: &DerivedJob,
    snapshots: &dyn SnapshotSource,
    publisher: &dyn DerivedPublisher,
    store: Arc<UnitStore>,
    memory: Arc<MemoryBudget>,
    monotonic: &Arc<dyn Monotonic>,
    scratch_dir: &std::path::Path,
    cancellation: &CancellationToken,
) -> Result<Option<Decision>> {
    let snapshot = snapshots.snapshot();
    let base = snapshot.head()?.catalog().at();
    let entry = snapshot.table_catalog().require_entry(&job.table)?.clone();
    let view = HeldView::new(snapshot.clone());
    let read_ctx = ReadContext::foreground().with_held_view(view);
    let store = Arc::new(store.with_read_context(&read_ctx));
    let (file, receipt) = stage_owner_history(job, &snapshot, &store, &memory, monotonic, scratch_dir, cancellation).await?;
    if rtdb_buggify::buggify!("maintenance.derived.yield_before_publish", 150_000) {
        monotonic.yield_now().await;
    }

    // Publish only while `over` still matches this database's resolved view of the owner (X8''', X8'''').
    let current = snapshots.snapshot();
    let still_matches_view = current.trie_catalog().trie(&job.table, &job.trie)
        .map(|trie| trie.owner_view() == job.owner_view);
    if !derived_lane_step::can_publish(still_matches_view) {
        return Ok(None);
    }

    let descriptor = ENTITY_HISTORY_DESCRIPTOR;
    let build_id = BuildId::from_bytes(rtdb_effects::entropy::uuid_from(store.keys().entropy().as_ref()).map_err(|_| rtdb_value::errors::entropy_failed())?);
    let record = ArtefactRecord {
        kind: Some(descriptor.id.to_string()),
        definition_ordinal: Some(BUILT_IN_ARTEFACT_ORDINAL),
        encoding: Some(descriptor.format.to_string()),
        definition_version: Some(derived_lane_step::definition_version(descriptor.format.get())),
        stats: Some(receipt),
        file_size: Some(i64::try_from(file.len()).map_err(crate::invalid)?),
        build_id: Some(build_id.as_bytes().to_vec()),
        owner_view: job.owner_view.as_wire().map(str::to_owned),
        format_generation: Some(descriptor.format.get()),
        read_pattern: Some(derived_lane_step::read_pattern()),
        scope: Some(rtdb_format::trie::proto::ArtefactScope::Trie as i32),
        ..Default::default()
    };
    publish_derived_file(
        store.as_ref(),
        publisher,
        snapshot.trie_catalog().as_ref(),
        &entry,
        base,
        &job.trie,
        StagedDerived { file, record },
    ).await.map(Some)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_catalog::{CatalogTrie, TableCatalog, TrieCatalog};
    use rtdb_format::trie::TrieConfig;
    use rtdb_schema_vocab::index_declaration::IndexDeclaration;
    use rtdb_catalog::proto::publication;
    use rtdb_storage_encoding::object::PhysicalObjectName;

    #[test]
    fn maintenance_keeps_intrinsic_history_and_retires_pack_of_still_active_sql_index() {
        let table = TableRef::new("public", "docs");
        let kind = KindId::literal("search");
        let tables = TableCatalog::default()
            .with_seeded_table(table.clone(), Vec::new()).unwrap()
            .with_index_declaration(IndexDeclaration {
                table: table.clone(), name: "body".into(), kind: kind.clone(),
                columns: vec!["body".into()], partition_columns: Vec::new(), generation: 5, spec: Vec::new(),
            }).unwrap();
        let covered: TrieKey = "l01-rc-b00".parse().unwrap();
        let uncovered: TrieKey = "l01-rc-b01".parse().unwrap();
        let producer: PhysicalObjectName = "~objects/00000000000040008000000000000001/00".parse().unwrap();
        let name = |sequence| PhysicalObjectName { sequence, ..producer }.history_name();
        let object = |sequence| Some(publication::PhysicalObject {
            name: Some(name(sequence).into()), length: Some(100), ..Default::default()
        });
        let live = |key: &TrieKey, sequence, artefacts| CatalogTrie::published(&publication::File {
            data: object(sequence), metadata: object(sequence + 1), trie_key: Some(key.to_string()),
            artefacts, ..Default::default()
        }).unwrap();
        let derived = |sequence, record| publication::DerivedFile {
            object: object(sequence), metadata: Some(record), planned: None,
        };
        let intrinsic = ArtefactRecord {
            kind: Some(ENTITY_HISTORY_DESCRIPTOR.id.to_string()),
            definition_ordinal: Some(BUILT_IN_ARTEFACT_ORDINAL),
            encoding: Some(ENTITY_HISTORY_DESCRIPTOR.format.to_string()),
            definition_version: Some(i64::from(ENTITY_HISTORY_DESCRIPTOR.format.get())),
            format_generation: Some(ENTITY_HISTORY_DESCRIPTOR.format.get()),
            scope: Some(rtdb_format::trie::proto::ArtefactScope::Trie as i32),
            ..Default::default()
        };
        let pack = ArtefactRecord {
            kind: Some(kind.to_string()), definition_ordinal: Some(5), encoding: Some("17".into()),
            definition_version: Some(5), format_generation: Some(17), ..Default::default()
        };
        let stale_intrinsic = ArtefactRecord { owner_view: Some("previous-view".into()), ..intrinsic.clone() };
        let covered_trie = live(&covered, 1, vec![derived(3, intrinsic)]);
        let uncovered_trie = live(&uncovered, 4, vec![derived(6, pack.clone()), derived(7, stale_intrinsic), derived(8, pack)]);
        let catalog = TrieCatalog::default()
            .with_live_tries(table.clone(), [covered_trie, uncovered_trie]).unwrap();
        let value = PartitionValue::loaded(catalog, tables, None, TrieConfig::default(), rtdb_keys::memory::lineage_keys());
        let jobs = plan_derived_jobs(&value);
        assert_eq!(jobs.len(), 1);
        assert_eq!(jobs[0].trie, uncovered);
        let retirements = uncovered_records(&value);
        assert_eq!(retirements[&table].iter().cloned().collect::<BTreeSet<_>>(),
            BTreeSet::from([Retirement::File(name(6)), Retirement::File(name(7)), Retirement::File(name(8))]));
    }
}
