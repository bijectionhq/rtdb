use std::{collections::BTreeMap, env, fmt::Write, fs, path::PathBuf};

use prost::Message;
use prost_types::{FileDescriptorProto, FileDescriptorSet};
use sha2::{Digest, Sha256};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut config = prost_build::Config::new();
    config.protoc_executable(protoc_bin_vendored::protoc_bin_path()?);
    println!("cargo:rerun-if-changed=proto");
    let contract = imported("rtdb-tx-contract")?;
    config.extern_path(".rtdb.tx", "::rtdb_tx_contract::proto");
    // A catalog publication embeds rtdb-format's trie schema (artefact records, trie metadata, run index, published
    // object identity); rtdb-format compiles its Rust types, and the family's identity is derived over its descriptor.
    config.extern_path(".rtdb.format.trie", "::rtdb_format::trie::proto");
    config.extern_path(".rtdb.fold.catalog", "::rtdb_catalog::proto");
    // Reserved family: rtdb.fold.FounderRevisionFloor (founder = 1, revision = 2, body_sha256 = 3).
    let families = [
        ("HISTORY_PIN", "retention.proto", "HistoryPin"),
        ("HISTORY_PIN_RELEASED", "retention.proto", "HistoryPinReleased"),
        ("HISTORY_PIN_REQUEST_REFUSED", "retention.proto", "HistoryPinRequestRefused"),
        ("HISTORY_PIN_REJECTED", "pin_rejection.proto", "HistoryPinRejected"),
        ("HISTORY_WINDOW", "retention.proto", "HistoryWindow"),
        ("HISTORY_FLOOR_RAISED", "retention.proto", "HistoryFloorRaised"),
        ("PUNCTURED", "erasure.proto", "Punctured"),
        ("LINEAGE_MASK", "erasure.proto", "LineageMask"),
        ("CENSUS_SNAPSHOT", "census.proto", "CensusSnapshot"),
        ("CENSUS_FOLD_SNAPSHOT", "census.proto", "CensusFoldSnapshot"),
        ("LIVE_ROWS_SNAPSHOT", "census.proto", "LiveRowsSnapshot"),
        ("CATALOG_PUBLISH", "catalog.proto", "CatalogPublish"),
        ("ROOT_COVERED", "catalog.proto", "RootCovered"),
        ("ROOT_PUBLISH", "catalog.proto", "RootPublish"),
        ("REMOVED", "catalog.proto", "Removed"),
        ("FLUSH_CUT", "catalog.proto", "FlushCut"),
        ("SKETCHES_DROPPED", "catalog.proto", "SketchesDropped"),
        ("TX_BATCH", "rows.proto", "TxBatch"),
        ("ROW_ADDRESSES", "addresses.proto", "RowAddresses"),
        ("ROW_ADDRESS_HISTORY", "address_history.proto", "RowAddressHistory"),
        ("HEAD_CUT_SNAPSHOT", "registers.proto", "HeadCutSnapshot"),
        ("HEAD_WITNESS_SNAPSHOT", "registers.proto", "HeadWitnessSnapshot"),
        ("LINEAGE_SNAPSHOT", "registers.proto", "LineageSnapshot"),
        ("DEFINITIONS_SNAPSHOT", "registers.proto", "DefinitionsSnapshot"),
        ("RETENTION_SNAPSHOT", "registers.proto", "RetentionSnapshot"),
        ("ERASURE_SNAPSHOT", "registers.proto", "ErasureSnapshot"),
        ("GROUPED_EXPIRY_CARRIES", "expiry_carries.proto", "GroupedExpiryCarries"),
        ("TEXT_EPOCHS_SNAPSHOT", "text_epochs.proto", "TextEpochsSnapshot"),
        ("TEXT_ERASE_CORRECTIONS", "text_erase.proto", "TextEraseCorrections"),
        ("TEXT_WRITE_UPDATES", "text_writes.proto", "TextWriteUpdates"),
        ("CATALOG_HEAD_SNAPSHOT", "registers.proto", "CatalogHeadSnapshot"),
        ("DEDICATED_TURN_SNAPSHOT", "dedicated_turns.proto", "DedicatedTurnSnapshot"),
        ("TABLE_DEFINITIONS", "edits.proto", "TableDefinitions"),
        ("SCOPED_HOLD_EDIT", "edits.proto", "ScopedHoldEdit"),
        ("STAGING_ROOT", "staging.proto", "StagingRoot"),
        ("STAGING_ROOT_EDIT", "staging.proto", "StagingRootEdit"),
        ("TEXT_SAMPLE_PUBLISHED", "text_sample.proto", "TextSamplePublished"),
        ("GLOBAL_GENERATIONS", "global_generations.proto", "GlobalGenerations"),
        ("EDEP_HEAD_RESTORE", "edep_restore.proto", "EdepHeadRestore"),
        ("CUSTODY_EDEP", "custody_edep.proto", "CustodyEdep"),
        ("CUSTODY_EDEP_HISTORY", "custody_edep.proto", "CustodyEdepHistory"),
        ("SET_GLOBALS", "global_generations.proto", "SetGlobals"),
        ("OWNER_COUNTER_EDIT", "owner_counters.proto", "OwnerCounterEdit"),
        ("OWNER_COUNTER_SNAPSHOT", "owner_counters.proto", "OwnerCounterSnapshot"),
        ("PRINCIPAL_REVOCATION_CHECKPOINT", "principal_revocations.proto", "PrincipalRevocationCheckpoint"),
        ("FENCE_FLOORS", "fence_floors.proto", "FenceFloors"),
        ("FENCE_EDITS", "fence_edits.proto", "FenceEdits"),
        ("FENCES_ENROLLED", "fences_enrolled.proto", "FencesEnrolled"),
        ("TABLE_VERSIONS", "table_versions.proto", "TableVersionHistory"),
        ("DECIDED_THROUGH", "decided_through.proto", "DecidedThrough"),
        ("INDEX_ROWS", "index_rows.proto", "IndexRows"),
        ("COLD_ARCHIVE_INDEX", "cold_archive.proto", "ColdArchiveIndex"),
        ("INSTANT_SERIES_MANIFEST", "instant_series.proto", "InstantSeriesManifest"),
        ("INSTANT_SERIES_DELTA", "instant_series.proto", "InstantSeriesDelta"),
    ];
    let paths = ["retention.proto", "pin_rejection.proto", "erasure.proto", "census.proto", "catalog.proto", "rows.proto", "registers.proto", "dedicated_turns.proto", "edits.proto", "text_epochs.proto", "text_erase.proto", "text_writes.proto", "staging.proto", "addresses.proto", "address_history.proto", "text_sample.proto", "expiry_carries.proto", "global_generations.proto", "owner_counters.proto", "custody_edep.proto", "edep_restore.proto", "fence_floors.proto", "fence_edits.proto", "fences_enrolled.proto", "principal_revocations.proto", "table_versions.proto", "decided_through.proto", "index_rows.proto", "cold_archive.proto", "instant_series.proto"]
        .map(|file| match file {
            "fence_floors.proto" | "fence_edits.proto" => contract.join(file),
            _ => PathBuf::from("proto").join(file),
        });
    let descriptors = config.load_fds(&paths, &["proto".into(), contract, imported("rtdb-format")?, imported("rtdb-catalog")?])?;
    let mut schemas = String::new();
    for (symbol, path, message) in families {
        let mut files = BTreeMap::new();
        include_dependencies(&descriptors, path, &mut files)?;
        let file = &files[path];
        let message = file.message_type.iter().find(|ty| ty.name() == message).ok_or("family message is absent")?;
        let name = format!("{}.{}", file.package(), message.name());
        let canonical = FileDescriptorSet { file: files.into_values().collect() };
        let id: [u8; 32] = Sha256::digest(canonical.encode_to_vec()).into();
        writeln!(schemas, "pub const {symbol}_NAME: &str = {name:?};")?;
        writeln!(schemas, "pub const {symbol}_ID: rtdb_storage_encoding::schema::SchemaId = rtdb_storage_encoding::schema::SchemaId({id:?});")?;
    }
    fs::write(PathBuf::from(env::var_os("OUT_DIR").ok_or("OUT_DIR is absent")?).join("schemas.rs"), schemas)?;
    // Hash the full transitive descriptors above. Keep imported descriptors in `descriptors` so
    // `prost_build`'s message graph resolves every field type, and map tx-contract's shared
    // `rtdb.fold` declarations via `extern_path` so only fold-owned messages are emitted.
    for file in descriptors.file.iter().filter(|file| {
        matches!(file.name(), "tx_fields.proto" | "fence_floors.proto" | "fence_edits.proto")
    }) {
        for message in &file.message_type {
            let name = message.name();
            config.extern_path(format!(".rtdb.fold.{name}"), format!("::rtdb_tx_contract::fold::{name}"));
        }
        for enum_ty in &file.enum_type {
            let name = enum_ty.name();
            config.extern_path(format!(".rtdb.fold.{name}"), format!("::rtdb_tx_contract::fold::{name}"));
        }
    }
    config.compile_fds(descriptors)?;
    // The staging leaf is a storage descriptor. Its original wire package remains pinned.
    let mut staging = prost_build::Config::new();
    staging.protoc_executable(protoc_bin_vendored::protoc_bin_path()?);
    staging.compile_protos(&["proto/staging_part.proto"], &["proto"])?;
    Ok(())
}

/// The proto directory that the crate `owner` publishes to its dependents through its `links` key.
fn imported(owner: &str) -> Result<PathBuf, Box<dyn std::error::Error>> {
    let variable = format!("DEP_{}_PROTO", owner.to_uppercase().replace('-', "_"));
    let directory = PathBuf::from(std::env::var_os(&variable).ok_or_else(|| format!("{variable} is absent"))?);
    println!("cargo:rerun-if-changed={}", directory.display());
    Ok(directory)
}

fn include_dependencies<'a>(
    descriptors: &'a FileDescriptorSet,
    path: &'a str,
    files: &mut BTreeMap<&'a str, FileDescriptorProto>,
) -> Result<(), &'static str> {
    if files.contains_key(path) {
        return Ok(());
    }
    let file = descriptors.file.iter().find(|file| file.name() == path).ok_or("family descriptor is absent")?;
    let mut canonical = file.clone();
    canonical.source_code_info = None;
    files.insert(path, canonical);
    for dependency in &file.dependency {
        include_dependencies(descriptors, dependency, files)?;
    }
    Ok(())
}
