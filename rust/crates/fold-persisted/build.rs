use std::{collections::BTreeMap, env, fmt::Write, fs, path::PathBuf};

use prost::Message;
use prost_types::{DescriptorProto, FileDescriptorProto, FileDescriptorSet};
use sha2::{Digest, Sha256};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut config = prost_build::Config::new();
    config.protoc_executable(protoc_bin_vendored::protoc_bin_path()?);
    println!("cargo:rerun-if-changed=proto");
    // A transaction batch embeds rtdb-tx's transaction record (the tx outcome/retry family), so its schema identity is
    // derived over that crate's descriptor too; rtdb-tx compiles the record's Rust type, and this crate carries its
    // bytes as they were written.
    println!("cargo:rerun-if-changed=../tx/proto");
    config.extern_path(".rtdb.tx", "crate::sections::rows::outcome");
    // A catalog publication embeds rtdb-format's trie schema (artefact records, trie metadata, run index, published
    // object identity); rtdb-format compiles its Rust types, and the family's identity is derived over its descriptor.
    println!("cargo:rerun-if-changed=../format/proto/trie.proto");
    config.extern_path(".rtdb.format.trie", "::rtdb_format::trie::proto");
    let families = [
        ("HISTORY_PIN", "retention.proto", "HistoryPin"),
        ("HISTORY_PIN_RELEASED", "retention.proto", "HistoryPinReleased"),
        ("HISTORY_WINDOW", "retention.proto", "HistoryWindow"),
        ("HISTORY_FLOOR_RAISED", "retention.proto", "HistoryFloorRaised"),
        ("PUNCTURED", "erasure.proto", "Punctured"),
        ("LINEAGE_MASK", "erasure.proto", "LineageMask"),
        ("CENSUS_REGISTER_EDIT", "census.proto", "CensusRegisterEdit"),
        ("CENSUS_SNAPSHOT", "census.proto", "CensusSnapshot"),
        ("CENSUS_FOLD_SNAPSHOT", "census.proto", "CensusFoldSnapshot"),
        ("LIVE_ROWS_SNAPSHOT", "census.proto", "LiveRowsSnapshot"),
        ("CATALOG_PUBLISH", "catalog.proto", "CatalogPublish"),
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
        ("SHARD_PLACEMENT_SNAPSHOT", "placement.proto", "ShardPlacementSnapshot"),
        ("TABLE_DEFINITIONS", "edits.proto", "TableDefinitions"),
        ("SCOPED_HOLD_EDIT", "edits.proto", "ScopedHoldEdit"),
        ("STAGING_ROOT", "staging.proto", "StagingRoot"),
        ("STAGING_ROOT_EDIT", "staging.proto", "StagingRootEdit"),
        ("TEXT_SAMPLE_PUBLISHED", "text_sample.proto", "TextSamplePublished"),
        ("GLOBAL_GENERATIONS", "global_generations.proto", "GlobalGenerations"),
        ("SET_GLOBALS", "global_generations.proto", "SetGlobals"),
        ("GENERATION_FLOORS", "generation_floors.proto", "GenerationFloors"),
        ("FENCE_FLOORS", "fence_floors.proto", "FenceFloors"),
        ("FENCE_EDITS", "fence_edits.proto", "FenceEdits"),
        ("FENCES_ENROLLED", "fences_enrolled.proto", "FencesEnrolled"),
        ("PURGE_LOGGED", "purge.proto", "PurgeLogged"),
        ("PURGE_FRONTIERS", "purge.proto", "PurgeFrontiers"),
        ("VERSIONED_CARRIES", "kept_versions.proto", "VersionedCarries"),
        ("CARRIES_FOLDED", "carries_folded.proto", "CarriesFolded"),
    ];
    let paths = ["retention.proto", "erasure.proto", "census.proto", "publication.proto", "catalog.proto", "rows.proto", "registers.proto", "placement.proto", "edits.proto", "text_epochs.proto", "text_erase.proto", "text_writes.proto", "staging.proto", "addresses.proto", "address_history.proto", "text_sample.proto", "expiry_carries.proto", "purge.proto", "kept_versions.proto", "carries_folded.proto", "generation_floors.proto", "global_generations.proto", "fence_floors.proto", "fence_edits.proto", "fences_enrolled.proto"]
        .map(|file| PathBuf::from("proto").join(file));
    let descriptors = config.load_fds(&paths, &["proto", "../tx/proto", "../format/proto"])?;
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
        writeln!(schemas, "pub const {symbol}_ID: rtdb_value::schema::SchemaId = rtdb_value::schema::SchemaId({id:?});")?;
        if matches!(symbol, "ROW_ADDRESSES" | "ROW_ADDRESS_HISTORY") {
            let mut positioned = canonical.clone();
            let file = positioned.file.iter_mut().find(|file| file.name() == "addresses.proto")
                .ok_or("the address file is absent")?;
            file.message_type.retain(|message| message.name() != "KeyedRowAddress");
            remove_address_field(file, 6, "keyed_rows")?;
            let id: [u8; 32] = Sha256::digest(positioned.encode_to_vec()).into();
            writeln!(schemas, "pub const BEFORE_KEYED_{symbol}_ID: rtdb_value::schema::SchemaId = rtdb_value::schema::SchemaId({id:?});")?;
            let file = positioned.file.iter_mut().find(|file| file.name() == "addresses.proto")
                .ok_or("the address file is absent")?;
            file.message_type.retain(|message| message.name() != "RowSlot");
            remove_address_field(file, 5, "slots")?;
            let id: [u8; 32] = Sha256::digest(positioned.encode_to_vec()).into();
            writeln!(schemas, "pub const POSITIONED_{symbol}_ID: rtdb_value::schema::SchemaId = rtdb_value::schema::SchemaId({id:?});")?;
            if symbol == "ROW_ADDRESSES" {
                remove_address_field(&mut positioned.file[0], 4, "writer_receipts")?;
                let id: [u8; 32] = Sha256::digest(positioned.encode_to_vec()).into();
                writeln!(schemas, "pub const ROUTING_ROW_ADDRESSES_ID: rtdb_value::schema::SchemaId = rtdb_value::schema::SchemaId({id:?});")?;
            }
        }
        if symbol == "TEXT_SAMPLE_PUBLISHED" {
            // The schema before the signed corrections (SHARD-v2 R57 §3.1, R51): fields 1 to 8.
            let mut uncorrected = canonical.clone();
            let sample = uncorrected.file.iter_mut().find(|file| file.name() == path)
                .and_then(|file| file.message_type.iter_mut().find(|candidate| candidate.name() == "TextSamplePublished"))
                .ok_or("the text sample descriptor is absent")?;
            if sample.field.last().is_none_or(|field| field.number() != 9 || field.name() != "corrections") {
                return Err("corrections must be the final text sample descriptor addition".into());
            }
            sample.field.pop();
            let id: [u8; 32] = Sha256::digest(uncorrected.encode_to_vec()).into();
            writeln!(schemas, "pub const UNCORRECTED_TEXT_SAMPLE_PUBLISHED_ID: rtdb_value::schema::SchemaId = rtdb_value::schema::SchemaId({id:?});")?;
        }
        if matches!(symbol, "TX_BATCH" | "SHARD_PLACEMENT_SNAPSHOT") {
            let before_r94 = if symbol == "TX_BATCH" {
                let before_observe = before_arm_observations(&canonical)?;
                let id: [u8; 32] = Sha256::digest(before_observe.encode_to_vec()).into();
                writeln!(schemas, "pub const BEFORE_ARM_OBSERVATIONS_TX_BATCH_ID: rtdb_value::schema::SchemaId = rtdb_value::schema::SchemaId({id:?});")?;
                let unreserved = before_source_reservations(&before_observe)?;
                let id: [u8; 32] = Sha256::digest(unreserved.encode_to_vec()).into();
                writeln!(schemas, "pub const BEFORE_SOURCE_RESERVATIONS_TX_BATCH_ID: rtdb_value::schema::SchemaId = rtdb_value::schema::SchemaId({id:?});")?;
                let previous = before_r94_globals(&unreserved)?;
                let id: [u8; 32] = Sha256::digest(previous.encode_to_vec()).into();
                writeln!(schemas, "pub const BEFORE_R94_TX_BATCH_ID: rtdb_value::schema::SchemaId = rtdb_value::schema::SchemaId({id:?});")?;
                previous
            } else {
                canonical.clone()
            };
            let previous = before_r97_anchors(&before_r94, symbol)?;
            let id: [u8; 32] = Sha256::digest(previous.encode_to_vec()).into();
            writeln!(schemas, "pub const BEFORE_R97_{symbol}_ID: rtdb_value::schema::SchemaId = rtdb_value::schema::SchemaId({id:?});")?;
        }
        if canonical.file.iter().any(|file| file.name() == "retention.proto") {
            let named_pins = before_cursor_pins(&canonical)?;
            let id: [u8; 32] = Sha256::digest(named_pins.encode_to_vec()).into();
            writeln!(schemas, "pub const NAMED_{symbol}_ID: rtdb_value::schema::SchemaId = rtdb_value::schema::SchemaId({id:?});")?;
        }
    }
    fs::write(PathBuf::from(env::var_os("OUT_DIR").ok_or("OUT_DIR is absent")?).join("schemas.rs"), schemas)?;
    // The extern `rtdb.tx` and `rtdb.format.trie` packages generate nothing here.
    config.compile_fds(descriptors)?;
    // The staging leaf is a storage descriptor. Its original wire package remains pinned.
    let mut staging = prost_build::Config::new();
    staging.protoc_executable(protoc_bin_vendored::protoc_bin_path()?);
    staging.compile_protos(&["proto/staging_part.proto"], &["proto"])?;
    Ok(())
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

fn before_cursor_pins(canonical: &FileDescriptorSet) -> Result<FileDescriptorSet, &'static str> {
    let mut previous = canonical.clone();
    let pins = previous.file.iter_mut().find(|file| file.name() == "retention.proto")
        .and_then(|file| file.message_type.iter_mut().find(|message| message.name() == "HistoryPin"))
        .ok_or("the named-pin descriptor is absent")?;
    // Proto3 optional fields have a synthetic oneof, which is also part of the signed schema ID.
    let cursor = pins.field.last().filter(|field| field.number() == 6 && field.name() == "cursor_started_at_micros");
    let oneof_index = cursor.and_then(|field| field.oneof_index).ok_or("the cursor field's synthetic oneof is absent")?;
    if Some(oneof_index as usize) != pins.oneof_decl.len().checked_sub(1)
        || pins.oneof_decl.last().is_none_or(|oneof| oneof.name() != "_cursor_started_at_micros")
    {
        return Err("the cursor field must be the final named-pin descriptor addition");
    }
    pins.field.pop();
    pins.oneof_decl.pop();
    Ok(previous)
}

fn remove_address_field(file: &mut FileDescriptorProto, number: i32, name: &str) -> Result<(), Box<dyn std::error::Error>> {
    let addresses = file.message_type.iter_mut().find(|message| message.name() == "RowAddresses")
        .ok_or("the address descriptor is absent")?;
    if addresses.field.last().is_none_or(|field| field.number() != number || field.name() != name) {
        return Err(format!("{name} must be the final row-address descriptor addition").into());
    }
    addresses.field.pop();
    Ok(())
}

fn before_arm_observations(canonical: &FileDescriptorSet) -> Result<FileDescriptorSet, &'static str> {
    let mut previous = canonical.clone();
    let mutation = previous.file.iter_mut().find(|file| file.name() == "outcome.proto")
        .and_then(|file| file.message_type.iter_mut().find(|message| message.name() == "Mutation"))
        .ok_or("the outcome mutation descriptor is absent")?;
    let observe = mutation.field.iter().position(|field| field.name() == "observe" && field.number() == 18)
        .ok_or("the arm observation mutation field is absent")?;
    mutation.field.remove(observe);
    Ok(previous)
}

fn before_source_reservations(canonical: &FileDescriptorSet) -> Result<FileDescriptorSet, &'static str> {
    let mut previous = canonical.clone();
    let tx = previous.file.iter_mut().find(|file| file.name() == "outcome.proto")
        .ok_or("the outcome descriptor is absent")?;
    let retired_messages = [
        "SourceAdmission", "UpstreamId", "SourceLane", "SourceMark", "SourcePosition",
        "SourceWrite", "IngestRow", "QuarantineRow", "IngestBatch", "SourceStep",
    ];
    let count = tx.message_type.len();
    tx.message_type.retain(|message| !retired_messages.contains(&message.name()));
    if count - tx.message_type.len() != retired_messages.len() {
        return Err("a retired source message reservation is absent");
    }
    let metadata = tx.message_type.iter_mut().find(|message| message.name() == "TransactionMetadata")
        .ok_or("the transaction metadata descriptor is absent")?;
    let source = metadata.reserved_name.iter().position(|name| name == "source")
        .ok_or("the transaction metadata source name reservation is absent")?;
    metadata.reserved_name.remove(source);
    Ok(previous)
}

fn before_r94_globals(canonical: &FileDescriptorSet) -> Result<FileDescriptorSet, &'static str> {
    let mut previous = canonical.clone();
    let tx = previous.file.iter_mut().find(|file| file.name() == "outcome.proto")
        .ok_or("the outcome descriptor is absent")?;
    tx.message_type.retain(|ty| !matches!(ty.name(), "ExpectedGlobal" | "SetGlobal"));
    for (name, field) in [("TypedGuard", "global"), ("Mutation", "set_global"), ("TransactionMetadata", "set_globals"), ("Write", "set_global")] {
        let ty = tx.message_type.iter_mut().find(|ty| ty.name() == name).ok_or("an R94 envelope is absent")?;
        let index = ty.field.iter().position(|candidate| candidate.name() == field).ok_or("an R94 field is absent")?;
        if let Some(oneof) = ty.field[index].oneof_index
            && ty.oneof_decl[oneof as usize].name() == format!("_{field}")
        {
            if Some(oneof as usize) != ty.oneof_decl.len().checked_sub(1) {
                return Err("an R94 optional field must have the last synthetic oneof");
            }
            ty.oneof_decl.pop();
        }
        ty.field.remove(index);
    }
    Ok(previous)
}

fn before_r97_anchors(canonical: &FileDescriptorSet, symbol: &str) -> Result<FileDescriptorSet, &'static str> {
    let mut previous = canonical.clone();
    if symbol == "SHARD_PLACEMENT_SNAPSHOT" {
        let grant = previous.file.iter_mut().find(|file| file.name() == "placement.proto")
            .and_then(|file| file.message_type.iter_mut().find(|ty| ty.name() == "ScopedGrantEntry"))
            .ok_or("the scoped grant descriptor is absent")?;
        if grant.field.last().is_none_or(|field| field.number() != 8 || field.name() != "unit_cells") {
            return Err("unit_cells must be the final scoped grant descriptor addition");
        }
        grant.field.pop();
    } else {
        let anchor = previous.file.iter_mut().find(|file| file.name() == "outcome.proto")
            .and_then(|file| file.message_type.iter_mut().find(|ty| ty.name() == "Effect"))
            .and_then(|effect| effect.nested_type.iter_mut().find(|ty| ty.name() == "Anchor"))
            .ok_or("the anchor descriptor is absent")?;
        remove_optional_cell(anchor, 9)?;
        for (name, number) in [("Parent", 2), ("Child", 3)] {
            let link = anchor.nested_type.iter_mut().find(|ty| ty.name() == name)
                .ok_or("the anchor link descriptor is absent")?;
            remove_optional_cell(link, number)?;
        }
    }
    Ok(previous)
}

fn remove_optional_cell(message: &mut DescriptorProto, number: i32) -> Result<(), &'static str> {
    let at = message.field.iter().position(|field| field.name() == "cell" && field.number() == number)
        .ok_or("the R97 cell descriptor is absent")?;
    let oneof_index = message.field[at].oneof_index.ok_or("the R97 cell's synthetic oneof is absent")?;
    if Some(oneof_index as usize) != message.oneof_decl.len().checked_sub(1)
        || message.oneof_decl.last().is_none_or(|oneof| oneof.name() != "_cell")
    {
        return Err("the R97 cell must add the final synthetic oneof");
    }
    message.field.remove(at);
    message.oneof_decl.pop();
    Ok(())
}
