use std::{collections::BTreeMap, env, fmt::Write, fs, path::PathBuf};

use prost::Message;
use prost_types::{FileDescriptorProto, FileDescriptorSet};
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
        ("GENERATION_FLOORS", "generation_floors.proto", "GenerationFloors"),
        ("PURGE_LOGGED", "purge.proto", "PurgeLogged"),
        ("PURGE_FRONTIERS", "purge.proto", "PurgeFrontiers"),
        ("VERSIONED_CARRIES", "kept_versions.proto", "VersionedCarries"),
        ("CARRIES_FOLDED", "carries_folded.proto", "CarriesFolded"),
    ];
    let paths = ["retention.proto", "erasure.proto", "census.proto", "publication.proto", "catalog.proto", "rows.proto", "registers.proto", "placement.proto", "edits.proto", "text_epochs.proto", "text_erase.proto", "text_writes.proto", "staging.proto", "addresses.proto", "address_history.proto", "text_sample.proto", "expiry_carries.proto", "purge.proto", "kept_versions.proto", "carries_folded.proto", "generation_floors.proto"]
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
        let before_floor = before_generation_floor(&canonical);
        if before_floor != canonical {
            let id: [u8; 32] = Sha256::digest(before_floor.encode_to_vec()).into();
            writeln!(schemas, "pub const BEFORE_GENERATION_FLOOR_{symbol}_ID: rtdb_value::schema::SchemaId = rtdb_value::schema::SchemaId({id:?});")?;
        }
        let before_standing = before_staged_standing(&before_floor);
        if before_standing != before_floor {
            let id: [u8; 32] = Sha256::digest(before_standing.encode_to_vec()).into();
            writeln!(schemas, "pub const BEFORE_STANDING_{symbol}_ID: rtdb_value::schema::SchemaId = rtdb_value::schema::SchemaId({id:?});")?;
        }
        let before_reactions = before_reaction_edits(&before_standing);
        if before_reactions != before_standing {
            let id: [u8; 32] = Sha256::digest(before_reactions.encode_to_vec()).into();
            writeln!(schemas, "pub const BEFORE_REACTION_{symbol}_ID: rtdb_value::schema::SchemaId = rtdb_value::schema::SchemaId({id:?});")?;
        }
        let expiry_only = before_grouped_live_erase(&before_reactions);
        if expiry_only != before_reactions {
            let id: [u8; 32] = Sha256::digest(expiry_only.encode_to_vec()).into();
            writeln!(schemas, "pub const EXPIRY_ONLY_{symbol}_ID: rtdb_value::schema::SchemaId = rtdb_value::schema::SchemaId({id:?});")?;
        }
        let scalar_expiry = before_grouped_expiry(&expiry_only);
        if scalar_expiry != expiry_only {
            let id: [u8; 32] = Sha256::digest(scalar_expiry.encode_to_vec()).into();
            writeln!(schemas, "pub const SCALAR_EXPIRY_{symbol}_ID: rtdb_value::schema::SchemaId = rtdb_value::schema::SchemaId({id:?});")?;
        }
        let previous = before_unique_group(&scalar_expiry);
        if previous != scalar_expiry {
            let id: [u8; 32] = Sha256::digest(previous.encode_to_vec()).into();
            writeln!(schemas, "pub const SINGLE_UNIQUE_{symbol}_ID: rtdb_value::schema::SchemaId = rtdb_value::schema::SchemaId({id:?});")?;
        }
        // The family's identity before the kept-event settlement (SHARD-v2 R44), which every family whose descriptors hold
        // `rtdb.tx` or the register snapshots reads as its ancestor.
        let unsettled = before_kept_settlement(&previous);
        if unsettled != previous {
            let id: [u8; 32] = Sha256::digest(unsettled.encode_to_vec()).into();
            writeln!(schemas, "pub const UNSETTLED_{symbol}_ID: rtdb_value::schema::SchemaId = rtdb_value::schema::SchemaId({id:?});")?;
        }
        if canonical.file.iter().any(|file| file.name() == "retention.proto") {
            let named_pins = before_cursor_pins(&canonical)?;
            let id: [u8; 32] = Sha256::digest(named_pins.encode_to_vec()).into();
            writeln!(schemas, "pub const NAMED_{symbol}_ID: rtdb_value::schema::SchemaId = rtdb_value::schema::SchemaId({id:?});")?;
        }
        if matches!(symbol, "ROW_ADDRESSES" | "ROW_ADDRESS_HISTORY") {
            let mut positioned = canonical.clone();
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
        if symbol == "SHARD_PLACEMENT_SNAPSHOT" {
            // The schema before the Mark fold (R79 §3.1): no `ShardPlacementSnapshot.mark_fold = 24`. Every older ancestor is
            // derived from it.
            let mut pre_fold = canonical.clone();
            let file = pre_fold.file.iter_mut().find(|file| file.name() == "placement.proto").ok_or("the placement file is absent")?;
            let snapshot = file.message_type.iter_mut().find(|ty| ty.name() == "ShardPlacementSnapshot").ok_or("the placement snapshot is absent")?;
            snapshot.field.retain(|field| field.number() != 24);
            let id: [u8; 32] = Sha256::digest(pre_fold.encode_to_vec()).into();
            writeln!(schemas, "pub const PRE_MARK_FOLD_SHARD_PLACEMENT_SNAPSHOT_ID: rtdb_value::schema::SchemaId = rtdb_value::schema::SchemaId({id:?});")?;
            let canonical = pre_fold;
            // The schema before the issued bounds (SHARD-v2 R60 §1 F1): `ShardPlacementSnapshot.issued = 22`. Every older ancestor is
            // derived from it.
            // The schema before the merged givers (SHARD-v2 R60 P1 §4 P2′): no `MergedStreamEntry` and no
            // `ShardPlacementSnapshot.merged = 23`. Every older ancestor is derived from it.
            let mut pre_merged = canonical.clone();
            let file = pre_merged.file.iter_mut().find(|file| file.name() == "placement.proto").ok_or("the placement file is absent")?;
            file.message_type.retain(|ty| ty.name() != "MergedStreamEntry");
            let snapshot = file.message_type.iter_mut().find(|ty| ty.name() == "ShardPlacementSnapshot").ok_or("the placement snapshot is absent")?;
            snapshot.field.retain(|field| field.number() != 23);
            let id: [u8; 32] = Sha256::digest(pre_merged.encode_to_vec()).into();
            writeln!(schemas, "pub const PRE_MERGED_SHARD_PLACEMENT_SNAPSHOT_ID: rtdb_value::schema::SchemaId = rtdb_value::schema::SchemaId({id:?});")?;
            let mut pre_issued = pre_merged.clone();
            let file = pre_issued.file.iter_mut().find(|file| file.name() == "placement.proto").ok_or("the placement file is absent")?;
            let snapshot = file.message_type.iter_mut().find(|ty| ty.name() == "ShardPlacementSnapshot").ok_or("the placement snapshot is absent")?;
            snapshot.field.retain(|field| field.number() != 22);
            let id: [u8; 32] = Sha256::digest(pre_issued.encode_to_vec()).into();
            writeln!(schemas, "pub const PRE_ISSUED_SHARD_PLACEMENT_SNAPSHOT_ID: rtdb_value::schema::SchemaId = rtdb_value::schema::SchemaId({id:?});")?;
            let canonical = pre_issued;
            // The schema before the restore fence of the reservation book (SHARD-v2 R60 §3): no `ReservationFenceEntry` and no
            // `ShardPlacementSnapshot.reservation_fence = 21`. Every older schema below is derived from it.
            let mut unfenced = canonical.clone();
            let file = unfenced.file.iter_mut().find(|file| file.name() == "placement.proto").ok_or("the placement file is absent")?;
            file.message_type.retain(|ty| ty.name() != "ReservationFenceEntry");
            let snapshot = file.message_type.iter_mut().find(|ty| ty.name() == "ShardPlacementSnapshot").ok_or("the placement snapshot is absent")?;
            snapshot.field.retain(|field| field.number() != 21);
            let id: [u8; 32] = Sha256::digest(unfenced.encode_to_vec()).into();
            writeln!(schemas, "pub const UNFENCED_SHARD_PLACEMENT_SNAPSHOT_ID: rtdb_value::schema::SchemaId = rtdb_value::schema::SchemaId({id:?});")?;

            // A root with no live class-token grants is readable at the R68 cutover.
            // Reconstruct the prior descriptor without teaching the new body decoder to reinterpret its grants.
            let mut before_requirement = unfenced.clone();
            let file = before_requirement.file.iter_mut().find(|file| file.name() == "placement.proto").ok_or("the placement file is absent")?;
            let entry = file.message_type.iter_mut().find(|ty| ty.name() == "ReservationEntry").ok_or("the reservation entry is absent")?;
            let mut class = entry.field.pop().filter(|field| field.name() == "requirement").ok_or("the requirement field is absent")?;
            class.name = Some("class".into());
            class.json_name = Some("class".into());
            class.number = Some(3);
            class.proto3_optional = Some(true);
            class.oneof_index = Some(2);
            entry.field.insert(2, class);
            entry.oneof_decl.insert(2, prost_types::OneofDescriptorProto { name: Some("_class".into()), options: None });
            for field in &mut entry.field[3..] {
                field.oneof_index = field.oneof_index.map(|index| index + 1);
            }
            entry.reserved_name.clear();
            entry.reserved_range.clear();
            let id: [u8; 32] = Sha256::digest(before_requirement.encode_to_vec()).into();
            writeln!(schemas, "pub const BEFORE_REQUIREMENT_SHARD_PLACEMENT_SNAPSHOT_ID: rtdb_value::schema::SchemaId = rtdb_value::schema::SchemaId({id:?});")?;

            // The schema before a redemption receipt named its principal (SHARD-v2 R40): `ReservationRedemptionEntry.principal = 6`.
            let mut unnamed = before_requirement.clone();
            let file = unnamed.file.iter_mut().find(|file| file.name() == "placement.proto").ok_or("the placement file is absent")?;
            let receipt = file.message_type.iter_mut().find(|ty| ty.name() == "ReservationRedemptionEntry").ok_or("the redemption entry is absent")?;
            receipt.field.retain(|field| field.number() != 6);
            let id: [u8; 32] = Sha256::digest(unnamed.encode_to_vec()).into();
            writeln!(schemas, "pub const UNNAMED_REDEMPTION_SHARD_PLACEMENT_SNAPSHOT_ID: rtdb_value::schema::SchemaId = rtdb_value::schema::SchemaId({id:?});")?;

            let mut prefixes = before_requirement;
            let file = prefixes.file.iter_mut().find(|file| file.name() == "placement.proto").ok_or("the placement file is absent")?;
            file.message_type.retain(|ty| ty.name() != "ReservationRedemptionEntry");
            let snapshot = file.message_type.iter_mut().find(|ty| ty.name() == "ShardPlacementSnapshot").ok_or("the placement snapshot is absent")?;
            snapshot.field.retain(|field| field.number() != 20);
            let id: [u8; 32] = Sha256::digest(prefixes.encode_to_vec()).into();
            writeln!(schemas, "pub const PRE_REDEMPTION_SHARD_PLACEMENT_SNAPSHOT_ID: rtdb_value::schema::SchemaId = rtdb_value::schema::SchemaId({id:?});")?;

            // The schema before cells (SHARD-v2 R57 §2) has no cell entry or snapshot fields above 12.
            let file = prefixes.file.iter_mut().find(|file| file.name() == "placement.proto").ok_or("the placement file is absent")?;
            file.message_type.retain(|ty| ty.name() != "PlacedCellEntry");
            let snapshot = file.message_type.iter_mut().find(|ty| ty.name() == "ShardPlacementSnapshot").ok_or("the placement snapshot is absent")?;
            snapshot.field.retain(|field| field.number() <= 12);
            let id: [u8; 32] = Sha256::digest(prefixes.encode_to_vec()).into();
            writeln!(schemas, "pub const PREFIX_SHARD_PLACEMENT_SNAPSHOT_ID: rtdb_value::schema::SchemaId = rtdb_value::schema::SchemaId({id:?});")?;
        }
        if symbol == "TEXT_ERASE_CORRECTIONS" {
            let mut numeric = canonical.clone();
            numeric.file[0].message_type[0].field.retain(|field| field.number() <= 4);
            let id: [u8; 32] = Sha256::digest(numeric.encode_to_vec()).into();
            writeln!(schemas, "pub const NUMERIC_TEXT_ERASE_CORRECTIONS_ID: rtdb_value::schema::SchemaId = rtdb_value::schema::SchemaId({id:?});")?;
        }
        if symbol == "TEXT_SAMPLE_PUBLISHED" {
            // The schema before the signed corrections (SHARD-v2 R57 §3.1, R51): fields 1 to 8.
            let mut uncorrected = canonical.clone();
            uncorrected.file[0].message_type[0].field.retain(|field| field.number() <= 8);
            let id: [u8; 32] = Sha256::digest(uncorrected.encode_to_vec()).into();
            writeln!(schemas, "pub const UNCORRECTED_TEXT_SAMPLE_PUBLISHED_ID: rtdb_value::schema::SchemaId = rtdb_value::schema::SchemaId({id:?});")?;
        }
        if symbol == "TEXT_EPOCHS_SNAPSHOT" {
            let mut unpartitioned = canonical;
            unpartitioned.file[0].message_type[0].field.retain(|field| field.number() <= 5);
            let id: [u8; 32] = Sha256::digest(unpartitioned.encode_to_vec()).into();
            writeln!(schemas, "pub const SAMPLED_TEXT_EPOCHS_ID: rtdb_value::schema::SchemaId = rtdb_value::schema::SchemaId({id:?});")?;
            unpartitioned.file[0].message_type[0].field.retain(|field| field.number() <= 4);
            let id: [u8; 32] = Sha256::digest(unpartitioned.encode_to_vec()).into();
            writeln!(schemas, "pub const AXIS_TEXT_EPOCHS_ID: rtdb_value::schema::SchemaId = rtdb_value::schema::SchemaId({id:?});")?;
            unpartitioned.file[0].message_type[0].field.retain(|field| field.number() <= 3);
            let id: [u8; 32] = Sha256::digest(unpartitioned.encode_to_vec()).into();
            writeln!(schemas, "pub const CORPUS_TEXT_EPOCHS_ID: rtdb_value::schema::SchemaId = rtdb_value::schema::SchemaId({id:?});")?;
            unpartitioned.file[0].message_type[0].field.retain(|field| field.number() <= 2);
            let id: [u8; 32] = Sha256::digest(unpartitioned.encode_to_vec()).into();
            writeln!(schemas, "pub const NONEXPIRING_TEXT_EPOCHS_ID: rtdb_value::schema::SchemaId = rtdb_value::schema::SchemaId({id:?});")?;
            unpartitioned.file[0].message_type[0].field.retain(|field| field.number() == 1);
            let id: [u8; 32] = Sha256::digest(unpartitioned.encode_to_vec()).into();
            writeln!(schemas, "pub const UNPARTITIONED_TEXT_EPOCHS_ID: rtdb_value::schema::SchemaId = rtdb_value::schema::SchemaId({id:?});")?;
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

fn remove_address_field(file: &mut FileDescriptorProto, number: i32, name: &str) -> Result<(), Box<dyn std::error::Error>> {
    let addresses = file.message_type.iter_mut().find(|message| message.name() == "RowAddresses")
        .ok_or("the address descriptor is absent")?;
    if addresses.field.last().is_none_or(|field| field.number() != number || field.name() != name) {
        return Err(format!("{name} must be the final row-address descriptor addition").into());
    }
    addresses.field.pop();
    Ok(())
}

fn before_unique_group(canonical: &FileDescriptorSet) -> FileDescriptorSet {
    let mut previous = canonical.clone();
    if let Some(file) = previous.file.iter_mut().find(|file| file.name() == "outcome.proto") {
        file.message_type.retain(|message| message.name() != "UniqueGroup");
        if let Some(alternative) = file.message_type.iter_mut().find(|message| message.name() == "Alternative") {
            alternative.field.retain(|field| field.name() != "require_unique_all");
        }
    }
    previous
}

fn before_generation_floor(canonical: &FileDescriptorSet) -> FileDescriptorSet {
    let mut previous = canonical.clone();
    if let Some(outcome) = previous.file.iter_mut().find(|file| file.name() == "outcome.proto") {
        for message in &mut outcome.message_type {
            match message.name() {
                "Mutation" => {
                    message.field.retain(|field| field.name() != "raise_generation_floor");
                    message.nested_type.retain(|nested| nested.name() != "RaiseGenerationFloor");
                }
                "AdapterRefusal" => {
                    message.field.retain(|field| field.name() != "generation_below_floor");
                    message.nested_type.retain(|nested| nested.name() != "GenerationBelowFloor");
                }
                "TransactionMetadata" => {
                    message.field.retain(|field| field.name() != "generation_floors");
                    message.oneof_decl.retain(|decl| decl.name() != "_generation_floors");
                }
                _ => {}
            }
        }
    }
    previous
}

fn before_staged_standing(canonical: &FileDescriptorSet) -> FileDescriptorSet {
    let mut previous = canonical.clone();
    if let Some(part) = previous.file.iter_mut().find(|file| file.name() == "outcome.proto")
        .and_then(|file| file.message_type.iter_mut().find(|message| message.name() == "PublicationPart"))
    {
        part.field.retain(|field| field.name() != "standing");
    }
    previous
}

fn before_reaction_edits(canonical: &FileDescriptorSet) -> FileDescriptorSet {
    let mut previous = canonical.clone();
    if let Some(outcome) = previous.file.iter_mut().find(|file| file.name() == "outcome.proto") {
        outcome.message_type.retain(|message| message.name() != "ReactionEdit");
        if let Some(mutation) = outcome.message_type.iter_mut().find(|message| message.name() == "Mutation") {
            mutation.field.retain(|field| field.name() != "reaction");
        }
    }
    previous
}

fn before_grouped_live_erase(canonical: &FileDescriptorSet) -> FileDescriptorSet {
    let mut previous = canonical.clone();
    for file in &mut previous.file {
        let admission = match file.name() {
            "outcome.proto" => file.message_type.iter_mut().find(|ty| ty.name() == "Effect")
                .and_then(|effect| effect.nested_type.iter_mut().find(|ty| ty.name() == "EraseVersions"))
                .and_then(|erase| erase.nested_type.iter_mut().find(|ty| ty.name() == "KeptCount"))
                .map(|ty| (ty, "group")),
            _ => None,
        };
        if let Some((message, name)) = admission {
            message.field.retain(|field| field.name() != name);
        }
    }
    previous
}

fn before_grouped_expiry(canonical: &FileDescriptorSet) -> FileDescriptorSet {
    let mut previous = canonical.clone();
    if let Some(file) = previous.file.iter_mut().find(|file| file.name() == "outcome.proto") {
        if let Some(table) = file.message_type.iter_mut().find(|message| message.name() == "TypedTableDef") {
            table.field.retain(|field| field.name() != "uncovered_fields");
        }
        if let Some(fold) = file.message_type.iter_mut().find(|message| message.name() == "FoldedExpiry") {
            fold.nested_type.retain(|message| message.name() != "Group");
            if let Some(event) = fold.nested_type.iter_mut().find(|message| message.name() == "Event") {
                event.field.retain(|field| field.name() != "group");
            }
        }
    }
    previous
}

/// The descriptors before the kept-event settlement (SHARD-v2 R44): `rtdb.tx` `Effect.EraseVersions.KeptCount` without its
/// `event` field and `Event` message, and `ErasureSnapshot` without its settle-once ledgers (SHARD-v2 R44, R51: fields 5 and
/// 6, `SettledEvent` and `SettledCorrection`), so the id is the one before both ledgers, which landed unbuilt in consecutive
/// commits. A family whose descriptors hold neither file is unchanged.
fn before_kept_settlement(canonical: &FileDescriptorSet) -> FileDescriptorSet {
    let mut previous = canonical.clone();
    for file in &mut previous.file {
        match file.name() {
            "outcome.proto" => {
                let count = file.message_type.iter_mut().find(|ty| ty.name() == "Effect")
                    .and_then(|effect| effect.nested_type.iter_mut().find(|ty| ty.name() == "EraseVersions"))
                    .and_then(|erase| erase.nested_type.iter_mut().find(|ty| ty.name() == "KeptCount"));
                if let Some(count) = count {
                    count.nested_type.retain(|ty| ty.name() != "Event");
                    count.field.retain(|field| field.number() != 3);
                }
                // Removing the text-erase field also removes its synthetic oneof.
                if let Some(record) = file.message_type.iter_mut().find(|ty| ty.name() == "TransactionRecord") {
                    let synthetic = record.field.iter().find(|field| field.number() == 10).and_then(|field| field.oneof_index);
                    record.field.retain(|field| field.number() != 10);
                    if let Some(index) = synthetic {
                        let removed = record.oneof_decl.remove(index as usize);
                        assert_eq!(removed.name(), "_text_erase");
                        for field in &mut record.field {
                            if let Some(other) = &mut field.oneof_index {
                                assert_ne!(*other, index);
                                if *other > index {
                                    *other -= 1;
                                }
                            }
                        }
                    }
                }
            }
            "registers.proto" => {
                if let Some(snapshot) = file.message_type.iter_mut().find(|ty| ty.name() == "ErasureSnapshot") {
                    snapshot.nested_type.retain(|ty| ty.name() != "SettledEvent" && ty.name() != "SettledCorrection");
                    snapshot.field.retain(|field| field.number() < 5);
                }
            }
            _ => {}
        }
    }
    previous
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
