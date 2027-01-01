use super::*;

/// The block of a transaction that put one sample.
fn stored() -> Result<PersistedTimeSeriesBlock> {
    PersistedTimeSeriesBlock::from_samples(Version(1), &[Sample {
        at_micros: 5, accepted_micros: Some(10), value: vec![17], label: vec![2],
        units: BTreeSet::new(), expires_micros: None, expires_after_micros: None,
    }])
}

fn series_image(block: &PersistedTimeSeriesBlock) -> Result<proto::InstantSeriesManifest> {
    Ok(proto::InstantSeriesManifest {
        registered_tables: vec![manifest_wire::TableName {
            schema: "app".into(), table: "samples".into(), registered_at: Some(1),
        }],
        series: vec![manifest_wire::SeriesEntry {
            schema: "app".into(), table: "samples".into(), place: Some(vec![1]), series_id: Some(vec![2]),
            blocks: vec![encode_block_entry(block)?],
        }],
        value_through: Some(0), retained_floor: Some(0), erased_count: Some(0), ..Default::default()
    })
}

#[test]
fn packed_singleton_deltas_need_room_before_the_first_mask_is_decoded() -> Result<()> {
    use rtdb_budget::{errors::MEMORY_BUDGET_EXCEEDED, memory::MemoryBudget};
    use rtdb_scalar::varint;

    let mut image = series_image(&stored()?)?;
    let mut bitmap = Vec::new();
    RoaringBitmap::from_iter([0]).serialize_into(&mut bitmap).unwrap();
    let mut wire = vec![0];
    let count = 16_384u64;
    varint::append(&mut wire, count);
    for at in 2..count + 2 {
        wire.extend_from_slice(&at.to_le_bytes());
        varint::append(&mut wire, bitmap.len() as u64);
        wire.extend_from_slice(&bitmap);
    }
    image.series[0].blocks[0].versioned_retractions = wire;
    let held = image.encoded_len();
    let node = MemoryBudget::new(3 * held);
    let require = |index: usize, scratch| node.reserve(index.saturating_add(scratch)).map(drop);
    let mut budget = DecodeBudget::Opening { held, require: &require };
    assert_eq!(decode_manifest_within(image.clone(), &mut budget).unwrap_err().code, MEMORY_BUDGET_EXCEEDED);
    assert_eq!(decode_manifest_proto(image).unwrap_err().code, crate::errors::CORRUPT_PAGE);
    Ok(())
}

fn two_slots() -> Result<PersistedTimeSeriesBlock> {
    let sample = stored()?.samples(held_by_the_head)?.pop().unwrap();
    PersistedTimeSeriesBlock::from_samples(Version(1), &[
        sample.clone(), Sample { at_micros: 6, ..sample },
    ])
}

#[test]
fn disjoint_deltas_stay_charged_after_the_frame_scratch_is_released() -> Result<()> {
    let mut block = two_slots()?;
    block.retract_at(Version(2), [0].into_iter().collect())?;
    block.retract_at(Version(3), [1].into_iter().collect())?;
    let image = series_image(&block)?;
    let wire = image.series[0].blocks[0].versioned_retractions.len();
    let charges = parking_lot::Mutex::new(Vec::new());
    let require = |held, scratch| {
        charges.lock().push((held, scratch));
        Ok(())
    };
    let mut budget = DecodeBudget::Opening { held: 0, require: &require };
    let decoded = decode_manifest_within(image, &mut budget)?;
    let store = decoded.series.values().next().unwrap();
    assert_eq!(store.blocks()[0], block);
    let charges = charges.lock();
    let (masks, scratch) = charges[0];
    assert_eq!(masks, 128 + 8 * wire);
    assert!(scratch >= block.bytes.len() + 2 * size_of::<(Version, &[u8])>());
    assert!(charges.iter().all(|&(held, _)| held >= masks));
    assert_eq!(charges.last().unwrap().1, 0);
    let samples = block.samples(held_by_the_head)?;
    let fields: usize = samples.iter().map(|row| budget::sample_bytes(row, row.value.len() as u64)).sum();
    assert_eq!(store.catalog_bytes - fields, 512 + 128 + 2 * 256);
    Ok(())
}

#[test]
fn a_repeated_slot_is_refused_even_when_the_mask_cardinalities_fit() -> Result<()> {
    let mut image = series_image(&two_slots()?)?;
    let mut overlapping = VersionedRetractions::empty();
    for at in [3, 2] { overlapping.record_delta(Version(at), [0].into_iter().collect()); }
    assert_eq!(overlapping.deltas().len(), 2);
    image.series[0].blocks[0].versioned_retractions = overlapping.encode()?;
    assert!(decode_manifest_proto(image.clone()).is_err());
    overlapping.compact_through(Version(2));
    image.retained_floor = Some(2);
    image.series[0].blocks[0].versioned_retractions = overlapping.encode()?;
    assert!(decode_manifest_proto(image).is_err());
    Ok(())
}

#[test]
fn a_stored_entry_that_would_hide_its_block_is_a_corrupt_object() -> Result<()> {
    let block = stored()?;
    let edits: [fn(&mut manifest_wire::BlockEntry); 5] = [
        |entry| entry.row_count = Some(0),
        |entry| entry.zone_map.as_mut().unwrap().flags = Some(0x80),
        |entry| entry.zone_map.as_mut().unwrap().flags = Some(u32::from(rtdb_format::zone_map::FLAG_EMPTY_PAGE)),
        |entry| entry.zone_map.as_mut().unwrap().single_unit_salted_tag = Some(vec![1; 16]),
        |entry| entry.zone_map.as_mut().unwrap().min_valid_from = Some(7),
    ];
    for edit in edits {
        let mut wire = encode_block_entry(&block)?;
        edit(&mut wire);
        assert_eq!(decode_block_entry(wire).unwrap_err().code, crate::errors::CORRUPT_PAGE);
    }
    Ok(())
}

#[test]
fn checkpoint_cannot_merge_two_masks_for_one_physical_block() -> Result<()> {
    let mut store = PersistedTimeSeriesStore::new();
    store.append_entry(stored()?)?;
    let key = InstantSeriesKey::new(TableRef::new("s", "t"), vec![1], vec![2]);
    let mut manifest = InstantSeriesManifest::new();
    manifest.registered_tables.insert(key.table.clone(), Version(1));
    manifest.series.insert(key, store);
    let mut wire = encode_manifest_proto(&manifest)?;
    let blocks = &mut wire.series[0].blocks;
    let mut other = blocks[0].clone();
    other.versioned_retractions = VersionedRetractions::new([0].into_iter().collect()).encode()?;
    blocks.push(other);
    assert!(decode_manifest_proto(wire).is_err());
    Ok(())
}

#[test]
fn checkpoint_rejects_overlapping_incarnations_and_changed_block_identity() -> Result<()> {
    let table = TableRef::new("app", "samples");
    let key = InstantSeriesKey::new(table.clone(), vec![1], vec![2]);
    let sample = Sample {
        at_micros: 4, accepted_micros: Some(10), value: vec![1], label: vec![2],
        units: BTreeSet::new(), expires_micros: None, expires_after_micros: None,
    };
    let mut manifest = InstantSeriesManifest::default();
    manifest.registered_tables.insert(table, Version(1));
    let store = manifest.series.ensure(key.clone(), Default::default);
    store.append_entry(PersistedTimeSeriesBlock::from_samples(Version(1), std::slice::from_ref(&sample))?)?;
    let replacement = PersistedTimeSeriesBlock::from_samples(Version(2), std::slice::from_ref(&sample))?;
    assert!(store.append_entry(replacement.clone()).is_err());
    store.blocks.push(replacement);
    let restore = |manifest: &InstantSeriesManifest| InstantSeriesManifest::decode_standalone(&manifest.encode_standalone()?);
    assert!(restore(&manifest).is_err());
    let store = manifest.series.get_mut(&key).unwrap();
    let replacement = store.blocks.pop().unwrap();
    store.blocks[0].retract_at(Version(2), [0u32].into_iter().collect())?;
    store.append_entry(replacement)?;
    manifest.recount_catalog();
    assert_eq!(restore(&manifest)?, manifest);
    // A valid descriptor can still alias the prior incarnation or the staged sentinel.
    for origin in [0, 1] {
        let replacement = PersistedTimeSeriesBlock::from_versioned_samples(
            Version(2), std::slice::from_ref(&sample), vec![origin],
        )?;
        let bytes = encode_block_entry(&replacement)?;
        let mut wire = encode_manifest_proto(&manifest)?;
        wire.retained_floor = Some(2);
        wire.series[0].blocks[1] = bytes;
        assert!(decode_manifest_proto(wire).is_err());
    }
    // What a zone map does not state would let a read skip its block.
    let forgets: [fn(&mut manifest_wire::PageZoneMap); 5] = [
        |map| map.label_bloom_or_bitset = None, |map| map.erasure_unit_bloom = None, |map| map.min_valid_from = None,
        |map| map.max_valid_to = None, |map| map.flags = None,
    ];
    for forget in forgets {
        let mut wire = encode_manifest_proto(&manifest)?;
        forget(wire.series[0].blocks[0].zone_map.as_mut().unwrap());
        assert!(decode_manifest_proto(wire).is_err());
    }
    manifest.series.get_mut(&key).unwrap().blocks[1].block_id[0] ^= 1;
    assert!(restore(&manifest).is_err());
    Ok(())
}

#[test]
fn incremental_masks_follow_physical_slots_across_replacement_and_rewind() -> Result<()> {
    let sample = |at_micros| Sample {
        at_micros, accepted_micros: Some(10), value: vec![1], label: vec![2],
        units: BTreeSet::new(), expires_micros: None, expires_after_micros: None,
    };
    let mut store = PersistedTimeSeriesStore::new();
    let mut first = PersistedTimeSeriesBlock::from_samples(Version(1), &[sample(-4), sample(0), sample(8)])?;
    first.retract_at(Version(3), [0].into_iter().collect())?;
    store.append_entry(first.clone())?;
    let before = store.clone();
    assert!(store.append_entry(first).is_err(), "a block comes once");
    assert_eq!(store, before);
    store.append_entry(PersistedTimeSeriesBlock::from_samples(Version(4), &[sample(-4)])?)?;
    let compare = |store: &PersistedTimeSeriesStore| {
        let mut rebuilt = store.clone();
        rebuilt.rebuild_evidence(0);
        assert_eq!(store.evidence, rebuilt.evidence);
    };
    compare(&store);
    store.rewind(Version(2), 0);
    assert_eq!(store.inline.len(), 1);
    compare(&store);
    Ok(())
}
