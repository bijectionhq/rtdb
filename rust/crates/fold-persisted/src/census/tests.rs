use std::collections::BTreeMap;

use rtdb_fold_core::erasure::EraseMark;
use rtdb_storage_encoding::row_key::row_key;
use rtdb_value::{time::Interval, timestamp::Timestamp};

use super::*;

const DOCS: Iid = Iid([1; 16]);
const NOTES: Iid = Iid([2; 16]);

/// The storage key of the test row named `place/id`: its place is the name up to its first slash.
fn stored(name: &[u8]) -> Vec<u8> {
    let split = name.iter().position(|byte| *byte == b'/').unwrap_or(name.len());
    row_key(&name[..split], &name[split..])
}

fn row(key: &[u8], value: &[u8], index_bytes: u64) -> RowSize {
    RowSize { key_bytes: key.len() as u64, value_bytes: value.len() as u64, index_bytes }
}

fn recount(sizes: impl IntoIterator<Item = RowSize>) -> Totals {
    sizes.into_iter().fold(Totals::default(), |mut total, size| {
        total.live_keys += 1;
        total.logical_key_bytes += size.key_bytes;
        total.logical_value_bytes += size.value_bytes;
        total.index_bytes += size.index_bytes;
        total
    })
}

/// `aggregate` holds the live rows of `rows`, by table, and names no table without one.
fn assert_recount(aggregate: &Aggregate, rows: &BTreeMap<RowId, RowSize>) {
    let mut tables = BTreeMap::<Iid, Vec<RowSize>>::new();
    for (&(table, _), &size) in rows { tables.entry(table).or_default().push(size); }
    assert_eq!(aggregate.tables, tables.into_iter().map(|(table, sizes)| (table, recount(sizes))).collect());
    assert_eq!(aggregate.total().unwrap(), recount(rows.values().copied()));
}

#[test]
fn census_fold_roundtrip_preserves_current_rows_and_valid_time_transitions() -> Result<()> {
    let subject = (DOCS, Iid([1; 16]));
    let beside = (NOTES, Iid([2; 16]));
    let original = row(b"d/a", b"first", 3);
    let next = row(b"d/a", b"overwrite", 5);
    let other = row(b"other", b"remaining", 2);
    let mut census = CensusFold::empty();
    census.put(subject, Timestamp(1), Interval::ALL, original)?;
    census.put(beside, Timestamp(2), Interval::ALL, other)?;
    census.put(subject, Timestamp(3), Interval::new(Timestamp(5), Timestamp(8))?, next)?;
    assert_recount(census.aggregate(), &BTreeMap::from([(subject, original), (beside, other)]));

    let mut encoded = Vec::new();
    ciborium::into_writer(&census, &mut encoded).unwrap();
    let mut census: CensusFold = ciborium::from_reader(encoded.as_slice()).unwrap();
    census.advance(Timestamp(5))?;
    assert_recount(census.aggregate(), &BTreeMap::from([(subject, next), (beside, other)]));
    census.delete(subject, Timestamp(6), Interval::new(Timestamp(6), Timestamp(7))?)?;
    assert_recount(census.aggregate(), &BTreeMap::from([(beside, other)]));
    census.advance(Timestamp(7))?;
    assert_recount(census.aggregate(), &BTreeMap::from([(subject, next), (beside, other)]));
    census.erase(subject)?;
    census.advance(Timestamp(8))?;
    assert_recount(census.aggregate(), &BTreeMap::from([(beside, other)]));
    Ok(())
}

#[test]
fn installing_census_rows_matches_each_table_and_keeps_future_only_rows() -> Result<()> {
    let end = Iid([3; 16]);
    let size = row(b"a", b"first", 3);
    let at = Timestamp(1);
    let mut census = CensusFold::empty();
    census.put((DOCS, DOCS), at, Interval::ALL, size)?;
    census.put((DOCS, NOTES), at, Interval::ALL, size)?;
    census.put((NOTES, DOCS), at, Interval::new(Timestamp(5), Timestamp(8))?, size)?;
    census.put((end, DOCS), at, Interval::ALL, size)?;
    let rows = census.rows().clone();
    let mut summary = census.summary();
    let mut restored = CensusFold::from(summary.clone());
    restored.install_rows(rows.clone())?;
    for time in [Timestamp(5), Timestamp(8)] {
        census.advance(time)?;
        restored.advance(time)?;
        assert_eq!(restored.aggregate(), census.aggregate());
        assert_eq!(restored.rows(), census.rows());
    }

    let refuse = |summary| {
        let mut bad = CensusFold::from(summary);
        assert_eq!(bad.install_rows(rows.clone()).unwrap_err().code, crate::errors::TOTALS_MISMATCH);
        assert!(bad.rows().is_empty());
    };
    refuse(census.summary());
    let mut extra = summary.clone();
    extra.aggregate.replace(Iid([4; 16]), None, Some(size))?;
    refuse(extra);
    let mut missing = summary.clone();
    missing.aggregate.tables.remove(&end);
    refuse(missing);
    summary.aggregate.replace(DOCS, Some(size), None)?;
    summary.aggregate.replace(end, None, Some(size))?;
    assert_eq!(summary.aggregate.total()?, census.aggregate().total()?);
    refuse(summary);
    Ok(())
}

#[test]
fn a_mismatched_census_still_reports_overflow_in_a_later_table() -> Result<()> {
    let size = row(b"k", b"v", 1);
    let mut census = CensusFold::empty();
    census.put((DOCS, DOCS), Timestamp(1), Interval::ALL, size)?;
    census.put((NOTES, DOCS), Timestamp(1), Interval::ALL, RowSize { index_bytes: u64::MAX, ..size })?;
    let mut rows = census.rows().clone();
    rows.insert((NOTES, NOTES), rows.get(&(DOCS, DOCS)).unwrap().clone());
    let mut bad = CensusFold::empty();
    assert_eq!(bad.install_rows(rows).unwrap_err().code, crate::errors::TOTALS_OUT_OF_RANGE);
    assert!(bad.rows().is_empty());
    Ok(())
}

#[test]
fn census_replacements_match_a_recount_of_each_table() -> Result<()> {
    let mut aggregate = Aggregate::default();
    let mut rows = BTreeMap::new();
    let (a, b, c) = ((DOCS, Iid([1; 16])), (DOCS, Iid([2; 16])), (NOTES, Iid([1; 16])));
    assert_recount(&aggregate, &rows);
    for (id, after) in [
        (a, Some(row(b"d/a", b"first", 3))),
        (a, Some(row(b"d/a", b"second", 1))),
        (b, Some(row(b"s/b", b"indexed", 7))),
        (c, Some(row(b"other", b"retained", 2))),
        (a, None),
        (b, None),
    ] {
        let before = match after {
            Some(size) => rows.insert(id, size),
            None => rows.remove(&id),
        };
        aggregate.replace(id.0, before, after)?;
        assert_recount(&aggregate, &rows);
    }
    assert_eq!(aggregate.table_count(), 1, "a table without a live row has no entry");
    Ok(())
}

#[test]
fn a_restored_census_takes_the_time_of_its_restore_and_gives_back_none() -> Result<()> {
    let a = (DOCS, Iid([1; 16]));
    let first = row(b"d/a", b"first", 3);
    let mut census = CensusFold::empty();
    census.put(a, Timestamp(3), Interval::ALL, first)?;
    let mut restored = census.clone();
    census.put(a, Timestamp(11), Interval::ALL, row(b"d/a", b"second", 7))?;
    assert_eq!(restored.succeed(&census, Timestamp(10)).unwrap_err().code, crate::errors::MOMENT_REGRESSED);
    assert_eq!(restored.moment_time(), Timestamp(3));
    restored.succeed(&census, Timestamp(15))?;
    assert_eq!((restored.time(), restored.moment_time()), (Timestamp(3), Timestamp(15)));
    assert_recount(restored.aggregate(), &BTreeMap::from([(a, first)]));
    Ok(())
}

#[test]
fn a_census_leaves_out_the_versions_of_an_earlier_table() -> Result<()> {
    let valid = Interval::new(Timestamp(1), Timestamp(50))?;
    let counting = |versions: &[(u8, u64)]| -> Result<CensusFold> {
        let mut fold = CensusFold::empty();
        for &(iid, version) in versions {
            let id = (Iid::MIN, Iid([iid; 16]));
            let at = Timestamp(version as i64);
            fold.apply(id, at, valid, EraseMark { time: at, version, ordinal: 0 }, CountedChange::Put(row(b"d/a", b"value", 0)))?;
        }
        Ok(fold)
    };
    let mut recorded = counting(&[(1, 3), (2, 4), (2, 9)])?;
    let mut present = counting(&[(2, 9)])?;
    for fold in [&mut recorded, &mut present] { fold.advance(Timestamp(12))?; }
    assert_ne!(recorded.aggregate(), present.aggregate());
    assert!(recorded.end_earlier_tables([(Iid::MIN, 5)])?);
    assert!(!present.end_earlier_tables([(Iid::MIN, 5)])?);
    assert_eq!(recorded.aggregate(), present.aggregate());
    assert!(!counting(&[(3, 0)])?.end_earlier_tables([(Iid::MIN, 5)])?);
    Ok(())
}

#[test]
fn replacing_a_version_of_equal_size_keeps_the_totals_and_updates_the_timeline() -> Result<()> {
    let id = (DOCS, NOTES);
    let measured = row(b"a", b"v", 1);
    let mut census = CensusFold::empty();
    census.put(id, Timestamp(1), Interval::ALL, measured)?;
    let held = census.clone();
    census.put(id, Timestamp(2), Interval::ALL, measured)?;
    assert!(census.aggregate().tables.ptr_eq(&held.aggregate().tables));
    assert_eq!(held.visible_version(DOCS, NOTES), Some((Timestamp(1), 0, 0)));
    assert_eq!(census.visible_version(DOCS, NOTES), Some((Timestamp(2), 0, 0)));

    let larger = RowSize { value_bytes: 10, ..measured };
    census.put(id, Timestamp(3), Interval::new(Timestamp(4), Timestamp(6))?, larger)?;
    assert!(census.aggregate().tables.ptr_eq(&held.aggregate().tables));
    census.advance(Timestamp(4))?;
    assert_eq!(census.aggregate().table(DOCS), Totals::from(larger));
    assert_eq!(held.aggregate().table(DOCS), Totals::from(measured));
    census.advance(Timestamp(6))?;
    assert_eq!(census.aggregate(), held.aggregate());
    Ok(())
}

#[test]
fn a_census_total_refuses_overflow_and_underflow_without_changing_the_totals() -> Result<()> {
    let mut aggregate = Aggregate::default();
    let large = RowSize { key_bytes: u64::MAX, value_bytes: 0, index_bytes: 0 };
    let small = row(b"s/key", b"value", 1);
    aggregate.replace(DOCS, None, Some(large))?;
    let before = aggregate.clone();
    assert!(aggregate.replace(DOCS, None, Some(small)).is_err());
    assert!(aggregate.replace(NOTES, Some(small), None).is_err());
    assert!(aggregate.replace(NOTES, Some(small), Some(small)).is_err());
    assert_eq!(aggregate, before);
    aggregate.replace(NOTES, None, Some(small))?;
    assert!(aggregate.total().is_err(), "each table fits, and their sum does not");
    Ok(())
}

#[test]
fn census_valid_time_and_erase_transitions_match_a_recount_of_committed_history() -> Result<()> {
    enum Event {
        Write(Interval, Option<RowSize>),
        Erase,
    }

    let key = b"d/key".as_slice();
    let first = row(key, b"old value", 19);
    let later = row(key, b"a replacement", 6);
    let history = [
        (1, Event::Write(Interval::ALL, Some(first))),
        (2, Event::Write(Interval::from_micros(4, 10)?, Some(later))),
        (3, Event::Write(Interval::from_micros(6, 8)?, None)),
        (11, Event::Write(Interval::from_micros(15, 20)?, Some(later))),
        (12, Event::Erase),
        (16, Event::Write(Interval::from_micros(18, 19)?, Some(first))),
    ];
    let mut timeline = RowTimeline::empty(Timestamp::MIN);
    let mut aggregate = Aggregate::default();
    for now in 0..=21 {
        let before = timeline.current();
        timeline.advance(Timestamp(now))?;
        for (_, event) in history.iter().filter(|(at, _)| *at == now) {
            match event {
                Event::Write(valid, size) => timeline.write(Timestamp(now), *valid, *size)?,
                Event::Erase => timeline.erase(Timestamp(now))?,
            }
        }
        aggregate.replace(DOCS, before, timeline.current())?;
        let recount_at = |valid_at| history.iter().rev().filter(|(at, _)| *at <= now)
            .find_map(|(_, event)| match event {
                Event::Write(valid, size) if valid.contains(Timestamp(valid_at)) => Some(*size),
                Event::Erase => Some(None),
                _ => None,
            }).flatten();
        let visible = recount_at(now);
        assert_eq!(timeline.current(), visible, "cut {now}");
        assert_recount(&aggregate, &visible.into_iter().map(|size| ((DOCS, Iid([1; 16])), size)).collect());
        let next_change = ((now + 1)..=22).find(|&at| recount_at(at) != visible).map(Timestamp);
        assert_eq!(timeline.next_change(), next_change, "cut {now}");
    }
    assert!(timeline.advance(Timestamp(20)).is_err());
    Ok(())
}

#[test]
fn census_inherited_erase_recounts_through_the_event_ordinal_and_the_valid_time_cut() -> Result<()> {
    use rtdb_fold_core::erasure::LineageErasures;
    use rtdb_format::event::{StoredEvent, StoredOperation};
    use rtdb_storage_encoding::{id::Iid, position::TxId, time::EventPosition};
    use rtdb_storage_encoding::id::{EntityId, TableRef};

    let table = TableRef::new("public", "docs");
    let keys = rtdb_keys::memory::lineage_keys();
    let table_id = table_id(&keys, &table);
    let subject = keys.table(&table).of(&EntityId::Binary(b"d/x".to_vec()));
    let other = keys.table(&table).of(&EntityId::Binary(b"d/y".to_vec()));
    let at = Timestamp(1);
    let later = Timestamp(3);
    let entries = [
        (subject, b"d/x".as_slice(), 1, Interval::ALL, "covered"),
        (other, b"d/y".as_slice(), 2, Interval::ALL, "untouched"),
        (subject, b"d/x".as_slice(), 3, Interval::new(later, Timestamp::MAX)?, "reinserted"),
    ];
    let mut census = CensusFold::empty();
    census.advance(at)?;
    let document = |key: &[u8], value: &str| StructFields::from([
        ("_id".into(), Value::Binary(stored(key))),
        ("v".into(), Value::Utf8(value.to_owned())),
    ]);
    for (iid, key, ordinal, valid_time, value) in entries {
        census.apply_event(&table, None, table_id, at, StoredEvent {
            position: Some(EventPosition { transaction: TxId(1), ordinal }), origin: None,
            iid, system_from: at, commit_position: 0, valid_time, entity_key: None,
            operation: StoredOperation::Put(document(key, value)), recency: None,
        })?;
    }
    let first = EraseMark { time: at, version: 1, ordinal: 1 };
    let mut whole = LineageErasures::default();
    whole.erase_through(&table, subject, first);
    let mut exact_first = LineageErasures::default();
    exact_first.erase_version(&table, subject, first, (at, 2));
    let mut exact_last = LineageErasures::default();
    exact_last.erase_version(&table, subject, EraseMark { ordinal: 3, ..first }, (at, 2));

    for (masks, hidden) in [(whole, 1), (exact_first, 1), (exact_last, 3)] {
        let mut unmasked = census.clone();
        let mut folded = census.clone();
        folded.apply_masks(at, &keys, std::iter::once(&table), &masks)?;
        for time in [at, later] {
            unmasked.advance(time)?;
            folded.advance(time)?;
            let mut visible = BTreeMap::<Iid, (u64, RowSize)>::new();
            for (iid, key, ordinal, valid, value) in entries {
                if valid.contains(time) {
                    visible.insert(iid, (ordinal, measure(&table, None, document(key, value))?.1));
                }
            }
            visible.retain(|iid, (ordinal, _)| *iid != subject || *ordinal != hidden);
            let visible = visible.into_iter().map(|(iid, (_, size))| ((table_id, iid), size)).collect();
            let projected = unmasked.aggregate_with_erases(&keys, std::iter::once(&table), &masks)?;
            assert_recount(&projected, &visible);
            assert_recount(folded.aggregate(), &visible);
        }
    }
    Ok(())
}

#[test]
fn census_native_secondary_index_bytes_measure_ordered_compound_ranked_and_reindex() -> Result<()> {
    use crate::meta::{BranchTable, IndexDefinition};
    use rtdb_schema_vocab::index_declaration::{IndexDeclaration, KindId};
    use rtdb_format::event::{StoredEvent, StoredOperation};
    use rtdb_storage_encoding::{position::TxId, time::EventPosition};
    use rtdb_storage_encoding::id::{EntityId, TableRef};

    let table = TableRef::new("public", "docs");
    let keys = rtdb_keys::memory::lineage_keys();
    let table_id = table_id(&keys, &table);
    let iid = keys.table(&table).of(&EntityId::Binary(stored(b"d/1")));
    let cells = StructFields::from([
        ("_id".into(), Value::Binary(stored(b"d/1"))),
        ("tag".into(), Value::Utf8("alpha".into())),
        ("rank".into(), Value::I64(42)),
        ("body".into(), Value::Utf8("hello world".into())),
    ]);
    let mut definition = BranchTable::default();
    definition.indexes.insert("by_tag".into(), IndexDefinition {
        name: "by_tag".into(), column: "tag".into(), additional_columns: Vec::new(),
    });
    definition.indexes.insert("by_tag_rank".into(), IndexDefinition {
        name: "by_tag_rank".into(), column: "tag".into(), additional_columns: vec!["rank".into()],
    });
    definition.indexes.insert("by_missing".into(), IndexDefinition {
        name: "by_missing".into(), column: "tag".into(), additional_columns: vec!["absent".into()],
    });
    definition.side_indexes.insert("body_search".into(), IndexDeclaration {
        table: table.clone(),
        name: "body_search".into(),
        kind: KindId::literal("search"),
        columns: vec!["body".into(), "absent".into()],
        partition_columns: Vec::new(),
        generation: 1,
        spec: vec![1, 0, 0],
    });

    let key_bytes = stored(b"d/1").len() as u64 + 1;
    let tag_bytes = value_bytes(&Value::Utf8("alpha".into()))?;
    let rank_bytes = value_bytes(&Value::I64(42))?;
    let body_bytes = value_bytes(&Value::Utf8("hello world".into()))?;
    let expected = (key_bytes + tag_bytes) + (key_bytes + tag_bytes + rank_bytes) + (key_bytes + body_bytes);
    let (_, sized) = measure(&table, Some(&definition), cells.clone())?;
    assert_eq!(sized.key_bytes, key_bytes);
    assert_eq!(sized.index_bytes, expected);
    assert_eq!(measure(&table, None, cells.clone())?.1.index_bytes, 0);

    let mut census = CensusFold::empty();
    let at = Timestamp(1);
    census.advance(at)?;
    census.apply_event(&table, None, table_id, at, StoredEvent {
        position: Some(EventPosition { transaction: TxId(1), ordinal: 1 }), origin: None,
        iid, system_from: at, commit_position: 0, valid_time: Interval::ALL, entity_key: None,
        operation: StoredOperation::Put(cells), recency: None,
    })?;
    assert_eq!(census.aggregate().table(table_id).index_bytes, 0);
    census.update_index_bytes((table_id, iid), at, &[(Interval::new(at, Timestamp::MAX)?, expected)])?;
    assert_eq!(census.aggregate().table(table_id).index_bytes, expected);
    census.update_index_bytes((table_id, iid), at, &[(Interval::new(at, Timestamp::MAX)?, 0)])?;
    assert_eq!(census.aggregate().table(table_id).index_bytes, 0);
    Ok(())
}

#[test]
fn measure_event_batch_put_matches_measure_across_types() -> Result<()> {
    use rtdb_budget::memory::MemoryBudget;
    use rtdb_format::event::{StoredEvent, StoredOperation};
    use rtdb_storage_encoding::{position::TxId, time::EventPosition};
    use std::sync::Arc;

    let table = TableRef::new("app", "notes");
    let budget = MemoryBudget::new(1 << 24);
    let cells = StructFields::from([
        ("_id".into(), Value::Binary(stored(b"p/1"))),
        (SystemColumn::WrittenBasis.name().into(), Value::Binary(vec![7; 24])),
        ("body".into(), Value::Utf8("hello world".into())),
        ("count".into(), Value::I64(42)),
        ("flag".into(), Value::Bool(true)),
        ("score".into(), Value::F64(3.5)),
        ("raw".into(), Value::Binary(vec![1, 2, 3])),
        ("missing".into(), Value::Null),
        ("units".into(), Value::list(vec![Value::Binary(b"u/1".to_vec()), Value::Binary(b"u/2".to_vec())])),
    ]);
    let event = StoredEvent {
        position: Some(EventPosition { transaction: TxId(1), ordinal: 1 }),
        origin: None,
        entity_key: None,
        iid: Iid([5; 16]),
        system_from: Timestamp(10),
        commit_position: 0,
        valid_time: Interval::ALL,
        operation: StoredOperation::Put(cells.clone()),
        recency: None,
    };
    let batch = crate::live::IndexBatch::from_events(&[event], &StructFields::new(), &budget)?;
    let expected = measure(&table, None, cells)?.1;
    let fast = measure_event_batch_put(batch.view(), batch.put_field_types(), 0, &table, None)?;
    assert_eq!(fast, expected);
    Ok(())
}
