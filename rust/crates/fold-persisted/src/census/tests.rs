use std::collections::BTreeMap;

use rtdb_fold_core::erasure::EraseMark;
use rtdb_format::census::CensusGroup;
use rtdb_value::place::{Selector, row_key};
use rtdb_value::{time::Interval, timestamp::Timestamp};

use super::*;

fn table() -> TableRef { TableRef::new("public", "docs") }

/// The storage key of the test row named `place/id`: its place is the name up to its first slash, so the families `d`
/// and `s` hold exactly the names starting `d/` and `s/`.
fn stored(name: &[u8]) -> Vec<u8> {
    let split = name.iter().position(|byte| *byte == b'/').unwrap_or(name.len());
    row_key(&name[..split], &name[split..])
}

fn register(version: u32) -> CensusRegister {
    CensusRegister::new(version, vec![
        CensusGroup { name: "data".into(), table: table(), selector: Selector::Family(b"d".to_vec()) },
        CensusGroup { name: "search".into(), table: table(), selector: Selector::Family(b"s".to_vec()) },
    ]).unwrap()
}

fn row(key: &[u8], value: &[u8], index_bytes: u64) -> RowSize {
    RowSize { key_bytes: key.len() as u64, value_bytes: value.len() as u64, index_bytes }
}

fn recount(rows: &BTreeMap<&[u8], RowSize>, prefix: Option<&[u8]>) -> Totals {
    rows.iter().filter(|(key, _)| match prefix {
        Some(prefix) => key.starts_with(prefix),
        None => !key.starts_with(b"d/") && !key.starts_with(b"s/"),
    }).fold(Totals::default(), |mut total, (_, size)| {
        total.live_keys += 1;
        total.logical_key_bytes += size.key_bytes;
        total.logical_value_bytes += size.value_bytes;
        total.index_bytes += size.index_bytes;
        total
    })
}

fn assert_recount(aggregate: &Aggregate, rows: &BTreeMap<&[u8], RowSize>) {
    assert_eq!(aggregate.groups().collect::<Vec<_>>(), vec![
        ("data", recount(rows, Some(b"d/"))),
        ("search", recount(rows, Some(b"s/"))),
    ]);
    assert_eq!(aggregate.ungrouped(), recount(rows, None));
}

#[test]
fn census_fold_roundtrip_preserves_current_rows_and_valid_time_transitions() -> Result<()> {
    use rtdb_value::id::Iid;

    let subject = (Iid::MIN, Iid([1; 16]));
    let ungrouped = (Iid::MIN, Iid([2; 16]));
    let original = row(b"d/a", b"first", 3);
    let next = row(b"d/a", b"overwrite", 5);
    let other = row(b"other", b"remaining", 2);
    let mut census = CensusFold::empty(register(1));
    census.put(subject, &table(), &stored(b"d/a"), Timestamp(1), Interval::ALL, original)?;
    census.put(ungrouped, &table(), &stored(b"other"), Timestamp(2), Interval::ALL, other)?;
    census.put(subject, &table(), &stored(b"d/a"), Timestamp(3), Interval::new(Timestamp(5), Timestamp(8))?, next)?;
    assert_recount(census.aggregate(), &BTreeMap::from([(&b"d/a"[..], original), (&b"other"[..], other)]));

    let mut encoded = Vec::new();
    ciborium::into_writer(&census, &mut encoded).unwrap();
    let mut census: CensusFold = ciborium::from_reader(encoded.as_slice()).unwrap();
    census.advance(Timestamp(5))?;
    assert_recount(census.aggregate(), &BTreeMap::from([(&b"d/a"[..], next), (&b"other"[..], other)]));
    census.delete(subject, Timestamp(6), Interval::new(Timestamp(6), Timestamp(7))?)?;
    assert_recount(census.aggregate(), &BTreeMap::from([(&b"other"[..], other)]));
    census.advance(Timestamp(7))?;
    assert_recount(census.aggregate(), &BTreeMap::from([(&b"d/a"[..], next), (&b"other"[..], other)]));
    census.erase(subject)?;
    census.advance(Timestamp(8))?;
    assert_recount(census.aggregate(), &BTreeMap::from([(&b"other"[..], other)]));
    Ok(())
}

#[test]
fn census_replacements_match_a_recount_of_grouped_and_ungrouped_keys() -> Result<()> {
    let mut aggregate = Aggregate::empty(register(1));
    let mut rows = BTreeMap::new();
    assert_recount(&aggregate, &rows);
    for (key, after) in [
        (&b"d/a"[..], Some(row(b"d/a", b"first", 3))),
        (&b"d/a"[..], Some(row(b"d/a", b"second", 1))),
        (&b"s/b"[..], Some(row(b"s/b", b"indexed", 7))),
        (&b"other"[..], Some(row(b"other", b"retained", 2))),
        (&b"d/a"[..], None),
        (&b"s/b"[..], None),
    ] {
        let before = match after {
            Some(size) => rows.insert(key, size),
            None => rows.remove(key),
        };
        aggregate.replace(&table(), &stored(key), before, after)?;
        assert_recount(&aggregate, &rows);
    }
    Ok(())
}

#[test]
fn merged_census_shards_match_a_recount_of_the_disjoint_union() -> Result<()> {
    let mut rows = BTreeMap::new();
    let mut merged = Aggregate::empty(register(1));
    for shard in [
        &[(&b"d/one"[..], b"one".as_slice(), 5), (b"other", b"outside", 0)][..],
        &[(b"d/two", b"two", 3), (b"s/three", b"three", 17)],
    ] {
        let mut aggregate = Aggregate::empty(register(1));
        for &(key, value, index) in shard {
            let size = row(key, value, index);
            rows.insert(key, size);
            aggregate.replace(&table(), &stored(key), None, Some(size))?;
        }
        merged.merge(&aggregate)?;
        assert_recount(&merged, &rows);
    }
    let before = merged.clone();
    assert!(merged.merge(&Aggregate::empty(register(2))).is_err());
    assert_eq!(merged, before);
    Ok(())
}

#[test]
fn census_moment_matches_the_brute_force_integral_across_restore_and_erase() -> Result<()> {
    let a = (Iid::MIN, Iid([1; 16]));
    let b = (Iid::MIN, Iid([2; 16]));
    let first = row(b"d/a", b"first", 3);
    let second = row(b"d/a", b"second", 7);
    let other = row(b"other", b"ungrouped", 0);
    let mut census = CensusFold::empty(register(1));
    census.put(a, &table(), &stored(b"d/a"), Timestamp(3), Interval::ALL, first)?;
    let mut restored = census.clone();
    census.put(a, &table(), &stored(b"d/a"), Timestamp(7), Interval::ALL, second)?;
    census.put(b, &table(), &stored(b"other"), Timestamp(11), Interval::ALL, other)?;
    let before_restore = restored.aggregate().clone();
    assert_eq!(restored.restore_moments(&census, Timestamp(10)).unwrap_err().code, crate::errors::MOMENT_REGRESSED);
    assert_eq!(restored.aggregate(), &before_restore);
    assert_eq!(restored.moment_time(), Timestamp(3));
    restored.restore_moments(&census, Timestamp(15))?;
    assert_eq!(restored.time(), Timestamp(3));
    assert_eq!(restored.moment_time(), Timestamp(15));
    restored.advance(Timestamp(21))?;
    restored.erase(a)?;

    let brute = |segments: &[(u128, RowSize)]| {
        let mut area = [0; 4];
        for &(duration, size) in segments {
            for (area, value) in area.iter_mut().zip(Totals::from(size).values()) {
                *area += duration * u128::from(value);
            }
        }
        area
    };
    let integral = |group: GroupTotals| -> [u128; 4] {
        let values = group.totals.values();
        std::array::from_fn(|index| (u128::from(values[index]) * 25).wrapping_sub(group.moments[index].value()))
    };
    let data = restored.aggregate().group_moments().next().unwrap().1;
    assert_eq!(integral(data), brute(&[(4, first), (8, second), (6, first)]));
    assert_eq!(integral(restored.aggregate().ungrouped_moments()), brute(&[(4, other)]));
    Ok(())
}

#[test]
fn a_census_leaves_out_the_versions_of_an_earlier_table() -> Result<()> {
    let bucket = register(1).bucket(&table(), &stored(b"d/a"));
    let valid = Interval::new(Timestamp(1), Timestamp(50))?;
    let counting = |versions: &[(u8, u64)]| -> Result<CensusFold> {
        let mut fold = CensusFold::empty(register(1));
        for &(iid, version) in versions {
            let id = (Iid::MIN, Iid([iid; 16]));
            let at = Timestamp(version as i64);
            let put = CountedPut::in_group(bucket, row(b"d/a", b"value", 0));
            fold.apply(id, at, valid, EraseMark { time: at, version, ordinal: 0 }, CountedChange::Put(put))?;
        }
        Ok(fold)
    };
    let mut recorded = counting(&[(1, 3), (2, 4), (2, 9)])?;
    let mut present = counting(&[(2, 9)])?;
    for fold in [&mut recorded, &mut present] { fold.advance(Timestamp(12))?; }
    let table = table();
    let other = TableRef::new("public", "other");
    let same = |left: &CensusFold, right: &CensusFold, named| left.same_but_for_moments_of(right, &[(named, Iid::MIN)].into());
    assert!(!same(&recorded, &present, &table));
    assert!(recorded.end_earlier_tables([(Iid::MIN, 5)])?);
    assert!(!present.end_earlier_tables([(Iid::MIN, 5)])?);
    assert!(same(&recorded, &present, &table));
    assert_ne!(recorded.aggregate(), present.aggregate(), "the earlier rows were weighed until now");
    assert!(!same(&recorded, &present, &other), "the rows of another table explain no moment of this one");
    assert!(recorded.aggregate().groups().eq(present.aggregate().groups()));
    assert!(!counting(&[(3, 0)])?.end_earlier_tables([(Iid::MIN, 5)])?);
    Ok(())
}

#[test]
fn census_moment_merge_adds_the_integrals_at_a_common_cut() -> Result<()> {
    let mut merged = Aggregate::empty(register(1));
    for (iid, from, until) in [(1, 5, 11), (2, 8, 15)] {
        let mut fold = CensusFold::empty(register(1));
        let id = (Iid::MIN, Iid([iid; 16]));
        fold.put(id, &table(), &stored(b"outside"), Timestamp(from), Interval::ALL, row(b"outside", b"value", 1))?;
        fold.advance(Timestamp(until))?;
        fold.erase(id)?;
        merged.merge(fold.aggregate())?;
    }
    let quantity = merged.ungrouped_moments();
    assert_eq!(quantity.totals, Totals::default());
    assert_eq!(0u128.wrapping_sub(quantity.moments[0].value()), 13);
    Ok(())
}

#[test]
fn a_census_counter_refuses_overflow_and_underflow_without_changing_the_totals() -> Result<()> {
    let mut aggregate = Aggregate::empty(register(1));
    let large = RowSize { key_bytes: u64::MAX, value_bytes: 0, index_bytes: 0 };
    let small = row(b"s/key", b"value", 1);
    aggregate.replace(&table(), &stored(b"s/large"), None, Some(large))?;
    let before = aggregate.clone();
    assert!(aggregate.replace(&table(), &stored(b"s/key"), None, Some(small)).is_err());
    assert!(aggregate.replace(&table(), &stored(b"d/missing"), Some(small), None).is_err());
    assert_eq!(aggregate, before);
    let mut shard = Aggregate::empty(register(1));
    shard.replace(&table(), &stored(b"d/key"), None, Some(small))?;
    shard.replace(&table(), &stored(b"s/key"), None, Some(small))?;
    assert!(aggregate.merge(&shard).is_err());
    assert_eq!(aggregate, before);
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
    let mut aggregate = Aggregate::empty(register(1));
    for now in 0..=21 {
        let before = timeline.current();
        timeline.advance(Timestamp(now))?;
        for (_, event) in history.iter().filter(|(at, _)| *at == now) {
            match event {
                Event::Write(valid, size) => timeline.write(Timestamp(now), *valid, *size)?,
                Event::Erase => timeline.erase(Timestamp(now))?,
            }
        }
        aggregate.replace(&table(), &stored(key), before, timeline.current())?;
        let recount_at = |valid_at| history.iter().rev().filter(|(at, _)| *at <= now)
            .find_map(|(_, event)| match event {
                Event::Write(valid, size) if valid.contains(Timestamp(valid_at)) => Some(*size),
                Event::Erase => Some(None),
                _ => None,
            }).flatten();
        let visible = recount_at(now);
        assert_eq!(timeline.current(), visible, "cut {now}");
        assert_recount(&aggregate, &visible.into_iter().map(|size| (key, size)).collect());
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
    use rtdb_value::{id::{EntityId, Iid, TableRef}, position::TxId, time::EventPosition};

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
    let mut census = CensusFold::empty(register(1));
    census.advance(at)?;
    let document = |key: &[u8], value: &str| StructFields::from([
        ("_id".into(), Value::Binary(stored(key))),
        ("v".into(), Value::Utf8(value.to_owned())),
    ]);
    for (iid, key, ordinal, valid_time, value) in entries {
        census.apply_event(&table, None, table_id, at, StoredEvent {
            admission: None,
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
            let mut visible = BTreeMap::<Iid, (u64, &[u8], RowSize)>::new();
            for (iid, key, ordinal, valid, value) in entries {
                if valid.contains(time) {
                    visible.insert(iid, (ordinal, key, measure(&table, None, document(key, value))?.1));
                }
            }
            visible.retain(|iid, (ordinal, _, _)| *iid != subject || *ordinal != hidden);
            let visible = visible.into_values().map(|(_, key, size)| (key, size)).collect();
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
    use rtdb_format::derived::{IndexDeclaration, KindId};
    use rtdb_format::event::{StoredEvent, StoredOperation};
    use rtdb_value::{id::{EntityId, TableRef}, position::TxId, time::EventPosition};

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

    let mut census = CensusFold::empty(register(1));
    let at = Timestamp(1);
    census.advance(at)?;
    census.apply_event(&table, None, table_id, at, StoredEvent {
        admission: None,
        position: Some(EventPosition { transaction: TxId(1), ordinal: 1 }), origin: None,
        iid, system_from: at, commit_position: 0, valid_time: Interval::ALL, entity_key: None,
        operation: StoredOperation::Put(cells), recency: None,
    })?;
    assert_eq!(census.aggregate().groups().next().unwrap().1.index_bytes, 0);
    census.update_index_bytes((table_id, iid), at, &[(Interval::new(at, Timestamp::MAX)?, expected)])?;
    assert_eq!(census.aggregate().groups().next().unwrap().1.index_bytes, expected);
    census.update_index_bytes((table_id, iid), at, &[(Interval::new(at, Timestamp::MAX)?, 0)])?;
    assert_eq!(census.aggregate().groups().next().unwrap().1.index_bytes, 0);
    Ok(())
}
