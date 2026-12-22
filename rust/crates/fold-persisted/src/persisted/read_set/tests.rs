use super::*;

#[test]
fn changing_the_read_cut_discards_predecessor_reaction_keys() {
    use rtdb_typed::{changes::{KeySelector, lanes::{LaneCount, Layout}}, model::TableName, submit::reaction::ReactionInterest};
    use rtdb_value::coord::{Cut as Basis, Version};

    let cut = |version| Cut { basis: Basis::new([1; 16], version), system_time: Timestamp(version as i64) };
    let enrollment = ReactionInterest::new_keyed(uuid::Uuid::from_u128(74), TableName::new("app", "jobs").unwrap(),
        None, KeySelector::DeclaredColumn("tenant".into()), LaneCount::ONE).unwrap();
    let mut reads = ReadSet::new(cut(1));
    reads.settled_deadlines.insert(enrollment.id, None);
    reads.reaction_keys = Some(DeclaredReactionKeys::from_interests([&enrollment]));
    let layout = Layout { generation: Version(1), count: LaneCount::ONE };
    reads.reaction_layouts.insert(enrollment.id, ([7; 32], layout));
    let same = reads.rebase(cut(1), ReadSet::new(cut(1))).unwrap();
    assert!(same.settled_deadlines.contains_key(&enrollment.id));
    assert!(same.reaction_keys().is_some());
    assert_eq!(same.reaction_layout(enrollment.id), Some(([7; 32], layout)));
    let newer = same.rebase(cut(2), ReadSet::new(cut(2))).unwrap();
    assert!(newer.settled_deadlines.is_empty());
    assert!(newer.reaction_keys().is_none());
    assert_eq!(newer.reaction_layout(enrollment.id), None);
}

fn put(iid: u8, system_from: i64, valid: (i64, i64), cells: StructFields<Value>) -> StoredEvent {
    StoredEvent {
        admission: None,
        position: None, origin: None, commit_position: 0, entity_key: None, iid: Iid([iid; 16]),
        system_from: Timestamp(system_from), valid_time: rtdb_value::time::Interval::new(Timestamp(valid.0), Timestamp(valid.1)).unwrap(),
        operation: StoredOperation::Put(cells), recency: None,
    }
}


#[test]
fn a_history_page_is_omitted_only_below_every_selected_iids_settling_version() {
    let iids = [Iid([1; 16]), Iid([2; 16])];
    let mut covered = visible::VisibleHistory::default();
    covered.insert(put(1, 100, (i64::MIN, i64::MAX), StructFields::new()));
    let mut partial = visible::VisibleHistory::default();
    partial.insert(put(2, 101, (0, i64::MAX), StructFields::new()));
    let histories = [SoughtHistory::Visible(covered), SoughtHistory::Visible(partial)];
    let first_only = Some((iids[0], iids[0]));

    assert!(!needs_history_page(&iids, &histories, first_only, Some(Timestamp(99))));
    assert!(needs_history_page(&iids, &histories, first_only, Some(Timestamp(100))));
    assert!(needs_history_page(&iids, &histories, first_only, None));
    assert!(needs_history_page(&iids, &histories, None, Some(Timestamp(99))));
    assert!(needs_history_page(&iids[..1], &[SoughtHistory::<StoredEvent>::Retained(Vec::new())], first_only, Some(Timestamp(99))));
}

#[test]
fn a_seek_prunes_by_payload_bounds_only_within_one_byte_type_and_refuses_an_id_outside_it_with_no_byte_order() {
    fn binary(key: &[u8]) -> EntityId { EntityId::Binary(key.to_vec()) }
    let table = TableRef::new("public", "bytes");
    let within = TypedRange::between(&binary(b"b"), Some(&binary(b"d"))).unwrap();
    let seek = KeySeek { range: &within, reverse: false, wanted: None };
    assert_eq!(seek.payload(), Some((&b"b"[..], &b"d"[..])));
    assert!(!seek.meets(Some(&(b"d".to_vec(), b"e".to_vec()))), "a page above the range");
    assert!(seek.meets(Some(&(b"a".to_vec(), b"c".to_vec()))));
    let open = TypedRange::between(&binary(b"b"), None).unwrap();
    assert_eq!(KeySeek { range: &open, ..seek }.payload(), Some((&b"b"[..], &b""[..])), "unbounded above within binary");

    assert_eq!(seek.nominee(&table, &Value::Binary(b"c".to_vec()), Iid::MIN).unwrap(), Some((binary(b"c").handle_bytes(), Iid::MIN)));
    assert_eq!(seek.nominee(&table, &Value::Binary(b"d".to_vec()), Iid::MIN).unwrap(), None);
    assert_eq!(seek.nominee(&table, &Value::Utf8("c".into()), Iid::MIN).unwrap(), None, "a string is not a binary id");
    assert_eq!(seek.nominee(&table, &Value::I64(3), Iid::MIN).unwrap_err().code, crate::errors::UNORDERED_ID);

    let everything = TypedRange::new(Vec::new(), None).unwrap();
    let whole = KeySeek { range: &everything, ..seek };
    assert_eq!(whole.payload(), None, "a range across types");
    assert!(whole.meets(Some(&(b"x".to_vec(), b"y".to_vec()))));
    assert!(whole.nominee(&table, &Value::I64(3), Iid::MIN).unwrap().is_some(), "an id the range holds, whatever its type");
    assert!(!whole.settled(&binary(b"a").handle_bytes(), Some(Some(&(b"b".to_vec(), b"c".to_vec()))), None), "settles only past the last page");
}

#[test]
fn missing_identity_cannot_drain_a_bounded_nomination() {
    let allowance = RowWindowAllowance::new(std::num::NonZeroUsize::MIN);
    assert_eq!(allowance.nomination_id(None).unwrap_err().code, crate::errors::CORRUPT_PAGE);
}

#[test]
fn settlement_waits_for_both_live_and_page_ties_in_each_direction() {
    let binary = |key| EntityId::Binary(vec![key]);
    let range = TypedRange::between(&binary(1), Some(&binary(9))).unwrap();
    let pending = [2, 4, 6].map(|key| (binary(key).handle_bytes(), Iid::MIN)).into_iter().collect();
    let overlap = (vec![4], vec![4]);
    for reverse in [false, true] {
        let seek = KeySeek { range: &range, reverse, wanted: Some(3) };
        let first = [if reverse { 6 } else { 2 }];
        assert_eq!(seek.settled_prefix(&pending, 3, Some(None), None), 0);
        assert_eq!(seek.settled_prefix(&pending, 3, Some(Some(&overlap)), Some(&first)), 0);
        assert_eq!(seek.settled_prefix(&pending, 3, Some(Some(&overlap)), None), 1);
        assert_eq!(seek.settled_prefix(&pending, 3, None, Some(&[4])), 1);
        assert_eq!(seek.settled_prefix(&pending, 2, None, None), 2);
        assert_eq!(seek.settled_prefix(&pending, 3, None, None), 3);
    }
}

#[tokio::test]
async fn a_bounded_live_unit_seek_nominates_only_the_requested_prefix_in_each_direction() {
    use crate::live::{IndexBatch, LiveIndex, StagedWrite, TableWrite};
    use rtdb_format::trie::TrieConfig;
    use rtdb_value::position::{TransactionKey, TxId};

    let memory = MemoryBudget::new(1 << 24);
    let storage = Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic()));
    let table = TableRef::new("app", "rows$units");
    let event = |id, key| put(id, 1, (i64::MIN, i64::MAX), StructFields::from([("_id".into(), Value::Binary(key))]));
    let mut events = (1..=64).map(|id| event(id, vec![b'a', id])).collect::<Vec<_>>();
    events.extend([event(70, b"target:first".to_vec()), event(71, b"target:last".to_vec())]);
    events.extend((0..=SEEK_HISTORY_BATCH as u16).map(|ordinal| {
        let suffix = ordinal.to_be_bytes();
        let mut row = event(0, [b"wide:".as_slice(), &suffix].concat());
        row.iid.0[14..].copy_from_slice(&suffix);
        row
    }));
    let batch = IndexBatch::copy_events(&events, &StructFields::new(), &memory).unwrap();
    let write = TableWrite::new(StructFields::new(), Some(batch));
    let tx = TransactionKey { tx_id: TxId(1), system_time: Timestamp(1) };
    let staged = StagedWrite::new(tx, None, BTreeMap::from([(table.clone(), write)])).unwrap();
    let live = LiveIndex::new(None, TrieConfig::default()).apply(&staged).unwrap();
    let snapshot = Snapshot::new(Arc::default(), Arc::default(), Arc::new(live), rtdb_keys::memory::lineage_keys());
    let reader = Reader::whole(snapshot, &storage, memory);
    let range = TypedRange::between(&EntityId::Binary(b"target:".to_vec()), Some(&EntityId::Binary(b"target;".to_vec()))).unwrap();
    let seeks = [false, true].map(|reverse| KeySeek { range: &range, reverse, wanted: Some(1) });
    let seen = reader.seek(&table, &seeks, &|events| !events.is_empty(), SeekVersions::Visible, None, &mut |_| Ok(())).await.unwrap();
    assert_eq!(seen.entries[0][0].0, EntityId::Binary(b"target:first".to_vec()));
    assert_eq!(seen.entries[1][0].0, EntityId::Binary(b"target:last".to_vec()));
    assert_eq!(seen.work.versions, 2);

    let wide = TypedRange::between(&EntityId::Binary(b"wide:".to_vec()), Some(&EntityId::Binary(b"wide;".to_vec()))).unwrap();
    let seek = KeySeek { range: &wide, reverse: false, wanted: None };
    let seen = reader.seek(&table, &[seek], &|events| !events.is_empty(), SeekVersions::Visible, None, &mut |_| Ok(())).await.unwrap();
    assert_eq!(seen.entries[0].len(), SEEK_HISTORY_BATCH + 1);
    assert_eq!(seen.work.versions, (SEEK_HISTORY_BATCH + 1) as u64);

    let wanted = std::num::NonZeroUsize::new(4).unwrap();
    let mut allowance = RowWindowAllowance::new(wanted);
    let bounded = KeySeek { wanted: Some(wanted.get()), ..seek };
    let seen = reader.seek(&table, &[bounded], &|_| true, SeekVersions::Visible, Some(&mut allowance), &mut |_| Ok(())).await.unwrap();
    assert_eq!(seen.entries[0].len(), wanted.get());
    assert_eq!(seen.work.versions, wanted.get() as u64);
    assert_eq!(seen.work.pages, 0);
    allowance.live_rows = rtdb_value::budget::Budget::new(0);
    let refused = reader.seek(&table, &[bounded], &|_| true, SeekVersions::Visible, Some(&mut allowance), &mut |_| Ok(())).await.unwrap_err();
    assert_eq!(refused.code, rtdb_value::errors::ROW_PAGE_UNBOUNDED);
}

#[tokio::test]
async fn a_columnar_seek_keeps_hidden_put_coverage_without_a_document() {
    use crate::live::{IndexBatch, LiveIndex, StagedWrite, TableWrite};
    use rtdb_format::trie::TrieConfig;
    use rtdb_value::position::{TransactionKey, TxId};

    let memory = MemoryBudget::new(1 << 24);
    let storage = Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic()));
    let table = TableRef::new("app", "rows");
    let make = |time| put(1, time, (i64::MIN, i64::MAX), StructFields::from([
        ("_id".into(), Value::Binary(b"key".to_vec())),
    ]));
    let live = LiveIndex::new(None, TrieConfig::default());
    let live = [1, 2].into_iter().fold(live, |live, time| {
        let batch = IndexBatch::copy_events(&[make(time)], &StructFields::new(), &memory).unwrap();
        let write = TableWrite::new(StructFields::new(), Some(batch));
        let tx = TransactionKey { tx_id: TxId(time), system_time: Timestamp(time) };
        let staged = StagedWrite::new(tx, live.latest_completed_tx(), BTreeMap::from([(table.clone(), write)])).unwrap();
        live.apply(&staged).unwrap()
    });
    let snapshot = Snapshot::new(Arc::default(), Arc::default(), Arc::new(live), rtdb_keys::memory::lineage_keys());
    let reader = Reader::whole(snapshot, &storage, memory);
    let range = TypedRange::between(&EntityId::Binary(b"key".to_vec()), Some(&EntityId::Binary(b"key\0".to_vec()))).unwrap();
    let seeks = [KeySeek { range: &range, reverse: false, wanted: Some(1) }];
    let project = |event: &EventRef<'_>| {
        Ok((event.header().system_from == Timestamp(1)).then_some(b"old".to_vec()))
    };
    let open = reader.projection(&table, &project);
    let seen = reader.seek_projecting(&table, &seeks, &|_| true, SeekVersions::Visible, None, &open, &mut |_| Ok(())).await.unwrap();
    let (id, history) = &seen.entries[0][0];
    assert_eq!(id, &EntityId::Binary(b"key".to_vec()));
    assert_eq!(history.len(), 1);
    assert_eq!(history[0].header.system_from, Timestamp(2));
    assert_eq!(history[0].header.op, EventOp::Put);
    assert!(history[0].put.is_none());

    let (direct, work) = reader.seek_iids_projecting_with_zone_map(
        &table, &[Iid::MIN, make(1).iid, Iid::MAX], None, SeekVersions::Visible,
        &open, None, None, &mut |_| Ok(()),
    ).await.unwrap();
    assert_eq!(work, OrderedWork { pages: 0, versions: 2 });
    assert!(direct[0].is_empty() && direct[2].is_empty());
    assert_eq!(direct[1].len(), history.len());
    assert_eq!(direct[1][0].header.system_from, history[0].header.system_from);
    assert_eq!(direct[1][0].put, history[0].put);
}

#[test]
fn a_row_window_refuses_work_above_the_limit_plus_one_block() {
    let wanted = std::num::NonZeroUsize::new(4).unwrap();
    let mut allowance = RowWindowAllowance::new(wanted);
    let page_limit = rtdb_format::trie::TrieConfig::default().page_limit();
    let maximum = wanted.get() + page_limit;
    allowance.read(maximum).unwrap();
    assert_eq!(allowance.read(1).unwrap_err().code, rtdb_value::errors::ROW_PAGE_UNBOUNDED);
    let persisted_max = allowance.remaining_persisted();
    assert!(persisted_max >= 16 * page_limit);
    allowance.read_persisted(persisted_max).unwrap();
    assert_eq!(allowance.read_persisted(1).unwrap_err().code, rtdb_value::errors::ROW_PAGE_UNBOUNDED);
    for _ in 0..maximum {
        allowance.retain().unwrap();
        allowance.examine_history_header().unwrap();
    }
    assert_eq!(allowance.retain().unwrap_err().code, rtdb_value::errors::ROW_PAGE_UNBOUNDED);
    assert_eq!(allowance.examine_history_header().unwrap_err().code, rtdb_value::errors::ROW_PAGE_UNBOUNDED);
}

#[test]
fn key_seek_identifies_exact_binary_points_only() {
    let key = b"place\0id".to_vec();
    let mut hi = key.clone();
    hi.push(0);
    let point = TypedRange::between(&EntityId::Binary(key.clone()), Some(&EntityId::Binary(hi))).unwrap();
    let point_seek = KeySeek { range: &point, reverse: false, wanted: Some(1) };
    assert_eq!(point_seek.exact_binary_point(), Some(key.as_slice()));

    let prefix = TypedRange::between(&EntityId::Binary(b"bench/u2/".to_vec()), Some(&EntityId::Binary(b"bench/u20".to_vec()))).unwrap();
    let prefix_seek = KeySeek { range: &prefix, reverse: false, wanted: Some(256) };
    assert_eq!(prefix_seek.exact_binary_point(), None);

    let wide = TypedRange::between(&EntityId::Binary(b"abc".to_vec()), Some(&EntityId::Binary(b"abc\0\0".to_vec()))).unwrap();
    assert_eq!(KeySeek { range: &wide, reverse: false, wanted: Some(1) }.exact_binary_point(), None);

    let string_point = TypedRange::between(&EntityId::String("abc".into()), Some(&EntityId::String("abc\0".into()))).unwrap();
    assert_eq!(KeySeek { range: &string_point, reverse: false, wanted: Some(1) }.exact_binary_point(), None);
}

#[test]
fn the_newest_version_covering_the_valid_time_is_visible() {
    let old = StructFields::from([("v".into(), Value::I64(1))]);
    let new = StructFields::from([("v".into(), Value::I64(2))]);
    let mut events = vec![put(1, 10, (0, i64::MAX), old.clone()), put(1, 20, (15, i64::MAX), new.clone())];
    newest_first(&mut events);
    assert_eq!(visible_at(&events, Timestamp(5)), Some(&old));
    assert_eq!(visible_at(&events, Timestamp(30)), Some(&new));
    events.push(StoredEvent { operation: StoredOperation::Erase, ..put(1, 30, (0, i64::MAX), StructFields::new()) });
    newest_first(&mut events);
    assert_eq!(visible_at(&events, Timestamp(30)), None);
    assert_eq!(visible_at(&events, Timestamp(5)), None);
    let reinserted = StructFields::from([("v".into(), Value::I64(3))]);
    events.push(put(1, 40, (15, i64::MAX), reinserted.clone()));
    newest_first(&mut events);
    assert_eq!(visible_at(&events, Timestamp(30)), Some(&reinserted), "a version written after an erase is visible");
    assert_eq!(visible_at(&events, Timestamp(5)), None, "versions before the erase stay erased");
}

fn footprint(position: u64, table: &TableRef, rows: &[(u8, Option<&[u8]>)]) -> ReadFootprint {
    let touch = TableTouch { whole: false, whole_ranges: false, rows: rows.iter().map(|(iid, key)| (Iid([*iid; 16]), key.map(<[u8]>::to_vec))).collect() };
    ReadFootprint { position, tables: Some(BTreeMap::from([(table.clone(), touch)])) }
}

fn coverage_read(position: u64, coverage: crate::index::SectionCoverage) -> ReadSet {
    let mut set = read_at(position);
    set.coverages.insert((TableRef::new("app", "parts"), [7; 32], 3), coverage);
    set
}

#[test]
fn refreshed_clearance_replaces_the_snapshot_verdict() -> Result<()> {
    let table = TableRef::new("app", "parts");
    let range = CountRange::TotalClearance {
        identity: [7; 32], generation: 3, scope: b"one".to_vec(), token: [8; 32], at: Timestamp(10),
    };
    let mut before = read_at(5);
    let mut after = read_at(6);
    before.clearance.insert((table.clone(), range.clone()), GroupSupport { presence: 2, support: 2 });
    after.clearance.insert((table.clone(), range.clone()), GroupSupport { presence: 3, support: 2 });
    let touched = before.touched(5, &[&footprint(6, &table, &[(1, None)])]);
    assert!(touched.contains(&ReadKey::Count { table: table.clone(), range: range.clone() }));
    let rebased = before.rebase(after.cut(), after)?;
    assert!(!rebased.clearance(&table, &range)?.clears());
    Ok(())
}

#[test]
fn clearance_adopts_presence_and_support_at_the_same_cut() -> Result<()> {
    let table = TableRef::new("app", "parts");
    let range = CountRange::TotalClearance {
        identity: [7; 32], generation: 3, scope: b"one".to_vec(), token: [8; 32], at: Timestamp(10),
    };
    let read = |presence, support| {
        let mut set = read_at(5);
        set.clearance.insert((table.clone(), range.clone()), GroupSupport { presence, support });
        set
    };
    let mut covered = read(2, 2);
    covered.adopt(read(0, 0))?;
    assert!(covered.clearance(&table, &range)?.clears());
    covered.adopt(read(3, 2))?;
    assert_eq!(covered.clearance(&table, &range)?, GroupSupport { presence: 5, support: 4 });
    assert!(!covered.clearance(&table, &range)?.clears());
    Ok(())
}

/// SHARD-v2 ix-guard: the coverage of a placed table's index is the conjunction of every owner's answer at the
/// basis. One owner lacking a section makes the whole lack it, and the owners adopted are counted, so a caller
/// holding the number it asked sees an omitted owner.
#[test]
fn adopted_coverage_is_the_conjunction_of_every_owner_and_counts_the_owners_that_answered() {
    use crate::index::SectionCoverage;
    let table = TableRef::new("app", "parts");
    let covered = SectionCoverage { held: 2, missing: 0, owners: 1, stalled: None };
    let lacking = SectionCoverage { held: 1, missing: 1, owners: 1, stalled: None };

    let mut both = coverage_read(5, covered.clone());
    both.adopt(coverage_read(5, covered.clone())).unwrap();
    let joined = both.coverage(&table, &[7; 32], 3).unwrap();
    assert!(joined.complete() && joined.owners == 2, "two covered owners cover");

    let mut one_lacks = coverage_read(5, covered.clone());
    one_lacks.adopt(coverage_read(5, lacking)).unwrap();
    let joined = one_lacks.coverage(&table, &[7; 32], 3).unwrap();
    assert!(!joined.complete() && joined.owners == 2, "an owner without its section uncovers the table");

    let alone = coverage_read(5, covered.clone());
    assert_eq!(alone.coverage(&table, &[7; 32], 3).unwrap().owners, 1, "an owner left out shows as one answer fewer");
    assert!(alone.coverage(&table, &[7; 32], 4).is_err(), "a generation not read is a miss, not an answer");
    assert!(alone.contains(&ReadKey::Coverage { table: table.clone(), identity: [7; 32], generation: 3 }));
}

#[test]
fn section_coverage_is_recomputed_at_the_decision_basis() {
    use crate::index::SectionCoverage;

    let table = TableRef::new("app", "parts");
    let covered = SectionCoverage { held: 1, missing: 0, owners: 1, stalled: None };
    let missing = SectionCoverage { held: 1, missing: 1, owners: 1, stalled: None };
    let earlier = coverage_read(4, covered.clone());
    let same = earlier.clone().rebase(read_at(4).cut(), read_at(4)).unwrap();
    assert_eq!(same.coverage(&table, &[7; 32], 3).unwrap(), covered);

    let later = read_at(5);
    let stale = earlier.clone().rebase(later.cut(), later).unwrap();
    assert!(stale.coverage(&table, &[7; 32], 3).is_err());

    let later = coverage_read(5, missing.clone());
    let fresh = earlier.rebase(later.cut(), later).unwrap();
    assert_eq!(fresh.coverage(&table, &[7; 32], 3).unwrap(), missing);
}

/// A write to the table may add a file or a segment: its coverage is read again, and a write elsewhere leaves it.
#[test]
fn a_write_to_the_table_touches_its_coverage_read() {
    let table = TableRef::new("app", "parts");
    let set = coverage_read(4, crate::index::SectionCoverage { held: 1, missing: 0, owners: 1, stalled: None });
    let there = footprint(5, &table, &[(1, None)]);
    let elsewhere = footprint(5, &TableRef::new("app", "other"), &[(1, None)]);
    assert!(set.touched(4, &[&there]).contains(&ReadKey::Coverage { table: table.clone(), identity: [7; 32], generation: 3 }));
    assert!(!set.touched(4, &[&elsewhere]).iter().any(|key| matches!(key, ReadKey::Coverage { .. })));
}

fn read_at(position: u64) -> ReadSet {
    ReadSet::new(Cut { basis: rtdb_value::coord::Cut::new([1; 16], position), system_time: Timestamp(position as i64) })
}

#[test]
fn a_read_set_is_touched_only_where_a_later_write_meets_its_keys() {
    let table = TableRef::new("public", "notes");
    let other = TableRef::new("public", "other");
    let row = |iid: u8, key: &[u8]| (key.to_vec(), vec![put(iid, 1, (0, i64::MAX), StructFields::from([("_id".into(), Value::Binary(key.to_vec()))]))]);
    let mut set = read_at(4);
    set.points.insert((table.clone(), Iid([1; 16])), Vec::new());
    set.points.insert((table.clone(), Iid([2; 16])), Vec::new());
    set.seeks.insert((table.clone(), b"p1/".to_vec(), b"p10".to_vec()), vec![row(7, b"p1/a")]);
    set.ranges.insert((table.clone(), b"q".to_vec(), Vec::new()), Vec::new());
    set.counts.insert((other.clone(), CountRange::Present { columns: vec!["v".into()], valid_at: Some(Timestamp(3)) }), 3);
    set.batch_times.insert(4, None);
    set.batch_times.insert(5, None);

    assert!(set.touched(4, &[]).is_empty(), "nothing staged above the snapshot");
    let elsewhere = footprint(5, &table, &[(3, Some(b"p2/a"))]);
    assert_eq!(set.touched(4, &[&elsewhere]), BTreeSet::from([ReadKey::BatchTime { pos: 5 }]),
        "a put in another place touches neither the point, the seek, nor the range below it");

    let in_place = footprint(5, &table, &[(3, Some(b"p1/b"))]);
    assert!(set.touched(4, &[&in_place]).contains(&ReadKey::Seek { table: table.clone(), lo: b"p1/".to_vec(), hi: b"p10".to_vec() }),
        "a put inside the seek's bounds");
    let deleted = footprint(5, &table, &[(7, None)]);
    assert!(set.touched(4, &[&deleted]).contains(&ReadKey::Seek { table: table.clone(), lo: b"p1/".to_vec(), hi: b"p10".to_vec() }),
        "a write of an entity the seek holds");
    let point = footprint(5, &table, &[(2, None)]);
    let touched = set.touched(4, &[&point]);
    assert!(touched.contains(&ReadKey::Point { table: table.clone(), iid: Iid([2; 16]) }));
    assert!(!touched.contains(&ReadKey::Point { table: table.clone(), iid: Iid([1; 16]) }));
    let open = footprint(5, &table, &[(9, Some(b"zz"))]);
    assert!(set.touched(4, &[&open]).contains(&ReadKey::Range { table: table.clone(), lo: b"q".to_vec(), hi: Vec::new() }),
        "an empty upper bound is unbounded");

    let counted = footprint(5, &other, &[(1, None)]);
    assert!(set.touched(4, &[&counted]).iter().any(|key| matches!(key, ReadKey::Count { .. })), "any row of a counted table");
    assert_eq!(set.touched(4, &[&ReadFootprint::everything(5)]).len(), 6, "a schema change touches every key but a batch time at or below the snapshot");

    let mut timed = read_at(4);
    timed.counts.insert((other.clone(), CountRange::Present { columns: vec!["v".into()], valid_at: None }), 3);
    timed.receipts.insert((rtdb_value::id::Place::Home, None, b"retry".to_vec()),
        ReceiptRead { iid: Iid::MIN, events: Vec::new(), at: Timestamp(4) });
    assert_eq!(timed.touched(4, &[&elsewhere]).len(), 2, "a count and a receipt read at the cut's time move with any write");
    assert!(timed.touched(4, &[]).is_empty());
}

#[test]
fn retained_range_and_seek_histories_accept_new_keys_only_with_their_base_point() {
    let table = TableRef::new("public", "notes");
    let budget = MemoryBudget::new(1 << 20);
    let mut admission = Admission::read(&budget).unwrap();
    let mut charge = Charge { admission: &mut admission, bytes: 0 };
    let row = put(1, 5, (0, i64::MAX), StructFields::from([("_id".into(), Value::Binary(b"b".to_vec()))]));
    let tombstone = StoredEvent { operation: StoredOperation::DELETE, ..put(1, 4, (0, i64::MAX), StructFields::new()) };
    let points = BTreeMap::from([((table.clone(), row.iid), vec![row.clone(), tombstone])]);
    let mut range = Vec::new();
    assert!(!bring_forward_range(&mut range, std::slice::from_ref(&row), &BTreeMap::new(), &table, b"a", b"c", false, &mut charge).unwrap());
    assert!(range.is_empty());
    for is_seek in [false, true] {
        let mut range = Vec::new();
        assert!(bring_forward_range(&mut range, std::slice::from_ref(&row), &points, &table, b"a", b"c", is_seek, &mut charge).unwrap());
        assert_eq!(range, [(b"b".to_vec(), points[&(table.clone(), row.iid)].clone())]);
    }
}

#[test]
fn read_rounds_retain_the_tightest_bound_and_every_charge() {
    let mut reads = read_at(7);
    assert!(reads.covers_valid_from(Timestamp::MIN));
    reads.account = Account::fetched(true, Timestamp::MIN, Timestamp(7), 12);
    assert!(reads.covers_valid_from(Timestamp::MIN));
    let mut more = read_at(7);
    more.account = Account::fetched(true, Timestamp(9), Timestamp(7), 16);
    reads.merge(more).unwrap();
    assert_eq!(reads.bytes(), 28);
    assert!(!reads.covers_valid_from(Timestamp(6)));
    assert!(reads.covers_valid_from(Timestamp(7)));
}

#[test]
fn an_unfetched_receipt_requests_the_exact_place_namespace_and_key_even_next_to_an_empty_slot() {
    let mut reads = read_at(4);
    let anchor = rtdb_value::id::Place::At([0; 4]);
    let namespace = Some([0; 32]);
    let key = b"retry";
    let missing = ReadKey::Receipt { anchor, namespace, key: key.to_vec() };
    for (place, owner, bytes) in [
        (rtdb_value::id::Place::Home, namespace, key.to_vec()),
        (anchor, None, key.to_vec()),
        (anchor, namespace, b"retry2".to_vec()),
    ] {
        reads.receipts.insert((place, owner, bytes), ReceiptRead { iid: Iid::MIN, events: vec![], at: Timestamp(4) });
    }
    assert!(!reads.contains(&missing));
    assert_eq!(reads.receipt(anchor, namespace.as_ref(), key), Err(missing.clone()));
    reads.receipts.insert((anchor, namespace, key.to_vec()), ReceiptRead { iid: Iid::MIN, events: vec![], at: Timestamp(4) });
    assert!(reads.contains(&missing));
    assert_eq!(reads.receipt(anchor, namespace.as_ref(), key), Ok(None));
}

#[test]
fn a_receipt_is_resolved_at_the_new_cut_even_without_another_write_of_its_key() {
    let budget = MemoryBudget::new(1 << 20);
    let mut admission = Admission::read(&budget).unwrap();
    let mut reads = read_at(4);
    let row = put(1, 1, (0, 5), StructFields::from([("receipt".into(), Value::I64(1))]));
    let anchor = rtdb_value::id::Place::Home;
    let key = b"retry";
    reads.receipts.insert((anchor, None, key.to_vec()), ReceiptRead { iid: row.iid, events: vec![row], at: Timestamp(4) });
    let at = read_at(5).cut();
    assert!(reads.receipt(anchor, None, key).unwrap().is_some());
    let keys = BTreeSet::from([ReadKey::Receipt { anchor, namespace: None, key: key.to_vec() }]);
    let erasures = rtdb_fold_core::erasure::LineageErasures::none();
    assert!(reads.bring_forward(keys, &[], at, &erasures, &mut admission).unwrap().is_empty());
    assert_eq!(reads.receipt(anchor, None, key).unwrap(), None);
}

#[test]
fn receipt_order_at_a_tied_unpositioned_time_is_independent_of_the_source_order() {
    let earlier = put(1, 4, (0, i64::MAX), StructFields::from([("receipt".into(), Value::I64(1))]));
    let later = StoredEvent { commit_position: u32::MAX, operation: StoredOperation::Redacted, ..earlier.clone() };
    for mut events in [vec![earlier.clone(), later.clone()], vec![later.clone(), earlier.clone()]] {
        reader::newest_first(&mut events);
        let read = ReceiptRead { iid: earlier.iid, events, at: Timestamp(4) };
        assert_eq!(read.visible(), Some(ReceiptVersion::Redacted { position: 0, system_time: Timestamp(4) }));
    }
}

#[test]
fn a_redacted_receipt_occupies_its_key_and_shows_no_body() {
    let anchor = rtdb_value::id::Place::Home;
    let key = b"retry";
    let mut row = put(1, 1, (0, i64::MAX), StructFields::from([("receipt".into(), Value::I64(1))]));
    row.position = Some(rtdb_value::time::EventPosition { transaction: rtdb_value::position::TxId(7), ordinal: 0 });
    let redacted = StoredEvent { operation: StoredOperation::Redacted, admission: None, ..row.clone() };
    let older = StoredEvent { system_from: Timestamp(0), position: None, ..row.clone() };
    let mut reads = read_at(9);
    reads.receipts.insert((anchor, None, key.to_vec()), ReceiptRead { iid: row.iid, events: vec![redacted, older], at: Timestamp(4) });
    assert_eq!(reads.receipt(anchor, None, key).unwrap(), Some(ReceiptVersion::Redacted { position: 7, system_time: Timestamp(1) }));
    reads.receipts.insert((anchor, None, key.to_vec()), ReceiptRead { iid: row.iid, events: vec![row.clone()], at: Timestamp(4) });
    assert!(matches!(reads.receipt(anchor, None, key).unwrap(), Some(ReceiptVersion::Body { position: 7, system_time: Timestamp(1), .. })));
    let deleted = StoredEvent { operation: StoredOperation::DELETE, ..row };
    reads.receipts.insert((anchor, None, key.to_vec()), ReceiptRead { iid: deleted.iid, events: vec![deleted], at: Timestamp(4) });
    assert_eq!(reads.receipt(anchor, None, key).unwrap(), None, "a deleted row is absent, a redacted one never is");
}

#[test]
fn a_rebased_read_set_takes_its_touched_keys_from_the_later_cut() {
    let table = TableRef::new("public", "notes");
    let mut set = read_at(4);
    set.points.insert((table.clone(), Iid([1; 16])), Vec::new());
    set.points.insert((table.clone(), Iid([2; 16])), Vec::new());
    let mut fresh = read_at(6);
    fresh.points.insert((table.clone(), Iid([2; 16])), vec![put(2, 6, (0, i64::MAX), StructFields::new())]);
    assert_eq!(read_at(4).rebase(read_at(6).cut(), read_at(5)).unwrap_err().code, crate::errors::READ_SET_CUT);

    let rebased = set.rebase(fresh.cut(), fresh).unwrap();
    assert_eq!(rebased.cut(), read_at(6).cut());
    assert!(rebased.point(&table, Iid([1; 16])).unwrap().is_empty(), "an untouched key keeps its read");
    assert_eq!(rebased.point(&table, Iid([2; 16])).unwrap().len(), 1, "a touched key is the later cut's");
    let mut later = read_at(6);
    later.batch_times.insert(6, None);
    let mut rebased = rebased;
    rebased.merge(later).unwrap();
}

#[test]
fn count_ranges_match_index_keys_half_open() {
    let range = CountRange::Keys { column: "k".into(), lower: Some(b"b".to_vec()), upper: Some(b"d".to_vec()), valid_at: None };
    let row = |key: &str| StructFields::from([("k".into(), Value::Utf8(key.into()))]);
    assert!(!range.matches(&row("a")));
    assert!(range.matches(&row("b")));
    assert!(range.matches(&row("c")));
    assert!(!range.matches(&row("d")));
}

#[test]
fn largest_group_needs_a_binary_key_of_the_declared_width() {
    let range = CountRange::LargestGroup { column: "g".into(), prefix_bytes: Some(2), equals: BTreeMap::new(), valid_at: None };
    let row = |key: Value| StructFields::from([("g".into(), key)]);
    assert_eq!(range.group(&row(Value::Binary(vec![1, 2, 3]))).unwrap(), Some(&[1u8, 2][..]));
    assert!(range.group(&row(Value::Binary(vec![1]))).is_err());
    assert!(range.group(&row(Value::Utf8("x".into()))).is_err());
}

#[test]
fn a_batch_is_visible_when_one_of_its_labels_is_in_scope() {
    let read = BTreeSet::from([b"a".to_vec()]);
    let labels = |labels: &[&[u8]]| Value::list(labels.iter().map(|label| Value::Binary(label.to_vec())).collect());
    assert!(labels_meet(Some(&labels(&[b"z", b"a"])), &read));
    assert!(!labels_meet(Some(&labels(&[b"z"])), &read));
    assert!(!labels_meet(Some(&labels(&[])), &read));
    assert!(!labels_meet(None, &read));
    // The writer no longer held a removed row's label: the batch concerns whoever reads any label, and nobody else.
    assert!(labels_meet(Some(&labels(&[b"z", b""])), &read));
    assert!(!labels_meet(Some(&labels(&[b""])), &BTreeSet::new()));
}

/// P5-09-receipt-dependencies: the rows a count counted are dependencies of the decision's receipt, and a count summed across
/// shards depends on every shard's counted rows. Negative control: a set whose count kept no rows leaves them out of
/// `dependencies`, so an erase of a counted row would not redact the receipt.
#[test]
fn a_count_is_a_read_of_the_rows_it_counted_on_every_shard() {
    let table = TableRef::new("public", "seats");
    let range = CountRange::Present { columns: vec!["v".into()], valid_at: Some(Timestamp(3)) };
    let units = |unit: &[u8]| StructFields::from([
        ("_units".into(), Value::List(vec![Value::Binary(unit.to_vec())].into())),
    ]);
    let row = |iid: u8, unit: &[u8]| put(iid, 1, (0, i64::MAX), units(unit));
    let counted = |iid: u8, unit: &[u8]| {
        let mut counted = Counted::default();
        counted.extend_events(&table, &[row(iid, unit)]);
        counted
    };
    let entries = |rows: &[(u8, &[u8])]| {
        let mut read = Dependencies::default();
        for (iid, unit) in rows {
            read.units([unit.to_vec()]);
            read.row(&table, row(*iid, unit).iid);
        }
        read.entries()
    };

    let mut set = read_at(4);
    set.counts.insert((table.clone(), range.clone()), 1);
    assert!(set.dependencies().is_empty(), "negative control: a count without its rows depends on none");
    set.counted.insert((table.clone(), range.clone()), counted(1, &b"u1"[..]));
    assert_eq!(set.dependencies(), entries(&[(1, &b"u1"[..])]));

    let mut other = read_at(4);
    other.counts.insert((table.clone(), range.clone()), 1);
    other.counted.insert((table.clone(), range.clone()), counted(2, &b"u2"[..]));
    set.adopt(other).unwrap();
    assert_eq!(set.count(&ReadKey::Count { table: table.clone(), range: range.clone() }), Some(2));
    assert_eq!(set.dependencies(), entries(&[(1, &b"u1"[..]), (2, &b"u2"[..])]), "a summed count depends on every shard's rows");

    let mut receipts = Counted::default();
    receipts.extend_events(&receipts_table(), &[row(2, b"r")]);
    assert_eq!(receipts, Counted::default(), "a receipt row is no row of the read");
}

/// A read that folds rows it cannot list depends on the table whose rows it folds, a row without a unit on its own entry, and
/// a row the decision looked for and did not find on that row. Negative controls: rows alone are no aggregate, and a fold over
/// `seats` names no other table.
#[test]
fn an_unlisted_fold_depends_on_its_table_and_a_bare_row_on_its_own() {
    let table = TableRef::new("public", "seats");
    let bare = put(1, 1, (0, i64::MAX), StructFields::default());
    let mut set = read_at(4);
    set.points.insert((table.clone(), bare.iid), vec![bare.clone()]);
    let absent = Iid([9; 16]);
    set.points.insert((table.clone(), absent), Vec::new());
    let mut rows = Dependencies::default();
    rows.row(&table, bare.iid);
    rows.row(&table, absent);
    assert_eq!(set.dependencies(), rows.entries());
    let mut aggregate = rows.clone();
    aggregate.aggregate(&table);

    let mut places = set.clone();
    places.counts.insert((table.clone(), CountRange::NewlyOccupiedPlaces { generation: 1, since: 0 }), 0);
    assert_eq!(places.dependencies(), aggregate.entries(), "a count of zero places still answers about every place");

    let fold = |fold: &TableRef, cells: Option<StructFields<Value>>| {
        let mut read = set.clone();
        read.points.insert((fold.clone(), Iid([3; 16])), cells.into_iter().map(|cells| put(3, 1, (0, i64::MAX), cells)).collect());
        read.dependencies()
    };
    let bounds = rtdb_typed::bound::bounds_table().table.table_ref();
    assert_eq!(fold(&bounds, None), rows.entries(), "a bound never lent folds no row");
    let parent = StructFields::from([("table".into(), Value::Utf8("public.seats".into()))]);
    assert_eq!(fold(&bounds, Some(parent.clone())), aggregate.entries());
    let times = rtdb_typed::bound::bound_times_table().table.table_ref();
    assert_eq!(fold(&times, Some(parent)), aggregate.entries(), "a timeline node folds the rows of its table alone");

    let group = crate::history::CountedGroup { table: table.clone(), constraint: "one-per-room".into(), epoch: 2, group: [5; 32] };
    let EntityId::Binary(id) = group.id() else { panic!("a count row is keyed by bytes") };
    let count = StructFields::from([("_id".into(), Value::Binary(id))]);
    assert_eq!(fold(&crate::history::group_counts_table(), Some(count)), aggregate.entries(),
        "a constraint group's shared count folds every member");

    let blocks = rtdb_typed::bound::bound_blocks_table().table.table_ref();
    let mut any = rows.clone();
    any.any();
    assert_eq!(fold(&blocks, Some(StructFields::default())), any.entries(), "a block names no table, so every erase closes it");
}

#[test]
fn footprint_index_matches_linear_only_receipt_touched_and_tracks_disjointness() {
    use crate::live::{IndexBatch, StagedWrite, TableWrite};
    use rtdb_value::position::{TransactionKey, TxId};

    let memory = MemoryBudget::new(8 << 20);
    let table = TableRef::new("app", "items");
    let receipts = receipts_table();
    let make_write = |pos: u64, row_iid: u8, rec_iid: u8, prev: Option<TransactionKey>| -> (ReadFootprint, StagedWrite) {
        let tx_key = TransactionKey { tx_id: TxId(pos as i64), system_time: Timestamp(pos as i64 * 10) };
        let data_event = put(row_iid, pos as i64 * 10, (0, i64::MAX), StructFields::from([
            ("_id".into(), Value::Binary(vec![row_iid])),
        ]));
        let rec_event = put(rec_iid, pos as i64 * 10, (0, i64::MAX), StructFields::from([
            ("_id".into(), Value::Binary(vec![rec_iid])),
        ]));
        let data_types = StructFields::from([("_id".into(), rtdb_value::logical::LogicalType::Scalar(rtdb_value::logical::ScalarType::Binary))]);
        let data_batch = IndexBatch::copy_events(&[data_event], &data_types, &memory).unwrap();
        let rec_batch = IndexBatch::copy_events(&[rec_event], &data_types, &memory).unwrap();
        let mut tables = BTreeMap::new();
        tables.insert(table.clone(), TableWrite::new(data_types.clone(), Some(data_batch)));
        tables.insert(receipts.clone(), TableWrite::new(data_types, Some(rec_batch)));
        let staged = StagedWrite::new(tx_key, prev, tables).unwrap();
        let fp = ReadFootprint::of(pos, &staged).unwrap();
        (fp, staged)
    };

    let (fp1, w1) = make_write(1, 10, 100, None);
    let (fp2, w2) = make_write(2, 20, 101, Some(w1.tx_key()));
    let (fp3, w3) = make_write(3, 30, 102, Some(w2.tx_key()));
    let mut index = FootprintIndex::default();
    index.record(&fp1, &w1);
    index.record(&fp2, &w2);
    index.record(&fp3, &w3);
    let written = [&fp2, &fp3];

    // Disjoint point read + own receipt: both indexed and linear agree only receipt is touched.
    let mut disjoint = read_at(1);
    disjoint.points.insert((table.clone(), Iid([99; 16])), Vec::new());
    disjoint.receipts.insert(
        (rtdb_value::id::Place::Home, None, b"k-fresh".to_vec()),
        ReceiptRead { iid: Iid([199; 16]), events: Vec::new(), at: Timestamp(10) },
    );
    assert_eq!(
        disjoint.only_receipt_touched_indexed(1, &index, written.iter().copied(), rtdb_value::id::Place::Home, None, b"k-fresh"),
        disjoint.only_receipt_touched(1, written.iter().copied(), rtdb_value::id::Place::Home, None, b"k-fresh"),
    );
    assert_eq!(
        disjoint.only_receipt_touched_indexed(1, &index, written.iter().copied(), rtdb_value::id::Place::Home, None, b"k-fresh"),
        Some(true),
    );
    assert!(index.reads_disjoint_after(&disjoint, 1, Some(Iid([199; 16]))));
    assert!(!index.reads_disjoint_after(&disjoint, 1, Some(Iid([102; 16]))));

    // Overlapping point read: both indexed and linear return None, and reads_disjoint_after is false.
    let mut conflict = read_at(1);
    conflict.points.insert((table.clone(), Iid([20; 16])), Vec::new());
    assert_eq!(
        conflict.only_receipt_touched_indexed(1, &index, written.iter().copied(), rtdb_value::id::Place::Home, None, b"k-conflict"),
        conflict.only_receipt_touched(1, written.iter().copied(), rtdb_value::id::Place::Home, None, b"k-conflict"),
    );
    assert_eq!(
        conflict.only_receipt_touched_indexed(1, &index, written.iter().copied(), rtdb_value::id::Place::Home, None, b"k-conflict"),
        None,
    );
    assert!(!index.reads_disjoint_after(&conflict, 1, None));

    // A point read of a receipt row conflicts with the decision that wrote it, as in the linear check.
    let mut ledger = read_at(1);
    ledger.points.insert((receipts.clone(), Iid([102; 16])), Vec::new());
    assert_eq!(
        ledger.only_receipt_touched_indexed(1, &index, written.iter().copied(), rtdb_value::id::Place::Home, None, b"k-ledger"),
        ledger.only_receipt_touched(1, written.iter().copied(), rtdb_value::id::Place::Home, None, b"k-ledger"),
    );
    assert!(!index.reads_disjoint_after(&ledger, 1, None));

    // Pruning below position 2 preserves positions >= 2.
    index.prune_before(2);
    assert!(index.receipt_iid_touched_after(Iid([102; 16]), 1));
    assert!(!index.reads_disjoint_after(&conflict, 1, None));
}
