use super::*;

fn table() -> TableName { TableName::new("app", "accounts").unwrap() }
#[test]
fn bound_put_checks_its_exact_payload_and_that_it_is_carried_once() -> Result<()> {
    use rtdb_typed::bound;

    let table = bound::bounds_table().table;
    let group = adapter::BoundGroup {
        table: TableName::new("app", "accounts").unwrap(), index: "total".into(), scope: Vec::new(),
    };
    let row = bound::parent_row(&group.bound_key().unwrap().begun(3), &rtdb_typed::bound::ledger::BoundRow::new(2)).unwrap().into_row();
    let cut = Cut { basis: Basis::new([1; 16], 7), system_time: Timestamp(100) };
    let cells = cells::cells(&row)?;
    let mut stored = cells.clone();
    stored.insert("_id".to_owned(), entity_id(&row.key()).as_value());
    stored.insert(SystemColumn::WrittenBasis.name().into(), Value::Binary(cut.basis.to_bytes().to_vec()));
    let valid = rtdb_value::time::Interval::new(cut.system_time, Timestamp::MAX)?;
    let put = |cells| Effect::Put { table: table.table_ref(), valid, cells };
    let exact = put(stored.clone());
    assert!(check_bound_put(&table, &row, cells.clone(), std::slice::from_ref(&exact), cut).is_ok());
    assert!(check_bound_put(&table, &row, cells.clone(), &[], cut).is_err());
    stored.insert("free".to_owned(), Value::I64(3));
    assert!(check_bound_put(&table, &row, cells.clone(), &[put(stored)], cut).is_err());
    assert!(check_bound_put(&table, &row, cells, &[exact.clone(), exact], cut).is_err());
    Ok(())
}

/// A log can hold the end of a ledger row from its commit on beside one over all valid time. Each lowers to its own span, in a
/// batch and in the record of a refusal.
#[test]
fn an_old_and_a_new_end_of_a_ledger_row_replay_side_by_side() -> Result<()> {
    use rtdb_typed::bound::{self, ledger::{BoundRow, Mode}};

    let group = adapter::BoundGroup { table: table(), index: "total".into(), scope: Vec::new() }.bound_key().unwrap().begun(3);
    let cut = Cut { basis: Basis::new([1; 16], 7), system_time: Timestamp(100) };
    let parent = bound::parent_row(&group, &BoundRow { mode: Mode::Exact, ..BoundRow::new(2) }).unwrap();
    let from_commit = rtdb_value::time::Interval::new(cut.system_time, Timestamp::MAX)?;
    for (valid, ends) in [(adapter::DeleteValidTime::FromCommit, from_commit), (adapter::DeleteValidTime::All, rtdb_value::time::Interval::ALL)] {
        let end = adapter::Write::Delete { table: bound::bound_blocks_table().table, key: group.block_key(0), valid, units: Default::default() };
        let lowered = lower(std::slice::from_ref(&end), &BTreeSet::new(), 7, cut.system_time, &|_| false)?;
        assert!(matches!(&*lowered, [LoweredOp::Delete { valid: Some(ValidTime::Literal(valid)), .. }] if *valid == ends), "the end holds over {ends:?}");
        let effects = reclaim_effects(&[parent.clone().into(), end], cut)?;
        assert!(matches!(&effects[1], Effect::Delete { valid, .. } if *valid == ends));
    }
    Ok(())
}

#[test]
fn typed_erase_guard_uses_the_receiving_reflection_for_an_issuer_beyond_the_fork() {
    use rtdb_fold_core::erasure::{LedgerBoundary, LedgerTarget};
    use rtdb_fold_persisted::history::DbHead;

    let (issuer, child) = ([1; 16], [2; 16]);
    let boundary = LedgerBoundary {
        issuer, version: Version(7), time: Timestamp(100), target: LedgerTarget::Whole { ordinal: 1 },
    };
    let open = DbHead::genesis(child).with_ancestors(issuer, 4, &DbHead::genesis(issuer));
    assert!(ledger_erase_after(&open, boundary.issuer, boundary.version.0, Version(8)));
    let reflected = open.record_lineage_masks(Version(9), &[(issuer, 7)]);
    assert!(ledger_erase_after(&reflected, boundary.issuer, boundary.version.0, Version(8)));
    assert!(!ledger_erase_after(&reflected, boundary.issuer, boundary.version.0, Version(9)));
}

#[test]
fn a_membership_owner_can_invalidate_a_witness_without_a_data_write() {
    use rtdb_index::{projection::VersionId, section::{IndexDelta, Sign, Summary}};
    use rtdb_index_witness::witness::{DerivedFootprint, MembershipRange};
    use rtdb_typed::filter::ValidSelect;
    use rtdb_value::index_key::{FieldValue, ordered_field, ordered_place, prefix_range};

    let data = SectionKey { table: table().table_ref(), identity: [4; 32], generation: 1 };
    let section = SectionKey { table: TableRef::new("app", "grants"), identity: [5; 32], generation: 1 };
    let place = b"cleared".to_vec();
    let range = prefix_range(ordered_place(&place));
    let mut key = range.0.clone();
    assert!(ordered_field(&FieldValue::Binary(b"family\0new"), &mut key));
    key.extend(ordered_place(b"grant-42"));
    let membership = MembershipRange {
        section: section.clone(), range, place, family: b"family".to_vec(), arity: 1, member_column: 0, valid: None,
    };
    let footprint = DerivedFootprint::ranges(data, vec![prefix_range(ordered_place(b"family\0existing"))])
        .with_membership(membership);
    let cut = Cut { basis: Basis::new([1; 16], 5), system_time: Timestamp(50) };
    let selection = WitnessSelection {
        table: table(), places: BTreeSet::new(), families: BTreeSet::from([b"family".to_vec()]), valid: ValidSelect::All,
    };
    let witness = WitnessEvidence::new(cut, 0, &rtdb_value::scope::ScopeFilter::Unrestricted, selection, footprint, Timestamp(50));
    let grant = SignedEntry {
        key, version: VersionId { iid: [1; 16], system_from: 60, version: 0, ordinal: 0 },
        at: 6, time: 60, sign: Sign::Plus, payload: Vec::new(), summary: Summary { rows: 1, ..Summary::default() },
    };
    let part = |commits| WitnessPart {
        commits, first_change: None, expiry: None, summary_slices: Vec::new(), summary_kept: Vec::new(), kept_commits: BTreeMap::new(), conflict: None,
    };
    let owners = || vec![part(BTreeMap::new()), part(BTreeMap::from([
        (6, (IndexDelta::from([(section.clone(), vec![grant.clone()])]), false)),
    ]))];
    assert!(matches!(judge_witness_parts(&witness, owners(), Version(6), Timestamp(60)).unwrap(),
        super::super::LiveWitness::Invalidated { at: Version(6) }));
    assert_eq!(judge_unchanged_witness_parts(&witness, owners(), Version(5)).unwrap(), None);
    assert_eq!(judge_unchanged_witness_parts(&witness, owners(), Version(6)).unwrap(), Some(Version(6)));
}

#[test]
fn membership_selectors_are_judged_independently_in_one_commit() {
    use rtdb_index::{projection::VersionId, section::{IndexDelta, Sign, Summary}};
    use rtdb_index_witness::witness::{DerivedFootprint, MembershipRange};
    use rtdb_typed::filter::ValidSelect;
    use rtdb_value::index_key::{FieldValue, ordered_field, ordered_place, prefix_range};

    let data = SectionKey { table: table().table_ref(), identity: [4; 32], generation: 1 };
    let registry = SectionKey { table: TableRef::new("app", "grants"), identity: [5; 32], generation: 1 };
    let prefix = |grant| {
        let mut key = ordered_place(b"registry");
        assert!(ordered_field(&FieldValue::Int64(grant), &mut key));
        key
    };
    let selector = |grant| MembershipRange {
        section: registry.clone(), range: prefix_range(prefix(grant)), place: b"registry".to_vec(),
        family: b"family".to_vec(), arity: 2, member_column: 1, valid: None,
    };
    let footprint = DerivedFootprint::ranges(data, vec![prefix_range(ordered_place(b"family\0member"))])
        .with_membership(selector(1)).with_membership(selector(3));
    let cut = Cut { basis: Basis::new([1; 16], 5), system_time: Timestamp(50) };
    let selection = WitnessSelection {
        table: table(), places: BTreeSet::new(), families: BTreeSet::from([b"family".to_vec()]), valid: ValidSelect::All,
    };
    let witness = WitnessEvidence::new(cut, 0, &rtdb_value::scope::ScopeFilter::Unrestricted, selection, footprint, Timestamp(50));
    let signed = |grant, sign| {
        let mut key = prefix(grant);
        assert!(ordered_field(&FieldValue::Binary(b"family\0member"), &mut key));
        SignedEntry {
            key, version: VersionId { iid: [1; 16], system_from: 60, version: 0, ordinal: 0 },
            at: 6, time: 60, sign, payload: Vec::new(), summary: Summary { rows: 1, ..Summary::default() },
        }
    };
    let parts = |entries| vec![WitnessPart {
        commits: BTreeMap::from([(6, (IndexDelta::from([(registry.clone(), entries)]), false))]),
        first_change: None, expiry: None, summary_slices: Vec::new(), summary_kept: Vec::new(), kept_commits: BTreeMap::new(), conflict: None,
    }];
    assert_eq!(judge_unchanged_witness_parts(&witness, parts(vec![signed(2, Sign::Plus)]), Version(6)).unwrap(), None);
    let transferred = vec![signed(1, Sign::Minus), signed(3, Sign::Plus)];
    assert_eq!(judge_unchanged_witness_parts(&witness, parts(transferred.clone()), Version(6)).unwrap(), Some(Version(6)));
    assert!(matches!(judge_witness_parts(&witness, parts(transferred), Version(6), Timestamp(60)).unwrap(),
        super::super::LiveWitness::Invalidated { at: Version(6) }));
}

/// SHARD-v2 ix-guard: the parts of a witness that spans two owners are judged by one matcher at one cut. A commit on
/// either owner's place invalidates it, a commit above the cut or on a place outside the footprint does not, and a
/// stale part, an expired row or a cut below the witness's own is judged as the unsharded evaluator judges them.
#[test]
fn a_witness_spanning_two_owners_is_judged_by_one_matcher_at_one_cut() {
    use rtdb_typed::filter::ValidSelect;
    use rtdb_index::{projection::VersionId, section::{IndexDelta, Sign, SignedEntry, Summary}};
    use rtdb_index_witness::footprint::Footprint;
    use rtdb_value::index_key::{ordered_place, prefix_range};
    use rtdb_index_witness::witness::DerivedFootprint;
    use rtdb_typed::filter::WitnessSelection;

    let key = SectionKey { table: table().table_ref(), identity: [4; 32], generation: 1 };
    let (left, right) = (b"left".to_vec(), b"right".to_vec());
    let footprint = DerivedFootprint::new(
        BTreeMap::from([(key.clone(), BTreeSet::from([left.clone(), right.clone()]))]),
        Footprint::keys(vec![prefix_range(ordered_place(&left)), prefix_range(ordered_place(&right))]),
    );
    let selection = WitnessSelection {
        table: table(), places: BTreeSet::from([left.clone(), right.clone()]), families: BTreeSet::new(), valid: ValidSelect::All,
    };
    let cut = Cut { basis: rtdb_value::coord::Cut::new([1; 16], 5), system_time: Timestamp(50) };
    let witness = WitnessEvidence::new(cut, 0, &rtdb_value::scope::ScopeFilter::Unrestricted, selection, footprint, Timestamp(60));
    let write = |place: &[u8], at: u64| -> (u64, (IndexDelta, bool)) {
        let entry = SignedEntry {
            key: ordered_place(place), version: VersionId { iid: [1; 16], system_from: at as i64, version: at, ordinal: 0 },
            at, time: at as i64, sign: Sign::Minus, payload: Vec::new(), summary: Summary::default(),
        };
        (at, (BTreeMap::from([(key.clone(), vec![entry])]), false))
    };
    let part = |commits: Vec<(u64, (IndexDelta, bool))>| WitnessPart {
        commits: commits.into_iter().collect(), first_change: None, expiry: None, summary_slices: Vec::new(), summary_kept: Vec::new(), kept_commits: BTreeMap::new(), conflict: None,
    };
    let judge = |parts: Vec<WitnessPart>, through: u64| judge_witness_parts(&witness, parts, Version(through), Timestamp(70));
    let invalidated = |judged: Result<crate::transact::LiveWitness>, cause: u64|
        matches!(judged, Ok(crate::transact::LiveWitness::Invalidated { at }) if at == Version(cause));
    let stable = |judged: Result<crate::transact::LiveWitness>| matches!(judged, Ok(crate::transact::LiveWitness::Stable { expiry: None }));

    assert!(judge(Vec::new(), 8).is_err());
    assert!(judge_unchanged_witness_parts(&witness, Vec::new(), Version(8)).is_err());
    assert!(stable(judge(vec![part(vec![]), part(vec![])], 8)), "no owner wrote since the cut");
    assert!(invalidated(judge(vec![part(vec![write(b"left", 7)]), part(vec![])], 8), 7), "a change on the first owner's place");
    assert!(invalidated(judge(vec![part(vec![]), part(vec![write(b"right", 6)])], 8), 6), "a change on the second owner's place");
    assert!(stable(judge(vec![part(vec![write(b"left", 9)]), part(vec![write(b"right", 9)])], 8)),
        "a part that holds frames above the cut reads what the cut reads");
    assert!(stable(judge(vec![part(vec![write(b"elsewhere", 7)]), part(vec![])], 8)), "a place outside the footprint is not read");
    assert!(invalidated(judge(vec![part(vec![write(b"left", 8)]), part(vec![write(b"right", 8)])], 8), 8),
        "the commits of one version across owners are one commit, at the cut itself");
    assert!(judge(vec![part(vec![])], 4).is_err(), "a witness minted above the cut is not judged by it");

    let inserted_then_removed = || {
        let (position, (mut writes, new_member)) = write(b"left", 6);
        writes.get_mut(&key).unwrap()[0].sign = Sign::Plus;
        let (end, (mut removal, _)) = write(b"left", 7);
        removal.get_mut(&key).unwrap()[0].version = writes[&key][0].version.clone();
        vec![part(vec![(position, (writes, new_member)), (end, (removal, false))])]
    };
    assert!(stable(judge(inserted_then_removed(), 5)));
    assert!(invalidated(judge(inserted_then_removed(), 7), 6));
    assert_eq!(judge_unchanged_witness_parts(&witness, inserted_then_removed(), Version(7)).unwrap(), Some(Version(6)));
    assert!(witness.check_context([1; 16], 1, &rtdb_value::scope::ScopeFilter::Unrestricted).is_err());

    let changed = |at| WitnessPart { first_change: Some(Version(at)), ..part(vec![]) };
    for (before, after) in [(7, 9), (9, 7)] {
        let owners = || vec![changed(before), part(vec![write(b"left", 6), write(b"right", 7)]), changed(after)];
        assert!(invalidated(judge(owners(), 9), 6));
        assert_eq!(judge_unchanged_witness_parts(&witness, owners(), Version(9)).unwrap(), Some(Version(6)));
        let tied = || vec![changed(before), part(vec![write(b"right", 7), write(b"left", 8)]), changed(after)];
        assert!(invalidated(judge(tied(), 9), 7));
        assert_eq!(judge_unchanged_witness_parts(&witness, tied(), Version(9)).unwrap(), Some(Version(7)));
    }

    let mut stale = part(vec![]);
    stale.conflict = Some(Version(20));
    assert!(invalidated(judge(vec![part(vec![]), stale], 8), 8), "a stale definition on any owner invalidates, above the cut too");
    let stopped = |at, commits| WitnessPart { conflict: Some(Version(at)), ..part(commits) };
    for (cause, commit, earliest) in [(7, 6, 6), (6, 7, 6)] {
        assert!(invalidated(judge(vec![stopped(cause, vec![write(b"left", commit)])], 8), earliest));
        assert!(invalidated(judge(vec![stopped(cause, vec![]), part(vec![write(b"right", commit)])], 8), earliest));
        assert!(invalidated(judge(vec![stopped(cause, vec![]), changed(commit)], 8), earliest), "a router change");
    }
    assert!(invalidated(judge(vec![stopped(7, vec![write(b"elsewhere", 6)])], 8), 7), "a write that the read did not see is no cause");
    let mut routed = part(vec![]);
    routed.first_change = Some(Version(7));
    assert!(invalidated(judge(vec![routed], 8), 7));
    let routed_first = WitnessPart { first_change: Some(Version(6)), ..part(vec![write(b"left", 7)]) };
    assert!(invalidated(judge(vec![routed_first], 8), 6), "the earliest causing commit stamps the invalidation");
    let mut late = part(vec![]);
    late.first_change = Some(Version(9));
    assert!(stable(judge(vec![late], 8)));
    let epoch = || WitnessPart { first_change: Some(Version(9)), ..part(vec![]) };
    assert!(stable(judge(vec![part(vec![]), epoch()], 8)));
    assert!(invalidated(judge(vec![part(vec![]), epoch()], 9), 9));
    assert_eq!(judge_unchanged_witness_parts(&witness, vec![part(vec![]), epoch()], Version(8)).unwrap(), None);
    assert_eq!(judge_unchanged_witness_parts(&witness, vec![part(vec![]), epoch()], Version(9)).unwrap(), Some(Version(9)));
    let (mut soon, mut later) = (part(vec![]), part(vec![]));
    soon.expiry = Some(Timestamp(70));
    later.expiry = Some(Timestamp(90));
    assert!(invalidated(judge(vec![later, soon], 8), 8), "the earliest owner's expiry has passed");
    let mut pending = part(vec![]);
    pending.expiry = Some(Timestamp(90));
    assert!(matches!(judge(vec![pending], 8), Ok(crate::transact::LiveWitness::Stable { expiry: Some(Timestamp(90)) })));
}

#[test]
fn a_vector_witness_detects_new_router_activation_taint_or_retirement_at_its_places() {
    use rtdb_index::{generation::{RouterGeneration, RouterScope}, lifecycle::SectionCoverage};
    use {rtdb_typed::filter::ValidSelect, crate::typed::routers::{generation_bounds, generation_cells}};

    let predicate = Predicate {
        table: table(), places: BTreeSet::from([b"here".to_vec()]), families: BTreeSet::new(),
        valid: ValidSelect::At(10), filter: None,
    };
    let key = SectionKey { table: table().table_ref(), identity: [2; 32], generation: 1 };
    let projected = BTreeSet::from([&key]);
    let at = Cut { basis: rtdb_value::coord::Cut::new([1; 16], 10), system_time: Timestamp(10) };
    let staged = |place: &[u8], projection| RouterGeneration::staged(RouterScope {
        table: key.table.clone(), projection, table_generation: key.generation, place: place.to_vec(),
    }, Version(9));
    let coverage = SectionCoverage { held: 1, missing: 0, owners: 1 };
    let event = |time, generation: RouterGeneration| StoredEvent {
        admission: None,
        position: None, origin: None, entity_key: None, iid: rtdb_value::id::Iid([1; 16]),
        system_from: Timestamp(time), commit_position: 0, valid_time: rtdb_value::time::Interval::ALL,
        operation: StoredOperation::Put(generation_cells(&generation).unwrap()), recency: None,
    };
    let active = staged(b"here", key.identity).activate(Version(10), coverage).unwrap();
    let tainted = active.clone().taint(Version(14)).unwrap();
    let retired = tainted.clone().retire(Version(15)).unwrap();
    let other_table = RouterGeneration::staged(RouterScope {
        table: rtdb_value::id::TableRef::new("app", format!("{}_other", key.table.table)),
        projection: key.identity, table_generation: key.generation, place: b"here".to_vec(),
    }, Version(9)).activate(Version(11), coverage).unwrap();
    let (lo, hi) = generation_bounds(&key.table).unwrap();
    for (generation, wanted) in [(tainted.clone(), true), (retired.clone(), true), (other_table, false)] {
        let cells = generation_cells(&generation).unwrap();
        let Some(rtdb_value::value::Value::Utf8(id)) = cells.get("_id") else { panic!("router key"); };
        assert_eq!(lo.as_slice() <= id.as_bytes() && id.as_bytes() < hi.as_slice(), wanted);
    }
    let old_or_unrelated = [
        event(10, active),
        event(11, staged(b"away", key.identity).activate(Version(11), coverage).unwrap()),
        event(12, staged(b"here", [3; 32]).activate(Version(12), coverage).unwrap()),
    ];
    assert_eq!(first_router_change(old_or_unrelated.iter(), &projected, &predicate, at).unwrap(), None);
    assert_eq!(first_router_change([event(15, retired)].iter(), &projected, &predicate, at).unwrap(), Some(Version(15)));
    let changes = [
        event(14, tainted),
        event(13, staged(b"here", key.identity).activate(Version(13), coverage).unwrap()),
    ];
    assert_eq!(first_router_change(changes.iter().take(1), &projected, &predicate, at).unwrap(), Some(Version(14)));
    assert_eq!(first_router_change(changes.iter().chain(&old_or_unrelated), &projected, &predicate, at).unwrap(), Some(Version(13)));

    // A calibration is a later version of the model row, under the same generation id and no lifecycle row.
    let model = |version: i64, place: &[u8], projection, calibrated: bool| {
        let mut cells = generation_cells(&staged(place, projection)).unwrap();
        cells.remove("phase");
        cells.remove("version");
        if calibrated { cells.insert("calibration".into(), rtdb_value::value::Value::Binary(vec![1])); }
        let mut event = event(version, staged(place, projection));
        event.position = Some(rtdb_value::time::EventPosition { transaction: rtdb_value::position::TxId(version), ordinal: 0 });
        event.operation = StoredOperation::Put(cells);
        event
    };
    let quiet = [
        model(10, b"here", key.identity, true), model(11, b"here", key.identity, false),
        model(12, b"away", key.identity, true), model(13, b"here", [3; 32], true),
    ];
    assert_eq!(first_calibration(quiet.iter(), &projected, &predicate, at).unwrap(), None);
    let calibrated = model(14, b"here", key.identity, true);
    assert_eq!(first_calibration(quiet.iter().chain([&calibrated]), &projected, &predicate, at).unwrap(), Some(Version(14)));
}

#[test]
fn an_erase_by_unit_finds_no_version_below_an_erase_of_the_whole_entity() {
    let event = |system_from: i64, operation: StoredOperation| StoredEvent {
        admission: None,
        position: None, origin: None, entity_key: None, iid: rtdb_value::id::Iid([1; 16]),
        system_from: rtdb_value::timestamp::Timestamp(system_from), commit_position: 0,
        valid_time: rtdb_value::time::Interval::ALL, operation, recency: None,
    };
    let put = || StoredOperation::Put(StructFields::from([("_id".into(), Value::Binary(b"a".to_vec()))]));
    let events = vec![
        event(40, put()),
        event(37, StoredOperation::DELETE),
        event(35, StoredOperation::Delete(rtdb_format::event::DeleteUnits::of([b"removal".as_slice()]).unwrap())),
        event(30, put()),
        event(20, StoredOperation::Erase),
        event(10, put()),
    ];
    let found: Vec<i64> = erasure::unerased_carriers(events).map(|event| event.system_from.0).collect();
    assert_eq!(found, [40, 37, 35, 30]);
}

fn row(id: &[u8], units: &[&[u8]], expires: Option<i64>) -> typed::Row {
    typed::Row {
        id: id.to_vec(), place: b"tenant\0a".to_vec(), units: units.iter().map(|unit| unit.to_vec()).collect(),
        valid: typed::ValidTime::ALWAYS, expires, columns: BTreeMap::new(),
    }
}

/// Each lowered row write as `(table, key, kind)`: a put 0, a delete 1, an erase 2.
fn written(ops: &[LoweredOp]) -> BTreeSet<(TableRef, Vec<u8>, u8)> {
    let key = |id: &EntityId| match id {
        EntityId::Binary(bytes) => bytes.clone(),
        other => panic!("a binary key: {other:?}"),
    };
    ops.iter().flat_map(|op| match op {
        LoweredOp::Put { table, id, .. } => vec![(table.clone(), key(id), 0)],
        LoweredOp::CloseUnits(units) => units.iter().map(|unit| (erased_units::marker_table(), key(&erased_units::marker_id(unit)), 0)).collect(),
        LoweredOp::Delete { table, id, .. } => vec![(table.clone(), key(id), 1)],
        LoweredOp::Row(RowEffect::Delete { table, ids, .. }) => ids.iter().map(|id| (table.clone(), key(id), 1)).collect(),
        LoweredOp::Row(RowEffect::Erase { table, ids, .. }) => ids.iter().map(|id| (table.clone(), key(id), 2)).collect(),
        LoweredOp::EraseVersions { table, id, .. } => vec![(table.clone(), key(id), 2)],
        _ => Vec::new(),
    }).collect()
}

#[test]
fn a_put_writes_its_place_change_unit_and_expiry_entries_beside_the_row() {
    let put = row(b"a", &[b"u1", b"u2"], Some(900));
    let ops = lower(&[adapter::Write::Put { table: table(), row: put.clone() }], &BTreeSet::new(), 7, Timestamp(20), &|_| false).unwrap();
    let place = put.place.clone();
    let interval = ops.iter().find_map(|op| match op {
        LoweredOp::Put { table: written, valid, .. } if *written == table().table_ref() => valid.as_ref(),
        _ => None,
    });
    assert!(matches!(interval, Some(ValidTime::Literal(valid)) if *valid == rtdb_value::time::Interval::ALL));
    assert_eq!(written(&ops), BTreeSet::from([
        (table().table_ref(), put.key(), 0),
        (Index::Places.of(&table()), index::places_key(&place), 0),
        (Index::Changes.of(&table()), index::changes_key(&place, 7, b"a"), 0),
        (Index::Units.of(&table()), index::units_key(b"u1", &put.key()), 0),
        (Index::Units.of(&table()), index::units_key(b"u2", &put.key()), 0),
        (Index::Expires.of(&table()), index::expires_key(&place, 900, b"a"), 0),
    ]));
}

#[test]
fn no_delete_without_its_mandatory_posting() {
    let delete = adapter::Write::Delete {
        table: table(), key: Vec::new(), valid: adapter::DeleteValidTime::All, units: BTreeSet::new(),
    };
    for placed in [false, true] {
        assert!(lower(std::slice::from_ref(&delete), &BTreeSet::new(), 7, Timestamp(20), &|_| placed).is_err());
    }
}

#[test]
fn a_delete_records_its_change_and_an_erase_ends_the_erased_units_entries_only() {
    let key = row(b"a", &[], None).key();
    let place = b"tenant\0a".to_vec();
    let deleted = lower(&[adapter::Write::Delete { table: table(), key: key.clone(), valid: adapter::DeleteValidTime::FromCommit, units: Default::default() }], &BTreeSet::new(), 8, Timestamp(20), &|_| false).unwrap();
    assert_eq!(written(&deleted), BTreeSet::from([
        (table().table_ref(), key.clone(), 1),
        (Index::Changes.of(&table()), index::changes_key(&place, 8, b"a"), 0),
    ]));
    let carrying = lower(&[adapter::Write::Delete {
        table: table(), key: key.clone(), valid: adapter::DeleteValidTime::FromCommit, units: [b"u1".to_vec()].into(),
    }], &BTreeSet::new(), 8, Timestamp(20), &|_| false).unwrap();
    assert!(written(&carrying).contains(&(Index::Units.of(&table()), index::units_key(b"u1", &key), 0)),
        "a delete's unit finds it for the unit's erase");
    assert!(carrying.iter().any(|op| matches!(op, LoweredOp::Delete { units, .. } if units.contains(b"u1".as_slice()))));
    let version = adapter::VersionAt { system_from: Timestamp(5), version: 0, ordinal: 2 };
    let erase = adapter::Write::Erase {
        table: table(), key: key.clone(), permit: [1; 32], units: [b"u1".to_vec()].into(), versions: vec![version], ends_visible: true,
        expiries: [900].into(), spans: [index::span_digest(b"holder")].into(),
    };
    let lowered = lower(&[erase], &BTreeSet::new(), 9, Timestamp(20), &|_| false).unwrap();
    assert!(lowered.iter().any(|op| matches!(op, LoweredOp::EraseVersions { versions, .. }
        if *versions == [EraseMark { time: Timestamp(5), version: 0, ordinal: 2 }])), "an erase by unit names exactly its versions");
    assert!(!lowered.iter().any(|op| matches!(op, LoweredOp::Row(RowEffect::Erase { table: erased, .. }) if *erased == table().table_ref())),
        "and never erases the row whole");
    assert_eq!(written(&lowered), BTreeSet::from([
        (table().table_ref(), key.clone(), 2),
        (Index::Changes.of(&table()), index::changes_key(&place, 9, b"a"), 0),
        (Index::Units.of(&table()), index::units_key(b"u1", &key), 2),
        (Index::Units.of(&table()), index::Posting::Span(b"holder".to_vec()).entry(&key), 2),
        (Index::Expires.of(&table()), index::expires_key(&place, 900, b"a"), 2),
    ]));
}

fn placed_table() -> TableName { TableName::new("app", "placed").unwrap() }

fn placed_def() -> TableDef {
    TableDef {
        table: placed_table(), columns: Vec::new(), indexes: Vec::new(), valid_mode: false.into(), expires: true,
        place_by: Some(typed::PlaceBy::place()),
        domain: None,
        rewind_exempt: false,
    }
}

fn locality(place: &[u8]) -> EntityId { EntityId::Binary(place.to_vec()) }

#[test]
fn a_placed_define_declares_its_placement_for_the_table_and_each_index_table_ahead_of_their_storage() {
    let class = rtdb_value::id::PlacementClass::PlaceBy { column: rtdb_value::id::KEY_PLACE_COLUMN.into() };
    let ops = lower(
        &[adapter::Write::Define { def: placed_def(), lineage: adapter::Lineage::Fresh, visibility: None, uncovered_fields: Default::default() }],
        &BTreeSet::new(), 3, Timestamp(20), &|_| false,
    ).unwrap();
    let declared: Vec<_> = ops.iter().take(5).map(|op| match op {
        LoweredOp::Catalog(CatalogEffect::Declare { table, change: Declaration::Place(placed) }) => (table.clone(), placed.clone()),
        other => panic!("a placement is declared first: {:?}", std::mem::discriminant(other)),
    }).collect();
    let tables: BTreeSet<TableRef> = Index::ALL.iter().map(|kind| kind.of(&placed_table())).chain([placed_table().table_ref()]).collect();
    assert_eq!(declared.iter().map(|(table, _)| table.clone()).collect::<BTreeSet<_>>(), tables);
    assert!(declared.iter().all(|(_, placed)| *placed == class), "every table declares the one placement SQL PLACE BY declares");
    let storage: Vec<_> = ops.iter().filter_map(|op| match op {
        LoweredOp::TypedStorage { table, columns, .. } => Some((table.clone(), columns.contains_key(typed::PLACE))),
        _ => None,
    }).collect();
    assert!(storage.iter().all(|(_, has_place)| *has_place), "every index table of a placed table stores the place cell");
    assert_eq!(storage.len(), 5);
}

#[test]
fn a_table_without_place_by_declares_no_placement_and_lowers_as_before() {
    let def = TableDef { place_by: None, ..placed_def() };
    let ops = lower(
        &[adapter::Write::Define { def, lineage: adapter::Lineage::Fresh, visibility: None, uncovered_fields: Default::default() }], &BTreeSet::new(), 3, Timestamp(20), &|_| false,
    ).unwrap();
    assert!(!ops.iter().any(|op| matches!(op, LoweredOp::Catalog(CatalogEffect::Declare { change: Declaration::Place(_), .. }))));
    assert!(ops.iter().all(|op| !matches!(op, LoweredOp::TypedStorage { columns, .. } if columns.len() > 1)),
        "the index tables of an unplaced table keep their one cell");
}

#[test]
fn a_define_that_drops_the_placement_the_head_holds_declares_home_so_the_catalog_refuses_it() {
    let unplaced = TableDef { place_by: None, ..placed_def() };
    let ops = lower(
        &[adapter::Write::Define { def: unplaced, lineage: adapter::Lineage::Fresh, visibility: None, uncovered_fields: Default::default() }],
        &BTreeSet::new(), 3, Timestamp(20), &|table| *table == placed_table().table_ref(),
    ).unwrap();
    assert!(ops.iter().any(|op| matches!(op, LoweredOp::Catalog(CatalogEffect::Declare { table, change: Declaration::Place(class) })
        if *table == placed_table().table_ref() && class.is_home())),
        "the declaration of Home over a placed table is refused rtdb.place/immutable by the catalog");
}

#[test]
fn a_placed_table_keys_its_rows_and_entries_at_the_place_its_key_carries() {
    let table = placed_table();
    let placed = |checked: &TableRef| *checked == table.table_ref();
    let put = typed::Row {
        id: b"a".to_vec(), place: b"tenant".to_vec(), units: [b"u1".to_vec()].into(), valid: typed::ValidTime::ALWAYS,
        expires: Some(900), columns: BTreeMap::new(),
    };
    let ops = lower(&[adapter::Write::Put { table: table.clone(), row: put.clone() }], &BTreeSet::new(), 7, Timestamp(20), &placed).unwrap();
    let rows: Vec<_> = ops.iter().filter_map(|op| match op { LoweredOp::Put { table, cells, .. } => Some((table, cells)), _ => None }).collect();
    assert_eq!(rows.len(), 5, "the row and its four index entries");
    for (written, cells) in &rows {
        let has_place = matches!(cells.get(typed::PLACE), Some(Value::Binary(place)) if place == b"tenant");
        assert!(has_place, "{written}: every row and entry carries the place cell its locality is read from");
    }
    let key = put.key();
    let deleted = lower(&[adapter::Write::Delete { table: table.clone(), key: key.clone(), valid: adapter::DeleteValidTime::FromCommit, units: Default::default() }], &BTreeSet::new(), 8, Timestamp(20), &placed).unwrap();
    let deletes: Vec<_> = deleted.iter().filter_map(|op| match op { LoweredOp::Delete { table, id, locality: Some(locality), .. } => Some((table.clone(), vec![PlacedEntity { id: id.clone(), locality: locality.clone() }])), _ => None }).collect();
    assert_eq!(deletes.len(), 1);
    assert_eq!(deletes[0].0, table.table_ref());
    assert_eq!(deletes[0].1, vec![PlacedEntity { id: EntityId::Binary(key.clone()), locality: locality(b"tenant") }]);
    assert!(!deleted.iter().any(|op| matches!(op, LoweredOp::Delete { table: deleted, locality: None, .. } if *deleted == table.table_ref())),
        "a placed row is never deleted by its _id alone");
    let version = adapter::VersionAt { system_from: Timestamp(5), version: 0, ordinal: 2 };
    let erase = adapter::Write::Erase {
        table: table.clone(), key: key.clone(), permit: [1; 32], units: [b"u1".to_vec()].into(), versions: vec![version], ends_visible: true,
        expiries: [900].into(), spans: [index::span_digest(b"holder")].into(),
    };
    let erased = lower(&[erase], &BTreeSet::new(), 9, Timestamp(20), &placed).unwrap();
    assert!(erased.iter().any(|op| matches!(op, LoweredOp::Row(RowEffect::ErasePlaced { table: units, rows, .. })
        if *units == Index::Units.of(&table) && rows[0].locality == locality(b"tenant"))),
        "an erased unit's entry is erased at its row's place");
    assert!(erased.iter().any(|op| matches!(op, LoweredOp::Row(RowEffect::ErasePlaced { table: ends, .. }) if *ends == Index::Expires.of(&table))),
        "an entry of an end that no version has is erased, so no earlier cut shows the row's key");
    let swept = lower(&[adapter::Write::EndExpiries { table: table.clone(), key, expiries: [900].into() }], &BTreeSet::new(), 8, Timestamp(20), &placed).unwrap();
    assert!(swept.iter().any(|op| matches!(op, LoweredOp::Row(RowEffect::DeletePlaced { table: ended, .. }) if *ended == Index::Expires.of(&table))),
        "an expiry entry is ended at its row's place");
}

#[test]
fn a_table_defined_in_the_same_batch_is_placed_from_its_define_on() {
    let key = typed::Row { id: b"a".to_vec(), place: b"tenant".to_vec(), units: BTreeSet::new(), valid: typed::ValidTime::ALWAYS, expires: None, columns: BTreeMap::new() };
    let writes = [
        adapter::Write::Define { def: placed_def(), lineage: adapter::Lineage::Fresh, visibility: None, uncovered_fields: Default::default() },
        adapter::Write::Delete { table: placed_table(), key: key.key(), valid: adapter::DeleteValidTime::FromCommit, units: Default::default() },
    ];
    let ops = lower(&writes, &BTreeSet::new(), 3, Timestamp(20), &|_| false).unwrap();
    assert!(ops.iter().any(|op| matches!(op, LoweredOp::Delete { table, locality: Some(_), .. } if *table == placed_table().table_ref())));
}

#[test]
fn a_decision_reads_a_placed_typed_row_at_the_iid_of_the_place_its_key_carries() {
    let keys = rtdb_keys::lineage::LineageKeys::derive(&[0x5a; 32]).unwrap();
    let class = rtdb_value::id::PlacementClass::PlaceBy { column: rtdb_value::id::KEY_PLACE_COLUMN.into() };
    let key = rtdb_value::place::row_key(b"tenant", b"a");
    let read = |class: &rtdb_value::id::PlacementClass| match typed_row(&keys, class, &placed_table().table_ref(), &key, Timestamp::MIN) {
        ReadKey::Believed { iid, .. } => iid,
        other => panic!("a decision asks for what the row shows, not {other:?}"),
    };
    let iid = read(&class);
    assert_eq!(iid.0[..4], keys.place("", &locality(b"tenant")), "the prefetch reads where the row was written");
    let home = keys.table(&placed_table().table_ref()).of(&EntityId::Binary(key.clone()));
    assert_eq!(read(&rtdb_value::id::PlacementClass::Home), home, "a table not placed is read at Home as before");
}

#[test]
fn a_sweep_lowers_to_its_row_s_delete_and_change_and_ends_exactly_the_entries_it_names() {
    let key = row(b"a", &[], None).key();
    let place = b"tenant\0a".to_vec();
    let swept = [
        adapter::Write::Delete { table: table(), key: key.clone(), valid: adapter::DeleteValidTime::All, units: Default::default() },
        adapter::Write::EndExpiries { table: table(), key: key.clone(), expiries: [110, 300].into() },
    ];
    let lowered = lower(&swept, &BTreeSet::new(), 8, Timestamp(20), &|_| false).unwrap();
    assert_eq!(written(&lowered), BTreeSet::from([
        (table().table_ref(), key.clone(), 1),
        (Index::Changes.of(&table()), index::changes_key(&place, 8, b"a"), 0),
        (Index::Expires.of(&table()), index::expires_key(&place, 110, b"a"), 1),
        (Index::Expires.of(&table()), index::expires_key(&place, 300, b"a"), 1),
    ]));
    assert_eq!(index::split_expires_key(&index::expires_key(&place, -7, b"a")), Some((place.clone(), -7, &b"a"[..])));
    for op in lowered {
        if let LoweredOp::Row(RowEffect::Delete { valid, .. }) | LoweredOp::Delete { valid, .. } = op {
            assert!(matches!(valid, Some(ValidTime::Literal(interval)) if interval == rtdb_value::time::Interval::ALL));
        }
    }
}

#[test]
fn a_guard_reads_only_its_places_and_never_a_whole_table() {
    let predicate = Predicate {
        table: table(), places: [b"solo".to_vec()].into(), families: [b"tenant".to_vec()].into(),
        valid: rtdb_typed::filter::ValidSelect::All, filter: None,
    };
    let submit = adapter::Submit {
        fence_lineage: None, blinding: None,
        database_id: [0; 32], retry_key: rtdb_value::retry_identity::RetryIdentity::perpetual([1; 16]).unwrap(), ops: Vec::new(), alternative: None, within: None,
        guards: vec![adapter::Guard::Absent { predicate: predicate.clone() }, adapter::Guard::Unchanged { predicate, since: 3 }],
    };
    let mut keys = BTreeSet::new();
    let request = GuardedWrite::adapter([1; 32], submit);
    read_keys(&rtdb_keys::lineage::LineageKeys::derive(&[0x5a; 32]).unwrap(), &|_| rtdb_value::id::PlacementClass::Home,
        request.adapter.as_ref().unwrap(), &DbHead::genesis([1; 16]), &mut keys);
    let seek = |table: TableRef, (lo, hi): KeyRange| ReadKey::Seek { table, lo, hi };
    assert!(keys.contains(&seek(table().table_ref(), index::place_rows(b"solo"))));
    assert!(keys.contains(&seek(Index::Places.of(&table()), index::family_entries(b"tenant"))));
    assert!(keys.contains(&seek(Index::Changes.of(&table()), index::changed_after(b"solo", 3))));
    assert!(keys.contains(&seek(Index::Changes.of(&table()), index::family_entries(b"tenant"))));
    let guarded: BTreeSet<TableRef> = Index::ALL.iter().map(|kind| kind.of(&table())).chain([table().table_ref()]).collect();
    assert!(!keys.iter().any(|key| matches!(key, ReadKey::Range { table, .. } if guarded.contains(table))),
        "no read scans the guarded table or its indexes");
}

fn every_place(filter: Option<rtdb_typed::filter::Filter>) -> Predicate {
    Predicate {
        table: table(), places: BTreeSet::new(), families: BTreeSet::new(), valid: rtdb_typed::filter::ValidSelect::All, filter,
    }
}

fn guarded(guards: Vec<adapter::Guard>) -> BTreeSet<ReadKey> {
    let submit = adapter::Submit { fence_lineage: None, blinding: None, database_id: [0; 32], retry_key: rtdb_value::retry_identity::RetryIdentity::perpetual([1; 16]).unwrap(), ops: Vec::new(), alternative: None, within: None, guards };
    let mut keys = BTreeSet::new();
    let request = GuardedWrite::adapter([1; 32], submit);
    read_keys(&rtdb_keys::lineage::LineageKeys::derive(&[0x5a; 32]).unwrap(), &|_| rtdb_value::id::PlacementClass::Home,
        request.adapter.as_ref().unwrap(), &DbHead::genesis([1; 16]), &mut keys);
    keys
}

#[test]
fn arm_observations_are_absent_from_the_initial_read_set() {
    use adapter::{Alternative, AssertionGroup, Condition, Guard, Mutation};

    let unchanged = |place: &[u8], since| Guard::Unchanged {
        predicate: Predicate { places: [place.to_vec()].into(), ..every_place(None) },
        since,
    };
    let selection = unchanged(b"select", 1);
    let primary = unchanged(b"primary", 2);
    let fallback = unchanged(b"fallback", 3);
    let submit = adapter::Submit {
        fence_lineage: None, blinding: None,
        database_id: [0; 32], retry_key: rtdb_value::retry_identity::RetryIdentity::perpetual([1; 16]).unwrap(), guards: vec![], within: None,
        ops: vec![Mutation::Observe(primary.clone())],
        alternative: Some(Alternative {
            condition: Condition::Guards(AssertionGroup::new(vec![selection.clone()]).unwrap()),
            on_false: vec![Mutation::Observe(fallback.clone())],
        }),
    };
    let request = GuardedWrite::adapter([1; 32], submit);
    let mut keys = BTreeSet::new();
    read_keys(&rtdb_keys::lineage::LineageKeys::derive(&[0x5a; 32]).unwrap(), &|_| rtdb_value::id::PlacementClass::Home,
        request.adapter.as_ref().unwrap(), &DbHead::genesis([1; 16]), &mut keys);
    assert!(keys.contains(&ReadKey::BatchTime { pos: 1 }));
    assert!(change_keys(selection.predicate().unwrap(), 1).iter().all(|key| keys.contains(key)));
    for (observation, since) in [(&primary, 2), (&fallback, 3)] {
        assert!(!keys.contains(&ReadKey::BatchTime { pos: since }));
        assert!(change_keys(observation.predicate().unwrap(), since).iter().all(|key| !keys.contains(key)));
    }
}

#[test]
fn a_staged_guard_prefetches_only_the_change_suffix_and_keeps_its_original_basis() {
    use crate::publication::{self, Part};
    use rtdb_fold_persisted::history::StagedUnchangedPrefix;

    let predicate = Predicate {
        table: table(), places: [b"solo".to_vec()].into(), families: BTreeSet::new(),
        valid: rtdb_typed::filter::ValidSelect::All, filter: None,
    };
    let part = Part::new(vec![adapter::Guard::Unchanged { predicate: predicate.clone(), since: 3 }], vec![], None).unwrap();
    let submit = publication::join(LogId::from_bytes([1; 32]), rtdb_value::retry_identity::RetryIdentity::perpetual([1; 16]).unwrap(), None, [&part]).unwrap();
    let prefix = StagedUnchangedPrefix { through: 7, mask: [3; 32], guards: [0].into(), absent_guards: Default::default() };
    let request = GuardedWrite::publication_admitted([1; 32], submit, [2; 32], None, DecisionScope::unrestricted())
        .reuse_staged_guards([(&part, &prefix)]).unwrap();
    let mut keys = BTreeSet::new();
    read_keys(&rtdb_keys::lineage::LineageKeys::derive(&[0x5a; 32]).unwrap(), &|_| rtdb_value::id::PlacementClass::Home,
        request.adapter.as_ref().unwrap(), &DbHead::genesis([1; 16]), &mut keys);
    assert!(keys.contains(&ReadKey::BatchTime { pos: 3 }));
    assert!(change_keys(&predicate, 7).iter().all(|key| keys.contains(key)));
    assert!(change_keys(&predicate, 3).iter().all(|key| !keys.contains(key)));
}

#[test]
fn a_staged_absence_prefetches_changes_instead_of_rescanning_its_places() {
    use crate::publication::{self, Part};
    use rtdb_fold_persisted::history::StagedUnchangedPrefix;

    let predicate = Predicate {
        table: table(), places: [b"solo".to_vec()].into(), families: BTreeSet::new(),
        valid: rtdb_typed::filter::ValidSelect::All, filter: None,
    };
    let part = Part::new(vec![adapter::Guard::Absent { predicate: predicate.clone() }], vec![], None).unwrap();
    let submit = publication::join(LogId::from_bytes([1; 32]), rtdb_value::retry_identity::RetryIdentity::perpetual([1; 16]).unwrap(), None, [&part]).unwrap();
    let prefix = StagedUnchangedPrefix { through: 7, mask: [3; 32], guards: Default::default(), absent_guards: [0].into() };
    let request = GuardedWrite::publication_admitted([1; 32], submit, [2; 32], None, DecisionScope::unrestricted())
        .reuse_staged_guards([(&part, &prefix)]).unwrap();
    let mut keys = BTreeSet::new();
    read_keys(&rtdb_keys::lineage::LineageKeys::derive(&[0x5a; 32]).unwrap(), &|_| rtdb_value::id::PlacementClass::Home,
        request.adapter.as_ref().unwrap(), &DbHead::genesis([1; 16]), &mut keys);
    assert!(keys.contains(&ReadKey::BatchTime { pos: 7 }));
    assert!(change_keys(&predicate, 7).iter().all(|key| keys.contains(key)));
    assert!(super::predecessor::sought_keys(&predicate, None).iter().all(|key| !keys.contains(key)));
}

#[test]
fn mixed_present_guards_retain_the_receipt_seek_in_either_order() {
    use crate::publication::{self, Part};
    use rtdb_fold_persisted::history::StagedUnchangedPrefix;
    use rtdb_typed::filter::ValidSelect;

    let predicate = Predicate { places: [b"solo".to_vec()].into(), valid: ValidSelect::Present(20), ..every_place(None) };
    let absent = adapter::Guard::Absent { predicate: predicate.clone() };
    let unchanged = adapter::Guard::Unchanged { predicate: predicate.clone(), since: 3 };
    let lineage = rtdb_keys::lineage::LineageKeys::derive(&[0x5a; 32]).unwrap();
    for (guards, absence_index) in [(vec![absent.clone(), unchanged.clone()], 0), (vec![unchanged, absent], 1)] {
        let part = Part::new(guards, vec![], None).unwrap();
        for (absence, history) in [(true, true), (true, false), (false, true)] {
            let key = rtdb_value::retry_identity::RetryIdentity::perpetual([1; 16]).unwrap();
            let submit = publication::join(LogId::from_bytes([1; 32]), key, None, [&part]).unwrap();
            let prefix = StagedUnchangedPrefix {
                through: 7, mask: [3; 32],
                guards: history.then_some(1 - absence_index).into_iter().collect(),
                absent_guards: absence.then_some(absence_index).into_iter().collect(),
            };
            let request = GuardedWrite::publication_admitted([1; 32], submit, [2; 32], None, DecisionScope::unrestricted())
                .reuse_staged_guards([(&part, &prefix)]).unwrap();
            let mut keys = BTreeSet::new();
            read_keys(&lineage, &|_| rtdb_value::id::PlacementClass::Home,
                request.adapter.as_ref().unwrap(), &DbHead::genesis([1; 16]), &mut keys);
            let (lo, hi) = index::place_rows(b"solo");
            assert!(keys.contains(&ReadKey::Seek { table: table().table_ref(), lo, hi }));
            assert!(keys.contains(&ReadKey::BatchTime { pos: 3 }));
            assert_eq!(keys.contains(&ReadKey::BatchTime { pos: 7 }), absence);
            assert!(change_keys(&predicate, 7).iter().all(|key| keys.contains(key)));
            for key in change_keys(&predicate, 3) {
                assert_eq!(keys.contains(&key), !history);
            }
        }
    }
}

#[test]
fn an_every_place_guard_seeks_the_whole_table_and_its_whole_change_index_once() {
    let predicate = every_place(None);
    let keys = guarded(vec![adapter::Guard::Absent { predicate: predicate.clone() }, adapter::Guard::Unchanged { predicate, since: 3 }]);
    let seek = |table: TableRef| ReadKey::Seek { table, lo: Vec::new(), hi: Vec::new() };
    assert!(keys.contains(&seek(table().table_ref())));
    assert!(keys.contains(&seek(Index::Changes.of(&table()))));
    assert!(!keys.iter().any(|key| matches!(key, ReadKey::Seek { table: sought, .. } if *sought == Index::Places.of(&table()))),
        "every place reads no family's members");
}

#[test]
fn expiry_guard_bounds_each_explicit_place_and_keeps_the_family_range() {
    use rtdb_typed::filter::{Column, Compare, Filter};

    let predicate = Predicate {
        places: [b"solo".to_vec()].into(), families: [b"tenant".to_vec()].into(),
        ..every_place(Some(Filter::And(vec![
            Filter::Compare { column: Column::Expires, op: Compare::Ge, value: typed::Value::Timestamp(90) },
            Filter::Compare { column: Column::Expires, op: Compare::Lt, value: typed::Value::Timestamp(120) },
        ])))
    };
    let seek = |(lo, hi)| ReadKey::Seek { table: Index::Expires.of(&table()), lo, hi };
    assert_eq!(super::predecessor::sought_keys(&predicate, None), vec![
        seek(index::expiring_at(b"solo", Some(90), Some(120))),
        seek(index::family_entries(b"tenant")),
    ]);
}

#[test]
fn governed_guards_seek_places_before_unit_or_expiry_filters() {
    use rtdb_typed::filter::{Column, Compare, Filter};
    let visibility = ScopeTagColumn { column: "label".into() };
    let places = Predicate { places: [b"solo".to_vec()].into(), ..every_place(None) };
    let all = super::predecessor::sought_keys(&places, Some(&visibility));
    for filter in [
        Filter::Contains { column: Column::Units, value: typed::Value::Binary(b"subject".to_vec()) },
        Filter::Compare { column: Column::Expires, op: Compare::Lt, value: typed::Value::Timestamp(120) },
    ] {
        let predicate = places.and(filter);
        assert_eq!(super::predecessor::sought_keys(&predicate, Some(&visibility)), all);
        assert_ne!(super::predecessor::sought_keys(&predicate, None), all);
    }
}

#[test]
fn a_guard_requiring_a_unit_seeks_that_unit_s_entries_instead_of_its_places() {
    use rtdb_typed::filter::{Column, Filter};
    let unit = Filter::Contains { column: Column::Units, value: typed::Value::Binary(b"subject".to_vec()) };
    for predicate in [every_place(Some(unit.clone())), Predicate { places: [b"solo".to_vec()].into(), ..every_place(Some(Filter::And(vec![unit.clone()]))) }] {
        let keys = guarded(vec![adapter::Guard::Absent { predicate }]);
        let (lo, hi) = index::unit_entries(b"subject");
        assert!(keys.contains(&ReadKey::Seek { table: Index::Units.of(&table()), lo, hi }));
        assert!(!keys.iter().any(|key| matches!(key, ReadKey::Seek { table: sought, .. } if *sought == table().table_ref())),
            "no row range of the table is sought");
    }
}

#[test]
fn an_evolving_definition_records_the_position_of_the_define_that_added_each_column() {
    let column = |name: &str| typed::ColumnDef { name: name.to_owned(), ty: typed::ColumnType::Int64, nullable: true, backfill: Some(typed::Value::Int64(0)) };
    let def = TableDef { table: table(), columns: vec![column("a"), column("b")], indexes: Vec::new(), valid_mode: false.into(), expires: false, place_by: None, domain: None, rewind_exempt: false };
    let lineage = adapter::Lineage::Evolves { added: BTreeMap::from([("a".to_owned(), 2)]), adds: BTreeSet::from(["b".to_owned()]), staged: Vec::new(), bounds: Default::default() };
    let registry = cells::definitions();
    let stored = lower(&[adapter::Write::Define { def: def.clone(), lineage, visibility: None, uncovered_fields: Default::default() }], &BTreeSet::new(), 4, Timestamp(20), &|_| false).unwrap().into_iter().find_map(|op| match op {
        LoweredOp::Put { table, cells, .. } if table == registry => Some(cells),
        _ => None,
    }).unwrap();
    assert_eq!(cells::decode_definition(&stored).unwrap(), Defined { def, added: BTreeMap::from([("a".to_owned(), 2), ("b".to_owned(), 4)]), staged: Vec::new(), bounds: Default::default(), uncovered_fields: Default::default() });
}

#[test]
fn a_typed_visibility_declaration_lowers_to_the_native_catalog_effect() {
    let visibility = ScopeTagColumn { column: typed::PLACE.into() };
    let def = TableDef {
        table: table(), columns: Vec::new(), indexes: Vec::new(), valid_mode: false.into(), expires: false,
        place_by: None,
        domain: None,
        rewind_exempt: false,
    };
    let writes = [adapter::Write::Define {
        def, lineage: adapter::Lineage::Fresh, visibility: Some(visibility.clone()), uncovered_fields: Default::default(),
    }];
    let lowered = lower(&writes, &BTreeSet::new(), 3, Timestamp(20), &|_| false).unwrap();
    assert!(matches!(&lowered[1], LoweredOp::Catalog(CatalogEffect::Declare {
        table: written, change: Declaration::Visibility(declared),
    }) if *written == table().table_ref() && declared == &visibility));
}

#[test]
fn a_definition_with_an_ordered_index_declares_no_table_for_it_and_writes_no_entry() {
    let def = TableDef {
        table: table(),
        columns: vec![typed::ColumnDef { name: "part".to_owned(), ty: typed::ColumnType::Binary, nullable: false, backfill: None }],
        indexes: vec![typed::IndexDef { name: "by_part".to_owned(), kind: typed::IndexKind::Ordered { columns: vec!["part".to_owned()] } }],
        valid_mode: false.into(),
        expires: false,
        place_by: None,
        domain: None,
        rewind_exempt: false,
    };
    let fixed: BTreeSet<TableRef> = Index::ALL.iter().map(|kind| kind.of(&table())).chain([table().table_ref()]).collect();
    let fresh = lower(&[adapter::Write::Define { def, lineage: adapter::Lineage::Fresh, visibility: None, uncovered_fields: Default::default() }], &BTreeSet::new(), 3, Timestamp(20), &|_| false).unwrap();
    for op in fresh.iter() {
        if let LoweredOp::TypedStorage { table, .. } = op {
            assert!(fixed.contains(table), "{table} is declared beside the typed table");
        }
    }
    assert!(written(&fresh).iter().all(|(table, _, _)| *table == cells::definitions()), "a definition writes its registry row alone");
}

#[test]
fn adapter_head_follows_the_applied_control_frontier() {
    use std::sync::Arc;
    use rtdb_fold_persisted::{HeadState, history::DbHead, persisted::ReadSet};
    use rtdb_unit_store::unit_store::UnitStore;
    use rtdb_value::coord::{Cut as Basis, SpaceId, TimedCut};

    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let budget = rtdb_budget::memory::MemoryBudget::new(1 << 20);
    let mut head = HeadState::empty(
        SpaceId([3; 32]), DbHead::genesis([1; 16]), &store,
        rtdb_fold_persisted::catalog::PageCache::new(Arc::clone(&budget)),
        rtdb_format::trie::TrieConfig::default(),
        rtdb_keys::memory::lineage_keys(),
    );
    let database_id = head.cut().basis.database_id();
    let empty_applied = head.clone().with_applied_version(Version(3));
    let empty_reads = ReadSet::empty(head.cut());
    let empty_view_reads = db_writer::Reads::new(&empty_reads, &empty_applied);
    let empty_view = View { head: &empty_applied, cut: head.cut(), reads: &empty_view_reads };
    let empty_adapter_head = predecessor::head(&empty_view);
    assert_eq!(empty_adapter_head.cut.through, Version(3));
    assert_eq!(empty_adapter_head.time, None);

    let batch_cut = TimedCut { basis: Basis::new(database_id, 9), system_time: Timestamp(20) };
    let meta = Arc::new(head.meta.advance(batch_cut).unwrap());
    head = HeadState::from_parts((**head.catalog()).clone(), meta, head.live().clone(), head.snapshot().lineage_keys().clone()).unwrap();
    let applied = head.clone().with_applied_version(Version(11));
    let reads = ReadSet::empty(batch_cut);
    let view_reads = db_writer::Reads::new(&reads, &applied);
    let view = View { head: &applied, cut: batch_cut, reads: &view_reads };
    let adapter_head = predecessor::head(&view);
    assert_eq!(adapter_head.cut.through, Version(11));
    assert_eq!(adapter_head.time, Some(Timestamp(20)));
}

#[test]
fn committed_routers_masks_fork_router_whose_training_unit_is_closed_in_family_ledger() {
    use std::sync::Arc;
    use rtdb_fold_core::erasure::LineageErasures;
    use rtdb_fold_persisted::{HeadState, history::DbHead};
    use rtdb_index::{generation::{RouterGeneration, RouterScope}, lifecycle::SectionCoverage, router::RouterModel};
    use rtdb_unit_store::unit_store::UnitStore;
    use rtdb_value::{coord::SpaceId, id::Iid, key_id::KeyId};
    use crate::typed::routers::{RouterTraining, committed_routers, generation_cells, training_cells};

    let points: Vec<[f32; 2]> = (0..1024).map(|i| [1.0, (i / 2) as f32 - 256.0]).collect();
    let inputs: Vec<_> = points.iter().map(|point| point.as_slice()).collect();
    let model = RouterModel::train(2, &inputs).unwrap().unwrap();
    let closed_unit = KeyId::of(b"unit/erased-on-ancestor").0;
    let kept_unit = KeyId::of(b"unit/kept").0;

    let scope = RouterScope {
        table: table().table_ref(),
        projection: [7; 32],
        table_generation: 1,
        place: b"here".to_vec(),
    };
    let coverage = SectionCoverage { held: 1, missing: 0, owners: 1 };
    let active = RouterGeneration::staged(scope, Version(5)).activate(Version(8), coverage).unwrap();
    let event = |iid: u8, cells| StoredEvent {
        admission: None, position: None, origin: None, entity_key: None, iid: Iid([iid; 16]),
        system_from: Timestamp(10), commit_position: 8, valid_time: rtdb_value::time::Interval::ALL,
        operation: StoredOperation::Put(cells), recency: None,
    };
    let lifecycle = vec![vec![event(1, generation_cells(&active).unwrap())]];
    let training = RouterTraining { model: model.encode(), units: BTreeSet::from([closed_unit, kept_unit]) };
    let models = vec![vec![event(2, training_cells(active.id(), &training).unwrap())]];

    let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
    let budget = rtdb_budget::memory::MemoryBudget::new(1 << 20);
    let head = HeadState::empty(
        SpaceId([3; 32]), DbHead::genesis([2; 16]), &store,
        rtdb_fold_persisted::catalog::PageCache::new(budget),
        rtdb_format::trie::TrieConfig::default(),
        rtdb_keys::memory::lineage_keys(),
    );
    assert_eq!(committed_routers(&lifecycle, &models, head.snapshot()).unwrap().len(), 1);

    // Ancestor closes `closed_unit` without any EraseVersions mark on this fork's local router model row.
    let mut masks = LineageErasures::default();
    masks.close_units([closed_unit], Timestamp(20));
    let masked_head = head.with_lineage_erasures(Arc::new(masks));
    assert!(committed_routers(&lifecycle, &models, masked_head.snapshot()).unwrap().is_empty());

    // Closing an unrelated unit keeps the router admitted.
    let mut unrelated = LineageErasures::default();
    unrelated.close_units([KeyId::of(b"unit/other").0], Timestamp(20));
    let kept_head = head.with_lineage_erasures(Arc::new(unrelated));
    assert_eq!(committed_routers(&lifecycle, &models, kept_head.snapshot()).unwrap().len(), 1);
}

/// The ledger names an erase of another version of the row, so nothing tells when the version of the basis was taken. The edit
/// after the basis lies at other instants, and its image alone would let a guard on the taken slice pass.
#[tokio::test]
async fn a_mask_that_the_ledger_does_not_explain_retires_the_basis() -> Result<()> {
    use adapter::{Instant, Mutation, PutRow};
    use rtdb_fold_core::erasure::{ErasedSubjects, LineageErasures};
    use rtdb_fold_persisted::persisted::read_admission;
    use rtdb_unit_store::cache::BufferPool;
    use rtdb_value::coord::{DatabaseId, SpaceId};

    const DATABASE: DatabaseId = DatabaseId(*uuid::Uuid::from_u128(0x00000000000040008000000000000008).as_bytes());

    let store = rtdb_unit_store::memory::writer();
    let memory = rtdb_budget::memory::MemoryBudget::new(4 << 20);
    let buffers = Arc::new(BufferPool::new(Arc::clone(&store), 4 << 20, rtdb_effects::system::monotonic()));
    let head = HeadState::empty(SpaceId([3; 32]), DbHead::genesis(DATABASE.0), &store,
        rtdb_fold_persisted::catalog::PageCache::new(Arc::clone(&memory)), Default::default(), rtdb_keys::memory::lineage_keys());
    let mut state = TransactState::new(head, Arc::clone(&memory));
    let put = |from, to| Mutation::Put { table: table(), row: PutRow {
        id: vec![1], place: b"here".to_vec(), units: Default::default(), columns: Default::default(),
        valid_from: Some(Instant::At(from)), valid_to: Some(Instant::At(to)), expires: None, bound_debits: Default::default(),
    } };
    let define = Mutation::Define(TableDef {
        table: table(), columns: vec![], indexes: vec![], valid_mode: true.into(), expires: false, place_by: None, domain: None, rewind_exempt: false,
    });
    for (at, op) in [(1, define), (2, put(10, 40)), (3, put(50, 60))] {
        let request = GuardedWrite::adapter_admitted([8; 32], adapter::Submit {
            database_id: LogId::of(DATABASE).bytes(), retry_key: RetryIdentity::perpetual([at as u8; 16]).unwrap(),
            guards: vec![], ops: vec![op], alternative: None, fence_lineage: None, blinding: None, within: None,
        }, DecisionScope::unrestricted());
        let append = crate::transact::tests::prepare_typed(&state, &buffers, &request, at, None).await?;
        assert_eq!(state.adopt_prepared(&append)?.outcome, Outcome::Then);
    }

    let predicate = Predicate { places: [b"here".to_vec()].into(), ..every_place(None) };
    let stored = table().table_ref();
    let iid = crate::typed::placer::row_iid(state.head().snapshot().lineage_keys(), &rtdb_value::id::PlacementClass::Home,
        &stored, &rtdb_value::place::row_key(b"here", &[1]))?;
    let (source, _) = read_until(state.head(), &buffers, &mut read_admission(4 << 20)?, BTreeSet::new(), |reads| {
        receipts::lookup_view(reads, state.head(), |view| {
            let event = view.reads.point(&stored, iid)?.last().expect("the version of the basis");
            let header = event.header();
            Ok(EraseMark { time: event.system_from, version: header.version().transaction_version().0, ordinal: header.ordinal() })
        })
    }).await?;
    let changes = async |head: &HeadState| -> Result<std::result::Result<TableChanges, ChangeError>> {
        let (changes, _) = read_until(head, &buffers, &mut read_admission(4 << 20)?, BTreeSet::new(), |reads| {
            receipts::lookup_view(reads, head, |view| {
                let defined = definitions(view)?.remove(&table()).expect("the table is defined");
                rows::place_changes(view, &defined, &predicate, Version(2), view.cut.system_time)
            })
        }).await?;
        Ok(changes)
    };
    let told = changes(state.head()).await?.unwrap();
    assert_eq!(told.images.iter().map(|(at, row)| (at.0, row.valid.from)).collect::<Vec<_>>(), [(3, 50)]);

    let other = EraseMark { ordinal: source.ordinal + 1, ..source };
    let entry = ErasedSubjects {
        t_e: source.time, version: 2, tables: Default::default(),
        versions: [(stored.clone(), [(iid, [other].into())].into())].into(),
    };
    let mut masks = LineageErasures::default();
    masks.record_boundaries(DATABASE.0, &entry);
    masks.erase_version(&stored, iid, source, (Timestamp(100), 3));
    let masked = state.head().with_lineage_erasures(Arc::new(masks));
    assert!(matches!(changes(&masked).await?, Err(ChangeError::Retired { .. })));

    // Unrun. An erase without an entry took a version older than the one of the basis. The row's entry of an earlier erase does not
    // hide that.
    let older = EraseMark { time: Timestamp(source.time.0 - 1), version: source.version - 1, ordinal: 0 };
    let mut masks = LineageErasures::default();
    masks.record_boundaries(DATABASE.0, &entry);
    masks.erase_version(&stored, iid, older, (Timestamp(100), 3));
    let beside = state.head().with_lineage_erasures(Arc::new(masks));
    let told = changes(&beside).await?.unwrap();
    assert_eq!(told.redacted, Some(Version(3)));
    assert_eq!(told.images.iter().map(|(at, row)| (at.0, row.valid.from)).collect::<Vec<_>>(), [(3, 50)]);

    // Once the ledger names the erase, the slice that it took is an image at the erase. A read since a basis gives the version
    // as it is stored, so the guard can compare the image with its filter.
    let mut masks = LineageErasures::default();
    masks.record_boundaries(DATABASE.0, &ErasedSubjects {
        t_e: Timestamp(100), version: 3, tables: Default::default(),
        versions: [(stored.clone(), [(iid, [source].into())].into())].into(),
    });
    let explained = state.head().with_lineage_erasures(Arc::new(masks));
    let told = changes(&explained).await?.unwrap();
    assert!(told.images.iter().any(|(at, row)| (at.0, row.valid.from) == (3, 10)));
    assert_eq!(told.redacted, Some(Version(3)), "the entry counts at the commit of the erase");
    Ok(())
}

#[tokio::test]
async fn an_unchanged_guard_reads_only_the_rows_that_ended_since_its_basis() -> Result<()> {
    use adapter::{Instant, Mutation, PutRow};
    use rtdb_fold_persisted::persisted::read_admission;
    use rtdb_typed::filter::{Column, Compare, Filter};
    use rtdb_unit_store::cache::BufferPool;
    use rtdb_value::{coord::{DatabaseId, SpaceId}, value::Value};

    const DATABASE: DatabaseId = DatabaseId(*uuid::Uuid::from_u128(0x00000000000040008000000000000009).as_bytes());
    const LATER: i64 = 1 << 40;

    let store = rtdb_unit_store::memory::writer();
    let memory = rtdb_budget::memory::MemoryBudget::new(16 << 20);
    let buffers = Arc::new(BufferPool::new(Arc::clone(&store), 4 << 20, rtdb_effects::system::monotonic()));
    let head = HeadState::empty(SpaceId([3; 32]), DbHead::genesis(DATABASE.0), &store,
        rtdb_fold_persisted::catalog::PageCache::new(Arc::clone(&memory)), Default::default(), rtdb_keys::memory::lineage_keys());
    let mut state = TransactState::new(head, Arc::clone(&memory));
    let put = |place: &[u8], id: u8, expires| Mutation::Put { table: table(), row: PutRow {
        id: vec![id], place: place.to_vec(), units: Default::default(), columns: Default::default(),
        valid_from: None, valid_to: None, expires: Some(Instant::At(expires)), bound_debits: Default::default(),
    } };
    let define = Mutation::Define(TableDef {
        table: table(), columns: vec![], indexes: vec![], valid_mode: false.into(), expires: true, place_by: None, domain: None, rewind_exempt: false,
    });
    // The basis is the third commit, at 60, and the guards ask at 80 and around it.
    let soon: Vec<(u8, i64)> = [60, 61, 79, 80, 81].into_iter().chain((0..40).map(|row| 41 + row * 37 % 60))
        .zip(0..).map(|(expires, id)| (id, expires)).collect();
    let mut rows: Vec<_> = soon.iter().map(|&(id, expires)| put(b"here", id, expires)).collect();
    rows.extend((0..100).map(|row| put(b"here", 100 + row, LATER + i64::from(row))));
    rows.push(put(b"away", 1, 70));
    for (at, ops) in [(1, vec![define]), (2, rows), (3, vec![put(b"away", 2, LATER)])] {
        let request = GuardedWrite::adapter_admitted([8; 32], adapter::Submit {
            database_id: LogId::of(DATABASE).bytes(), retry_key: RetryIdentity::perpetual([at as u8; 16]).unwrap(),
            guards: vec![], ops, alternative: None, fence_lineage: None, blinding: None, within: None,
        }, DecisionScope::unrestricted());
        let append = crate::transact::tests::prepare_typed(&state, &buffers, &request, at, None).await?;
        assert_eq!(state.adopt_prepared(&append)?.outcome, Outcome::Then);
    }

    let entries = Index::Expires.of(&table());
    let here = Predicate { places: [b"here".to_vec()].into(), ..every_place(None) };
    let one = Predicate { filter: Some(Filter::Compare { column: Column::Id, op: Compare::Eq, value: rtdb_typed::model::Value::Id(vec![1]) }), ..here.clone() };
    for commit in [60, 61, 79, 80, 81, 95].map(Timestamp) {
        let ended = |predicate: &Predicate| {
            let predicate = predicate.clone();
            let (head, buffers) = (state.head(), &buffers);
            async move {
                read_until(head, buffers, &mut read_admission(4 << 20)?, BTreeSet::new(), |reads| {
                    receipts::lookup_view(reads, head, |view| {
                        let defined = definitions(view)?.remove(&table()).expect("the table is defined");
                        let changes = rows::place_changes(view, &defined, &predicate, Version(3), commit)?.unwrap();
                        Ok(changes.expiring.iter().map(|row| row.id.clone()).collect::<BTreeSet<_>>())
                    })
                }).await
            }
        };
        let since_basis = |expires: i64| 60 < expires && expires <= commit.0;
        let (told, reads) = ended(&here).await?;
        let expected: BTreeSet<_> = soon.iter().filter(|(_, expires)| since_basis(*expires)).map(|(id, _)| vec![*id]).collect();
        assert_eq!(told, expected, "{commit:?}");
        let sought: usize = PlaceSeeks::of(&here).expiry_ranges(Some(61), predecessor_step::sought_until(commit.0)).iter()
            .filter_map(|(lo, hi)| reads.seek(&entries, lo, hi).ok()).map(<[_]>::len).sum();
        assert!(sought <= soon.len(), "{sought} entries read, and 100 rows end later");
        assert_eq!(sought == 0, commit.0 == 60);

        // Every place takes the row elsewhere too, and an id only its own.
        let elsewhere = ended(&every_place(None)).await?.0;
        assert_eq!(elsewhere.is_empty(), !(since_basis(70) || !told.is_empty()));
        assert!(elsewhere.is_superset(&told));
        assert_eq!(ended(&one).await?.0, told.into_iter().filter(|id| id.as_slice() == [1]).collect::<BTreeSet<_>>());
    }
    Ok(())
}

#[tokio::test]
async fn staged_present_keeps_guard_answers_and_receipt_coverage_in_both_orders() -> Result<()> {
    use crate::publication::{self, Part};
    use adapter::{Alternative, AssertionGroup, Branch, Condition, Guard, Instant, Mutation, PutRow};
    use rtdb_fold_persisted::history::{StagingRoot, StagingRootEdit};
    use rtdb_fold_persisted::persisted::read_admission;
    use rtdb_typed::filter::ValidSelect;
    use rtdb_unit_store::cache::BufferPool;
    use rtdb_value::coord::{DatabaseId, SpaceId};

    const DATABASE: DatabaseId = DatabaseId(*uuid::Uuid::from_u128(0x00000000000040008000000000000007).as_bytes());
    const PRINCIPAL: [u8; 32] = [8; 32];

    async fn commit(state: &mut TransactState, buffers: &Arc<BufferPool>, at: u64, ops: Vec<Mutation>) -> Result<()> {
        let request = GuardedWrite::adapter_admitted(PRINCIPAL, adapter::Submit {
            database_id: LogId::of(DATABASE).bytes(), retry_key: RetryIdentity::perpetual([at as u8; 16]).unwrap(),
            guards: vec![], ops, alternative: None, fence_lineage: None, blinding: None, within: None,
        }, DecisionScope::unrestricted());
        let append = crate::transact::tests::prepare_typed(state, buffers, &request, at, None).await?;
        let receipt = state.adopt_prepared(&append)?;
        assert_eq!(receipt.outcome, Outcome::Then);
        Ok(())
    }

    fn put(place: &[u8], id: u8, from: i64, to: i64) -> Mutation {
        Mutation::Put { table: table(), row: PutRow {
            id: vec![id], place: place.to_vec(), units: Default::default(), columns: Default::default(),
            valid_from: Some(Instant::At(from)), valid_to: Some(Instant::At(to)), expires: None,
            bound_debits: Default::default(),
        } }
    }

    let store = rtdb_unit_store::memory::writer();
    let memory = rtdb_budget::memory::MemoryBudget::new(4 << 20);
    let buffers = Arc::new(BufferPool::new(Arc::clone(&store), 4 << 20, rtdb_effects::system::monotonic()));
    let head = HeadState::empty(SpaceId([3; 32]), DbHead::genesis(DATABASE.0), &store,
        rtdb_fold_persisted::catalog::PageCache::new(Arc::clone(&memory)), Default::default(), rtdb_keys::memory::lineage_keys());
    let mut state = TransactState::new(head, Arc::clone(&memory));
    let mut def = TableDef {
        table: table(), columns: vec![], indexes: vec![], valid_mode: true.into(),
        expires: false, place_by: None, domain: None, rewind_exempt: false,
    };
    commit(&mut state, &buffers, 1, vec![Mutation::Define(def.clone())]).await?;
    commit(&mut state, &buffers, 2, vec![put(b"here", 1, 10, 40), put(b"away", 2, 70, 90), put(b"chosen", 4, 10, 40)]).await?;

    let predicate = Predicate { places: [b"here".to_vec()].into(), valid: ValidSelect::Present(40), ..every_place(None) };
    let part = |since, reverse, observe_change| {
        let absent = Guard::Absent { predicate: predicate.clone() };
        let unchanged = Guard::Unchanged { predicate: predicate.clone(), since };
        let mut guards = vec![absent.clone(), unchanged.clone()];
        if reverse { guards.reverse(); }
        Part::new(vec![], vec![Mutation::Observe(unchanged.clone())], Some(Alternative {
            condition: Condition::Guards(AssertionGroup::new(guards).unwrap()),
            on_false: vec![Mutation::Observe(if observe_change { unchanged } else { absent })],
        })).unwrap()
    };
    let stage = async |state: &TransactState, part: &Part| -> Result<GuardedWrite> {
        let (prefix, _) = read_until(state.head(), &buffers, &mut read_admission(4 << 20)?,
            TransactState::staged_guard_reads(), |reads| state.check_staged_guards(reads, part)).await?;
        let prefix = prefix.expect("at least one certified guard");
        let submit = publication::join(LogId::of(DATABASE), RetryIdentity::perpetual([9; 16]).unwrap(), None, [part]).unwrap();
        let address = publication::PartKey { cell: publication::PartCell::HOME, name: b"guards".to_vec() };
        let digest = rtdb_fold_persisted::history::StagingPartRef::commit_body(&[6; 32], &part.encode());
        let manifest = publication::manifest_digest([(&address, &digest)]);
        GuardedWrite::publication_admitted(PRINCIPAL, submit, manifest, None, DecisionScope::unrestricted())
            .with_publication_premises([part])?
            .reuse_staged_guards([(part, &prefix)])
    };
    let judge = async |head: &HeadState, request: &GuardedWrite, time: i64, since: u64| {
        let adapter = request.adapter.as_ref().unwrap();
        let mut first = BTreeSet::new();
        read_keys(head.snapshot().lineage_keys(), &|_| rtdb_value::id::PlacementClass::Home, adapter, &head.meta, &mut first);
        let seek = predecessor::sought_keys(&predicate, None).pop().unwrap();
        let mut retried = false;
        let (result, reads) = read_until(head, &buffers, &mut read_admission(4 << 20)?, first, |reads| {
            let lookup = receipts::lookup_view(reads, head, |view| {
                let assigned = Timestamp(time);
                let mut pred = ViewPredecessor::read(view, request.key.clone(), adapter, Some(assigned),
                    crate::typed::placer::declared_place, None, None)?;
                let decide = |pred: &ViewPredecessor<'_, '_>| SubmitJudge::judge_at(
                    pred, &adapter.visibility, PRINCIPAL, &adapter.submit, assigned,
                    |submit| crate::adapter::ordered_fingerprint(adapter, submit, None), |_| Ok(assigned),
                );
                let Err(Refusal::ArmObservationsUnread(branch)) = decide(&pred) else { panic!("expected arm read") };
                pred.read_arm(adapter, branch, Some(assigned), None)?;
                let rows = pred.visible(&predicate.table, &predicate).unwrap();
                let ids = rows.iter().filter(|row| predicate.matches(row)).map(|row| row.id[0]).collect::<BTreeSet<_>>();
                if retried {
                    assert!(rows.iter().any(|row| row.id == [1]));
                }
                let changes = pred.changes(&predicate, Version(since)).unwrap();
                let images = changes.images.iter().filter(|(_, row)| predicate.matches(row))
                    .map(|(at, row)| (at.0, row.id[0])).collect::<Vec<_>>();
                let verdict = decide(&pred).map(|result| {
                    let Resolution::Validated { branch: selected, .. } = result else { panic!("guard-only decision") };
                    assert_eq!(selected, branch);
                    selected
                });
                Ok((ids, images, changes.wholesale, verdict))
            })?;
            if let Lookup::NeedReads(missing) = &lookup { retried |= missing.contains(&seek); }
            Ok(lookup)
        }).await?;
        let table = predicate.table.table_ref();
        let iid = crate::typed::placer::row_iid(head.snapshot().lineage_keys(), &rtdb_value::id::PlacementClass::Home,
            &table, &rtdb_value::place::row_key(b"here", &[1]))?;
        let subject = rtdb_fold_core::erasure::dependency::subject_digest(&table, iid);
        let covered = reads.dependencies().iter().any(|entry| rtdb_value::key_id::KeyId::of(entry).0 == subject);
        assert_eq!(covered, reads.contains(&seek));
        let mixed = adapter.submit.selection_guards().any(|guard| matches!(guard, Guard::Unchanged { .. }));
        assert_eq!(covered, mixed || retried, "the ended row contributes only when its place was read");
        Ok::<_, Anomaly>((result, retried))
    };

    let mut masks = rtdb_fold_core::erasure::LineageErasures::default();
    masks.close_units([rtdb_value::key_id::KeyId::of(b"other").0], Timestamp(50));
    let masked = state.head().with_lineage_erasures(Arc::new(masks));
    let restored = state.head().meta.restored(rtdb_fold_persisted::history::RestoreRecord {
        position: 2, cap: Timestamp(40), at: 4, through: 3, marker_commit: Some(Timestamp(70)),
        root: [0; 32], kept: None, scope_change: None, previous_marker: None,
    })?;
    let restored = state.head().clone().with_meta(Arc::new(restored)).with_applied_version(Version(4));

    // Only Absent participates in selection. An invalid prefix must fetch the place
    // before the chosen arm can reuse it, even with no change postings at all.
    let split = Part::new(vec![Guard::Absent { predicate: predicate.clone() }],
        vec![Mutation::Observe(Guard::Unchanged { predicate: predicate.clone(), since: 2 })], None).unwrap();
    let split = stage(&state, &split).await?;
    assert_eq!(judge(state.head(), &split, 80, 2).await?,
        ((BTreeSet::new(), vec![], None, Ok(Branch::Primary)), false));
    assert_eq!(judge(&masked, &split, 80, 2).await?,
        ((BTreeSet::new(), vec![], None, Ok(Branch::Primary)), true));
    assert_eq!(judge(&restored, &split, 80, 2).await?,
        ((BTreeSet::new(), vec![], Some(Version(4)), Err(Refusal::AssertFailed { guard: 1, competitor: Some(4) })), true));

    let mut chain = DbHead::clone(&restored.meta);
    let last = 4 + rtdb_fold_persisted::history::MAX_RESTORES as u64;
    for at in 5..=last {
        chain = chain.restored(rtdb_fold_persisted::history::RestoreRecord {
            position: 2, cap: Timestamp(40), at, through: at - 1, marker_commit: Some(Timestamp(66 + at as i64)),
            root: [0; 32], kept: None, scope_change: None, previous_marker: Some(at - 1),
        })?;
    }
    assert!(chain.restores().iter().all(|restore| restore.at != 4), "the head keeps the first restore as a link only");
    let chained = restored.clone().with_meta(Arc::new(chain)).with_applied_version(Version(last));
    assert_eq!(judge(&chained, &split, 200, 2).await?,
        ((BTreeSet::new(), vec![], Some(Version(4)), Err(Refusal::AssertFailed { guard: 1, competitor: Some(4) })), true));

    let mut staged = Vec::new();
    for reverse in [false, true] {
        let request = stage(&state, &part(1, reverse, false)).await?;
        let adapter = request.adapter.as_ref().unwrap();
        assert_eq!(adapter.staged_absent[&predicate].0, 2);
        assert_eq!(adapter.staged_unchanged[&(predicate.clone(), 1)].0, 2);
        assert_eq!(judge(state.head(), &request, 80, 1).await?,
            ((BTreeSet::new(), vec![], None, Ok(Branch::Primary)), false));

        assert_eq!(judge(&masked, &request, 80, 1).await?,
            ((BTreeSet::new(), vec![], None, Ok(Branch::Primary)), false));
        staged.push(request);
    }

    // Stage controls advance the applied log position while leaving the transaction cut at two.
    let directory = rtdb_format::cow_page::RootRef::try_from(rtdb_format::cow_page::RootParts {
        address: rtdb_value::object::PhysicalObjectName {
            database_id: uuid::Uuid::from_bytes(DATABASE.0), sequence: 3,
        },
        digest: rtdb_format::cow_page::PageDigest([4; 32]), length: 4096, height: 0, summary: vec![],
    }).unwrap();
    let held = StagingRoot::new(Some(directory), 2048, None, None)?;
    let open = StagingRootEdit::new(StagingRoot::EMPTY, held.clone());
    let meta = state.head().meta.fold_control(&rtdb_value::schema::Framed::encode(&open)?, 3)?;
    let opened = state.head().clone().with_meta(Arc::new(meta)).with_applied_version(Version(3));
    for reverse in [false, true] {
        let mut publication = part(1, reverse, false);
        let observe = |place: &[u8]| Mutation::Observe(Guard::Absent {
            predicate: Predicate { places: [place.to_vec()].into(), ..predicate.clone() },
        });
        publication.primary.push(observe(b"chosen"));
        publication.on_false.push(observe(b"away"));
        let request = stage(&state, &publication).await?
            .settle_publication(StagingRootEdit::new(held.clone(), StagingRoot::EMPTY))?;
        let intent = request.retained_publication_intent().unwrap();
        let mut writer = TransactState::new(opened.clone(), Arc::clone(&memory));
        let claims = rtdb_unit_store::crypt::tokens::VerifiedClaims::default();
        let (append, _) = read_until(writer.head(), &buffers, &mut read_admission(4 << 20)?,
            writer.read_keys(&request, None), |reads| {
                Ok(match writer.resolve(&request, reads, 4, Timestamp(80), &[], &claims)? {
                    Resolved::NeedReads(keys) => Lookup::NeedReads(keys),
                    Resolved::Decided(append) => Lookup::Found(append),
                    Resolved::Answered(_) | Resolved::NotYet { .. } => panic!("expected publication"),
                })
            }).await?;
        let original = writer.adopt_prepared(&append)?;
        assert_eq!(original.outcome, Outcome::Then);
        assert_eq!(writer.head().meta.staging_root(), &StagingRoot::EMPTY);
        let retry = async |reader: &TransactState, requested| -> Result<Receipt> {
            let first = BTreeSet::from([TransactState::receipt_read_key(&request.key, None)]);
            let (answer, _) = read_until(reader.head(), &buffers, &mut read_admission(4 << 20)?, first,
                |reads| reader.retry_publication(reads, &request.key, requested)).await?;
            Ok(answer.expect("occupied publication key"))
        };
        let replayed = retry(&writer, intent).await?;
        assert!(replayed.replayed);
        assert!(replayed.same_recorded_decision(&original));
        let mut changed = intent;
        changed[0] ^= 1;
        assert!(matches!(retry(&writer, changed).await?.adapter, Some(Evidence::Unrecorded(Refusal::KeyConflict))));
        for (place, id, redacts) in [(b"here".as_slice(), 1, true), (b"chosen".as_slice(), 4, true), (b"away".as_slice(), 2, false)] {
            let table = predicate.table.table_ref();
            let iid = crate::typed::placer::row_iid(writer.head().snapshot().lineage_keys(),
                &rtdb_value::id::PlacementClass::Home, &table, &rtdb_value::place::row_key(place, &[id]))?;
            let mut masks = rtdb_fold_core::erasure::LineageErasures::default();
            masks.erase_through(&table, iid, EraseMark { time: Timestamp(100), version: 5, ordinal: 0 });
            let reader = TransactState::new(writer.head().with_lineage_erasures(Arc::new(masks)), Arc::clone(&memory));
            if redacts {
                for requested in [intent, changed] {
                    assert!(matches!(retry(&reader, requested).await?.adapter,
                        Some(Evidence::Unrecorded(Refusal::RetryUnverifiable { position: Version(4) }))));
                }
            } else {
                assert_eq!(retry(&reader, intent).await?, replayed);
            }
        }
    }

    commit(&mut state, &buffers, 3, vec![put(b"here", 3, 70, 80)]).await?;
    for request in &staged {
        assert_eq!(judge(state.head(), request, 80, 1).await?,
            (([3].into(), vec![(3, 3)], None, Ok(Branch::Alternative)), false));
    }
    for reverse in [false, true] {
        let future = stage(&state, &part(3, reverse, true)).await?;
        assert!(future.adapter.as_ref().unwrap().staged_absent.is_empty());
        assert_eq!(judge(state.head(), &future, 70, 3).await?,
            (([3].into(), vec![], None, Err(Refusal::AssertFailed { guard: 3, competitor: Some(3) })), false));
    }

    commit(&mut state, &buffers, 4, vec![Mutation::Retract {
        table: table(), place: b"here".to_vec(), id: vec![3], from: Some(Instant::At(70)),
        to: Some(Instant::At(80)), units: Default::default(),
    }]).await?;
    for reverse in [false, true] {
        let deleted = stage(&state, &part(3, reverse, false)).await?;
        assert!(deleted.adapter.as_ref().unwrap().staged_unchanged.is_empty());
        assert_eq!(judge(state.head(), &deleted, 100, 3).await?,
            ((BTreeSet::new(), vec![(4, 3)], None, Ok(Branch::Alternative)), false));
    }

    def.columns.push(typed::ColumnDef { name: "note".into(), ty: typed::ColumnType::Int64, nullable: true, backfill: None });
    commit(&mut state, &buffers, 5, vec![Mutation::Define(def)]).await?;
    assert_eq!(judge(state.head(), &split, 120, 2).await?,
        ((BTreeSet::new(), vec![(3, 3)], Some(Version(5)), Err(Refusal::AssertFailed { guard: 1, competitor: Some(3) })), true));
    for request in &staged {
        assert_eq!(judge(state.head(), request, 120, 1).await?,
            ((BTreeSet::new(), vec![(3, 3)], Some(Version(5)), Ok(Branch::Alternative)), false));
    }
    Ok(())
}

/// A read at an older cut takes the keys of a range and each row since that cut, and a seek at the head takes what stands there.
/// Both show what the whole histories show, over puts at many valid times, deletes, erases and a new definition of the table.
#[tokio::test]
async fn rows_since_a_cut_and_a_seek_at_the_head_show_what_their_whole_histories_show() -> Result<()> {
    use adapter::{EraseUnits, Instant, Mutation, PutRow};
    use rtdb_fold_core::erasure::LineageErasures;
    use rtdb_fold_persisted::persisted::read_admission;
    use rtdb_unit_store::cache::BufferPool;
    use rtdb_value::coord::{DatabaseId, SpaceId};

    const DATABASE: DatabaseId = DatabaseId(*uuid::Uuid::from_u128(0x0000000000004000800000000000000a).as_bytes());
    const LAST: u64 = 90;
    /// The table is dropped here and defined anew by the next commit, so the rows before it belong to an ended generation.
    const DROPPED: u64 = 30;

    let store = rtdb_unit_store::memory::writer();
    let memory = rtdb_budget::memory::MemoryBudget::new(16 << 20);
    let buffers = Arc::new(BufferPool::new(Arc::clone(&store), 4 << 20, rtdb_effects::system::monotonic()));
    let head = HeadState::empty(SpaceId([3; 32]), DbHead::genesis(DATABASE.0), &store,
        rtdb_fold_persisted::catalog::PageCache::new(Arc::clone(&memory)), Default::default(), rtdb_keys::memory::lineage_keys());
    let mut state = TransactState::new(head, Arc::clone(&memory));
    let mut seed = 7_u64;
    let mut any = |below: u64| {
        seed = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1_442_695_040_888_963_407);
        (seed >> 33) % below
    };
    let unit = |at: u64| format!("unit/{at}").into_bytes();
    let delete = |id: u8| Mutation::Delete { table: table(), place: b"here".to_vec(), id: vec![id], units: Default::default() };
    let mut carried = Vec::new();
    let (mut masks, mut cuts) = (LineageErasures::default(), Vec::new());
    for at in 1..=LAST {
        let id = any(4) as u8;
        let op = match any(8) {
            _ if at == DROPPED => { carried.clear(); Mutation::DropTable { table: table(), permit: [7; 32] } }
            _ if at == 1 || at == DROPPED + 1 => Mutation::Define(TableDef {
                table: table(), columns: vec![], indexes: vec![], valid_mode: true.into(), expires: false, place_by: None, domain: None, rewind_exempt: false,
            }),
            _ if at == LAST => delete(9),
            0 if at < LAST - 1 => delete(id),
            1 if at < LAST - 1 && !carried.is_empty() => {
                let erased = carried.swap_remove(any(carried.len() as u64) as usize);
                Mutation::Erase(EraseUnits { units: [unit(erased)].into(), permit: [7; 32], hold: None, requested_at: None })
            }
            kind => {
                // The last put lies after every commit, so the delete ends all of it.
                let last = at == LAST - 1;
                let (id, from) = if last { (9, 1 << 40) } else { (id, any(50) as i64) };
                carried.push(at);
                Mutation::Put { table: table(), row: PutRow {
                    id: vec![id], place: b"here".to_vec(), units: [unit(at)].into(), columns: Default::default(),
                    valid_from: (last || kind != 2).then_some(Instant::At(from)),
                    valid_to: (kind > 4).then_some(Instant::At(from + 1 + any(50) as i64)),
                    expires: None, bound_debits: Default::default(),
                } }
            }
        };
        let request = GuardedWrite::adapter_admitted([8; 32], adapter::Submit {
            database_id: LogId::of(DATABASE).bytes(), retry_key: RetryIdentity::perpetual([at as u8; 16]).unwrap(),
            guards: vec![], ops: vec![op], alternative: None, fence_lineage: None, blinding: None, within: None,
        }, DecisionScope::unrestricted());
        let append = crate::transact::tests::prepare_typed(&state, &buffers, &request, at, None).await?;
        let TransactionRecord::Tx(tx) = append.record();
        for effect in tx.effects() {
            let Effect::EraseVersions { table, iid, versions, .. } = effect else { continue };
            for version in versions { masks.erase_version(table, *iid, *version, (tx.receipt.system_time, at)); }
        }
        assert_eq!(state.adopt_prepared(&append)?.outcome, Outcome::Then);
        cuts.push(state.head().cut());
    }

    let head = state.head().with_lineage_erasures(Arc::new(masks));
    let stored = table().table_ref();
    let range = index::place_rows(b"here");
    read_until(&head, &buffers, &mut read_admission(16 << 20)?, BTreeSet::new(), |reads| {
        receipts::lookup_view(reads, &head, |view| {
            let defined = definitions(view)?.remove(&table()).expect("the table is defined");
            let shown = |rows: Vec<(&[u8], &[StoredEvent])>, cut: Cut| -> Result<BTreeMap<Vec<u8>, Vec<typed::Row>>> {
                let mut shown = BTreeMap::new();
                for (id, events) in rows {
                    let events = rows::unmasked(view, &stored, events);
                    let rows = cells::visible_rows(&defined, id, events.iter().map(Cow::as_ref).filter(|event| !event_after(event, cut)))?;
                    if !rows.is_empty() { shown.insert(id.to_vec(), rows); }
                }
                Ok(shown)
            };
            let (lo, hi) = &range;
            let whole = view.reads.range(&stored, lo, hi)?;
            let whole = |cut| shown(whole.iter().map(|(id, events)| (id.as_slice(), events.as_slice())).collect(), cut);
            for (cut, since) in cuts.iter().zip(all_read(cuts.iter().map(|cut| rows::rows_since(view, &stored, &range, cut.basis.version())))?) {
                assert_eq!(shown(since.iter().map(|(id, events)| (id.as_slice(), *events)).collect(), *cut)?, whole(*cut)?, "{cut:?}");
            }
            let sought = view.reads.seek(&stored, lo, hi)?;
            let standing = shown(sought.iter().map(|(id, events)| (id.as_slice(), events.as_slice())).collect(), view.cut)?;
            assert_eq!(standing, whole(view.cut)?);
            let before = cuts.iter().rev().nth(1).copied().expect("a cut before the last");
            let ended = rtdb_value::place::row_key(b"here", &[9]);
            assert!(whole(cuts[DROPPED as usize])?.is_empty() && !standing.is_empty(), "no row of the ended generation shows");
            assert!(whole(before)?.contains_key(&ended) && !standing.contains_key(&ended));
            Ok(())
        })
    }).await?;
    Ok(())
}
