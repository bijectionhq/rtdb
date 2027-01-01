use super::*;
use rtdb_query::sections::{index_seek::place_rows, seek::{unit_entries, units_key}};

fn table() -> TableName { TableName::new("app", "accounts").unwrap() }
#[test]
fn bound_put_checks_its_exact_payload() -> Result<()> {
    use rtdb_bounds::bound;

    let table = bound::bounds_table().table;
    let group = bound::BoundKey {
        table: TableName::new("app", "accounts").unwrap(), index: "total".into(), scope: Vec::new(),
    };
    let row = bound::parent_row(&group.begun(3), &rtdb_bounds::bound::ledger::BoundRow::new(2)).unwrap().into_row();
    let cut = Cut { basis: Basis::new([1; 16], 7), system_time: Timestamp(100) };
    let cells = cells::cells(&row)?;
    let mut stored = cells.clone();
    stored.insert("_id".to_owned(), entity_id(&row.key()).as_value());
    stored.insert(SystemColumn::WrittenBasis.name().into(), Value::Binary(cut.basis.to_bytes().to_vec()));
    let valid = rtdb_value::time::Interval::new(cut.system_time, Timestamp::MAX)?;
    let put = |cells| Effect::Put { table: table.table_ref(), valid, cells };
    let check = |effect: Option<&Effect>| replay::next_put(cut, effect, &table.table_ref(), &entity_id(&row.key()), valid, cells.clone());
    assert!(check(Some(&put(stored.clone()))).is_ok());
    assert!(check(None).is_err());
    stored.insert("free".to_owned(), Value::I64(3));
    assert!(check(Some(&put(stored))).is_err());
    Ok(())
}

/// A log can hold the end of a ledger row from its commit on beside one over all valid time. Each lowers to its own span, in a
/// batch and in the record of a refusal.
#[test]
fn an_old_and_a_new_end_of_a_ledger_row_replay_side_by_side() -> Result<()> {
    use rtdb_bounds::bound::{self, ledger::{BoundRow, Mode}};

    let group = bound::BoundKey { table: table(), index: "total".into(), scope: Vec::new() }.begun(3);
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
    use rtdb_read::filter::ValidSelect;
    use rtdb_storage_encoding::index_key::{FieldValue, ordered_field, ordered_component, prefix_range};

    let data = SectionKey { table: table().table_ref(), identity: [4; 32], generation: 1 };
    let section = SectionKey { table: TableRef::new("app", "grants"), identity: [5; 32], generation: 1 };
    let place = b"cleared".to_vec();
    let range = prefix_range(ordered_component(&place));
    let mut key = range.0.clone();
    assert!(ordered_field(&FieldValue::Binary(b"family\0new"), &mut key));
    key.extend(ordered_component(b"grant-42"));
    let membership = MembershipRange {
        section: section.clone(), range, place, family: b"family".to_vec(), arity: 1, member_column: 0, valid: None,
    };
    let footprint = DerivedFootprint::ranges(data, vec![prefix_range(ordered_component(b"family\0existing"))])
        .with_membership(membership);
    let cut = Cut { basis: Basis::new([1; 16], 5), system_time: Timestamp(50) };
    let selection = WitnessSelection {
        table: table(), partition_in: BTreeSet::new(), partition_prefixes: BTreeSet::from([b"family".to_vec()]), valid: ValidSelect::All,
    };
    let witness = WitnessEvidence::new(cut, 0, &rtdb_domain::scope::ScopeFilter::Database, selection, footprint, Timestamp(50));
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
        rtdb_tx_contract::premises::LiveWitness::Invalidated { at: Version(6) }));
    assert_eq!(judge_unchanged_witness_parts(&witness, owners(), Version(5)).unwrap(), None);
    assert_eq!(judge_unchanged_witness_parts(&witness, owners(), Version(6)).unwrap(), Some(Version(6)));
}

#[test]
fn membership_selectors_are_judged_independently_in_one_commit() {
    use rtdb_index::{projection::VersionId, section::{IndexDelta, Sign, Summary}};
    use rtdb_index_witness::witness::{DerivedFootprint, MembershipRange};
    use rtdb_read::filter::ValidSelect;
    use rtdb_storage_encoding::index_key::{FieldValue, ordered_field, ordered_component, prefix_range};

    let data = SectionKey { table: table().table_ref(), identity: [4; 32], generation: 1 };
    let registry = SectionKey { table: TableRef::new("app", "grants"), identity: [5; 32], generation: 1 };
    let prefix = |grant| {
        let mut key = ordered_component(b"registry");
        assert!(ordered_field(&FieldValue::Int64(grant), &mut key));
        key
    };
    let selector = |grant| MembershipRange {
        section: registry.clone(), range: prefix_range(prefix(grant)), place: b"registry".to_vec(),
        family: b"family".to_vec(), arity: 2, member_column: 1, valid: None,
    };
    let footprint = DerivedFootprint::ranges(data, vec![prefix_range(ordered_component(b"family\0member"))])
        .with_membership(selector(1)).with_membership(selector(3));
    let cut = Cut { basis: Basis::new([1; 16], 5), system_time: Timestamp(50) };
    let selection = WitnessSelection {
        table: table(), partition_in: BTreeSet::new(), partition_prefixes: BTreeSet::from([b"family".to_vec()]), valid: ValidSelect::All,
    };
    let witness = WitnessEvidence::new(cut, 0, &rtdb_domain::scope::ScopeFilter::Database, selection, footprint, Timestamp(50));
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
        rtdb_tx_contract::premises::LiveWitness::Invalidated { at: Version(6) }));
}

/// SHARD-v2 ix-guard: the parts of a witness that spans two owners are judged by one matcher at one cut. A commit on
/// either owner's place invalidates it, a commit above the cut or on a place outside the footprint does not, and a
/// stale part, an expired row or a cut below the witness's own is judged as the unsharded evaluator judges them.
#[test]
fn a_witness_spanning_two_owners_is_judged_by_one_matcher_at_one_cut() {
    use rtdb_read::filter::ValidSelect;
    use rtdb_index::{projection::VersionId, section::{IndexDelta, Sign, SignedEntry, Summary}};
    use rtdb_index_witness::footprint::Footprint;
    use rtdb_storage_encoding::index_key::{ordered_component, prefix_range};
    use rtdb_index_witness::witness::DerivedFootprint;
    use rtdb_read::filter::WitnessSelection;

    let key = SectionKey { table: table().table_ref(), identity: [4; 32], generation: 1 };
    let (left, right) = (b"left".to_vec(), b"right".to_vec());
    let footprint = DerivedFootprint::new(
        BTreeMap::from([(key.clone(), BTreeSet::from([left.clone(), right.clone()]))]),
        Footprint::keys(vec![prefix_range(ordered_component(&left)), prefix_range(ordered_component(&right))]),
    );
    let selection = WitnessSelection {
        table: table(), partition_in: BTreeSet::from([left.clone(), right.clone()]), partition_prefixes: BTreeSet::new(), valid: ValidSelect::All,
    };
    let cut = Cut { basis: rtdb_storage_encoding::coord::Cut::new([1; 16], 5), system_time: Timestamp(50) };
    let witness = WitnessEvidence::new(cut, 0, &rtdb_domain::scope::ScopeFilter::Database, selection, footprint, Timestamp(60));
    let write = |place: &[u8], at: u64| -> (u64, (IndexDelta, bool)) {
        let entry = SignedEntry {
            key: ordered_component(place), version: VersionId { iid: [1; 16], system_from: at as i64, version: at, ordinal: 0 },
            at, time: at as i64, sign: Sign::Minus, payload: Vec::new(), summary: Summary::default(),
        };
        (at, (BTreeMap::from([(key.clone(), vec![entry])]), false))
    };
    let part = |commits: Vec<(u64, (IndexDelta, bool))>| WitnessPart {
        commits: commits.into_iter().collect(), first_change: None, expiry: None, summary_slices: Vec::new(), summary_kept: Vec::new(), kept_commits: BTreeMap::new(), conflict: None,
    };
    let judge = |parts: Vec<WitnessPart>, through: u64| judge_witness_parts(&witness, parts, Version(through), Timestamp(70));
    let invalidated = |judged: Result<rtdb_tx_contract::premises::LiveWitness>, cause: u64|
        matches!(judged, Ok(rtdb_tx_contract::premises::LiveWitness::Invalidated { at }) if at == Version(cause));
    let stable = |judged: Result<rtdb_tx_contract::premises::LiveWitness>| matches!(judged, Ok(rtdb_tx_contract::premises::LiveWitness::Stable { expiry: None }));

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
    assert!(witness.check_context([1; 16], 1, &rtdb_domain::scope::ScopeFilter::Database).is_err());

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
    assert!(matches!(judge(vec![pending], 8), Ok(rtdb_tx_contract::premises::LiveWitness::Stable { expiry: Some(Timestamp(90)) })));
}

#[test]
fn a_vector_witness_detects_new_router_activation_taint_or_retirement_at_its_places() {
    use rtdb_index::{generation::{RouterGeneration, RouterScope}, lifecycle::SectionCoverage};
    use rtdb_read::filter::ValidSelect;
    use rtdb_fold_persisted::router_rows::{generation_bounds, generation_cells};

    let predicate = Predicate {
        table: table(), partition_in: BTreeSet::from([b"here".to_vec()]), partition_prefixes: BTreeSet::new(),
        valid: ValidSelect::At(10), filter: None,
    };
    let key = SectionKey { table: table().table_ref(), identity: [2; 32], generation: 1 };
    let projected = BTreeSet::from([&key]);
    let at = Cut { basis: rtdb_storage_encoding::coord::Cut::new([1; 16], 10), system_time: Timestamp(10) };
    let staged = |place: &[u8], projection| RouterGeneration::staged(RouterScope {
        table: key.table.clone(), projection, table_generation: key.generation, place: place.to_vec(),
    }, Version(9));
    let coverage = SectionCoverage { held: 1, missing: 0, owners: 1 };
    let event = |time, generation: RouterGeneration| StoredEvent {
        position: None, origin: None, entity_key: None, iid: rtdb_storage_encoding::id::Iid([1; 16]),
        system_from: Timestamp(time), commit_position: 0, valid_time: rtdb_value::time::Interval::ALL,
        operation: StoredOperation::Put(generation_cells(&generation).unwrap()), recency: None,
    };
    let active = staged(b"here", key.identity).activate(Version(10), coverage).unwrap();
    let tainted = active.clone().taint(Version(14)).unwrap();
    let retired = tainted.clone().retire(Version(15)).unwrap();
    let other_table = RouterGeneration::staged(RouterScope {
        table: rtdb_storage_encoding::id::TableRef::new("app", format!("{}_other", key.table.table)),
        projection: key.identity, table_generation: key.generation, place: b"here".to_vec(),
    }, Version(9)).activate(Version(11), coverage).unwrap();
    let (lo, hi) = generation_bounds(&key.table).unwrap();
    for (generation, wanted) in [(tainted.clone(), true), (retired.clone(), true), (other_table, false)] {
        let cells = generation_cells(&generation).unwrap();
        let Some(rtdb_storage_encoding::value::Value::Utf8(id)) = cells.get("_id") else { panic!("router key"); };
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
        if calibrated { cells.insert("calibration".into(), rtdb_storage_encoding::value::Value::Binary(vec![1])); }
        let mut event = event(version, staged(place, projection));
        event.position = Some(rtdb_storage_encoding::time::EventPosition { transaction: rtdb_storage_encoding::position::TxId(version), ordinal: 0 });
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
        position: None, origin: None, entity_key: None, iid: rtdb_storage_encoding::id::Iid([1; 16]),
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
        key: rtdb_schema::model::PrimaryKey { prefix: b"tenant\0a".to_vec(), suffix: id.to_vec() }, units: units.iter().map(|unit| unit.to_vec()).collect(),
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
    let place = put.key.prefix.clone();
    let interval = ops.iter().find_map(|op| match op {
        LoweredOp::Put { table: written, valid, .. } if *written == table().table_ref() => valid.as_ref(),
        _ => None,
    });
    assert!(matches!(interval, Some(ValidTime::Literal(valid)) if *valid == rtdb_value::time::Interval::ALL));
    assert_eq!(written(&ops), BTreeSet::from([
        (table().table_ref(), put.key(), 0),
        (Index::Places.of(&table()), index::places_key(&place), 0),
        (Index::Changes.of(&table()), index::changes_key(&place, 7, b"a"), 0),
        (Index::Units.of(&table()), units_key(b"u1", &put.key()), 0),
        (Index::Units.of(&table()), units_key(b"u2", &put.key()), 0),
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
    assert!(written(&carrying).contains(&(Index::Units.of(&table()), units_key(b"u1", &key), 0)),
        "a delete's unit finds it for the unit's erase");
    assert!(carrying.iter().any(|op| matches!(op, LoweredOp::Delete { units, .. } if units.contains(b"u1".as_slice()))));
    let version = adapter::VersionAt { system_from: Timestamp(5), version: 0, ordinal: 2 };
    let erase = adapter::Write::Erase {
        table: table(), key: key.clone(), units: [b"u1".to_vec()].into(), versions: vec![version], ends_visible: true,
        expiries: [900].into(),
    };
    let lowered = lower(&[erase], &BTreeSet::new(), 9, Timestamp(20), &|_| false).unwrap();
    assert!(lowered.iter().any(|op| matches!(op, LoweredOp::EraseVersions { versions, .. }
        if *versions == [EraseMark { time: Timestamp(5), version: 0, ordinal: 2 }])), "an erase by unit names exactly its versions");
    assert!(!lowered.iter().any(|op| matches!(op, LoweredOp::Row(RowEffect::Erase { table: erased, .. }) if *erased == table().table_ref())),
        "and never erases the row whole");
    assert_eq!(written(&lowered), BTreeSet::from([
        (table().table_ref(), key.clone(), 2),
        (Index::Changes.of(&table()), index::changes_key(&place, 9, b"a"), 0),
        (Index::Units.of(&table()), units_key(b"u1", &key), 2),
        (Index::Expires.of(&table()), index::expires_key(&place, 900, b"a"), 2),
    ]));
}

fn placed_table() -> TableName { TableName::new("app", "placed").unwrap() }

fn placed_def() -> TableDef {
    TableDef {
        table: placed_table(), columns: Vec::new(), indexes: Vec::new(), valid_mode: false.into(), expires: true,
        primary_key: vec!["_id".into()], partition_by: Some("_id".to_owned()),
    }
}

fn locality(place: &[u8]) -> EntityId { EntityId::Binary(place.to_vec()) }

#[test]
fn a_placed_define_declares_its_placement_for_the_table_and_each_index_table_ahead_of_their_storage() {
    let class = rtdb_storage_encoding::id::PlacementClass::PartitionBy { column: rtdb_storage_encoding::id::KEY_PREFIX_COLUMN.into() };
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
    assert!(declared.iter().all(|(_, placed)| *placed == class), "every table declares the one placement SQL PARTITION BY declares");
    let storage: Vec<_> = ops.iter().filter_map(|op| match op {
        LoweredOp::TypedStorage { table, columns, .. } => Some((table.clone(), columns.contains_key(typed::KEY_PREFIX))),
        _ => None,
    }).collect();
    assert!(storage.iter().all(|(_, has_place)| *has_place), "every index table of a placed table stores the place cell");
    assert_eq!(storage.len(), 5);
}

#[test]
fn a_table_without_partition_by_declares_no_placement_and_lowers_as_before() {
    let def = TableDef { partition_by: None, ..placed_def() };
    let ops = lower(
        &[adapter::Write::Define { def, lineage: adapter::Lineage::Fresh, visibility: None, uncovered_fields: Default::default() }], &BTreeSet::new(), 3, Timestamp(20), &|_| false,
    ).unwrap();
    assert!(!ops.iter().any(|op| matches!(op, LoweredOp::Catalog(CatalogEffect::Declare { change: Declaration::Place(_), .. }))));
    assert!(ops.iter().all(|op| !matches!(op, LoweredOp::TypedStorage { columns, .. } if columns.len() > 1)),
        "the index tables of an unplaced table keep their one cell");
}

#[test]
fn a_define_that_drops_the_placement_the_head_holds_declares_home_so_the_catalog_refuses_it() {
    let unplaced = TableDef { partition_by: None, ..placed_def() };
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
        key: rtdb_schema::model::PrimaryKey { prefix: b"tenant".to_vec(), suffix: b"a".to_vec() }, units: [b"u1".to_vec()].into(), valid: typed::ValidTime::ALWAYS,
        expires: Some(900), columns: BTreeMap::new(),
    };
    let ops = lower(&[adapter::Write::Put { table: table.clone(), row: put.clone() }], &BTreeSet::new(), 7, Timestamp(20), &placed).unwrap();
    let rows: Vec<_> = ops.iter().filter_map(|op| match op { LoweredOp::Put { table, cells, .. } => Some((table, cells)), _ => None }).collect();
    assert_eq!(rows.len(), 5, "the row and its four index entries");
    for (written, cells) in &rows {
        let has_place = matches!(cells.get(typed::KEY_PREFIX), Some(Value::Binary(place)) if place == b"tenant");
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
        table: table.clone(), key: key.clone(), units: [b"u1".to_vec()].into(), versions: vec![version], ends_visible: true,
        expiries: [900].into(),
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
    let key = typed::Row { key: rtdb_schema::model::PrimaryKey { prefix: b"tenant".to_vec(), suffix: b"a".to_vec() }, units: BTreeSet::new(), valid: typed::ValidTime::ALWAYS, expires: None, columns: BTreeMap::new() };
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
    let class = rtdb_storage_encoding::id::PlacementClass::PartitionBy { column: rtdb_storage_encoding::id::KEY_PREFIX_COLUMN.into() };
    let key = rtdb_storage_encoding::row_key::row_key(b"tenant", b"a");
    let read = |class: &rtdb_storage_encoding::id::PlacementClass| match typed_row(&keys, class, &placed_table().table_ref(), &key, Timestamp::MIN) {
        ReadKey::Believed { iid, .. } => iid,
        other => panic!("a decision asks for what the row shows, not {other:?}"),
    };
    let iid = read(&class);
    assert_eq!(iid.0[..4], keys.place("", &locality(b"tenant")), "the prefetch reads where the row was written");
    let home = keys.table(&placed_table().table_ref()).of(&EntityId::Binary(key.clone()));
    assert_eq!(read(&rtdb_storage_encoding::id::PlacementClass::Home), home, "a table not placed is read at Home as before");

    let request = GuardedWrite::adapter([1; 32], adapter::Submit {
        blinding: None, database_id: [0; 32], retry_key: RetryIdentity::perpetual([1; 16]).unwrap(), within: None,
        guards: vec![adapter::Guard::Absent { predicate: Predicate {
            table: placed_table(), partition_in: [b"tenant".to_vec()].into(),
            partition_prefixes: BTreeSet::new(), valid: rtdb_read::filter::ValidSelect::All,
            filter: Some(rtdb_read::filter::Filter::Compare {
                column: rtdb_read::filter::Column::Id, op: rtdb_read::filter::Compare::Eq, value: typed::Value::Id(b"b".to_vec()),
            }),
        } }],
        ops: vec![adapter::Mutation::Delete {
            table: placed_table(), key: typed::PrimaryKey { prefix: b"tenant".to_vec(), suffix: b"a".to_vec() },
            units: BTreeSet::new(),
        }],
    });
    let mut reads = BTreeSet::new();
    read_keys(&keys, &|_| &class, request.adapter.as_ref().unwrap(), &DbHead::genesis([1; 16]), None, &mut reads);
    let table = placed_table().table_ref();
    let other = rtdb_storage_encoding::row_key::row_key(b"tenant", b"b");
    let pinned = crate::typed::placer::row_iid(&keys, &class, &table, &other).unwrap();
    assert!(reads.contains(&row_read(&table, iid, Timestamp::MIN)));
    assert!(reads.contains(&row_read(&table, pinned, Timestamp::MIN)));
    assert!(!reads.contains(&row_read(&table, home, Timestamp::MIN)));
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
        table: table(), partition_in: [b"solo".to_vec()].into(), partition_prefixes: [b"tenant".to_vec()].into(),
        valid: rtdb_read::filter::ValidSelect::All, filter: None,
    };
    let submit = adapter::Submit {
        blinding: None,
        database_id: [0; 32], retry_key: rtdb_domain::retry_identity::RetryIdentity::perpetual([1; 16]).unwrap(), ops: Vec::new(), within: None,
        guards: vec![adapter::Guard::Absent { predicate: predicate.clone() }, adapter::Guard::Unchanged { predicate, since: 3 }],
    };
    let mut keys = BTreeSet::new();
    let request = GuardedWrite::adapter([1; 32], submit);
    read_keys(&rtdb_keys::lineage::LineageKeys::derive(&[0x5a; 32]).unwrap(), &|_| &rtdb_storage_encoding::id::PlacementClass::Home,
        request.adapter.as_ref().unwrap(), &DbHead::genesis([1; 16]), None, &mut keys);
    let seek = |table: TableRef, (lo, hi): KeyRange| ReadKey::Seek { table, lo, hi };
    let key_scan = |table: TableRef, (lo, hi): KeyRange| ReadKey::Keys { table, lo, hi };
    assert!(keys.contains(&seek(table().table_ref(), place_rows(b"solo"))));
    assert!(keys.contains(&key_scan(Index::Places.of(&table()), index::prefix_entries(b"tenant"))));
    assert!(keys.contains(&key_scan(Index::Changes.of(&table()), index::changed_after(b"solo", 3))));
    assert!(keys.contains(&key_scan(Index::Changes.of(&table()), index::prefix_entries(b"tenant"))));
    let guarded: BTreeSet<TableRef> = Index::ALL.iter().map(|kind| kind.of(&table())).chain([table().table_ref()]).collect();
    assert!(!keys.iter().any(|key| matches!(key, ReadKey::Range { table, .. } if guarded.contains(table))),
        "no read scans the guarded table or its indexes");
}

fn every_place(filter: Option<rtdb_read::filter::Filter>) -> Predicate {
    Predicate {
        table: table(), partition_in: BTreeSet::new(), partition_prefixes: BTreeSet::new(), valid: rtdb_read::filter::ValidSelect::All, filter,
    }
}

fn guarded(guards: Vec<adapter::Guard>) -> BTreeSet<ReadKey> {
    let submit = adapter::Submit { blinding: None, database_id: [0; 32], retry_key: rtdb_domain::retry_identity::RetryIdentity::perpetual([1; 16]).unwrap(), ops: Vec::new(), within: None, guards };
    let mut keys = BTreeSet::new();
    let request = GuardedWrite::adapter([1; 32], submit);
    read_keys(&rtdb_keys::lineage::LineageKeys::derive(&[0x5a; 32]).unwrap(), &|_| &rtdb_storage_encoding::id::PlacementClass::Home,
        request.adapter.as_ref().unwrap(), &DbHead::genesis([1; 16]), None, &mut keys);
    keys
}

#[test]
fn a_staged_guard_prefetches_only_the_change_suffix_and_keeps_its_original_basis() {
    use crate::publication::{self, Part};
    use rtdb_fold_persisted::history::StagedUnchangedPrefix;

    let predicate = Predicate {
        table: table(), partition_in: [b"solo".to_vec()].into(), partition_prefixes: BTreeSet::new(),
        valid: rtdb_read::filter::ValidSelect::All, filter: None,
    };
    let part = Part::new(vec![adapter::Guard::Unchanged { predicate: predicate.clone(), since: 3 }], vec![]).unwrap();
    let submit = publication::join(LogId::from_bytes([1; 32]), rtdb_domain::retry_identity::RetryIdentity::perpetual([1; 16]).unwrap(), None, [&part]).unwrap();
    let prefix = StagedUnchangedPrefix { through: 7, mask: [3; 32], guards: [0].into(), absent_guards: Default::default() };
    let request = GuardedWrite::publication_admitted([1; 32], submit, [2; 32], None, DecisionScope::unrestricted())
        .reuse_staged_guards([(&part, &prefix)]).unwrap();
    let mut keys = BTreeSet::new();
    read_keys(&rtdb_keys::lineage::LineageKeys::derive(&[0x5a; 32]).unwrap(), &|_| &rtdb_storage_encoding::id::PlacementClass::Home,
        request.adapter.as_ref().unwrap(), &DbHead::genesis([1; 16]), None, &mut keys);
    assert!(keys.contains(&ReadKey::BatchTime { pos: 3 }));
    assert!(change_keys(&predicate, 7).all(|key| keys.contains(&key)));
    assert!(change_keys(&predicate, 3).all(|key| !keys.contains(&key)));
}

#[test]
fn a_staged_absence_prefetches_changes_instead_of_rescanning_its_places() {
    use crate::publication::{self, Part};
    use rtdb_fold_persisted::history::StagedUnchangedPrefix;

    let predicate = Predicate {
        table: table(), partition_in: [b"solo".to_vec()].into(), partition_prefixes: BTreeSet::new(),
        valid: rtdb_read::filter::ValidSelect::All, filter: None,
    };
    let part = Part::new(vec![adapter::Guard::Absent { predicate: predicate.clone() }], vec![]).unwrap();
    let submit = publication::join(LogId::from_bytes([1; 32]), rtdb_domain::retry_identity::RetryIdentity::perpetual([1; 16]).unwrap(), None, [&part]).unwrap();
    let prefix = StagedUnchangedPrefix { through: 7, mask: [3; 32], guards: Default::default(), absent_guards: [0].into() };
    let request = GuardedWrite::publication_admitted([1; 32], submit, [2; 32], None, DecisionScope::unrestricted())
        .reuse_staged_guards([(&part, &prefix)]).unwrap();
    let mut keys = BTreeSet::new();
    read_keys(&rtdb_keys::lineage::LineageKeys::derive(&[0x5a; 32]).unwrap(), &|_| &rtdb_storage_encoding::id::PlacementClass::Home,
        request.adapter.as_ref().unwrap(), &DbHead::genesis([1; 16]), None, &mut keys);
    assert!(keys.contains(&ReadKey::BatchTime { pos: 7 }));
    assert!(change_keys(&predicate, 7).all(|key| keys.contains(&key)));
    assert!(super::predecessor::sought_keys(&predicate, None).all(|key| !keys.contains(&key)));
}

#[test]
fn mixed_present_guards_retain_the_receipt_seek_in_either_order() {
    use crate::publication::{self, Part};
    use rtdb_fold_persisted::history::StagedUnchangedPrefix;
    use rtdb_read::filter::ValidSelect;

    let predicate = Predicate { partition_in: [b"solo".to_vec()].into(), valid: ValidSelect::Present(20), ..every_place(None) };
    let absent = adapter::Guard::Absent { predicate: predicate.clone() };
    let unchanged = adapter::Guard::Unchanged { predicate: predicate.clone(), since: 3 };
    let lineage = rtdb_keys::lineage::LineageKeys::derive(&[0x5a; 32]).unwrap();
    for (guards, absence_index) in [(vec![absent.clone(), unchanged.clone()], 0), (vec![unchanged, absent], 1)] {
        let part = Part::new(guards, vec![]).unwrap();
        for (absence, history) in [(true, true), (true, false), (false, true)] {
            let key = rtdb_domain::retry_identity::RetryIdentity::perpetual([1; 16]).unwrap();
            let submit = publication::join(LogId::from_bytes([1; 32]), key, None, [&part]).unwrap();
            let prefix = StagedUnchangedPrefix {
                through: 7, mask: [3; 32],
                guards: history.then_some(1 - absence_index).into_iter().collect(),
                absent_guards: absence.then_some(absence_index).into_iter().collect(),
            };
            let request = GuardedWrite::publication_admitted([1; 32], submit, [2; 32], None, DecisionScope::unrestricted())
                .reuse_staged_guards([(&part, &prefix)]).unwrap();
            let mut keys = BTreeSet::new();
            read_keys(&lineage, &|_| &rtdb_storage_encoding::id::PlacementClass::Home,
                request.adapter.as_ref().unwrap(), &DbHead::genesis([1; 16]), None, &mut keys);
            let (lo, hi) = place_rows(b"solo");
            assert!(keys.contains(&ReadKey::Seek { table: table().table_ref(), lo, hi }));
            assert!(keys.contains(&ReadKey::BatchTime { pos: 3 }));
            assert_eq!(keys.contains(&ReadKey::BatchTime { pos: 7 }), absence);
            assert!(change_keys(&predicate, 7).all(|key| keys.contains(&key)));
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
    let key_scan = |table: TableRef| ReadKey::Keys { table, lo: Vec::new(), hi: Vec::new() };
    assert!(keys.contains(&seek(table().table_ref())));
    assert!(keys.contains(&key_scan(Index::Changes.of(&table()))));
    assert!(!keys.iter().any(|key| matches!(key, ReadKey::Seek { table: sought, .. } | ReadKey::Keys { table: sought, .. } if *sought == Index::Places.of(&table()))),
        "every place reads no family's members");
}

#[test]
fn borrowed_guard_ranges_match_the_table_and_change_index_seeks() {
    for (listed, families) in [
        (vec![], vec![]),
        (vec![b"single".to_vec()], vec![]),
        (vec![], vec![b"family".to_vec()]),
        (vec![b"a\0b".to_vec(), b"other".to_vec()], vec![b"a".to_vec(), b"f\0".to_vec()]),
    ] {
        let predicate = Predicate {
            partition_in: listed.into_iter().collect(), partition_prefixes: families.into_iter().collect(),
            ..every_place(None)
        };
        let seeks = PartitionSeeks::of(&predicate);
        let rows = seeks.row_ranges([]).into_iter().map(|(lo, hi)| ReadKey::Seek { table: table().table_ref(), lo, hi });
        let places = seeks.family_ranges().into_iter().map(|(lo, hi)| ReadKey::Keys { table: Index::Places.of(&table()), lo, hi });
        assert!(super::predecessor::sought_keys(&predicate, None).eq(rows.chain(places)));
        for since in [0, 3, u64::MAX] {
            let expected = seeks.change_ranges(since).into_iter().map(|(lo, hi)| ReadKey::Keys {
                table: Index::Changes.of(&table()), lo, hi,
            });
            assert!(change_keys(&predicate, since).eq(expected));
        }
    }
}

#[test]
fn expiry_guard_bounds_each_explicit_place_and_keeps_the_family_range() {
    use rtdb_read::filter::{Column, Compare, Filter};

    let predicate = Predicate {
        partition_in: [b"solo".to_vec()].into(), partition_prefixes: [b"tenant".to_vec()].into(),
        ..every_place(Some(Filter::And(vec![
            Filter::Compare { column: Column::Expires, op: Compare::Ge, value: typed::Value::Timestamp(90) },
            Filter::Compare { column: Column::Expires, op: Compare::Lt, value: typed::Value::Timestamp(120) },
        ])))
    };
    let key_scan = |(lo, hi)| ReadKey::Keys { table: Index::Expires.of(&table()), lo, hi };
    assert_eq!(super::predecessor::sought_keys(&predicate, None).collect::<Vec<_>>(), vec![
        key_scan(index::expiring_at(b"solo", Some(90), Some(120))),
        key_scan(index::prefix_entries(b"tenant")),
    ]);
}

#[test]
fn governed_guards_seek_places_before_unit_or_expiry_filters() {
    use rtdb_read::filter::{Column, Compare, Filter};
    let visibility = ScopeTagColumn { column: "label".into() };
    let places = Predicate { partition_in: [b"solo".to_vec()].into(), ..every_place(None) };
    let all = || super::predecessor::sought_keys(&places, Some(&visibility));
    for filter in [
        Filter::Contains { column: Column::Units, value: typed::Value::Binary(b"subject".to_vec()) },
        Filter::Compare { column: Column::Expires, op: Compare::Lt, value: typed::Value::Timestamp(120) },
    ] {
        let predicate = places.and(filter);
        assert!(super::predecessor::sought_keys(&predicate, Some(&visibility)).eq(all()));
        assert!(super::predecessor::sought_keys(&predicate, None).ne(all()));
    }
}

#[test]
fn a_guard_requiring_a_unit_seeks_that_unit_s_entries_instead_of_its_places() {
    use rtdb_read::filter::{Column, Filter};
    let unit = Filter::Contains { column: Column::Units, value: typed::Value::Binary(b"subject".to_vec()) };
    for predicate in [every_place(Some(unit.clone())), Predicate { partition_in: [b"solo".to_vec()].into(), ..every_place(Some(Filter::And(vec![unit.clone()]))) }] {
        let keys = guarded(vec![adapter::Guard::Absent { predicate }]);
        let (lo, hi) = unit_entries(b"subject");
        assert!(keys.contains(&ReadKey::Keys { table: Index::Units.of(&table()), lo, hi }));
        assert!(!keys.iter().any(|key| matches!(key, ReadKey::Seek { table: sought, .. } if *sought == table().table_ref())),
            "no row range of the table is sought");
    }
}

#[test]
fn an_evolving_definition_records_the_position_of_the_define_that_added_each_column() {
    let column = |name: &str| typed::ColumnDef { name: name.to_owned(), ty: typed::ColumnType::Int64, nullable: true, backfill: Some(typed::Value::Int64(0)) };
    let def = TableDef { table: table(), columns: vec![column("a"), column("b")], indexes: Vec::new(), valid_mode: false.into(), expires: false, primary_key: vec!["_id".into()], partition_by: None };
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
    let visibility = ScopeTagColumn { column: typed::KEY_PREFIX.into() };
    let def = TableDef {
        table: table(), columns: Vec::new(), indexes: Vec::new(), valid_mode: false.into(), expires: false,
        primary_key: vec!["_id".into()], partition_by: None,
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
        primary_key: vec!["_id".into()], partition_by: None,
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
    use rtdb_storage_encoding::coord::{Cut as Basis, SpaceId, TimedCut};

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
    use rtdb_storage_encoding::{coord::SpaceId, id::Iid, key_id::KeyId};
    use crate::typed::routers::{RouterTraining, training_cells};
    use rtdb_fold_persisted::router_rows::{committed_routers, generation_cells};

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
        position: None, origin: None, entity_key: None, iid: Iid([iid; 16]),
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
    use rtdb_storage_encoding::coord::{DatabaseId, SpaceId};

    const DATABASE: DatabaseId = DatabaseId(*uuid::Uuid::from_u128(0x00000000000040008000000000000008).as_bytes());

    let store = rtdb_unit_store::memory::writer();
    let memory = rtdb_budget::memory::MemoryBudget::new(4 << 20);
    let buffers = Arc::new(BufferPool::new(Arc::clone(&store), 4 << 20, rtdb_effects::system::monotonic()));
    let head = HeadState::empty(SpaceId([3; 32]), DbHead::genesis(DATABASE.0), &store,
        rtdb_fold_persisted::catalog::PageCache::new(Arc::clone(&memory)), Default::default(), rtdb_keys::memory::lineage_keys());
    let mut state = TransactState::new(head, Arc::clone(&memory));
    let put = |from, to| Mutation::Put { table: table(), row: PutRow {
        key: rtdb_schema::model::PrimaryKey { prefix: b"here".to_vec(), suffix: vec![1] }, units: Default::default(), columns: Default::default(),
        valid_from: Some(Instant::At(from)), valid_to: Some(Instant::At(to)), expires: None,
    } };
    let define = Mutation::Define(TableDef {
        table: table(), columns: vec![], indexes: vec![], valid_mode: true.into(), expires: false, primary_key: vec!["_id".into()], partition_by: None,
    });
    for (at, op) in [(1, define), (2, put(10, 40)), (3, put(50, 60))] {
        let request = GuardedWrite::adapter_admitted([8; 32], adapter::Submit {
            database_id: LogId::of(DATABASE).bytes(), retry_key: RetryIdentity::perpetual([at as u8; 16]).unwrap(),
            guards: vec![], ops: vec![op], blinding: None, within: None,
        }, DecisionScope::unrestricted());
        let append = crate::transact::tests::prepare_typed(&state, &buffers, &request, at, None).await?;
        assert_eq!(state.adopt_prepared(&append)?.outcome, Outcome::Then);
    }

    let predicate = Predicate { partition_in: [b"here".to_vec()].into(), ..every_place(None) };
    let stored = table().table_ref();
    let iid = crate::typed::placer::row_iid(state.head().snapshot().lineage_keys(), &rtdb_storage_encoding::id::PlacementClass::Home,
        &stored, &rtdb_storage_encoding::row_key::row_key(b"here", &[1]))?;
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
    use rtdb_read::filter::{Column, Compare, Filter};
    use rtdb_unit_store::cache::BufferPool;
    use rtdb_storage_encoding::coord::{DatabaseId, SpaceId};
    use rtdb_storage_encoding::value::Value;

    const DATABASE: DatabaseId = DatabaseId(*uuid::Uuid::from_u128(0x00000000000040008000000000000009).as_bytes());
    const LATER: i64 = 1 << 40;

    let store = rtdb_unit_store::memory::writer();
    let memory = rtdb_budget::memory::MemoryBudget::new(16 << 20);
    let buffers = Arc::new(BufferPool::new(Arc::clone(&store), 4 << 20, rtdb_effects::system::monotonic()));
    let head = HeadState::empty(SpaceId([3; 32]), DbHead::genesis(DATABASE.0), &store,
        rtdb_fold_persisted::catalog::PageCache::new(Arc::clone(&memory)), Default::default(), rtdb_keys::memory::lineage_keys());
    let mut state = TransactState::new(head, Arc::clone(&memory));
    let put = |place: &[u8], id: u8, expires| Mutation::Put { table: table(), row: PutRow {
        key: rtdb_schema::model::PrimaryKey { prefix: place.to_vec(), suffix: vec![id] }, units: Default::default(), columns: Default::default(),
        valid_from: None, valid_to: None, expires: Some(Instant::At(expires)),
    } };
    let define = Mutation::Define(TableDef {
        table: table(), columns: vec![], indexes: vec![], valid_mode: false.into(), expires: true, primary_key: vec!["_id".into()], partition_by: None,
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
            guards: vec![], ops, blinding: None, within: None,
        }, DecisionScope::unrestricted());
        let append = crate::transact::tests::prepare_typed(&state, &buffers, &request, at, None).await?;
        assert_eq!(state.adopt_prepared(&append)?.outcome, Outcome::Then);
    }

    let entries = Index::Expires.of(&table());
    let here = Predicate { partition_in: [b"here".to_vec()].into(), ..every_place(None) };
    let one = Predicate { filter: Some(Filter::Compare { column: Column::Id, op: Compare::Eq, value: rtdb_schema::model::Value::Id(vec![1]) }), ..here.clone() };
    for commit in [60, 61, 79, 80, 81, 95].map(Timestamp) {
        let ended = |predicate: &Predicate| {
            let predicate = predicate.clone();
            let (head, buffers) = (state.head(), &buffers);
            async move {
                read_until(head, buffers, &mut read_admission(4 << 20)?, BTreeSet::new(), |reads| {
                    receipts::lookup_view(reads, head, |view| {
                        let defined = definitions(view)?.remove(&table()).expect("the table is defined");
                        let changes = rows::place_changes(view, &defined, &predicate, Version(3), commit)?.unwrap();
                        Ok(changes.expiring.iter().map(|row| row.key.suffix.clone()).collect::<BTreeSet<_>>())
                    })
                }).await
            }
        };
        let since_basis = |expires: i64| 60 < expires && expires <= commit.0;
        let (told, reads) = ended(&here).await?;
        let expected: BTreeSet<_> = soon.iter().filter(|(_, expires)| since_basis(*expires)).map(|(id, _)| vec![*id]).collect();
        assert_eq!(told, expected, "{commit:?}");
        let sought: usize = PartitionSeeks::of(&here).expiry_ranges(Some(61), predecessor_step::sought_until(commit.0)).iter()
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
async fn rows_since_a_cut_and_a_seek_at_the_head_show_what_their_whole_histories_show() -> Result<()> {
    use adapter::{EraseScope, Instant, Mutation, PutRow};
    use rtdb_fold_core::erasure::LineageErasures;
    use rtdb_fold_persisted::persisted::read_admission;
    use rtdb_unit_store::cache::BufferPool;
    use rtdb_storage_encoding::coord::{DatabaseId, SpaceId};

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
    let delete = |id: u8| Mutation::Delete { table: table(), key: rtdb_schema::model::PrimaryKey { prefix: b"here".to_vec(), suffix: vec![id] }, units: Default::default() };
    let mut carried = Vec::new();
    let (mut masks, mut cuts) = (LineageErasures::default(), Vec::new());
    let mut dropped_cut = None;
    let mut next_pos = 1u64;
    for at in 1..=LAST {
        let id = any(4) as u8;
        let op = match any(8) {
            _ if at == DROPPED => { carried.clear(); Mutation::DropTable { table: table(), permit: [7; 32] } }
            _ if at == 1 || at == DROPPED + 1 => Mutation::Define(TableDef {
                table: table(), columns: vec![], indexes: vec![], valid_mode: true.into(), expires: false, primary_key: vec!["_id".into()], partition_by: None,
            }),
            _ if at == LAST => delete(9),
            0 if at < LAST - 1 => delete(id),
            1 if at < LAST - 1 && !carried.is_empty() => {
                let erased = carried.swap_remove(any(carried.len() as u64) as usize);
                Mutation::Erase(EraseScope { scope_keys: [unit(erased)].into() })
            }
            kind => {
                // The last put lies after every commit, so the delete ends all of it.
                let last = at == LAST - 1;
                let (id, from) = if last { (9, 1 << 40) } else { (id, any(50) as i64) };
                carried.push(at);
                Mutation::Put { table: table(), row: PutRow {
                    key: rtdb_schema::model::PrimaryKey { prefix: b"here".to_vec(), suffix: vec![id] }, units: [unit(at)].into(), columns: Default::default(),
                    valid_from: (last || kind != 2).then_some(Instant::At(from)),
                    valid_to: (kind > 4).then_some(Instant::At(from + 1 + any(50) as i64)),
                    expires: None,
                } }
            }
        };
        let request = GuardedWrite::adapter_admitted([8; 32], adapter::Submit {
            database_id: LogId::of(DATABASE).bytes(), retry_key: RetryIdentity::perpetual([at as u8; 16]).unwrap(),
            guards: vec![], ops: vec![op], blinding: None, within: None,
        }, DecisionScope::unrestricted());
        let Resolved::Decided(append) = crate::transact::tests::resolve_typed(&state, &buffers, &request, next_pos, None).await? else {
            continue;
        };
        let TransactionRecord::Tx(tx) = append.record();
        for effect in tx.effects() {
            let Effect::EraseVersions { table, iid, versions, .. } = effect else { continue };
            for version in versions { masks.erase_version(table, *iid, *version, (tx.receipt.system_time, next_pos)); }
        }
        assert_eq!(state.adopt_prepared(&append)?.outcome, Outcome::Then);
        let cut = state.head().cut();
        if at == DROPPED + 1 { dropped_cut = Some(cut); }
        cuts.push(cut);
        next_pos += 1;
    }

    let head = state.head().with_lineage_erasures(Arc::new(masks));
    let stored = table().table_ref();
    let range = place_rows(b"here");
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
                let keys = view.reads.keys(&stored, lo, hi)?;
                assert!(since.iter().all(|(id, _)| keys.iter().any(|key| std::ptr::eq(*id, key.as_slice()))));
                assert!(since.windows(2).all(|pair| pair[0].0 < pair[1].0));
                assert_eq!(shown(since, *cut)?, whole(*cut)?, "{cut:?}");
            }
            let sought = view.reads.seek(&stored, lo, hi)?;
            let standing = shown(sought.iter().map(|(id, events)| (id.as_slice(), events.as_slice())).collect(), view.cut)?;
            assert_eq!(standing, whole(view.cut)?);
            let before = cuts.iter().rev().nth(1).copied().expect("a cut before the last");
            let ended = rtdb_storage_encoding::row_key::row_key(b"here", &[9]);
            let dropped = dropped_cut.expect("redefined table cut");
            assert!(whole(dropped)?.is_empty() && !standing.is_empty(), "no row of the ended generation shows");
            assert!(whole(before)?.contains_key(&ended) && !standing.contains_key(&ended));
            Ok(())
        })
    }).await?;
    Ok(())
}

#[tokio::test]
async fn cached_registry_reuses_definitions_across_unrelated_commits_and_invalidates_on_redefine() -> Result<()> {
    use adapter::{Mutation, PutRow};
    use rtdb_storage_encoding::coord::{DatabaseId, SpaceId};
    use rtdb_unit_store::cache::BufferPool;

    const DATABASE: DatabaseId = DatabaseId(*uuid::Uuid::from_u128(0x0000000000004000800000000000000b).as_bytes());
    let table = || TableName::new("app", "cached_notes").unwrap();
    let store = rtdb_unit_store::memory::writer();
    let memory = rtdb_budget::memory::MemoryBudget::new(16 << 20);
    let buffers = Arc::new(BufferPool::new(Arc::clone(&store), 4 << 20, rtdb_effects::system::monotonic()));
    let head = HeadState::empty(
        SpaceId([3; 32]),
        DbHead::genesis(DATABASE.0),
        &store,
        rtdb_fold_persisted::catalog::PageCache::new(Arc::clone(&memory)),
        Default::default(),
        rtdb_keys::memory::lineage_keys(),
    );
    let mut state = TransactState::new(head, Arc::clone(&memory));
    let submit = |tag: u8, guards: Vec<adapter::Guard>, ops: Vec<Mutation>| {
        GuardedWrite::adapter_admitted([8; 32], adapter::Submit {
            database_id: LogId::of(DATABASE).bytes(),
            retry_key: RetryIdentity::perpetual([tag; 16]).unwrap(),
            guards,
            ops,
            blinding: None,
            within: None,
        }, DecisionScope::unrestricted())
    };
    let put_row = |id: u8| Mutation::Put {
        table: table(),
        row: PutRow {
            key: rtdb_schema::model::PrimaryKey { prefix: b"here".to_vec(), suffix: vec![id] },
            units: BTreeSet::new(),
            columns: Default::default(),
            valid_from: None,
            valid_to: None,
            expires: None,
        },
    };
    let define = submit(1, vec![], vec![Mutation::Define(TableDef {
        table: table(),
        columns: vec![],
        indexes: vec![],
        valid_mode: false.into(),
        expires: false,
        primary_key: vec!["_id".into()],
        partition_by: None,
    })]);
    let Resolved::Decided(append1) = crate::transact::tests::resolve_typed(&state, &buffers, &define, 1, None).await? else { panic!() };
    assert_eq!(state.adopt_prepared(&append1)?.outcome, Outcome::Then);

    let put1 = submit(2, vec![], vec![put_row(1)]);
    let Resolved::Decided(append2) = crate::transact::tests::resolve_typed(&state, &buffers, &put1, 2, None).await? else { panic!() };
    assert_eq!(state.adopt_prepared(&append2)?.outcome, Outcome::Then);
    let cached_after_put1 = crate::typed::derive::cached_registry(state.head()).expect("registry cached after first unrelated put");
    assert!(cached_after_put1.registry_only().contains_key(&table()));

    let put2 = submit(3, vec![adapter::Guard::Unchanged {
        since: 2,
        predicate: Predicate {
            table: table(),
            partition_in: [b"here".to_vec()].into(),
            partition_prefixes: Default::default(),
            valid: rtdb_read::filter::ValidSelect::All,
            filter: None,
        },
    }], vec![put_row(2)]);
    let keys = state.read_keys(&put2, None);
    assert!(!keys.contains(&whole_table(&cells::definitions())), "warm cache skips whole-table sys.definitions scan");
    let Resolved::Decided(append3) = crate::transact::tests::resolve_typed(&state, &buffers, &put2, 3, None).await? else { panic!() };
    assert_eq!(state.adopt_prepared(&append3)?.outcome, Outcome::Then);
    let cached_after_put2 = crate::typed::derive::cached_registry(state.head()).expect("registry cache survives unrelated commit");
    assert!(Arc::ptr_eq(&cached_after_put1.registry_only(), &cached_after_put2.registry_only()));

    // An image and an erase install masks. The registry is read once under them, and kept from then on.
    state.rebase(state.head().with_lineage_erasures(Arc::default()))?;
    assert!(crate::typed::derive::cached_registry(state.head()).is_none(), "the registry was cached under other masks");
    let mut under_masks = None;
    for (tag, id) in [(4, 3), (5, 4)] {
        let put = submit(tag, vec![], vec![put_row(id)]);
        let Resolved::Decided(append) = crate::transact::tests::resolve_typed(&state, &buffers, &put, u64::from(tag), None).await? else { panic!() };
        assert_eq!(state.adopt_prepared(&append)?.outcome, Outcome::Then);
        let cached = crate::typed::derive::cached_registry(state.head()).expect("the registry is cached under masks");
        if let Some(earlier) = under_masks.replace(cached.registry_only()) {
            assert!(Arc::ptr_eq(&earlier, &cached.registry_only()));
        }
    }

    let drop_req = submit(6, vec![], vec![Mutation::DropTable { table: table(), permit: [7; 32] }]);
    let Resolved::Decided(append4) = crate::transact::tests::resolve_typed(&state, &buffers, &drop_req, 6, None).await? else { panic!() };
    assert_eq!(state.adopt_prepared(&append4)?.outcome, Outcome::Then);
    assert!(crate::typed::derive::cached_registry(state.head()).is_none(), "writing sys.definitions invalidates cached registry");
    Ok(())
}

#[tokio::test]
async fn a_guard_sees_a_change_of_a_plain_and_of_a_placed_table() -> Result<()> {
    use adapter::{Mutation, PutRow};
    use rtdb_storage_encoding::coord::{DatabaseId, SpaceId};

    const DATABASE: DatabaseId = DatabaseId(*uuid::Uuid::from_u128(0x0000000000004000800000000000000c).as_bytes());
    for partition_by in [None, Some("_id".to_owned())] {
        let store = rtdb_unit_store::memory::writer();
        let memory = rtdb_budget::memory::MemoryBudget::new(16 << 20);
        let buffers = Arc::new(rtdb_unit_store::cache::BufferPool::new(Arc::clone(&store), 4 << 20, rtdb_effects::system::monotonic()));
        let head = HeadState::empty(
            SpaceId([3; 32]), DbHead::genesis(DATABASE.0), &store, rtdb_fold_persisted::catalog::PageCache::new(Arc::clone(&memory)),
            Default::default(), rtdb_keys::memory::lineage_keys(),
        );
        let mut state = TransactState::new(head, Arc::clone(&memory));
        let submit = |tag: u8, guards: Vec<adapter::Guard>, ops: Vec<Mutation>| {
            GuardedWrite::adapter_admitted([8; 32], adapter::Submit {
                database_id: LogId::of(DATABASE).bytes(), retry_key: RetryIdentity::perpetual([tag; 16]).unwrap(),
                guards, ops, blinding: None, within: None,
            }, DecisionScope::unrestricted())
        };
        let put = |id: u8| Mutation::Put {
            table: placed_table(),
            row: PutRow {
                key: rtdb_schema::model::PrimaryKey { prefix: b"here".to_vec(), suffix: vec![id] }, units: BTreeSet::new(),
                columns: Default::default(), valid_from: None, valid_to: None, expires: None,
            },
        };
        let unchanged = |since: u64| adapter::Guard::Unchanged {
            since,
            predicate: Predicate {
                table: placed_table(), partition_in: [b"here".to_vec()].into(), partition_prefixes: Default::default(),
                valid: rtdb_read::filter::ValidSelect::All, filter: None,
            },
        };
        let define = Mutation::Define(TableDef { partition_by: partition_by.clone(), ..placed_def() });
        for (tag, guards, op) in [(1, vec![], define), (2, vec![], put(1)), (3, vec![unchanged(2)], put(2))] {
            let request = submit(tag, guards, vec![op]);
            let Resolved::Decided(append) = crate::transact::tests::resolve_typed(&state, &buffers, &request, u64::from(tag), None).await?
            else { panic!("write {tag} of {partition_by:?}") };
            assert_eq!(state.adopt_prepared(&append)?.outcome, Outcome::Then);
        }
        let stale = submit(4, vec![unchanged(2)], vec![put(3)]);
        let Resolved::Answered(answer) = crate::transact::tests::resolve_typed(&state, &buffers, &stale, 4, None).await?
        else { panic!("the guard missed the change of {partition_by:?}") };
        assert!(matches!(answer.adapter, Some(adapter::Evidence::Unrecorded(adapter::Refusal::AssertFailed { .. }))), "{partition_by:?}");
    }
    Ok(())
}
