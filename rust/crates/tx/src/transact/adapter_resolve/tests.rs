use super::*;
use rtdb_typed::escrow::{AccountId, Action, Movement, Request};
use rtdb_typed::fence::{FenceId, FenceKey, FenceLineage, FenceNamespace};
use rtdb_value::{coord::DatabaseId, labels::{BoundAuthority, DecisionVisibility}};

fn table() -> TableName { TableName::new("app", "accounts").unwrap() }

const ESCROW_DATABASE: DatabaseId = DatabaseId([6; 16]);
const ISSUER: [u8; 32] = [7; 32];
const HOLDER: [u8; 32] = [8; 32];

fn escrow_fence() -> FenceId {
    FenceId {
        namespace: FenceNamespace::of_principal(ISSUER),
        key: FenceKey { lineage: FenceLineage::first(ESCROW_DATABASE), slot: 1 },
    }
}

fn escrow_request(principal: [u8; 32], action: Action, retry: u8, authority: BoundAuthority) -> GuardedWrite {
    let movement = Movement {
        bound: adapter::BoundGroup { table: table(), index: "cap".into(), scope: Vec::new() },
        request: Request {
            account: AccountId { issuer: ISSUER, account: [1; 32] },
            declaration_generation: std::num::NonZeroU64::MIN,
            action,
        },
    };
    let submit = adapter::Submit {
        database_id: LogId::of(ESCROW_DATABASE).bytes(),
        retry_key: vec![retry; 16],
        guards: Vec::new(),
        ops: vec![adapter::Mutation::ExternalEscrow(movement)],
        alternative: None,
        within: None,
    };
    GuardedWrite::adapter_admitted(principal, submit, DecisionVisibility::unrestricted().with_bound_authority(authority))
}

fn escrow_test_state() -> TransactState {
    use rtdb_fold_persisted::{catalog::PageCache, head::HeadState, history::DbHead};
    use rtdb_value::coord::SpaceId;

    let store = rtdb_unit_store::memory::writer();
    let memory = rtdb_budget::memory::MemoryBudget::new(1 << 20);
    let cut = Cut { basis: Basis::new(ESCROW_DATABASE.0, 2), system_time: Timestamp(2) };
    let meta = DbHead::genesis(ESCROW_DATABASE.0).advance(cut).unwrap();
    let head = HeadState::empty(
        SpaceId([3; 32]), meta, &store,
        PageCache::new(Arc::clone(&memory)), rtdb_format::trie::TrieConfig::default(),
        rtdb_keys::memory::lineage_keys(),
    );
    TransactState::new(head, memory)
}

fn order_escrow(state: &TransactState, request: &GuardedWrite, stored: Option<&StoredReceipt>) -> Result<Resolved> {
    let (principal, submit) = request.adapter_submit().unwrap();
    let position = state.cut().basis.position() + 1;
    let now = Timestamp(position as i64);
    let set = rtdb_fold_persisted::persisted::ReadSet::empty(state.cut());
    super::super::state::prepare(state.head(), state.memory(), &set, Some(submit), state.record_facts(), |view| {
        resolve_adapter(view, AdapterResolve {
            request, principal, submit, stored, position, now, canonical_request: request.canonical_request()?,
            receipt_retention: ADAPTER_RECEIPT_RETENTION, typed_places: crate::typed::placer::declared_place,
            counter_epoch: None, time: None, commit_ts: None, witnessed_lower: None, single_shard: None,
            binding_xact: None, answer_replays: None, committed_fence_head: None, scoped_attempt: None,
        })
    })
}

#[test]
fn refused_as_revoked_issue_refuses_the_same_holders_next_redeem() -> Result<()> {
    use rtdb_value::principal_revocation::{PrincipalRevocations, TerminalPrincipalRevocation};

    let mut state = escrow_test_state();
    let row = TerminalPrincipalRevocation::new("cell".into(), HOLDER, uuid::Uuid::from_u128(42))?;
    let mut observed = PrincipalRevocations::empty("cell".into());
    observed.observe(row.clone())?;
    let issue = escrow_request(ISSUER, Action::Issue { holder: HOLDER, units: 7, fence: escrow_fence() }, 1, BoundAuthority::Write)
        .with_observed_revocations(Arc::new(observed))?;
    let refused = Refusal::ExternalEscrow(rtdb_typed::escrow::Refusal::Unauthorized);
    let Resolved::Decided(plan, _) = order_escrow(&state, &issue, None)? else { panic!("expected a recorded refusal"); };
    let at = plan.cut().basis.version();
    assert_eq!(plan.meta().principal_revocations().receipt(&HOLDER), Some((&row, at)));
    let entry = plan.entry()?;
    let record = TransactionRecord::from_entry(&entry, &rtdb_format::log_record::AlignedRecordFacts)?.unwrap();
    let TransactionRecord::Tx(tx) = &record;
    assert_eq!(tx.metadata().trust_revocations().unwrap().rows(), std::slice::from_ref(&row));
    assert!(tx.effects().is_empty());
    assert_eq!(tx.receipt().adapter, Some(Evidence::Refused(refused.clone())));

    let mut missing_trust = tx.clone();
    missing_trust.metadata.set_trust_revocations(None);
    assert_eq!(state.apply(at.0, TransactionRecord::Tx(missing_trust)).unwrap_err().code, invalid_record().code);

    let receipt = state.apply(at.0, record)?.unwrap();
    assert_eq!(receipt.basis.version(), at);
    assert_eq!(receipt.adapter, Some(Evidence::Refused(refused.clone())));
    assert_eq!(state.head().meta.principal_revocations().receipt(&HOLDER), Some((&row, at)));

    let redeem = escrow_request(HOLDER, Action::Redeem { reservation: [2; 32], units: 2, fence: escrow_fence() },
        2, BoundAuthority::EscrowHold);
    let Resolved::Answered(receipt) = order_escrow(&state, &redeem, None)? else { panic!("the next Redeem should refuse"); };
    assert_eq!(receipt.adapter, Some(Evidence::Unrecorded(refused)));
    assert_eq!(receipt.basis.version(), at);
    Ok(())
}

#[test]
fn retained_issue_receipt_replays_before_the_activation_gate() -> Result<()> {
    let state = escrow_test_state();
    let issue = escrow_request(ISSUER, Action::Issue { holder: HOLDER, units: 7, fence: escrow_fence() }, 1, BoundAuthority::Write);
    assert_eq!(order_escrow(&state, &issue, None).err().unwrap().code, rtdb_typed::errors::ESCROW_ACTIVATION_INCOMPLETE);

    let original_cut = Cut { basis: Basis::new(ESCROW_DATABASE.0, 1), system_time: Timestamp(1) };
    let mut receipt = judgment::answer(&issue.key, original_cut, Evidence::Applied {
        head: Head { cut: LogCut { log: LogId::of(ESCROW_DATABASE), through: Version(1) }, time: Some(Timestamp(1)) },
        branch: adapter::Branch::Primary, batch_digest: [4; 32], adds: Vec::new(), condition_adds: Vec::new(),
        row_deadlines: Vec::new(), cancelled: Vec::new(), erasures: Vec::new(), fit_denials: Vec::new(),
        fences: Vec::new(), escrow: Some(rtdb_typed::escrow::Receipt::Issued { units: 7 }),
    });
    let submission = issue.adapter.as_ref().unwrap();
    let fingerprint = crate::adapter::ordered_fingerprint(submission, &submission.submit).unwrap();
    let stored = StoredReceipt {
        receipt: receipt.clone(), fingerprint: submission.visibility.bind_submit_fingerprint(fingerprint).into(),
        receipt_namespace: None, publication_intent: None, anchor: Place::Home,
    };
    let Resolved::Answered(replayed) = order_escrow(&state, &issue, Some(&stored))? else { panic!("expected an exact replay"); };
    receipt.replayed = true;
    assert_eq!(replayed, receipt);
    Ok(())
}

#[test]
fn escrow_put_checks_its_exact_payload_on_the_owner_and_in_a_carried_subset() -> Result<()> {
    let table = table();
    let row = typed::Row {
        id: b"reservation".to_vec(),
        place: b"site".to_vec(),
        units: BTreeSet::new(),
        columns: [("units".to_owned(), typed::Value::Int64(2))].into(),
        valid: typed::ValidTime::ALWAYS,
        expires: Some(200),
    };
    let cut = Cut { basis: Basis::new([1; 16], 7), system_time: Timestamp(100) };
    let cells = cells::cells(&row)?;
    let mut stored = cells.clone();
    stored.insert("_id".to_owned(), entity_id(&row.key()).as_value());
    stored.insert(SystemColumn::WrittenBasis.name().into(), Value::Binary(cut.basis.to_bytes().to_vec()));
    let valid = rtdb_value::time::Interval::new(cut.system_time, Timestamp::MAX)?;
    let put = |cells| Effect::Put { table: table.table_ref(), valid, cells };
    let exact = put(stored.clone());
    assert!(check_escrow_put(&table, &row, cells.clone(), std::slice::from_ref(&exact), cut, true).is_ok());
    assert!(check_escrow_put(&table, &row, cells.clone(), &[], cut, true).is_err());
    assert!(check_escrow_put(&table, &row, cells.clone(), &[], cut, false).is_ok());
    stored.insert("units".to_owned(), Value::I64(3));
    assert!(check_escrow_put(&table, &row, cells.clone(), &[put(stored)], cut, false).is_err());
    assert!(check_escrow_put(&table, &row, cells, &[exact.clone(), exact], cut, true).is_err());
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
    assert!(ledger_erase_after(&open, &boundary, Version(8)));
    let reflected = open.record_lineage_masks(Version(9), &[(issuer, 7)]);
    assert!(ledger_erase_after(&reflected, &boundary, Version(8)));
    assert!(!ledger_erase_after(&reflected, &boundary, Version(9)));
}

#[test]
fn a_membership_owner_can_invalidate_a_witness_without_a_data_write() {
    use rtdb_index::{projection::VersionId, section::{IndexDelta, Sign, Summary}, witness::{DerivedFootprint, MembershipRange}};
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
    let witness = WitnessEvidence::new(cut, 0, &rtdb_value::labels::ReaderScope::Unrestricted, selection, footprint, Timestamp(50));
    let grant = SignedEntry {
        key, version: VersionId { iid: [1; 16], system_from: 60, version: 0, ordinal: 0 },
        at: 6, time: 60, sign: Sign::Plus, payload: Vec::new(), summary: Summary { rows: 1, ..Summary::default() },
    };
    let part = |commits| WitnessPart {
        commits, router: None, epoch: None, expiry: None, summary_slices: Vec::new(), conflict: None,
    };
    let owners = || vec![part(BTreeMap::new()), part(BTreeMap::from([
        (6, (IndexDelta::from([(section.clone(), vec![grant.clone()])]), false)),
    ]))];
    assert!(matches!(judge_witness_parts(&witness, owners(), Version(6), Timestamp(60)).unwrap(),
        super::super::LiveWitness::Invalidated));
    assert_eq!(judge_unchanged_witness_parts(&witness, owners(), Version(5)).unwrap(), None);
    assert_eq!(judge_unchanged_witness_parts(&witness, owners(), Version(6)).unwrap(), Some(Version(6)));
}

#[test]
fn membership_selectors_are_judged_independently_in_one_commit() {
    use rtdb_index::{projection::VersionId, section::{IndexDelta, Sign, Summary}, witness::{DerivedFootprint, MembershipRange}};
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
    let witness = WitnessEvidence::new(cut, 0, &rtdb_value::labels::ReaderScope::Unrestricted, selection, footprint, Timestamp(50));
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
        router: None, epoch: None, expiry: None, summary_slices: Vec::new(), conflict: None,
    }];
    assert_eq!(judge_unchanged_witness_parts(&witness, parts(vec![signed(2, Sign::Plus)]), Version(6)).unwrap(), None);
    let transferred = vec![signed(1, Sign::Minus), signed(3, Sign::Plus)];
    assert_eq!(judge_unchanged_witness_parts(&witness, parts(transferred.clone()), Version(6)).unwrap(), Some(Version(6)));
    assert!(matches!(judge_witness_parts(&witness, parts(transferred), Version(6), Timestamp(60)).unwrap(),
        super::super::LiveWitness::Invalidated));
}

/// SHARD-v2 ix-guard: the parts of a witness that spans two owners are judged by one matcher at one cut. A commit on
/// either owner's place invalidates it, a commit above the cut or on a place outside the footprint does not, and a
/// stale part, an expired row or a cut below the witness's own is judged as the unsharded evaluator judges them.
#[test]
fn a_witness_spanning_two_owners_is_judged_by_one_matcher_at_one_cut() {
    use rtdb_typed::filter::ValidSelect;
    use rtdb_index::{projection::VersionId, section::{IndexDelta, Sign, SignedEntry, Summary}, footprint::Footprint};
    use rtdb_value::index_key::{ordered_place, prefix_range};
    use rtdb_index::witness::DerivedFootprint;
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
    let witness = WitnessEvidence::new(cut, 0, &rtdb_value::labels::ReaderScope::Unrestricted, selection, footprint, Timestamp(60));
    let write = |place: &[u8], at: u64| -> (u64, (IndexDelta, bool)) {
        let entry = SignedEntry {
            key: ordered_place(place), version: VersionId { iid: [1; 16], system_from: at as i64, version: at, ordinal: 0 },
            at, time: at as i64, sign: Sign::Minus, payload: Vec::new(), summary: Summary::default(),
        };
        (at, (BTreeMap::from([(key.clone(), vec![entry])]), false))
    };
    let part = |commits: Vec<(u64, (IndexDelta, bool))>| WitnessPart {
        commits: commits.into_iter().collect(), router: None, epoch: None, expiry: None, summary_slices: Vec::new(), conflict: None,
    };
    let judge = |parts: Vec<WitnessPart>, through: u64| judge_witness_parts(&witness, parts, Version(through), Timestamp(70));
    let invalidated = |judged: Result<crate::transact::LiveWitness>| matches!(judged, Ok(crate::transact::LiveWitness::Invalidated));
    let stable = |judged: Result<crate::transact::LiveWitness>| matches!(judged, Ok(crate::transact::LiveWitness::Stable { expiry: None }));

    assert!(stable(judge(vec![part(vec![]), part(vec![])], 8)), "no owner wrote since the cut");
    assert!(invalidated(judge(vec![part(vec![write(b"left", 7)]), part(vec![])], 8)), "a change on the first owner's place");
    assert!(invalidated(judge(vec![part(vec![]), part(vec![write(b"right", 6)])], 8)), "a change on the second owner's place");
    assert!(stable(judge(vec![part(vec![write(b"left", 9)]), part(vec![write(b"right", 9)])], 8)),
        "a part that holds frames above the cut reads what the cut reads");
    assert!(stable(judge(vec![part(vec![write(b"elsewhere", 7)]), part(vec![])], 8)), "a place outside the footprint is not read");
    assert!(invalidated(judge(vec![part(vec![write(b"left", 8)]), part(vec![write(b"right", 8)])], 8)),
        "the commits of one version across owners are one commit, at the cut itself");
    assert!(judge(vec![part(vec![])], 4).is_err(), "a witness minted above the cut is not judged by it");

    let mut stale = part(vec![]);
    stale.conflict = Some(Version(20));
    assert!(invalidated(judge(vec![part(vec![]), stale], 8)), "a stale definition on any owner invalidates, above the cut too");
    let mut routed = part(vec![]);
    routed.router = Some(Version(7));
    assert!(invalidated(judge(vec![routed], 8)));
    let mut late = part(vec![]);
    late.router = Some(Version(9));
    assert!(stable(judge(vec![late], 8)));
    let epoch = || WitnessPart { epoch: Some(Version(9)), ..part(vec![]) };
    assert!(stable(judge(vec![part(vec![]), epoch()], 8)));
    assert!(invalidated(judge(vec![part(vec![]), epoch()], 9)));
    assert_eq!(judge_unchanged_witness_parts(&witness, vec![part(vec![]), epoch()], Version(8)).unwrap(), None);
    assert_eq!(judge_unchanged_witness_parts(&witness, vec![part(vec![]), epoch()], Version(9)).unwrap(), Some(Version(9)));
    let (mut soon, mut later) = (part(vec![]), part(vec![]));
    soon.expiry = Some(Timestamp(70));
    later.expiry = Some(Timestamp(90));
    assert!(invalidated(judge(vec![later, soon], 8)), "the earliest owner's expiry has passed");
    let mut pending = part(vec![]);
    pending.expiry = Some(Timestamp(90));
    assert!(matches!(judge(vec![pending], 8), Ok(crate::transact::LiveWitness::Stable { expiry: Some(Timestamp(90)) })));
}

#[test]
fn a_vector_witness_detects_new_router_activation_taint_or_retirement_at_its_places() {
    use rtdb_index::generation::{Coverage, RouterGeneration, RouterScope};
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
    let coverage = Coverage { segments: 1, built: 1 };
    let event = |time, generation: RouterGeneration| StoredEvent {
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
    assert_eq!(first_router_change(old_or_unrelated.iter(), &projected, &predicate, at, &|_| true).unwrap(), None);
    assert_eq!(first_router_change([event(15, retired)].iter(), &projected, &predicate, at, &|_| true).unwrap(), Some(Version(15)));
    let changes = [
        event(14, tainted),
        event(13, staged(b"here", key.identity).activate(Version(13), coverage).unwrap()),
    ];
    assert_eq!(first_router_change(changes.iter().take(1), &projected, &predicate, at, &|_| true).unwrap(), Some(Version(14)));
    assert_eq!(first_router_change(changes.iter().chain(&old_or_unrelated), &projected, &predicate, at, &|_| true).unwrap(), Some(Version(13)));
}

#[test]
fn an_erase_by_unit_finds_no_version_below_an_erase_of_the_whole_entity() {
    let event = |system_from: i64, operation: StoredOperation| StoredEvent {
        position: None, origin: None, entity_key: None, iid: rtdb_value::id::Iid([1; 16]),
        system_from: rtdb_value::timestamp::Timestamp(system_from), commit_position: 0,
        valid_time: rtdb_value::time::Interval::ALL, operation, recency: None,
    };
    let put = || StoredOperation::Put(StructFields::from([("_id".into(), Value::Binary(b"a".to_vec()))]));
    let events = vec![
        event(40, put()),
        event(35, StoredOperation::Delete),
        event(30, put()),
        event(20, StoredOperation::Erase),
        event(10, put()),
    ];
    let found: Vec<i64> = erasure::unerased_puts(events).map(|event| event.system_from.0).collect();
    assert_eq!(found, [40, 30]);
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
        LoweredOp::Row(RowEffect::Put { table, rows, .. }) => rows.iter().map(|row| (table.clone(), key(&row.id), 0)).collect::<Vec<_>>(),
        LoweredOp::CloseUnits(units) => units.iter().map(|unit| (erased_units::marker_table(), key(&erased_units::marker_id(unit)), 0)).collect(),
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
fn a_delete_records_its_change_and_an_erase_ends_the_erased_units_entries_only() {
    let key = row(b"a", &[], None).key();
    let place = b"tenant\0a".to_vec();
    let deleted = lower(&[adapter::Write::Delete { table: table(), key: key.clone(), valid: adapter::DeleteValidTime::FromCommit }], &BTreeSet::new(), 8, Timestamp(20), &|_| false).unwrap();
    assert_eq!(written(&deleted), BTreeSet::from([
        (table().table_ref(), key.clone(), 1),
        (Index::Changes.of(&table()), index::changes_key(&place, 8, b"a"), 0),
    ]));
    let version = adapter::VersionAt { system_from: Timestamp(5), version: 0, ordinal: 2 };
    let erase = adapter::Write::Erase {
        table: table(), key: key.clone(), permit: [1; 32], units: [b"u1".to_vec()].into(), versions: vec![version], ends_visible: true,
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
    ]));
}

fn placed_table() -> TableName { TableName::new("app", "placed").unwrap() }

fn placed_def() -> TableDef {
    TableDef {
        table: placed_table(), columns: Vec::new(), indexes: Vec::new(), valid_time: false, expires: true,
        place_by: Some(typed::PlaceBy::place()),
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
    let rows: Vec<_> = ops.iter().filter_map(|op| match op { LoweredOp::Row(RowEffect::Put { table, rows, .. }) => Some((table.clone(), &rows[0])), _ => None }).collect();
    assert_eq!(rows.len(), 5, "the row and its four index entries");
    for (written, row) in &rows {
        let has_place = matches!(row.cells.get(typed::PLACE), Some(Cell::Value(Value::Binary(place))) if place == b"tenant");
        assert!(has_place, "{written}: every row and entry carries the place cell its locality is read from");
    }
    let key = put.key();
    let deleted = lower(&[adapter::Write::Delete { table: table.clone(), key: key.clone(), valid: adapter::DeleteValidTime::FromCommit }], &BTreeSet::new(), 8, Timestamp(20), &placed).unwrap();
    let deletes: Vec<_> = deleted.iter().filter_map(|op| match op { LoweredOp::Row(RowEffect::DeletePlaced { table, rows, .. }) => Some((table.clone(), rows.clone())), _ => None }).collect();
    assert_eq!(deletes.len(), 1);
    assert_eq!(deletes[0].0, table.table_ref());
    assert_eq!(deletes[0].1, vec![PlacedEntity { id: EntityId::Binary(key.clone()), locality: locality(b"tenant") }]);
    assert!(!deleted.iter().any(|op| matches!(op, LoweredOp::Row(RowEffect::Delete { table: deleted, .. }) if *deleted == table.table_ref())),
        "a placed row is never deleted by its _id alone");
    let version = adapter::VersionAt { system_from: Timestamp(5), version: 0, ordinal: 2 };
    let erase = adapter::Write::Erase {
        table: table.clone(), key: key.clone(), permit: [1; 32], units: [b"u1".to_vec()].into(), versions: vec![version], ends_visible: true,
    };
    let erased = lower(&[erase], &BTreeSet::new(), 9, Timestamp(20), &placed).unwrap();
    assert!(erased.iter().any(|op| matches!(op, LoweredOp::Row(RowEffect::ErasePlaced { table: units, rows, .. })
        if *units == Index::Units.of(&table) && rows[0].locality == locality(b"tenant"))),
        "an erased unit's entry is erased at its row's place");
    let swept = lower(&[adapter::Write::EndExpiries { table: table.clone(), key, expiries: [900].into() }], &BTreeSet::new(), 8, Timestamp(20), &placed).unwrap();
    assert!(swept.iter().any(|op| matches!(op, LoweredOp::Row(RowEffect::DeletePlaced { table: ended, .. }) if *ended == Index::Expires.of(&table))),
        "an expiry entry is ended at its row's place");
}

#[test]
fn a_table_defined_in_the_same_batch_is_placed_from_its_define_on() {
    let key = typed::Row { id: b"a".to_vec(), place: b"tenant".to_vec(), units: BTreeSet::new(), valid: typed::ValidTime::ALWAYS, expires: None, columns: BTreeMap::new() };
    let writes = [
        adapter::Write::Define { def: placed_def(), lineage: adapter::Lineage::Fresh, visibility: None, uncovered_fields: Default::default() },
        adapter::Write::Delete { table: placed_table(), key: key.key(), valid: adapter::DeleteValidTime::FromCommit },
    ];
    let ops = lower(&writes, &BTreeSet::new(), 3, Timestamp(20), &|_| false).unwrap();
    assert!(ops.iter().any(|op| matches!(op, LoweredOp::Row(RowEffect::DeletePlaced { table, .. }) if *table == placed_table().table_ref())));
}

#[test]
fn a_decision_reads_a_placed_typed_row_at_the_iid_of_the_place_its_key_carries() {
    let keys = rtdb_keys::lineage::LineageKeys::derive(&[0x5a; 32]).unwrap();
    let class = rtdb_value::id::PlacementClass::PlaceBy { column: rtdb_value::id::KEY_PLACE_COLUMN.into() };
    let key = rtdb_value::place::row_key(b"tenant", b"a");
    let ReadKey::Point { iid, .. } = typed_point(&keys, &class, &placed_table().table_ref(), &key) else { panic!("a point read") };
    assert_eq!(iid.0[..4], keys.place("", &locality(b"tenant")), "the prefetch reads where the row was written");
    let unplaced = typed_point(&keys, &rtdb_value::id::PlacementClass::Home, &placed_table().table_ref(), &key);
    assert_eq!(unplaced, point(&keys, &placed_table().table_ref(), &EntityId::Binary(key)), "a table not placed is read at Home as before");
}

#[test]
fn a_sweep_lowers_to_its_row_s_delete_and_change_and_ends_exactly_the_entries_it_names() {
    let key = row(b"a", &[], None).key();
    let place = b"tenant\0a".to_vec();
    let swept = [
        adapter::Write::Delete { table: table(), key: key.clone(), valid: adapter::DeleteValidTime::All },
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
        if let LoweredOp::Row(RowEffect::Delete { valid, .. }) = op {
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
        database_id: [0; 32], retry_key: vec![1; 16], ops: Vec::new(), alternative: None, within: None,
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
    let submit = adapter::Submit { database_id: [0; 32], retry_key: vec![1; 16], ops: Vec::new(), alternative: None, within: None, guards };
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
        database_id: [0; 32], retry_key: vec![1; 16], guards: vec![], within: None,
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
    let submit = publication::join(LogId::from_bytes([1; 32]), vec![1; 16], None, [&part]).unwrap();
    let prefix = StagedUnchangedPrefix { through: 7, mask: [3; 32], guards: [0].into(), absent_guards: Default::default() };
    let request = GuardedWrite::publication_admitted([1; 32], submit, [2; 32], None, DecisionVisibility::unrestricted())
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
    let submit = publication::join(LogId::from_bytes([1; 32]), vec![1; 16], None, [&part]).unwrap();
    let prefix = StagedUnchangedPrefix { through: 7, mask: [3; 32], guards: Default::default(), absent_guards: [0].into() };
    let request = GuardedWrite::publication_admitted([1; 32], submit, [2; 32], None, DecisionVisibility::unrestricted())
        .reuse_staged_guards([(&part, &prefix)]).unwrap();
    let mut keys = BTreeSet::new();
    read_keys(&rtdb_keys::lineage::LineageKeys::derive(&[0x5a; 32]).unwrap(), &|_| rtdb_value::id::PlacementClass::Home,
        request.adapter.as_ref().unwrap(), &DbHead::genesis([1; 16]), &mut keys);
    assert!(keys.contains(&ReadKey::BatchTime { pos: 7 }));
    assert!(change_keys(&predicate, 7).iter().all(|key| keys.contains(key)));
    assert!(super::predecessor::sought_keys(&predicate).iter().all(|key| !keys.contains(key)));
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
    let def = TableDef { table: table(), columns: vec![column("a"), column("b")], indexes: Vec::new(), valid_time: false, expires: false, place_by: None };
    let lineage = adapter::Lineage::Evolves { added: BTreeMap::from([("a".to_owned(), 2)]), adds: BTreeSet::from(["b".to_owned()]), staged: Vec::new() };
    let registry = cells::definitions();
    let stored = lower(&[adapter::Write::Define { def: def.clone(), lineage, visibility: None, uncovered_fields: Default::default() }], &BTreeSet::new(), 4, Timestamp(20), &|_| false).unwrap().into_iter().find_map(|op| match op {
        LoweredOp::Row(RowEffect::Put { table, rows, .. }) if table == registry => Some(rows[0].cells.iter().map(|(name, cell)| match cell {
            Cell::Value(value) => (name.clone(), value.clone()),
            _ => panic!("a definition is a plain value"),
        }).collect::<StructFields<Value>>()),
        _ => None,
    }).unwrap();
    assert_eq!(cells::decode_definition(&stored).unwrap(), Defined { def, added: BTreeMap::from([("a".to_owned(), 2), ("b".to_owned(), 4)]), staged: Vec::new(), uncovered_fields: Default::default() });
}

#[test]
fn a_typed_visibility_declaration_lowers_to_the_native_catalog_effect() {
    let visibility = Visibility { column: typed::PLACE.into() };
    let def = TableDef {
        table: table(), columns: Vec::new(), indexes: Vec::new(), valid_time: false, expires: false,
        place_by: None,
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
        valid_time: false,
        expires: false,
        place_by: None,
    };
    let fixed: BTreeSet<TableRef> = Index::ALL.iter().map(|kind| kind.of(&table())).chain([table().table_ref()]).collect();
    let fresh = lower(&[adapter::Write::Define { def, lineage: adapter::Lineage::Fresh, visibility: None, uncovered_fields: Default::default() }], &BTreeSet::new(), 3, Timestamp(20), &|_| false).unwrap();
    for op in &fresh {
        if let LoweredOp::TypedStorage { table, .. } = op {
            assert!(fixed.contains(table), "{table} is declared beside the typed table");
        }
    }
    assert!(written(&fresh).iter().all(|(table, _, _)| *table == cells::definitions()), "a definition writes its registry row alone");
}

#[test]
fn a_binding_copy_checks_create_only_vacancy_at_its_predecessor() {
    use rtdb_typed::erase::binding::{BindingIntent, BindingRef, BoundUnit};

    let incumbent = BoundUnit::new_dated(1, 0, [7; 10]).unwrap();
    let binding = BindingRef { place: b"label".to_vec(), subject: [8; 32], intent: BindingIntent::Propose(incumbent) };
    let rows = [binding.live_row(incumbent, 1)];
    assert!(check_binding_copy_vacancy(&[], Timestamp(10), |_| false).is_ok());
    let refused = check_binding_copy_vacancy(&rows, Timestamp(10), |_| false).unwrap_err();
    assert_eq!(refused.code, crate::errors::BINDING_PREMISE);
    assert!(check_binding_copy_vacancy(&rows, Timestamp(10), |digest| *digest == incumbent.anchor().digest().0).is_ok());
}
