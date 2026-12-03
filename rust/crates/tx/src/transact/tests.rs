use super::*;
use rtdb_types::rtdb_v1::{ClaimEvidence, ClaimFootprint, ClaimRegion, ClaimScope, ClaimSealer};

const INCARNATION: [u8; 16] = [1; 16];
const DEFAULT: &[&str] = &[LINEARIZABLE, TRANSACT_REQUIRES];
const MULTI: &[&str] = &[LINEARIZABLE, TIMED_TRANSACT, TRANSACT_REQUIRES];

fn claims() -> ClaimSealer { ClaimSealer::new(INCARNATION, [2; 32]) }
fn table() -> TableRef { TableRef::new("public", "docs") }
fn basis(position: u64) -> Basis { Basis::new(INCARNATION, position) }

fn request(key: u8, ops: Vec<Op>) -> Transact {
    Transact { key: vec![key; 16], require: Vec::new(), window: Window::default(), guards: Vec::new(), ops, otherwise: Vec::new(), requires: Vec::new(), custody_request_digest: None, request_memory: None }
}

fn put(branch: &str, id: i64, key: &str) -> Op {
    let row = Row { id: EntityId::Integer(id), valid: None, cells: StructFields::from([("key".into(), Cell::Value(Value::Utf8(key.into())))]), custody_group: None, protected_columns: Vec::new(), custody_payload: None };
    Op::Put { branch: branch.into(), table: table(), rows: vec![row], if_absent: false }
}

fn fork(child: &str, position: u64) -> Op {
    Op::Fork { child: child.into(), from: (MAIN_BRANCH.into(), basis(position)), writable: true, expires_at: None }
}

fn plan(state: &TransactState, request: &Transact, at: u64, now: i64, features: &[&str]) -> PreparedAppend {
    let Resolution::Append(prepared) = state.resolve(request, at, Timestamp(now), features, &claims()).unwrap() else {
        panic!("expected append");
    };
    assert_eq!(prepared.position(), at);
    prepared
}

fn apply(state: &mut TransactState, at: u64, record: &TransactionRecord) -> Option<Receipt> {
    state.apply(at, TransactionRecord::decode(&record.encode().unwrap()).unwrap()).unwrap()
}

fn commit(state: &mut TransactState, at: u64, request: &Transact) -> Receipt {
    let prepared = plan(state, request, at, at as i64 * 10, DEFAULT);
    apply(state, at, prepared.record()).unwrap()
}

fn visible(state: &TransactState, branch: &str, layer: Layer, at: i64) -> Vec<i64> {
    let view = state.index().view(branch, At::Latest, layer, Timestamp(at)).unwrap();
    view.ids(&table()).into_iter().filter_map(|id| match id {
        EntityId::Integer(n) if view.row(&table(), id, Timestamp(at)).is_some() => Some(*n),
        _ => None,
    }).collect()
}

fn store_append(key: u8, since: u64, reads: Vec<KeyRange>, writes: Vec<StoreWrite>, window: Window) -> Transact {
    store_append_with_bounds(key, since, reads, writes, Vec::new(), window)
}

fn store_append_with_bounds(
    key: u8, since: u64, reads: Vec<KeyRange>, writes: Vec<StoreWrite>, bounds: Vec<StoreBound>, window: Window,
) -> Transact {
    Transact {
        key: vec![key; 16], require: Vec::new(), window: Window::default(),
        guards: reads.into_iter().map(|range| Guard::Unwritten { range, since: basis(since) }).collect(),
        ops: vec![Op::Store(StoreAppend { alternative: None, writes, bounds, derives: Vec::new(), window })], otherwise: Vec::new(), requires: Vec::new(),
        custody_request_digest: None, request_memory: None,
    }
}

fn refused(state: &TransactState, request: &Transact, at: u64, now: i64) -> String {
    match state.resolve(request, at, Timestamp(now), DEFAULT, &claims()) {
        Err(error) => error.code,
        Ok(_) => panic!("expected a refusal"),
    }
}

#[test]
fn readmission_seed_is_atomic_with_its_marker_and_exact_on_replay() {
    use rtdb_index::branches::store::closure_fence::{EPOCH, EPOCH_SEED};

    let mut state = TransactState::new(INCARNATION);
    let root = ClosureRoute { partition: *b"bijection.public", world: [0; 16], relation: [6; 16] };
    let original = [9; 16];
    let family = [7; 32];
    let source_cut = StoreStamp { micros: -7, version: 42 }.encode();
    let seeds = ReadmissionEpochSeeds {
        incarnation: INCARNATION, request_sha256: [2; 32], archive_manifest_sha256: [3; 32],
        parts: vec![ReadmissionEpochPart {
            partition: root.partition, manifest_sha256: [4; 32], source_cut,
            epochs: vec![ReadmissionEpochSeed { relation: root.relation, family_token: family,
                original_store: original, next_epoch: 2 }],
        }],
    };
    let point = |start: Vec<u8>| KeyRange { end: Some([start.as_slice(), &[0]].concat()), start };
    let prefix = |start: Vec<u8>| KeyRange { end: ::store::order::prefix_successor(&start), start };
    let put = |key: Vec<u8>, value: Vec<u8>| StoreWrite { key, value: Some(value), key_stamp: None, value_stamp: None };
    let attempt = b"\x00\x04hostphysical-restore/attempt".to_vec();
    let mut writer = root.place_prefix(16);
    writer.extend_from_slice(b"\x34\xa7\x66\x59\x98\x5d\x0b\xd7\x31\x1d\xe4\x08\xa9\xa4\x77\x33\0\x01\x01restore\0\x01\x02");
    let masks = root.namespace(b"owned.readmission-epoch-mask");
    let mask = root.address_key(b"owned.readmission-epoch-mask", &family, &[&1u64.to_be_bytes()[..], &original].concat());
    let marker = root.namespace(b"owned.readmission");
    let active = root.address_key(EPOCH, &family, &[]);
    let seed_receipt = root.address_key(EPOCH_SEED, &family, &[]);
    let marker_value = [&[4; 32][..], &root.partition, &source_cut, &[0; 16]].concat();
    let append = StoreAppend {
        writes: vec![StoreWrite { value_stamp: Some(64), ..put(marker.clone(), marker_value.clone()) }],
        bounds: vec![], derives: vec![], window: Window::default(), alternative: None,
    };
    let mut admit = request(3, vec![Op::StoreReadmissionEpochs { append: append.clone(), seeds: seeds.clone() }]);
    admit.guards = [point(attempt.clone()), prefix(writer), point(marker.clone()), prefix(masks)].into_iter()
        .map(|range| Guard::Unwritten { range, since: basis(1) }).collect();
    let reservation = [&INCARNATION[..], &seeds.request_sha256, &seeds.archive_manifest_sha256].concat();
    commit(&mut state, 1, &store_append(1, 0, vec![], vec![put(attempt, reservation)], Window::default()));
    assert_eq!(refused(&state, &admit, 2, 20), "rtdb.store/readmission-epoch-seeds");
    commit(&mut state, 2, &store_append(2, 1, vec![], vec![put(mask, vec![1])], Window::default()));
    let stale = plan(&state, &admit, 3, 30, DEFAULT);
    let TransactionRecord::Tx(stale) = stale.record() else { panic!("expected a Store receipt"); };
    assert_eq!(stale.receipt.outcome, Outcome::Otherwise { failed: vec![3] });
    assert!(stale.effects.is_empty());
    for guard in &mut admit.guards {
        let Guard::Unwritten { since, .. } = guard else { unreachable!() };
        *since = basis(2);
    }
    let prepared = plan(&state, &admit, 3, 30, DEFAULT);
    let TransactionRecord::Tx(record) = prepared.record() else { panic!("expected a Store receipt"); };
    let mut untyped = record.clone();
    untyped.request = None;
    assert!(state.apply(3, TransactionRecord::Tx(untyped)).is_err());
    let mut incomplete = record.clone();
    incomplete.effects.retain(|effect| !address_close::has_owned_effects(std::slice::from_ref(effect)));
    assert!(state.apply(3, TransactionRecord::Tx(incomplete)).is_err());
    let committed = apply(&mut state, 3, prepared.record()).unwrap();
    assert_eq!(committed.outcome, Outcome::Then);
    let view = state.index().view(MAIN_BRANCH, At::Latest, Layer::Merged, Timestamp(30)).unwrap();
    let marker_at_commit = [&marker_value[..64], &StoreStamp { micros: 30, version: 3 }.encode()].concat();
    assert_eq!(view.store_value(&marker).unwrap(), Some(marker_at_commit.as_slice()));
    assert_eq!(view.store_value(&active).unwrap(), Some(&2u64.to_be_bytes()[..]));
    let exact = [&root.relation[..], &2u64.to_be_bytes()].concat();
    assert_eq!(view.store_value(&seed_receipt).unwrap(), Some(exact.as_slice()));
    let Resolution::Answer(retry) = state.resolve(&admit, 4, Timestamp(40), DEFAULT, &claims()).unwrap() else {
        panic!("an exact retry must return the original append");
    };
    assert!(retry.replayed);
    assert_eq!(retry.basis, committed.basis);
    let [Op::StoreReadmissionEpochs { seeds, .. }] = admit.ops.as_mut_slice() else { unreachable!() };
    seeds.parts[0].epochs[0].next_epoch += 1;
    assert_eq!(refused(&state, &admit, 4, 40), conflicting_key().code);
}

#[test]
fn address_close_is_an_exact_replayable_primary_effect() {
    let mut state = TransactState::new(INCARNATION);
    let writer = StoreWriterFence { epoch: 1, writer: Some([3; 16]) };
    let claim = [4; 16];
    let live = commit(&mut state, 1, &Transact::claim_store_writer(INCARNATION, writer, claim));
    let source = ClosureRoute { partition: *b"bijection.public", world: [0; 16], relation: [7; 16] };
    let derived = ClosureRoute { relation: [6; 16], ..source };
    let close = StoreAddressClose { family_token: [8; 32], source, routes: vec![source, derived], excluded_epochs: vec![0], hold_window_micros: 120_000_000 };
    let primary = StoreAppend {
        writes: vec![StoreWrite { key: b"forward".to_vec(), value: Some(vec![1]), key_stamp: None, value_stamp: None }],
        bounds: vec![StoreBound { key: b"cap".to_vec(), delta: 1, min: 0, max: 0 }],
        derives: vec![], window: Window::default(),
        alternative: Some(StoreDenial {
            check: StoreDenialCheck::Bound(0),
            writes: vec![StoreWrite { key: b"denied".to_vec(), value: Some(vec![1]), key_stamp: None, value_stamp: None }],
            derives: vec![],
        }),
    };
    let mut denied = request(9, vec![Op::StoreAddressCloses { append: primary.clone(), closes: vec![close.clone()] }]);
    denied.guards.push(Guard::StoreWriterGeneration { incarnation: INCARNATION, fence: writer, generation: live.basis.position(), claim });
    let mut store_prefix = vec![0, 16];
    store_prefix.extend_from_slice(&source.partition);
    store_prefix.push(32);
    store_prefix.extend([0, 0xff].repeat(16));
    store_prefix.extend_from_slice(b"\0\x01");
    let mut epoch_key = [store_prefix.as_slice(), b"owned.address-epoch.v1\0\x01"].concat();
    epoch_key.extend_from_slice(&close.family_token);
    let window_key = source.address_key(
        rtdb_index::branches::store::closure_fence::EPOCH_CLOSE_WINDOW, &close.family_token, &0u64.to_be_bytes(),
    );
    let routes_key = source.address_key(
        rtdb_index::branches::store::closure_fence::EPOCH_CLOSE_ROUTES, &close.family_token, &0u64.to_be_bytes(),
    );
    let hold_window = close.hold_window_micros;
    assert_eq!(commit(&mut state, 2, &denied).outcome, Outcome::StoreDenied);
    let scanner = TransactPipeline::new(state.clone(), 3, 1).unwrap();
    assert!(scanner.next_closure_scan_route(None).unwrap().is_none());
    let prior = state.index().view(MAIN_BRANCH, At::Latest, Layer::Merged, Timestamp(20)).unwrap();
    assert!(prior.store_value(&epoch_key).unwrap().is_none());
    assert!(prior.store_value(b"forward").unwrap().is_none());
    assert!(prior.store_value(&window_key).unwrap().is_none());
    assert!(prior.store_value(&routes_key).unwrap().is_none());

    let receipt_key = [store_prefix.as_slice(), b"owned.receipt\0\x01call\0\x01"].concat();
    let journal_prefix = [store_prefix.as_slice(), b"owned.journal\0\x01"].concat();
    let journal_key = [journal_prefix.as_slice(), &StoreStamp { micros: 30, version: 3 }.encode()].concat();
    let mut append = StoreAppend { bounds: vec![], alternative: None, ..primary };
    append.writes.extend([receipt_key.clone(), journal_key].into_iter().map(|key| StoreWrite {
        key, value: Some(vec![1]), key_stamp: None, value_stamp: None,
    }));
    let another = StoreAddressClose { family_token: [11; 32], excluded_epochs: vec![], ..close.clone() };
    let mut accepted = request(10, vec![Op::StoreAddressCloses {
        append, closes: vec![StoreAddressClose { excluded_epochs: vec![1], ..close }, another],
    }]);
    accepted.guards = denied.guards;
    let bytes = accepted.canonical_request().unwrap();
    assert!(bytes.as_bytes().starts_with(ADDRESS_CLOSE_CANONICAL));
    assert_eq!(bytes.decode().unwrap().canonical_request().unwrap(), bytes);
    let prepared = plan(&state, &accepted, 3, 30, DEFAULT);
    let TransactionRecord::Tx(original) = prepared.record() else { panic!("expected a resolved append"); };
    let mut missing = original.clone();
    missing.effects.retain(|effect| !address_close::has_owned_effects(std::slice::from_ref(effect)));
    let mut stripped = original.clone();
    stripped.request = None;
    let mut plain = accepted.clone();
    plain.ops = vec![Op::Store(accepted.store_append().unwrap().clone())];
    let mut disguised = missing.clone();
    disguised.request = Some(plain.canonical_request().unwrap());
    let mut missing_routes = original.clone();
    missing_routes.effects.retain(|effect| !matches!(effect, BranchEffect::Write { event, .. }
        if event.id == EntityId::Binary(routes_key.clone())));
    assert_eq!(missing_routes.effects.len() + 1, original.effects.len());
    for changed in [missing, stripped, disguised, missing_routes] {
        assert_eq!(state.apply(3, TransactionRecord::Tx(changed)).unwrap_err().code, invalid_record().code);
        assert_eq!(state.index().head().basis.position(), 2);
    }
    let committed = apply(&mut state, 3, prepared.record()).unwrap();
    let after = state.index().view(MAIN_BRANCH, At::Latest, Layer::Merged, Timestamp(30)).unwrap();
    for ordinal in [(1u64 << 63), (1u64 << 63) + 1] {
        let (key, value) = rtdb_index::branches::store::closure_fence::PendingClosure {
            partition: source.partition, required: committed.basis, stamp: StoreStamp { micros: 30, version: 3 }, ordinal,
        }.bytes();
        assert_eq!(after.store_value(&key).unwrap(), Some(value.as_slice()));
    }
    assert_eq!(after.store_value(&epoch_key).unwrap(), Some(1u64.to_be_bytes().as_slice()));
    assert_eq!(after.store_value(b"forward").unwrap(), Some(&[1][..]));
    let window = [&StoreStamp { micros: 30, version: 3 }.encode()[..], &(1u64 << 63).to_be_bytes(),
        &source.relation, &hold_window.to_be_bytes()].concat();
    assert_eq!(after.store_value(&window_key).unwrap(), Some(window.as_slice()));
    let exact = EpochCloseRetirementRequest {
        original: INCARNATION, source, family_token: [8; 32], epoch: 0,
        close_micros: 30, close_version: 3, close_ordinal: 1 << 63, hold_window_micros: hold_window,
        at: 3, retire_ns: 130_000_000_000,
    };
    let selected = OriginalEpochClose::authenticate(state.index(), exact.clone()).unwrap().unwrap();
    assert!(selected.request() == &exact);
    assert_eq!(selected.routes(), &[derived, source]);
    assert_eq!(selected.hold_cutoff_ns(), 120_000_030_000);
    assert_ne!(selected.policy_sha256(), [0; 32]);
    for changed in [
        EpochCloseRetirementRequest { original: [2; 16], ..exact.clone() },
        EpochCloseRetirementRequest { source: ClosureRoute { relation: [6; 16], ..source }, ..exact.clone() },
        EpochCloseRetirementRequest { family_token: [9; 32], ..exact.clone() },
        EpochCloseRetirementRequest { epoch: 1, ..exact.clone() },
        EpochCloseRetirementRequest { close_ordinal: exact.close_ordinal + 1, ..exact.clone() },
        EpochCloseRetirementRequest { close_micros: 31, ..exact.clone() },
        EpochCloseRetirementRequest { close_version: 2, ..exact.clone() },
        EpochCloseRetirementRequest { hold_window_micros: hold_window + 1, ..exact.clone() },
        EpochCloseRetirementRequest { at: 2, ..exact.clone() },
        EpochCloseRetirementRequest { at: 4, ..exact.clone() },
        EpochCloseRetirementRequest { retire_ns: 120_000_029_999, ..exact.clone() },
    ] {
        assert!(OriginalEpochClose::authenticate(state.index(), changed).unwrap().is_none());
    }
    let mut changed = accepted.clone();
    let [Op::StoreAddressCloses { closes, .. }] = changed.ops.as_mut_slice() else { unreachable!() };
    closes[0].hold_window_micros += 1;
    assert_eq!(refused(&state, &changed, 4, 40), conflicting_key().code);

    let point = |key: Vec<u8>| rtdb_index::branches::store::StoreRead {
        range: KeyRange { start: key.clone(), end: Some([key, vec![0]].concat()) },
        after: None, reverse: false, limit: 1,
        projection: rtdb_index::branches::store::Projection::Values, filter: None,
    };
    let protected = point([&[0, 16][..], &source.partition, &[17]].concat());
    let other = point([&[0, 16][..], &[9; 16], &[17]].concat());
    let old = state.index().view(MAIN_BRANCH, At::Exactly(basis(2)), Layer::Merged, Timestamp(30)).unwrap();
    assert_eq!(old.store_page(&protected).unwrap_err().code, "rtdb.store/derivative-building");
    assert!(old.store_page(&other).unwrap().entries.is_empty());
    assert_eq!(after.store_page(&point(epoch_key)).unwrap().entries[0].written, committed.basis);
    assert_eq!(after.store_page(&point(routes_key)).unwrap().entries[0].written, committed.basis);
    assert_eq!(after.store_page(&point(receipt_key)).unwrap().entries[0].written, committed.basis);
    let mut journal_end = journal_prefix.clone();
    *journal_end.last_mut().unwrap() = 2;
    let journal = rtdb_index::branches::store::StoreRead {
        range: KeyRange { start: journal_prefix, end: Some(journal_end) }, reverse: true, ..other
    };
    assert_eq!(after.store_page(&journal).unwrap().entries[0].written, committed.basis);

    let checkpoint = state.encode_binary_checkpoint().unwrap();
    let restored = TransactState::decode_binary_checkpoint(&checkpoint, state.index().head()).unwrap();
    let restored = restored.index().view(MAIN_BRANCH, At::Latest, Layer::Merged, Timestamp(30)).unwrap();
    assert_eq!(restored.store_page(&protected).unwrap_err().code, "rtdb.store/derivative-building");

    let Resolution::Answer(replayed) = state.resolve(&accepted, 4, Timestamp(40), DEFAULT, &claims()).unwrap() else { panic!("expected replay"); };
    assert_eq!(replayed.basis, committed.basis);

    let [Op::StoreAddressCloses { closes, .. }] = accepted.ops.as_mut_slice() else { panic!("expected address close"); };
    closes[0].family_token = [9; 32];
    assert_eq!(refused(&state, &accepted, 4, 40), "rtdb/idempotency-key");
}

#[test]
fn excluded_predecessor_epoch_retains_an_exact_no_effect_decision() {
    let mut state = TransactState::new(INCARNATION);
    let fence = StoreWriterFence { epoch: 1, writer: Some([3; 16]) };
    let claim = [4; 16];
    let live = commit(&mut state, 1, &Transact::claim_store_writer(INCARNATION, fence, claim));
    let route = ClosureRoute { partition: *b"bijection.public", world: [0; 16], relation: [7; 16] };
    let excluded = StoreAddressClose { family_token: [8; 32], source: route, routes: vec![route], excluded_epochs: vec![0, 7], hold_window_micros: 120_000_000 };
    let other = StoreAddressClose { family_token: [9; 32], excluded_epochs: vec![7], ..excluded.clone() };
    let fact = StoreFactClose {
        logical_fact_id: LogicalFactId::try_from(format!("a1_{}", "A".repeat(64))).unwrap(),
        source: route,
        routes: vec![route],
        policy: FactClosePolicy::decode(br#"{"hold_window_micros":100,"canonical_label":"private","covering_member_tags":[]}"#).unwrap(),
    };
    let append = StoreAppend {
        writes: vec![StoreWrite { key: b"forward".to_vec(), value: Some(vec![1]), key_stamp: None, value_stamp: None }],
        bounds: vec![StoreBound { key: b"cap".to_vec(), delta: 1, min: 0, max: 1 }],
        derives: vec![], window: Window::default(), alternative: None,
    };
    let admit = |mut command: Transact| {
        command.guards.push(Guard::StoreWriterGeneration { incarnation: INCARNATION, fence, generation: live.basis.position(), claim });
        command
    };
    let guarded = admit(request(8, vec![Op::StoreCloses {
        append,
        closes: vec![StoreClose::Fact(fact), StoreClose::Address(other), StoreClose::Address(excluded.clone())],
    }]));
    let prepared = plan(&state, &guarded, 2, 20, DEFAULT);
    let TransactionRecord::Tx(original) = prepared.record() else { panic!("expected resolved append"); };
    assert!(matches!(&original.receipt.outcome, Outcome::Refused { error } if error.code == STORE_CLOSED_BY_OWN_ERASURE));
    assert!(original.effects.is_empty());

    let mut changed_request = guarded.clone();
    let [Op::StoreCloses { closes, .. }] = changed_request.ops.as_mut_slice() else { panic!("expected mixed close"); };
    let StoreClose::Address(last) = &mut closes[2] else { panic!("expected epoch close"); };
    last.excluded_epochs = vec![7];
    let mut changed_exclusions = original.clone();
    changed_exclusions.request = Some(changed_request.canonical_request().unwrap());
    changed_exclusions.fingerprint = changed_request.logical_sha256().unwrap();
    let mut changed_outcome = original.clone();
    changed_outcome.receipt.outcome = Outcome::Then;
    let mut stripped = original.clone();
    stripped.request = None;
    stripped.receipt.store_reading = None;
    for changed in [changed_exclusions, changed_outcome, stripped] {
        assert_eq!(state.apply(2, TransactionRecord::Tx(changed)).unwrap_err().code, invalid_record().code);
        assert_eq!(state.index().head().basis, basis(1));
    }

    let refused_receipt = apply(&mut state, 2, prepared.record()).unwrap();
    let prior = state.index().view(MAIN_BRANCH, At::Latest, Layer::Merged, Timestamp(20)).unwrap();
    assert!(prior.store_value(b"forward").unwrap().is_none());
    assert!(prior.store_value(b"cap").unwrap().is_none());
    assert!(TransactPipeline::new(state.clone(), 3, 1).unwrap().next_closure_scan_route(None).unwrap().is_none());
    assert_eq!(refused(&state, &changed_request, 3, 30), "rtdb/idempotency-key");

    let plain = admit(request(9, vec![Op::StoreAddressCloses {
        append: StoreAppend { writes: vec![], bounds: vec![], derives: vec![], window: Window::default(), alternative: None },
        closes: vec![StoreAddressClose { excluded_epochs: vec![], ..excluded }],
    }]));
    assert_eq!(commit(&mut state, 3, &plain).outcome, Outcome::Then);

    let checkpoint = state.encode_binary_checkpoint().unwrap();
    let restored = TransactState::decode_binary_checkpoint(&checkpoint, state.index().head()).unwrap();
    for at in [&state, &restored] {
        let Resolution::Answer(replayed) = at.resolve(&guarded, 4, Timestamp(40), DEFAULT, &claims()).unwrap() else { panic!("expected replay"); };
        assert_eq!(replayed, Receipt { replayed: true, ..refused_receipt.clone() });
    }
    let mut fresh = guarded;
    fresh.key = vec![10; 16];
    assert_eq!(commit(&mut state, 4, &fresh).outcome, Outcome::Then);
}

#[test]
fn grouped_budget_and_close_share_one_ordered_primary() {
    use rtdb_index::branches::store::closure_fence::{EPOCH, CLOSED};

    let mut state = TransactState::new(INCARNATION);
    let fence = StoreWriterFence { epoch: 1, writer: Some([3; 16]) };
    let claim = [4; 16];
    let generation = commit(&mut state, 1, &Transact::claim_store_writer(INCARNATION, fence, claim)).basis.position();
    let route = ClosureRoute { partition: *b"bijection.public", world: [0; 16], relation: [6; 16] };
    let family_token = [7; 32];
    let write = |key: &[u8]| StoreWrite { key: key.to_vec(), value: Some(vec![1]), key_stamp: None, value_stamp: None };
    let build = |key, max, excluded_epochs| {
        let append = StoreAppend {
            writes: vec![write(b"forward")],
            bounds: [b"receiver".as_slice(), b"table"].into_iter()
                .map(|key| StoreBound { key: key.to_vec(), delta: 1, min: 0, max }).collect(),
            derives: vec![], window: Window::default(),
            alternative: Some(StoreDenial { check: StoreDenialCheck::BoundGroup, writes: vec![write(b"denied")], derives: vec![] }),
        };
        let close = StoreAddressClose { family_token, source: route, routes: vec![route], excluded_epochs, hold_window_micros: 120_000_000 };
        let mut txn = request(key, vec![Op::StoreAddressCloses { append, closes: vec![close] }]);
        txn.guards.push(Guard::StoreWriterGeneration { incarnation: INCARNATION, fence, generation, claim });
        txn
    };
    let epoch = route.address_key(EPOCH, &family_token, &[]);
    let mask = route.address_key(CLOSED, &family_token, &0u64.to_be_bytes());
    let read = |state: &TransactState, key: &[u8]| {
        state.index().view(MAIN_BRANCH, At::Latest, Layer::Merged, state.index().head().system_time)
            .unwrap().store_value(key).unwrap().map(<[u8]>::to_vec)
    };

    for primary_overlap in [false, true] {
        let mut malformed = build(2, 0, vec![0]);
        let [Op::StoreAddressCloses { append, .. }] = malformed.ops.as_mut_slice() else { unreachable!() };
        // Stamp the collision onto the second counter. Raw key comparison would miss it.
        let counter_prefix = b"\x00\x01pcounter:";
        let key = [counter_prefix.as_slice(), &[0; 16]].concat();
        let stamp = StoreStamp {
            micros: 20,
            version: 2,
        };
        append.bounds[1].key = [counter_prefix.as_slice(), &stamp.encode()].concat();
        let overlapping = StoreWrite {
            key_stamp: Some(u32::try_from(counter_prefix.len()).unwrap()),
            ..write(&key)
        };
        if primary_overlap {
            append.writes.push(overlapping);
        } else {
            append.alternative.as_mut().unwrap().writes.push(overlapping);
        }
        assert_eq!(refused(&state, &malformed, 2, 20), "rtdb.store/grouped-close-counter");
        assert!(state.tx_status(&malformed.key).is_err());
    }
    let denied = build(3, 0, vec![0]);
    assert_eq!(commit(&mut state, 2, &denied).outcome, Outcome::StoreDenied);
    let excluded = build(4, 1, vec![0]);
    let refusal = commit(&mut state, 3, &excluded);
    assert!(matches!(refusal.outcome, Outcome::Refused { error } if error.code == STORE_CLOSED_BY_OWN_ERASURE));
    for untouched in [b"receiver".as_slice(), b"table", b"forward", &epoch, &mask] {
        assert!(read(&state, untouched).is_none());
    }
    assert!(read(&state, b"denied").is_some());
    let accepted = build(5, 1, vec![]);
    let prepared = plan(&state, &accepted, 4, 40, DEFAULT);
    let TransactionRecord::Tx(ordered) = prepared.record() else { panic!("expected an ordered Store decision"); };
    let mut missing_debit = ordered.clone();
    missing_debit.effects.retain(|effect| !matches!(effect, BranchEffect::Write { event, .. }
        if matches!(&event.id, EntityId::Binary(key) if key.as_slice() == b"receiver")));
    assert!(state.apply(4, TransactionRecord::Tx(missing_debit)).is_err());
    assert_eq!(apply(&mut state, 4, prepared.record()).unwrap().outcome, Outcome::Then);
    for counter in [b"receiver".as_slice(), b"table"] {
        assert_eq!(read(&state, counter).as_deref(), Some(1i64.to_be_bytes().as_slice()));
    }
    for primary in [b"forward".as_slice(), &epoch, &mask] {
        assert!(read(&state, primary).is_some());
    }
    let Resolution::Answer(replayed) = state.resolve(&denied, 5, Timestamp(50), DEFAULT, &claims()).unwrap()
        else { panic!("expected the original denial"); };
    assert!(replayed.replayed);
    assert_eq!(replayed.outcome, Outcome::StoreDenied);
}

#[test]
fn logical_fact_close_keeps_its_first_position_and_cannot_be_substituted() {
    use ::store::derive::{Derive, DeriveMode};
    use rtdb_index::branches::store::{Projection, StoreRead, closure_fence::{EPOCH_SEED, FACT_CLOSED, FACT_CLOSE_JOURNAL, FACT_CLOSE_POLICY, FACT_CLOSE_ROUTES, QUEUE}};

    let mut state = TransactState::new(INCARNATION);
    let fence = StoreWriterFence { epoch: 1, writer: Some([3; 16]) };
    let claim = [4; 16];
    let generation = commit(&mut state, 1, &Transact::claim_store_writer(INCARNATION, fence, claim)).basis.position();
    let admit = |mut command: Transact| {
        command.guards.push(Guard::StoreWriterGeneration { incarnation: INCARNATION, fence, generation, claim });
        command
    };
    let route = ClosureRoute { partition: *b"bijection.public", world: [0; 16], relation: [7; 16] };
    let text = format!("a1_{}", "A".repeat(64));
    let first_policy = br#"{"hold_window_micros":100,"canonical_label":"private","covering_member_tags":["a","b"],"audit":{"id":"first","destruction_label":"private"},"journal_erasure":true}"#;
    let second_policy = br#"{"hold_window_micros":200,"canonical_label":"private","covering_member_tags":["a","b"],"audit":{"id":"repeat","destruction_label":null}}"#;
    let derivative = ClosureRoute { relation: [8; 16], ..route };
    let row = StoreFactClose { logical_fact_id: LogicalFactId::try_from(text.clone()).unwrap(), source: route,
        routes: vec![derivative, route], policy: FactClosePolicy::decode(first_policy).unwrap() };
    let epoch = StoreAddressClose { family_token: [8; 32], source: route, routes: vec![route], excluded_epochs: vec![], hold_window_micros: 120_000_000 };
    let empty = StoreAppend { writes: vec![], bounds: vec![], derives: vec![], window: Window::default(), alternative: None };
    let close = |key, append, closes| admit(request(key, vec![Op::StoreCloses { append, closes }]));
    let other_source = ClosureRoute { partition: [9; 16], ..route };
    let duplicate = StoreFactClose { source: other_source, routes: vec![other_source], ..row.clone() };
    let duplicate = close(4, empty.clone(), vec![StoreClose::Fact(row.clone()), StoreClose::Fact(duplicate)]);
    assert_eq!(refused(&state, &duplicate, 2, 20), "rtdb.store/address-close-shape");
    let denied = StoreAppend {
        bounds: vec![StoreBound { key: b"cap".to_vec(), delta: 1, min: 0, max: 0 }],
        alternative: Some(StoreDenial { check: StoreDenialCheck::Bound(0),
            writes: vec![StoreWrite { key: b"denied".to_vec(), value: Some(vec![1]), key_stamp: None, value_stamp: None }],
            derives: vec![] }), ..empty.clone()
    };
    assert_eq!(commit(&mut state, 2, &close(5, denied, vec![StoreClose::Fact(row.clone())])).outcome, Outcome::StoreDenied);

    let mut marker_prefix = route.place_prefix(32);
    marker_prefix.extend_from_slice(FACT_CLOSED);
    marker_prefix.extend_from_slice(&[0, 1]);
    marker_prefix.extend_from_slice(text.as_bytes());
    marker_prefix.extend_from_slice(&[0, 1]);
    let marker_read = StoreRead { range: KeyRange { start: marker_prefix.clone(), end: ::store::order::prefix_successor(&marker_prefix) },
        after: None, limit: 3, projection: Projection::Values, filter: None, reverse: false };
    let policy_prefix = [route.namespace_at_relation(FACT_CLOSE_POLICY).as_slice(), text.as_bytes(), &[0, 1]].concat();
    let roster_prefix = [route.namespace_at_relation(FACT_CLOSE_ROUTES).as_slice(), text.as_bytes(), &[0, 1]].concat();
    let journal_prefix = route.namespace_at_relation(FACT_CLOSE_JOURNAL);
    let policy_read = StoreRead { range: KeyRange { start: policy_prefix.clone(), end: ::store::order::prefix_successor(&policy_prefix) },
        ..marker_read.clone() };
    let head = |state: &TransactState| state.index().head().system_time;
    let prior = state.index().view(MAIN_BRANCH, At::Latest, Layer::Merged, head(&state)).unwrap();
    assert!(prior.store_page(&marker_read).unwrap().entries.is_empty());
    assert!(prior.store_page(&policy_read).unwrap().entries.is_empty());
    let journal_read = StoreRead { range: KeyRange { start: journal_prefix.clone(), end: ::store::order::prefix_successor(&journal_prefix) },
        ..marker_read.clone() };
    assert!(prior.store_page(&journal_read).unwrap().entries.is_empty());

    let first = close(6, empty.clone(), vec![StoreClose::Address(epoch), StoreClose::Fact(row.clone())]);
    let canonical = first.canonical_request().unwrap();
    assert!(canonical.as_bytes().starts_with(FACT_CLOSE_CANONICAL));
    assert_eq!(canonical.decode().unwrap().canonical_request().unwrap(), canonical);
    let prepared = plan(&state, &first, 3, 30, DEFAULT);
    let TransactionRecord::Tx(original) = prepared.record() else { panic!("expected a resolved close"); };
    let mut missing = original.clone();
    missing.effects.retain(|effect| !matches!(effect, BranchEffect::Write { event, .. }
        if matches!(&event.id, EntityId::Binary(key) if key.starts_with(&marker_prefix))));
    assert!(state.apply(3, TransactionRecord::Tx(missing)).is_err());
    let mut missing_policy = original.clone();
    missing_policy.effects.retain(|effect| !matches!(effect, BranchEffect::Write { event, .. }
        if matches!(&event.id, EntityId::Binary(key) if key.starts_with(&policy_prefix))));
    assert!(state.apply(3, TransactionRecord::Tx(missing_policy)).is_err());
    for missing_prefix in [roster_prefix.clone(), journal_prefix.clone(), derivative.namespace_at_relation(QUEUE)] {
        let mut incomplete = original.clone();
        let count = incomplete.effects.len();
        incomplete.effects.retain(|effect| !matches!(effect, BranchEffect::Write { event, .. }
            if matches!(&event.id, EntityId::Binary(key) if key.starts_with(&missing_prefix))));
        assert!(incomplete.effects.len() < count);
        assert!(state.apply(3, TransactionRecord::Tx(incomplete)).is_err());
    }
    apply(&mut state, 3, prepared.record()).unwrap();

    let second = close(7, empty.clone(), vec![StoreClose::Fact(StoreFactClose {
        policy: FactClosePolicy::decode(second_policy).unwrap(), routes: vec![route], ..row
    })]);
    let prepared = plan(&state, &second, 4, 30, DEFAULT);
    apply(&mut state, 4, prepared.record()).unwrap();
    let view = state.index().view(MAIN_BRANCH, At::Latest, Layer::Merged, head(&state)).unwrap();
    let markers = view.store_page(&marker_read).unwrap().entries;
    let base = 1u64 << 63;
    let first_stamp = StoreStamp { micros: 30, version: 3 }.encode();
    let second_stamp = StoreStamp { micros: 30, version: 4 }.encode();
    assert_eq!(markers.iter().map(|entry| (entry.key.clone(), entry.written, entry.value.as_deref())).collect::<Vec<_>>(), vec![
        ([marker_prefix.as_slice(), &first_stamp, &(base + 1).to_be_bytes()].concat(), basis(3), Some(&[][..])),
        ([marker_prefix.as_slice(), &second_stamp, &base.to_be_bytes()].concat(), basis(4), Some(&[][..])),
    ]);
    let policies = view.store_page(&policy_read).unwrap().entries;
    assert_eq!(policies.iter().map(|entry| (entry.key.clone(), entry.written, entry.value.as_deref())).collect::<Vec<_>>(), vec![
        ([policy_prefix.as_slice(), &first_stamp, &(base + 1).to_be_bytes()].concat(), basis(3), Some(first_policy.as_slice())),
        ([policy_prefix.as_slice(), &second_stamp, &base.to_be_bytes()].concat(), basis(4), Some(second_policy.as_slice())),
    ]);
    let journal = view.store_page(&journal_read).unwrap().entries;
    assert_eq!(journal.iter().map(|entry| (entry.key.clone(), entry.written, entry.value.as_deref())).collect::<Vec<_>>(), vec![
        ([journal_prefix.as_slice(), &first_stamp, &(base + 1).to_be_bytes()].concat(), basis(3), Some(text.as_bytes())),
    ]);
    let queue = route.namespace_at_relation(QUEUE);
    let input = |stamp: [u8; 16], ordinal: u64| view.store_value(&[queue.as_slice(), &stamp, &ordinal.to_be_bytes()].concat()).unwrap().unwrap().to_vec();
    assert_eq!(input(first_stamp, base).len(), 88);
    let expected = [route.partition.as_slice(), &route.world, &route.relation, text.as_bytes()].concat();
    assert_eq!(expected.len(), 115);
    assert_eq!(input(first_stamp, base + 1), expected);
    assert_eq!(input(second_stamp, base), expected);

    let exact = FactCloseRetirementRequest {
        original: INCARNATION, source: route, id: LogicalFactId::try_from(text).unwrap(),
        first_micros: 30, first_version: 3, first_ordinal: base + 1, at: 4, retire_ns: 130_000,
    };
    let original = OriginalFactClose::authenticate(state.index(), exact.clone()).unwrap().unwrap();
    assert!(original.request() == &exact);
    let expected_policy: [u8; 32] = Sha256::digest(
        [b"bijection.owned.fact-close-policy.v1\0".as_slice(), first_policy].concat(),
    ).into();
    assert_eq!(original.policy_sha256(), expected_policy);
    assert_eq!(original.routes(), &[route, derivative]);
    let roster = [roster_prefix.as_slice(), &first_stamp, &(base + 1).to_be_bytes()].concat();
    let expected_routes: [u8; 32] = Sha256::digest(
        [b"bijection.owned.fact-close-routes.v1\0".as_slice(), view.store_value(&roster).unwrap().unwrap()].concat(),
    ).into();
    assert_eq!(original.routes_sha256(), expected_routes);
    for foreign in [
        FactCloseRetirementRequest { original: [2; 16], ..exact.clone() },
        FactCloseRetirementRequest { source: ClosureRoute { relation: [6; 16], ..route }, ..exact.clone() },
        FactCloseRetirementRequest { first_version: 4, first_ordinal: base, ..exact.clone() },
        FactCloseRetirementRequest { first_micros: 31, ..exact.clone() },
        FactCloseRetirementRequest { at: 2, ..exact.clone() },
        FactCloseRetirementRequest { at: 5, ..exact.clone() },
        FactCloseRetirementRequest { retire_ns: 129_999, ..exact.clone() },
    ] {
        assert!(OriginalFactClose::authenticate(state.index(), foreign).unwrap().is_none());
    }

    let seed = [route.place_prefix(32).as_slice(), EPOCH_SEED, &[0, 1], &[8; 32]].concat();
    for key in [markers[0].key.clone(), seed] {
        let overwrite = admit(store_append(8, 4, vec![], vec![StoreWrite { key: key.clone(), value: None, key_stamp: None, value_stamp: None }], Window::default()));
        assert_eq!(refused(&state, &overwrite, 5, 50), "rtdb.store/address-close-overlap");
        let counter = admit(store_append_with_bounds(8, 4, vec![], vec![], vec![StoreBound { key: key.clone(), delta: 1, min: 0, max: 10 }], Window::default()));
        assert_eq!(refused(&state, &counter, 5, 50), "rtdb.store/address-close-overlap");
        let disguised = Derive { manifest_prefix: route.place_prefix(16), levels: vec![],
            mode: DeriveMode::Backfill { writes: vec![(key, vec![1])] } };
        let derive = admit(request(8, vec![Op::Store(StoreAppend { derives: vec![disguised.encode()], ..empty.clone() })]));
        assert_eq!(refused(&state, &derive, 5, 50), "rtdb.store/invalid-derive");
    }
    assert!(state.index().require_classic_write(&store_table()).is_err());

    let mut scanner = TransactPipeline::new(state, 5, 1).unwrap();
    let writer = StoreWriterClaim { fence, generation, claim };
    let Some(Decision::Append { position: 5, .. }) = scanner.decide_closure_scan(route, writer, Timestamp(50)).unwrap()
        else { panic!("expected the preceding epoch work"); };
    scanner.acknowledge(5).unwrap();
    assert!(scanner.decide_closure_scan(route, writer, Timestamp(60)).unwrap().is_none());
}

#[test]
fn closure_scan_recovers_exact_pages_and_releases_only_the_finished_route() {
    use ::store::derive::{Derive, DeriveInterval, DeriveLevel, DeriveMode};
    use rtdb_index::branches::store::{Projection, StoreRead, closure_fence::CONTRIBUTION};

    let mut state = TransactState::new(INCARNATION);
    let fence = StoreWriterFence { epoch: 1, writer: Some([3; 16]) };
    let claim = [4; 16];
    let generation = commit(&mut state, 1, &Transact::claim_store_writer(INCARNATION, fence, claim)).basis.position();
    let writer = StoreWriterClaim { fence, generation, claim };
    let admit = |mut command: Transact| {
        command.guards.push(Guard::StoreWriterGeneration { incarnation: INCARNATION, fence, generation, claim });
        command
    };
    let route = ClosureRoute { partition: *b"bijection.public", world: [0; 16], relation: [7; 16] };
    let close = StoreAddressClose { family_token: [8; 32], source: route, routes: vec![route], excluded_epochs: vec![], hold_window_micros: 120_000_000 };
    let contribution = |ordinal: u64| {
        let mut key = route.namespace_at_relation(CONTRIBUTION);
        key.extend_from_slice(&[route.partition.as_slice(), &route.world, &route.relation, &close.family_token, &0u64.to_be_bytes()].concat());
        let key_stamp = Some(u32::try_from(key.len()).unwrap());
        key.extend_from_slice(&[0; 16]);
        key.extend_from_slice(&ordinal.to_be_bytes());
        let carrier = [2, ordinal as u8];
        let value = if ordinal == 0 { [&[3][..], &[9; 32], &carrier].concat() } else { carrier.to_vec() };
        StoreWrite { key, key_stamp, value_stamp: None, value: Some(value) }
    };
    let close_request = |key| admit(request(key, vec![Op::StoreAddressCloses {
        append: StoreAppend { writes: vec![], bounds: vec![], derives: vec![], window: Window::default(), alternative: None },
        closes: vec![close.clone()],
    }]));
    let mut original = admit(store_append(5, 1, vec![], (0..33).map(contribution).collect(), Window::default()));
    let [Op::Store(append)] = original.ops.as_mut_slice() else { panic!("expected Store contributors"); };
    // The last contributor has a complete native certificate, so the
    // terminal page alone cannot establish coverage of the earlier prefix.
    let row = [route.place_prefix(16).as_slice(), &route.relation, &[0, 1], &[2, 32, 0, 1]].concat();
    let mut event = [row.as_slice(), &[2]].concat();
    let key_stamp = Some(u32::try_from(event.len()).unwrap());
    event.extend_from_slice(&[0; 16]);
    event.extend_from_slice(&32u64.to_be_bytes());
    append.writes.push(StoreWrite { key: event, key_stamp, value_stamp: None, value: Some(vec![91]) });
    let manifest = [row.as_slice(), &[4]].concat();
    append.derives.push(Derive {
        manifest_prefix: manifest.clone(), levels: vec![DeriveLevel { prefix: manifest, through: None }],
        mode: DeriveMode::Replace { interval: DeriveInterval::fixed(20, i64::MAX), entries: Vec::new() },
    }.encode());
    let mut invalid_capsule = original.clone();
    let [Op::Store(append)] = invalid_capsule.ops.as_mut_slice() else { panic!("expected Store contributors"); };
    append.writes[0].value.as_mut().unwrap()[1..33].fill(0);
    assert_eq!(refused(&state, &invalid_capsule, 2, 20), "rtdb.store/closure-contribution");
    let prepared = plan(&state, &original, 2, 20, DEFAULT);
    let TransactionRecord::Tx(original_tx) = prepared.record() else { panic!("expected a Store write"); };
    let certificate_prefix = route.namespace_at_relation(rtdb_index::branches::store::closure_fence::MARKER_PUBLICATION);
    assert!(original_tx.effects.iter().any(|effect| matches!(effect, BranchEffect::Write { event, .. }
        if matches!(&event.id, EntityId::Binary(key) if key.starts_with(&certificate_prefix)))));
    let mut missing_contributor = original_tx.clone();
    missing_contributor.effects.pop();
    assert!(state.apply(2, TransactionRecord::Tx(missing_contributor)).is_err());
    commit(&mut state, 2, &original);
    commit(&mut state, 3, &close_request(6));
    let later = admit(store_append(7, 3, vec![], vec![contribution(33)], Window::default()));
    commit(&mut state, 4, &later);
    commit(&mut state, 5, &close_request(8));

    let mut pipeline = TransactPipeline::new(state.clone(), 6, 1).unwrap();
    for (position, scanned_count, native) in [(6, 32, None), (7, 1, None), (8, 0, Some(0))] {
        assert!(pipeline.next_closure_scan_route(None).unwrap() == Some(route));
        let Some(Decision::Append { position: ordered, record }) = pipeline.decide_closure_scan(route, writer, Timestamp(60)).unwrap()
            else { panic!("expected a private closure scan page"); };
        assert_eq!(ordered, position);
        assert!(pipeline.decide_closure_scan(route, writer, Timestamp(60)).unwrap().is_none());
        let TransactionRecord::Tx(tx) = TransactionRecord::decode(&record).unwrap() else { panic!("expected closure scan record"); };
        assert_eq!(address_close::scan::scanned_count(&tx), scanned_count);
        assert_eq!(address_close::scan::native_completed_count(&tx), native);
        let mut missing = tx.clone();
        missing.effects.pop();
        let mut stripped = tx.clone();
        stripped.request = None;
        assert!(state.apply(position, TransactionRecord::Tx(missing)).is_err());
        assert!(state.apply(position, TransactionRecord::Tx(stripped)).is_err());
        assert_eq!(state.index().head().basis, basis(position - 1));
        assert_eq!(state.apply(position, TransactionRecord::Tx(tx)).unwrap().unwrap().basis, basis(position));
        assert_eq!(pipeline.acknowledge(position).unwrap()[0].basis, basis(position));

        let checkpoint = state.encode_binary_checkpoint().unwrap();
        assert_eq!(checkpoint, pipeline.durable().encode_binary_checkpoint().unwrap());
        state = TransactState::decode_binary_checkpoint(&checkpoint, state.index().head()).unwrap();
        pipeline = TransactPipeline::new(state.clone(), position + 1, 1).unwrap();
    }
    assert!(pipeline.decide_closure_scan(route, writer, Timestamp(60)).unwrap().is_none());
    assert!(pipeline.next_closure_scan_route(None).unwrap().is_none());
    let view = state.index().view(MAIN_BRANCH, At::Latest, Layer::Merged, state.index().head().system_time).unwrap();
    for (micros, version) in [(30, 3), (50, 5)] {
        let (key, value) = rtdb_index::branches::store::closure_fence::PendingClosure {
            partition: route.partition, required: basis(version), stamp: StoreStamp { micros, version }, ordinal: 1 << 63,
        }.bytes();
        assert_eq!(view.store_value(&key).unwrap(), Some(value.as_slice()));
    }
    let start = [&[0, 16][..], &route.partition, &[17]].concat();
    let end = Some([start.as_slice(), &[0]].concat());
    let read = StoreRead { range: KeyRange { start, end }, after: None, reverse: false, limit: 1,
        projection: Projection::Values, filter: None };
    assert_eq!(view.store_page(&read).unwrap_err().code, "rtdb.store/derivative-building");

    commit(&mut state, 9, &close_request(9));
    let mut pipeline = TransactPipeline::new(state, 10, 1).unwrap();
    assert!(pipeline.next_closure_scan_route(Some(route)).unwrap() == Some(route));
    assert!(matches!(pipeline.decide_closure_scan(route, writer, Timestamp(100)).unwrap(),
        Some(Decision::Append { position: 10, .. })));
    pipeline.acknowledge(10).unwrap();
    assert!(pipeline.next_closure_scan_route(None).unwrap().is_none());
}

#[test]
fn closure_scan_retires_only_certified_original_markers_at_the_current_cut() {
    use ::store::derive::{self, Derive, DeriveEntry, DeriveInterval, DeriveLevel, DeriveMode, EntryKind};
    use rtdb_index::branches::store::{Projection, StoreRead, closure_fence::{CONTRIBUTION, MARKER_PUBLICATION}};

    let mut state = TransactState::new(INCARNATION);
    let fence = StoreWriterFence { epoch: 1, writer: Some([3; 16]) };
    let claim = [4; 16];
    let generation = commit(&mut state, 1, &Transact::claim_store_writer(INCARNATION, fence, claim)).basis.position();
    let writer = StoreWriterClaim { fence, generation, claim };
    let admit = |mut command: Transact| {
        command.guards.push(Guard::StoreWriterGeneration { incarnation: INCARNATION, fence, generation, claim });
        command
    };
    let route = ClosureRoute { partition: *b"bijection.public", world: [0; 16], relation: [7; 16] };
    let close = StoreAddressClose { family_token: [8; 32], source: route, routes: vec![route], excluded_epochs: vec![], hold_window_micros: 120_000_000 };
    let mut put = StoreAppend { writes: vec![], bounds: vec![], derives: vec![], window: Window::default(), alternative: None };
    let write = |mut prefix: Vec<u8>, ordinal: u64, value| {
        let key_stamp = Some(u32::try_from(prefix.len()).unwrap());
        prefix.extend_from_slice(&[0; 16]);
        prefix.extend_from_slice(&ordinal.to_be_bytes());
        StoreWrite { key: prefix, key_stamp, value_stamp: None, value: Some(value) }
    };
    let mut actual_keys = Vec::new();
    for (ordinal, kind) in [EntryKind::Marker, EntryKind::Single { stamped: false }].into_iter().enumerate() {
        let carrier = [2, ordinal as u8 + 1];
        let row = [route.place_prefix(16).as_slice(), &route.relation, &[0, 1], &carrier, &[0, 1]].concat();
        let event = [row.as_slice(), &[2]].concat();
        let manifest = [row.as_slice(), &[4]].concat();
        let path = [route.place_prefix(17).as_slice(), &[9; 16], &[0, 1], &[3, 0, 1], &carrier, &[0, 1]].concat();
        let input = [route.partition.as_slice(), &route.world, &route.relation, &close.family_token, &0u64.to_be_bytes()].concat();
        let pointer = [route.namespace_at_relation(CONTRIBUTION).as_slice(), &input].concat();
        put.writes.push(write(event, ordinal as u64, vec![91]));
        put.writes.push(write(pointer, ordinal as u64, carrier.to_vec()));
        put.derives.push(Derive {
            manifest_prefix: manifest.clone(), levels: vec![DeriveLevel { prefix: manifest, through: None }],
            mode: DeriveMode::Replace { interval: DeriveInterval::fixed(20, i64::MAX), entries: vec![
                DeriveEntry { kind, identity: path.clone(), key_stamp: None, key_instants: vec![], value_instants: vec![],
                    enter_value: vec![1], leave_value: vec![] },
            ] },
        }.encode());
        actual_keys.push(if kind == EntryKind::Marker {
            derive::stamped_key(&path, &StoreStamp { micros: 20, version: 2 }.encode(), derive::DERIVE_ORDINAL_BASE)
        } else { path });
    }

    let publish = admit(request(7, vec![Op::Store(put)]));
    let prepared = plan(&state, &publish, 2, 20, DEFAULT);
    let TransactionRecord::Tx(tx) = prepared.record() else { panic!("expected publication"); };
    let certificate_prefix = route.namespace_at_relation(MARKER_PUBLICATION);
    let is_certificate = |effect: &BranchEffect| matches!(effect, BranchEffect::Write { event, .. }
        if matches!(&event.id, EntityId::Binary(key) if key.starts_with(&certificate_prefix)));
    assert_eq!(tx.effects.iter().filter(|effect| is_certificate(effect)).count(), 1);
    let mut missing = tx.clone();
    missing.effects.retain(|effect| !is_certificate(effect));
    assert!(state.apply(2, TransactionRecord::Tx(missing)).is_err());
    apply(&mut state, 2, prepared.record()).unwrap();

    let close = admit(request(8, vec![Op::StoreAddressCloses {
        append: StoreAppend { writes: vec![], bounds: vec![], derives: vec![], window: Window::default(), alternative: None },
        closes: vec![close],
    }]));
    commit(&mut state, 3, &close);
    let mut rewritten = state.clone();
    let replacement = admit(store_append(9, 3, vec![], vec![StoreWrite {
        key: actual_keys[0].clone(), value: Some(vec![1]), key_stamp: None, value_stamp: None,
    }], Window::default()));
    commit(&mut rewritten, 4, &replacement);
    let mut replacement_pipeline = TransactPipeline::new(rewritten, 5, 1).unwrap();
    let Some(Decision::Append { record, .. }) = replacement_pipeline.decide_closure_scan(route, writer, Timestamp(50)).unwrap()
        else { panic!("expected scan after replacement"); };
    let TransactionRecord::Tx(replaced) = TransactionRecord::decode(&record).unwrap() else { panic!("expected scan transaction"); };
    let dispatch = rtdb_index::branches::store::closure_fence::SCAN_ROUTES;
    assert!(replaced.effects.iter().all(|effect| !matches!(effect, BranchEffect::Write { event, .. }
        if event.image.is_none() && !matches!(&event.id, EntityId::Binary(key) if key.starts_with(dispatch)))));

    let mut pipeline = TransactPipeline::new(state.clone(), 4, 1).unwrap();
    let Some(Decision::Append { position: 4, record }) = pipeline.decide_closure_scan(route, writer, Timestamp(40)).unwrap()
        else { panic!("expected one closure scan"); };
    let TransactionRecord::Tx(scanned) = TransactionRecord::decode(&record).unwrap() else { panic!("expected scan transaction"); };
    let deleted: Vec<_> = scanned.effects.iter().filter_map(|effect| match effect {
        BranchEffect::Write { event, .. } if event.image.is_none()
            && !matches!(&event.id, EntityId::Binary(key) if key.starts_with(dispatch)) => Some(event.id.clone()),
        _ => None,
    }).collect();
    assert_eq!(deleted, vec![EntityId::Binary(actual_keys[0].clone())]);
    let mut skipped_retirement = scanned.clone();
    skipped_retirement.effects.retain(|effect| !matches!(effect, BranchEffect::Write { event, .. } if event.image.is_none()));
    assert!(state.apply(4, TransactionRecord::Tx(skipped_retirement)).is_err());
    state.apply(4, TransactionRecord::Tx(scanned)).unwrap();
    pipeline.acknowledge(4).unwrap();
    assert_eq!(state.encode_binary_checkpoint().unwrap(), pipeline.durable().encode_binary_checkpoint().unwrap());
    let at = state.index().head().system_time;
    let view = state.index().view(MAIN_BRANCH, At::Latest, Layer::Merged, at).unwrap();
    assert!(view.store_value(&actual_keys[0]).unwrap().is_none());
    assert_eq!(view.store_value(&actual_keys[1]).unwrap(), Some(&[1][..]));
    let read = StoreRead { range: KeyRange { start: actual_keys[0].clone(), end: Some([actual_keys[0].as_slice(), &[0]].concat()) },
        after: None, reverse: false, limit: 1, projection: Projection::Values, filter: None };
    assert_eq!(view.store_page(&read).unwrap_err().code, "rtdb.store/derivative-building");
    let retained = state.index().view(MAIN_BRANCH, At::Exactly(basis(2)), Layer::Merged, at).unwrap();
    assert_eq!(retained.store_value(&actual_keys[0]).unwrap(), Some(&[1][..]));
    assert_eq!(retained.store_page(&read).unwrap_err().code, "rtdb.store/derivative-building");
}

#[test]
fn closure_scan_retires_unique_lease_edges_and_the_exact_expiry_key() {
    use ::store::{derive::{Derive, DeriveEntry, DeriveInterval, DeriveLevel, DeriveMode, EntryKind, KeyStamp}, keys};
    use rtdb_index::branches::store::closure_fence::{CONTRIBUTION, MARKER_PUBLICATION};

    let mut state = TransactState::new(INCARNATION);
    let fence = StoreWriterFence { epoch: 1, writer: Some([3; 16]) };
    let claim = [4; 16];
    let generation = commit(&mut state, 1, &Transact::claim_store_writer(INCARNATION, fence, claim)).basis.position();
    let writer = StoreWriterClaim { fence, generation, claim };
    let admit = |mut command: Transact| {
        command.guards.push(Guard::StoreWriterGeneration { incarnation: INCARNATION, fence, generation, claim });
        command
    };
    let relation = "lease";
    let route = ClosureRoute { partition: *b"bijection.public", world: [0; 16], relation: keys::relation_id(relation) };
    let place = ::store::layout::Place { partition: route.partition, world: route.world };
    let family_token = [8; 32];
    let claim_group = keys::claim_group(place, relation, "by_slot", b"lease-token");
    let certificate_prefix = route.namespace_at_relation(MARKER_PUBLICATION);
    let first = keys::FactId::Binary(vec![1]);
    let next = keys::FactId::Binary(vec![2]);
    let event_write = |mut prefix: Vec<u8>, value: Vec<u8>| {
        let key_stamp = Some(u32::try_from(prefix.len()).unwrap());
        prefix.extend_from_slice(&[0; 16]);
        prefix.extend_from_slice(&0u64.to_be_bytes());
        StoreWrite { key: prefix, key_stamp, value_stamp: None, value: Some(value) }
    };
    let change = |key, id: &keys::FactId, from, to, put: bool| {
        let carrier = id.encode();
        let row = keys::fact(place, relation, id);
        let manifest = [row.as_slice(), &[4]].concat();
        let source = [route.partition.as_slice(), &route.world, &route.relation, &family_token, &0u64.to_be_bytes()].concat();
        let pointer = [route.namespace_at_relation(CONTRIBUTION).as_slice(), &source].concat();
        let entries = if put {
            let (expiry, stamp) = keys::pending_expiry_entry(place, relation, id);
            vec![
                DeriveEntry { kind: EntryKind::Claim, identity: claim_group.clone(), key_stamp: None,
                    key_instants: vec![], value_instants: vec![], enter_value: 1i64.to_be_bytes().to_vec(),
                    leave_value: (-1i64).to_be_bytes().to_vec() },
                DeriveEntry { kind: EntryKind::Single { stamped: false }, identity: expiry, key_stamp: Some(KeyStamp::Micros(stamp)),
                    key_instants: vec![], value_instants: vec![], enter_value: carrier.clone(), leave_value: vec![] },
            ]
        } else { Vec::new() };
        admit(request(key, vec![Op::Store(StoreAppend {
            writes: vec![event_write([row.as_slice(), &[2]].concat(), vec![91]), event_write(pointer, carrier)],
            derives: vec![Derive { manifest_prefix: manifest.clone(), levels: vec![DeriveLevel { prefix: manifest, through: None }],
                mode: DeriveMode::Replace { interval: DeriveInterval::fixed(from, to), entries } }.encode()],
            bounds: vec![], window: Window::default(), alternative: None,
        })]))
    };

    let mut edges = BTreeSet::new();
    for (position, command) in [change(7, &first, 20, 50, true), change(8, &first, 30, i64::MAX, false),
        change(9, &next, 40, 70, true)].into_iter().enumerate()
    {
        let position = position as u64 + 2;
        let prepared = plan(&state, &command, position, position as i64 * 10, DEFAULT);
        let TransactionRecord::Tx(tx) = prepared.record() else { panic!("expected publication"); };
        assert_eq!(tx.receipt.outcome, Outcome::Then);
        let stored_keys = tx.effects.iter().filter_map(|effect| match effect {
            BranchEffect::Write { event, .. } if event.image.is_some() => match &event.id {
                EntityId::Binary(key) => Some(key), _ => None,
            },
            _ => None,
        }).collect::<Vec<_>>();
        assert_eq!(stored_keys.iter().filter(|key| key.starts_with(&certificate_prefix)).count(), 1);
        edges.extend(stored_keys.into_iter().filter(|key| key.starts_with(&claim_group)).cloned());
        apply(&mut state, position, prepared.record()).unwrap();
    }
    assert_eq!(edges.len(), 6);
    let old_expiry = keys::expiry_entry(place, relation, 20, &first);
    let fresh_expiry = keys::expiry_entry(place, relation, 40, &next);
    let view = state.index().view(MAIN_BRANCH, At::Latest, Layer::Merged, Timestamp(40)).unwrap();
    assert!(view.store_value(&old_expiry).unwrap().is_none());
    assert!(view.store_value(&fresh_expiry).unwrap().is_some());

    let another_route = ClosureRoute { relation: keys::relation_id("lease_derived"), ..route };
    let close = admit(request(10, vec![Op::StoreAddressCloses {
        append: StoreAppend { writes: vec![], bounds: vec![], derives: vec![], window: Window::default(), alternative: None },
        closes: vec![StoreAddressClose { family_token, source: route, routes: vec![route, another_route], excluded_epochs: vec![], hold_window_micros: 120_000_000 }],
    }]));
    commit(&mut state, 5, &close);
    let original = OriginalEpochClose::authenticate(state.index(), EpochCloseRetirementRequest {
        original: INCARNATION, source: route, family_token, epoch: 0, close_micros: 50, close_version: 5,
        close_ordinal: 1 << 63, hold_window_micros: 120_000_000, at: 5, retire_ns: 130_000_000_000,
    }).unwrap().unwrap();
    assert!(original.native_coverage(state.index()).unwrap().is_none());
    let mut pipeline = TransactPipeline::new(state.clone(), 6, 1).unwrap();
    let Some(Decision::Append { position: 6, record }) = pipeline.decide_closure_scan(route, writer, Timestamp(60)).unwrap()
        else { panic!("expected a closure scan"); };
    let TransactionRecord::Tx(scanned) = TransactionRecord::decode(&record).unwrap() else { panic!("expected scan transaction"); };
    let deleted = scanned.effects.iter().filter_map(|effect| match effect {
        BranchEffect::Write { event, .. } if event.image.is_none() => match &event.id {
            EntityId::Binary(key) if !key.starts_with(rtdb_index::branches::store::closure_fence::SCAN_ROUTES) => Some(key.clone()),
            _ => None,
        },
        _ => None,
    }).collect::<BTreeSet<_>>();
    edges.insert(fresh_expiry.clone());
    assert_eq!(deleted, edges);
    assert_eq!(address_close::scan::native_completed_count(&scanned), Some(3));
    let mut omitted_expiry = scanned.clone();
    omitted_expiry.effects.retain(|effect| !matches!(effect, BranchEffect::Write { event, .. }
        if event.image.is_none() && event.id == EntityId::Binary(fresh_expiry.clone())));
    assert!(state.clone().apply(6, TransactionRecord::Tx(omitted_expiry)).is_err());
    state.apply(6, TransactionRecord::Tx(scanned)).unwrap();
    let at = state.index().head().system_time;
    let view = state.index().view(MAIN_BRANCH, At::Latest, Layer::Merged, at).unwrap();
    assert!(edges.iter().all(|key| view.store_value(key).unwrap().is_none()));
    assert_eq!(view.require_closure_ready_for_key(&claim_group).unwrap_err().code, "rtdb.store/derivative-building");
    assert!(original.native_coverage(state.index()).unwrap().is_none());
    let mut pipeline = TransactPipeline::new(state.clone(), 7, 1).unwrap();
    let Some(Decision::Append { position: 7, record }) = pipeline.decide_closure_scan(another_route, writer, Timestamp(70)).unwrap()
        else { panic!("expected completion of the second route"); };
    state.apply(7, TransactionRecord::decode(&record).unwrap()).unwrap();
    assert!(original.native_coverage(state.index()).unwrap().is_none());

    let order: [u8; 24] = [StoreStamp { micros: 50, version: 5 }.encode().as_slice(), &(1u64 << 63).to_be_bytes()]
        .concat().try_into().unwrap();
    let input = [route.partition.as_slice(), &route.world, &route.relation, &family_token, &0u64.to_be_bytes()].concat();
    let predecessor_roster = EpochPredecessorRoster { histories: 2, sha256: [13; 32] };
    let (key, digest) = address_close::scan::custody_fence_point(INCARNATION, order, &input,
        original.policy_sha256(), original.routes_sha256(), predecessor_roster).unwrap();
    let record_custody = |command, since, value| store_append(command, since,
        vec![KeyRange { start: key.clone(), end: Some([key.as_slice(), &[0]].concat()) }],
        vec![StoreWrite { key: key.clone(), value: Some(value), key_stamp: None, value_stamp: None }], Window::default());
    assert!(state.resolve(&record_custody(11, 7, digest.to_vec()), 8, Timestamp(80), DEFAULT, &claims()).is_err());
    let mut wrong = state.clone();
    let mut changed = digest;
    changed[40] ^= 1;
    commit(&mut wrong, 8, &admit(record_custody(12, 7, changed.to_vec())));
    assert!(original.native_coverage(wrong.index()).unwrap().is_none());

    let command = admit(record_custody(13, 7, digest.to_vec()));
    let prepared = plan(&state, &command, 8, 80, DEFAULT);
    let TransactionRecord::Tx(tx) = prepared.record() else { panic!("expected a custody observation"); };
    let mut missing = tx.clone();
    missing.effects.clear();
    assert!(state.clone().apply(8, TransactionRecord::Tx(missing)).is_err());
    apply(&mut state, 8, prepared.record()).unwrap();
    let coverage = original.native_coverage(state.index()).unwrap().unwrap();
    assert_eq!(coverage.observed_at, 8);
    assert_ne!(coverage.commitment, [0; 32]);
    assert!(coverage.predecessors == predecessor_roster);
    let replace = admit(record_custody(14, 8, changed.to_vec()));
    assert!(state.resolve(&replace, 9, Timestamp(90), DEFAULT, &claims()).is_err());

    let settlement_key = [b"\x00\x04hostowned.closure-settlement.v2\0\x01".as_slice(), &INCARNATION, &order, &route.partition].concat();
    let inventory_commitment = [3u8; 32];
    let disposition_commitment = [4u8; 32];
    let mut observed_close = original.request().clone();
    observed_close.at = coverage.observed_at;
    let scoped = OriginalClosureRequest::Epoch(observed_close.clone()).native_readiness(state.index(), 8, route.partition).unwrap().unwrap().coverage;
    let settlement = |key, since, native, predecessors| admit(store_append(key, since,
        vec![KeyRange { start: settlement_key.clone(), end: Some([settlement_key.as_slice(), &[0]].concat()) }],
        vec![StoreWrite { key: settlement_key.clone(), key_stamp: None, value_stamp: None, value: Some(serde_json::to_vec(&serde_json::json!({
            "close": { "epoch": &observed_close }, "partition": route.partition, "native_commitment": native,
            "predecessors": predecessors, "inventory_commitment": inventory_commitment, "disposition_commitment": disposition_commitment,
            "presenter": { "written": basis(1).to_bytes(), "store_generation": generation }, "selection_version": 1,
        })).unwrap()) }], Window::default()));
    assert_eq!(refused(&state, &settlement(15, 7, scoped.commitment, predecessor_roster), 9, 90), "rtdb.store/closure-settlement");
    assert_eq!(refused(&state, &settlement(15, 8, [8; 32], predecessor_roster), 9, 90), "rtdb.store/closure-settlement-unready");
    let omitted = settlement(15, 8, scoped.commitment, EpochPredecessorRoster::empty(INCARNATION));
    assert_eq!(refused(&state, &omitted, 9, 90), "rtdb.store/closure-settlement-unready");
    let prepared = plan(&state, &settlement(16, 8, scoped.commitment, predecessor_roster), 9, 90, DEFAULT);
    let TransactionRecord::Tx(tx) = prepared.record() else { panic!("expected a settlement"); };
    let mut missing_floor = tx.clone();
    use rtdb_index::branches::store::closure_fence::{PendingClosure, closure_ready_from_key, survivor_selection_key};
    use sha2::{Digest, Sha256};
    let floor = closure_ready_from_key(route.partition);
    let selected = survivor_selection_key(INCARNATION, StoreStamp { micros: 50, version: 5 }, 1 << 63, route.partition);
    let ordinary = admit(store_append(90, 8, vec![], vec![StoreWrite {
        key: selected.clone(), value: Some(vec![1]), key_stamp: None, value_stamp: None,
    }], Window::default()));
    assert_eq!(refused(&state, &ordinary, 9, 90), "rtdb.store/address-close-overlap");
    let mut missing_selection = tx.clone();
    missing_selection.effects.retain(|effect| !matches!(effect, BranchEffect::Write { event, .. } if event.id == EntityId::Binary(selected.clone())));
    assert!(state.clone().apply(9, TransactionRecord::Tx(missing_selection)).is_err());
    missing_floor.effects.retain(|effect| !matches!(effect, BranchEffect::Write { event, .. } if event.id == EntityId::Binary(floor.clone())));
    assert!(state.clone().apply(9, TransactionRecord::Tx(missing_floor)).is_err());
    let mut missing_close = tx.clone();
    missing_close.effects.retain(|effect| !matches!(effect, BranchEffect::Write { event, .. } if event.image.is_none()));
    assert!(state.clone().apply(9, TransactionRecord::Tx(missing_close)).is_err());

    let mut neighbor = state.clone();
    let next_close = admit(request(17, close.ops.clone()));
    commit(&mut neighbor, 9, &next_close);
    commit(&mut neighbor, 10, &settlement(18, 8, scoped.commitment, predecessor_roster));
    let neighbor_view = neighbor.index().view(MAIN_BRANCH, At::Latest, Layer::Merged, Timestamp(100)).unwrap();
    assert_eq!(neighbor_view.require_closure_ready_for_key(&claim_group).unwrap_err().code, "rtdb.store/derivative-building");

    let mut successor = state.clone();
    let fence = StoreWriterFence { epoch: 2, writer: Some([21; 16]) };
    commit(&mut successor, 9, &Transact::set_store_writer(INCARNATION, StoreWriterFence { writer: None, ..fence }));
    commit(&mut successor, 10, &Transact::claim_store_writer(INCARNATION, fence, [22; 16]));
    let mut stale = settlement(19, 8, scoped.commitment, predecessor_roster);
    *stale.guards.last_mut().unwrap() = Guard::StoreWriterGeneration { incarnation: INCARNATION, fence, generation: 10, claim: [22; 16] };
    assert_eq!(refused(&successor, &stale, 11, 110), "rtdb.store/closure-settlement-unready");
    let pending = PendingClosure { partition: route.partition, required: basis(5),
        stamp: StoreStamp { micros: 50, version: 5 }, ordinal: 1 << 63 };
    assert!(neighbor_view.store_value(&pending.bytes().0).unwrap().is_none());
    let next = PendingClosure { required: basis(9), stamp: StoreStamp { micros: 90, version: 9 }, ..pending };
    assert_eq!(neighbor_view.store_value(&next.bytes().0).unwrap(), Some(next.bytes().1.as_slice()));

    apply(&mut state, 9, prepared.record()).unwrap();
    let current = state.index().view(MAIN_BRANCH, At::Latest, Layer::Merged, Timestamp(90)).unwrap();
    let report = current.store_value(&settlement_key).unwrap().unwrap();
    let expected = [8u64.to_be_bytes().as_slice(), Sha256::digest(report).as_slice()].concat();
    assert_eq!(current.store_value(&floor).unwrap(), Some(selected.as_slice()));
    assert_eq!(current.store_value(&selected).unwrap(), Some(expected.as_slice()));
    current.require_closure_ready_for_key(&claim_group).unwrap();
    let retained = state.index().view(MAIN_BRANCH, At::Exactly(basis(4)), Layer::Merged, Timestamp(90)).unwrap();
    assert_eq!(retained.require_closure_ready_for_key(&claim_group).unwrap_err().code, "rtdb.store/derivative-building");
    let old_range = KeyRange { start: another_route.place_prefix(17), end: None };
    assert_eq!(state.index().require_store_closure_ready_at(&[old_range], basis(8)).unwrap_err().code,
        "rtdb.store/derivative-building");
}

#[test]
fn empty_fact_marker_pages_advance_each_queued_route_and_replay() {
    use rtdb_index::branches::store::closure_fence::SCAN_ROUTES;

    let mut state = TransactState::new(INCARNATION);
    let fence = StoreWriterFence { epoch: 1, writer: Some([3; 16]) };
    let claim = [4; 16];
    let generation = commit(&mut state, 1, &Transact::claim_store_writer(INCARNATION, fence, claim)).basis.position();
    let writer = StoreWriterClaim { fence, generation, claim };
    let source = ClosureRoute { partition: *b"bijection.public", world: [0; 16], relation: [7; 16] };
    let derivative = ClosureRoute { relation: [8; 16], ..source };
    let policy = br#"{"hold_window_micros":100,"canonical_label":"public","covering_member_tags":[]}"#;
    for (position, key, digit) in [(2, 6, "A"), (3, 7, "B")] {
        let close = StoreClose::Fact(StoreFactClose {
            logical_fact_id: LogicalFactId::try_from(format!("a1_{}", digit.repeat(64))).unwrap(),
            source,
            routes: vec![source, derivative],
            policy: FactClosePolicy::decode(policy).unwrap(),
        });
        let mut command = request(key, vec![Op::StoreCloses {
            append: StoreAppend { writes: vec![], bounds: vec![], derives: vec![], window: Window::default(), alternative: None },
            closes: vec![close],
        }]);
        command.guards.push(Guard::StoreWriterGeneration { incarnation: INCARNATION, fence, generation, claim });
        commit(&mut state, position, &command);
    }

    let mut pipeline = TransactPipeline::new(state.clone(), 4, 1).unwrap();
    for (route, positions) in [(source, [4, 5]), (derivative, [6, 7])] {
        for expected in positions {
            let Some(Decision::Append { position, record }) = pipeline.decide_closure_scan(route, writer, Timestamp(90)).unwrap()
                else { panic!("expected a terminal empty marker page"); };
            assert_eq!(position, expected);
            let TransactionRecord::Tx(scanned) = TransactionRecord::decode(&record).unwrap()
                else { panic!("expected marker scan transaction"); };
            assert_eq!(address_close::scan::scanned_count(&scanned), 0);
            assert_eq!(address_close::scan::native_completed_count(&scanned), Some(0));
            assert!(scanned.effects.iter().all(|effect| matches!(effect, BranchEffect::Write { event, .. }
                if event.image.is_some() || matches!(&event.id, EntityId::Binary(key) if key.starts_with(SCAN_ROUTES)))));
            state.apply(position, TransactionRecord::Tx(scanned)).unwrap();
            pipeline.acknowledge(position).unwrap();
        }
        assert!(pipeline.decide_closure_scan(route, writer, Timestamp(90)).unwrap().is_none());
    }
    assert_eq!(state.encode_binary_checkpoint().unwrap(), pipeline.durable().encode_binary_checkpoint().unwrap());
    let protected = source.place_prefix(16);
    let read = KeyRange { start: protected.clone(), end: Some([protected.as_slice(), &[0]].concat()) };
    assert_eq!(state.index().require_store_closure_ready(&[read]).unwrap_err().code, "rtdb.store/derivative-building");
}

#[test]
fn repeated_fact_settlement_clears_only_the_partition_whose_routes_finished() {
    use rtdb_index::branches::store::closure_fence::PendingClosure;

    let mut state = TransactState::new(INCARNATION);
    let fence = StoreWriterFence { epoch: 1, writer: Some([3; 16]) };
    let claim = [4; 16];
    let generation = commit(&mut state, 1, &Transact::claim_store_writer(INCARNATION, fence, claim)).basis.position();
    let writer = StoreWriterClaim { fence, generation, claim };
    let admit = |mut command: Transact| {
        command.guards.push(Guard::StoreWriterGeneration { incarnation: INCARNATION, fence, generation, claim });
        command
    };
    let source = ClosureRoute { partition: *b"bijection.public", world: [0; 16], relation: [7; 16] };
    let first_route = ClosureRoute { relation: [8; 16], ..source };
    let later_route = ClosureRoute { relation: [9; 16], ..source };
    let remote = ClosureRoute { partition: [2; 16], ..later_route };
    let text = format!("a1_{}", "A".repeat(64));
    let id = LogicalFactId::try_from(text.clone()).unwrap();
    let close = |key, policy: &[u8], routes| admit(request(key, vec![Op::StoreCloses {
        append: StoreAppend { writes: vec![], bounds: vec![], derives: vec![], window: Window::default(), alternative: None },
        closes: vec![StoreClose::Fact(StoreFactClose { logical_fact_id: id.clone(), source, routes,
            policy: FactClosePolicy::decode(policy).unwrap() })],
    }]));
    commit(&mut state, 2, &close(6, br#"{"hold_window_micros":100,"canonical_label":"private","covering_member_tags":[],"audit":{"id":"first","destruction_label":null}}"#, vec![source, first_route]));
    commit(&mut state, 3, &close(7, br#"{"hold_window_micros":200,"canonical_label":"private","covering_member_tags":[],"audit":{"id":"later","destruction_label":null}}"#, vec![source, later_route, remote]));

    let ordinal = 1 << 63;
    let first = FactCloseRetirementRequest {
        original: INCARNATION, source, id, first_micros: 20, first_version: 2, first_ordinal: ordinal,
        at: 3, retire_ns: 130_000,
    };
    let original = OriginalFactClose::authenticate(state.index(), first.clone()).unwrap().unwrap();
    let mut followup = FactCloseFollowup { first, close_micros: 30, close_version: 3, close_ordinal: ordinal };
    let read = |state: &TransactState, request: &FactCloseFollowup, partition| {
        OriginalClosureRequest::FactFollowup(request.clone()).native_readiness(state.index(), state.index().head().basis.position(), partition).unwrap()
    };
    let scan = |state: &mut TransactState, route, position| {
        let mut pipeline = TransactPipeline::new(state.clone(), position, 1).unwrap();
        let Some(Decision::Append { record, .. }) = pipeline.decide_closure_scan(route, writer, Timestamp(position as i64 * 10)).unwrap()
            else { panic!("expected a terminal empty route"); };
        state.apply(position, TransactionRecord::decode(&record).unwrap()).unwrap();
    };
    scan(&mut state, source, 4);
    scan(&mut state, source, 5);
    let first_stamp = StoreStamp { micros: 20, version: 2 };
    let later_stamp = StoreStamp { micros: 30, version: 3 };
    let ordered = |stamp: StoreStamp| [stamp.encode().as_slice(), &ordinal.to_be_bytes()].concat();
    let input = [source.partition.as_slice(), &source.world, &source.relation, text.as_bytes()].concat();
    let no_predecessors = EpochPredecessorRoster::empty(INCARNATION);
    let (key, digest) = address_close::scan::custody_fence_point(INCARNATION, ordered(first_stamp).try_into().unwrap(), &input,
        original.policy_sha256(), original.routes_sha256(), no_predecessors).unwrap();
    let point = |key: &[u8]| KeyRange { start: key.to_vec(), end: Some([key, &[0]].concat()) };
    let write = |key, value| StoreWrite { key, value: Some(value), key_stamp: None, value_stamp: None };
    let custody = admit(store_append(8, 5, vec![point(&key)], vec![write(key, digest.to_vec())], Window::default()));
    let mut no_custody = state.clone();
    commit(&mut state, 6, &custody);
    assert!(read(&state, &followup, source.partition).is_none());
    scan(&mut no_custody, later_route, 6);
    assert!(read(&no_custody, &followup, source.partition).is_none());
    scan(&mut state, later_route, 7);

    let ready = read(&state, &followup, source.partition).unwrap();
    assert_eq!(ready.routes, vec![source, later_route]);
    assert!(read(&state, &followup, remote.partition).is_none());
    assert!(read(&state, &followup, [4; 16]).is_none());
    assert!(original.native_coverage(state.index()).unwrap().is_none());
    for wrong in [
        FactCloseFollowup { close_ordinal: ordinal + 1, ..followup.clone() },
        FactCloseFollowup { close_micros: 20, close_version: 2, ..followup.clone() },
        FactCloseFollowup { first: FactCloseRetirementRequest { first_micros: 30, first_version: 3, ..followup.first.clone() }, ..followup.clone() },
    ] {
        assert!(read(&state, &wrong, source.partition).is_none());
    }
    followup.first.at = ready.coverage.observed_at;
    let settle = |key, close: &FactCloseFollowup, partition: [u8; 16], native_commitment| {
        let receipt_key = [b"\x00\x04hostowned.closure-settlement.v2\0\x01".as_slice(), &INCARNATION, &ordered(later_stamp), &partition].concat();
        let close = OriginalClosureRequest::FactFollowup(close.clone());
        let payload = serde_json::to_vec(&serde_json::json!({"close": close, "partition": partition, "native_commitment": native_commitment,
            "predecessors": no_predecessors, "inventory_commitment": [3u8; 32], "disposition_commitment": [4u8; 32], "selection_version": 1,
            "presenter": { "written": basis(1).to_bytes(), "store_generation": generation }})).unwrap();
        admit(store_append(key, close.checked_at(), vec![point(&receipt_key)], vec![write(receipt_key, payload)], Window::default()))
    };
    commit(&mut state, 8, &settle(9, &followup, source.partition, ready.coverage.commitment));
    let view = state.index().view(MAIN_BRANCH, At::Latest, Layer::Merged, Timestamp(80)).unwrap();
    let first_pending = PendingClosure { partition: source.partition, required: basis(2), stamp: first_stamp, ordinal };
    let later_pending = PendingClosure { required: basis(3), stamp: later_stamp, ..first_pending };
    let remote_pending = PendingClosure { partition: remote.partition, ..later_pending };
    assert!(view.store_value(&first_pending.bytes().0).unwrap().is_some());
    assert!(view.store_value(&later_pending.bytes().0).unwrap().is_none());
    assert!(view.store_value(&remote_pending.bytes().0).unwrap().is_some());

    scan(&mut state, remote, 9);
    let remote_ready = read(&state, &followup, remote.partition).unwrap();
    assert_eq!(remote_ready.routes, vec![remote]);
    followup.first.at = remote_ready.coverage.observed_at;
    let wrong = settle(10, &followup, remote.partition, ready.coverage.commitment);
    assert_eq!(refused(&state, &wrong, 10, 100), "rtdb.store/closure-settlement-unready");
    commit(&mut state, 10, &settle(11, &followup, remote.partition, remote_ready.coverage.commitment));
    let view = state.index().view(MAIN_BRANCH, At::Latest, Layer::Merged, Timestamp(100)).unwrap();
    assert!(view.store_value(&first_pending.bytes().0).unwrap().is_some());
    assert!(view.store_value(&remote_pending.bytes().0).unwrap().is_none());
}

#[test]
fn epoch_compact_scan_keeps_a_reused_key_owned_by_the_successor() {
    use ::store::derive::{self, Derive, DeriveEntry, DeriveInterval, DeriveLevel, DeriveMode, EntryKind};
    use rtdb_index::branches::store::closure_fence::{COMPACT_OWNER, CONTRIBUTION};

    let mut state = TransactState::new(INCARNATION);
    let fence = StoreWriterFence { epoch: 1, writer: Some([3; 16]) };
    let claim = [4; 16];
    let generation = commit(&mut state, 1, &Transact::claim_store_writer(INCARNATION, fence, claim)).basis.position();
    let writer = StoreWriterClaim { fence, generation, claim };
    let admit = |mut command: Transact| {
        command.guards.push(Guard::StoreWriterGeneration { incarnation: INCARNATION, fence, generation, claim });
        command
    };
    let route = ClosureRoute { partition: *b"bijection.public", world: [0; 16], relation: [7; 16] };
    let token = [8; 32];
    let carrier = [2, 1];
    let row = [route.place_prefix(16).as_slice(), &route.relation, &[0, 1], &carrier, &[0, 1]].concat();
    let event = [row.as_slice(), &[2]].concat();
    let manifest = [row.as_slice(), &[4]].concat();
    let values = &[3, 0, 1];
    let index = |path| [route.place_prefix(17).as_slice(), &[path; 16], &[0, 1], values, &carrier, &[0, 1]].concat();
    let compact = index(9);
    let history = index(10);
    let stamped = |mut key: Vec<u8>, value: Vec<u8>| {
        let key_stamp = Some(u32::try_from(key.len()).unwrap());
        key.extend_from_slice(&[0; 24]);
        StoreWrite { key, key_stamp, value_stamp: None, value: Some(value) }
    };
    let put = |key, at, epoch: u64| {
        let cohort = [route.partition.as_slice(), &route.world, &route.relation, &token, &epoch.to_be_bytes()].concat();
        let mut digest = Sha256::new();
        digest.update(b"bijection.owned.epoch-index-cohort.v1\0");
        digest.update(&cohort);
        let tag = digest.finalize().to_vec();
        let entry = |kind, identity| DeriveEntry { kind, identity, key_stamp: None, key_instants: vec![], value_instants: vec![],
            enter_value: vec![1], leave_value: tag.clone() };
        let pointer = [route.namespace_at_relation(CONTRIBUTION).as_slice(), &cohort].concat();
        let value = [&[5, 0, 2][..], &carrier, &[9; 16]].concat();
        let derive = Derive { manifest_prefix: manifest.clone(), levels: vec![DeriveLevel { prefix: manifest.clone(), through: None }],
            mode: DeriveMode::Replace { interval: DeriveInterval::fixed(at, i64::MAX), entries: vec![
                entry(EntryKind::Marker, history.clone()), entry(EntryKind::Single { stamped: false }, compact.clone()),
            ] } };
        admit(request(key, vec![Op::Store(StoreAppend {
            writes: vec![stamped(event.clone(), vec![91]), stamped(pointer, value)],
            bounds: vec![], derives: vec![derive.encode()], window: Window::default(), alternative: None,
        })]))
    };
    let close = |key| admit(request(key, vec![Op::StoreAddressCloses {
        append: StoreAppend { writes: vec![], bounds: vec![], derives: vec![], window: Window::default(), alternative: None },
        closes: vec![StoreAddressClose { family_token: token, source: route, routes: vec![route],
            excluded_epochs: vec![], hold_window_micros: 120_000_000 }],
    }]));
    let scan = |state: &mut TransactState, position| {
        let mut pipeline = TransactPipeline::new(state.clone(), position, 1).unwrap();
        let Some(Decision::Append { record, .. }) = pipeline.decide_closure_scan(route, writer, Timestamp(position as i64 * 10)).unwrap()
            else { panic!("expected a compact closure page"); };
        let TransactionRecord::Tx(tx) = TransactionRecord::decode(&record).unwrap() else { panic!("expected scan transaction"); };
        state.apply(position, TransactionRecord::Tx(tx.clone())).unwrap();
        tx
    };
    commit(&mut state, 2, &put(2, 20, 0));
    commit(&mut state, 3, &close(3));
    let prepared = plan(&state, &put(4, 40, 1), 4, 40, DEFAULT);
    let TransactionRecord::Tx(tx) = prepared.record() else { panic!("expected successor publication"); };
    let mut missing = tx.clone();
    missing.effects.retain(|effect| !matches!(effect, BranchEffect::Write { event, .. }
        if matches!(&event.id, EntityId::Binary(key) if key.starts_with(COMPACT_OWNER))));
    assert!(state.clone().apply(4, TransactionRecord::Tx(missing)).is_err());
    apply(&mut state, 4, prepared.record()).unwrap();
    let old_marker = derive::stamped_key(&history, &StoreStamp { micros: 20, version: 2 }.encode(), derive::DERIVE_ORDINAL_BASE);
    let new_marker = derive::stamped_key(&history, &StoreStamp { micros: 40, version: 4 }.encode(), derive::DERIVE_ORDINAL_BASE);
    let first = scan(&mut state, 5);
    assert_eq!(address_close::scan::native_completed_count(&first), Some(1));
    let first_view = state.index().view(MAIN_BRANCH, At::Latest, Layer::Merged, Timestamp(50)).unwrap();
    assert!(first_view.store_value(&old_marker).unwrap().is_none());
    assert_eq!(first_view.store_value(&new_marker).unwrap(), Some(&[1][..]));
    assert_eq!(first_view.store_value(&compact).unwrap(), Some(&[1][..]));
    commit(&mut state, 6, &close(6));
    let second = scan(&mut state, 7);
    assert_eq!(address_close::scan::native_completed_count(&second), Some(1));
    let end = state.index().view(MAIN_BRANCH, At::Latest, Layer::Merged, Timestamp(70)).unwrap();
    assert!(end.store_value(&new_marker).unwrap().is_none());
    assert!(end.store_value(&compact).unwrap().is_none());
}

#[test]
fn a_reused_epoch_claim_is_counted_again_after_settlement() {
    reused_epoch_is_counted_again(false);
}

#[test]
fn a_reused_epoch_presence_count_is_counted_again_after_settlement() {
    reused_epoch_is_counted_again(true);
}

fn reused_epoch_is_counted_again(with_presence: bool) {
    use ::store::{derive::{self, BaseLayout, CountedBase, Derive, DeriveEntry, DeriveInterval, DeriveLevel, DeriveMode, EntryKind, Lane}, keys};
    use rtdb_index::branches::store::closure_fence::{CONTRIBUTION, EPOCH_INDEX_BACKFILL, EPOCH_PRESENCE_OWNER, ORIGINAL_EPOCH_EVENT, PRESENCE_FOLD_REQUEST, original_epoch_event_key};

    let mut state = TransactState::new(INCARNATION);
    let fence = StoreWriterFence { epoch: 1, writer: Some([3; 16]) };
    let claim = [4; 16];
    let generation = commit(&mut state, 1, &Transact::claim_store_writer(INCARNATION, fence, claim)).basis.position();
    let writer = StoreWriterClaim { fence, generation, claim };
    let admit = |mut command: Transact| {
        command.guards.push(Guard::StoreWriterGeneration { incarnation: INCARNATION, fence, generation, claim });
        command
    };
    let relation = "lease";
    let route = ClosureRoute { partition: *b"bijection.public", world: [0; 16], relation: keys::relation_id(relation) };
    let place = ::store::layout::Place { partition: route.partition, world: route.world };
    let family_token = [8; 32];
    let claim_group = keys::claim_group(place, relation, "by_slot", b"slot");
    let count_path = keys::presence_delta_key_prefix(place, relation, "all");
    let count_at = |micros, version| derive::stamped_key(&count_path, &StoreStamp { micros, version }.encode(),
        derive::DERIVE_ORDINAL_BASE + 1);

    let input = |epoch: u64| [route.partition.as_slice(), &route.world, &route.relation, &family_token, &epoch.to_be_bytes()].concat();
    let stamped = |mut key: Vec<u8>, value: Vec<u8>| {
        let key_stamp = Some(u32::try_from(key.len()).unwrap());
        key.extend_from_slice(&[0; 24]);
        StoreWrite { key, key_stamp, value_stamp: None, value: Some(value) }
    };
    let put = |key, row: u8, epoch, at| {
        let id = keys::FactId::Binary(vec![row]);
        let carrier = id.encode();
        let row = keys::fact(place, relation, &id);
        let manifest = [row.as_slice(), &[4]].concat();
        let input = input(epoch);
        let value = |delta: i64| [&delta.to_be_bytes()[..], b"BEC1", &input].concat();
        let mut entries = vec![DeriveEntry {
            kind: EntryKind::Claim, identity: claim_group.clone(), key_stamp: None, key_instants: vec![], value_instants: vec![],
            enter_value: value(1), leave_value: value(-1),
        }];
        if with_presence {
            entries.push(DeriveEntry {
                kind: EntryKind::Boundary, identity: count_path.clone(), key_stamp: None, key_instants: vec![], value_instants: vec![],
                enter_value: 1i64.to_be_bytes().to_vec(), leave_value: (-1i64).to_be_bytes().to_vec(),
            });
        }
        let derive = Derive {
            manifest_prefix: manifest.clone(), levels: vec![DeriveLevel { prefix: manifest, through: None }],
            mode: DeriveMode::Replace { interval: DeriveInterval::fixed(at, i64::MAX), entries },
        };
        let tag = if with_presence { 8 } else { 5 };
        let mut writes = vec![stamped([row.as_slice(), &[2]].concat(), vec![91]),
            stamped([route.namespace_at_relation(CONTRIBUTION).as_slice(), &input].concat(),
                [&[tag, 0, 2][..], &carrier, &[9; 16]].concat())];
        if with_presence && key == 2 {
            writes.push(StoreWrite { key: keys::relation(::store::layout::catalog_place(), relation),
                value: Some(br#"{"validity":"acceptance","lifetime_micros":null,"retired":null}"#.to_vec()),
                key_stamp: None, value_stamp: None });
        }
        admit(request(key, vec![Op::Store(StoreAppend {
            writes, bounds: vec![], derives: vec![derive.encode()], window: Window::default(), alternative: None,
        })]))
    };
    let put_first = put(2, 1, 0, 20);
    if with_presence {
        let planned = plan(&state, &put_first, 2, 20, DEFAULT);
        let TransactionRecord::Tx(tx) = planned.record() else { panic!("expected initial epoch presence publication"); };
        let mut omitted = tx.clone();
        let old_len = omitted.effects.len();
        omitted.effects.retain(|effect| !matches!(effect, BranchEffect::Write { event, .. }
            if matches!(&event.id, EntityId::Binary(key) if key.starts_with(EPOCH_PRESENCE_OWNER))));
        assert_eq!(omitted.effects.len() + 1, old_len);
        assert!(state.clone().apply(2, TransactionRecord::Tx(omitted)).is_err());
        let mut missing_event = tx.clone();
        missing_event.effects.retain(|effect| !matches!(effect, BranchEffect::Write { event, .. }
            if matches!(&event.id, EntityId::Binary(key) if key.starts_with(ORIGINAL_EPOCH_EVENT))));
        assert_eq!(missing_event.effects.len() + 1, old_len);
        assert!(state.clone().apply(2, TransactionRecord::Tx(missing_event)).is_err());
    }
    assert_eq!(commit(&mut state, 2, &put_first).outcome, Outcome::Then);
    if with_presence {
        let view = state.index().view(MAIN_BRANCH, At::Latest, Layer::Merged, Timestamp(20)).unwrap();
        assert_eq!(view.store_value(&count_at(20, 2)).unwrap(), Some(1i64.to_be_bytes().as_slice()));
    }
    let row = keys::fact(place, relation, &keys::FactId::Binary(vec![1]));
    let manifest = [row.as_slice(), &[4]].concat();
    let maintenance = |key, mode, levels| admit(request(key, vec![Op::Store(StoreAppend {
        writes: vec![], bounds: vec![], derives: vec![Derive { manifest_prefix: manifest.clone(), levels, mode }.encode()],
        window: Window::default(), alternative: None,
    })]));
    let bases = vec![CountedBase { records: count_path.clone(), lanes: vec![Lane::Sum(8)],
        layout: BaseLayout::Latest { prefix: keys::presence_bases(place, relation, "all").start } }];
    let source_event = derive::stamped_key(&[row.as_slice(), &[2]].concat(), &StoreStamp { micros: 20, version: 2 }.encode(), 0);
    let source_owner = original_epoch_event_key(&source_event);
    let purge = |key| {
        let mut request = maintenance(key, DeriveMode::Purge { bases: bases.clone() }, vec![]);
        let [Op::Store(append)] = request.ops.as_mut_slice() else { unreachable!() };
        append.writes.push(StoreWrite { key: source_event.clone(), value: None, key_stamp: None, value_stamp: None });
        request
    };
    let count_base = keys::presence_base(place, relation, "all", ::store::Stamp { micros: 20, version: ::store::Version(2) });
    let index = "installed";
    let carrier = keys::FactId::Binary(vec![1]);
    let historical = keys::path_entry(place, relation, index, b"value", &carrier, ::store::event::Precedence {
        stamp: ::store::Stamp { micros: 20, version: ::store::Version(2) }, ordinal: 0,
    });
    let current = keys::path_fact_for_id(place, &keys::current_path_id(relation, index), b"value", &carrier);
    let head = if with_presence {
        let owned = state.index().view(MAIN_BRANCH, At::Latest, Layer::Merged, Timestamp(20)).unwrap();
        let held = owned.store_value(&source_owner).unwrap().unwrap();
        let binding = [INCARNATION.as_slice(), input(0).as_slice()].concat();
        assert_eq!(&held[..binding.len()], binding.as_slice());
        assert_eq!(held.len(), binding.len() + 8);
        assert_eq!(refused(&state, &purge(20), 3, 30), "rtdb.store/epoch-presence-maintenance");
        let levels = vec![DeriveLevel { prefix: manifest.clone(), through: None }];
        let backfill = maintenance(21, DeriveMode::Backfill {
            writes: vec![(count_at(20, 2), 1i64.to_be_bytes().to_vec())],
        }, levels);
        assert_eq!(refused(&state, &backfill, 3, 30), "rtdb.store/epoch-presence-maintenance");
        let marker = StoreWrite { key: PRESENCE_FOLD_REQUEST.to_vec(), value: Some(count_base.clone()),
            key_stamp: None, value_stamp: None };
        let delta = StoreWrite { key: count_at(20, 2), value: None, key_stamp: None, value_stamp: None };
        let base = StoreWrite { key: count_base.clone(), value: Some(1i64.to_be_bytes().to_vec()), key_stamp: None, value_stamp: None };
        let (key, offset) = keys::pending_place_journal(place);
        let journal = StoreWrite { key, value: Some(Vec::new()), key_stamp: Some(offset), value_stamp: None };
        let fold = admit(store_append(22, 2, vec![], vec![marker, delta, base, journal], Window::default()));
        commit(&mut state, 3, &fold);

        let declaration = keys::path(::store::layout::catalog_place(), relation, index);
        let write = |key, value| StoreWrite { key, value: Some(value), key_stamp: None, value_stamp: None };
        let request_marker = write(EPOCH_INDEX_BACKFILL.to_vec(), serde_json::to_vec(
            &serde_json::json!({"relation": relation, "path": index})).unwrap());
        let installed = write(declaration, br#"{"columns":["x"],"kind":"ordered"}"#.to_vec());
        let entry = |kind, identity| DeriveEntry { kind, identity, key_stamp: None,
            key_instants: vec![], value_instants: vec![], enter_value: vec![1], leave_value: vec![] };
        let levels = vec![DeriveLevel { prefix: manifest.clone(), through: None }];
        let refresh = Derive { manifest_prefix: manifest.clone(), levels: levels.clone(), mode: DeriveMode::Replace {
            interval: DeriveInterval::fixed(20, i64::MAX),
            entries: vec![entry(EntryKind::Marker, keys::path_fact(place, relation, index, b"value", &carrier)),
                entry(EntryKind::Single { stamped: false }, current.clone())],
        }};
        let fill = |value| {
            let history = Derive { manifest_prefix: manifest.clone(), levels: levels.clone(),
                mode: DeriveMode::Backfill { writes: vec![(historical.clone(), value)] } };
            admit(request(25, vec![Op::Store(StoreAppend {
                writes: vec![request_marker.clone(), installed.clone()], bounds: vec![],
                derives: vec![refresh.encode(), history.encode()], window: Window::default(), alternative: None,
            })]))
        };
        assert_eq!(refused(&state, &fill(vec![]), 4, 40), "rtdb.store/epoch-index-backfill");
        let planned = plan(&state, &fill(vec![1]), 4, 40, DEFAULT);
        let TransactionRecord::Tx(tx) = planned.record() else { panic!("expected an enrolled index backfill"); };
        let missing = derive::stamped_key(&[route.namespace_at_relation(CONTRIBUTION).as_slice(), &input(0)].concat(),
            &StoreStamp { micros: 40, version: 4 }.encode(), rtdb_index::branches::store::BACKFILL_ORDINAL_BASE);
        let mut stripped = tx.clone();
        let n = stripped.effects.len();
        stripped.effects.retain(|effect| !matches!(effect, BranchEffect::Write { event, .. }
            if event.id == EntityId::Binary(missing.clone())));
        assert_eq!(stripped.effects.len() + 1, n);
        assert!(state.clone().apply(4, TransactionRecord::Tx(stripped)).is_err());
        apply(&mut state, 4, planned.record()).unwrap();
        let view = state.index().view(MAIN_BRANCH, At::Latest, Layer::Merged, Timestamp(40)).unwrap();
        assert_eq!(view.store_value(&historical).unwrap(), Some(&[1][..]));
        assert_eq!(view.store_value(&current).unwrap(), Some(&[1][..]));
        4
    } else {
        2
    };

    let close_version = head + 1;
    let close_micros = close_version as i64 * 10;
    let scan_version = head + 2;
    let scan_micros = scan_version as i64 * 10;
    let observed_version = head + 3;
    let settled_version = head + 4;
    let successor_version = head + 5;
    let successor_micros = successor_version as i64 * 10;
    let close = admit(request(3, vec![Op::StoreAddressCloses {
        append: StoreAppend { writes: vec![], bounds: vec![], derives: vec![], window: Window::default(), alternative: None },
        closes: vec![StoreAddressClose { family_token, source: route, routes: vec![route],
            excluded_epochs: vec![], hold_window_micros: 120_000_000 }],
    }]));
    commit(&mut state, close_version, &close);
    assert_eq!(refused(&state, &put(4, 1, 1, scan_micros), scan_version, scan_micros), "rtdb.store/derivative-building");
    let mut pipeline = TransactPipeline::new(state.clone(), scan_version, 1).unwrap();
    let Some(Decision::Append { record, .. }) = pipeline.decide_closure_scan(route, writer, Timestamp(scan_micros)).unwrap()
        else { panic!("expected a claim closure page"); };
    let TransactionRecord::Tx(scanned) = TransactionRecord::decode(&record).unwrap() else { panic!("expected a scan"); };
    assert_eq!(address_close::scan::native_completed_count(&scanned), Some(if with_presence { 4 } else { 1 }));
    state.apply(scan_version, TransactionRecord::Tx(scanned)).unwrap();
    if with_presence {
        let view = state.index().view(MAIN_BRANCH, At::Latest, Layer::Merged, Timestamp(scan_micros)).unwrap();
        assert!(view.store_value(&historical).unwrap().is_none());
        assert!(view.store_value(&current).unwrap().is_none());
    }

    let order: [u8; 24] = [StoreStamp { micros: close_micros, version: close_version }.encode().as_slice(), &(1u64 << 63).to_be_bytes()]
        .concat().try_into().unwrap();
    let mut close = EpochCloseRetirementRequest {
        original: INCARNATION, source: route, family_token, epoch: 0, close_micros, close_version,
        close_ordinal: 1 << 63, hold_window_micros: 120_000_000, at: scan_version, retire_ns: 130_000_000_000,
    };
    let original = OriginalEpochClose::authenticate(state.index(), close.clone()).unwrap().unwrap();
    let predecessors = EpochPredecessorRoster::empty(INCARNATION);
    let (observed_key, digest) = address_close::scan::custody_fence_point(INCARNATION, order, &input(0),
        original.policy_sha256(), original.routes_sha256(), predecessors).unwrap();
    let write = |key, value| StoreWrite { key, value: Some(value), key_stamp: None, value_stamp: None };
    let point = |key: &[u8]| KeyRange { start: key.to_vec(), end: Some([key, &[0]].concat()) };
    commit(&mut state, observed_version, &admit(store_append(5, scan_version, vec![point(&observed_key)],
        vec![write(observed_key, digest.to_vec())], Window::default())));
    close.at = observed_version;
    let close = OriginalClosureRequest::Epoch(close);
    let ready = close.native_readiness(state.index(), observed_version, route.partition).unwrap().unwrap();
    let receipt_key = [b"\x00\x04hostowned.closure-settlement.v2\0\x01".as_slice(), &INCARNATION, &order, &route.partition].concat();
    let report = serde_json::to_vec(&serde_json::json!({"close": close, "partition": route.partition,
        "native_commitment": ready.coverage.commitment, "predecessors": predecessors,
        "inventory_commitment": [3u8; 32], "disposition_commitment": [4u8; 32], "selection_version": 1,
        "presenter": {"written": basis(1).to_bytes(), "store_generation": generation}})).unwrap();
    commit(&mut state, settled_version, &admit(store_append(6, observed_version,
        vec![point(&receipt_key)], vec![write(receipt_key, report)], Window::default())));

    if with_presence {
        let mut cleaned = state.clone();
        let planned = plan(&cleaned, &purge(23), successor_version, successor_micros, DEFAULT);
        let TransactionRecord::Tx(tx) = planned.record() else { panic!("expected settled physical purge"); };
        let mut omitted = tx.clone();
        let n = omitted.effects.len();
        omitted.effects.retain(|effect| !matches!(effect, BranchEffect::Write { event, .. }
            if matches!(&event.id, EntityId::Binary(key) if key.starts_with(EPOCH_PRESENCE_OWNER))));
        assert_eq!(omitted.effects.len() + 3, n);
        assert!(cleaned.clone().apply(successor_version, TransactionRecord::Tx(omitted)).is_err());
        apply(&mut cleaned, successor_version, planned.record()).unwrap();
        let view = cleaned.index().view(MAIN_BRANCH, At::Latest, Layer::Merged, Timestamp(successor_micros)).unwrap();
        assert_eq!(view.store_value(&count_base).unwrap(), Some(0i64.to_be_bytes().as_slice()));
        assert!(view.store_value(&source_owner).unwrap().is_none());
    }
    let stale = if with_presence { "rtdb.store/epoch-presence-owner" } else { "rtdb.store/epoch-claim-owner" };
    assert_eq!(refused(&state, &put(7, 1, 0, successor_micros), successor_version, successor_micros), stale);
    assert_eq!(commit(&mut state, successor_version, &put(7, 1, 1, successor_micros)).outcome, Outcome::Then);
    if with_presence {
        let view = state.index().view(MAIN_BRANCH, At::Latest, Layer::Merged, Timestamp(successor_micros)).unwrap();
        assert!(view.store_value(&count_at(20, 2)).unwrap().is_none());
        assert_eq!(view.store_value(&count_at(successor_micros, successor_version)).unwrap(), Some(1i64.to_be_bytes().as_slice()));
        assert_eq!(refused(&state, &purge(24), successor_version + 1, successor_micros + 10),
            "rtdb.store/epoch-presence-maintenance");
    }
    let second = plan(&state, &put(8, 2, 1, successor_micros + 10), successor_version + 1, successor_micros + 10, DEFAULT);
    let TransactionRecord::Tx(tx) = second.record() else { panic!("expected a duplicate claim decision"); };
    assert!(matches!(tx.receipt.outcome, Outcome::Refused { error } if error.code == STORE_CLAIM));
    assert!(tx.effects.is_empty());
}

#[test]
fn permanent_presence_scan_replays_the_receipts_and_keeps_other_rows() {
    use ::store::{derive::{self, Derive, DeriveEntry, DeriveInterval, DeriveLevel, DeriveMode, EntryKind}, keys};
    use rtdb_index::branches::store::closure_fence::{FACT_CONTRIBUTION, PRESENCE_FOLD_MEMBER, PRESENCE_FOLD_REQUEST, PRESENCE_RETIRED};

    let mut state = TransactState::new(INCARNATION);
    let fence = StoreWriterFence { epoch: 1, writer: Some([3; 16]) };
    let claim = [4; 16];
    let generation = commit(&mut state, 1, &Transact::claim_store_writer(INCARNATION, fence, claim)).basis.position();
    let writer = StoreWriterClaim { fence, generation, claim };
    let admit = |mut command: Transact| {
        command.guards.push(Guard::StoreWriterGeneration { incarnation: INCARNATION, fence, generation, claim });
        command
    };
    let relation = "ordinary";
    let route = ClosureRoute { partition: *b"bijection.public", world: [0; 16], relation: keys::relation_id(relation) };
    let place = ::store::layout::Place { partition: route.partition, world: route.world };
    let identity = keys::presence_delta_key_prefix(place, relation, "field");
    let primary = format!("a1_{}", "A".repeat(64));
    let neighbor = format!("a1_{}", "B".repeat(64));
    let stamped = |mut key: Vec<u8>, value: Vec<u8>| {
        let key_stamp = Some(u32::try_from(key.len()).unwrap());
        key.extend_from_slice(&[0; 24]);
        StoreWrite { key, key_stamp, value_stamp: None, value: Some(value) }
    };
    let publish = |key, at, id: &str, present: bool| {
        let carrier = keys::FactId::Utf8(id.to_owned());
        let row = keys::fact(place, relation, &carrier);
        let manifest = [row.as_slice(), &[4]].concat();
        let pointer = [route.namespace_at_relation(FACT_CONTRIBUTION).as_slice(), &route.partition, &route.world,
            &route.relation, id.as_bytes()].concat();
        let presence = DeriveEntry { kind: EntryKind::Boundary, identity: identity.clone(), key_stamp: None,
            key_instants: vec![], value_instants: vec![], enter_value: 1i64.to_be_bytes().to_vec(),
            leave_value: (-1i64).to_be_bytes().to_vec() };
        let derive = Derive { manifest_prefix: manifest.clone(), levels: vec![DeriveLevel { prefix: manifest, through: None }],
            mode: DeriveMode::Replace { interval: DeriveInterval::fixed(at, i64::MAX),
                entries: present.then_some(presence).into_iter().collect() } };
        admit(request(key, vec![Op::Store(StoreAppend {
            writes: vec![stamped([row.as_slice(), &[2]].concat(), vec![91]),
                stamped(pointer, [&[6][..], &carrier.encode()].concat())],
            bounds: vec![], derives: vec![derive.encode()], window: Window::default(), alternative: None,
        })]))
    };
    let close = |key| admit(request(key, vec![Op::StoreCloses {
        append: StoreAppend { writes: vec![], bounds: vec![], derives: vec![], window: Window::default(), alternative: None },
        closes: vec![StoreClose::Fact(StoreFactClose { logical_fact_id: LogicalFactId::try_from(primary.clone()).unwrap(),
            source: route, routes: vec![route], policy: FactClosePolicy::decode(
                br#"{"hold_window_micros":100,"canonical_label":"public","covering_member_tags":[]}"#).unwrap() })],
    }]));
    let delta = |position, micros| derive::stamped_key(&identity, &StoreStamp { micros, version: position }.encode(),
        derive::DERIVE_ORDINAL_BASE);
    let receipt_effect = |effect: &BranchEffect| matches!(effect, BranchEffect::Write { event, .. }
        if event.image.is_some() && matches!(&event.id, EntityId::Binary(key) if key.starts_with(PRESENCE_RETIRED)));
    let scan = |state: &TransactState, position| {
        let mut pipeline = TransactPipeline::new(state.clone(), position, 1).unwrap();
        pipeline.decide_closure_scan(route, writer, Timestamp(position as i64 * 10)).unwrap().map(|decision| {
            let Decision::Append { record, .. } = decision else { panic!("expected an ordered scan"); };
            let TransactionRecord::Tx(tx) = TransactionRecord::decode(&record).unwrap() else { panic!("expected scan transaction"); };
            tx
        })
    };

    commit(&mut state, 2, &publish(2, 20, &primary, true));
    commit(&mut state, 3, &publish(3, 30, &primary, false));
    commit(&mut state, 4, &publish(4, 40, &neighbor, true));
    let enter = delta(2, 20);
    let leave = delta(3, 30);
    let other_row = delta(4, 40);
    let mut compacted = state.clone();
    let delete = |key| StoreWrite { key, value: None, key_stamp: None, value_stamp: None };
    let base = StoreWrite { key: keys::presence_base(place, relation, "field", ::store::Stamp {
        micros: 20, version: ::store::Version(2),
    }), value: Some(1i64.to_be_bytes().to_vec()), key_stamp: None, value_stamp: None };
    commit(&mut compacted, 5, &admit(store_append(5, 4, vec![], vec![delete(enter.clone()), base.clone()], Window::default())));
    commit(&mut compacted, 6, &close(6));
    assert!(scan(&compacted, 7).is_none());

    let mut certified = state.clone();
    let (key, offset) = keys::pending_place_journal(place);
    let journal = StoreWrite { key, value: Some(Vec::new()), key_stamp: Some(offset), value_stamp: None };
    let marker = StoreWrite { key: PRESENCE_FOLD_REQUEST.to_vec(), value: Some(base.key.clone()), key_stamp: None, value_stamp: None };
    let fold = |writes| admit(store_append(5, 4, vec![], writes, Window::default()));
    assert_eq!(refused(&certified, &fold(vec![marker.clone(), base.clone(), journal.clone()]), 5, 50),
        "rtdb.store/presence-fold");
    let wrong = StoreWrite { value: Some(2i64.to_be_bytes().to_vec()), ..base.clone() };
    assert_eq!(refused(&certified, &fold(vec![marker.clone(), delete(enter.clone()), wrong, journal.clone()]), 5, 50),
        "rtdb.store/presence-fold");
    let prepared = plan(&certified, &fold(vec![marker, delete(enter.clone()), base.clone(), journal]), 5, 50, DEFAULT);
    let TransactionRecord::Tx(tx) = prepared.record() else { panic!("expected an ordered presence fold"); };
    let mut missing_membership = tx.clone();
    missing_membership.effects.retain(|effect| !matches!(effect, BranchEffect::Write { event, .. }
        if matches!(&event.id, EntityId::Binary(key) if key.starts_with(PRESENCE_FOLD_MEMBER))));
    assert!(certified.clone().apply(5, TransactionRecord::Tx(missing_membership)).is_err());
    apply(&mut certified, 5, prepared.record()).unwrap();
    commit(&mut certified, 6, &close(6));
    let folded = scan(&certified, 7).expect("the authenticated base covers the missing delta");
    assert_eq!(address_close::scan::native_completed_count(&folded), Some(2));
    certified.apply(7, TransactionRecord::Tx(folded)).unwrap();
    let view = certified.index().view(MAIN_BRANCH, At::Latest, Layer::Merged, Timestamp(70)).unwrap();
    assert_eq!(view.store_value(&base.key).unwrap(), Some(0i64.to_be_bytes().as_slice()));
    assert!(view.store_value(&leave).unwrap().is_none());
    assert_eq!(view.store_value(&other_row).unwrap(), Some(1i64.to_be_bytes().as_slice()));

    commit(&mut state, 5, &close(5));
    let first = scan(&state, 6).expect("live presence deltas have a terminal scan");
    assert_eq!(address_close::scan::native_completed_count(&first), Some(2));
    assert_eq!(first.effects.iter().filter(|effect| receipt_effect(effect)).count(), 2);
    let mut omitted = first.clone();
    omitted.effects.retain(|effect| !receipt_effect(effect));
    assert!(state.clone().apply(6, TransactionRecord::Tx(omitted)).is_err());

    state.apply(6, TransactionRecord::Tx(first)).unwrap();
    let view = state.index().view(MAIN_BRANCH, At::Latest, Layer::Merged, Timestamp(60)).unwrap();
    assert!(view.store_value(&enter).unwrap().is_none());
    assert!(view.store_value(&leave).unwrap().is_none());
    assert_eq!(view.store_value(&other_row).unwrap(), Some(1i64.to_be_bytes().as_slice()));

    commit(&mut state, 7, &close(7));
    let replay = scan(&state, 8).expect("the next close uses the original receipts");
    assert_eq!(address_close::scan::native_completed_count(&replay), Some(2));
    assert!(!replay.effects.iter().any(receipt_effect));
}

#[test]
fn fact_scan_stops_at_uncertified_contributions_and_keeps_the_serving_fence() {
    use ::store::derive::{self, Derive, DeriveEntry, DeriveInterval, DeriveLevel, DeriveMode, EntryKind};
    use rtdb_index::branches::store::{Projection, StoreRead, closure_fence::{CONTRIBUTION, FACT_CONTRIBUTION, MARKER_PUBLICATION, SCAN_ROUTES}};

    let mut state = TransactState::new(INCARNATION);
    let fence = StoreWriterFence { epoch: 1, writer: Some([3; 16]) };
    let claim = [4; 16];
    let generation = commit(&mut state, 1, &Transact::claim_store_writer(INCARNATION, fence, claim)).basis.position();
    let writer = StoreWriterClaim { fence, generation, claim };
    let admit = |mut command: Transact| {
        command.guards.push(Guard::StoreWriterGeneration { incarnation: INCARNATION, fence, generation, claim });
        command
    };
    let route = ClosureRoute { partition: *b"bijection.public", world: [0; 16], relation: [7; 16] };
    let text = format!("a1_{}", "A".repeat(64));
    let carrier = [&[1][..], text.as_bytes()].concat();
    let row = [route.place_prefix(16).as_slice(), &route.relation, &[0, 1], &carrier, &[0, 1]].concat();
    let event = [row.as_slice(), &[2]].concat();
    let manifest = [row.as_slice(), &[4]].concat();
    let path = [route.place_prefix(17).as_slice(), &[9; 16], &[0, 1], &[3, 0, 1], &carrier, &[0, 1]].concat();
    let source = [route.partition.as_slice(), &route.world, &route.relation].concat();
    let fact_pointer = [route.namespace_at_relation(FACT_CONTRIBUTION).as_slice(), &source, text.as_bytes()].concat();
    let epoch_pointer = [route.namespace_at_relation(CONTRIBUTION).as_slice(), &source, &[8; 32], &0u64.to_be_bytes()].concat();
    let stamped = |mut key: Vec<u8>, value: Vec<u8>| {
        let key_stamp = Some(u32::try_from(key.len()).unwrap());
        key.extend_from_slice(&[0; 24]);
        StoreWrite { key, key_stamp, value_stamp: None, value: Some(value) }
    };
    let put = |key, derives| admit(request(key, vec![Op::Store(StoreAppend {
        // The worker has no dependency on decoding the application event value.
        writes: vec![stamped(event.clone(), vec![91]), stamped(fact_pointer.clone(), carrier.clone()),
            stamped(epoch_pointer.clone(), carrier.clone())],
        bounds: vec![], derives, window: Window::default(), alternative: None,
    })]));
    let marker = Derive {
        manifest_prefix: manifest.clone(), levels: vec![DeriveLevel { prefix: manifest, through: None }],
        mode: DeriveMode::Replace { interval: DeriveInterval::fixed(20, i64::MAX), entries: vec![
            DeriveEntry { kind: EntryKind::Marker, identity: path.clone(), key_stamp: None,
                key_instants: vec![], value_instants: vec![], enter_value: vec![1], leave_value: vec![] },
        ] },
    };
    let original = put(5, vec![marker.encode()]);
    let mut foreign = original.clone();
    let [Op::Store(foreign_append)] = foreign.ops.as_mut_slice() else { panic!("expected a Store publication"); };
    foreign_append.writes[1].key[route.namespace_at_relation(FACT_CONTRIBUTION).len()] ^= 1;
    assert_eq!(refused(&state, &foreign, 2, 20), "rtdb.store/closure-contribution");
    let mut other_carrier = original.clone();
    let [Op::Store(other_append)] = other_carrier.ops.as_mut_slice() else { panic!("expected a Store publication"); };
    other_append.writes[1] = stamped(fact_pointer.clone(), vec![1, b'X']);
    assert_eq!(refused(&state, &other_carrier, 2, 20), "rtdb.store/closure-contribution");
    let mut markerless = state.clone();
    commit(&mut state, 2, &original);

    let close = admit(request(6, vec![Op::StoreCloses {
        append: StoreAppend { writes: vec![], bounds: vec![], derives: vec![], window: Window::default(), alternative: None },
        closes: vec![StoreClose::Fact(StoreFactClose { logical_fact_id: LogicalFactId::try_from(text).unwrap(), source: route,
            routes: vec![route], policy: FactClosePolicy::decode(br#"{"hold_window_micros":100,"canonical_label":"public","covering_member_tags":[]}"#).unwrap() })],
    }]));

    let compact = |key, at, identity: Vec<u8>, enrolled: [u8; 16]| {
        let mut compact = marker.clone();
        let DeriveMode::Replace { interval, entries } = &mut compact.mode else { unreachable!() };
        *interval = DeriveInterval::fixed(at, i64::MAX);
        entries[0].kind = EntryKind::Single { stamped: false };
        entries[0].identity = identity;
        let mut request = put(key, vec![compact.encode()]);
        let [Op::Store(append)] = request.ops.as_mut_slice() else { unreachable!() };
        append.writes[1].value = Some([&[4][..], &carrier, &enrolled].concat());
        request
    };
    let alternative = [route.place_prefix(17).as_slice(), &[9; 16], &[0, 1], &[4, 0, 1], &carrier, &[0, 1]].concat();
    let mut compact_history = markerless.clone();
    commit(&mut compact_history, 2, &compact(20, 20, path.clone(), [9; 16]));
    commit(&mut compact_history, 3, &compact(21, 30, alternative.clone(), [9; 16]));
    commit(&mut compact_history, 4, &compact(22, 40, path.clone(), [9; 16]));
    commit(&mut compact_history, 5, &compact(23, 50, path.clone(), [9; 16]));
    commit(&mut compact_history, 6, &close);
    let mut rewritten = compact_history.clone();
    let rewrite = admit(store_append(24, 6, vec![], vec![StoreWrite {
        key: path.clone(), value: Some(vec![1]), key_stamp: None, value_stamp: None,
    }], Window::default()));
    commit(&mut rewritten, 7, &rewrite);
    let mut scan = TransactPipeline::new(rewritten, 8, 1).unwrap();
    assert!(scan.decide_closure_scan(route, writer, Timestamp(80)).unwrap().is_none());

    let mut scan = TransactPipeline::new(compact_history.clone(), 7, 1).unwrap();
    let Some(Decision::Append { record, .. }) = scan.decide_closure_scan(route, writer, Timestamp(70)).unwrap()
        else { panic!("expected a compact Original marker page"); };
    let TransactionRecord::Tx(scanned) = TransactionRecord::decode(&record).unwrap() else { panic!("expected scan transaction"); };
    assert_eq!(address_close::scan::native_completed_count(&scanned), Some(4));
    assert!(scanned.effects.iter().any(|effect| matches!(effect, BranchEffect::Write { event, .. }
        if event.image.is_none() && event.id == EntityId::Binary(path.clone()))));
    compact_history.apply(7, TransactionRecord::Tx(scanned)).unwrap();
    let compact_view = compact_history.index().view(MAIN_BRANCH, At::Latest, Layer::Merged, Timestamp(70)).unwrap();
    assert!(compact_view.store_value(&path).unwrap().is_none());
    assert!(compact_view.store_value(&alternative).unwrap().is_none());

    let mut wrong_path = markerless.clone();
    commit(&mut wrong_path, 2, &compact(25, 20, path.clone(), [10; 16]));
    commit(&mut wrong_path, 3, &close);
    let mut scan = TransactPipeline::new(wrong_path, 4, 1).unwrap();
    assert!(scan.decide_closure_scan(route, writer, Timestamp(40)).unwrap().is_none());
    let mut incomplete = state.clone();
    commit(&mut incomplete, 3, &put(7, vec![]));
    commit(&mut incomplete, 4, &close);
    let incomplete_head = incomplete.index().head();
    let mut pending = TransactPipeline::new(incomplete, 5, 1).unwrap();
    assert!(pending.decide_closure_scan(route, writer, Timestamp(50)).unwrap().is_none());
    assert_eq!(pending.durable().index().head(), incomplete_head);
    assert_eq!(pending.next_position(), 5);

    let mut timed_state = markerless.clone();
    let mut timed = put(10, vec![marker.encode()]);
    let [Op::Store(append)] = timed.ops.as_mut_slice() else { unreachable!() };
    append.window = Window { not_before: Some(Timestamp(11)), before: Some(Timestamp(40)) };
    let cutoff = TimedJournalCutoff::new(Timestamp(30), [11; 32]).unwrap();
    let mut timed_pipeline = TransactPipeline::new(timed_state.clone(), 2, 1).unwrap();
    let late = timed_pipeline.decide_timed_store(&timed, Timestamp(30), DEFAULT, &claims(), cutoff);
    assert!(matches!(late, Err(error) if error.code == "rtdb.store/timed-append-refused"));
    let Decision::Append { position: 2, record } = timed_pipeline.decide_timed_store(&timed, Timestamp(20), DEFAULT, &claims(), cutoff).unwrap()
        else { panic!("expected a timed marker publication"); };
    let TransactionRecord::Tx(tx) = TransactionRecord::decode(&record).unwrap() else { panic!("expected timed publication"); };
    let marker_prefix = route.namespace_at_relation(MARKER_PUBLICATION);
    let is_marker = |effect: &BranchEffect| matches!(effect, BranchEffect::Write { event, .. }
        if matches!(&event.id, EntityId::Binary(key) if key.starts_with(&marker_prefix)));
    assert_eq!(tx.effects.iter().filter(|effect| is_marker(effect)).count(), 2);
    let mut omitted = tx.clone();
    omitted.effects.retain(|effect| !is_marker(effect));
    assert!(timed_state.clone().apply(2, TransactionRecord::Tx(omitted)).is_err());
    let mut wrong_cutoff = tx.clone();
    wrong_cutoff.timed_store.as_mut().unwrap().before = Timestamp(31);
    assert!(timed_state.clone().apply(2, TransactionRecord::Tx(wrong_cutoff)).is_err());
    let mut at_cutoff = tx.clone();
    at_cutoff.timed_store.as_mut().unwrap().before = Timestamp(20);
    at_cutoff.fingerprint = at_cutoff.timed_store.unwrap().fingerprint(at_cutoff.request.as_ref().unwrap());
    assert!(timed_state.clone().apply(2, TransactionRecord::Tx(at_cutoff)).is_err());
    timed_state.apply(2, TransactionRecord::Tx(tx)).unwrap();
    timed_pipeline.acknowledge(2).unwrap();
    assert_eq!(timed_state.encode_binary_checkpoint().unwrap(), timed_pipeline.durable().encode_binary_checkpoint().unwrap());
    commit(&mut timed_state, 3, &close);
    let mut timed_closure = TransactPipeline::new(timed_state, 4, 1).unwrap();
    let Some(Decision::Append { record, .. }) = timed_closure.decide_closure_scan(route, writer, Timestamp(40)).unwrap()
        else { panic!("expected the timed contribution's Original marker page"); };
    let TransactionRecord::Tx(scanned) = TransactionRecord::decode(&record).unwrap() else { panic!("expected scan transaction"); };
    assert_eq!(address_close::scan::scanned_count(&scanned), 1);
    let timed_path = derive::stamped_key(&path, &StoreStamp { micros: 20, version: 2 }.encode(), derive::DERIVE_ORDINAL_BASE);
    assert!(scanned.effects.iter().any(|effect| matches!(effect, BranchEffect::Write { event, .. }
        if event.image.is_none() && event.id == EntityId::Binary(timed_path.clone()))));

    let mut no_index = marker.clone();
    let DeriveMode::Replace { entries, .. } = &mut no_index.mode else { unreachable!() };
    entries.clear();
    commit(&mut markerless, 2, &put(8, vec![no_index.encode()]));
    commit(&mut markerless, 3, &put(9, vec![no_index.encode()]));
    commit(&mut markerless, 4, &close);
    let mut markerless_pipeline = TransactPipeline::new(markerless.clone(), 5, 1).unwrap();
    let Some(Decision::Append { position: 5, record }) = markerless_pipeline.decide_closure_scan(route, writer, Timestamp(50)).unwrap()
        else { panic!("expected certified zero-marker publications"); };
    let TransactionRecord::Tx(scanned) = TransactionRecord::decode(&record).unwrap() else { panic!("expected scan transaction"); };
    assert_eq!(address_close::scan::scanned_count(&scanned), 2);
    assert!(scanned.effects.iter().all(|effect| matches!(effect, BranchEffect::Write { event, .. }
        if event.image.is_some() || matches!(&event.id, EntityId::Binary(key) if key.starts_with(SCAN_ROUTES)))));
    markerless.apply(5, TransactionRecord::Tx(scanned)).unwrap();
    markerless_pipeline.acknowledge(5).unwrap();
    assert_eq!(markerless.encode_binary_checkpoint().unwrap(), markerless_pipeline.durable().encode_binary_checkpoint().unwrap());

    let mut history = state.clone();
    commit(&mut history, 3, &put(8, vec![marker.encode()]));
    let mut changed = marker.clone();
    let DeriveMode::Replace { entries, .. } = &mut changed.mode else { unreachable!() };
    let later_path = [route.place_prefix(17).as_slice(), &[9; 16], &[0, 1], &[4, 0, 1], &carrier, &[0, 1]].concat();
    entries[0].identity = later_path.clone();
    commit(&mut history, 4, &put(9, vec![changed.encode()]));
    commit(&mut history, 5, &close);
    let mut history_pipeline = TransactPipeline::new(history.clone(), 6, 1).unwrap();
    let Some(Decision::Append { position: 6, record }) = history_pipeline.decide_closure_scan(route, writer, Timestamp(60)).unwrap()
        else { panic!("expected the complete original marker history"); };
    let TransactionRecord::Tx(scanned) = TransactionRecord::decode(&record).unwrap() else { panic!("expected scan transaction"); };
    assert_eq!(address_close::scan::scanned_count(&scanned), 3);
    let changed_stamp = StoreStamp { micros: 40, version: 4 }.encode();
    let expected = BTreeSet::from([
        derive::stamped_key(&path, &StoreStamp { micros: 20, version: 2 }.encode(), derive::DERIVE_ORDINAL_BASE),
        derive::stamped_key(&path, &changed_stamp, derive::DERIVE_ORDINAL_BASE),
        derive::stamped_key(&later_path, &changed_stamp, derive::DERIVE_ORDINAL_BASE + 1),
    ]);
    let retired: BTreeSet<Vec<u8>> = scanned.effects.iter().filter_map(|effect| match effect {
        BranchEffect::Write { event, .. } if event.image.is_none() => match &event.id {
            EntityId::Binary(key) if !key.starts_with(SCAN_ROUTES) => Some(key.clone()),
            _ => None,
        },
        _ => None,
    }).collect();
    assert_eq!(retired, expected);
    history.apply(6, TransactionRecord::Tx(scanned)).unwrap();
    history_pipeline.acknowledge(6).unwrap();
    assert_eq!(history.encode_binary_checkpoint().unwrap(), history_pipeline.durable().encode_binary_checkpoint().unwrap());

    commit(&mut state, 3, &close);
    let mut pipeline = TransactPipeline::new(state.clone(), 4, 1).unwrap();
    let Some(Decision::Append { position: 4, record }) = pipeline.decide_closure_scan(route, writer, Timestamp(40)).unwrap()
        else { panic!("expected a complete original marker page"); };
    let actual = derive::stamped_key(&path, &StoreStamp { micros: 20, version: 2 }.encode(), derive::DERIVE_ORDINAL_BASE);
    let TransactionRecord::Tx(scanned) = TransactionRecord::decode(&record).unwrap() else { panic!("expected scan transaction"); };
    assert_eq!(address_close::scan::scanned_count(&scanned), 1);
    assert!(scanned.effects.iter().any(|effect| matches!(effect, BranchEffect::Write { event, .. }
        if event.image.is_none() && event.id == EntityId::Binary(actual.clone()))));
    state.apply(4, TransactionRecord::Tx(scanned)).unwrap();
    pipeline.acknowledge(4).unwrap();
    assert_eq!(state.encode_binary_checkpoint().unwrap(), pipeline.durable().encode_binary_checkpoint().unwrap());
    let read = StoreRead { range: KeyRange { start: actual.clone(), end: Some([actual.as_slice(), &[0]].concat()) },
        after: None, reverse: false, limit: 1, projection: Projection::Values, filter: None };
    let at = state.index().head().system_time;
    let view = state.index().view(MAIN_BRANCH, At::Latest, Layer::Merged, at).unwrap();
    assert!(view.store_value(&actual).unwrap().is_none());
    assert_eq!(view.store_page(&read).unwrap_err().code, "rtdb.store/derivative-building");
    let retained = state.index().view(MAIN_BRANCH, At::Exactly(basis(2)), Layer::Merged, at).unwrap();
    assert_eq!(retained.store_value(&actual).unwrap(), Some(&[1][..]));
    assert_eq!(retained.store_page(&read).unwrap_err().code, "rtdb.store/derivative-building");
}

#[test]
fn logical_writer_handoff_orders_vacancy_and_an_exact_successor() {
    let mut state = TransactState::new(INCARNATION);
    let first = StoreWriterHandoff { operation: [1; 16], predecessor: None, successor: Some([3; 16]) };
    let release = StoreWriterHandoff { operation: [2; 16], predecessor: Some(first.operation), successor: None };
    let successor = StoreWriterHandoff { operation: [3; 16], predecessor: Some(release.operation), successor: Some([4; 16]) };
    let handoff = |order| Transact::handoff_store_writer(INCARNATION, order);
    let claim = |epoch, writer| Transact::claim_store_writer(
        INCARNATION, StoreWriterFence { epoch, writer: Some(writer) }, [9; 16],
    );
    let stale = "rtdb.store/stale-writer";
    assert!(matches!(commit(&mut state, 1, &handoff(first)).outcome, Outcome::StoreWriterClosed { epoch: 1, previous: None, .. }));
    assert_eq!(refused(&state, &claim(1, [4; 16]), 2, 20), stale);
    let claimed = commit(&mut state, 2, &claim(1, [3; 16]));
    let outcome = commit(&mut state, 3, &handoff(release));
    assert_eq!(outcome.outcome, Outcome::StoreWriterClosed {
        epoch: 2,
        final_cut: BranchCut { basis: claimed.basis, system_time: claimed.system_time },
        previous: Some(StoreWriterClaim {
            fence: StoreWriterFence { epoch: 1, writer: first.successor },
            generation: claimed.basis.position(),
            claim: [9; 16],
        }),
    });
    assert_eq!(refused(&state, &claim(2, [4; 16]), 4, 40), stale);
    assert_eq!(refused(&state, &handoff(StoreWriterHandoff { predecessor: None, ..successor }), 4, 40), stale);
    assert_eq!(refused(&state, &Transact::set_store_writer(INCARNATION, StoreWriterFence { epoch: 99, writer: None }), 4, 40), stale);
    assert!(matches!(commit(&mut state, 4, &handoff(successor)).outcome, Outcome::StoreWriterClosed { epoch: 3, previous: None, .. }));
    assert_eq!(refused(&state, &claim(3, [3; 16]), 5, 50), stale);
    assert_eq!(commit(&mut state, 5, &claim(3, [4; 16])).outcome, Outcome::Then);

    let encoded = state.encode_binary_checkpoint().unwrap();
    let seed = state.pipeline_seed().unwrap();
    assert_eq!(seed.encode_binary_checkpoint().unwrap(), encoded);
    let state = TransactState::decode_binary_checkpoint(&encoded, state.index().head()).unwrap();
    let Resolution::Answer(retried) = state.resolve(&handoff(release), 6, Timestamp(60), DEFAULT, &claims()).unwrap()
        else { panic!("expected the original writer release receipt"); };
    assert_eq!(retried.basis, outcome.basis);
    assert_eq!(retried.outcome, outcome.outcome);
    assert_eq!(state.store_writer_handoff_receipt(release).unwrap_err().code, stale);
    assert!(matches!(state.store_writer_handoff_receipt(successor).unwrap().outcome,
        Outcome::StoreWriterClosed { epoch: 3, previous: None, .. }));
    assert_eq!(refused(&state, &handoff(StoreWriterHandoff { successor: Some([9; 16]), ..release }), 6, 60),
        "rtdb.store/writer-handoff-operation");
}

#[test]
fn a_closed_writer_cut_pages_every_predecessor_hold_at_its_final_version() {
    use rtdb_index::branches::store::{Projection, StoreRead};

    let mut state = TransactState::new(INCARNATION);
    let original = StoreWriterFence { epoch: 1, writer: Some([3; 16]) };
    let successor = StoreWriterFence { epoch: 2, writer: Some([4; 16]) };
    let guard = |fence: StoreWriterFence, generation| Guard::StoreWriterGeneration {
        incarnation: INCARNATION, fence, generation, claim: fence.writer.unwrap(),
    };
    let key = |n| [b"private-guest-acceptance/v1/".as_slice(), &[n; 32]].concat();
    let write = |n, value| StoreWrite { key: key(n), value, key_stamp: None, value_stamp: None };
    let append = |request_id, writes, guard| {
        let mut request = store_append(request_id, 0, Vec::new(), writes, Window::default());
        request.guards.push(guard);
        request
    };
    let claim = |fence: StoreWriterFence| Transact::claim_store_writer(INCARNATION, fence, fence.writer.unwrap());
    commit(&mut state, 1, &claim(original));
    let first = append(1, vec![write(1, Some(vec![1])), write(2, Some(vec![2]))], guard(original, 1));
    let second = append(2, vec![write(3, Some(vec![3])), write(2, None)], guard(original, 1));
    let first_prepared = plan(&state, &first, 2, 20, DEFAULT);
    let first_receipt = apply(&mut state, 2, first_prepared.record()).unwrap();
    let second_prepared = plan(&state, &second, 3, 20, DEFAULT);
    let second_receipt = apply(&mut state, 3, second_prepared.record()).unwrap();
    assert_eq!(first_receipt.store_reading, second_receipt.store_reading);
    let close = Transact::set_store_writer(INCARNATION, StoreWriterFence { epoch: 2, writer: None });
    let closed = commit(&mut state, 4, &close);
    let Outcome::StoreWriterClosed { final_cut, .. } = closed.outcome else { panic!("expected a writer close"); };
    assert_eq!(final_cut.basis, second_receipt.basis);
    assert_eq!(final_cut.system_time, second_receipt.system_time);
    let late = append(3, vec![write(4, Some(vec![4]))], guard(original, 1));
    assert_eq!(refused(&state, &late, 5, 50), "rtdb.store/stale-writer");
    commit(&mut state, 5, &claim(successor));
    commit(&mut state, 6, &append(4, vec![write(1, None), write(5, Some(vec![5]))], guard(successor, 5)));

    let retained = state.index().view(MAIN_BRANCH, At::Exactly(final_cut.basis), Layer::Merged, Timestamp(60)).unwrap();
    let read = StoreRead {
        range: KeyRange { start: b"private-guest-acceptance/v1/".to_vec(), end: Some(b"private-guest-acceptance/v10".to_vec()) },
        after: None, limit: 1, projection: Projection::Values, filter: None, reverse: false,
    };
    let first_page = retained.store_page(&read).unwrap();
    assert_eq!(first_page.cut, final_cut);
    assert_eq!(first_page.entries.len(), 1);
    assert_eq!(first_page.entries[0].key, key(1));
    assert_eq!(first_page.entries[0].written, first_receipt.basis);
    assert_eq!(first_page.resume, Some(key(1)));
    let last_page = retained.store_page(&StoreRead { after: first_page.resume, ..read }).unwrap();
    assert_eq!(last_page.cut, final_cut);
    assert_eq!(last_page.entries.len(), 1);
    assert_eq!(last_page.entries[0].key, key(3));
    assert_eq!(last_page.entries[0].written, second_receipt.basis);
    assert!(last_page.resume.is_none());
}

#[test]
fn a_store_writer_close_orders_against_appends_and_survives_checkpoint_restore() {
    let mut state = TransactState::new(INCARNATION);
    let first = StoreWriterFence { epoch: 1, writer: Some([3; 16]) };
    let closed = StoreWriterFence { epoch: 2, writer: None };
    let second = StoreWriterFence { epoch: 2, writer: Some([4; 16]) };
    let write = StoreWrite { key: b"k".to_vec(), value: Some(vec![1]), key_stamp: None, value_stamp: None };
    let append = |key, fence: Option<(StoreWriterFence, u64)>| {
        let mut request = store_append(key, 0, Vec::new(), vec![write.clone()], Window::default());
        if let Some((fence, generation)) = fence {
            request.guards.push(Guard::StoreWriterGeneration { incarnation: INCARNATION, fence, generation, claim: fence.writer.unwrap() });
        }
        request
    };
    let claim = |fence: StoreWriterFence| match fence.writer {
        Some(writer) => Transact::claim_store_writer(INCARNATION, fence, writer),
        None => Transact::set_store_writer(INCARNATION, fence),
    };
    let stale = "rtdb.store/stale-writer";
    assert_eq!(commit(&mut state, 1, &claim(first)).outcome, Outcome::Then);
    assert_eq!(refused(&state, &append(1, None), 2, 20), stale);
    let applied = commit(&mut state, 2, &append(2, Some((first, 1))));
    let closed_at = commit(&mut state, 3, &claim(closed));
    let expected = Outcome::StoreWriterClosed {
        epoch: 2, final_cut: BranchCut { basis: applied.basis, system_time: applied.system_time },
        previous: Some(StoreWriterClaim { fence: first, generation: 1, claim: first.writer.unwrap() }),
    };
    assert_eq!(closed_at.outcome, expected);
    assert_eq!(refused(&state, &append(3, Some((first, 1))), 4, 40), stale);
    assert_eq!(refused(&state, &append(3, Some((second, 4))), 4, 40), stale);
    let Resolution::Answer(retry) = state.resolve(&claim(closed), 4, Timestamp(40), DEFAULT, &claims()).unwrap()
        else { panic!("expected the current fence to replay"); };
    assert_eq!(retry.basis, closed_at.basis);
    let Resolution::Answer(retry) = state.resolve(&append(2, Some((first, 1))), 4, Timestamp(40), DEFAULT, &claims()).unwrap()
        else { panic!("expected the already committed append to replay"); };
    assert_eq!(retry.basis, applied.basis);

    let cut = state.index().head();
    let mut state = TransactState::decode_binary_checkpoint(&state.encode_binary_checkpoint().unwrap(), cut).unwrap();
    let Resolution::Answer(retry) = state.resolve(&claim(closed), 4, Timestamp(40), DEFAULT, &claims()).unwrap()
        else { panic!("expected the same close receipt after checkpoint"); };
    assert_eq!(retry.outcome, expected);
    assert_eq!(retry.basis, closed_at.basis);
    assert_eq!(refused(&state, &append(3, None), 4, 40), stale);
    assert_eq!(commit(&mut state, 4, &claim(second)).outcome, Outcome::Then);
    assert_eq!(refused(&state, &claim(closed), 5, 50), stale);
    assert_eq!(refused(&state, &claim(first), 5, 50), stale);
    assert_eq!(refused(&state, &claim(StoreWriterFence { writer: Some([5; 16]), ..second }), 5, 50), stale);
    assert_eq!(commit(&mut state, 5, &append(3, Some((second, 4)))).outcome, Outcome::Then);

    let historical = TransactState::decode_checkpoint(&state.encode_checkpoint_at(cut.basis).unwrap(), cut).unwrap();
    assert_eq!(refused(&historical, &append(4, Some((second, 4))), 4, 40), stale);
    state.restore_in([9; 16]).unwrap();
    assert_eq!(refused(&state, &append(4, Some((second, 4))), 6, 60), stale);
    assert_eq!(refused(&state, &append(4, None), 6, 60), stale);
    assert_eq!(commit(&mut state, 6, &Transact::claim_store_writer([9; 16], second, [6; 16])).outcome, Outcome::Then);
}

#[test]
fn a_new_claim_fences_the_previous_generation_of_the_same_placement() {
    let mut state = TransactState::new(INCARNATION);
    let fence = StoreWriterFence { epoch: 1, writer: Some([3; 16]) };
    let claim = |attempt| Transact::claim_store_writer(INCARNATION, fence, [attempt; 16]);
    let first = commit(&mut state, 1, &claim(1));
    let Resolution::Answer(retry) = state.resolve(&claim(1), 2, Timestamp(20), DEFAULT, &claims()).unwrap()
        else { panic!("expected a replay of this claim attempt"); };
    assert_eq!(first.basis, retry.basis);
    let second = commit(&mut state, 2, &claim(2));
    assert!(second.basis > first.basis);
    let cut = state.index().head();
    let state = TransactState::decode_binary_checkpoint(&state.encode_binary_checkpoint().unwrap(), cut).unwrap();
    assert_eq!(refused(&state, &claim(1), 3, 30), "rtdb.store/stale-writer");
    let append = |generation, claim| {
        let mut request = store_append(3, 0, Vec::new(), Vec::new(), Window::default());
        request.guards.push(Guard::StoreWriterGeneration { incarnation: INCARNATION, fence, generation, claim });
        request
    };
    assert_eq!(refused(&state, &append(first.basis.position(), [1; 16]), 3, 30), "rtdb.store/stale-writer");
    assert_eq!(refused(&state, &append(second.basis.position(), [1; 16]), 3, 30), "rtdb.store/stale-writer");
    plan(&state, &append(second.basis.position(), [2; 16]), 3, 30, DEFAULT);
}

#[test]
fn a_successor_claim_records_its_sample_after_the_inherited_reading() {
    let mut state = TransactState::new(INCARNATION);
    let fence = StoreWriterFence { epoch: 1, writer: Some([3; 16]) };
    let mut claim = Transact::claim_store_writer(INCARNATION, fence, [4; 16]);
    claim.window.not_before = Some(Timestamp(101));
    assert_eq!(refused(&state, &claim, 1, 100), "rtdb.tx/system-time");
    let accepted = plan(&state, &claim, 1, 101, DEFAULT);
    let receipt = apply(&mut state, 1, accepted.record()).unwrap();
    assert_eq!(receipt.store_reading, Some(Timestamp(101)));
    assert_eq!(state.index().last_store_reading(), Some(Timestamp(101)));
}

#[test]
fn a_replayed_store_put_preserves_its_bytes_at_the_original_written_cut() {
    use rtdb_index::branches::store::{Projection, StoreEntry, StoreRead};

    let mut state = TransactState::new(INCARNATION);
    let key = b"\0\x01r/once".to_vec();
    let write = StoreWrite { key: key.clone(), value: Some(vec![0; 16]), key_stamp: None, value_stamp: Some(0) };
    let request = store_append(1, 0, Vec::new(), vec![write.clone()], Window::default());
    let record = plan(&state, &request, 1, 100, DEFAULT);
    let first = apply(&mut state, 1, record.record()).unwrap();
    let cut = state.index().head();
    let checkpoint = state.encode_binary_checkpoint().unwrap();
    let mut reopened = TransactState::decode_binary_checkpoint(&checkpoint, cut).unwrap();
    let request = store_append(2, 1, Vec::new(), vec![write], Window::default());
    let record = plan(&reopened, &request, 2, 100, DEFAULT);
    let later = apply(&mut reopened, 2, record.record()).unwrap();
    assert_eq!(first.store_reading, later.store_reading);
    assert_ne!(first.basis, later.basis);

    let read = StoreRead {
        range: KeyRange { start: key.clone(), end: Some([key.as_slice(), &[0u8]].concat()) },
        after: None, limit: 1, projection: Projection::Values, filter: None, reverse: false,
    };
    for receipt in [first, later] {
        let at = At::Exactly(receipt.basis);
        let page = reopened.index().view(MAIN_BRANCH, at, Layer::Merged, Timestamp(101)).unwrap().store_page(&read).unwrap();
        let stamp = StoreStamp { micros: 100, version: receipt.basis.position() }.encode();
        assert_eq!(page.entries, vec![StoreEntry {
            key: key.clone(), value: Some(stamp.to_vec()), written: receipt.basis,
        }]);
    }
}

#[test]
fn a_store_append_judges_the_sample_independently_of_system_time() {
    use rtdb_index::branches::store::{Projection, StoreRead};
    let mut state = TransactState::new(INCARNATION);
    let partition = vec![0u8, 1, b'p'];
    let stamped = StoreWrite {
        key: [partition.as_slice(), b"e", &[0; 16]].concat(), value: Some(vec![0; 16]), key_stamp: Some(4), value_stamp: Some(0),
    };
    let other = StoreWrite { key: [partition.as_slice(), b"o"].concat(), value: Some(b"v".to_vec()), key_stamp: None, value_stamp: None };
    let everything = KeyRange { start: partition.clone(), end: None };

    // Committed at its own sample; both placeholders hold the stamp.
    let committed = plan(&state, &store_append(1, 0, Vec::new(), vec![stamped.clone()], Window::default()), 1, 100, DEFAULT);
    let receipt = apply(&mut state, 1, committed.record()).unwrap();
    assert_eq!((receipt.basis, receipt.system_time, receipt.outcome), (basis(1), Timestamp(100), Outcome::Then));
    let stamp = StoreStamp { micros: 100, version: 1 }.encode();
    let read = StoreRead { range: everything.clone(), after: None, limit: 10, projection: Projection::Values, filter: None, reverse: false };
    let page = state.index().view(MAIN_BRANCH, At::Latest, Layer::Merged, Timestamp(100)).unwrap().store_page(&read).unwrap();
    assert_eq!(page.entries.len(), 1);
    assert_eq!(&page.entries[0].key[4..], stamp.as_slice());
    assert_eq!(page.entries[0].value.as_deref(), Some(stamp.as_slice()));

    let window = Window { not_before: Some(Timestamp(100)), before: Some(Timestamp(101)) };
    let request = store_append(2, 1, Vec::new(), vec![stamped.clone()], window);
    assert_eq!(refused(&state, &request, 2, 99), "rtdb.tx/system-time");
    let tied = plan(&state, &request, 2, 100, DEFAULT);
    let receipt = apply(&mut state, 2, tied.record()).unwrap();
    assert_eq!((receipt.basis, receipt.system_time, receipt.store_reading), (basis(2), Timestamp(101), Some(Timestamp(100))));
    let page = state.index().view(MAIN_BRANCH, At::Latest, Layer::Merged, Timestamp(101)).unwrap().store_page(&read).unwrap();
    let tied_stamp = StoreStamp { micros: 100, version: 2 }.encode();
    assert_eq!(&page.entries[1].key[4..], tied_stamp.as_slice());
    assert_eq!(page.entries[1].value.as_deref(), Some(tied_stamp.as_slice()));
    // Outside the window nothing is decided.
    let closed = Window { not_before: None, before: Some(Timestamp(150)) };
    let unopened = Window { not_before: Some(Timestamp(300)), before: None };
    assert_eq!(refused(&state, &store_append(3, 2, Vec::new(), vec![other.clone()], closed), 3, 200), STORE_OUTSIDE_LATE);
    assert_eq!(refused(&state, &store_append(4, 2, Vec::new(), vec![other.clone()], unopened), 3, 200), STORE_OUTSIDE_EARLY);
    // A misplaced placeholder is the request's error.
    let inside = StoreWrite { key_stamp: Some(1), ..stamped.clone() };
    assert_eq!(refused(&state, &store_append(5, 2, Vec::new(), vec![inside], Window::default()), 3, 200), "rtdb.store/invalid-stamp-placeholder");

    // The reads are judged before the window: a conflict is recorded.
    let conflicting = plan(&state, &store_append(6, 0, vec![everything.clone()], vec![other.clone()], closed), 3, 200, DEFAULT);
    let receipt = apply(&mut state, 3, conflicting.record()).unwrap();
    assert_eq!(receipt.outcome, Outcome::Otherwise { failed: vec![0] });
    // A write-free append validates through its own record, which writes nothing.
    let validated = plan(&state, &store_append(7, 3, vec![everything], Vec::new(), Window::default()), 4, 300, DEFAULT);
    let receipt = apply(&mut state, 4, validated.record()).unwrap();
    assert_eq!((receipt.basis, receipt.outcome), (basis(4), Outcome::Then));
}

#[test]
fn store_append_requires_an_exact_basis_at_the_inclusive_floor() {
    let mut state = TransactState::new(INCARNATION);
    commit(&mut state, 1, &store_append(1, 0, Vec::new(), Vec::new(), Window::default()));
    commit(&mut state, 2, &store_append(2, 1, Vec::new(), Vec::new(), Window::default()));
    let mut index = state.index().clone();
    index.reclaim_store_history(2);
    state.replace_applied_index(index).unwrap();

    let mut request = store_append(3, 2, Vec::new(), vec![StoreWrite {
        key: b"lease".to_vec(), value: Some(vec![1]), key_stamp: None, value_stamp: None,
    }], Window::default());
    request.guards = vec![Guard::RetainedStoreBasis { basis: basis(1) }];
    assert_eq!(refused(&state, &request, 3, 30), "rtdb/cursor-expired");
    request.guards = vec![Guard::RetainedStoreBasis { basis: basis(2) }];
    assert_eq!(commit(&mut state, 3, &request).outcome, Outcome::Then);
}

#[test]
fn a_store_append_follows_a_classic_head_stamped_past_its_clock() {
    let mut state = TransactState::new(INCARNATION);
    let write = |n: u8| StoreWrite { key: vec![0, 1, b'p', n], value: Some(vec![n]), key_stamp: None, value_stamp: None };
    let classic = |state: &mut TransactState, position: u64, time: i64| {
        let mut index = state.index().clone();
        index.advance_classic(BranchCut { basis: basis(position), system_time: Timestamp(time) }).unwrap();
        state.replace_applied_index(index).unwrap();
    };
    // A classic transaction that stepped one tick past its predecessor at 100.
    classic(&mut state, 1, 101);
    let first = plan(&state, &store_append(1, 0, Vec::new(), vec![write(1)], Window::default()), 2, 100, DEFAULT);
    let receipt = apply(&mut state, 2, first.record()).unwrap();
    assert_eq!((receipt.basis, receipt.system_time, receipt.outcome), (basis(2), Timestamp(102), Outcome::Then));
    // A classic transaction at a supplied time far ahead of the clock, then a write-free append and a commit.
    classic(&mut state, 3, 5_000);
    let validated = plan(&state, &store_append(2, 3, vec![KeyRange { start: vec![0, 1, b'p'], end: None }], Vec::new(), Window::default()), 4, 200, DEFAULT);
    let receipt = apply(&mut state, 4, validated.record()).unwrap();
    assert_eq!((receipt.basis, receipt.system_time, receipt.outcome), (basis(4), Timestamp(5_001), Outcome::Then));
    let committed = plan(&state, &store_append(3, 0, Vec::new(), vec![write(3)], Window::default()), 5, 201, DEFAULT);
    let receipt = apply(&mut state, 5, committed.record()).unwrap();
    assert_eq!((receipt.basis, receipt.system_time, receipt.outcome), (basis(5), Timestamp(5_002), Outcome::Then));
    assert_eq!(receipt.store_reading, Some(Timestamp(201)));

    let checkpoint = state.encode_checkpoint().unwrap();
    let recovered = TransactState::decode_checkpoint(&checkpoint, state.index().head()).unwrap();
    assert_eq!(recovered.index().last_store_reading(), Some(Timestamp(201)));
    let closed = Window { not_before: None, before: Some(Timestamp(201)) };
    let request = store_append(4, 0, Vec::new(), vec![write(4)], closed);
    assert_eq!(refused(&recovered, &request, 6, 200), "rtdb.tx/system-time");
    assert_eq!(refused(&recovered, &request, 6, 201), STORE_OUTSIDE_LATE);
}

/// The SHA-256 of Bijection's `crates/fact_store/src/persistence/judge.rs`.
/// Bijection's `fact_store` pins the same digest of its own copy
/// (`persistence::tests::the_store_judge_matches_rtdbs_vendored_copy`), so a
/// change on either side alone fails a test. Change the judge in Bijection,
/// copy it to `vendor/bijection-store-judge/src/judge.rs` and update both pins
/// in the paired commits.
const BIJECTION_STORE_JUDGE_SHA256: &str = "5010d6fb02ae6aaff5ae37417ed816d2cc09b0f3dd5973ab127754e3b6ea92e3";

#[test]
fn the_vendored_store_judge_is_bijections_pinned_copy() {
    use sha2::{Digest, Sha256};
    let source = include_bytes!("../../../../vendor/bijection-store-judge/src/judge.rs");
    let digest = Sha256::digest(source).iter().map(|byte| format!("{byte:02x}")).collect::<String>();
    assert_eq!(digest, BIJECTION_STORE_JUDGE_SHA256, "vendor/bijection-store-judge drifted from Bijection's judge.rs");
}

#[test]
fn a_store_derive_diffs_retires_and_purges_atomically() {
    use ::store::derive::{Derive, DeriveEntry, DeriveInterval, DeriveLevel, DeriveMode, EntryKind};
    use rtdb_index::branches::store::{Projection, StoreRead};
    let mut state = TransactState::new(INCARNATION);
    // Bijection's stored key: `partition ‖ family ‖ segment(world) ‖ …`, the
    // manifest in the Row family (16), its markers in the Index family (17).
    let place = |family: u8, inner: &[u8]| {
        let world: Vec<u8> = [0u8; 16].iter().flat_map(|_| [0u8, 0xff]).chain([0u8, 1]).collect();
        [vec![0u8, 1, b'p', family], world, inner.to_vec()].concat()
    };
    let manifest_prefix = place(16, b"row1\x04");
    let idx_a = place(17, b"idx/a");
    let idx_b = place(17, b"idx/b");
    let level = vec![DeriveLevel { prefix: manifest_prefix.clone(), through: None }];
    let marker = |id: &Vec<u8>| DeriveEntry {
        kind: EntryKind::Marker,
        identity: id.clone(),
        key_stamp: None,
        key_instants: Vec::new(),
        value_instants: Vec::new(),
        enter_value: vec![1],
        leave_value: Vec::new(),
    };
    let make = |key: u8, since: u64, reads: Vec<KeyRange>, derive: Derive| Transact {
        key: vec![key; 16],
        require: Vec::new(),
        window: Window::default(),
        guards: reads.into_iter().map(|range| Guard::Unwritten { range, since: basis(since) }).collect(),
        ops: vec![Op::Store(StoreAppend { alternative: None, writes: Vec::new(), bounds: Vec::new(), derives: vec![derive.encode()], window: Window::default() })],
        otherwise: Vec::new(),
        requires: Vec::new(),
        custody_request_digest: None,
        request_memory: None,
    };
    let d_a = Derive {
        manifest_prefix: manifest_prefix.clone(),
        levels: level.clone(),
        mode: DeriveMode::Replace { interval: DeriveInterval::from_stamp(i64::MAX), entries: vec![marker(&idx_a)] },
    };
    let d_b = Derive {
        manifest_prefix: manifest_prefix.clone(),
        levels: level,
        mode: DeriveMode::Replace { interval: DeriveInterval::from_stamp(i64::MAX), entries: vec![marker(&idx_b)] },
    };
    let d_purge = Derive { manifest_prefix: manifest_prefix.clone(), levels: Vec::new(), mode: DeriveMode::Purge { bases: Vec::new() } };

    // 1. Enter idx_a.
    let c1 = plan(&state, &make(1, 0, Vec::new(), d_a.clone()), 1, 100, DEFAULT);
    apply(&mut state, 1, c1.record()).unwrap();
    // 2. Identical re-put writes no new key in idx_a; reader of idx_a since 1 validates.
    let c2 = plan(&state, &make(2, 1, Vec::new(), d_a), 2, 200, DEFAULT);
    apply(&mut state, 2, c2.record()).unwrap();
    let range_a = KeyRange { start: idx_a.clone(), end: Some([idx_a[..idx_a.len() - 1].to_vec(), vec![b'b']].concat()) };
    let val = plan(&state, &store_append(3, 1, vec![range_a.clone()], Vec::new(), Window::default()), 3, 300, DEFAULT);
    assert_eq!(apply(&mut state, 3, val.record()).unwrap().outcome, Outcome::Then);
    // 3. Move to idx_b writes leave in idx_a; reader of idx_a since 2 conflicts.
    let c4 = plan(&state, &make(4, 3, Vec::new(), d_b), 4, 400, DEFAULT);
    apply(&mut state, 4, c4.record()).unwrap();
    let stale = plan(&state, &store_append(5, 2, vec![range_a.clone()], Vec::new(), Window::default()), 5, 500, DEFAULT);
    assert_eq!(apply(&mut state, 5, stale.record()).unwrap().outcome, Outcome::Otherwise { failed: vec![0] });
    // 4. Purge deletes all markers and manifests.
    let c6 = plan(&state, &make(6, 5, Vec::new(), d_purge), 6, 600, DEFAULT);
    apply(&mut state, 6, c6.record()).unwrap();
    let read_a = StoreRead { range: range_a, after: None, limit: 16, projection: Projection::Keys, filter: None, reverse: false };
    assert!(state.index().view(MAIN_BRANCH, At::Latest, Layer::Merged, Timestamp(600)).unwrap().store_page(&read_a).unwrap().entries.is_empty());
}

#[test]
fn a_store_derive_claim_is_judged_on_its_filled_key_at_ordering() {
    use ::store::derive::{Derive, DeriveEntry, DeriveInterval, DeriveLevel, DeriveMode, EntryKind, KeyInstant};
    let mut state = TransactState::new(INCARNATION);
    let place = |family: u8, inner: &[u8]| {
        let world: Vec<u8> = [0u8; 16].iter().flat_map(|_| [0u8, 0xff]).chain([0u8, 1]).collect();
        [vec![0u8, 1, b'p', family], world, inner.to_vec()].concat()
    };
    // A claim of the stamp's micros plus 7: eight zero bytes the resolver
    // fills, then a fixed claim of the value it filled to.
    let template = [place(32, b"claim/"), vec![0; 8]].concat();
    let offset = u32::try_from(template.len() - 8).unwrap();
    let claim = |row: &[u8], identity: Vec<u8>, key_instants: Vec<KeyInstant>| {
        let manifest_prefix = place(16, row);
        Derive {
            levels: vec![DeriveLevel { prefix: manifest_prefix.clone(), through: None }],
            manifest_prefix,
            mode: DeriveMode::Replace {
                interval: DeriveInterval::from_stamp(i64::MAX),
                entries: vec![DeriveEntry {
                    kind: EntryKind::Claim,
                    identity,
                    key_stamp: None,
                    key_instants,
                    value_instants: Vec::new(),
                    enter_value: 1i64.to_be_bytes().to_vec(),
                    leave_value: (-1i64).to_be_bytes().to_vec(),
                }],
            },
        }
    };
    let make = |key: u8, derive: Derive| Transact {
        key: vec![key; 16],
        require: Vec::new(),
        window: Window::default(),
        guards: Vec::new(),
        ops: vec![Op::Store(StoreAppend { alternative: None, writes: Vec::new(), bounds: Vec::new(), derives: vec![derive.encode()], window: Window::default() })],
        otherwise: Vec::new(),
        requires: Vec::new(),
        custody_request_digest: None,
        request_memory: None,
    };
    let first = plan(&state, &make(1, claim(b"row1\x04", template.clone(), vec![KeyInstant { offset, escapes: 0, plus_micros: 7 }])), 1, 100, DEFAULT);
    assert_eq!(apply(&mut state, 1, first.record()).unwrap().outcome, Outcome::Then);
    let filled = [place(32, b"claim/"), ((107u64) ^ (1 << 63)).to_be_bytes().to_vec()].concat();
    let second = plan(&state, &make(2, claim(b"row2\x04", filled.clone(), Vec::new())), 2, 200, DEFAULT);
    match apply(&mut state, 2, second.record()).unwrap().outcome {
        Outcome::Refused { error } => {
            assert_eq!(error.code, STORE_CLAIM);
            assert_eq!(error.context.get("derive").and_then(|value| value.as_u64()), Some(0));
        },
        other => panic!("a second claimant of the filled value is refused, got {other:?}"),
    }
    let other = [place(32, b"claim/"), ((108u64) ^ (1 << 63)).to_be_bytes().to_vec()].concat();
    let third = plan(&state, &make(3, claim(b"row3\x04", other, Vec::new())), 3, 300, DEFAULT);
    assert_eq!(apply(&mut state, 3, third.record()).unwrap().outcome, Outcome::Then);
}

#[test]
fn a_store_derive_close_removes_a_claim_at_ordering() {
    use ::store::derive::{Derive, DeriveEntry, DeriveInterval, DeriveLevel, DeriveMode, EntryKind};
    let mut state = TransactState::new(INCARNATION);
    let place = |family: u8, inner: &[u8]| {
        let world: Vec<u8> = [0u8; 16].iter().flat_map(|_| [0u8, 0xff]).chain([0u8, 1]).collect();
        [vec![0u8, 1, b'p', family], world, inner.to_vec()].concat()
    };
    let value = place(32, b"claim/x");
    let derive = |row: &[u8], mode: DeriveMode| {
        let manifest_prefix = place(16, row);
        Derive { levels: vec![DeriveLevel { prefix: manifest_prefix.clone(), through: None }], manifest_prefix, mode }
    };
    let claim = |row: &[u8]| derive(row, DeriveMode::Replace {
        interval: DeriveInterval::from_stamp(i64::MAX),
        entries: vec![DeriveEntry {
            kind: EntryKind::Claim,
            identity: value.clone(),
            key_stamp: None,
            key_instants: Vec::new(),
            value_instants: Vec::new(),
            enter_value: 1i64.to_be_bytes().to_vec(),
            leave_value: (-1i64).to_be_bytes().to_vec(),
        }],
    });
    let make = |key: u8, derive: Derive| Transact {
        key: vec![key; 16],
        require: Vec::new(),
        window: Window::default(),
        guards: Vec::new(),
        ops: vec![Op::Store(StoreAppend { alternative: None, writes: Vec::new(), bounds: Vec::new(), derives: vec![derive.encode()], window: Window::default() })],
        otherwise: Vec::new(),
        requires: Vec::new(),
        custody_request_digest: None,
        request_memory: None,
    };
    let first = plan(&state, &make(1, claim(b"row1\x04")), 1, 100, DEFAULT);
    assert_eq!(apply(&mut state, 1, first.record()).unwrap().outcome, Outcome::Then);
    let refused = plan(&state, &make(2, claim(b"row2\x04")), 2, 200, DEFAULT);
    assert!(matches!(apply(&mut state, 2, refused.record()).unwrap().outcome, Outcome::Refused { .. }), "a second claimant is refused");
    // Bijection aggregates-close-2: the first row's unit closes, and the
    // resolver deletes its claim's records at every stamp, reading nothing
    // for the writer, so the value is free at every cut.
    let closed = plan(&state, &make(3, derive(b"row1\x04", DeriveMode::Close { bases: Vec::new() })), 3, 300, DEFAULT);
    assert_eq!(apply(&mut state, 3, closed.record()).unwrap().outcome, Outcome::Then);
    let read = rtdb_index::branches::store::StoreRead {
        range: KeyRange { start: value.clone(), end: Some([value.as_slice(), &[0xff]].concat()) },
        after: None,
        limit: 16,
        projection: rtdb_index::branches::store::Projection::Keys,
        filter: None,
        reverse: false,
    };
    assert!(state.index().view(MAIN_BRANCH, At::Latest, Layer::Merged, Timestamp(300)).unwrap().store_page(&read).unwrap().entries.is_empty(), "no record of the closed claim remains, at any stamp");
    let again = plan(&state, &make(4, claim(b"row2\x04")), 4, 400, DEFAULT);
    assert_eq!(apply(&mut state, 4, again.record()).unwrap().outcome, Outcome::Then, "the closed row's claim no longer counts");
    // A closed line takes no further write: the first row's claim is not
    // rebuilt, so the value's only record is the second row's.
    let rewritten = plan(&state, &make(5, claim(b"row1\x04")), 5, 500, DEFAULT);
    assert_eq!(apply(&mut state, 5, rewritten.record()).unwrap().outcome, Outcome::Then);
    let records = state.index().view(MAIN_BRANCH, At::Latest, Layer::Merged, Timestamp(500)).unwrap().store_page(&read).unwrap().entries;
    assert_eq!(records.len(), 1, "the closed row wrote nothing: {records:?}");
}

#[test]
fn a_store_append_records_its_validation_and_conflict_as_receipts() {
    use rtdb_index::branches::store::{Projection, StoreRead};
    let mut state = TransactState::new(INCARNATION);
    let partition = vec![0u8, 1, b'p'];
    let everything = KeyRange { start: partition.clone(), end: None };
    let write = StoreWrite { key: [partition.as_slice(), b"k"].concat(), value: Some(b"v".to_vec()), key_stamp: None, value_stamp: None };
    let entries = |state: &TransactState, at: i64| {
        let read = StoreRead { range: everything.clone(), after: None, limit: 10, projection: Projection::Keys, filter: None, reverse: false };
        state.index().view(MAIN_BRANCH, At::Latest, Layer::Merged, Timestamp(at)).unwrap().store_page(&read).unwrap().entries.len()
    };

    // A write-free append is recorded at its own position with no effects: that
    // position is the version it validated through.
    let validation = store_append(1, 0, vec![everything.clone()], Vec::new(), Window::default());
    let validated = plan(&state, &validation, 1, 100, DEFAULT);
    let receipt = apply(&mut state, 1, validated.record()).unwrap();
    assert_eq!((receipt.basis, receipt.system_time, receipt.outcome), (basis(1), Timestamp(100), Outcome::Then));
    assert_eq!(entries(&state, 100), 0, "a validation writes nothing");

    // A later write into its reads would conflict the same request judged afresh;
    // the retry replays the first outcome instead.
    let committed = plan(&state, &store_append(2, 1, Vec::new(), vec![write], Window::default()), 2, 200, DEFAULT);
    apply(&mut state, 2, committed.record()).unwrap();
    let Resolution::Answer(replayed) = state.resolve(&validation, 3, Timestamp(300), DEFAULT, &claims()).unwrap() else {
        panic!("a retried validation replays its receipt");
    };
    assert!(replayed.replayed);
    assert_eq!((replayed.basis, replayed.outcome), (basis(1), Outcome::Then));
    // The key belongs to its first request.
    let reused = store_append(1, 0, Vec::new(), Vec::new(), Window::default());
    assert_eq!(refused(&state, &reused, 3, 300), "rtdb/idempotency-key");

    // A write-free append that conflicts is recorded too, and its retry replays the
    // conflict.
    let stale = store_append(3, 1, vec![everything.clone()], Vec::new(), Window::default());
    let conflicted = plan(&state, &stale, 3, 300, DEFAULT);
    let receipt = apply(&mut state, 3, conflicted.record()).unwrap();
    assert_eq!((receipt.basis, receipt.outcome), (basis(3), Outcome::Otherwise { failed: vec![0] }));
    let Resolution::Answer(replayed) = state.resolve(&stale, 4, Timestamp(400), DEFAULT, &claims()).unwrap() else {
        panic!("a retried conflict replays its receipt");
    };
    assert_eq!((replayed.basis, replayed.outcome), (basis(3), Outcome::Otherwise { failed: vec![0] }));

    // Outside its window a validation is no receipt: its retry is judged again.
    let closing = Window { not_before: None, before: Some(Timestamp(450)) };
    let late = store_append(4, 3, vec![everything], Vec::new(), closing);
    assert_eq!(refused(&state, &late, 4, 450), STORE_OUTSIDE_LATE);
    let validated = plan(&state, &late, 4, 400, DEFAULT);
    let receipt = apply(&mut state, 4, validated.record()).unwrap();
    assert_eq!((receipt.basis, receipt.outcome), (basis(4), Outcome::Then));
}

#[test]
fn a_store_append_bound_updates_without_conflicts_and_refuses_out_of_range() {
    use rtdb_index::branches::store::{Projection, StoreRead};
    let mut state = TransactState::new(INCARNATION);
    let host = vec![0u8, 4, b'h', b'o', b's', b't'];
    let counter = [host.as_slice(), b"shared/places"].concat();
    let payload = StoreWrite { key: [host.as_slice(), b"side"].concat(), value: Some(b"ok".to_vec()), key_stamp: None, value_stamp: None };

    // Invalid bound (min > max) is a request error before ordering.
    let invalid = store_append_with_bounds(1, 0, Vec::new(), Vec::new(), vec![StoreBound { key: counter.clone(), delta: 1, min: 5, max: 4 }], Window::default());
    assert_eq!(refused(&state, &invalid, 1, 100), "rtdb.store/invalid-bound");

    // Two concurrent appends from since=0 both succeed on the same counter without conflicting.
    let b1 = store_append_with_bounds(2, 0, Vec::new(), Vec::new(), vec![StoreBound { key: counter.clone(), delta: 3, min: 0, max: 5 }], Window::default());
    let p1 = plan(&state, &b1, 1, 100, DEFAULT);
    assert_eq!(apply(&mut state, 1, p1.record()).unwrap().outcome, Outcome::Then);

    let b2 = store_append_with_bounds(3, 0, Vec::new(), vec![payload.clone()], vec![StoreBound { key: counter.clone(), delta: 2, min: 0, max: 5 }], Window::default());
    let p2 = plan(&state, &b2, 2, 200, DEFAULT);
    assert_eq!(apply(&mut state, 2, p2.record()).unwrap().outcome, Outcome::Then);

    // Exceeding max refuses the whole append (writes nothing) and records a receipt.
    let over = store_append_with_bounds(4, 0, Vec::new(), vec![StoreWrite { key: [host.as_slice(), b"never"].concat(), value: Some(b"x".to_vec()), key_stamp: None, value_stamp: None }], vec![StoreBound { key: counter.clone(), delta: 1, min: 0, max: 5 }], Window::default());
    let p3 = plan(&state, &over, 3, 300, DEFAULT);
    let receipt = apply(&mut state, 3, p3.record()).unwrap();
    match &receipt.outcome {
        Outcome::Refused { error } => {
            assert_eq!(error.code, STORE_BOUND);
            assert_eq!(error.context.get("bound").and_then(|v| v.as_u64()), Some(0));
        }
        other => panic!("expected bound refusal, got {other:?}"),
    }

    // Retry replays the refusal receipt even after a decrement frees headroom.
    let refund = store_append_with_bounds(5, 3, Vec::new(), Vec::new(), vec![StoreBound { key: counter.clone(), delta: -2, min: 0, max: 5 }], Window::default());
    let p4 = plan(&state, &refund, 4, 400, DEFAULT);
    assert_eq!(apply(&mut state, 4, p4.record()).unwrap().outcome, Outcome::Then);
    let Resolution::Answer(replayed) = state.resolve(&over, 5, Timestamp(500), DEFAULT, &claims()).unwrap() else {
        panic!("a retried bound refusal replays its receipt");
    };
    assert!(replayed.replayed);
    assert!(matches!(replayed.outcome, Outcome::Refused { ref error } if error.code == STORE_BOUND));

    // Counter value is 3 + 2 - 2 = 3, and the refused write never landed.
    let view = state.index().view(MAIN_BRANCH, At::Latest, Layer::Merged, Timestamp(500)).unwrap();
    let page = view.store_page(&StoreRead {
        range: KeyRange { start: host, end: None }, after: None, limit: 10, projection: Projection::Values, filter: None, reverse: false,
    }).unwrap();
    assert_eq!(page.entries.len(), 2);
    assert_eq!(view.store_value(&counter).unwrap(), Some(3i64.to_be_bytes().as_slice()));
}

#[test]
fn a_store_bound_denial_spends_the_slot_before_a_competing_append_can_judge() {
    let mut state = TransactState::new(INCARNATION);
    let slot = b"rate-slot".to_vec();
    let mut end = slot.clone();
    end.push(0);
    let mut first = store_append_with_bounds(
        1, 0, vec![KeyRange { start: slot.clone(), end: Some(end) }], Vec::new(),
        vec![StoreBound { key: b"counter".to_vec(), delta: 1, min: 0, max: 0 }], Window::default(),
    );
    let Op::Store(append) = &mut first.ops[0] else { unreachable!() };
    append.alternative = Some(StoreDenial {
        check: StoreDenialCheck::Bound(0),
        writes: vec![StoreWrite { key: slot, value: Some(vec![1]), key_stamp: None, value_stamp: None }],
        derives: Vec::new(),
    });
    let mut second = first.clone();
    second.key = vec![2; 16];
    let denied = plan(&state, &first, 1, 100, DEFAULT);
    assert_eq!(apply(&mut state, 1, denied.record()).unwrap().outcome, Outcome::StoreDenied);
    let conflicted = plan(&state, &second, 2, 200, DEFAULT);
    assert_eq!(apply(&mut state, 2, conflicted.record()).unwrap().outcome, Outcome::Otherwise { failed: vec![0] });
    let Resolution::Answer(replay) = state.resolve(&first, 3, Timestamp(300), DEFAULT, &claims()).unwrap() else {
        panic!("The charged denial must replay the original receipt");
    };
    assert!(replay.replayed);
    assert_eq!(replay.outcome, Outcome::StoreDenied);
}

#[test]
fn either_group_bound_selects_the_same_replayable_denial() {
    for exhausted in [0, 1] {
        let mut state = TransactState::new(INCARNATION);
        let counters = [b"receiver".to_vec(), b"table".to_vec()];
        let change = |key: &[u8], delta| StoreBound { key: key.to_vec(), delta, min: 0, max: 1 };
        let funded = store_append_with_bounds(1, 0, vec![], vec![], vec![change(&counters[exhausted], 1)], Window::default());
        let prepared = plan(&state, &funded, 1, 100, DEFAULT);
        apply(&mut state, 1, prepared.record()).unwrap();
        let write = |key: &[u8]| StoreWrite { key: key.to_vec(), value: Some(vec![1]), key_stamp: None, value_stamp: None };
        let mut candidate = store_append_with_bounds(
            2, 1, vec![], vec![write(b"task")], counters.iter().map(|key| change(key, 1)).collect(), Window::default(),
        );
        let Op::Store(append) = &mut candidate.ops[0] else { unreachable!() };
        append.alternative = Some(StoreDenial { check: StoreDenialCheck::BoundGroup, writes: vec![write(b"audit")], derives: vec![] });
        let prepared = plan(&state, &candidate, 2, 200, DEFAULT);
        assert_eq!(apply(&mut state, 2, prepared.record()).unwrap().outcome, Outcome::StoreDenied);
        let view = state.index().view(MAIN_BRANCH, At::Latest, Layer::Merged, Timestamp(200)).unwrap();
        assert_eq!(view.store_value(b"audit").unwrap(), Some(&[1][..]));
        assert!(view.store_value(b"task").unwrap().is_none());
        assert!(view.store_value(&counters[1 - exhausted]).unwrap().is_none());
        let restored = store_append_with_bounds(3, 2, vec![], vec![], vec![change(&counters[exhausted], -1)], Window::default());
        let prepared = plan(&state, &restored, 3, 300, DEFAULT);
        apply(&mut state, 3, prepared.record()).unwrap();
        let Resolution::Answer(replayed) = state.resolve(&candidate, 4, Timestamp(400), DEFAULT, &claims()).unwrap() else {
            panic!("The bound group must replay its original decision");
        };
        assert!(replayed.replayed);
        assert_eq!(replayed.outcome, Outcome::StoreDenied);
        candidate.key = vec![4; 16];
        let prepared = plan(&state, &candidate, 4, 400, DEFAULT);
        assert_eq!(apply(&mut state, 4, prepared.record()).unwrap().outcome, Outcome::Then);
        let view = state.index().view(MAIN_BRANCH, At::Latest, Layer::Merged, Timestamp(400)).unwrap();
        for key in counters {
            assert_eq!(view.store_value(&key).unwrap(), Some(1i64.to_be_bytes().as_slice()));
        }
    }
}

#[test]
fn put_and_delete_resolve_relative_intervals_at_the_receipt_time() {
    let mut state = TransactState::new(INCARNATION);
    let interval = |from, to| Some(ValidTime::new(
        ValidTimeBound::TransactionMicros(from), ValidTimeBound::TransactionMicros(to),
    ).unwrap());
    let mut put = put(MAIN_BRANCH, 1, "relative");
    let Op::Put { rows, .. } = &mut put else { unreachable!() };
    rows[0].valid = interval(-5, 5);
    let first = commit(&mut state, 1, &request(1, vec![put]));
    assert_eq!(first.system_time, Timestamp(10));
    assert!(visible(&state, MAIN_BRANCH, Layer::Merged, 4).is_empty());
    assert_eq!(visible(&state, MAIN_BRANCH, Layer::Merged, 5), [1]);
    assert_eq!(visible(&state, MAIN_BRANCH, Layer::Merged, 14), [1]);
    assert!(visible(&state, MAIN_BRANCH, Layer::Merged, 15).is_empty());
    let delete = Op::Delete {
        branch: MAIN_BRANCH.into(), table: table(), ids: vec![EntityId::Integer(1)], valid: interval(-10, 5),
    };
    assert_eq!(commit(&mut state, 2, &request(2, vec![delete])).system_time, Timestamp(20));
    assert_eq!(visible(&state, MAIN_BRANCH, Layer::Merged, 9), [1]);
    assert!(visible(&state, MAIN_BRANCH, Layer::Merged, 10).is_empty());
}

#[test]
fn custody_revocation_masks_prior_and_inherited_members_after_checkpoint() {
    let group = [8; 16];
    let features = [LINEARIZABLE, ROW_CUSTODY];
    let protected = |branch, id| {
        let Op::Put { branch, table, mut rows, if_absent } = put(branch, id, "protected") else { unreachable!() };
        rows[0].custody_group = Some(group);
        Op::Put { branch, table, rows, if_absent }
    };
    let mut state = TransactState::new(INCARNATION);
    let mut initial_inventory = None;
    for (position, ops) in [
        (1, vec![Op::CreateCustodyGroup { group }, protected(MAIN_BRANCH, 1), put(MAIN_BRANCH, 4, "ordinary")]),
        (2, vec![fork("child", 1), protected("child", 2), protected(MAIN_BRANCH, 3)]),
    ] {
        let prepared = plan(&state, &request(position as u8, ops), position, position as i64 * 10, &features);
        assert_eq!(apply(&mut state, position, prepared.record()).unwrap().outcome, Outcome::Then);
        if position == 1 { initial_inventory = state.index().custody_inventory(group); }
    }
    assert_eq!(visible(&state, "child", Layer::Merged, 25), [1, 2, 4]);
    let stale = request(3, vec![Op::RevokeCustodyGroup { group, inventory_sha256: initial_inventory.unwrap().sha256 }]);
    let prepared = plan(&state, &stale, 3, 30, &features);
    let refusal = apply(&mut state, 3, prepared.record()).unwrap();
    assert!(matches!(refusal.outcome, Outcome::Refused { error } if error.code == "rtdb/custody-inventory-changed"));
    assert!(state.index().custody_group_live(group).unwrap());
    let inventory = state.index().custody_inventory(group).unwrap();
    assert_eq!(inventory.placements, 3);
    let revoke = request(4, vec![Op::RevokeCustodyGroup { group, inventory_sha256: inventory.sha256 }]);
    let prepared = plan(&state, &revoke, 4, 40, &features);
    let first = apply(&mut state, 4, prepared.record()).unwrap();
    assert_eq!(state.encode_checkpoint_at(basis(2)).unwrap_err().code, "rtdb/erased-under-view");
    let notices = state.index().custody_revocation_writes(group, state.index().head()).unwrap();
    assert_eq!(notices.iter().filter(|write| write.branch == "child")
        .map(|write| (&write.id, write.erased_written_basis)).collect::<Vec<_>>(),
        [(&EntityId::Integer(2), Some(basis(2))), (&EntityId::Integer(1), Some(basis(1)))]);
    assert!(notices.iter().all(|write| write.valid.is_some()));
    let checkpoint = state.encode_checkpoint().unwrap();
    let mut state = TransactState::decode_checkpoint(&checkpoint, state.index().head()).unwrap();
    assert_eq!(state.index().custody_revocation(group), Some(basis(4)));
    for (branch, cut) in [(MAIN_BRANCH, basis(1)), ("child", basis(2))] {
        let view = state.index().view(branch, At::Exactly(cut), Layer::Merged, Timestamp(25)).unwrap();
        for member in 1..=3 {
            assert!(view.row(&table(), &EntityId::Integer(member), Timestamp(25)).is_none());
        }
        assert!(view.row(&table(), &EntityId::Integer(4), Timestamp(25)).is_some());
    }
    let Resolution::Answer(replay) = state.resolve(&revoke, 5, Timestamp(50), &features, &claims()).unwrap() else {
        panic!("revocation retry must return its original receipt");
    };
    assert_eq!(replay.basis, first.basis);
    assert!(replay.replayed);
    let late = request(5, vec![protected("child", 5)]);
    let prepared = plan(&state, &late, 5, 50, &features);
    let refused = apply(&mut state, 5, prepared.record()).unwrap();
    assert!(matches!(refused.outcome, Outcome::Refused { error } if error.code == "rtdb/erased-under-view"));
}

fn labelled_put(branch: &str, id: i64, label: u8, valid: Interval) -> Op {
    let Op::Put { branch, table, mut rows, if_absent } = put(branch, id, "value") else { unreachable!() };
    rows[0].valid = Some(valid.into());
    rows[0].cells.insert("label".into(), Cell::Value(Value::Binary(vec![label])));
    Op::Put { branch, table, rows, if_absent }
}

fn declare_visibility() -> Op {
    Op::Declare { table: table(), change: Declaration::Visibility(Visibility { column: "label".into() }) }
}

#[test]
fn projected_hold_reopens_same_publication_after_checkpoint_and_hidden_write() {
    use rtdb_index::branches::ScopedHold;

    let mut state = TransactState::new(INCARNATION);
    let labels = LabelScope { read: BTreeSet::from([vec![1]]), ..Default::default() };
    let owner = [9; 32];
    let id = [8; 16];
    let authority = ScopedTransact { labels: &labels, receipt_namespace: owner };
    commit(&mut state, 1, &request(1, vec![declare_visibility(), labelled_put(MAIN_BRANCH, 1, 1, Interval::ALL)]));
    let projected = state.index().project_main_visibility(&labels).unwrap().index().head().basis;
    let hold = ScopedHold {
        id, owner, basis: projected, valid_at: Timestamp(50), expires_at: Timestamp(120),
        publication_table: table(), publication_id: EntityId::Integer(1), publication_written: projected,
    };
    let request_hold = Transact::scoped_hold(ScopedHoldCommand::Retain(hold.clone()));
    assert!(state.resolve(&request_hold, 2, Timestamp(20), &[], &claims()).is_err());
    let Resolution::Append(append) = state.resolve_scoped(&request_hold, 2, Timestamp(20), &[], &claims(), authority).unwrap()
        else { panic!("the authorized hold must order"); };
    assert_eq!(apply(&mut state, 2, append.record()).unwrap().outcome, Outcome::Then);
    commit(&mut state, 3, &request(3, vec![labelled_put(MAIN_BRANCH, 2, 2, Interval::ALL)]));
    let checkpoint = state.encode_checkpoint().unwrap();
    let mut state = TransactState::decode_checkpoint(&checkpoint, state.index().head()).unwrap();
    assert_eq!(state.index().open_scoped_hold(id, owner, &labels, Timestamp(119)).unwrap(), &hold);
    assert!(state.index().open_scoped_hold(id, [6; 32], &labels, Timestamp(119)).is_err());
    assert!(state.index().open_scoped_hold(id, owner, &labels, Timestamp(120)).is_err());
    let release = Transact::scoped_hold(ScopedHoldCommand::Release { id, owner });
    let Resolution::Append(append) = state.resolve_scoped(&release, 4, Timestamp(40), &[], &claims(), authority).unwrap()
        else { panic!("the authorized release must order"); };
    assert_eq!(apply(&mut state, 4, append.record()).unwrap().outcome, Outcome::Then);
    assert!(state.index().open_scoped_hold(id, owner, &labels, Timestamp(40)).is_err());
}

#[test]
fn projected_custody_keeps_issued_bases_and_masks_the_revoked_versions() {
    let public = [21; 16];
    let hidden = [22; 16];
    let scoped = LabelScope { read: BTreeSet::from([vec![1]]), write: Default::default() };
    let features = [LINEARIZABLE, ROW_CUSTODY];
    let mut state = TransactState::new(INCARNATION);
    let protected = |id, label, group| {
        let Op::Put { branch, table, mut rows, if_absent } =
            labelled_put(MAIN_BRANCH, id, label, Interval::ALL) else { unreachable!() };
        rows[0].custody_group = Some(group);
        Op::Put { branch, table, rows, if_absent }
    };
    let write = |state: &mut TransactState, position, ops| {
        let request = request(position as u8, ops);
        let prepared = plan(state, &request, position, position as i64 * 10, &features);
        assert_eq!(apply(state, position, prepared.record()).unwrap().outcome, Outcome::Then);
    };
    write(&mut state, 1, vec![
        declare_visibility(), Op::CreateCustodyGroup { group: public },
        Op::CreateCustodyGroup { group: hidden },
        protected(1, 1, public), protected(2, 2, hidden),
        labelled_put(MAIN_BRANCH, 3, 1, Interval::ALL),
    ]);
    let projected = state.index().project_main_visibility(&scoped).unwrap();
    let first = projected.index().head();
    assert_eq!(projected.source_basis(first.basis).unwrap(), basis(1));
    let hidden_inventory = state.index().custody_inventory(hidden).unwrap().sha256;
    write(&mut state, 2, vec![Op::RevokeCustodyGroup { group: hidden, inventory_sha256: hidden_inventory }]);
    let projected = state.index().project_main_visibility(&scoped).unwrap();
    assert_eq!(projected.index().head(), first);

    let public_inventory = state.index().custody_inventory(public).unwrap().sha256;
    write(&mut state, 3, vec![Op::RevokeCustodyGroup { group: public, inventory_sha256: public_inventory }]);
    let projected = state.index().project_main_visibility(&scoped).unwrap();
    assert_eq!(projected.source_basis(first.basis).unwrap(), basis(1));
    let old = projected.index().view(MAIN_BRANCH, At::Exactly(first.basis), Layer::Merged, Timestamp(0)).unwrap();
    assert!(old.row(&table(), &EntityId::Integer(1), Timestamp(0)).is_none());
    assert!(old.row(&table(), &EntityId::Integer(2), Timestamp(0)).is_none());
    assert!(old.row(&table(), &EntityId::Integer(3), Timestamp(0)).is_some());
    assert!(old.custody_inventories().next().is_none());
    assert_eq!(projected.changes().last().unwrap().rows[0].id, EntityId::Integer(1));
    assert!(projected.changes().last().unwrap().rows.iter().any(|row| {
        row.id == EntityId::Integer(1) && row.erased_written_basis == Some(first.basis)
    }));
}

#[test]
fn row_visibility_masks_inherited_and_older_versions_only_where_the_hidden_version_wins() {
    let mut state = TransactState::new(INCARNATION);
    commit(&mut state, 1, &request(1, vec![declare_visibility(), labelled_put(MAIN_BRANCH, 1, 1, Interval::ALL)]));
    commit(&mut state, 2, &request(2, vec![fork("child", 1)]));
    let private_period = Interval::new(Timestamp(30), Timestamp(40)).unwrap();
    commit(&mut state, 3, &request(3, vec![labelled_put("child", 1, 2, private_period)]));
    let labels = BTreeSet::from([vec![1]]);
    let id = EntityId::Integer(1);
    let view = state.index().view("child", At::Latest, Layer::Merged, Timestamp(50)).unwrap();
    assert!(view.visible_row(&table(), &id, Timestamp(29), &labels).is_some());
    assert!(view.visible_row(&table(), &id, Timestamp(30), &labels).is_none());
    assert!(view.visible_row(&table(), &id, Timestamp(40), &labels).is_some());
    let historical = state.index().view("child", At::Exactly(basis(2)), Layer::Merged, Timestamp(50)).unwrap();
    assert!(historical.visible_row(&table(), &id, Timestamp(30), &labels).is_some());
}

#[test]
fn row_visibility_checks_incoming_and_affected_labels() {
    let mut state = TransactState::new(INCARNATION);
    commit(&mut state, 1, &request(1, vec![declare_visibility(), labelled_put(MAIN_BRANCH, 1, 2, Interval::ALL)]));
    let write = LabelScope { read: BTreeSet::from([vec![2]]), write: BTreeSet::from([vec![1]]) };
    let delete = |id| Op::Delete { branch: MAIN_BRANCH.into(), table: table(), ids: vec![EntityId::Integer(id)], valid: Some(Interval::ALL.into()) };
    let erase = Op::Erase { branch: None, table: table(), ids: vec![EntityId::Integer(1)] };
    for op in [labelled_put(MAIN_BRANCH, 1, 1, Interval::ALL), labelled_put(MAIN_BRANCH, 2, 2, Interval::ALL),
        delete(1), delete(2), erase] {
        let mut candidate = Candidate::new(state.index().clone(), Some(&write));
        let error = candidate.execute(&[op], &[1; 16], None).unwrap_err();
        assert_eq!(error.code, "rtdb/write-scope");
        assert_eq!(error.category, AnomalyCategory::Forbidden);
        assert!(candidate.effects.is_empty());
    }
    let mut candidate = Candidate::new(state.index().clone(), Some(&write));
    candidate.execute(&[labelled_put(MAIN_BRANCH, 2, 1, Interval::ALL), delete(2)], &[1; 16], None).unwrap();
    assert_eq!(candidate.effects.len(), 2);
}

#[test]
fn row_visibility_declarations_and_single_label_are_ordered_and_recoverable() {
    let mut state = TransactState::new(INCARNATION);
    let single = Op::Declare { table: table(), change: Declaration::SingleLabelPerTx };
    commit(&mut state, 1, &request(1, vec![declare_visibility(), single]));
    let receipt = commit(&mut state, 2, &request(2, vec![put(MAIN_BRANCH, 1, "unlabelled")]));
    assert!(matches!(&receipt.outcome, Outcome::Refused { error } if error.code == "rtdb/visibility-label"));
    let checkpoint = state.encode_checkpoint().unwrap();
    let mut state = TransactState::decode_checkpoint(&checkpoint, state.index().head()).unwrap();
    let mixed = request(3, vec![labelled_put(MAIN_BRANCH, 1, 1, Interval::ALL), labelled_put(MAIN_BRANCH, 2, 2, Interval::ALL)]);
    let receipt = commit(&mut state, 3, &mixed);
    assert!(matches!(&receipt.outcome, Outcome::Refused { error } if error.code == "rtdb/mixed-visibility-labels"));
    assert!(visible(&state, MAIN_BRANCH, Layer::Merged, 30).is_empty());
    let same = request(4, vec![labelled_put(MAIN_BRANCH, 1, 1, Interval::ALL), labelled_put(MAIN_BRANCH, 2, 1, Interval::ALL)]);
    assert_eq!(commit(&mut state, 4, &same).outcome, Outcome::Then);
}

fn evidence(position: u64, regions: impl IntoIterator<Item = ClaimRegion>) -> ClaimEvidence {
    ClaimEvidence {
        scope: ClaimScope { branch: MAIN_BRANCH.into(), basis: basis(position), layer: Layer::Merged },
        footprint: ClaimFootprint::from_regions(regions),
    }
}

fn claimed_row(id: i64) -> ClaimRegion {
    ClaimRegion::Row { table: table(), iid: EntityId::Integer(id).iid() }
}

#[test]
fn claim_guards_detect_writes_to_rows_and_both_sides_of_index_moves() {
    struct Verified(ClaimEvidence);
    impl ClaimVerifier for Verified {
        fn verify(&self, _: &Claim) -> Result<ClaimEvidence> { Ok(self.0.clone()) }
    }

    let mut state = TransactState::new(INCARNATION);
    commit(&mut state, 1, &request(1, vec![
        Op::Declare { table: table(), change: Declaration::Index(IndexDefinition { name: "by_key".into(), column: "key".into(), additional_columns: Vec::new() }) },
        put(MAIN_BRANCH, 1, "b"), put(MAIN_BRANCH, 2, "z"),
    ]));
    let row = Verified(evidence(1, [claimed_row(1)]));
    let range = Verified(evidence(1, [ClaimRegion::IndexRange {
        table: table(), index: "by_key".into(), lower: Some(b"a".to_vec()), upper: Some(b"c".to_vec()),
    }]));
    let mut validation = request(9, Vec::new());
    validation.guards.push(Guard::Unchanged(Claim::from_bytes(Vec::new())));
    assert_eq!(validation.claims().count(), 1);
    let outcome = |state: &TransactState, claim: &Verified| {
        let Resolution::Answer(receipt) = state.resolve(&validation, 7, Timestamp(70), DEFAULT, claim).unwrap() else {
            panic!("claim validation must answer at the applied cut");
        };
        receipt.outcome
    };

    commit(&mut state, 2, &request(2, vec![put(MAIN_BRANCH, 2, "x")]));
    assert_eq!(outcome(&state, &row), Outcome::Then);
    assert_eq!(outcome(&state, &range), Outcome::Then);

    let mut entering = TransactState::decode_checkpoint(&state.encode_checkpoint().unwrap(), state.index().head()).unwrap();
    commit(&mut entering, 3, &request(3, vec![put(MAIN_BRANCH, 2, "a")]));
    assert_eq!(outcome(&entering, &row), Outcome::Then);
    assert_eq!(outcome(&entering, &range), Outcome::Otherwise { failed: vec![0] });

    commit(&mut state, 3, &request(4, vec![put(MAIN_BRANCH, 1, "y")]));
    commit(&mut state, 4, &request(5, vec![put(MAIN_BRANCH, 1, "b")]));
    assert_eq!(outcome(&state, &row), Outcome::Otherwise { failed: vec![0] });
    assert_eq!(outcome(&state, &range), Outcome::Otherwise { failed: vec![0] });
}

#[test]
fn claim_footprint_coarsening_never_accepts_rejected_precise_regions() {
    let mut initial = TransactState::new(INCARNATION);
    commit(&mut initial, 1, &request(1, vec![put(MAIN_BRANCH, 0, "initial")]));
    let rows = (0..17).map(claimed_row).collect::<Vec<_>>();
    let table_claim = evidence(1, rows.iter().cloned());
    assert_eq!(table_claim.footprint.regions().unwrap().iter().collect::<Vec<_>>(), [&ClaimRegion::Table(table())]);
    assert_eq!(table_claim, evidence(1, rows.iter().rev().cloned()));

    let tables = std::iter::once(ClaimRegion::Table(table())).chain((0..32).map(|i| {
        ClaimRegion::Table(TableRef::new("public", format!("table_{i}")))
    })).collect::<Vec<_>>();
    let branch_claim = evidence(1, tables.iter().cloned());
    assert!(branch_claim.footprint.regions().is_none());
    assert_eq!(branch_claim, evidence(1, tables.iter().rev().cloned()));

    let checkpoint = initial.encode_checkpoint().unwrap();
    for id in -1..18 {
        let mut state = TransactState::decode_checkpoint(&checkpoint, initial.index().head()).unwrap();
        let ops = if id < 0 { vec![fork("preview", 1)] } else { vec![put(MAIN_BRANCH, id, "changed")] };
        commit(&mut state, 2, &request(2, ops));
        let unchanged = |claim: &ClaimEvidence| state.index().claim_unchanged(claim, Timestamp(21)).unwrap();
        assert!(!unchanged(&table_claim) || rows.iter().all(|part| unchanged(&evidence(1, [part.clone()]))));
        assert!(!unchanged(&branch_claim) || tables.iter().all(|part| unchanged(&evidence(1, [part.clone()]))));
    }
}

#[test]
fn timed_writes_publish_only_at_the_terminal_position() {
    let mut state = TransactState::new(INCARNATION);
    let mut timed = put(MAIN_BRANCH, 1, "a");
    if let Op::Put { rows, .. } = &mut timed {
        rows[0].cells.extend([("at".into(), Cell::TxTime), ("basis".into(), Cell::TxBasis)]);
    }
    let mut timed = request(1, vec![timed]);
    timed.window = Window { not_before: Some(Timestamp(10)), before: Some(Timestamp(20)) };
    assert!(matches!(state.resolve(&timed, 1, Timestamp(10), DEFAULT, &claims()),
        Err(error) if error.category == AnomalyCategory::Unsupported));
    assert!(matches!(state.resolve(&timed, 1, Timestamp(9), MULTI, &claims()),
        Err(error) if error.category == AnomalyCategory::Busy));

    let tx = plan(&state, &timed, 1, 10, MULTI);
    let original = TransactionRecord::decode(&tx.record().encode().unwrap()).unwrap();
    let TransactionRecord::Tx(resolved) = &original else { panic!("expected a timed original"); };
    let expected_effects = resolved.effects().to_vec();
    assert!(state.apply_with_effects(1, original).unwrap().is_none());
    assert!(visible(&state, MAIN_BRANCH, Layer::Merged, 10).is_empty());
    assert_eq!(state.tx_status(&timed.key).unwrap_err().code, "rtdb/transaction-pending");
    assert!(matches!(tx.after_original_ack(Timestamp(20), 2), Some(TransactionRecord::Refuse { tx_lsn: 1 })));

    let settle = tx.after_original_ack(Timestamp(19), 2).unwrap();
    assert!(matches!(settle, TransactionRecord::Settle { tx_lsn: 1 }));
    assert!(state.apply_with_effects(2, TransactionRecord::Settle { tx_lsn: 9 }).is_err());
    let applied = state.apply_with_effects(2, TransactionRecord::decode(&settle.encode().unwrap()).unwrap())
        .unwrap().unwrap();
    assert_eq!(applied.effects, expected_effects);
    let receipt = applied.receipt;
    assert_eq!(receipt.basis, basis(2));
    assert_eq!(receipt.system_time, Timestamp(10));
    assert!(state.index().cut(At::Exactly(basis(1))).is_err());
    let view = state.index().view(MAIN_BRANCH, At::Exactly(receipt.basis), Layer::Merged, Timestamp(19)).unwrap();
    let row = view.row(&table(), &EntityId::Integer(1), Timestamp(19)).unwrap();
    let cells = &row.image_at(Timestamp(19)).unwrap().cells;
    assert_eq!(cells["basis"], Value::Binary(receipt.basis.to_bytes().to_vec()));
    assert!(matches!(cells["at"], Value::Timestamp { value: 10, .. }));

    let mut follower = TransactState::new(INCARNATION);
    apply(&mut follower, 1, tx.record());
    assert_eq!(apply(&mut follower, 2, &settle), Some(receipt));
}

#[test]
fn replay_orders_refusal_when_a_timed_write_has_no_terminal_record() {
    let mut state = TransactState::new(INCARNATION);
    let mut timed = request(1, vec![put(MAIN_BRANCH, 1, "a")]);
    timed.window.before = Some(Timestamp(20));
    let tx = plan(&state, &timed, 1, 10, MULTI);
    apply(&mut state, 1, tx.record());
    let refusal = state.recover_pending().unwrap();
    let applied = state.apply_with_effects(3, TransactionRecord::decode(&refusal.encode().unwrap()).unwrap())
        .unwrap().unwrap();
    assert!(applied.effects.is_empty());
    let receipt = applied.receipt;
    assert_eq!(receipt.basis, basis(3));
    assert!(matches!(&receipt.outcome, Outcome::Refused { error } if error.code == "rtdb/timed-transaction-refused"));

    let mut restarted = TransactState::new(INCARNATION);
    assert!(restarted.tx_status(&timed.key).is_err());
    apply(&mut restarted, 1, tx.record());
    apply(&mut restarted, 3, &refusal);
    assert!(visible(&restarted, MAIN_BRANCH, Layer::Merged, 30).is_empty());
    let Resolution::Answer(replay) = restarted.resolve(&timed, 4, Timestamp(99), MULTI, &claims()).unwrap() else {
        panic!("expected replay");
    };
    assert_eq!(replay, restarted.tx_status(&timed.key).unwrap());
    assert!(replay.replayed);
    assert_eq!(replay.basis, receipt.basis);
    timed.ops.clear();
    assert!(matches!(restarted.resolve(&timed, 4, Timestamp(99), MULTI, &claims()),
        Err(error) if error.code == "rtdb/idempotency-key"));
}

#[test]
fn otherwise_discards_the_candidate_and_validation_never_appends() {
    let mut state = TransactState::new(INCARNATION);
    let index = IndexDefinition { name: "by_key".into(), column: "key".into(), additional_columns: Vec::new() };
    commit(&mut state, 1, &request(1, vec![
        Op::Declare { table: table(), change: Declaration::Index(index) },
        put(MAIN_BRANCH, 1, "a"),
    ]));
    let limit = CountRange { table: table(), index: "by_key".into(), lower: Some(b"a".to_vec()), upper: Some(b"b".to_vec()), valid_at: None, n: 1 };
    let mut guarded = request(2, vec![put(MAIN_BRANCH, 2, "a")]);
    guarded.otherwise.push(put(MAIN_BRANCH, 3, "b"));
    guarded.guards.extend([
        Guard::Version { branch: MAIN_BRANCH.into(), table: table(), id: EntityId::Integer(1), valid_at: None, expect: Version::Written(basis(1)) },
        Guard::CountAtMost { branch: MAIN_BRANCH.into(), range: limit.clone(), when: When::Before },
        Guard::CountAtMost { branch: MAIN_BRANCH.into(), range: limit, when: When::After },
    ]);
    assert_eq!(commit(&mut state, 2, &guarded).outcome, Outcome::Otherwise { failed: vec![2] });
    assert_eq!(visible(&state, MAIN_BRANCH, Layer::Merged, 20), [1, 3]);

    let mut validation = request(3, Vec::new());
    validation.guards.push(Guard::Version { branch: MAIN_BRANCH.into(), table: table(), id: EntityId::Integer(2), valid_at: None, expect: Version::Present });
    assert!(matches!(state.resolve(&validation, 3, Timestamp(21), &[], &claims()),
        Err(error) if error.category == AnomalyCategory::Unsupported));
    let result = state.resolve(&validation, 3, Timestamp(21), DEFAULT, &claims()).unwrap();
    assert!(matches!(result, Resolution::Answer(receipt)
        if receipt.basis == basis(2) && receipt.outcome == (Outcome::Otherwise { failed: vec![0] })));
    assert!(state.tx_status(&validation.key).is_err());
}

#[test]
fn requires_count_validates_the_original_state_without_appending() {
    let mut state = TransactState::new(INCARNATION);
    commit(&mut state, 1, &request(1, vec![
        Op::Declare { table: table(), change: Declaration::Index(IndexDefinition {
            name: "by_key".into(), column: "key".into(), additional_columns: Vec::new(),
        }) },
        put(MAIN_BRANCH, 1, "a"),
    ]));
    let range = CountRange { table: table(), index: "by_key".into(), lower: None, upper: None, valid_at: None, n: 0 };
    let mut validation = request(2, vec![]);
    for (when, code) in [(When::Before, REQUIREMENT_FAILED), (When::After, "rtdb/invalid-requirement")] {
        validation.requires = vec![Guard::CountAtMost { branch: MAIN_BRANCH.into(), range: range.clone(), when }];
        let Resolution::Answer(receipt) = state.resolve(&validation, 2, Timestamp(20), DEFAULT, &claims()).unwrap()
            else { panic!("expected validation receipt"); };
        assert_eq!(receipt.basis, basis(1));
        assert!(matches!(receipt.outcome, Outcome::Refused { error } if error.code == code));
        assert_eq!(state.tx_status(&validation.key).unwrap_err().code, "rtdb/unknown-transaction");
    }
}

#[test]
fn branch_tombstones_hold_the_fork_cut_and_merge_rejects_overlap() {
    let mut state = TransactState::new(INCARNATION);
    commit(&mut state, 1, &request(1, vec![put(MAIN_BRANCH, 1, "a"), put(MAIN_BRANCH, 2, "b")]));
    commit(&mut state, 2, &request(2, vec![fork("child", 1)]));
    let claim = claims().seal(&ClaimScope { branch: "child".into(), basis: basis(2), layer: Layer::Merged }).unwrap();
    commit(&mut state, 3, &request(3, vec![put(MAIN_BRANCH, 3, "c")]));
    assert!(state.index().is_unchanged("child", basis(2), Layer::Merged, Timestamp(31)).unwrap());
    commit(&mut state, 4, &request(4, vec![
        put("child", 4, "d"),
        Op::Delete { branch: "child".into(), table: table(), ids: vec![EntityId::Integer(1)], valid: None },
    ]));
    assert_eq!(visible(&state, "child", Layer::Merged, 40), [2, 4]);
    assert_eq!(visible(&state, "child", Layer::Local, 40), [4]);
    assert_eq!(visible(&state, "child", Layer::Merged, 20), [1, 2]);

    let mut validation = request(5, Vec::new());
    validation.guards.push(Guard::Unchanged(claim));
    assert!(matches!(state.resolve(&validation, 5, Timestamp(50), DEFAULT, &claims()).unwrap(),
        Resolution::Answer(receipt) if receipt.outcome == (Outcome::Otherwise { failed: vec![0] })));
    assert_eq!(commit(&mut state, 5, &request(6, vec![Op::Merge { from: "child".into(), into: MAIN_BRANCH.into() }])).outcome, Outcome::Then);
    assert_eq!(visible(&state, MAIN_BRANCH, Layer::Merged, 50), [2, 3, 4]);

    commit(&mut state, 6, &request(7, vec![fork("competing", 5)]));
    commit(&mut state, 7, &request(8, vec![put("competing", 2, "draft")]));
    commit(&mut state, 8, &request(9, vec![put(MAIN_BRANCH, 2, "published")]));
    assert!(matches!(commit(&mut state, 9, &request(10, vec![Op::Merge { from: "competing".into(), into: MAIN_BRANCH.into() }])).outcome,
        Outcome::Refused { error } if error.code == "rtdb/merge-conflict"));
}

#[test]
fn grouped_count_rejects_only_a_qualifying_bucket_over_capacity() {
    let mut state = TransactState::new(INCARNATION);
    let rule = GroupedCount {
        column: "key".into(), prefix_bytes: Some(1), equals: BTreeMap::from([("active".into(), vec![1])]),
        valid_at: None, n: 1,
    };
    let grouped = |id, key: &[u8], active| {
        let mut op = put(MAIN_BRANCH, id, "value");
        let Op::Put { rows, .. } = &mut op else { unreachable!() };
        rows[0].cells.insert("key".into(), Cell::Value(Value::Binary(key.to_vec())));
        rows[0].cells.insert("active".into(), Cell::Value(Value::Binary(vec![active])));
        op
    };
    assert_eq!(commit(&mut state, 1, &request(1, vec![Op::Declare {
        table: table(), change: Declaration::GroupedConstraint { name: "per-prefix".into(), rule },
    }])).outcome, Outcome::Then);
    assert_eq!(commit(&mut state, 2, &request(2, vec![
        grouped(1, b"a1", 1), grouped(2, b"b1", 1), grouped(3, b"a2", 0),
    ])).outcome, Outcome::Then);
    assert!(matches!(commit(&mut state, 3, &request(3, vec![grouped(4, b"a3", 1)])).outcome,
        Outcome::Refused { error } if error.code == "rtdb/grouped-count-constraint"));
    assert_eq!(commit(&mut state, 4, &request(4, vec![
        Op::Delete { branch: MAIN_BRANCH.into(), table: table(), ids: vec![EntityId::Integer(1)], valid: None },
        grouped(4, b"a3", 1),
    ])).outcome, Outcome::Then);
    assert_eq!(visible(&state, MAIN_BRANCH, Layer::Merged, 40), [2, 3, 4]);
}

#[test]
fn declarations_and_branch_lifetimes_are_ordered_with_writes() {
    let mut state = TransactState::new(INCARNATION);
    let index = IndexDefinition { name: "key".into(), column: "key".into(), additional_columns: Vec::new() };
    let range = CountRange { table: table(), index: "key".into(), lower: None, upper: None, valid_at: None, n: 1 };
    commit(&mut state, 1, &request(1, vec![
        Op::Declare { table: table(), change: Declaration::Ttl(Some(30)) },
        Op::Declare { table: table(), change: Declaration::Index(index) },
        Op::Declare { table: table(), change: Declaration::Constraint { name: "one".into(), range: Some(range) } },
        put(MAIN_BRANCH, 1, "a"),
    ]));
    assert!(matches!(commit(&mut state, 2, &request(2, vec![put(MAIN_BRANCH, 2, "b")])).outcome,
        Outcome::Refused { error } if error.code == "rtdb/count-constraint"));
    assert_eq!(visible(&state, MAIN_BRANCH, Layer::Merged, 39), [1]);
    assert!(visible(&state, MAIN_BRANCH, Layer::Merged, 40).is_empty());

    let branch = "retained".to_owned();
    commit(&mut state, 3, &request(3, vec![Op::Fork {
        child: branch.clone(), from: (MAIN_BRANCH.into(), basis(1)), writable: false, expires_at: Some(Timestamp(45)),
    }]));
    commit(&mut state, 4, &request(4, vec![Op::Renew { branch: branch.clone(), expires_at: Timestamp(75) }]));
    assert!(state.index().view(&branch, At::Latest, Layer::Merged, Timestamp(50)).is_ok());
    commit(&mut state, 5, &request(5, vec![Op::DropBranch { branch: branch.clone() }]));
    assert!(state.index().view(&branch, At::Exactly(basis(4)), Layer::Merged, Timestamp(50)).is_err());
    assert_eq!(state.index().lineage(basis(5)).into_iter().find(|row| row.branch == branch).unwrap().dropped, Some(basis(5)));

    commit(&mut state, 6, &request(6, vec![Op::Declare { table: table(), change: Declaration::Drop }]));
    commit(&mut state, 7, &request(7, vec![
        Op::Declare { table: table(), change: Declaration::Schema(docs_schema()) },
        put(MAIN_BRANCH, 3, "c"),
    ]));
    assert_eq!(visible(&state, MAIN_BRANCH, Layer::Merged, 70), [3]);
}

fn utf8() -> LogicalType { LogicalType::Scalar(rtdb_types::ScalarType::Utf8) }
fn int64() -> LogicalType { LogicalType::Scalar(rtdb_types::ScalarType::I64) }
fn schema(fields: &[(&str, LogicalType)]) -> StructFields<LogicalType> {
    fields.iter().map(|(name, ty)| ((*name).to_owned(), ty.clone())).collect()
}
fn docs_schema() -> StructFields<LogicalType> { schema(&[("_id", int64()), ("key", utf8())]) }
fn declare_schema(fields: StructFields<LogicalType>) -> Op { Op::Declare { table: table(), change: Declaration::Schema(fields) } }
fn put_cells(id: EntityId, cells: &[(&str, Value)]) -> Op {
    let cells = cells.iter().map(|(name, value)| ((*name).to_owned(), Cell::Value(value.clone()))).collect();
    let row = Row { id, valid: None, cells, custody_group: None, protected_columns: Vec::new(), custody_payload: None };
    Op::Put { branch: MAIN_BRANCH.into(), table: table(), rows: vec![row], if_absent: false }
}
fn refusal(receipt: Receipt) -> String {
    match receipt.outcome { Outcome::Refused { error } => error.code, outcome => panic!("expected a refusal, got {outcome:?}") }
}

#[test]
fn a_schema_declaration_names_a_non_null_key_and_leaves_temporal_columns_to_rtdb() {
    let mut state = TransactState::new(INCARNATION);
    for (position, fields, code) in [
        (1, schema(&[("key", utf8())]), "rtdb/schema-key"),
        (2, schema(&[("_id", int64().maybe()), ("key", utf8())]), "rtdb/schema-key"),
        (3, schema(&[("_id", LogicalType::Scalar(rtdb_types::ScalarType::F64))]), "rtdb/schema-key"),
        (4, schema(&[("_id", int64()), ("_valid_from", int64())]), "rtdb/reserved-field"),
        (5, schema(&[("_id", int64()), ("_system_to", int64())]), "rtdb/reserved-field"),
    ] {
        assert_eq!(refusal(commit(&mut state, position, &request(position as u8, vec![declare_schema(fields)]))), code);
    }
    assert!(state.index().definition(&table(), state.index().head().basis).is_none());
    commit(&mut state, 6, &request(6, vec![declare_schema(docs_schema())]));
    assert_eq!(refusal(commit(&mut state, 7, &request(7, vec![declare_schema(schema(&[("_id", utf8())]))]))), "rtdb/schema-key-change");
    assert_eq!(refusal(commit(&mut state, 8, &request(8, vec![declare_schema(schema(&[("_id", int64()), ("key", utf8().maybe())]))]))),
        "rtdb/schema-type-change");
    assert_eq!(commit(&mut state, 9, &request(9, vec![declare_schema(schema(&[("_id", int64()), ("n", int64())]))])).outcome, Outcome::Then);
    let definition = state.index().definition(&table(), state.index().head().basis).unwrap();
    assert_eq!(definition.schema.columns(), schema(&[("_id", int64()), ("key", utf8()), ("n", int64())]));
}

#[test]
fn closed_declared_tables_refuse_undeclared_columns_and_other_types_across_a_checkpoint() {
    let mut state = TransactState::new(INCARNATION);
    commit(&mut state, 1, &request(1, vec![declare_schema(docs_schema())]));
    let encoded = state.encode_checkpoint().unwrap();
    let mut state = TransactState::decode_checkpoint(&encoded, state.index().head()).unwrap();
    assert!(state.index().definition(&table(), basis(1)).unwrap().schema.is_declared());
    for (position, op, code) in [
        (2, put_cells(EntityId::Integer(1), &[("key", Value::Utf8("a".into())), ("extra", Value::I64(1))]), "rtdb/undeclared-column"),
        (3, put_cells(EntityId::Integer(1), &[("key", Value::I64(1))]), "rtdb/schema-type"),
        (4, put_cells(EntityId::String("one".into()), &[("key", Value::Utf8("a".into()))]), "rtdb/schema-type"),
    ] {
        assert_eq!(refusal(commit(&mut state, position, &request(position as u8, vec![op]))), code);
    }
    assert_eq!(commit(&mut state, 5, &request(5, vec![put_cells(EntityId::Integer(1), &[("key", Value::Null)]), put(MAIN_BRANCH, 2, "b")])).outcome,
        Outcome::Then);
    assert_eq!(visible(&state, MAIN_BRANCH, Layer::Merged, 50), [1, 2]);
    let encoded = state.encode_checkpoint().unwrap();
    let restored = TransactState::decode_checkpoint(&encoded, state.index().head()).unwrap();
    assert_eq!(restored.index().definition(&table(), basis(5)), state.index().definition(&table(), basis(5)));
}

#[test]
fn undeclared_tables_accept_new_columns_and_a_first_declaration_must_admit_their_rows() {
    let mut state = TransactState::new(INCARNATION);
    commit(&mut state, 1, &request(1, vec![put(MAIN_BRANCH, 1, "a"), put_cells(EntityId::Integer(2), &[("other", Value::I64(2))])]));
    assert_eq!(visible(&state, MAIN_BRANCH, Layer::Merged, 10), [1, 2]);
    assert_eq!(refusal(commit(&mut state, 2, &request(2, vec![declare_schema(docs_schema())]))), "rtdb/schema-history");
    commit(&mut state, 3, &request(3, vec![declare_schema(schema(&[("_id", int64()), ("key", utf8()), ("other", int64())]))]));
    assert!(state.index().definition(&table(), basis(3)).unwrap().schema.is_declared());
}

#[tokio::test]
async fn an_empty_declared_table_resolves_its_key_and_temporal_columns() {
    use rtdb_columnar::MemoryBudget;
    use rtdb_query::{CatalogSnapshot, DatabaseSnapshot};
    use rtdb_sql::PrepareOptions;
    use rtdb_storage::{cache::BufferPool, object_store::MemoryStore};

    let mut state = TransactState::new(INCARNATION);
    commit(&mut state, 1, &request(1, vec![declare_schema(docs_schema())]));
    let memory = MemoryBudget::new(1 << 24);
    let storage = Arc::new(BufferPool::new(Arc::new(MemoryStore::default()), 1 << 20));
    let view = state.index().view(MAIN_BRANCH, At::Latest, Layer::Merged, Timestamp(10)).unwrap();
    let snapshot = rtdb_query::branch_snapshot(&view, &memory).unwrap();
    let database = DatabaseSnapshot { partitions: vec![snapshot], storage };
    let catalog = CatalogSnapshot::new("xtdb", BTreeMap::from([("xtdb".into(), database)]), false).unwrap();
    rtdb_sql::prepare_in("SELECT _id, key, _valid_from, _valid_to, _system_from, _system_to FROM docs", &catalog,
        &PrepareOptions::default(), &memory).unwrap();
}

#[test]
fn checkpoint_retains_receipts_ancestry_and_mask_without_erased_values() {
    let mut state = TransactState::new(INCARNATION);
    let write = request(1, vec![put(MAIN_BRANCH, 1, "secret"), put(MAIN_BRANCH, 2, "keep")]);
    commit(&mut state, 1, &write);
    commit(&mut state, 2, &request(2, vec![fork("child", 1)]));
    commit(&mut state, 3, &request(3, vec![Op::Erase {
        branch: None, table: table(), ids: vec![EntityId::Integer(1)],
    }]));
    assert_eq!(state.encode_checkpoint_at(basis(2)).unwrap_err().code, "rtdb/erased-under-view");
    let encoded = state.encode_checkpoint().unwrap();
    assert!(!std::str::from_utf8(&encoded).unwrap().contains("secret"));
    let restored = TransactState::decode_checkpoint(&encoded, state.index().head()).unwrap();
    assert_eq!(visible(&restored, "child", Layer::Merged, 30), [2]);
    assert_eq!(restored.tx_status(&write.key), state.tx_status(&write.key));
    assert!(restored.index().view("child", At::Exactly(basis(2)), Layer::Merged, Timestamp(30)).is_err());
}

#[test]
fn native_apply_rejects_an_equal_or_open_system_time() {
    let mut state = TransactState::new(INCARNATION);
    commit(&mut state, 1, &request(1, vec![put(MAIN_BRANCH, 1, "original")]));
    let head = state.index().head();
    let prepared = plan(&state, &request(2, vec![put(MAIN_BRANCH, 2, "later")]), 2, 20, DEFAULT);
    let TransactionRecord::Tx(record) = prepared.record() else { panic!("expected a resolved append"); };
    for invalid_time in [head.system_time, Timestamp::MAX] {
        let mut invalid = record.clone();
        invalid.receipt.system_time = invalid_time;
        let error = state.apply(2, TransactionRecord::Tx(invalid)).unwrap_err();
        assert_eq!(error.code, invalid_record().code);
        assert_eq!(state.index().head(), head);
    }
    assert_eq!(apply(&mut state, 2, prepared.record()).unwrap().system_time, Timestamp(20));
}

#[test]
fn native_redacted_receipts_retain_status_and_refuse_body_retries() {
    let mut state = TransactState::new(INCARNATION);
    let original = request(1, vec![put(MAIN_BRANCH, 1, "original")]);
    let changed = request(1, vec![put(MAIN_BRANCH, 2, "changed")]);
    let receipt = commit(&mut state, 1, &original);
    let head = state.index().head();
    let bytes = state.encode_checkpoint().unwrap();
    let mut encoded: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert!(encoded[2][0]["fingerprint"].is_array());
    encoded[2][0]["fingerprint"] = serde_json::Value::Null;
    let restored = TransactState::decode_checkpoint(&serde_json::to_vec(&encoded).unwrap(), head).unwrap();
    let binary = restored.encode_binary_checkpoint().unwrap();
    let restored = TransactState::decode_binary_checkpoint(&binary, head).unwrap();

    assert_eq!(restored.tx_status(&original.key).unwrap(), replay(&receipt));
    for incoming in [original, changed] {
        let fingerprint = Sha256::digest(incoming.canonical_request().unwrap().as_bytes()).into();
        let exact = restored.recover_exact(&incoming.key, None, fingerprint).unwrap_err();
        let retried = restored.resolve(&incoming, 2, Timestamp(20), DEFAULT, &claims()).err().unwrap();
        for error in [exact, retried] {
            assert_eq!(error.code, "rtdb/retry-unverifiable");
            assert_eq!(error.context, BTreeMap::from([("position".into(), 1.into())]));
        }
    }
    assert_eq!(restored.index().head(), head);
    assert_eq!(visible(&restored, MAIN_BRANCH, Layer::Merged, 20), [1]);
}

#[tokio::test]
async fn sql_aggregate_and_lineage_share_the_selected_branch_snapshot() {
    use rtdb_columnar::MemoryBudget;
    use rtdb_query::{CatalogSnapshot, DatabaseSnapshot, PreparedQuery, QueryContext, QueryOptions};
    use rtdb_sql::PrepareOptions;
    use rtdb_storage::{cache::BufferPool, object_store::MemoryStore};
    use tokio_util::sync::CancellationToken;

    let mut state = TransactState::new(INCARNATION);
    commit(&mut state, 1, &request(1, vec![put(MAIN_BRANCH, 1, "remove"), put(MAIN_BRANCH, 2, "inherit")]));
    commit(&mut state, 2, &request(2, vec![fork("child", 1)]));
    commit(&mut state, 3, &request(3, vec![put(MAIN_BRANCH, 3, "outside-cut")]));
    commit(&mut state, 4, &request(4, vec![
        put("child", 4, "local"),
        Op::Delete { branch: "child".into(), table: table(), ids: vec![EntityId::Integer(1)], valid: None },
    ]));

    let memory = MemoryBudget::new(1 << 24);
    let storage = Arc::new(BufferPool::new(Arc::new(MemoryStore::default()), 1 << 20));
    let cancel = CancellationToken::new();
    for (layer, count) in [(Layer::Merged, 2), (Layer::Local, 1)] {
        let view = state.index().view("child", At::Latest, layer, Timestamp(40)).unwrap();
        let snapshot = rtdb_query::branch_snapshot(&view, &memory).unwrap();
        let database = DatabaseSnapshot { partitions: vec![snapshot], storage: Arc::clone(&storage) };
        let catalog = CatalogSnapshot::new("xtdb", BTreeMap::from([("xtdb".into(), database)]), false).unwrap();
        for (sql, expected) in [
            ("SELECT count(*) FROM docs", count),
            ("SELECT count(*) FROM xt.branch_lineage WHERE branch = 'child' AND base_branch = 'main'", 1),
        ] {
            let prepared = rtdb_sql::prepare_in(sql, &catalog, &PrepareOptions::default(), &memory).unwrap();
            let context = QueryContext::new(catalog.clone(), Arc::clone(&memory), Timestamp(40), "UTC", QueryOptions::default(), &cancel).unwrap();
            let mut cursor = PreparedQuery::from_prepared(prepared, &memory).unwrap().execute(context, Vec::new()).await.unwrap();
            let result = cursor.next_batch().await.unwrap().unwrap();
            let count = result.batch().column(0).as_any().downcast_ref::<arrow_array::Int64Array>().unwrap();
            assert_eq!(count.values().as_ref(), [expected]);
        }
    }
}

#[test]
fn row_visibility_projection_ignores_generated_hidden_histories() {
    fn assert_same(public: &TransactState, mixed: &TransactState, scope: &LabelScope) {
        let a = public.index().project_main_visibility(scope).unwrap();
        let b = mixed.index().project_main_visibility(scope).unwrap();
        assert_eq!(a.index().head(), b.index().head());
        assert_eq!(a.changes(), b.changes());
        for group in a.changes() {
            let basis = group.cut.basis;
            let view = |index: &BranchIndex| -> Vec<_> {
                let view = index.view(MAIN_BRANCH, At::Exactly(basis), Layer::Merged, Timestamp(0)).unwrap();
                view.ids(&table()).into_iter().filter_map(|id| {
                    let event = view.row(&table(), id, Timestamp(0))?;
                    Some((id.clone(), event.cut, event.image_at(Timestamp(0))?.clone()))
                }).collect()
            };
            assert_eq!(view(a.index()), view(b.index()));
        }
    }

    let scope = LabelScope { read: BTreeSet::from([vec![1]]), ..LabelScope::default() };
    for seed in 0u64..32 {
        let mut pseudorandom = seed;
        let mut public = TransactState::new(INCARNATION);
        let mut mixed = TransactState::new(INCARNATION);
        let declare = request(0, vec![declare_visibility()]);
        commit(&mut public, 1, &declare);
        commit(&mut mixed, 1, &declare);
        let mut public_position = 1;
        let mut mixed_position = 1;
        for step in 1u8..=12 {
            pseudorandom = pseudorandom.wrapping_mul(6364136223846793005).wrapping_add(1);
            for offset in 0..(pseudorandom >> 63) + 1 {
                mixed_position += 1;
                let private = if offset == 0 {
                    let at = Timestamp(40 + (pseudorandom % 13) as i64);
                    let valid = Interval::new(at, at.next().unwrap()).unwrap();
                    labelled_put(MAIN_BRANCH, (pseudorandom % 3) as i64, 2, valid)
                } else {
                    labelled_put(MAIN_BRANCH, 100 + step as i64, 2, Interval::ALL)
                };
                commit(&mut mixed, mixed_position, &request(100 + mixed_position as u8, vec![private]));
            }
            assert_same(&public, &mixed, &scope);

            let valid = Interval::new(Timestamp(-20), Timestamp(20)).unwrap();
            let authorized = request(step, vec![labelled_put(MAIN_BRANCH, (pseudorandom % 3) as i64, 1, valid)]);
            public_position += 1;
            mixed_position += 1;
            commit(&mut public, public_position, &authorized);
            commit(&mut mixed, mixed_position, &authorized);
            assert_same(&public, &mixed, &scope);
        }
        let checkpoint = mixed.encode_checkpoint().unwrap();
        let recovered = TransactState::decode_checkpoint(&checkpoint, mixed.index().head()).unwrap();
        assert_same(&public, &recovered, &scope);
    }
}

#[test]
fn row_visibility_projection_reports_a_hidden_winner_as_only_a_visible_removal() {
    let mut state = TransactState::new(INCARNATION);
    let scope = LabelScope { read: BTreeSet::from([vec![1]]), ..LabelScope::default() };
    let valid = Interval::new(Timestamp(10), Timestamp(20)).unwrap();
    commit(&mut state, 1, &request(1, vec![declare_visibility(), labelled_put(MAIN_BRANCH, 1, 1, valid)]));
    commit(&mut state, 2, &request(2, vec![labelled_put(MAIN_BRANCH, 1, 2, Interval::ALL)]));
    let projected = state.index().project_main_visibility(&scope).unwrap();
    let [opened, masked] = projected.changes() else { panic!("expected a visible put and removal"); };
    assert_eq!(opened.cut.system_time, Timestamp(1));
    assert_eq!(masked.cut.system_time, Timestamp(2));
    let [row] = masked.rows.as_slice() else { panic!("expected one masked interval"); };
    assert_eq!(row.valid, valid);
    assert!(row.before.is_some());
    assert!(row.after.is_none());
    let view = projected.index().view(MAIN_BRANCH, At::Latest, Layer::Merged, Timestamp(15)).unwrap();
    assert!(view.row(&table(), &EntityId::Integer(1), Timestamp(15)).is_none());
    assert!(projected.index().exact(state.index().head().basis).is_err());
    let other = LabelScope { read: BTreeSet::from([vec![2]]), ..LabelScope::default() };
    let other = state.index().project_main_visibility(&other).unwrap();
    assert!(other.index().exact(masked.cut.basis).is_err());
}

#[tokio::test]
async fn row_visibility_supplies_only_projected_versions_to_sql_aggregates() {
    use rtdb_columnar::MemoryBudget;
    use rtdb_query::{CatalogSnapshot, DatabaseSnapshot, PreparedQuery, QueryContext, QueryOptions};
    use rtdb_sql::PrepareOptions;
    use rtdb_storage::{cache::BufferPool, object_store::MemoryStore};
    use tokio_util::sync::CancellationToken;

    let mut state = TransactState::new(INCARNATION);
    commit(&mut state, 1, &request(1, vec![declare_visibility(), labelled_put(MAIN_BRANCH, 1, 1, Interval::ALL),
        labelled_put(MAIN_BRANCH, 2, 2, Interval::ALL)]));
    let masked = Interval::new(Timestamp(10), Timestamp(20)).unwrap();
    commit(&mut state, 2, &request(2, vec![labelled_put(MAIN_BRANCH, 1, 2, masked)]));
    let scope = LabelScope { read: BTreeSet::from([vec![1]]), ..LabelScope::default() };
    let projected = state.index().project_main_visibility(&scope).unwrap();
    let memory = MemoryBudget::new(1 << 24);
    let storage = Arc::new(BufferPool::new(Arc::new(MemoryStore::default()), 1 << 20));
    let cancel = CancellationToken::new();
    for (group, expected) in projected.changes().iter().zip([1, 0]) {
        let now = Timestamp(15);
        let view = projected.index().view(MAIN_BRANCH, At::Exactly(group.cut.basis), Layer::Merged, now).unwrap();
        let snapshot = rtdb_query::branch_snapshot(&view, &memory).unwrap();
        let database = DatabaseSnapshot { partitions: vec![snapshot], storage: Arc::clone(&storage) };
        let catalog = CatalogSnapshot::new("xtdb", BTreeMap::from([("xtdb".into(), database)]), false).unwrap();
        let prepared = rtdb_sql::prepare_in("SELECT count(*) FROM docs", &catalog, &PrepareOptions::default(), &memory).unwrap();
        let context = QueryContext::new(catalog, Arc::clone(&memory), now, "UTC", QueryOptions::default(), &cancel).unwrap();
        let mut cursor = PreparedQuery::from_prepared(prepared, &memory).unwrap().execute(context, Vec::new()).await.unwrap();
        let result = cursor.next_batch().await.unwrap().unwrap();
        let count = result.batch().column(0).as_any().downcast_ref::<arrow_array::Int64Array>().unwrap();
        assert_eq!(count.values().as_ref(), [expected]);
    }
}

#[test]
fn row_visibility_scopes_otherwise_effects_and_receipts() {
    let mut state = TransactState::new(INCARNATION);
    commit(&mut state, 1, &request(2, vec![declare_visibility(), labelled_put(MAIN_BRANCH, 1, 2, Interval::ALL)]));
    let scope = LabelScope { read: BTreeSet::from([vec![1]]), write: BTreeSet::from([vec![1]]) };
    let authority = ScopedTransact { labels: &scope, receipt_namespace: [3; 32] };
    let other = ScopedTransact { receipt_namespace: [4; 32], ..authority };

    let mut guarded = request(2, vec![labelled_put(MAIN_BRANCH, 2, 1, Interval::ALL)]);
    guarded.guards.push(Guard::Version {
        branch: MAIN_BRANCH.into(), table: table(), id: EntityId::Integer(1), valid_at: None, expect: Version::Absent,
    });
    let resolve = |state: &TransactState, request: &Transact, position, authority| {
        let Resolution::Append(prepared) = state.resolve_scoped(
            request, position, Timestamp(40), MULTI, &claims(), authority,
        ).unwrap() else { panic!("expected append"); };
        prepared
    };
    let prepared = resolve(&state, &guarded, 2, authority);
    let receipt = apply(&mut state, 2, prepared.record()).unwrap();
    assert_eq!(receipt.outcome, Outcome::Otherwise { failed: vec![0] });
    assert_eq!(state.tx_status(&guarded.key).unwrap().basis, basis(1));
    assert_eq!(state.tx_status_scoped(&guarded.key, authority).unwrap().basis, basis(2));
    assert_eq!(state.tx_status_scoped(&guarded.key, other).unwrap_err().code, "rtdb/unknown-transaction");

    guarded.otherwise.push(labelled_put(MAIN_BRANCH, 1, 1, Interval::ALL));
    let prepared = resolve(&state, &guarded, 3, other);
    let receipt = apply(&mut state, 3, prepared.record()).unwrap();
    assert!(matches!(&receipt.outcome, Outcome::Refused { error } if error.code == "rtdb/write-scope"));

    let before = state.index().head();
    let checkpoint = state.encode_checkpoint().unwrap();
    let recovered = TransactState::decode_checkpoint(&checkpoint, before).unwrap();
    assert_eq!(recovered.tx_status(&guarded.key).unwrap().basis, basis(1));
    assert_eq!(recovered.tx_status_scoped(&guarded.key, authority).unwrap().basis, basis(2));
    assert_eq!(recovered.tx_status_scoped(&guarded.key, other).unwrap().basis, basis(3));
}

#[test]
fn row_visibility_scoped_claims_check_hidden_effects_without_returning_them() {
    let mut state = TransactState::new(INCARNATION);
    commit(&mut state, 1, &request(1, vec![declare_visibility(), labelled_put(MAIN_BRANCH, 1, 1, Interval::ALL)]));
    let scope = LabelScope { read: BTreeSet::from([vec![1]]), ..LabelScope::default() };
    let caller = ScopedTransact { labels: &scope, receipt_namespace: [2; 32] };
    let evidence = ClaimScope { branch: MAIN_BRANCH.into(), basis: basis(1), layer: Layer::Merged };
    let claim = claims().seal_scoped(&evidence, &scope).unwrap();
    let mut validation = request(3, vec![]);
    validation.guards.push(Guard::Unchanged(claim));
    let validate = |state: &TransactState, request: &Transact, authority: ScopedTransact<'_>| {
        let sealer = claims();
        let verifier = sealer.scoped_verifier(authority.labels);
        let Resolution::Answer(receipt) = state.resolve_scoped(request, 3, Timestamp(30), DEFAULT, &verifier, authority).unwrap()
            else { panic!("expected validation receipt"); };
        state.project_receipt(receipt, authority.labels).unwrap()
    };
    let first = validate(&state, &validation, caller);
    assert_eq!(first.outcome, Outcome::Then);
    commit(&mut state, 2, &request(2, vec![labelled_put(MAIN_BRANCH, 2, 2, Interval::ALL)]));
    let second = validate(&state, &validation, caller);
    assert_eq!(second.outcome, Outcome::Otherwise { failed: vec![0] });
    assert_eq!(first.basis, second.basis);
    assert_eq!(first.system_time, second.system_time);

    let foreign = LabelScope::default();
    let wrong = validate(&state, &validation, ScopedTransact { labels: &foreign, ..caller });
    assert!(matches!(wrong.outcome, Outcome::Refused { error } if error.code == "rtdb/invalid-claim"));
    validation.guards[0] = Guard::Unchanged(claims().seal(&evidence).unwrap());
    assert!(matches!(validate(&state, &validation, caller).outcome, Outcome::Refused { error } if error.code == "rtdb/invalid-claim"));
}

#[test]
fn derived_custody_placement_uses_the_earlier_original_in_the_accepting_arm() {
    let group = [8; 16];
    let original_id = [9; 16];
    let derived_id = [10; 16];
    let inline = DerivedCustodyReservation {
        original_placement_id: original_id, link: [11; 16], review_sha256: [12; 32],
        carrier_sha256: [13; 32], link_sha256: [14; 32],
    };
    let original = custody_carrier(group, 1, original_id);
    let mut derived = custody_carrier(group, 2, derived_id);
    let Op::PlaceCustodyRow { row, placement, .. } = &mut derived else { unreachable!() };
    row.protected_columns.push("link".into());
    placement.link_column = Some("link".into());
    placement.commitments = Some(CustodyPlacementCommitments {
        carrier_sha256: inline.carrier_sha256, link_sha256: Some(inline.link_sha256),
    });
    placement.derived = Some(inline);

    let mut state = TransactState::new(INCARNATION);
    let create = Op::CreateCustodyGroup { group };
    for (at, ops) in [
        (1, vec![create.clone(), derived.clone(), original.clone()]),
        (2, vec![create.clone(), original.clone(), derived.clone(), derived.clone()]),
    ] {
        let receipt = commit_custody(&mut state, at, &request(at as u8, ops));
        assert!(matches!(receipt.outcome, Outcome::Refused { error } if error.code == "rtdb/custody-placement"));
        assert!(state.index().custody_inventory(group).is_none());
    }
    let publish = request(3, vec![create, put(MAIN_BRANCH, 99, "before"), original, derived.clone()]);
    let receipt = commit_custody(&mut state, 3, &publish);
    assert_eq!(receipt.outcome, Outcome::Then);
    let checkpoint = state.encode_checkpoint().unwrap();
    let mut state = TransactState::decode_checkpoint(&checkpoint, state.index().head()).unwrap();
    let view = state.index().view(MAIN_BRANCH, At::Latest, Layer::Merged, receipt.system_time).unwrap();
    let entries = view.custody_placements().collect::<Vec<_>>();
    assert_eq!(entries.len(), 2);
    let original = entries.iter().find(|entry| entry.placement_id == original_id).unwrap();
    let derived_entry = entries.iter().find(|entry| entry.placement_id == derived_id).unwrap();
    let occurrence = derived_entry.occurrence.unwrap();
    assert_eq!(original.occurrence.unwrap().ordinal, 2);
    assert_eq!((derived_entry.enrolled, occurrence.written, occurrence.ordinal), (receipt.basis, receipt.basis, 3));
    assert_eq!(occurrence.receipt_key, receipt.key);
    assert_eq!(occurrence.reservation, derived_entry.reservation);
    assert!(occurrence.reservation.is_some());
    let (origin, read) = state.index().custody_read_occurrence(receipt.basis, group, occurrence.commitment(group)).unwrap();
    assert_eq!(origin, original.occurrence.unwrap().commitment(group));
    assert_eq!(read, occurrence);
    let replay = state.tx_status(&publish.key).unwrap();
    assert_eq!(replay, Receipt { replayed: true, ..receipt });

    let Op::PlaceCustodyRow { placement, .. } = &mut derived else { unreachable!() };
    placement.placement_id = [15; 16];
    placement.derived.as_mut().unwrap().link = [16; 16];
    let late = commit_custody(&mut state, 4, &request(4, vec![derived]));
    assert!(matches!(late.outcome, Outcome::Refused { error } if error.code == "rtdb/custody-placement"));
    let inventory_sha256 = state.index().custody_inventory(group).unwrap().sha256;
    let revoke = request(5, vec![Op::RevokeCustodyGroup { group, inventory_sha256 }]);
    assert_eq!(commit_custody(&mut state, 5, &revoke).outcome, Outcome::Then);
    assert!(state.index().custody_read_occurrence(basis(3), group, origin).is_err());
    let retried = state.resolve(&publish, 6, Timestamp(60), &[ROW_CUSTODY], &claims()).unwrap();
    assert!(matches!(retried, Resolution::Answer(receipt) if receipt == replay));
}

#[test]
fn moved_custody_placement_compares_relative_validity_at_its_own_ordered_clock() {
    let group = [8; 16];
    let mut state = TransactState::new(INCARNATION);
    let root = custody_carrier(group, 1, [9; 16]);
    assert_eq!(commit_custody(&mut state, 1, &request(1, vec![Op::CreateCustodyGroup { group }, root])).outcome, Outcome::Then);
    let view = state.index().view(MAIN_BRANCH, At::Latest, Layer::Merged, Timestamp(10)).unwrap();
    let original = view.custody_placements().next().unwrap().occurrence.unwrap().commitment(group);
    let valid = ValidTime::new(ValidTimeBound::TransactionMicros(0), ValidTimeBound::Instant(Timestamp::MAX)).unwrap();
    let reservation = CustodyReservation {
        original, source: original, destination: [10; 16], link: [11; 16],
        target: CustodyTarget { branch: "copy".into(), table: table(), id: EntityId::Integer(2), valid },
        review_sha256: [12; 32], carrier_sha256: [13; 32], link_sha256: [14; 32],
    };
    let digest = reservation.commitment(INCARNATION, group);
    let reserve = Op::ReserveCustodyPlacement { group, reservation: reservation.clone() };
    let mut moved = custody_carrier(group, 2, reservation.destination);
    let Op::PlaceCustodyRow { branch, row, placement, .. } = &mut moved else { unreachable!() };
    *branch = "copy".into();
    row.valid = Some(valid);
    row.protected_columns.push("link".into());
    placement.reservation = Some(digest);
    placement.link_column = Some("link".into());
    placement.commitments = Some(CustodyPlacementCommitments {
        carrier_sha256: reservation.carrier_sha256, link_sha256: Some(reservation.link_sha256),
    });
    assert_eq!(commit_custody(&mut state, 2, &request(2, vec![fork("copy", 1)])).outcome, Outcome::Then);
    let early = commit_custody(&mut state, 3, &request(3, vec![reserve.clone(), moved.clone()]));
    assert!(matches!(early.outcome, Outcome::Refused { error } if error.code == "rtdb/custody-placement"));
    assert_eq!(commit_custody(&mut state, 4, &request(4, vec![reserve])).outcome, Outcome::Then);
    let checkpoint = state.encode_checkpoint().unwrap();
    let mut state = TransactState::decode_checkpoint(&checkpoint, state.index().head()).unwrap();
    let mut stale = moved.clone();
    let Op::PlaceCustodyRow { row, .. } = &mut stale else { unreachable!() };
    row.valid = Some(valid.resolve(Timestamp(40)).unwrap().into());
    let refused = commit_custody(&mut state, 5, &request(5, vec![stale]));
    assert!(matches!(refused.outcome, Outcome::Refused { error } if error.code == "rtdb/custody-placement"));
    let applied = commit_custody(&mut state, 6, &request(6, vec![moved]));
    assert_eq!(applied.outcome, Outcome::Then);
    let view = state.index().view("copy", At::Latest, Layer::Local, applied.system_time).unwrap();
    let enrolled = view.custody_placements().find(|entry| entry.placement_id == reservation.destination).unwrap();
    let occurrence = enrolled.occurrence.unwrap();
    assert_eq!(enrolled.enrolled, basis(4));
    assert_eq!(occurrence.target.valid.lower(), applied.system_time);
    assert_eq!(occurrence.target.valid.upper(), Timestamp::MAX);
    assert_eq!(occurrence.receipt_key, applied.key);
}

fn custody_carrier(group: CustodyGroupId, id: i64, placement_id: CustodyPlacementId) -> Op {
    Op::PlaceCustodyRow {
        branch: MAIN_BRANCH.into(), table: table(),
        row: Row {
            id: EntityId::Integer(id), valid: Some(Interval::ALL.into()), cells: StructFields::new(),
            custody_group: Some(group), protected_columns: vec!["carrier".into()],
            custody_payload: Some(CustodyPayload { binding: [3; 32], envelope: placement_id.to_vec() }),
        },
        placement: CustodyPlacement {
            placement_id, reservation: None, derived: None, carrier_column: "carrier".into(), link_column: None,
            commitments: Some(CustodyPlacementCommitments { carrier_sha256: [7; 32], link_sha256: None }),
        },
    }
}

#[test]
fn reviewed_custody_landing_orders_the_exact_reservation_and_keeps_ancestor_fences() {
    use rtdb_index::branches::{CustodyCarrierAuthority, CustodyReleasePhase, CustodyReleaseRegistration, CustodyResponsePart};
    use std::num::NonZeroU64;

    let group = [8; 16];
    let features = [ROW_CUSTODY, TRANSACT_REQUIRES];
    let transact = |state: &mut TransactState, at, request: &Transact| {
        let prepared = plan(state, request, at, at as i64 * 10, &features);
        apply(state, at, prepared.record()).unwrap()
    };
    let mut state = TransactState::new(INCARNATION);
    commit(&mut state, 1, &request(1, vec![put(MAIN_BRANCH, 99, "writer")]));
    commit(&mut state, 2, &request(2, vec![fork("author", 1), fork("other", 1)]));
    let mut original = custody_carrier(group, 1, [9; 16]);
    let Op::PlaceCustodyRow { branch, .. } = &mut original else { unreachable!() };
    *branch = "author".into();
    transact(&mut state, 3, &request(3, vec![Op::CreateCustodyGroup { group }, original]));
    let child = |child: &str, parent: &str, at| Op::Fork {
        child: child.into(), from: (parent.into(), basis(at)), writable: true, expires_at: None,
    };
    commit(&mut state, 4, &request(4, vec![child("review", "author", 3)]));
    commit(&mut state, 5, &request(5, vec![child("retained", "review", 4)]));
    commit(&mut state, 6, &request(6, vec![Op::DropBranch { branch: "author".into() }]));
    let original = state.index().view(MAIN_BRANCH, At::Latest, Layer::Merged, Timestamp(60)).unwrap()
        .custody_placements().next().unwrap().occurrence.unwrap().commitment(group);
    let (source, _, _) = state.index().custody_review_at("review", basis(6), Timestamp(30), group, original).unwrap();
    assert!(state.index().custody_review_at("other", basis(6), Timestamp(30), group, original).is_err());
    let reservation = CustodyReservation {
        original, source: original, destination: [10; 16], link: [11; 16],
        target: CustodyTarget { branch: MAIN_BRANCH.into(), table: table(), id: EntityId::Integer(2), valid: Interval::ALL.into() },
        review_sha256: [12; 32], carrier_sha256: [13; 32], link_sha256: [14; 32],
    };
    let writer = Guard::Version {
        branch: MAIN_BRANCH.into(), table: table(), id: EntityId::Integer(99),
        valid_at: Some(Timestamp(10)), expect: Version::Written(basis(1)),
    };
    let reviewed_request = |key, op| {
        let mut request = request(key, vec![op]);
        request.require.push(REVIEWED_CUSTODY_PLACEMENT.into());
        request.requires.push(writer.clone());
        request
    };
    let mut reserve = reviewed_request(7, Op::ReserveReviewedCustodyPlacement {
        group, reservation: reservation.clone(), source: source.clone(), read_proof: vec![1],
    });
    reserve.requires.push(Guard::Unchanged(claims().seal(&ClaimScope {
        branch: source.branch.clone(), basis: source.basis, layer: Layer::Merged,
    }).unwrap()));
    let reserved = transact(&mut state, 7, &reserve);
    assert_eq!(reserved.outcome, Outcome::Then);
    let placement_commitment = state.index().view(MAIN_BRANCH, At::Latest, Layer::Merged, Timestamp(70)).unwrap()
        .custody_placements().find(|entry| entry.placement_id == reservation.destination).unwrap().reservation.unwrap();
    let Op::PlaceCustodyRow { table, mut row, mut placement, .. } = custody_carrier(group, 2, reservation.destination)
        else { unreachable!() };
    row.protected_columns.push("link".into());
    placement.reservation = Some(placement_commitment);
    placement.link_column = Some("link".into());
    placement.commitments = Some(CustodyPlacementCommitments {
        carrier_sha256: reservation.carrier_sha256, link_sha256: Some(reservation.link_sha256),
    });
    let bypass = request(8, vec![Op::PlaceCustodyRow {
        branch: MAIN_BRANCH.into(), table: table.clone(), row: row.clone(), placement: placement.clone(),
    }]);
    assert!(matches!(transact(&mut state, 8, &bypass).outcome, Outcome::Refused { .. }));
    let landing = |key, reserve_key| reviewed_request(key, Op::LandCustodyBranch {
        branch: "review".into(), placements: vec![ReviewedCustodyPlacement {
            table: table.clone(), row: row.clone(), placement: placement.clone(), reserved_at: reserved.basis, reserve_key,
        }],
    });
    assert!(matches!(transact(&mut state, 9, &landing(9, vec![99; 16])).outcome, Outcome::Refused { .. }));
    let revoke = request(11, vec![Op::RevokeCustodyGroup {
        group, inventory_sha256: state.index().custody_inventory(group).unwrap().sha256,
    }]);
    let accept = landing(10, reserved.key.clone());
    let mut fenced_first = state.clone();
    assert_eq!(transact(&mut fenced_first, 11, &revoke).outcome, Outcome::Then);
    assert!(matches!(transact(&mut fenced_first, 12, &accept).outcome, Outcome::Refused { .. }));
    assert!(fenced_first.index().active_names(Timestamp(120)).any(|branch| branch == "review"));

    let applied = transact(&mut state, 10, &accept);
    assert_eq!(applied.outcome, Outcome::Then);
    assert!(matches!(transact(&mut state, 11, &revoke).outcome,
        Outcome::Refused { error } if error.code == "rtdb/custody-inventory-changed"));
    let checkpoint = state.encode_checkpoint().unwrap();
    let mut state = TransactState::decode_checkpoint(&checkpoint, state.index().head()).unwrap();
    let root = state.index().view(MAIN_BRANCH, At::Exactly(applied.basis), Layer::Merged, Timestamp(110)).unwrap();
    let entry = root.custody_placements().find(|entry| entry.placement_id == reservation.destination).unwrap();
    assert_eq!(entry.reviewed.unwrap().0.receipt_key, reserved.key);
    assert_eq!(entry.occurrence.unwrap().receipt_key, applied.key);
    assert_eq!(entry.occurrence.unwrap().written, applied.basis);
    assert!(root.lineage().iter().any(|entry| entry.branch == "review" && entry.dropped == Some(applied.basis)));
    assert_eq!(state.tx_status(&reserved.key).unwrap(), Receipt { replayed: true, ..reserved });
    assert_eq!(state.tx_status(&applied.key).unwrap(), Receipt { replayed: true, ..applied });
    assert!(visible(&state, "retained", Layer::Merged, 110).contains(&1));
    let registration = CustodyReleaseRegistration {
        authority: CustodyCarrierAuthority {
            incarnation: INCARNATION, source_history: [15; 32], installation: [16; 16], registry: [17; 32], original_writer: [18; 32],
        },
        group, original, occurrence: original, carrier_receipt_sha256: [19; 32], expires_at: Timestamp(200),
        part: CustodyResponsePart {
            transport_history: [20; 16], producer: [21; 16], consumer: [22; 16], response: [23; 16], ordinal: NonZeroU64::MIN,
        },
    };
    let release = |phase| TrustedCustodyRelease {
        release: CustodyRelease { registration, phase },
        writer: CustodyWriterFence { table: table.clone(), id: EntityId::Integer(99), valid_at: Timestamp(10), written: basis(1) },
    }.into_request();
    assert_eq!(commit(&mut state, 12, &release(CustodyReleasePhase::Private)).outcome, Outcome::Then);
    assert_eq!(commit(&mut state, 13, &release(CustodyReleasePhase::Promoted)).outcome, Outcome::Then);
    let revoke = request(14, vec![Op::RevokeCustodyGroup {
        group, inventory_sha256: state.index().custody_inventory(group).unwrap().sha256,
    }]);
    assert_eq!(transact(&mut state, 14, &revoke).outcome, Outcome::Then);
    assert!(!visible(&state, "retained", Layer::Merged, 140).contains(&1));
    assert!(!visible(&state, MAIN_BRANCH, Layer::Merged, 140).contains(&2));
    assert!(!state.index().custody_releases_drained(group));
    let dispose = release(CustodyReleasePhase::Disposed { evidence_sha256: [24; 32] });
    assert_eq!(commit(&mut state, 15, &dispose).outcome, Outcome::Then);
    assert!(state.index().custody_releases_drained(group));
    assert!(matches!(state.resolve(&accept, 16, Timestamp(160), &features, &claims()).unwrap(),
        Resolution::Answer(receipt) if receipt.replayed && receipt.basis == basis(10)));
}

fn commit_custody(state: &mut TransactState, at: u64, request: &Transact) -> Receipt {
    let prepared = plan(state, request, at, at as i64 * 10, &[ROW_CUSTODY]);
    apply(state, at, prepared.record()).unwrap()
}

#[test]
fn custody_read_contributor_follows_the_enrolled_write_through_branch_inheritance() {
    let group = [8; 16];
    let mut state = TransactState::new(INCARNATION);
    let carrier = custody_carrier(group, 1, [9; 16]);
    let Op::PlaceCustodyRow { row, .. } = &carrier else { unreachable!() };
    let duplicate = Op::Put { branch: MAIN_BRANCH.into(), table: table(), rows: vec![row.clone()], if_absent: false };
    assert_eq!(commit_custody(&mut state, 1, &request(1, vec![
        Op::CreateCustodyGroup { group }, carrier, duplicate,
    ])).outcome, Outcome::Then);
    assert_eq!(commit_custody(&mut state, 2, &request(2, vec![fork("child", 1)])).outcome, Outcome::Then);
    let checkpoint = state.encode_checkpoint().unwrap();
    let state = TransactState::decode_checkpoint(&checkpoint, state.index().head()).unwrap();
    let view = state.index().view("child", At::Latest, Layer::Merged, Timestamp(20)).unwrap();
    let table = table();
    let history = view.history(&table, &EntityId::Integer(1));
    assert_eq!(history.len(), 2);
    let entry = view.custody_placements().next().unwrap();
    let occurrence = entry.occurrence.unwrap();
    let commitment = occurrence.commitment(group);
    assert_eq!(view.custody_event_contributor(&table, history[0]), Some((group, commitment)));
    assert_eq!(view.custody_event_contributor(&table, history[1]), None);
    let (original, retained) = state.index().custody_read_occurrence(view.cut().basis, group, commitment).unwrap();
    assert_eq!(original, commitment);
    assert_eq!(retained.target.branch, MAIN_BRANCH);
    assert_eq!(retained.ordinal, 1);
    assert_eq!(state.tx_status(&retained.receipt_key).unwrap().basis, basis(1));
}

#[test]
fn custody_reservation_activation_and_release_share_the_revocation_order() {
    use std::num::NonZeroU64;
    use rtdb_index::branches::{CustodyCarrierAuthority, CustodyReleasePhase, CustodyReleaseRegistration, CustodyResponsePart};

    let group = [8; 16];
    let features = [LINEARIZABLE, ROW_CUSTODY, TRANSACT_REQUIRES];
    let mut state = TransactState::new(INCARNATION);
    let write = |state: &mut TransactState, at, request: &Transact| {
        let prepared = plan(state, request, at, at as i64 * 10, &features);
        apply(state, at, prepared.record()).unwrap()
    };
    let place = |branch: &str, stage: CustodyPlacementId, reservation, valid, carrier_sha256, link_sha256: Option<[u8; 32]>| {
        Op::PlaceCustodyRow {
            branch: branch.into(), table: table(),
            row: Row {
                id: EntityId::Integer(1), valid: Some(ValidTime::Literal(valid)), cells: StructFields::new(),
                custody_group: Some(group), custody_payload: Some(CustodyPayload { binding: [3; 32], envelope: vec![stage[0]] }),
                protected_columns: if link_sha256.is_some() { vec!["carrier".into(), "link".into()] } else { vec!["carrier".into()] },
            },
            placement: CustodyPlacement {
                placement_id: stage, reservation, derived: None, carrier_column: "carrier".into(), link_column: link_sha256.map(|_| "link".into()),
                commitments: Some(CustodyPlacementCommitments { carrier_sha256, link_sha256 }),
            },
        }
    };
    let valid = Interval::new(Timestamp(0), Timestamp(1_000)).unwrap();
    let original_id = [11; 16];
    assert_eq!(write(&mut state, 1, &request(1, vec![Op::CreateCustodyGroup { group }, put(MAIN_BRANCH, 99, "writer"),
        place(MAIN_BRANCH, original_id, None, valid, [7; 32], None)])).outcome, Outcome::Then);
    let occurrence_at = |state: &TransactState, stage| {
        let view = state.index().view(MAIN_BRANCH, At::Latest, Layer::Merged, Timestamp(30)).unwrap();
        view.custody_placements().find(|entry| entry.placement_id == stage).unwrap().occurrence.unwrap().clone()
    };
    let original = occurrence_at(&state, original_id).commitment(group);
    let plan_before_reserving = state.index().custody_inventory(group).unwrap().sha256;
    let reservation = CustodyReservation {
        original, source: original, destination: [12; 16], link: [13; 16],
        target: CustodyTarget { branch: "copy".into(), table: table(), id: EntityId::Integer(1), valid: valid.into() },
        review_sha256: [15; 32], carrier_sha256: [16; 32], link_sha256: [17; 32],
    };
    let reserved = reservation.commitment(INCARNATION, group);
    assert_eq!(write(&mut state, 2, &request(2, vec![fork("copy", 1), Op::ReserveCustodyPlacement {
        group, reservation: reservation.clone(),
    }])).outcome, Outcome::Then);
    let pending_inventory = state.index().custody_inventory(group).unwrap();
    assert_eq!(pending_inventory.placements, 2);
    assert_ne!(pending_inventory.sha256, plan_before_reserving);
    let stale = |inventory_sha256| Op::RevokeCustodyGroup { group, inventory_sha256 };
    assert!(matches!(write(&mut state, 3, &request(3, vec![stale(plan_before_reserving)])).outcome,
        Outcome::Refused { error } if error.code == "rtdb/custody-inventory-changed"));
    let activate = |carrier| place("copy", reservation.destination, Some(reserved), valid, carrier, Some(reservation.link_sha256));
    assert!(matches!(write(&mut state, 4, &request(4, vec![activate([18; 32])])).outcome,
        Outcome::Refused { error } if error.code == "rtdb/custody-placement"));
    assert_eq!(state.index().custody_inventory(group).unwrap().sha256, pending_inventory.sha256);
    let activation = request(5, vec![activate(reservation.carrier_sha256)]);
    let mut fence_first = state.clone();
    assert_eq!(write(&mut fence_first, 5, &request(14, vec![stale(pending_inventory.sha256)])).outcome, Outcome::Then);
    assert!(matches!(write(&mut fence_first, 6, &activation).outcome,
        Outcome::Refused { error } if error.code == "rtdb/erased-under-view"));
    let fenced = fence_first.index().view(MAIN_BRANCH, At::Latest, Layer::Merged, Timestamp(60)).unwrap();
    assert!(fenced.custody_placements().find(|entry| entry.placement_id == reservation.destination).unwrap().occurrence.is_none());
    let first = write(&mut state, 5, &activation);
    assert_eq!(first.outcome, Outcome::Then);
    let active = occurrence_at(&state, reservation.destination);
    assert_eq!((active.written, active.ordinal, active.reservation), (first.basis, 1, Some(reserved)));
    assert!(matches!(write(&mut state, 6, &request(6, vec![activate(reservation.carrier_sha256)])).outcome,
        Outcome::Refused { error } if error.code == "rtdb/custody-placement"));
    assert!(matches!(write(&mut state, 7, &request(7, vec![stale(pending_inventory.sha256)])).outcome,
        Outcome::Refused { error } if error.code == "rtdb/custody-inventory-changed"));

    let registration = CustodyReleaseRegistration {
        authority: CustodyCarrierAuthority {
            incarnation: INCARNATION, source_history: [15; 32], installation: [16; 16], registry: [17; 32], original_writer: [18; 32],
        },
        group, original, occurrence: active.commitment(group), carrier_receipt_sha256: [31; 32], expires_at: Timestamp(120),
        part: CustodyResponsePart {
            transport_history: [19; 16], producer: [20; 16], consumer: [21; 16], response: [22; 16], ordinal: NonZeroU64::MIN,
        },
    };
    assert!(state.index().check_custody_carrier_receipt(registration, first.basis, &first.key).is_ok());
    assert!(state.index().check_custody_carrier_receipt(registration, first.basis, &[31; 16]).is_err());
    assert!(state.index().check_custody_carrier_receipt(registration, basis(1), &[1; 16]).is_err());
    let release = |phase| TrustedCustodyRelease {
        release: CustodyRelease { registration, phase },
        writer: CustodyWriterFence { table: table(), id: EntityId::Integer(99), valid_at: Timestamp(20), written: basis(1) },
    }.into_request();
    let stage = release(CustodyReleasePhase::Private);
    let mut displaced = state.clone();
    let mut replacement = put(MAIN_BRANCH, 99, "replacement");
    let Op::Put { rows, .. } = &mut replacement else { unreachable!() };
    rows[0].valid = Some(Interval::new(Timestamp(80), Timestamp::MAX).unwrap().into());
    assert_eq!(commit(&mut displaced, 8, &request(16, vec![replacement])).outcome, Outcome::Then);
    let view = displaced.index().view(MAIN_BRANCH, At::Latest, Layer::Local, Timestamp(90)).unwrap();
    assert_eq!(view.row(&table(), &EntityId::Integer(99), Timestamp(20)).unwrap().cut.basis, basis(1));
    assert!(matches!(commit(&mut displaced, 9, &stage).outcome,
        Outcome::Refused { error } if error.code == REQUIREMENT_FAILED));
    assert!(displaced.index().custody_release_phase(registration).unwrap().is_none());
    assert_eq!(commit(&mut state, 8, &stage).outcome, Outcome::Then);
    assert!(state.tx_status(&stage.key).is_err());
    assert_eq!(commit(&mut state, 9, &release(CustodyReleasePhase::Promoted)).outcome, Outcome::Then);
    let inventory = state.index().custody_inventory(group).unwrap();
    let revoke = request(10, vec![stale(inventory.sha256)]);
    let revocation = write(&mut state, 10, &revoke);
    assert_eq!(revocation.outcome, Outcome::Then);
    assert!(!state.index().custody_releases_drained(group));
    assert!(matches!(commit(&mut state, 11, &release(CustodyReleasePhase::Cancelled)).outcome,
        Outcome::Refused { error } if error.code == "rtdb/custody-release"));
    let terminal = CustodyReleasePhase::Disposed { evidence_sha256: [23; 32] };
    let dispose = release(terminal);
    let disposed = commit(&mut state, 12, &dispose);
    assert_eq!(disposed.outcome, Outcome::Then);
    let checkpoint = state.encode_checkpoint().unwrap();
    let state = TransactState::decode_checkpoint(&checkpoint, state.index().head()).unwrap();
    assert_eq!(state.index().custody_release_phase(registration).unwrap(), Some(terminal));
    assert!(state.index().custody_releases_drained(group));
    assert!(state.index().custody_release_phase(CustodyReleaseRegistration { expires_at: Timestamp(121), ..registration }).is_err());
    assert_eq!(state.index().custody_release_phase(CustodyReleaseRegistration { occurrence: original, ..registration }).unwrap(), None);
    for (request, prior) in [(activation, first), (revoke, revocation), (dispose, disposed)] {
        assert!(matches!(state.resolve(&request, 13, Timestamp(130), &features, &claims()).unwrap(),
            Resolution::Answer(replay) if replay.replayed && replay.basis == prior.basis && replay.outcome == prior.outcome));
    }
}

#[test]
fn custody_admission_orders_the_whole_part_and_preserves_its_drain_after_restart() {
    use std::num::NonZeroU64;
    use rtdb_index::branches::{CustodyCarrierAuthority, CustodyReleasePhase, CustodyReleaseRegistration, CustodyResponsePart};

    let features = [LINEARIZABLE, ROW_CUSTODY, TRANSACT_REQUIRES];
    let write = |state: &mut TransactState, at, request: &Transact| {
        let prepared = plan(state, request, at, at as i64 * 10, &features);
        apply(state, at, prepared.record()).unwrap()
    };
    let writer = CustodyWriterFence { table: table(), id: EntityId::Integer(99), valid_at: Timestamp(10), written: basis(1) };
    let authority = CustodyCarrierAuthority {
        incarnation: INCARNATION, source_history: [1; 32], installation: [2; 16], registry: [3; 32], original_writer: [4; 32],
    };
    let part = CustodyResponsePart {
        transport_history: [5; 16], producer: [6; 16], consumer: [7; 16], response: [8; 16], ordinal: NonZeroU64::MIN,
    };
    let phase = |registration, phase| TrustedCustodyRelease { release: CustodyRelease { registration, phase }, writer: writer.clone() }.into_request();
    let mut state = TransactState::new(INCARNATION);
    assert_eq!(write(&mut state, 1, &request(1, vec![put(MAIN_BRANCH, 99, "writer")])).outcome, Outcome::Then);
    let mut registrations = Vec::new();
    for (at, group) in [(2, [11; 16]), (3, [12; 16])] {
        let placement_id = [at as u8; 16];
        let placement = Op::PlaceCustodyRow {
            branch: MAIN_BRANCH.into(), table: table(),
            row: Row { id: EntityId::Integer(at as i64), valid: Some(Interval::ALL.into()), cells: StructFields::new(),
                custody_group: Some(group), custody_payload: Some(CustodyPayload { binding: [13; 32], envelope: vec![at as u8] }),
                protected_columns: vec!["carrier".into()] },
            placement: CustodyPlacement { placement_id, reservation: None, derived: None, carrier_column: "carrier".into(),
                link_column: None, commitments: Some(CustodyPlacementCommitments { carrier_sha256: [14; 32], link_sha256: None }) },
        };
        let carrier = write(&mut state, at, &request(at as u8, vec![Op::CreateCustodyGroup { group }, placement]));
        assert_eq!(carrier.outcome, Outcome::Then);
        let view = state.index().view(MAIN_BRANCH, At::Latest, Layer::Merged, carrier.system_time).unwrap();
        let original = view.custody_placements().find(|entry| entry.placement_id == placement_id).unwrap().occurrence.unwrap().commitment(group);
        registrations.push(CustodyReleaseRegistration { authority, group, original, occurrence: original, part,
            carrier_receipt_sha256: [at as u8; 32], expires_at: Timestamp(1_000) });
    }
    let admission = CustodyResponseAdmission { registrations: registrations.clone(), frame_sha256: [15; 32],
        read_proofs_sha256: Some([16; 32]), selected_basis: basis(3), key_generation: 7 };
    let admit = |admission| TrustedCustodyCommand::Admit(TrustedCustodyAdmission { admission, writer: writer.clone() }).into_request().unwrap();
    let exact = admit(admission.clone());
    assert!(Transact::decode_canonical_request(exact.canonical_request().unwrap().as_bytes()).is_err());
    for (at, registration) in [(4, registrations[0]), (6, registrations[1])] {
        assert_eq!(write(&mut state, at, &phase(registration, CustodyReleasePhase::Private)).outcome, Outcome::Then);
        let mut private = state.clone();
        assert!(matches!(write(&mut private, at + 1, &exact).outcome, Outcome::Refused { .. }));
        assert_eq!(write(&mut state, at + 1, &phase(registration, CustodyReleasePhase::Promoted)).outcome, Outcome::Then);
    }
    let revoke = |state: &TransactState, key, group| {
        let inventory_sha256 = state.index().custody_inventory(group).unwrap().sha256;
        request(key, vec![Op::RevokeCustodyGroup { group, inventory_sha256 }])
    };
    let mut fence_first = state.clone();
    let close = revoke(&fence_first, 20, registrations[1].group);
    assert_eq!(write(&mut fence_first, 8, &close).outcome, Outcome::Then);
    assert!(matches!(write(&mut fence_first, 9, &exact).outcome, Outcome::Refused { .. }));

    let terminal = CustodyReleasePhase::Disposed { evidence_sha256: [17; 32] };
    let mut disposed_first = state.clone();
    assert_eq!(write(&mut disposed_first, 8, &phase(registrations[1], terminal)).outcome, Outcome::Then);
    assert!(matches!(write(&mut disposed_first, 9, &exact).outcome, Outcome::Refused { .. }));
    let expired = plan(&state, &exact, 8, 1_000, &features);
    assert!(matches!(apply(&mut state.clone(), 8, expired.record()).unwrap().outcome,
        Outcome::Refused { error } if error.code == "rtdb/custody-release-cutoff"));

    let accepted = write(&mut state, 8, &exact);
    assert_eq!(accepted.outcome, Outcome::Then);
    assert!(!accepted.replayed);
    assert!(state.tx_status(&exact.key).is_err());
    for (at, registration) in [(9, registrations[0]), (10, registrations[1])] {
        let close = revoke(&state, at as u8, registration.group);
        assert_eq!(write(&mut state, at, &close).outcome, Outcome::Then);
        assert!(!state.index().custody_releases_drained(registration.group));
    }
    let checkpoint = state.encode_checkpoint().unwrap();
    let mut state = TransactState::decode_checkpoint(&checkpoint, state.index().head()).unwrap();
    assert!(matches!(state.resolve(&exact, 11, Timestamp(110), &features, &claims()).unwrap(),
        Resolution::Answer(receipt) if receipt.replayed && receipt.basis == accepted.basis));
    let changed_frame = admit(CustodyResponseAdmission { frame_sha256: [18; 32], ..admission.clone() });
    let changed_inventory = admit(CustodyResponseAdmission { registrations: vec![registrations[1]], ..admission });
    for changed in [changed_frame, changed_inventory] {
        assert_eq!(changed.key, exact.key);
        assert_eq!(state.resolve(&changed, 11, Timestamp(110), &features, &claims()).err().unwrap().code, "rtdb/idempotency-key");
    }
    for (at, registration) in [(11, registrations[0]), (12, registrations[1])] {
        assert!(!state.index().custody_releases_drained(registration.group));
        assert_eq!(write(&mut state, at, &phase(registration, terminal)).outcome, Outcome::Then);
        assert_eq!(state.index().custody_release_phase(registration).unwrap(), Some(terminal));
        assert!(state.index().custody_releases_drained(registration.group));
    }
}

fn every_shape() -> Transact {
    let cells = StructFields::from([
        ("z".into(), Cell::Value(Value::Struct(StructFields::from([
            ("b".into(), Value::F64(-0.0)), ("a".into(), Value::List(vec![Value::F32(1.5), Value::Null, Value::Utf8("x".into())].into())),
        ])))),
        ("a".into(), Cell::Value(Value::Map { entries: vec![(Value::Keyword(rtdb_types::Keyword::from_name("k")), Value::Binary(vec![1, 2]))], sorted: false })),
        ("d".into(), Cell::Value(Value::calendar_date(rtdb_types::CivilDate::parse_iso("+12000-01-02").unwrap(), rtdb_types::DateUnit::Day))),
        ("t".into(), Cell::TxTime),
    ]);
    let relative = ValidTime::new(ValidTimeBound::TransactionMicros(-5), ValidTimeBound::Instant(Timestamp::MAX)).unwrap();
    let row = Row {
        id: EntityId::Binary(vec![9; 3]), valid: Some(relative), cells, custody_group: Some([4; 16]),
        protected_columns: vec!["secret".into()], custody_payload: Some(CustodyPayload { binding: [5; 32], envelope: vec![6; 4] }),
    };
    Transact {
        key: vec![1; 16], require: vec![TRANSACT_REQUIRES.into(), LINEARIZABLE.into()],
        window: Window { not_before: Some(Timestamp(3)), before: None },
        guards: vec![Guard::Version { branch: MAIN_BRANCH.into(), table: table(), id: EntityId::Uuid([7; 16]), valid_at: None, expect: Version::Written(basis(2)) }],
        ops: vec![
            Op::Put { branch: MAIN_BRANCH.into(), table: table(), rows: vec![row], if_absent: true },
            Op::Delete { branch: MAIN_BRANCH.into(), table: table(), ids: vec![EntityId::Integer(-1)], valid: Some(ValidTime::Literal(Interval::from_micros(1, 2).unwrap())) },
            Op::Declare { table: table(), change: Declaration::Index(IndexDefinition { name: "by".into(), column: "a".into(), additional_columns: Vec::new() }) },
            Op::Store(StoreAppend { alternative: None, writes: vec![StoreWrite { key: vec![0; 16], value: None, key_stamp: Some(0), value_stamp: None }], bounds: vec![StoreBound { key: vec![1; 16], delta: -1, min: 0, max: 9 }], derives: Vec::new(), window: Window::default() }),
        ],
        otherwise: vec![Op::DropBranch { branch: "child".into() }],
        requires: Vec::new(), custody_request_digest: None, request_memory: None,
    }
}

#[test]
fn a_canonical_request_round_trips_every_field_shape_and_encodes_deterministically() {
    let request = every_shape();
    let canonical = request.canonical_request().unwrap();
    assert_eq!(request.canonical_request().unwrap(), canonical);
    let decoded = canonical.decode().unwrap();
    assert_eq!(decoded.canonical_request().unwrap(), canonical);
    assert_eq!(decoded.require, [LINEARIZABLE, TRANSACT_REQUIRES]);
    let Op::Put { rows, .. } = &decoded.ops[0] else { panic!("expected a Put"); };
    assert_eq!(rows[0].cells.keys().collect::<Vec<_>>(), ["a", "d", "t", "z"]);
    assert_eq!(rows[0].valid, request.ops.iter().find_map(|op| match op { Op::Put { rows, .. } => rows[0].valid, _ => None }));
    assert!(matches!(decoded.ops[3], Op::Store(_)));
}

#[test]
fn a_request_that_decodes_but_is_not_canonical_is_refused() {
    let mut request = request(1, Vec::new());
    request.require = vec!["a".into()];
    let canonical = request.canonical_request().unwrap();
    let bytes = canonical.as_bytes();
    // The key's length and bytes, then the one feature: its count, its length, "a".
    assert_eq!(&bytes[17..20], [1, 1, b'a']);
    let duplicated = [&bytes[..17], &[2, 1, b'a', 1, b'a'], &bytes[20..]].concat();
    let error = Transact::decode_canonical_request(&duplicated).unwrap_err();
    assert_eq!(error.message.as_deref(), Some("The logged transaction request is not canonical"));
    assert!(Transact::decode_canonical_request(&[bytes, &[0]].concat()).is_err());
    assert!(Transact::decode_canonical_request(serde_json::to_string(&request).unwrap().as_bytes()).is_err());
}

#[test]
fn a_transaction_record_round_trips_with_its_refusal_context_and_encodes_deterministically() {
    let request = every_shape();
    let error = Anomaly::incorrect("rtdb/test", "refused").with_context("detail", serde_json::json!({"n": 1, "s": [true, null]}));
    let record = TransactionRecord::Tx(ResolvedTransact {
        fingerprint: request.logical_sha256().unwrap(),
        receipt: Receipt {
            key: request.key.clone(), basis: basis(4), system_time: Timestamp(40), outcome: Outcome::Refused { error: error.clone() },
            replayed: false, erasure: Some(Erasure::Armed { unreadable_by: Timestamp(50) }), decision_clock: None, store_reading: None,
        },
        effects: Vec::new(), before: None, receipt_namespace: Some([3; 32]), admitted_at: Timestamp(39),
        workload: None, workload_digest: None, request: Some(request.canonical_request().unwrap()),
        timed_store: None,
    });
    let bytes = record.encode().unwrap();
    assert_eq!(record.encode().unwrap(), bytes);
    assert_eq!(bytes[0], RECORD_VERSION);
    let TransactionRecord::Tx(decoded) = TransactionRecord::decode(&bytes).unwrap() else { panic!("expected a Tx") };
    assert_eq!(decoded.receipt.outcome, Outcome::Refused { error });
    assert_eq!(decoded.canonical_request(), Some(&request.canonical_request().unwrap()));
    assert_eq!(TransactionRecord::Tx(decoded).encode().unwrap(), bytes);
    for terminal in [TransactionRecord::Settle { tx_lsn: 300 }, TransactionRecord::Refuse { tx_lsn: 1 }] {
        let bytes = terminal.encode().unwrap();
        assert_eq!(TransactionRecord::decode(&bytes).unwrap().encode().unwrap(), bytes);
    }
    let json = serde_json::to_vec(&(2u8, TransactionRecord::Settle { tx_lsn: 1 })).unwrap();
    assert_eq!(TransactionRecord::decode(&json).unwrap_err().code, "rtdb/transaction-version");
}

#[test]
fn derivation_work_bound_shares_one_declining_budget_across_primary_and_denial_and_publishes_nothing() {
    use ::store::derive::{Derive, DeriveEntry, DeriveInterval, DeriveLevel, DeriveMode, EntryKind};
    use ::store::persistence::derive_work::declared_derives;
    use rtdb_index::branches::store::{DeriveWorkBudget, Projection, StoreRead, claim_refused, resolve_derives};

    let mut state = TransactState::new(INCARNATION);
    let place = |family: u8, inner: &[u8]| {
        let world: Vec<u8> = [0u8; 16].iter().flat_map(|_| [0u8, 0xff]).chain([0u8, 1]).collect();
        [vec![0u8, 1, b'p', family], world, inner.to_vec()].concat()
    };
    let claim_id = place(32, b"claim/shared");
    let claim_derive = |row: &[u8]| {
        let manifest_prefix = place(16, row);
        Derive {
            levels: vec![DeriveLevel { prefix: manifest_prefix.clone(), through: None }],
            manifest_prefix,
            mode: DeriveMode::Replace {
                interval: DeriveInterval::from_stamp(i64::MAX),
                entries: vec![DeriveEntry {
                    kind: EntryKind::Claim,
                    identity: claim_id.clone(),
                    key_stamp: None,
                    key_instants: Vec::new(),
                    value_instants: Vec::new(),
                    enter_value: 1i64.to_be_bytes().to_vec(),
                    leave_value: (-1i64).to_be_bytes().to_vec(),
                }],
            },
        }
    };
    let denial_marker = place(17, b"idx/denied");
    let denial_manifest = place(16, b"denial\x04");
    let denial_derive = Derive {
        levels: vec![DeriveLevel { prefix: denial_manifest.clone(), through: None }],
        manifest_prefix: denial_manifest,
        mode: DeriveMode::Replace {
            interval: DeriveInterval::from_stamp(i64::MAX),
            entries: vec![DeriveEntry {
                kind: EntryKind::Marker,
                identity: denial_marker,
                key_stamp: None,
                key_instants: Vec::new(),
                value_instants: Vec::new(),
                enter_value: vec![7; 64],
                leave_value: Vec::new(),
            }],
        },
    };
    let make = |key: u8, derive: Derive, alternative: Option<StoreDenial>| Transact {
        key: vec![key; 16],
        require: Vec::new(),
        window: Window::default(),
        guards: Vec::new(),
        ops: vec![Op::Store(StoreAppend {
            writes: Vec::new(),
            bounds: Vec::new(),
            derives: vec![derive.encode()],
            window: Window::default(),
            alternative,
        })],
        otherwise: Vec::new(),
        requires: Vec::new(),
        custody_request_digest: None,
        request_memory: None,
    };

    // Establish an initial claimant at position 1.
    let first = plan(&state, &make(1, claim_derive(b"row1\x04"), None), 1, 100, DEFAULT);
    assert_eq!(apply(&mut state, 1, first.record()).unwrap().outcome, Outcome::Then);

    let resolve_budget = |state: &TransactState, req: &Transact, pos: u64, now: i64, capacity: u64| {
        let view = View {
            index: state.index(),
            durable_index: state.index(),
            receipts: &state.receipts,
            appointment_addresses: &state.appointment_addresses,
            pending: false,
        };
        let verifier = claims();
        TransactState::resolve_in_with_derive_capacity(
            view, req, pos, Timestamp(now), DEFAULT, &verifier, None, None, None, None, capacity,
        )
    };

    // 1. Primary + claim exhaustion returns definitive rtdb.store/derivation-work-bound,
    // never a partial claim refusal, writes, or receipt.
    let contender_derive = claim_derive(b"row2\x04");
    let contender = make(2, contender_derive.clone(), None);
    let declared = declared_derives([&contender_derive]);
    let err = resolve_budget(&state, &contender, 2, 200, declared - 1).err().expect("declared over budget");
    assert_eq!(err.code, STORE_DERIVATION_WORK_BOUND);
    assert_eq!(err.category, AnomalyCategory::Busy);
    assert!(state.tx_status(&contender.key).is_err());
    assert_eq!(state.index().head().basis.position(), 1);

    // Exhaust during claim read (after primary resolve_derives finishes, before claim collision is settled).
    let prior_view = state.index().view(MAIN_BRANCH, At::Latest, Layer::Merged, Timestamp(200)).unwrap();
    let stamp2 = StoreStamp { micros: 200, version: 2 };
    let mut probe = DeriveWorkBudget::admit([&contender_derive]).unwrap();
    let before = probe.remaining();
    let _primary_out = resolve_derives(&prior_view, std::slice::from_ref(&contender_derive), stamp2, &mut probe).unwrap();
    let primary_only = declared + (before - probe.remaining());
    let err = resolve_budget(&state, &contender, 2, 200, primary_only).err().expect("claim read over budget");
    assert_eq!(err.code, STORE_DERIVATION_WORK_BOUND);
    assert!(state.tx_status(&contender.key).is_err());

    // 2. Single declining reservation across primary + selected claim + denial derivation:
    // budget fits primary + claim judgement, and fits denial alone, but not both combined.
    let alt_write = StoreWrite { key: place(16, b"denial-write"), value: Some(b"denied".to_vec()), key_stamp: None, value_stamp: None };
    let with_denial = make(
        3,
        contender_derive.clone(),
        Some(StoreDenial {
            check: StoreDenialCheck::Claims(BTreeSet::from([claim_id.clone()])),
            writes: vec![alt_write.clone()],
            derives: vec![denial_derive.encode()],
        }),
    );
    let mut full_probe = DeriveWorkBudget::admit([&contender_derive, &denial_derive]).unwrap();
    let start_rem = full_probe.remaining();
    let primary_writes = resolve_derives(&prior_view, std::slice::from_ref(&contender_derive), stamp2, &mut full_probe).unwrap();
    assert_eq!(claim_refused(&prior_view, std::slice::from_ref(&contender_derive), &primary_writes, stamp2, |k| k != claim_id.as_slice(), &mut full_probe).unwrap(), None);
    assert_eq!(claim_refused(&prior_view, std::slice::from_ref(&contender_derive), &primary_writes, stamp2, |k| k == claim_id.as_slice(), &mut full_probe).unwrap(), Some(0));
    let before_denial = full_probe.remaining();
    resolve_derives(&prior_view, std::slice::from_ref(&denial_derive), stamp2, &mut full_probe).unwrap();
    let combined_total = declared_derives([&contender_derive, &denial_derive]) + (start_rem - full_probe.remaining());
    let denial_only = declared_derives([&contender_derive, &denial_derive]) + (before_denial - full_probe.remaining());
    assert!(combined_total > denial_only);

    // One byte short of combined total fails definitively and publishes no writes or receipt.
    let err = resolve_budget(&state, &with_denial, 2, 200, combined_total - 1).err().expect("denial over shared budget");
    assert_eq!(err.code, STORE_DERIVATION_WORK_BOUND);
    assert!(state.tx_status(&with_denial.key).is_err());
    assert_eq!(state.index().head().basis.position(), 1);
    let denial_read = StoreRead {
        range: KeyRange { start: alt_write.key.clone(), end: Some([alt_write.key.as_slice(), &[0]].concat()) },
        after: None,
        limit: 4,
        projection: Projection::Keys,
        filter: None,
        reverse: false,
    };
    assert!(prior_view.store_page(&denial_read).unwrap().entries.is_empty());

    // Exact combined total succeeds and commits StoreDenied.
    let (Resolution::Append(prepared), _) = resolve_budget(&state, &with_denial, 2, 200, combined_total).unwrap() else {
        panic!("expected append at exact combined budget");
    };
    assert_eq!(apply(&mut state, 2, prepared.record()).unwrap().outcome, Outcome::StoreDenied);
}

#[test]
fn checkpoint_decoders_reject_trailing_bytes() {
    let state = TransactState::new(INCARNATION);
    let index = state.index();
    let cut = index.head();
    let mut binary = state.encode_binary_checkpoint().unwrap().to_vec();
    binary.push(0);
    assert!(TransactState::decode_binary_checkpoint(&binary, cut).is_err());

    let mut entries = Vec::new();
    let mut header = state.split_checkpoint(index, |key, value| {
        entries.push(Ok((key, value)));
        Ok(())
    }).unwrap();
    header.push(0);
    assert!(TransactState::restore_paged_checkpoint(&header, entries, cut, Ok).is_err());
}
