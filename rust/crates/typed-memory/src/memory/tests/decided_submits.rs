//! A recorded decision installs exactly what the live decision left.

use super::*;
use rtdb_history::history_pin::{FeedPinRequest, PinClass, PinSettling, PinTerms, SettlesOn, settling_key};
use rtdb_history::row_deadline::Edit;
use rtdb_typed::submit::{
    AdmittedBoundFit, Alternative, Blinding, BoundDebit, BoundDebits, BoundDisposition, BoundGroup, Condition, HistoryWindow, Key,
    RowDeadlineAddress, RowDeadlineEdit, reaction::{ReactionInterest, ReactionMutation}, receipt_key,
};

const PRINCIPAL: Digest = [4; 32];
const KEY: [u8; 32] = [9; 32];
/// Where a record names the version of its form.
const FORM_VERSION: usize = b"rtdb.memory/decided-submit/v".len();

fn group(scope: &str) -> BoundGroup {
    BoundGroup { table: table(), index: "charges".into(), scope: vec![Value::Utf8(scope.into())] }
}

fn seat(id: u8, scope: &str, unit: &[u8]) -> Mutation {
    let Mutation::Put { table, mut row } = put(id, scope, unit) else { panic!("a put") };
    row.bound_debits = BoundDebits::new(vec![BoundDebit { group: group(scope), disposition: BoundDisposition::Refuse }]).unwrap();
    Mutation::Put { table, row }
}

/// One seat for each body. The seat of `alice` is taken.
fn seated() -> MemoryDatabase { seated_by(b"unit/kept") }

fn seated_by(unit: &[u8]) -> MemoryDatabase {
    let Mutation::Define(mut def) = definition() else { panic!("a table definition") };
    def.indexes = vec![IndexDef { name: "charges".into(), kind: IndexKind::Total {
        group_by: vec!["body".into()], sums: Vec::new(), keeps_erased: false, overflow: Default::default(), on_expire: Default::default(),
        bound: Some(rtdb_typed::model::TotalBound::new(String::new(), 1, vec!["body".into()])),
    } }];
    let mut db = MemoryDatabase::create([1; 16], KEY);
    apply(&mut db, 1, vec![Mutation::Define(def)]);
    apply(&mut db, 2, vec![seat(1, "alice", unit)]);
    db
}

fn submission(ops: Vec<Mutation>) -> Submit {
    Submit {
        fence_lineage: None, blinding: None, database_id: LogId::of(DatabaseId([1; 16])).bytes(), retry_key: perpetual_key(3),
        guards: Vec::new(), alternative: None, within: None, ops,
    }
}

fn decide(db: &mut MemoryDatabase, request: &Submit) -> (SubmitOrder, Option<DecidedSubmit>) { decide_at(db, request, 3) }

fn decide_at(db: &mut MemoryDatabase, request: &Submit, time: i64) -> (SubmitOrder, Option<DecidedSubmit>) {
    let prepared = request.prepare_local(false, false).unwrap();
    db.submit_ordered_recording(&prepared, PRINCIPAL, &DecisionVisibility::unrestricted(), db.submission_time(Timestamp(time), None),
        &reservation::Order { attempt: None }, Some(7), None, None).expect("no epoch was asked for")
}

fn record(db: &mut MemoryDatabase, request: &Submit) -> DecidedSubmit { decide(db, request).1.expect("a decision that takes a position") }

/// The same request again, under the custody position it named first.
fn again(db: &mut MemoryDatabase, request: &Submit) -> String {
    let (answer, recorded) = decide(db, request);
    assert!(recorded.is_none(), "an answered key decides nothing");
    format!("{answer:?}")
}

/// Every root of the engine: the retained states, positions, reads, floors, receipts, pins and erases.
fn whole(db: &MemoryDatabase) -> Vec<u8> { db.export_full_snapshot_bytes().unwrap() }

fn denied_by_capacity() -> Submit { submission(vec![seat(3, "alice", b"unit/denied")]) }

fn denied_by_fit() -> Submit {
    Submit {
        alternative: Some(Alternative {
            condition: Condition::AdmittedBoundFit(AdmittedBoundFit::new(vec![group("alice")]).unwrap()),
            on_false: vec![seat(4, "bob", b"unit/other")],
        }),
        ..denied_by_capacity()
    }
}

fn arms_a_deadline() -> Submit {
    submission(vec![seat(2, "bob", b"unit/new"), Mutation::RowDeadline(RowDeadlineEdit {
        address: RowDeadlineAddress {
            key: Key { table: table().table_ref(), bytes: rtdb_value::place::row_key(b"one", &[2]).into() }, role: "due".into(),
        },
        edit: Edit::Set { at_micros: 40 },
    })])
}

fn enrolls_a_reaction() -> Submit {
    let interest = ReactionInterest::new(uuid::Uuid::from_u128(73), table(), None, None).unwrap();
    submission(vec![seat(2, "bob", b"unit/new"), Mutation::Reaction(ReactionMutation::Enroll(interest))])
}

fn closes_a_generation() -> Submit { submission(vec![erase_unit(&GenerationUnit { protection: [8; 32], generation: 4 }.to_unit())]) }

fn too_late() -> Submit {
    Submit { within: Some(HistoryWindow::Before(Timestamp(3))), ..submission(vec![seat(2, "late-word", b"unit/new")]) }
}

fn decisions() -> Vec<(&'static str, Submit)> {
    let mut other = definition();
    let Mutation::Define(def) = &mut other else { panic!("a table definition") };
    def.table = TableName::new("app", "others").unwrap();
    vec![
        ("puts and deletes", submission(vec![
            seat(2, "bob", b"unit/new"),
            Mutation::Delete { table: table(), place: b"one".to_vec(), id: vec![1], units: Default::default() },
        ])),
        ("deadline", arms_a_deadline()),
        ("reaction", enrolls_a_reaction()),
        ("definition", submission(vec![other])),
        ("global", submission(vec![Mutation::SetGlobal { key: b"named".to_vec(), value_digest: [2; 32] }])),
        ("fit denied", denied_by_fit()),
        ("bound full", denied_by_capacity()),
        ("window closed", too_late()),
        ("erase", submission(vec![erase_unit(b"unit/kept")])),
        ("erase of a unit no row carries", submission(vec![erase_unit(b"unit/of-no-row")])),
        ("erase beside a write", submission(vec![seat(2, "bob", b"unit/new"), erase_unit(b"unit/kept")])),
        ("generation", closes_a_generation()),
    ]
}

/// A journal can hold a batch that the judge refuses since: a row without a label, a row put before the drop of its table,
/// and another visibility for a name that was dropped. A record is installed as it was decided.
#[test]
fn a_batch_that_the_judge_refuses_since_still_installs() {
    let Mutation::Define(mut def) = definition() else { panic!("a table definition") };
    def.columns.push(ColumnDef { name: "label".into(), ty: ColumnType::Binary, nullable: true, backfill: None });
    let governed = |column: &str| Mutation::DefineGoverned { def: def.clone(), visibility: Visibility { column: column.into() } };
    let labelled = |id| {
        let Mutation::Put { table, mut row } = put(id, "fox", b"unit/one") else { panic!("a put") };
        row.columns.insert("label".into(), Term::Value(Value::Binary(b"team".to_vec())));
        Mutation::Put { table, row }
    };
    let dropped = || Mutation::DropTable { table: table(), permit: [7; 32] };
    let place = rtdb_typed::model::PLACE;
    let request = |time, ops| Submit { retry_key: perpetual_key(time), ..submission(ops) };
    let mut db = MemoryDatabase::create([1; 16], KEY);
    apply(&mut db, 1, vec![governed("label")]);
    let base = whole(&db);

    // What the engine admits, turned into what it recorded before.
    let decided = |db: &MemoryDatabase, time: u8, ops, edit: &dyn Fn(&mut Vec<Write>)| {
        let mut record = decide_at(&mut db.fork_snapshot(), &request(time, ops), i64::from(time)).1.expect("a decision that takes a position");
        edit(&mut record.writes);
        DecidedSubmit::decode(&record.encode().unwrap()).unwrap()
    };
    let unlabelled = decided(&db, 2, vec![labelled(1)], &|writes| {
        let [Write::Put { row, .. }] = writes.as_mut_slice() else { panic!("one put") };
        row.columns.remove("label").unwrap();
    });
    db.install_decided(&unlabelled).unwrap();
    let [Write::Put { row, .. }] = unlabelled.writes.as_slice() else { panic!("one put") };
    let put_then_dropped = decided(&db, 3, vec![dropped()], &|writes| writes.insert(0, Write::Put { table: table(), row: row.clone() }));
    db.install_decided(&put_then_dropped).unwrap();
    assert!(!db.state.tables.contains_key(&table()));
    let redeclared = decided(&db, 4, vec![governed("label")], &|writes| {
        let [Write::Define { visibility: Some(visibility), .. }] = writes.as_mut_slice() else { panic!("one definition") };
        visibility.column = place.into();
    });
    db.install_decided(&redeclared).unwrap();
    assert_eq!(db.state.tables[&table()].visibility.as_ref().unwrap().column, place);

    let mut reopened = MemoryDatabase::from_full_snapshot_bytes(KEY, &base).unwrap();
    let journal = [unlabelled, put_then_dropped, redeclared];
    let refusals = [
        (request(5, vec![put(1, "fox", b"unit/one")]), Refusal::InvalidMutation { mutation: 0 }),
        (request(5, vec![labelled(1), dropped()]), Refusal::InvalidMutation { mutation: 1 }),
        (request(5, vec![dropped(), governed(place)]), Refusal::IncompatibleDefinition { mutation: 1, table: table() }),
    ];
    for (submit, refusal) in &refusals {
        assert_eq!(reopened.submit(submit, PRINCIPAL, &DecisionVisibility::unrestricted(), Timestamp(5)), Err(refusal.clone()));
    }
    for record in &journal { reopened.install_decided(record).unwrap(); }
    assert_eq!(whole(&reopened), whole(&db));
}

/// A pin whose placement the request records when it commits, and frees when it is refused.
fn pin(db: &mut MemoryDatabase) {
    let settling = PinSettling {
        request: settling_key(receipt_key(&PRINCIPAL, &perpetual_key(3)).as_bytes()), on: SettlesOn::Refusal, fence: Timestamp(50),
    };
    let after = db.cut().basis.version();
    db.pin_feed(FeedPinRequest { database: DatabaseId([1; 16]), client_id: 1, after, until: Timestamp(100), class: PinClass::Durable },
        b"holder", PinTerms { settling: Some(settling), account: None }, Timestamp(3)).unwrap();
}

#[test]
fn an_unrecorded_refusal_releases_armed_pins_and_fences_the_key_across_recovery() {
    let mut before = seated();
    pin(&mut before);
    let mut proposal = before.fork_snapshot();
    let request = arms_a_deadline(); // No upper window, outside the pin's fence.
    let (answer, decision) = decide_at(&mut proposal, &request, 4);
    assert!(matches!(answer, SubmitOrder::Refused(Refusal::OutsideWindow(_))));
    assert!(decision.is_none());
    let record = before.journal_refused_pins(&proposal, &PRINCIPAL, &request.retry_key).unwrap().unwrap();
    let mut recovered = MemoryDatabase::from_full_snapshot_bytes(KEY, &whole(&before)).unwrap();
    assert!(recovered.install_register(&record[..record.len() - 1]).is_err());
    assert!(whole(&before) == whole(&recovered));
    let mut different = seated();
    different.pin_feed(FeedPinRequest {
        database: DatabaseId([1; 16]), client_id: 2, after: different.cut().basis.version(),
        until: Timestamp(100), class: PinClass::Durable,
    }, b"holder", PinTerms::default(), Timestamp(3)).unwrap();
    assert_eq!(different.cut(), before.cut());
    assert!(different.install_register(&record).is_err());
    recovered.install_register(&record).unwrap();
    assert!(whole(&proposal) == whole(&recovered));
    assert!(recovered.install_register(&record).is_err());
    assert!(recovered.pin_request_refused(&PRINCIPAL, &request.retry_key));
}

#[test]
fn an_installed_record_leaves_the_state_and_the_answer_of_the_live_decision() {
    let base = seated();
    for pinned in [false, true] {
        let time = if pinned { 4 } else { 3 };
        for (name, mut request) in decisions() {
            let (mut live, mut follower) = (base.fork_snapshot(), base.fork_snapshot());
            if pinned {
                request.within = request.within.or(Some(HistoryWindow::Before(Timestamp(50))));
                pin(&mut live);
                pin(&mut follower);
            }
            assert!(whole(&live) == whole(&follower), "{name}: both begin alike");
            let mut reopened = MemoryDatabase::from_full_snapshot_bytes(KEY, &whole(&follower)).unwrap();

            let (answer, decided) = decide_at(&mut live, &request, time);
            let decided = decided.unwrap_or_else(|| panic!("{name} takes a position"));
            assert_eq!(decided.head().cut.through.0, time as u64, "{name}");
            let journaled = DecidedSubmit::decode(&decided.encode().unwrap()).unwrap();
            assert_eq!(journaled, decided, "{name}");
            assert_eq!(journaled.custody_cover(), Some(7), "{name}");
            for engine in [&mut follower, &mut reopened] {
                let installed = engine.install_decided(&journaled).unwrap();
                assert_eq!(format!("{installed:?}"), format!("{answer:?}"), "{name}");
                assert!(whole(engine) == whole(&live), "{name}: pinned {pinned}");
                let (replayed, recorded) = decide_at(engine, &request, time);
                assert!(recorded.is_none(), "an answered key decides nothing");
                let (live_replayed, live_recorded) = decide_at(&mut live, &request, time);
                assert!(live_recorded.is_none(), "an answered key decides nothing");
                assert_eq!(format!("{replayed:?}"), format!("{live_replayed:?}"), "{name}");
            }
        }
    }
}

/// Each effect a record has beside its writes is one that the engine cannot do without.
#[test]
fn a_record_that_leaves_out_one_effect_does_not_leave_the_live_state() {
    type Omission = fn(&mut DecidedSubmit);
    let omissions: [(&str, Submit, Omission); 8] = [
        ("the edits of deadlines", arms_a_deadline(), |decided| decided.arm.deadlines.clear()),
        ("the edits of reactions", enrolls_a_reaction(), |decided| decided.arm.reactions.clear()),
        ("the closed units", submission(vec![erase_unit(b"unit/of-no-row")]), |decided| decided.arm.closed.clear()),
        ("the raised floors", closes_a_generation(), |decided| decided.arm.floors.clear()),
        ("the units of a denied arm", denied_by_capacity(), |decided| decided.units.clear()),
        ("the folds a decision read", denied_by_capacity(), |decided| decided.folded = Folded::default()),
        ("the custody position", arms_a_deadline(), |decided| decided.cover = None),
        ("the writes", arms_a_deadline(), |decided| decided.writes.clear()),
    ];
    let base = seated();
    for (name, request, omit) in omissions {
        let (mut live, mut follower) = (base.fork_snapshot(), base.fork_snapshot());
        let mut decided = record(&mut live, &request);
        let before = decided.clone();
        omit(&mut decided);
        assert_ne!(decided, before, "{name}: the decision has it");
        assert!(follower.install_decided(&decided).is_err() || whole(&follower) != whole(&live), "{name}");
    }
}

#[test]
fn an_erase_of_a_unit_only_the_denied_arm_had_redacts_the_receipt() {
    for request in [denied_by_capacity(), denied_by_fit()] {
        let mut db = seated();
        let decided = record(&mut db, &request);
        assert!(decided.units.contains(&UnitDigest::of(b"unit/denied")));
        let first = again(&mut db, &request);
        apply(&mut db, 4, vec![erase_unit(b"unit/of-no-row")]);
        assert_eq!(again(&mut db, &request), first, "another unit leaves the receipt");
        apply(&mut db, 5, vec![erase_unit(b"unit/denied")]);
        let (answer, _) = decide(&mut db, &request);
        assert!(matches!(&answer, SubmitOrder::Refused(cause)
            if matches!(cause.site_and_cause().1, Refusal::RetryUnverifiable { position: Version(3) })), "{answer:?}");
    }
}

#[test]
fn a_record_holds_no_content_of_a_part_its_answer_left_out() {
    let holds = |bytes: &[u8], word: &str| bytes.windows(word.len()).any(|window| window == word.as_bytes());
    let base = seated();
    let refused = record(&mut base.fork_snapshot(), &too_late()).encode().unwrap();
    assert!(!holds(&refused, "late-word") && !holds(&refused, "unit/new"));
    let denied = record(&mut base.fork_snapshot(), &denied_by_fit()).encode().unwrap();
    assert!(holds(&denied, "unit/other"), "the applied arm's row keeps its unit");
    assert!(!holds(&denied, "unit/denied"));
    let blinding = Blinding::new([0xB7; 32]);
    let blinded = record(&mut base.fork_snapshot(), &Submit { blinding: Some(blinding), ..too_late() }).encode().unwrap();
    assert!(!blinded.windows(32).any(|window| window == blinding.expose()));
}

#[test]
fn a_resend_needs_the_blinding_on_the_live_engine_and_on_one_restored_from_its_journal() {
    let base = seated();
    let with = |request: &Submit, blinding: Option<[u8; 32]>| Submit { blinding: blinding.map(Blinding::new), ..request.clone() };
    for (name, request) in decisions() {
        for first in [None, Some([7; 32])] {
            let (mut live, mut restored) = (base.fork_snapshot(), base.fork_snapshot());
            let sent = with(&request, first);
            let decided = record(&mut live, &sent);
            restored.install_decided(&DecidedSubmit::decode(&decided.encode().unwrap()).unwrap()).unwrap();
            for engine in [&mut live, &mut restored] {
                if decided.withheld { continue; }
                assert!(!again(engine, &sent).contains("KeyConflict"), "{name}");
                for other in [None, Some([7; 32]), Some([8; 32])].into_iter().filter(|other| *other != first) {
                    assert!(matches!(decide(engine, &with(&request, other)).0, SubmitOrder::Refused(Refusal::KeyConflict)), "{name}");
                }
            }
        }
    }
}

#[test]
fn a_damaged_record_opens_nothing_and_a_foreign_one_installs_nothing() {
    let base = seated();
    let decided = record(&mut base.fork_snapshot(), &denied_by_fit());
    let bytes = decided.encode().unwrap();
    for cut in 0..bytes.len() { assert!(DecidedSubmit::decode(&bytes[..cut]).is_err(), "cut at {cut}"); }
    assert!(DecidedSubmit::decode(&[bytes.as_slice(), &[0]].concat()).is_err());
    let mut other_form = bytes.clone();
    other_form[0] ^= 1;
    assert!(DecidedSubmit::decode(&other_form).is_err());
    let mut older = bytes.clone();
    older[FORM_VERSION] = b'2';
    assert_eq!(DecidedSubmit::decode(&older).unwrap_err().code, rtdb_typed::errors::EMBEDDED_FORMAT);
    // The record names its request once, and the fingerprint is taken from what it names.
    let mut renamed = decided.clone();
    renamed.request.retry_key = perpetual_key(4);
    assert!(DecidedSubmit::decode(&renamed.encode().unwrap()).is_err());

    let mut foreign = MemoryDatabase::create([2; 16], KEY);
    let before = whole(&foreign);
    assert!(matches!(foreign.install_decided(&decided), Err(Refusal::HistoryRegressed { .. })));
    assert!(whole(&foreign) == before);
    // Its position is the next one here, and its key is free.
    let mut ahead = base.fork_snapshot();
    apply(&mut ahead, 5, vec![seat(6, "carol", b"unit/carol")]);
    let before = whole(&ahead);
    assert!(matches!(ahead.install_decided(&decided), Err(Refusal::HistoryRegressed { .. })));
    assert!(whole(&ahead) == before);
    let mut follower = base.fork_snapshot();
    follower.install_decided(&decided).unwrap();
    let before = whole(&follower);
    assert_eq!(follower.install_decided(&decided).unwrap_err(), Refusal::KeyConflict);
    assert!(whole(&follower) == before);
}

/// An engine whose journal an older build wrote can hold no wake where the record ends one.
#[test]
fn a_record_that_ends_a_firing_this_engine_never_made_is_refused_as_an_older_journal() {
    use rtdb_history::row_deadline::Slots;
    use rtdb_typed::{changes::{LossReason, LostHistory, WriterChangeCursor, lanes::LaneCommit}, submit::reaction::ReactionLaneMutation};

    let mut rows = TwoValues::new();
    let erased = rows.erase(b"fixture/a");
    let (firing, lane) = rows.firings().remove(0);
    let commit = LaneCommit::Advance {
        lane: lane.guard(), firing, through: WriterChangeCursor::commit(Version(erased)),
        lost: Some(LostHistory { through: Version(erased), reason: LossReason::BelowFloor }),
    };
    let edit = ReactionLaneMutation { reaction: rows.reaction, place: b"one".to_vec(), commit };
    let request = Submit { retry_key: perpetual_key(99), ..submission(vec![Mutation::Reaction(ReactionMutation::Lane(edit))]) };
    let time = rows.db.cut().system_time.0 + 1;
    let decided = decide_at(&mut rows.db.fork_snapshot(), &request, time).1.expect("a decision that takes a position");

    let mut older = rows.db.fork_snapshot();
    let wakes: Vec<_> = older.state.deadlines.keys().cloned().collect();
    for wake in wakes { Arc::make_mut(&mut older.state).deadlines.replace(wake, Slots::default()); }
    let Err(Refusal::Reaction(refused)) = older.install_decided(&decided) else { panic!("the record ends no firing of this engine"); };
    assert_eq!(refused.code, rtdb_typed::errors::EMBEDDED_FORMAT);
    assert!(refused.message.as_deref().is_some_and(|message| message.contains("older build") && message.contains("checkpoint")));
    rows.db.install_decided(&decided).unwrap();
}

/// Two engines of one database at one position and time differ in one unit of one row.
#[test]
fn a_record_installs_only_on_the_log_it_was_decided_on() {
    let (base, mut twin) = (seated(), seated_by(b"unit/twin"));
    assert_eq!(format!("{:?}", base.cut()), format!("{:?}", twin.cut()), "the cut does not tell them apart");
    let before = whole(&twin);
    for (name, request) in decisions() {
        let decided = record(&mut base.fork_snapshot(), &request);
        assert!(matches!(twin.install_decided(&decided), Err(Refusal::HistoryRegressed { .. })), "{name}");
        assert!(whole(&twin) == before, "{name}");
    }
    // Control: with the name of the twin's log in it, nothing else stops the record.
    let mut forged = record(&mut base.fork_snapshot(), &arms_a_deadline());
    forged.predecessor = twin.state.ancestry;
    twin.install_decided(&forged).unwrap();
}

#[test]
fn a_restore_moves_the_log_and_a_checkpoint_keeps_its_name() {
    let mut db = seated();
    let decided = record(&mut db.fork_snapshot(), &denied_by_capacity());
    let before = db.state.ancestry;
    let at = db.head;
    db.restore(at, Timestamp(3)).unwrap();
    assert_eq!(db.state.ancestry, before);
    apply(&mut db, 4, vec![seat(2, "bob", b"unit/undo")]);
    db.restore(at, Timestamp(5)).unwrap();
    assert_ne!(db.state.ancestry, before);
    assert!(matches!(db.install_decided(&decided), Err(Refusal::HistoryRegressed { .. })));
    let mut reopened = MemoryDatabase::from_snapshot_bytes(KEY, &db.export_snapshot_bytes().unwrap()).unwrap();
    assert_eq!(reopened.state.ancestry, db.state.ancestry);
    let next = decide_at(&mut db, &denied_by_capacity(), 9).1.expect("a decision that takes a position");
    reopened.install_decided(&next).unwrap();
    assert_eq!(reopened.state.ancestry, db.state.ancestry);
}

/// The records name the unit and not the row, so the key comes back with the checkpoint.
#[test]
fn records_over_an_older_checkpoint_leave_the_erase_pending_until_a_reclaim() {
    let mut db = seated();
    let older = whole(&db);
    let erase = record(&mut db, &submission(vec![erase_unit(b"unit/kept")]));
    let later = Submit { retry_key: perpetual_key(4), ..submission(vec![seat(2, "bob", b"unit/new")]) };
    let later = decide_at(&mut db, &later, 4).1.expect("a decision that takes a position");
    let Recorded::Applied { erasures, .. } = &erase.recorded else { panic!("an applied erase") };
    let purged = |db: &MemoryDatabase| {
        matches!(db.erase_status(&erasures[0]).unwrap(), rtdb_typed::purge::ErasureState::Purged { .. })
    };
    db.reclaim(Version(db.head)).unwrap();
    assert!(purged(&db));

    let mut reopened = MemoryDatabase::from_full_snapshot_bytes(KEY, &older).unwrap();
    for record in [&erase, &later] {
        reopened.install_decided(&DecidedSubmit::decode(&record.encode().unwrap()).unwrap()).unwrap();
    }
    assert_eq!(reopened.head, db.head);
    assert!(!purged(&reopened));
    reopened.reclaim(Version(reopened.head)).unwrap();
    assert!(purged(&reopened));
}

#[test]
fn an_erase_of_the_family_between_decision_and_install_leaves_the_key_free() {
    let mut parent = seated();
    let mut child = parent.fork([2; 16], parent.head, [8; 32], ForkShare::Branch(None)).unwrap();
    let request = Submit {
        database_id: LogId::of(DatabaseId([2; 16])).bytes(), ..submission(vec![seat(2, "bob", b"unit/new")])
    };
    let decided = decide_at(&mut child.fork_snapshot(), &request, 9).1.expect("a decision that takes a position");
    apply(&mut parent, 3, vec![erase_unit(b"unit/kept")]);
    assert!(matches!(child.install_decided(&decided), Err(Refusal::HistoryRegressed { .. })));
    assert_eq!(child.head, decided.head().cut.through.0, "the erase has the position");
    let (_, again) = decide_at(&mut child, &request, 9);
    assert_eq!(again.expect("the key is free").head().cut.through.0, child.head);
}

#[test]
fn a_fenced_engine_answers_nothing() {
    let mut db = seated();
    let decided = record(&mut db, &denied_by_fit());
    db.fence();
    assert!(matches!(decide(&mut db, &denied_by_fit()).0, SubmitOrder::Refused(Refusal::EvidenceUnavailable)));
    assert_eq!(db.install_decided(&decided).unwrap_err(), Refusal::EvidenceUnavailable);
    assert!(db.export_full_snapshot_bytes().is_err());
}

/// A journal can hold a batch whose guard compares a column with an operand of another kind. A record holds only the
/// commitment to a guard, so it installs, and its key answers the same request before the judge sees the guard.
#[test]
fn a_batch_with_a_guard_that_admission_refuses_since_still_installs_and_answers_its_key() {
    use rtdb_typed::filter::Filter;

    let mut db = MemoryDatabase::create([1; 16], KEY);
    apply(&mut db, 1, vec![definition()]);
    let guarded = |time, value: Value| {
        let mut predicate = filtered_at(b"one", "absent");
        let Some(Filter::Compare { value: operand, .. }) = &mut predicate.filter else { panic!("one test") };
        *operand = value;
        Submit { retry_key: perpetual_key(time), guards: vec![Guard::Absent { predicate }], ..submission(vec![put(1, "fox", b"unit/one")]) }
    };
    let mistyped = guarded(2, Value::Int64(1));
    let mut record = decide_at(&mut db.fork_snapshot(), &guarded(2, Value::Utf8("absent".into())), 2).1.expect("an applied batch");
    record.request = crate::memory::decided::Identity::of(&mistyped).unwrap();
    record.fingerprint = record.request.fingerprint(record.cover).unwrap();
    let rtdb_typed::submit::Recorded::Applied { batch_digest, .. } = &mut record.recorded else { panic!("an applied batch") };
    *batch_digest = record.fingerprint;
    db.install_decided(&DecidedSubmit::decode(&record.encode().unwrap()).unwrap()).unwrap();

    assert!(matches!(decide_at(&mut db, &mistyped, 3).0, SubmitOrder::Settled(Evidence::Applied { .. })));
    let fresh = db.submit(&guarded(4, Value::Int64(1)), PRINCIPAL, &DecisionVisibility::unrestricted(), Timestamp(4));
    assert_eq!(fresh, Err(Refusal::InvalidPredicate { detail: "Guard 0: The operand for column body must be Utf8, and it is Int64".into() }));
}
