//! What a declared change interest promises: the commit that changes a selected place arms the deadline of the interest in its
//! own version, later commits join the same event, and no change stays untold once a handler ends an event.

use rtdb_history::row_deadline::{Edit, RowRange};
use rtdb_typed::{
    instant::{Edit as SeriesEdit, Op, Sample},
    submit::{Key, RowDeadlineAddress, RowDeadlineEdit, interest::{ChangeInterest, InterestEdit, MAX_PRINCIPAL_INTERESTS}},
};
use rtdb_value::{error::{BusyKind, ForbiddenKind}, place::{Selector, row_key}};
use uuid::Uuid;

use super::*;

const PRINCIPAL: Digest = [4; 32];
const ROLE: &str = "changed";

/// The table whose rows hold the interests, beside the table that they follow.
fn jobs() -> TableName { TableName::new("app", "jobs").unwrap() }

fn jobs_definition() -> Mutation {
    let Mutation::Define(mut def) = definition() else { unreachable!() };
    def.table = jobs();
    def.indexes.clear();
    Mutation::Define(def)
}

fn job(id: u8) -> Mutation {
    let Mutation::Put { row, .. } = put(id, "job", b"unit/job") else { unreachable!() };
    Mutation::Put { table: jobs(), row }
}

fn deadline(id: u8) -> RowDeadlineAddress {
    RowDeadlineAddress { key: Key { table: jobs().table_ref(), bytes: row_key(b"one", &[id]).into() }, role: ROLE.into() }
}

fn declare(id: u8, place: Option<&[u8]>) -> Mutation {
    let places = place.map(|place| Selector::Places([place.to_vec()].into()));
    Mutation::Interest(InterestEdit::Declare(ChangeInterest { deadline: deadline(id), table: table(), places }))
}

fn withdraw(id: u8) -> Mutation { Mutation::Interest(InterestEdit::Withdraw { deadline: deadline(id) }) }

fn cancel(id: u8, event_id: Uuid) -> Mutation {
    Mutation::RowDeadline(RowDeadlineEdit { address: deadline(id), edit: Edit::Cancel { event_id } })
}

fn note(text: &str) -> Mutation { put(9, text, b"unit/note") }

fn commit(db: &mut MemoryDatabase, time: u8, ops: Vec<Mutation>) {
    let evidence = apply(db, time, ops);
    assert!(matches!(evidence, Evidence::Applied { .. }), "{evidence:?}");
}

/// Submits as `principal` and gives the refusal.
fn refused(db: &mut MemoryDatabase, time: u8, principal: Digest, scope: &DecisionScope, ops: Vec<Mutation>) -> Refusal {
    let request = Submit {
        fence_lineage: None, blinding: None, database_id: LogId::of(DatabaseId(db.id)).bytes(), retry_key: perpetual_key(time),
        guards: Vec::new(), alternative: None, within: None, ops,
    };
    match db.submit(&request, principal, scope, Timestamp(i64::from(time))) {
        Err(refusal) | Ok(Evidence::Refused(refusal)) => refusal,
        Ok(evidence) => panic!("the submission is refused: {evidence:?}"),
    }
}

/// The events that the interests have pending, once each due deadline fired.
fn due(db: &mut MemoryDatabase) -> Vec<(u8, Uuid)> {
    db.fire_due_deadlines(db.cut().system_time).unwrap();
    let source = jobs().table_ref();
    db.fired_deadlines(RowRange { table: Some(&source), start: &[], end: None }, None, 0).unwrap().into_iter().map(|fired| {
        assert_eq!(fired.role, ROLE);
        (*fired.row.row_key.last().unwrap(), fired.slot.armed.event_id)
    }).collect()
}

fn event(db: &mut MemoryDatabase) -> Uuid {
    let [(1, event)] = due(db)[..] else { panic!("one pending event of the first job") };
    event
}

/// The job 1 follows every place of the notes. The next commit is at 3.
fn followed() -> MemoryDatabase {
    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    commit(&mut db, 1, vec![definition(), jobs_definition()]);
    commit(&mut db, 2, vec![job(1), declare(1, None)]);
    db
}

#[test]
fn a_matching_commit_arms_the_deadline_in_its_own_version_and_later_ones_join_it() {
    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    commit(&mut db, 1, vec![definition(), jobs_definition()]);
    commit(&mut db, 2, vec![job(1), declare(1, Some(b"one")), job(2), declare(2, Some(b"two"))]);
    assert_eq!(db.next_deadline().unwrap(), None, "nothing changed since the declaration");
    commit(&mut db, 3, vec![census_put(b"three", 1, b"unit/note")]);
    assert_eq!(db.next_deadline().unwrap(), None, "another place arms nothing");

    commit(&mut db, 4, vec![note("first")]);
    assert_eq!((db.head, db.next_deadline().unwrap()), (4, Some(Timestamp(0))), "no other commit arms it");
    let armed = db.state.deadlines[&deadline(1).row()].get(ROLE).unwrap().schedule().event_id;
    commit(&mut db, 5, vec![note("second")]);
    assert_eq!(due(&mut db), [(1, armed)]);
}

#[test]
fn a_declaration_beside_a_change_is_armed_by_it() {
    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    commit(&mut db, 1, vec![definition(), jobs_definition()]);
    commit(&mut db, 2, vec![job(1), note("same commit"), declare(1, None)]);
    event(&mut db);
}

#[test]
fn a_cancel_arms_the_deadline_again_for_a_change_after_the_firing_or_beside_the_cancel() {
    let mut db = followed();
    commit(&mut db, 3, vec![note("first")]);
    let first = event(&mut db);
    commit(&mut db, 4, vec![note("after the firing")]);
    assert_eq!(event(&mut db), first, "one event is pending at a time");
    commit(&mut db, 5, vec![cancel(1, first)]);
    let second = event(&mut db);
    assert_ne!(second, first);

    commit(&mut db, 6, vec![cancel(1, second), note("the handler writes what it follows")]);
    let third = event(&mut db);
    assert!(![first, second].contains(&third));
    let stale = refused(&mut db, 7, PRINCIPAL, &DecisionScope::unrestricted(), vec![cancel(1, second)]);
    assert!(matches!(stale.site_and_cause().1, Refusal::RowDeadline { .. }), "{stale:?}");
    assert_eq!(event(&mut db), third);

    commit(&mut db, 8, vec![cancel(1, third)]);
    assert!(due(&mut db).is_empty());
    assert_eq!(db.next_deadline().unwrap(), None);
    commit(&mut db, 9, vec![note("next")]);
    assert!(![first, second, third].contains(&event(&mut db)));
}

#[test]
fn only_its_principal_withdraws_an_interest_and_its_event_goes_with_it() {
    let mut db = followed();
    commit(&mut db, 3, vec![note("first")]);
    let pending = event(&mut db);
    let all = DecisionScope::unrestricted();
    let forbidden = |refusal: Refusal| matches!(refusal, Refusal::Interest(cause) if cause.is(&Kind::Forbidden(ForbiddenKind::PermissionDenied)));
    assert!(forbidden(refused(&mut db, 4, [5; 32], &all, vec![withdraw(1)])));
    assert!(forbidden(refused(&mut db, 4, PRINCIPAL, &ScopeFilter::PublicOnly.for_decision(), vec![withdraw(1)])));
    assert!(matches!(refused(&mut db, 4, PRINCIPAL, &all, vec![declare(1, Some(b"one"))]), Refusal::Interest(_)));
    commit(&mut db, 5, vec![declare(1, None)]);
    assert_eq!(event(&mut db), pending, "the same declaration again changes nothing");

    commit(&mut db, 6, vec![withdraw(1)]);
    commit(&mut db, 7, vec![note("unfollowed")]);
    assert!(due(&mut db).is_empty());
    commit(&mut db, 8, vec![declare(1, None)]);
    assert!(due(&mut db).is_empty(), "a declaration tells of nothing before it");
}

#[test]
fn an_interest_ends_with_its_row() {
    let delete = || Mutation::Delete { table: jobs(), place: b"one".to_vec(), id: vec![1], units: BTreeSet::new() };
    let removals: [(&str, Vec<Mutation>); 4] = [
        ("delete", vec![delete()]),
        ("delete and put again", vec![delete(), job(1)]),
        ("erase", vec![erase_unit(b"unit/job")]),
        ("drop of the table", vec![Mutation::DropTable { table: jobs(), permit: [7; 32] }]),
    ];
    for (name, removal) in removals {
        for pending in [false, true] {
            let mut db = followed();
            if pending {
                commit(&mut db, 3, vec![note("first")]);
                event(&mut db);
            }
            commit(&mut db, 4, removal.clone());
            commit(&mut db, 5, vec![note("nobody follows")]);
            assert!(due(&mut db).is_empty(), "{name}");
            assert!(db.state.interests.is_empty() && db.state.deadlines.is_empty(), "{name}");
        }
    }
}

#[test]
fn an_erase_of_a_row_between_two_valid_slices_ends_its_quiet_interest() {
    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let Mutation::Define(mut jobs_def) = jobs_definition() else { unreachable!() };
    jobs_def.valid_mode = true.into();
    let slice = |from: i64, to: i64| {
        let Mutation::Put { table, mut row } = job(1) else { unreachable!() };
        row.valid_from = Some(Instant::At(from));
        row.valid_to = Some(Instant::At(to));
        Mutation::Put { table, row }
    };
    commit(&mut db, 1, vec![definition(), Mutation::Define(jobs_def)]);
    commit(&mut db, 2, vec![slice(1, 4), declare(1, None)]);
    commit(&mut db, 3, vec![slice(100, 200)]);
    commit(&mut db, 5, vec![erase_unit(b"unit/job")]);
    assert!(db.state.interests.is_empty() && db.state.deadlines.is_empty());
}

#[test]
fn a_principal_holds_a_bounded_number_of_interests() {
    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let most = u8::try_from(MAX_PRINCIPAL_INTERESTS).unwrap();
    commit(&mut db, 1, vec![definition(), jobs_definition()]);
    commit(&mut db, 2, (1..=most + 1).map(job).collect());
    commit(&mut db, 3, (1..=most).map(|id| declare(id, None)).collect());
    let full = refused(&mut db, 4, PRINCIPAL, &DecisionScope::unrestricted(), vec![declare(most + 1, None)]);
    assert!(matches!(full, Refusal::Interest(cause) if cause.is(&Kind::Busy(BusyKind::Busy))));
    commit(&mut db, 5, vec![withdraw(1), declare(most + 1, None)]);
}

#[test]
fn a_restore_brings_each_interest_of_its_cut_back_armed_under_an_unseen_event() {
    let mut db = followed();
    commit(&mut db, 3, vec![note("first")]);
    let first = event(&mut db);
    commit(&mut db, 4, vec![cancel(1, first), withdraw(1)]);
    db.restore(3, Timestamp(5)).unwrap();
    let second = event(&mut db);
    assert_ne!(second, first);
    db.restore(2, Timestamp(6)).unwrap();
    let third = event(&mut db);
    assert!(![first, second].contains(&third), "a quiet interest is armed as well");
    db.restore(1, Timestamp(7)).unwrap();
    assert!(due(&mut db).is_empty(), "nothing was declared at this cut");
}

#[test]
fn a_restore_leaves_out_an_interest_whose_row_an_erase_took() {
    let mut db = followed();
    commit(&mut db, 3, vec![erase_unit(b"unit/job")]);
    db.restore(2, Timestamp(4)).unwrap();
    commit(&mut db, 5, vec![note("nobody follows")]);
    assert!(due(&mut db).is_empty());
    assert!(db.state.interests.is_empty());
}

#[test]
fn a_continuing_child_takes_the_interests_and_a_branch_takes_none() {
    let mut db = followed();
    commit(&mut db, 3, vec![note("first")]);
    let owed = event(&mut db);
    let mut child = db.fork([2; 16], db.head, [8; 32], ForkShare::Continue).unwrap();
    let taken = event(&mut child);
    assert_ne!(taken, owed);
    commit(&mut child, 4, vec![cancel(1, taken)]);
    assert!(due(&mut child).is_empty());
    commit(&mut child, 5, vec![note("in the child")]);
    event(&mut child);
    assert_eq!(event(&mut db), owed, "the parent keeps its own");

    let mut branch = db.fork([3; 16], db.head, [7; 32], ForkShare::Branch(None)).unwrap();
    commit(&mut branch, 4, vec![note("in the branch")]);
    assert!(due(&mut branch).is_empty());
    assert!(branch.state.interests.is_empty());
}

#[test]
fn a_continuing_child_can_succeed_a_parent_with_interests() {
    use super::family::{Families, KeptCopy, transition::{SealError, TerminalRetention}};
    for (share, succeeds) in [(ForkShare::Continue, true), (ForkShare::Branch(None), false)] {
        let db = followed();
        let mut families = Families::default();
        families.register_root(&db, None).unwrap();
        let cut = db.family_cut();
        let child = families.fork(&db, cut.position, KeptCopy { id: [2; 16], token_key: [8; 32] }, share).unwrap();
        families.attach_fork(&child).unwrap();
        let sealed = families.seal_successor(db.standalone_writer(), cut, child.standalone_writer(), TerminalRetention::NONE);
        if succeeds { sealed.unwrap(); } else { assert!(matches!(sealed, Err(SealError::OutstandingWork))); }
        assert_eq!(db.is_terminal(), succeeds);
    }
}

#[test]
fn a_journal_and_a_snapshot_keep_the_events_of_the_live_decisions() {
    let whole = |db: &MemoryDatabase| db.export_full_snapshot_bytes().unwrap();
    let mut live = followed();
    let mut follower = MemoryDatabase::from_full_snapshot_bytes([9; 32], &whole(&live)).unwrap();
    let mut step = |live: &mut MemoryDatabase, time: u8, ops: Vec<Mutation>| {
        let request = Submit {
            fence_lineage: None, blinding: None, database_id: LogId::of(DatabaseId(live.id)).bytes(), retry_key: perpetual_key(time),
            guards: Vec::new(), alternative: None, within: None, ops,
        };
        let prepared = request.prepare_local(false, false).unwrap();
        let at = live.submission_time(Timestamp(i64::from(time)), None);
        let (_, decided) = live.submit_ordered_recording(
            &prepared, PRINCIPAL, &DecisionScope::unrestricted(), at, &reservation::Order { attempt: None }, None, None, None,
        ).expect("no epoch was asked for");
        let journaled = DecidedSubmit::decode(&decided.expect("a decision that takes a position").encode().unwrap()).unwrap();
        follower.install_decided(&journaled).unwrap();
        assert_eq!(due(&mut follower), due(live));
        assert!(whole(&follower) == whole(live), "at {time}");
    };
    step(&mut live, 3, vec![note("first")]);
    let first = event(&mut live);
    step(&mut live, 4, vec![note("after the firing"), job(2), declare(2, Some(b"one"))]);
    step(&mut live, 5, vec![cancel(1, first)]);
    let second = due(&mut live)[0].1;
    step(&mut live, 6, vec![cancel(1, second), note("beside the cancel")]);
    step(&mut live, 7, vec![withdraw(2)]);
    step(&mut live, 8, vec![Mutation::Delete { table: jobs(), place: b"one".to_vec(), id: vec![1], units: BTreeSet::new() }]);
    assert!(due(&mut live).is_empty());
}

fn series_job(places: &[(u8, &[u8])]) -> Vec<Mutation> {
    std::iter::once(jobs_definition()).chain(places.iter().flat_map(|(id, place)| [job(*id), declare(*id, Some(place))])).collect()
}

fn series_edit(place: &[u8], op: Op) -> Mutation {
    Mutation::InstantSeries(SeriesEdit {
        table: table(), place: place.to_vec(), series_id: b"s".to_vec(), label: place.to_vec(), key_payload: vec![], op,
    })
}

fn sample(place: &[u8], unit: &[u8]) -> Mutation {
    series_edit(place, Op::Put(Sample {
        at_micros: 1, value: vec![1], label: place.to_vec(), units: [unit.to_vec()].into(),
        accepted_micros: None, expires_micros: None, expires_after_micros: None,
    }))
}

fn jobs_due(db: &mut MemoryDatabase) -> Vec<u8> { due(db).into_iter().map(|(job, _)| job).collect() }

#[test]
fn an_edit_and_an_erase_of_a_sample_arm_the_interests_on_its_place() {
    let mut db = series_hold_database();
    commit(&mut db, 2, vec![sample(b"one", b"unit/one"), sample(b"two", b"unit/two")]);
    commit(&mut db, 3, series_job(&[(1, b"one"), (2, b"two"), (3, b"three")]));
    commit(&mut db, 4, vec![series_edit(b"three", Op::Point(4))]);
    assert_eq!(jobs_due(&mut db), [3]);
    commit(&mut db, 5, vec![erase_unit(b"unit/two")]);
    assert_eq!(jobs_due(&mut db), [2, 3], "the erase names no series, and its place is told");
}

#[test]
fn an_erase_of_the_parent_arms_the_interests_of_its_fork_on_what_it_took() {
    let mut rows = MemoryDatabase::create([1; 16], [9; 32]);
    commit(&mut rows, 1, vec![definition()]);
    commit(&mut rows, 2, vec![census_put(b"one", 1, b"unit/one"), census_put(b"two", 2, b"unit/two")]);
    let mut series = series_hold_database();
    commit(&mut series, 2, vec![sample(b"one", b"unit/one"), sample(b"two", b"unit/two")]);
    for mut parent in [rows, series] {
        let mut child = parent.fork([2; 16], parent.head, [8; 32], ForkShare::Branch(None)).unwrap();
        commit(&mut child, 3, series_job(&[(1, b"one"), (2, b"two")]));
        commit(&mut parent, 4, vec![erase_unit(b"unit/one")]);
        child.purge(Timestamp(5)).unwrap();
        assert_eq!(jobs_due(&mut child), [1]);
    }
}

#[test]
fn an_erase_of_the_parent_ends_the_interest_on_a_row_that_the_fork_inherited() {
    let mut parent = MemoryDatabase::create([1; 16], [9; 32]);
    commit(&mut parent, 1, vec![definition(), jobs_definition()]);
    commit(&mut parent, 2, vec![job(1)]);
    let mut child = parent.fork([2; 16], parent.head, [8; 32], ForkShare::Branch(None)).unwrap();
    commit(&mut child, 3, vec![declare(1, None), note("first")]);
    event(&mut child);
    commit(&mut parent, 4, vec![erase_unit(b"unit/job")]);
    assert!(due(&mut child).is_empty(), "the erase hides the row before the fork settles it");
    child.purge(Timestamp(5)).unwrap();
    commit(&mut child, 6, vec![note("nobody follows")]);
    assert!(due(&mut child).is_empty());
    assert!(child.state.interests.is_empty() && child.state.deadlines.is_empty());
}
