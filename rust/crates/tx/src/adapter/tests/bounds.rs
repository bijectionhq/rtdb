//! Escrowed bounds on `app.seats`. The `charges` fixture groups on `label`
//! with a default group of `l`; governed fixtures exercise tenant scopes.

use std::{collections::{BTreeMap, BTreeSet}, num::NonZeroU64};

use rtdb_typed::bound::ledger::{BlockRow, BoundRow, LEASE_MICROS, Mode};
use rtdb_index::total::Overflow;
use rtdb_typed::{
    bound::{self, BoundKey, LedgerKey, timeline::{Node, Place}},
    judge::{BatchOutcome, Resolution},
    model::{ColumnDef, ColumnType, Defined, IndexDef, IndexKind, Row, TableDef, TableName, TotalBound, ValidTime, Value},
    submit::{
        Alternative, DeleteValidTime, Instant, BoundContributors, BoundCrossing, BoundDebit, BoundDebits, BoundDisposition, BoundGroup, BoundedAdd, BoundedAddGroup, Branch, Capacity, CapacityDisclosure, Condition, AdmittedBoundFit,
        Mutation, PutRow, Refusal, Submit,
        SubmitSite, Term, UnitVersion, Write,
    },
};

use rtdb_value::labels::DecisionVisibility;

use super::{View, submit};

/// The judge's commit time in these tests, and a lease that is alive at it.
const NOW: i64 = 120;
const ALIVE: i64 = NOW + LEASE_MICROS;

fn seats() -> TableName { TableName::new("app", "seats").unwrap() }

fn total_bound(max: u64, sum: &str) -> TotalBound {
    TotalBound::new(sum.to_owned(), max, vec!["label".to_owned()])
}

fn decide(view: &View, submit: &Submit) -> Result<Resolution, Refusal> {
    let visibility = DecisionVisibility::unrestricted();
    let at = rtdb_value::timestamp::Timestamp(NOW);
    super::Judge::judge_at(view, &visibility, super::PRINCIPAL, submit, at, super::super::fingerprint, |_| Ok(at))
}

fn outcome(view: &View, submit: &Submit) -> BatchOutcome {
    let Resolution::Append(batch) = decide(view, submit).unwrap() else { panic!("append") };
    batch.into_outcome()
}

fn bounded(max: u64, sum: &str) -> TableDef {
    let column = |name: &str, ty| ColumnDef { name: name.to_owned(), ty, nullable: true, backfill: None };
    TableDef {
        table: seats(),
        columns: vec![column("label", ColumnType::Utf8), column("amount", ColumnType::Int64)],
        indexes: vec![IndexDef {
            name: "charges".to_owned(),
            kind: IndexKind::Total {
                group_by: vec!["label".to_owned()], sums: vec!["amount".to_owned()], keeps_erased: false,
                overflow: Default::default(), on_expire: Default::default(), bound: Some(total_bound(max, sum)),
            },
        }],
        valid_mode: false.into(),
        expires: false,
        place_by: None,
        domain: None,
    }
}

fn seat(id: &[u8], amount: i64) -> Row {
    Row {
        id: id.to_vec(), place: b"home".to_vec(), units: Default::default(), valid: ValidTime::ALWAYS, expires: None,
        columns: [("label".to_owned(), Value::Utf8("l".to_owned())), ("amount".to_owned(), Value::Int64(amount))].into(),
    }
}

fn charge(scope: Vec<Value>, disposition: BoundDisposition) -> BoundDebit {
    BoundDebit { group: BoundGroup { table: seats(), index: "charges".into(), scope }, disposition }
}

fn refusing_charge(label: &str) -> BoundDebit {
    charge(vec![Value::Utf8(label.to_owned())], BoundDisposition::Refuse)
}

fn put_seat(id: &[u8], amount: i64) -> Mutation {
    put_group_seat(id, amount, "l")
}

fn put_group_seat(id: &[u8], amount: i64, label: &str) -> Mutation {
    Mutation::Put {
        table: seats(),
        row: PutRow {
            bound_debits: BoundDebits::new(vec![refusing_charge(label)]).unwrap(),
            id: id.to_vec(), place: b"home".to_vec(), units: Default::default(), valid_from: None, valid_to: None, expires: None,
            columns: [
                ("label".to_owned(), Term::Value(Value::Utf8(label.to_owned()))),
                ("amount".to_owned(), Term::Value(Value::Int64(amount))),
            ].into(),
        },
    }
}

fn delete_seat(id: &[u8]) -> Mutation { Mutation::Delete { table: seats(), place: b"home".to_vec(), id: id.to_vec(), units: Default::default() } }

/// A database whose `seats` total is bounded at `max` (of the row count where `sum` is empty), holding `rows`.
fn view(max: u64, sum: &str, rows: &[Row]) -> View {
    let mut view = View { definitions: [(seats(), Defined::fresh(bounded(max, sum)))].into(), ..View::default() };
    for row in rows {
        view.rows.insert((seats(), row.key()), vec![row.clone()]);
    }
    view
}

/// The refusal of `seats`' bound at label `l` to a cleared writer, with the fit/full bit.
fn capacity(full: bool, mutations: &[u32], crossing: (u32, u64)) -> Refusal {
    capacity_in(vec![Value::Utf8("l".to_owned())], full, mutations, &[], crossing)
}

fn capacity_in(scope: Vec<Value>, full: bool, mutations: &[u32], condition_adds: &[u32], (mutation_index, headroom): (u32, u64)) -> Refusal {
    Refusal::CapacityExceeded(Box::new(Capacity { disclosure: Some(CapacityDisclosure {
        table: seats(), index: "charges".to_owned(), scope, full,
        contributors: BoundContributors {
            mutations: mutations.iter().copied().collect(), condition_adds: condition_adds.iter().copied().collect(),
        },
        first_crossing: Some(BoundCrossing { site: SubmitSite::Primary, mutation_index, headroom }),
        exact_bound: true,
    }) }))
}

fn outcome_at(resolution: Result<Resolution, Refusal>) -> BatchOutcome {
    let Resolution::Append(batch) = resolution.unwrap() else { panic!("an appended decision") };
    batch.into_outcome()
}

fn denied(resolution: Result<Resolution, Refusal>) -> Refusal {
    let outcome = outcome_at(resolution);
    let BatchOutcome::Refused(cause) = outcome else { panic!("expected a refusal, got {outcome:?}") };
    cause
}

/// The bound every view here opens with, which the define at log position 0 began.
fn key(max: u64, sum: &str) -> LedgerKey {
    BoundKey::of(&seats(), "charges", &total_bound(max, sum), &seat(b"any", 0)).unwrap().begun(0)
}

fn with_parent(view: &mut View, key: &LedgerKey, parent: &BoundRow) {
    view.rows.insert((bound::bounds_table().table, key.parent_key()), vec![bound::parent_row(key, parent).unwrap().into_row()]);
}

fn with_block(view: &mut View, key: &LedgerKey, owner: u64, block: &BlockRow) {
    view.rows.insert((bound::bound_blocks_table().table, key.block_key(owner)), vec![bound::block_row(key, owner, block).unwrap().into_row()]);
}

/// The parent and the blocks a batch's writes moved.
fn moved(writes: &[Write]) -> (Option<BoundRow>, BTreeMap<u64, BlockRow>) {
    let (mut parent, mut blocks) = (None, BTreeMap::new());
    for write in writes {
        let Write::Put { table, row } = write else { continue };
        if *table == bound::bounds_table().table {
            parent = bound::read_parent(row);
        }
        if *table == bound::bound_blocks_table().table {
            blocks.insert(bound::block_owner(row).unwrap(), bound::read_block(row).unwrap());
        }
    }
    (parent, blocks)
}

fn writes(view: &View, ops: Vec<Mutation>) -> Vec<Write> {
    let BatchOutcome::Writes { writes, .. } = outcome(view, &submit(ops)) else { panic!("writes") };
    writes
}

#[test]
fn a_zero_maximum_survives_the_ordered_definition_and_catalog() {
    use crate::typed::cells::{DEFINITION_CELL, decode_definition, encode_definition};
    use rtdb_value::ordered::StructFields;

    let def = bounded(0, "amount");
    let request = submit(vec![Mutation::Define(def.clone())]);
    let Resolution::Append(batch) = decide(&View::default(), &request).unwrap() else { panic!("appended definition") };
    let frame = crate::adapter::SubmitFrame::from_batch(batch);
    let replayed = crate::adapter::SubmitFrame::decode(&frame.encode().unwrap()).unwrap();
    let BatchOutcome::Writes { writes, .. } = replayed.outcome() else { panic!("replayed definition") };
    let [Write::Define { def: recorded, .. }] = writes.as_slice() else { panic!("one ordered definition") };
    assert_eq!(recorded, &def);

    let defined = Defined::fresh(recorded.clone());
    let catalog = StructFields::from([(DEFINITION_CELL.to_owned(), encode_definition(&defined).unwrap())]);
    let restored = decode_definition(&catalog).unwrap();
    assert_eq!(restored, defined);
    restored.def.validate().unwrap();
    let view = View { definitions: [(seats(), restored)].into(), ..View::default() };
    let request = submit(vec![put_seat(b"zero", 0), put_seat(b"debit", 1), delete_seat(b"debit")]);
    assert_eq!(denied(decide(&view, &request)), capacity(true, &[1], (1, 0)).at(SubmitSite::Primary));
}

#[test]
fn a_zero_maximum_selects_the_cleared_fit_arm_without_allocating_a_block() {
    let empty = view(0, "amount", &[]);
    let group = BoundGroup { table: seats(), index: "charges".into(), scope: vec![Value::Utf8("l".into())] };
    for (amount, expected_branch, expected_row, expected_denials) in [
        (1, Branch::Alternative, b"denied".as_slice(), vec![group.clone()]),
        (0, Branch::Primary, b"debit".as_slice(), Vec::new()),
        (-1, Branch::Primary, b"debit".as_slice(), Vec::new()),
    ] {
        let request = Submit {
            alternative: Some(Alternative {
                condition: Condition::AdmittedBoundFit(AdmittedBoundFit::new(vec![group.clone()]).unwrap()),
                on_false: vec![put_seat(b"denied", 0)],
            }),
            ..submit(vec![put_seat(b"debit", amount)])
        };
        let BatchOutcome::Writes { branch, writes, fit_denials, .. } = outcome(&empty, &request) else { panic!("selected arm") };
        assert_eq!((branch, fit_denials), (expected_branch, expected_denials));
        let rows: Vec<_> = writes.iter().filter_map(|write| match write {
            Write::Put { table, row } if *table == seats() => Some(row.id.as_slice()),
            _ => None,
        }).collect();
        assert_eq!(rows, [expected_row]);
        let (_, blocks) = moved(&writes);
        assert!(blocks.is_empty(), "A bound of zero lends no block");
    }
}

/// A full bound names a scope of the arm it denies, to the caller and in the log, so a binding of that arm is judged first.
#[test]
fn a_full_bound_denies_no_arm_before_its_bindings_are_judged() {
    use rtdb_typed::erase::binding::{self, BindingEvidence, BindingIntent, BindingRef, BindingTime, BoundUnit};
    use rtdb_value::{labels::WriteLabels, timestamp::Timestamp};

    let binding = BindingRef { place: b"home".to_vec(), subject: [42; 32],
        intent: BindingIntent::Propose(BoundUnit::new_dated(54, 0, [3; 10]).unwrap()) };
    let full = |evidence| {
        let mut view = view(0, "amount", &[]);
        view.definitions.insert(binding::table(), Defined::fresh(binding::definition()));
        view.label_columns.insert(binding::table(), "_place".into());
        view.binding_time = BindingTime::new(Some(Timestamp(NOW)), None);
        view.bindings.insert(binding.key(), evidence);
        view
    };
    let group = BoundGroup { table: seats(), index: "charges".into(), scope: vec![Value::Utf8("l".into())] };
    let request = |fit: bool| {
        let Mutation::Put { table, row } = put_seat(b"bound", 1) else { unreachable!("a put") };
        let binding = binding.clone();
        Submit {
            alternative: fit.then(|| Alternative {
                condition: Condition::AdmittedBoundFit(AdmittedBoundFit::new(vec![group.clone()]).unwrap()),
                on_false: vec![put_seat(b"denied", 0)],
            }),
            ..submit(vec![Mutation::PutBound { table, row, bindings: vec![binding] }])
        }
    };
    let open = full(BindingEvidence::Vacant { point: binding.point(54) });
    assert!(matches!(denied(decide(&open, &request(false))).site_and_cause().1, Refusal::CapacityExceeded(_)));
    let BatchOutcome::Writes { branch: Branch::Alternative, fit_denials, .. } = outcome(&open, &request(true)) else { panic!("the bound is full") };
    assert_eq!(fit_denials, [group.clone()]);

    let closed = full(BindingEvidence::Closed);
    let elsewhere = DecisionVisibility::unrestricted().with_write_labels(WriteLabels::Only([b"elsewhere".to_vec()].into()));
    for fit in [false, true] {
        let request = request(fit);
        let refused = decide(&closed, &request).unwrap_err();
        assert_eq!(refused.site_and_cause().1, &Refusal::BindingClosed { mutation: 0, binding_ref_index: 0, binding_ref: binding.clone() });
        let hidden = super::Judge::judge_at(&open, &elsewhere, super::PRINCIPAL, &request, Timestamp(NOW),
            super::super::fingerprint, |_| Ok(Timestamp(NOW)));
        assert_eq!(hidden.unwrap_err(), Refusal::ProtectedRowUnreadable);
        // Once a closure is retired, only the proposal's date tells the unit from an open one.
        let mut retired = full(BindingEvidence::Vacant { point: binding.point(54) });
        retired.binding_time = BindingTime::new(Some(Timestamp(NOW)),
            Some((Timestamp(40_000_000), std::time::Duration::from_secs(12), std::time::Duration::from_secs(2))));
        assert_eq!(decide(&retired, &request).unwrap_err().site_and_cause().1,
            &Refusal::BindingProposalExpired { mutation: 0, binding_ref_index: 0 });
    }

    // Another live unit at the point is no closure, so the fit is answered without another round.
    let other = BoundUnit::new_dated(54, 0, [4; 10]).unwrap();
    let conflicting = full(BindingEvidence::Live { point: binding.point(54), unit: other });
    assert!(matches!(outcome(&conflicting, &request(true)), BatchOutcome::Writes { branch: Branch::Alternative, .. }));

    // An existing unit is open only while it is the live one. Here it was erased, its closure is retired and another unit
    // is live at its point, or an earlier write of the arm creates that other unit.
    let bind = |id: &[u8], intent| {
        let Mutation::Put { table, row } = put_seat(id, 1) else { unreachable!("a put") };
        Mutation::PutBound { table, row, bindings: vec![BindingRef { intent, ..binding.clone() }] }
    };
    let existing = BindingIntent::Existing(binding.intent.unit());
    for (view, before) in [(&conflicting, Vec::new()), (&open, vec![bind(b"first", BindingIntent::Propose(other))])] {
        let mutation = before.len();
        for fit in [false, true] {
            let ops = before.iter().cloned().chain([bind(b"bound", existing)]).collect();
            let refused = decide(view, &Submit { ops, ..request(fit) }).unwrap_err();
            assert_eq!(refused.site_and_cause().1, &Refusal::BindingConflict {
                mutation, current: other, binding_ref_index: 0, binding_ref: BindingRef { intent: existing, ..binding.clone() },
            });
        }
    }

    // An undecided erase parks the attempt before anything is answered.
    for fit in [false, true] {
        assert_eq!(decide(&full(BindingEvidence::Freezing), &request(fit)).unwrap_err().site_and_cause().1, &Refusal::BindingParked);
    }
}

#[test]
fn a_zero_maximum_records_uncleared_spend_as_debt() {
    let empty = view(0, "amount", &[]);
    let visibility = DecisionVisibility::unrestricted();
    let mut debit = put_seat(b"debit", 1);
    let Mutation::Put { row, .. } = &mut debit else { unreachable!("a put") };
    row.bound_debits = BoundDebits::new(vec![charge(vec![Value::Utf8("l".into())], BoundDisposition::OweDebt)]).unwrap();
    let writes = committed(&empty, &visibility, vec![debit]);
    assert!(writes.iter().any(|write| matches!(write, Write::Put { table, row } if *table == seats() && row.id == b"debit")));
    let (parent, blocks) = moved(&writes);
    let parent = parent.unwrap();
    assert_eq!((parent.max, parent.free, parent.debt, parent.granted(0)), (0, 0, 1, 1));
    assert!(parent.accounts().is_some_and(|accounts| accounts.conserved()));
    assert_eq!((blocks[&0].spent, blocks[&0].headroom, blocks[&0].live_headroom(0, NOW)), (1, 0, 0));
}

#[test]
fn at_one_owner_a_first_spend_borrows_from_the_parent_at_home_and_the_next_is_a_local_add() {
    let empty = view(10, "", &[]);
    let (parent, blocks) = moved(&writes(&empty, vec![put_seat(b"a", 1)]));
    let parent = parent.expect("the first spend borrows from a parent never lent");
    assert_eq!((parent.free, parent.granted(0)), (5, 5), "half of what is free");
    assert_eq!(blocks[&0], BlockRow { spent: 1, headroom: 4, lease_until: ALIVE, lent_under: 10 });
    let mut next = view(10, "", &[seat(b"a", 1)]);
    with_parent(&mut next, &key(10, ""), &parent);
    with_block(&mut next, &key(10, ""), 0, &blocks[&0]);
    let (parent, blocks) = moved(&writes(&next, vec![put_seat(b"b", 1)]));
    assert_eq!(parent, None, "a spend within the block writes only the block");
    assert_eq!((blocks[&0].spent, blocks[&0].headroom), (2, 3));
}

#[test]
fn a_spend_past_the_bound_refuses_capacity_exceeded_and_a_refund_is_never_refused() {
    let mut full = view(2, "", &[seat(b"a", 1), seat(b"b", 1)]);
    with_parent(&mut full, &key(2, ""), &BoundRow { mode: Mode::Lending, max: 2, free: 0, debt: 0, credits: BTreeMap::new(), blocks: [(0, 2)].into() });
    with_block(&mut full, &key(2, ""), 0, &BlockRow { spent: 2, headroom: 0, lease_until: ALIVE, lent_under: 2 });
    assert_eq!(denied(decide(&full, &submit(vec![put_seat(b"c", 1)]))), capacity(true, &[0], (0, 0)).at(SubmitSite::Primary), "2 of 2 spent: full");
    let (_, blocks) = moved(&writes(&full, vec![delete_seat(b"a")]));
    assert_eq!((blocks[&0].spent, blocks[&0].headroom), (1, 1), "a refund moves spent back into headroom");
    let (parent, blocks) = moved(&writes(&full, vec![delete_seat(b"a"), put_seat(b"c", 1)]));
    assert!(parent.is_none() && blocks.is_empty(), "a refund in the same batch funds the spend: the batch's net change is judged, here none");
}

/// Two owners: `Home` (0) has spent its block of 4, shard 7 holds 6 of which it spent 2.
fn two_owners() -> View { two_owners_for("") }

fn two_owners_for(sum: &str) -> View {
    let mut view = view(10, sum, &[]);
    with_parent(&mut view, &key(10, sum), &BoundRow { mode: Mode::Lending, max: 10, free: 0, debt: 0, credits: BTreeMap::new(), blocks: [(0, 4), (7, 6)].into() });
    with_block(&mut view, &key(10, sum), 0, &BlockRow { spent: 4, headroom: 0, lease_until: ALIVE, lent_under: 10 });
    with_block(&mut view, &key(10, sum), 7, &BlockRow { spent: 2, headroom: 4, lease_until: ALIVE, lent_under: 10 });
    view
}

#[test]
fn a_refusal_comes_only_after_every_other_owners_headroom_is_folded_back_at_one_cut() {
    let view = two_owners();
    let four: Vec<Mutation> = [b"c", b"d", b"e", b"f"].iter().map(|id| put_seat(*id, 1)).collect();
    let (parent, blocks) = moved(&writes(&view, four.clone()));
    assert_eq!(blocks[&7], BlockRow { spent: 2, headroom: 0, lease_until: ALIVE, lent_under: 10 }, "shard 7's headroom came back, its spent stayed");
    assert_eq!(blocks[&0].spent, 8);
    let parent = parent.expect("the reclaim and the lend write the parent");
    assert_eq!((parent.free, parent.granted(7)), (0, 2));
    assert!(parent.accounts().is_some_and(|accounts| accounts.conserved()));
    let mut five = four;
    five.push(put_seat(b"g", 1));
    assert_eq!(denied(decide(&view, &submit(five))), capacity(false, &[0, 1, 2, 3, 4], (4, 4)).at(SubmitSite::Primary), "4 + 2 spent and 5 more exceed 10, exactly; a smaller spend fits");
}

#[test]
fn a_bound_row_the_judge_has_not_read_re_plans_the_batch_and_refuses_nothing() {
    let mut view = two_owners();
    view.bounds_unread.insert(key(10, "").block_key(7));
    assert_eq!(
        decide(&view, &submit(vec![put_seat(b"c", 1)])).unwrap_err(),
        Refusal::BoundUnread { keys: vec![(bound::bound_blocks_table().table, key(10, "").block_key(7))] },
        "no refusal before the reclaim reads every block",
    );
    view.bounds_unread.clear();
    assert!(matches!(decide(&view, &submit(vec![put_seat(b"c", 1)])), Ok(Resolution::Append(_))));
}

#[test]
fn lowering_the_maximum_owes_debt_and_refuses_new_spends_until_the_total_is_back_under_it() {
    let rows = [seat(b"a", 1), seat(b"b", 1), seat(b"c", 1), seat(b"d", 1), seat(b"e", 1)];
    let mut lowered = view(3, "", &rows);
    with_parent(&mut lowered, &key(3, ""), &BoundRow { mode: Mode::Lending, max: 10, free: 4, debt: 0, credits: BTreeMap::new(), blocks: [(0, 6)].into() });
    with_block(&mut lowered, &key(3, ""), 0, &BlockRow { spent: 5, headroom: 1, lease_until: ALIVE, lent_under: 10 });
    assert_eq!(denied(decide(&lowered, &submit(vec![put_seat(b"f", 1)]))), capacity(true, &[0], (0, 0)).at(SubmitSite::Primary),
        "headroom lent under 10 does not spend under 3");
    let (parent, blocks) = moved(&writes(&lowered, vec![delete_seat(b"a"), delete_seat(b"b"), delete_seat(b"c")]));
    assert_eq!(parent, None, "a refund asks nobody");
    assert_eq!((blocks[&0].spent, blocks[&0].headroom), (2, 4), "the 5 spent above the new maximum were never refused retroactively");
    let mut refunded = view(3, "", &rows[3..]);
    with_parent(&mut refunded, &key(3, ""), &BoundRow { mode: Mode::Lending, max: 10, free: 4, debt: 0, credits: BTreeMap::new(), blocks: [(0, 6)].into() });
    with_block(&mut refunded, &key(3, ""), 0, &blocks[&0]);
    let (parent, blocks) = moved(&writes(&refunded, vec![put_seat(b"f", 1)]));
    let parent = parent.expect("the spend re-lends under the lowered maximum");
    assert_eq!((parent.max, parent.debt, blocks[&0].spent), (3, 0, 3), "the debt was paid back first");
    assert!(parent.accounts().is_some_and(|accounts| accounts.conserved()));
}

#[test]
fn lowering_to_zero_invalidates_a_live_lease_and_refunds_still_fit() {
    let existing = seat(b"existing", 1);
    let mut held = view(4, "amount", &[existing]);
    let key = key(4, "amount");
    with_parent(&mut held, &key, &BoundRow { mode: Mode::Lending, max: 4, free: 2, debt: 0, credits: BTreeMap::new(), blocks: [(0, 2)].into() });
    with_block(&mut held, &key, 0, &BlockRow { spent: 1, headroom: 1, lease_until: ALIVE, lent_under: 4 });

    let redefine = writes(&held, vec![Mutation::Define(bounded(0, "amount"))]);
    let [Write::Define { def, .. }] = redefine.as_slice() else { panic!("a redefine with no escrow writes") };
    held.definitions.get_mut(&seats()).unwrap().def = def.clone();
    let debit = submit(vec![put_seat(b"debit", 1)]);
    assert_eq!(denied(decide(&held, &debit)), capacity(true, &[0], (0, 0)).at(SubmitSite::Primary));

    let refund = writes(&held, vec![delete_seat(b"existing")]);
    assert_eq!((moved(&refund), deleted(&refund)), ((None, BTreeMap::new()), account(&key)), "no lease lives under a lower maximum");
}

#[test]
fn a_bounded_add_spends_its_delta_on_a_sum_bound() {
    let mut view = view(10, "amount", &[seat(b"a", 3)]);
    with_parent(&mut view, &key(10, "amount"), &BoundRow { mode: Mode::Lending, max: 10, free: 5, debt: 0, credits: BTreeMap::new(), blocks: [(0, 5)].into() });
    with_block(&mut view, &key(10, "amount"), 0, &BlockRow { spent: 3, headroom: 2, lease_until: ALIVE, lent_under: 10 });
    let add = |delta| Mutation::Add(BoundedAdd {
        bound_debits: BoundDebits::new(vec![refusing_charge("l")]).unwrap(),
        table: seats(), place: b"home".to_vec(), id: b"a".to_vec(), column: "amount".to_owned(), delta, min: i64::MIN, max: i64::MAX,
        overflow: Overflow::Refuse, expires: None, units_on_create: Default::default(),
        bindings: Vec::new(),
    });
    let (parent, blocks) = moved(&writes(&view, vec![add(2)]));
    assert_eq!((parent, blocks[&0].spent, blocks[&0].headroom), (None, 5, 0), "within the block: a local add");
    let (parent, blocks) = moved(&writes(&view, vec![add(3)]));
    assert!(parent.is_some(), "past the block: a borrow in the same commit");
    assert_eq!(blocks[&0].spent, 6);
    assert_eq!(denied(decide(&view, &submit(vec![add(8)]))), capacity(false, &[0], (0, 7)).at(SubmitSite::Primary), "3 + 8 exceeds 10");
    let (_, blocks) = moved(&writes(&view, vec![add(-3)]));
    assert_eq!(blocks[&0].spent, 0, "a credit is never refused");
}

#[test]
fn no_submission_defines_or_writes_the_bound_tables() {
    let put = Mutation::Put {
        table: bound::bounds_table().table,
        row: PutRow {
            bound_debits: Default::default(),
            id: b"forged".to_vec(), place: b"bound".to_vec(), units: Default::default(), valid_from: None, valid_to: None, expires: None,
            columns: Default::default(),
        },
    };
    assert_eq!(decide(&view(1, "", &[]), &submit(vec![put])).unwrap_err(), Refusal::InvalidMutation { mutation: 0 });
    assert_eq!(decide(&View::default(), &submit(vec![Mutation::Define(bound::bound_blocks_table())])).unwrap_err(),
        Refusal::InvalidMutation { mutation: 0 });
}

/// `seats` governed by its `tenant` label (SHARD-v2 R59, R45), its bound over `scope`: `tenant` fixes one label per bound, none spans
/// every label. Full: two rows at tenant `low`, the bound at 2.
fn governed(scope: &[&str]) -> View {
    let mut def = bounded(2, "");
    def.columns.push(ColumnDef { name: "tenant".to_owned(), ty: ColumnType::Binary, nullable: true, backfill: None });
    let bound = TotalBound {
        ..TotalBound::new(String::new(), 2, scope.iter().map(|name| (*name).to_owned()).collect())
    };
    def.indexes[0].kind = IndexKind::Total {
        group_by: vec!["tenant".to_owned()], sums: vec!["amount".to_owned()], keeps_erased: false,
        overflow: Default::default(), on_expire: Default::default(), bound: Some(bound.clone()),
    };
    let tenant = |mut row: Row| {
        row.columns.insert("tenant".to_owned(), Value::Binary(b"low".to_vec()));
        row
    };
    let rows = [tenant(seat(b"a", 1)), tenant(seat(b"b", 1))];
    let mut view = View { definitions: [(seats(), Defined::fresh(def))].into(), ..View::default() };
    view.label_columns.insert(seats(), "tenant".to_owned());
    for row in &rows {
        view.rows.insert((seats(), row.key()), vec![row.clone()]);
    }
    let key = BoundKey::of(&seats(), "charges", &bound, &rows[0]).unwrap().begun(0);
    with_parent(&mut view, &key, &BoundRow { mode: Mode::Lending, max: 2, free: 0, debt: 0, credits: BTreeMap::new(), blocks: [(0, 2)].into() });
    with_block(&mut view, &key, 0, &BlockRow { spent: 2, headroom: 0, lease_until: ALIVE, lent_under: 2 });
    view
}

fn put_tenant_seat(id: &[u8], scope: &[&str], disposition: BoundDisposition) -> Mutation {
    let Mutation::Put { table, mut row } = put_seat(id, 1) else { unreachable!("a put") };
    row.columns.insert("tenant".to_owned(), Term::Value(Value::Binary(b"low".to_vec())));
    row.bound_debits = BoundDebits::new(vec![charge(tenant_values(scope), disposition)]).unwrap();
    Mutation::Put { table, row }
}

fn tenant_values(scope: &[&str]) -> Vec<Value> {
    scope.iter().map(|_| Value::Binary(b"low".to_vec())).collect()
}

fn judge_as(view: &View, visibility: &rtdb_value::labels::DecisionVisibility, ops: Vec<Mutation>) -> Result<Resolution, Refusal> {
    let at = rtdb_value::timestamp::Timestamp(NOW);
    super::Judge::judge_at(view, visibility, super::PRINCIPAL, &submit(ops), at, super::super::fingerprint, |_| Ok(at))
}

fn scoped(label: &[u8]) -> DecisionVisibility {
    use rtdb_value::labels::{LabelScope, ReaderScope};
    ReaderScope::scoped(LabelScope { read: [label.to_vec()].into(), write: [label.to_vec()].into() }).for_decision()
}

/// The refusal of `governed`'s full bound at tenant `low` (its scope `scope`), with the fit/full bit only where `cleared`.
fn tenant_capacity(scope: &[&str]) -> Refusal {
    capacity_in(tenant_values(scope), true, &[0], &[], (0, 0)).at(SubmitSite::Primary)
}

/// A row of `governed`'s `seats` at tenant `low`.
fn governed_row(id: &[u8]) -> Row {
    let mut row = seat(id, 1);
    row.columns.insert("tenant".to_owned(), Value::Binary(b"low".to_vec()));
    row
}

/// The writes of a batch `visibility`'s writer commits.
fn committed(view: &View, visibility: &rtdb_value::labels::DecisionVisibility, ops: Vec<Mutation>) -> Vec<Write> {
    let Ok(Resolution::Append(batch)) = judge_as(view, visibility, ops) else { panic!("the batch commits") };
    let BatchOutcome::Writes { writes, .. } = batch.into_outcome() else { panic!("writes") };
    writes
}

#[test]
fn a_cleared_refusal_names_the_bound_and_carries_the_fit_bit() {
    let fixed = governed(&["tenant"]);
    let refused = denied(judge_as(&fixed, &scoped(b"low"), vec![put_tenant_seat(b"c", &["tenant"], BoundDisposition::Refuse)]));
    assert_eq!(refused, tenant_capacity(&["tenant"]), "a writer with bound write authority learns the bound is full");
    let (_, disclosure) = refused.bound_denial().unwrap();
    assert_eq!((&disclosure.table, disclosure.index.as_str(), &disclosure.scope, disclosure.full),
        (&seats(), "charges", &vec![Value::Binary(b"low".to_vec())], true), "the identity the write supplied, and the bit: full");
    assert_eq!(denied(decide(&governed(&[]), &submit(vec![put_tenant_seat(b"c", &[], BoundDisposition::Refuse)]))), tenant_capacity(&[]),
        "an unrestricted writer is refused alike across labels");
}

#[test]
fn an_uncleared_refusal_carries_no_fit_bit() {
    let Refusal::CapacityExceeded(capacity) = Capacity::refused(seats(), "charges".to_owned(), Vec::new(), false, true) else {
        unreachable!("a capacity refusal")
    };
    assert_eq!(capacity.disclosure, None);
    for (scope, visibility) in [
        (&[][..], DecisionVisibility::unrestricted()),
        (&["tenant"][..], scoped(b"low")),
    ] {
        let view = governed(scope);
        assert!(matches!(outcome_at(judge_as(&view, &visibility, vec![put_tenant_seat(b"c", scope, BoundDisposition::OweDebt)])), BatchOutcome::Writes { .. }));
    }
}

#[test]
fn an_uncleared_debit_creates_debt_and_commits() {
    for (scope, visibility) in [
        (&[][..], DecisionVisibility::unrestricted()),
        (&["tenant"][..], scoped(b"low")),
    ] {
        let view = governed(scope);
        let writes = committed(&view, &visibility, vec![put_tenant_seat(b"c", scope, BoundDisposition::OweDebt)]);
        assert!(writes.iter().any(|write| matches!(write, Write::Put { table, .. } if *table == seats())), "the debit itself commits");
        let (parent, blocks) = moved(&writes);
        let parent = parent.expect("the debt is the parent's");
        assert_eq!((parent.free, parent.debt, parent.granted(0)), (0, 1, 3), "2 of 2 spent, the third owed");
        assert!(parent.accounts().is_some_and(|accounts| accounts.conserved()));
        assert_eq!((blocks[&0].spent, blocks[&0].headroom), (3, 0));
        assert_eq!(blocks[&0].live_headroom(2, NOW), 0, "the debt lapses the block: no refund is spent locally while it stands");
    }
}

#[test]
fn a_later_cleared_spend_is_judged_against_max_plus_debt() {
    let scope = ["tenant"];
    let (parent, blocks) = moved(&committed(&governed(&scope), &scoped(b"low"), vec![put_tenant_seat(b"c", &scope, BoundDisposition::OweDebt)]));
    let parent = parent.expect("the parent owes 1");
    let key = BoundKey::of(&seats(), "charges", &TotalBound::new(String::new(), 2, vec!["tenant".to_owned()]),
        &governed_row(b"c")).unwrap().begun(0);
    // The bound as the debit left it, holding `rows` and the block `block`.
    let at = |rows: &[&[u8]], parent: &BoundRow, block: &BlockRow| {
        let mut view = governed(&scope);
        view.rows.retain(|(table, _), _| *table != seats());
        for id in rows {
            let row = governed_row(id);
            view.rows.insert((seats(), row.key()), vec![row]);
        }
        with_parent(&mut view, &key, parent);
        with_block(&mut view, &key, 0, block);
        view
    };
    let owed = at(&[b"a", b"b", b"c"], &parent, &blocks[&0]);
    assert_eq!(denied(judge_as(&owed, &scoped(b"low"), vec![put_tenant_seat(b"d", &scope, BoundDisposition::Refuse)])), tenant_capacity(&scope),
        "3 spent against a maximum of 2 with 1 owed: full, for a cleared writer");
    let (parent, refunded) = moved(&committed(&owed, &scoped(b"low"), vec![delete_seat(b"a")]));
    let parent = parent.unwrap();
    assert_eq!((parent.mode, parent.debt, parent.free), (Mode::Exact, 0, 0));
    let still_full = at(&[b"b", b"c"], &parent, &refunded[&0]);
    assert_eq!(denied(judge_as(&still_full, &scoped(b"low"), vec![put_tenant_seat(b"d", &scope, BoundDisposition::Refuse)])),
        tenant_capacity(&scope));
    let (parent, room) = moved(&committed(&still_full, &scoped(b"low"), vec![delete_seat(b"b")]));
    let parent = parent.unwrap();
    assert_eq!((parent.mode, parent.free), (Mode::Lending, 1));
    assert!(matches!(judge_as(&at(&[b"c"], &parent, &room[&0]), &scoped(b"low"), vec![put_tenant_seat(b"d", &scope, BoundDisposition::Refuse)]), Ok(Resolution::Append(_))),
        "1 of 2 spent once the debt is paid: the spend borrows the room back");
}

#[test]
fn only_the_arm_a_condition_selects_is_judged_against_a_bound() {
    // `seats` is full at 2. The condition adds 1 to seat `a`'s amount, true while it stays at most `max`; it changes no count.
    let mut full = view(2, "", &[seat(b"a", 1), seat(b"b", 1)]);
    with_parent(&mut full, &key(2, ""), &BoundRow { mode: Mode::Lending, max: 2, free: 0, debt: 0, credits: BTreeMap::new(), blocks: [(0, 2)].into() });
    with_block(&mut full, &key(2, ""), 0, &BlockRow { spent: 2, headroom: 0, lease_until: ALIVE, lent_under: 2 });
    let condition = |max| BoundedAdd {
        bound_debits: Default::default(),
        table: seats(), place: b"home".to_vec(), id: b"a".to_vec(), column: "amount".to_owned(), delta: 1, min: i64::MIN, max,
        overflow: Overflow::Refuse, expires: None, units_on_create: Default::default(),
        bindings: Vec::new(),
    };
    let request = |max, primary: Vec<Mutation>, on_false: Vec<Mutation>| Submit {
        alternative: Some(Alternative { condition: Condition::Adds(BoundedAddGroup::new(vec![condition(max)]).unwrap()), on_false }),
        ..submit(primary)
    };
    let over = || vec![put_seat(b"c", 1)];
    let within = |id: &[u8]| vec![put_seat(id, 5)];
    let BatchOutcome::Writes { branch, .. } = outcome(&full, &request(1, over(), within(b"a"))) else { panic!("writes") };
    assert_eq!(branch, Branch::Alternative, "the condition is false: the primary arm's spend past the bound is never judged");
    let BatchOutcome::Writes { branch, .. } = outcome(&full, &request(10, within(b"b"), over())) else { panic!("writes") };
    assert_eq!(branch, Branch::Primary, "the condition is true: the alternative arm's spend past the bound is never judged");
    assert_eq!(denied(decide(&full, &request(10, over(), within(b"a")))), capacity(true, &[0], (0, 0)).at(SubmitSite::Primary),
        "the selected arm is judged, and its refusal names the arm");
    let refused = denied(decide(&full, &request(1, within(b"a"), over())));
    let (branch, disclosure) = refused.bound_denial().unwrap();
    assert_eq!(branch, Branch::Alternative);
    assert_eq!(disclosure.contributors.mutations, [0].into());
    assert_eq!(disclosure.first_crossing, Some(BoundCrossing { site: SubmitSite::Alternative, mutation_index: 0, headroom: 0 }));
}

#[test]
fn a_bound_denial_attributes_the_net_overlay_and_condition_adds_separately() {
    let rows = [seat(b"a", 3), seat(b"b", 2)];
    let mut full = view(6, "amount", &rows);
    let key = key(6, "amount");
    with_parent(&mut full, &key, &BoundRow { mode: Mode::Lending, max: 6, free: 0, debt: 0, credits: BTreeMap::new(), blocks: [(0, 6)].into() });
    with_block(&mut full, &key, 0, &BlockRow { spent: 5, headroom: 1, lease_until: ALIVE, lent_under: 6 });
    let add = |id: &[u8], delta| BoundedAdd {
        bound_debits: BoundDebits::new(vec![refusing_charge("l")]).unwrap(),
        table: seats(), place: b"home".to_vec(), id: id.to_vec(), column: "amount".to_owned(), delta,
        min: i64::MIN, max: i64::MAX, overflow: Overflow::Refuse, expires: None, units_on_create: Default::default(),
        bindings: Vec::new(),
    };
    let request = Submit {
        alternative: Some(Alternative {
            condition: Condition::Adds(BoundedAddGroup::new(vec![add(b"b", 1)]).unwrap()),
            on_false: vec![put_seat(b"unused", 50)],
        }),
        ..submit(vec![
            put_seat(b"c", 50), put_seat(b"c", 2), put_seat(b"a", 2),
            Mutation::Add(add(b"c", 1)), put_seat(b"cancelled", 20), delete_seat(b"cancelled"),
        ])
    };
    let Resolution::Append(batch) = decide(&full, &request).unwrap() else { panic!("a recorded denial") };
    let encoded = crate::adapter::SubmitFrame::from_batch(batch).encode().unwrap();
    let decoded = crate::adapter::SubmitFrame::decode(&encoded).unwrap();
    let cause = capacity_in(vec![Value::Utf8("l".to_owned())], false, &[0, 3, 4], &[0], (0, 1)).at(SubmitSite::Primary);
    assert_eq!(decoded.outcome(), &BatchOutcome::Refused(cause.clone()));
    assert_eq!(decoded.evidence([0; 32]), rtdb_typed::submit::Evidence::Refused(cause));
}

#[test]
fn a_failed_reclaim_records_only_escrow_and_the_next_denial_reads_only_the_parent() {
    let mut view = two_owners();
    let key = key(10, "");
    let request = submit((0..5).map(|id| put_seat(&[b'a' + id], 1)).collect());
    let Resolution::Append(batch) = decide(&view, &request).unwrap() else { panic!("a recorded refusal") };
    let frame = crate::adapter::SubmitFrame::from_batch(batch);
    let frame = crate::adapter::SubmitFrame::decode(&frame.encode().unwrap()).unwrap();
    let (parent, blocks) = moved(frame.reclaimed_bounds());
    let parent = parent.unwrap();
    assert_eq!((parent.mode, parent.free, parent.debt), (Mode::Exact, 4, 0));
    assert_eq!((blocks[&0].spent, blocks[&7].spent), (4, 2));
    assert!(blocks.values().all(|block| block.headroom == 0 && block.lease_until == i64::MIN));

    with_parent(&mut view, &key, &parent);
    view.bounds_unread.extend([key.block_key(0), key.block_key(7)]);
    let Resolution::Append(batch) = decide(&view, &request).unwrap() else { panic!("a recorded refusal") };
    assert!(batch.reclaimed_bounds().is_empty());
    let BatchOutcome::Refused(cause) = batch.outcome() else { panic!("a capacity refusal") };
    assert!(cause.bound_denial().unwrap().1.exact_bound);
}

#[test]
fn a_fit_condition_spends_or_records_the_denial_arm_at_the_same_cut() {
    let empty = view(2, "amount", &[]);
    let condition = AdmittedBoundFit::new(vec![
        BoundGroup { table: seats(), index: "charges".into(), scope: vec![Value::Utf8("l".into())] },
        ]).unwrap();
    let request = |amount| Submit {
        alternative: Some(Alternative {
            condition: Condition::AdmittedBoundFit(condition.clone()),
            on_false: vec![put_seat(b"recorded-denial", 0)],
        }),
        ..submit(vec![put_seat(b"debit", amount)])
    };
    for (amount, expected_branch, expected_row) in [
        (2, Branch::Primary, b"debit".as_slice()),
        (3, Branch::Alternative, b"recorded-denial".as_slice()),
    ] {
        let Resolution::Append(batch) = decide(&empty, &request(amount)).unwrap() else { panic!("appended arm") };
        let frame = crate::adapter::SubmitFrame::from_batch(batch);
        let frame = crate::adapter::SubmitFrame::decode(&frame.encode().unwrap()).unwrap();
        let BatchOutcome::Writes { branch, writes, .. } = frame.outcome() else { panic!("writes") };
        assert_eq!(*branch, expected_branch);
        let rows: Vec<_> = writes.iter().filter_map(|write| match write {
            Write::Put { table, row } if *table == seats() => Some(row.id.as_slice()),
            _ => None,
        }).collect();
        assert_eq!(rows, vec![expected_row]);
        assert_eq!(moved(writes).0.map(|parent| parent.mode), match expected_branch {
            Branch::Primary => Some(Mode::Lending),
            Branch::Alternative => None,
        }, "an absent account denies without a row");
    }

    let other_group = put_group_seat(b"other", 3, "other");
    let mut req = request(1);
    req.ops.push(other_group);
    let refused = denied(decide(&empty, &req));
    let (branch, disclosure) = refused.bound_denial().unwrap();
    assert_eq!(branch, Branch::Primary);
    assert_eq!(disclosure.scope, vec![Value::Utf8("other".into())]);
}

#[test]
fn a_fit_receipt_lists_crossed_groups_in_request_order_not_key_order() {
    let empty = view(2, "amount", &[]);
    let group = |scope: &str| BoundGroup { table: seats(), index: "charges".into(), scope: vec![Value::Utf8(scope.into())] };
    assert!(AdmittedBoundFit::new(vec![group("a"), group("b"), group("a")]).is_none());
    let request = Submit {
        alternative: Some(Alternative {
            condition: Condition::AdmittedBoundFit(AdmittedBoundFit::new(vec![group("c"), group("b"), group("a")]).unwrap()),
            on_false: vec![put_seat(b"recorded-denial", 0)],
        }),
        ..submit(vec![put_group_seat(b"1", 3, "a"), put_group_seat(b"2", 1, "b"), put_group_seat(b"3", 3, "c")])
    };
    let Resolution::Append(batch) = decide(&empty, &request).unwrap() else { panic!("the denial arm") };
    let BatchOutcome::Writes { branch, fit_denials, .. } = batch.outcome() else { panic!("writes") };
    assert_eq!(*branch, Branch::Alternative);
    assert_eq!(*fit_denials, vec![group("c"), group("a")]);
}

#[test]
fn denial_replay_consumes_each_requested_group_once_in_typed_equality_order() {
    let group = |x| BoundGroup {
        table: seats(), index: "charges".into(),
        scope: vec![Value::Float64(rtdb_typed::model::F64(x))],
    };
    let other_nan = f64::from_bits(0xfff0_0000_0000_0001);
    let submitted = vec![group(-0.0), group(f64::NAN), group(0.0)];
    let fit = AdmittedBoundFit::new(submitted.clone()).unwrap();
    assert!(fit.admits_denials(&submitted));
    assert!(fit.admits_denials(&[group(-0.0), group(0.0)]));
    assert!(fit.admits_denials(&[group(other_nan)]));
    assert!(AdmittedBoundFit::new(vec![group(other_nan), group(f64::NAN)]).is_none());
    let nested = BoundGroup { scope: vec![Value::List(Vec::new())], ..group(0.0) };
    assert!(AdmittedBoundFit::new(vec![nested]).is_none(), "no bound groups by a list");
    assert!(!fit.admits_denials(&[]));
    assert!(!fit.admits_denials(&[group(1.0)]));
    assert!(!fit.admits_denials(&[group(0.0), group(-0.0)]));
    assert!(!fit.admits_denials(&[group(f64::NAN), group(other_nan)]));
}

#[test]
fn a_multi_bound_fit_condition_records_the_failing_targets_even_without_a_denial_write() {
    let receiver = BoundGroup { table: seats(), index: "charges".into(), scope: vec![Value::Utf8("l".into())] };
    let ceiling = BoundGroup { table: seats(), index: "ceiling".into(), scope: Vec::new() };
    let request = |amount| {
        let mut debit = put_seat(b"debit", amount);
        let Mutation::Put { row, .. } = &mut debit else { unreachable!("a put") };
        row.bound_debits = BoundDebits::new(vec![
            refusing_charge("l"),
            BoundDebit { group: ceiling.clone(), disposition: BoundDisposition::Refuse },
        ]).unwrap();
        Submit {
            alternative: Some(Alternative {
                condition: Condition::AdmittedBoundFit(AdmittedBoundFit::new(vec![ceiling.clone(), receiver.clone()]).unwrap()),
                on_false: Vec::new(),
            }),
            ..submit(vec![debit])
        }
    };
    let mut def = bounded(5, "amount");
    def.indexes.push(IndexDef {
        name: ceiling.index.clone(),
        kind: IndexKind::Total {
            group_by: Vec::new(), sums: vec!["amount".into()], keeps_erased: false, overflow: Default::default(), on_expire: Default::default(),
            bound: Some(TotalBound::new("amount".into(), 2, Vec::new())),
        },
    });
    let held = |def| View { definitions: [(seats(), Defined::fresh(def))].into(), ..View::default() };
    for (amount, expected) in [(2, vec![]), (3, vec![ceiling.clone()]), (6, vec![ceiling.clone(), receiver.clone()])] {
        let Resolution::Append(batch) = decide(&held(def.clone()), &request(amount)).unwrap() else { panic!("recorded decision") };
        let frame = crate::adapter::SubmitFrame::from_batch(batch);
        let frame = crate::adapter::SubmitFrame::decode(&frame.encode().unwrap()).unwrap();
        let BatchOutcome::Writes { branch, writes, fit_denials, .. } = frame.outcome() else { panic!("applied arm") };
        assert_eq!(fit_denials, &expected);
        assert_eq!(ledger_puts(writes).is_empty(), !expected.is_empty(), "an absent account denies without a row");
        assert_eq!(*branch, if expected.is_empty() { Branch::Primary } else { Branch::Alternative });
    }

    let mut unreadable = held(def);
    let receiver_key = key(5, "amount");
    with_parent(&mut unreadable, &receiver_key, &BoundRow { mode: Mode::Lending, max: 5, free: 2, debt: 0, credits: BTreeMap::new(), blocks: [(0, 3)].into() });
    unreadable.bounds_unread.insert(receiver_key.block_key(0));
    assert_eq!(
        decide(&unreadable, &request(6)).unwrap_err(),
        Refusal::BoundUnread { keys: vec![(bound::bound_blocks_table().table, receiver_key.block_key(0))] }.at(SubmitSite::Primary),
    );
}

#[test]
fn the_same_final_charge_can_follow_a_refused_or_an_admitted_prefix() {
    let empty = view(10, "amount", &[]);
    let edits = |first| vec![put_seat(b"x", first), put_seat(b"x", 4)];
    assert_eq!(denied(decide(&empty, &submit(edits(11)))), capacity(false, &[0], (0, 10)).at(SubmitSite::Primary));
    let (_, blocks) = moved(&writes(&empty, edits(9)));
    assert_eq!(blocks[&0].spent, 4);
}

#[test]
fn moving_then_deleting_a_charge_releases_each_scope_only_once() {
    let empty = view(10, "amount", &[]);
    let edits = vec![
        put_seat(b"x", 8), put_group_seat(b"x", 6, "other"), put_seat(b"y", 10),
        delete_seat(b"x"), put_group_seat(b"z", 10, "other"), put_group_seat(b"x", 1, "other"),
    ];
    let cause = denied(decide(&empty, &submit(edits)));
    let (_, disclosure) = cause.bound_denial().unwrap();
    assert_eq!(disclosure.scope, vec![Value::Utf8("other".into())]);
    assert_eq!(disclosure.contributors.mutations, [1, 4, 5].into());
    assert_eq!(disclosure.first_crossing, Some(BoundCrossing { site: SubmitSite::Primary, mutation_index: 5, headroom: 10 }));
}

#[test]
fn expiry_keeps_the_charge_until_the_sweep_deletes_the_stored_row() {
    let expired = Row { expires: Some(NOW), ..seat(b"x", 10) };
    let mut held = view(10, "amount", std::slice::from_ref(&expired));
    held.definitions.get_mut(&seats()).unwrap().def.expires = true;
    let group = key(10, "amount");
    let mut parent = BoundRow::new(10);
    parent.free = 0;
    parent.blocks.insert(0, 10);
    with_parent(&mut held, &group, &parent);
    with_block(&mut held, &group, 0, &BlockRow { spent: 10, headroom: 0, lease_until: ALIVE, lent_under: 10 });
    let charge = submit(vec![put_seat(b"y", 1)]);
    assert_eq!(denied(decide(&held, &charge)), capacity(true, &[0], (0, 0)).at(SubmitSite::Primary));
    let page = vec![super::ExpiryEntry { table: seats(), key: expired.key(), expires: NOW }];
    let swept = super::swept_writes(&held, page);
    assert_eq!((moved(&swept), deleted(&swept)), ((None, BTreeMap::new()), account(&group)), "the sweep empties the account");
}

#[test]
fn ambiguous_openings_and_out_of_range_predecessors_cannot_be_repaired_by_overwrite() {
    let row = seat(b"x", 1);
    let mut ambiguous = view(10, "amount", &[]);
    ambiguous.rows.insert((seats(), row.key()), vec![row.clone(), row]);
    assert_eq!(decide(&ambiguous, &submit(vec![put_seat(b"x", 2)])).unwrap_err(), Refusal::StoredContradiction { table: seats() });

    let mut corrupt = view(10, "amount", &[]);
    let mut parent = BoundRow::new(10);
    parent.credits = [(0, i64::MIN.unsigned_abs()), (1, 1)].into();
    with_parent(&mut corrupt, &key(10, "amount"), &parent);
    for amount in [0, 1] {
        assert!(matches!(decide(&corrupt, &submit(vec![put_seat(b"y", amount)])), Err(Refusal::EvidenceUnavailable)));
    }
}

#[test]
fn a_zero_member_keeps_its_position_and_only_an_earlier_credit_can_fund_the_debit() {
    let empty = view(5, "amount", &[]);
    let zero = put_seat(b"zero", 0);
    let debit = put_seat(b"charge", 6);
    let credit = put_seat(b"credit", -1);
    let request = submit(vec![zero.clone(), debit.clone(), credit.clone()]);
    let Resolution::Append(batch) = decide(&empty, &request).unwrap() else { panic!("recorded refusal") };
    let bytes = crate::adapter::SubmitFrame::from_batch(batch).encode().unwrap();
    let frame = crate::adapter::SubmitFrame::decode(&bytes).unwrap();
    let cause = capacity(false, &[1], (1, 5)).at(SubmitSite::Primary);
    assert_eq!(frame.outcome(), &BatchOutcome::Refused(cause.clone()));
    assert_eq!(frame.evidence([0; 32]), rtdb_typed::submit::Evidence::Refused(cause));
    let accepted = writes(&empty, vec![zero, credit, debit]);
    assert_eq!(moved(&accepted).1[&0].spent, 5);
}

#[test]
fn the_first_crossing_uses_signed_mutation_prefixes_even_when_a_later_write_overwrites_it() {
    let empty = view(5, "amount", &[]);
    let edits = vec![put_seat(b"z", 4), put_seat(b"y", 1), put_seat(b"z", 5), delete_seat(b"z"), put_seat(b"a", 6)];
    let cause = denied(decide(&empty, &submit(edits)));
    let (_, disclosure) = cause.bound_denial().unwrap();
    assert_eq!(disclosure.first_crossing, Some(BoundCrossing { site: rtdb_typed::submit::SubmitSite::Primary, mutation_index: 2, headroom: 5 }));
    assert_eq!(disclosure.contributors.mutations, [0, 1, 2, 4].into());
}

#[test]
fn the_earliest_crossing_refuses_even_when_the_group_finishes_under_its_limit() {
    let empty = view(5, "amount", &[]);
    let edits = vec![
        put_group_seat(b"first", 6, "z"),
        put_group_seat(b"second", 7, "a"),
        put_group_seat(b"first", 2, "z"),
    ];
    let cause = denied(decide(&empty, &submit(edits)));
    let (_, disclosure) = cause.bound_denial().unwrap();
    assert_eq!(disclosure.scope, vec![Value::Utf8("z".into())]);
    assert_eq!(disclosure.first_crossing, Some(BoundCrossing { site: rtdb_typed::submit::SubmitSite::Primary, mutation_index: 0, headroom: 5 }));
}

#[test]
fn the_first_crossing_can_belong_to_a_group_only_present_inside_the_arm() {
    let empty = view(5, "amount", &[]);
    let debit = put_seat(b"temporary", 6);
    let move_to_another_group = put_group_seat(b"temporary", 0, "other");

    for undo in [delete_seat(b"temporary"), move_to_another_group] {
        let request = submit(vec![debit.clone(), undo]);
        assert_eq!(
            denied(decide(&empty, &request)),
            capacity(false, &[0], (0, 5)).at(SubmitSite::Primary),
        );
    }
}

/// SHARD-v2 R65: a group's crossing counts every block's committed spend, and falls where the signed prefix of the submitted mutations
/// first exceeds the room before the batch.
#[test]
fn the_first_crossing_counts_every_blocks_spend_and_follows_the_submitted_ordinals() {
    let ones: Vec<Mutation> = [b"a", b"b", b"c", b"d", b"e"].iter().map(|id| put_seat(*id, 1)).collect();
    assert_eq!(
        denied(decide(&two_owners(), &submit(ones))),
        capacity(false, &[0, 1, 2, 3, 4], (4, 4)).at(SubmitSite::Primary),
        "4 at home and 2 at shard 7 leave room for 4: the fifth mutation crosses",
    );
    let threes = vec![put_seat(b"a", 3), put_seat(b"b", 3)];
    assert_eq!(
        denied(decide(&two_owners_for("amount"), &submit(threes))),
        capacity(false, &[0, 1], (1, 4)).at(SubmitSite::Primary),
        "the second mutation takes 6 against room for 4",
    );
}

/// `seats` bounded at `max` by a count that keeps erased rows, holding one row that carries `unit/subject` and is charged.
fn kept_count(max: u64) -> View {
    let mut def = bounded(max, "");
    def.indexes[0].kind = IndexKind::Total {
        group_by: Vec::new(), sums: Vec::new(), keeps_erased: true,
        overflow: Default::default(), on_expire: Default::default(), bound: Some(TotalBound::new(String::new(), max, Vec::new())),
    };
    let row = Row { units: [b"unit/subject".to_vec()].into(), ..seat(b"a", 1) };
    let mut view = View { definitions: [(seats(), Defined::fresh(def))].into(), ..View::default() };
    view.rows.insert((seats(), row.key()), vec![row.clone()]);
    view.unit_versions = vec![UnitVersion { table: seats(), ..super::carrying(row.clone(), 50) }];
    let total = TotalBound::new(String::new(), max, Vec::new());
    let group = BoundKey::of(&seats(), "charges", &total, &row).unwrap().begun(0);
    with_parent(&mut view, &group, &BoundRow { free: max - 1, blocks: [(0, 1)].into(), ..BoundRow::new(max) });
    with_block(&mut view, &group, 0, &BlockRow { spent: 1, headroom: 0, lease_until: ALIVE, lent_under: max });
    view
}

fn put_kept(id: &[u8]) -> Mutation {
    let Mutation::Put { table, mut row } = put_seat(id, 1) else { unreachable!("a put") };
    row.bound_debits = BoundDebits::new(vec![charge(Vec::new(), BoundDisposition::Refuse)]).unwrap();
    Mutation::Put { table, row }
}

/// The ledger settles the change the crossing check judged. Comparing only the row before the batch with the row after it lost
/// the erased row a kept count still holds.
#[test]
fn a_put_after_an_erase_at_one_key_is_charged_beside_the_row_the_count_keeps() {
    let erase = super::erase_of(b"unit/subject");
    let (_, blocks) = moved(&writes(&kept_count(5), vec![erase.clone(), put_kept(b"a")]));
    assert_eq!(blocks[&0].spent, 2, "the erased row and the new one");
    assert_eq!(
        moved(&writes(&kept_count(5), vec![erase.clone(), put_kept(b"a"), delete_seat(b"a")])), (None, BTreeMap::new()),
        "the delete refunds the put alone",
    );
    assert!(matches!(
        denied(decide(&kept_count(1), &submit(vec![erase, put_kept(b"a")]))), Refusal::CapacityExceeded(_) | Refusal::At { .. }
    ), "a full bound has no room beside the kept row");
}

/// The rows a resolution reads outside a submit.
struct Stored<'v>(&'v View);

impl rtdb_typed::judge::StoredRows for Stored<'_> {
    fn versions(&self, table: &TableName, key: &[u8]) -> Result<std::borrow::Cow<'_, [Row]>, Refusal> {
        rtdb_typed::submit::Predecessor::versions(self.0, table, key)
    }
    fn time(&self) -> i64 { NOW }
}

/// An erase outside a submit settles as one inside it: a total that keeps erased rows stays charged, and any other is refunded.
#[test]
fn an_erase_no_submit_makes_settles_as_an_erase_by_unit_does() {
    let kept = kept_count(5);
    let row = Row { units: [b"unit/subject".to_vec()].into(), ..seat(b"a", 1) };
    let def = &kept.definitions[&seats()];
    assert_eq!(rtdb_typed::judge::settle_erased(&Stored(&kept), [(def, &row, &BTreeSet::new())]), Ok(Vec::new()));

    let view = two_owners_for("amount");
    let def = &view.definitions[&seats()];
    let ended = [seat(b"x", 3), seat(b"y", 1)];
    let whole = BTreeSet::new();
    let writes = rtdb_typed::judge::settle_erased(&Stored(&view), ended.iter().map(|row| (def, row, &whole))).unwrap();
    assert_eq!(moved(&writes).1[&0].spent, 0, "both rows' amounts leave the 4 spent at home");
}

/// A row whose amount no reader decodes leaves its bound charged, and the row beside it is settled as before. A column that the
/// bound does not need changes nothing.
#[test]
fn an_erased_row_without_its_amount_leaves_the_bound_charged() {
    let view = two_owners_for("amount");
    let def = &view.definitions[&seats()];
    let (x, y) = (seat(b"x", 0), seat(b"y", 1));
    let (lost, whole) = (BTreeSet::from(["amount".to_owned()]), BTreeSet::from(["note".to_owned()]));
    let writes = rtdb_typed::judge::settle_erased(&Stored(&view), [(def, &x, &lost), (def, &y, &whole)]).unwrap();
    assert_eq!(moved(&writes).1[&0].spent, 3, "the 3 of the first row stay charged");
    assert_eq!(rtdb_typed::judge::stays_charged(def, &lost).len(), 1);
    assert!(rtdb_typed::judge::stays_charged(def, &whole).is_empty());
}

/// The erase of a submit goes over a row that does not tell its amount or its group. No amount is guessed: the bound stays
/// charged. A column that the bound does not need is no reason for that.
#[test]
fn an_erase_by_unit_goes_over_a_row_that_does_not_tell_its_amount() {
    let row = Row { units: [b"unit/subject".to_vec()].into(), ..seat(b"x", 3) };
    let spent = |lost: Option<&str>| {
        let mut view = two_owners_for("amount");
        view.rows.insert((seats(), row.key()), vec![row.clone()]);
        view.unit_versions = vec![UnitVersion { table: seats(), ..super::carrying(row.clone(), 50) }];
        if let Some(column) = lost { view.unread_cells.insert((seats(), row.key()), [column.to_owned()].into()); }
        let written = writes(&view, vec![super::erase_of(b"unit/subject")]);
        assert!(written.iter().any(|write| matches!(write, Write::Erase { ends_visible: true, .. })), "the row goes");
        moved(&written).1.get(&0).map(|block| block.spent)
    };
    assert_eq!(spent(None), Some(1));
    assert_eq!(spent(Some("note")), Some(1));
    assert_eq!(spent(Some("amount")), None);
    assert_eq!(spent(Some("label")), None);
    assert_eq!(spent(Some(rtdb_typed::model::WRITTEN_COLUMN)), None, "an earlier table of the name can have charged it");
}

/// `seats` before its bound: the same total without one.
fn unbounded(max: u64, sum: &str) -> TableDef {
    let mut def = bounded(max, sum);
    if let IndexKind::Total { bound, .. } = &mut def.indexes[0].kind { *bound = None; }
    def
}

/// `seats` holding `rows` while a stage seeds its bound at generation 3, which has counted them up to `reached`.
fn seeded(max: u64, rows: &[Row], reached: Option<&[u8]>, whole: bool) -> View {
    let mut held = view(max, "amount", rows);
    held.definitions.insert(seats(), Defined {
        staged: vec![rtdb_typed::model::StagedIndex {
            index: bounded(max, "amount").indexes.remove(0), added_columns: Vec::new(), target_expires: false,
            owner: b"builder".to_vec(), expires_at_micros: 200, seed: Some(3),
        }],
        ..Defined::fresh(unbounded(max, "amount"))
    });
    let seed = seed_at(reached, whole);
    held.rows.insert((bound::bound_seeds_table().table, seed.key()), vec![seed.row().unwrap().into_row()]);
    held
}

fn seed_at(reached: Option<&[u8]>, whole: bool) -> bound::SeedRow {
    bound::SeedRow { table: seats(), index: "charges".into(), generation: 3, reached: reached.map(|id| seat(id, 0).key()), whole }
}

fn seeds(writes: &[Write]) -> Vec<bound::SeedRow> {
    writes.iter().filter_map(|write| match write {
        Write::Put { table, row } if *table == bound::bound_seeds_table().table => bound::SeedRow::read(row),
        _ => None,
    }).collect()
}

fn seed_page(basis: u64, after: Option<&[u8]>, through: Option<&[u8]>, ids: &[&[u8]]) -> Submit {
    let at = |id: &[u8]| seat(id, 0).key();
    Submit::seed_bound(super::DATABASE_ID.bytes(), super::page_key(), rtdb_typed::submit::BoundSeedPage {
        table: seats(), index: "charges".into(), generation: 3, basis, after: after.map(at), through: through.map(at),
        keys: ids.iter().map(|id| at(id)).collect(),
    })
}

fn seeding(view: &View, page: &Submit) -> Result<Resolution, Refusal> {
    super::decide_with_principal(view, rtdb_typed::submit::SWEEP_PRINCIPAL, page)
}

#[test]
fn a_stage_begins_a_bound_on_a_table_with_rows_and_counts_none_of_them() {
    let mut held = view(5, "amount", &[seat(b"x", 9)]);
    held.definitions.insert(seats(), Defined::fresh(unbounded(5, "amount")));
    let lease = |owner: &[u8]| rtdb_index::lifecycle::StageLease { owner: owner.to_vec(), expires_at_micros: 300 };
    let staged = writes(&held, vec![Mutation::PrepareIndex { def: bounded(5, "amount"), lease: lease(b"builder") }, put_group_seat(b"y", 9, "l")]);
    assert_eq!(seeds(&staged), [bound::SeedRow { generation: 6, ..seed_at(None, false) }]);
    assert_eq!(moved(&staged), (None, BTreeMap::new()), "the batch's own row waits for the walk too");

    let renewed = writes(&seeded(5, &[], Some(b"b"), false), vec![Mutation::PrepareIndex { def: bounded(8, "amount"), lease: lease(b"builder") }]);
    assert!(seeds(&renewed).is_empty() && ended(&renewed).is_empty());
    assert!(renewed.iter().any(|write| matches!(write, Write::Define { lineage: rtdb_typed::submit::Lineage::Evolves { staged, .. }, .. }
        if staged[0].seed == Some(3))), "a renewal keeps what is counted");
}

#[test]
fn a_seeding_page_counts_its_rows_once_and_only_at_the_decision_it_was_read_at() {
    let rows = [seat(b"a", 2), seat(b"b", 1), seat(b"c", 4)];
    let held = seeded(10, &rows, None, false);
    let BatchOutcome::Writes { writes, .. } = outcome_at(seeding(&held, &seed_page(5, None, Some(b"b"), &[b"a", b"b"]))) else { panic!("a page") };
    assert_eq!(seeds(&writes), [seed_at(Some(b"b"), false)]);
    assert_eq!(moved(&writes).1[&0].spent, 3);
    let ledger = key(10, "amount").bound.begun(3);
    assert!(ledger_puts(&writes).contains_key(&(bound::bounds_table().table, ledger.parent_key())), "the seed names the generation");

    let last = seeded(10, &rows, Some(b"b"), false);
    let BatchOutcome::Writes { writes, .. } = outcome_at(seeding(&last, &seed_page(5, Some(b"b"), None, &[b"c"]))) else { panic!("the last page") };
    assert_eq!((seeds(&writes), moved(&writes).1[&0].spent), (vec![seed_at(Some(b"b"), true)], 4));

    for (view, page) in [
        (&held, seed_page(4, None, None, &[b"a", b"b", b"c"])),
        (&last, seed_page(5, None, Some(b"b"), &[b"a", b"b"])),
        (&seeded(10, &rows, None, true), seed_page(5, None, None, &[b"a", b"b", b"c"])),
    ] {
        assert!(matches!(seeding(view, &page), Ok(Resolution::Validated { .. })), "a page that no longer applies writes nothing");
    }
    let page = seed_page(5, None, None, &[b"a", b"b", b"c"]);
    assert!(matches!(decide(&held, &page), Err(Refusal::InvalidMutation { mutation: 0 })), "only the writer seeds");
    let unordered = seed_page(5, None, None, &[b"b", b"a"]);
    assert!(matches!(seeding(&held, &unordered), Err(Refusal::InvalidMutation { mutation: 0 })));
}

#[test]
fn a_write_moves_a_seeding_ledger_only_for_a_counted_row_and_is_never_refused() {
    let mut counted = seeded(5, &[seat(b"a", 2), seat(b"b", 1), seat(b"c", 4)], Some(b"b"), false);
    let ledger = key(5, "amount").bound.begun(3);
    with_parent(&mut counted, &ledger, &BoundRow { free: 2, blocks: [(0, 3)].into(), ..BoundRow::new(5) });
    with_block(&mut counted, &ledger, 0, &BlockRow { spent: 3, headroom: 0, lease_until: ALIVE, lent_under: 5 });
    assert_eq!(moved(&writes(&counted, vec![put_seat(b"a", 9)])).1[&0].spent, 10, "past the maximum, which nothing enforces yet");
    assert_eq!(moved(&writes(&counted, vec![delete_seat(b"b")])).1[&0].spent, 2);
    assert_eq!(moved(&writes(&counted, vec![put_seat(b"aa", 1)])).1[&0].spent, 4, "a new row below the seed is counted at its own commit");
    assert_eq!(moved(&writes(&counted, vec![put_seat(b"c", 9), put_seat(b"d", 9)])), (None, BTreeMap::new()), "the walk has yet to reach these");
}

/// A bound enforced before every row is counted would be judged from too small a quantity.
#[test]
fn a_definition_begins_a_bound_on_existing_rows_only_once_they_are_all_counted() {
    let rows = [seat(b"a", 5)];
    let define = || Mutation::Define(bounded(5, "amount"));
    for view in [
        seeded(5, &rows, Some(b"a"), false),
        View { definitions: [(seats(), Defined::fresh(unbounded(5, "amount")))].into(), ..view(5, "amount", &rows) },
    ] {
        let refusal = decide(&view, &submit(vec![define()])).unwrap_err();
        assert!(matches!(refusal.site_and_cause().1, Refusal::IndexBuilding { mutation: 0, .. }));
    }
    let mut whole = seeded(5, &rows, Some(b"a"), true);
    let ledger = key(5, "amount").bound.begun(3);
    with_parent(&mut whole, &ledger, &BoundRow { free: 0, blocks: [(0, 5)].into(), ..BoundRow::new(5) });
    with_block(&mut whole, &ledger, 0, &BlockRow { spent: 5, headroom: 0, lease_until: ALIVE, lent_under: 5 });
    let activated = writes(&whole, vec![define()]);
    assert!(ended(&activated).is_empty() && activated.iter().any(|write| matches!(write,
        Write::Define { lineage: rtdb_typed::submit::Lineage::Evolves { staged, bounds, .. }, .. }
            if staged.is_empty() && *bounds == std::collections::BTreeMap::from([("charges".to_owned(), 3)]))), "the declared bound keeps the seeded generation");
    let refusal = denied(decide(&whole, &submit(vec![define(), put_seat(b"b", 1)])));
    assert!(matches!(refusal.site_and_cause().1, Refusal::CapacityExceeded(_)), "the define's own batch is held to what was counted");
}

#[test]
fn a_seed_that_is_not_declared_ends_its_generation() {
    let held = seeded(5, &[seat(b"a", 5)], Some(b"a"), true);
    let end = vec![bound::end_row(&seats(), "charges", 3).unwrap().into_row()];
    let withdraw = Mutation::PrepareIndex {
        def: unbounded(5, "amount"), lease: rtdb_index::lifecycle::StageLease { owner: b"builder".to_vec(), expires_at_micros: 300 },
    };
    for ops in [vec![withdraw], vec![drop_seats()], vec![Mutation::Define(unbounded(5, "amount"))]] {
        assert_eq!(ended(&writes(&held, ops)), end);
    }
}

/// A bound begun over rows its ledger never counted would be enforced from an empty ledger.
#[test]
fn a_definition_cannot_begin_a_bound_on_a_table_that_exists_without_a_stage() {
    let mut view = view(5, "amount", &[seat(b"x", 9)]);
    view.definitions.insert(seats(), Defined::fresh(TableDef { indexes: Vec::new(), ..bounded(5, "amount") }));
    let refusal = decide(&view, &submit(vec![Mutation::Define(bounded(5, "amount"))])).unwrap_err();
    assert!(matches!(refusal.site_and_cause().1, Refusal::IndexBuilding { mutation: 0, .. }));
    let BatchOutcome::Writes { writes, .. } = outcome(&view, &submit(vec![drop_seats(), Mutation::Define(bounded(5, "amount")), put_seat(b"y", 1)]))
        else { panic!("a table defined anew holds no row") };
    assert_eq!(moved(&writes).1[&0].spent, 1);
}

/// The bound rows a batch's writes delete, by table and storage key.
fn deleted(writes: &[Write]) -> BTreeSet<(TableName, Vec<u8>)> {
    writes.iter().filter_map(|write| match write {
        Write::Delete { table, key, .. } if bound::is_bound_table(table) => Some((table.clone(), key.clone())),
        _ => None,
    }).collect()
}

/// The rows of an account with a block at home.
fn account(key: &LedgerKey) -> BTreeSet<(TableName, Vec<u8>)> {
    [(bound::bounds_table().table, key.parent_key()), (bound::bound_blocks_table().table, key.block_key(0))].into()
}

/// The bound generations a batch's writes end.
fn ended(writes: &[Write]) -> Vec<Row> {
    writes.iter().filter_map(|write| match write {
        Write::Put { table, row } if *table == bound::bound_ends_table().table => Some(row.clone()),
        _ => None,
    }).collect()
}

/// The end of the bound the views open with.
fn opening_end() -> Vec<Row> { vec![bound::end_row(&seats(), "charges", 0).unwrap().into_row()] }

fn drop_seats() -> Mutation { Mutation::DropTable { table: seats(), permit: [4; 32] } }

/// Every row of a bounded table's ledger that `writes` puts.
fn ledger_puts(writes: &[Write]) -> BTreeMap<(TableName, Vec<u8>), Row> {
    writes.iter().filter_map(|write| match write {
        Write::Put { table, row } if bound::is_bound_table(table) => Some(((table.clone(), row.key()), row.clone())),
        _ => None,
    }).collect()
}

#[test]
fn a_definition_that_ends_a_bound_records_its_generation_and_deletes_no_ledger_row() {
    let dropped = writes(&two_owners(), vec![drop_seats()]);
    assert!(dropped.contains(&Write::Drop(seats())));
    let lifted = TableDef { indexes: Vec::new(), ..bounded(10, "") };
    let mut unbounded = bounded(10, "");
    if let IndexKind::Total { bound, .. } = &mut unbounded.indexes[0].kind {
        *bound = None;
    }
    let redefined = [lifted, unbounded].map(|def| writes(&two_owners(), vec![Mutation::Define(def)]));
    for writes in std::iter::once(&dropped).chain(&redefined) {
        assert_eq!((ended(writes), deleted(writes)), (opening_end(), BTreeSet::new()));
        assert_eq!(ledger_puts(writes).len(), 1, "the commit's cost does not grow with the groups");
    }
    let lowered = writes(&two_owners(), vec![Mutation::Define(bounded(4, ""))]);
    assert!(ledger_puts(&lowered).is_empty() && deleted(&lowered).is_empty(),
        "a moved maximum binds at the bound's next movement: no row is rewritten");
    assert!(lowered.iter().any(|write| matches!(write, Write::Define { lineage: rtdb_typed::submit::Lineage::Evolves { bounds, .. }, .. }
        if *bounds == BTreeMap::from([("charges".to_owned(), 0)]))), "the bound keeps its generation");
}

#[test]
fn a_bound_declared_again_reads_nothing_an_earlier_declaration_left() {
    let same = writes(&two_owners(), vec![drop_seats(), Mutation::Define(bounded(10, "")), put_seat(b"c", 1)]);
    assert_eq!((ended(&same), deleted(&same)), (opening_end(), BTreeSet::new()));
    let (parent, blocks) = moved(&same);
    let parent = parent.expect("the first spend of the new generation borrows");
    assert_eq!((parent.free, parent.owners().collect::<Vec<_>>()), (5, vec![0]), "shard 7's block of the dropped table is not inherited");
    assert_eq!(blocks[&0], BlockRow { spent: 1, headroom: 4, lease_until: ALIVE, lent_under: 10 }, "home's old spent of 4 is not inherited");
    let begun = key(10, "").bound.begun(6);
    assert!(ledger_puts(&same).contains_key(&(bound::bounds_table().table, begun.parent_key())), "the batch's own position names the generation");
    // In a later batch, over the rows the first bound left behind.
    let mut later = two_owners();
    later.rows.retain(|(table, _), _| *table != seats());
    later.definitions.insert(seats(), Defined::fresh_at(bounded(10, ""), 4));
    let (parent, blocks) = moved(&writes(&later, vec![put_seat(b"c", 1)]));
    assert_eq!((parent.map(|parent| parent.free), blocks[&0].spent), (Some(5), 1));
}

#[test]
fn a_reclamation_deletes_only_stored_rows_of_an_ended_generation_and_only_for_the_writer() {
    use rtdb_typed::submit::LedgerRow;

    let mut held = two_owners();
    let current = key(10, "").bound.begun(9);
    with_parent(&mut held, &current, &BoundRow::new(10));
    let nominated = |table: TableName, key: Vec<u8>| LedgerRow { table, key };
    let end = opening_end().remove(0);
    let page = vec![
        nominated(bound::bounds_table().table, key(10, "").parent_key()),
        nominated(bound::bound_blocks_table().table, key(10, "").block_key(0)),
        nominated(bound::bound_blocks_table().table, key(10, "").block_key(3)),
        nominated(bound::bounds_table().table, current.parent_key()),
        nominated(bound::bound_ends_table().table, end.key()),
    ];
    let submit = Submit::reclaim_bounds(super::DATABASE_ID.bytes(), super::page_key(), page);
    let decided = |view: &View| super::decide_with_principal(view, rtdb_typed::submit::SWEEP_PRINCIPAL, &submit);
    assert!(matches!(decided(&held), Ok(Resolution::Validated { .. })), "no generation has ended");
    held.rows.insert((bound::bound_ends_table().table, end.key()), vec![end.clone()]);
    let BatchOutcome::Writes { writes, .. } = outcome_at(decided(&held)) else { panic!("a reclaimed page") };
    assert_eq!(deleted(&writes), BTreeSet::from([
        (bound::bounds_table().table, key(10, "").parent_key()), (bound::bound_blocks_table().table, key(10, "").block_key(0)),
        (bound::bound_ends_table().table, end.key()),
    ]), "an absent row and a live generation's stay as they are");
    assert!(writes.iter().all(|write| matches!(write, Write::Delete { valid: DeleteValidTime::All, .. })));
    assert!(matches!(decide(&held, &submit), Err(Refusal::InvalidMutation { mutation: 0 })), "only the writer reclaims");
    let foreign = Submit::reclaim_bounds(super::DATABASE_ID.bytes(), super::page_key(), vec![nominated(seats(), seat(b"a", 1).key())]);
    assert!(matches!(super::decide_with_principal(&held, rtdb_typed::submit::SWEEP_PRINCIPAL, &foreign), Err(Refusal::InvalidMutation { mutation: 0 })));
}

#[test]
fn every_ledger_row_names_the_end_of_its_generation_and_lies_in_its_range() {
    let group = key(10, "");
    let end = opening_end().remove(0).key();
    let generation = bound::ended_generation(&end).unwrap();
    for (table, key, place) in [
        (bound::bounds_table(), group.parent_key(), bound::BOUND_PLACE.to_vec()),
        (bound::bound_blocks_table(), group.block_key(0), 0u64.to_be_bytes().to_vec()),
        (bound::bound_times_table(), group.time_key(Place::ROOT), bound::BOUND_PLACE.to_vec()),
        (bound::bound_seeds_table(), bound::seed_key(&seats(), "charges", 0), bound::BOUND_PLACE.to_vec()),
    ] {
        assert_eq!(bound::end_key(&table.table, &key).as_ref(), Some(&end));
        let (lo, hi) = bound::generation_range(&place, &generation);
        assert!(lo <= key && key < hi);
        assert_eq!(bound::end_key(&table.table, &key[..key.len() - 1]), None);
    }
    assert_eq!(bound::end_key(&bound::bound_ends_table().table, &end), Some(end.clone()));
    assert_eq!(bound::end_key(&seats(), &group.parent_key()), None);
}

/// A minute that ended must leave no rows behind, and a scope that goes to zero and back must not write its parent each time.
#[test]
fn an_account_that_holds_nothing_is_deleted_once_no_lease_counts_on_it() {
    let group = key(10, "amount");
    let held = |spent, headroom, lease_until| {
        let row = Row { units: [b"unit/subject".to_vec()].into(), ..seat(b"a", 4) };
        let mut held = view(10, "amount", std::slice::from_ref(&row));
        held.unit_versions = vec![UnitVersion { table: seats(), ..super::carrying(row, 50) }];
        let granted = spent + headroom;
        with_parent(&mut held, &group, &BoundRow { free: 10 - granted, blocks: [(0, granted)].into(), ..BoundRow::new(10) });
        with_block(&mut held, &group, 0, &BlockRow { spent, headroom, lease_until, lent_under: 10 });
        held
    };
    let within = writes(&held(4, 3, ALIVE), vec![delete_seat(b"a")]);
    assert!(deleted(&within).is_empty(), "a live lease keeps the account");
    assert_eq!((moved(&within).0, moved(&within).1[&0].headroom), (None, 7), "and the refund moves the block alone");
    let erase = super::erase_of(b"unit/subject");
    for (view, op) in [(held(4, 3, NOW), delete_seat(b"a")), (held(4, 3, ALIVE), erase)] {
        let writes = writes(&view, vec![op]);
        assert_eq!((moved(&writes), deleted(&writes)), ((None, BTreeMap::new()), account(&group)));
        assert!(writes.iter().all(|write| !matches!(write, Write::Delete { table, valid, .. }
            if bound::is_bound_table(table) && *valid != DeleteValidTime::All)));
    }
    assert!(deleted(&writes(&held(5, 2, NOW), vec![delete_seat(b"a")])).is_empty(), "one unit is still spent");
}

/// The next use of a deleted account finds what the kept one would have given it, under the maximum that holds then.
#[test]
fn a_deleted_account_answers_the_next_charge_as_the_kept_one() {
    for max in [0, 4, 10, 25] {
        let kept = |mode| {
            let mut kept = view(max, "amount", &[]);
            with_parent(&mut kept, &key(max, "amount"), &BoundRow { mode, ..BoundRow::new(10) });
            kept
        };
        for amount in [-2, 0, 1, 5, 11, 26] {
            let request = submit(vec![put_seat(b"next", amount)]);
            let absent = decide(&view(max, "amount", &[]), &request).unwrap();
            for mode in [Mode::Lending, Mode::Exact] {
                let kept = decide(&kept(mode), &request).unwrap();
                let (Resolution::Append(absent), Resolution::Append(kept)) = (absent.clone(), kept) else { panic!("appended decisions") };
                match (absent.into_outcome(), kept.into_outcome()) {
                    (BatchOutcome::Refused(absent), BatchOutcome::Refused(kept)) => assert_eq!(absent, kept, "{amount} of {max}"),
                    (BatchOutcome::Writes { .. }, BatchOutcome::Writes { .. }) => {}
                    _ => panic!("{amount} of {max} is judged differently"),
                }
            }
        }
    }
}

#[test]
fn a_refusal_of_an_absent_account_writes_no_ledger_row() {
    let Resolution::Append(batch) = decide(&view(2, "amount", &[]), &submit(vec![put_seat(b"a", 3)])).unwrap() else { panic!("a recorded refusal") };
    assert!(matches!(batch.outcome(), BatchOutcome::Refused(_)));
    assert!(batch.reclaimed_bounds().is_empty());
}

#[test]
fn a_reclaim_that_empties_a_block_deletes_it_and_its_parent_no_longer_lists_it() {
    let mut view = view(10, "", &[]);
    with_parent(&mut view, &key(10, ""), &BoundRow { mode: Mode::Lending, max: 10, free: 0, debt: 0, credits: BTreeMap::new(), blocks: [(0, 4), (7, 6)].into() });
    with_block(&mut view, &key(10, ""), 0, &BlockRow { spent: 4, headroom: 0, lease_until: ALIVE, lent_under: 10 });
    with_block(&mut view, &key(10, ""), 7, &BlockRow { spent: 0, headroom: 6, lease_until: ALIVE, lent_under: 10 });
    let writes = writes(&view, vec![put_seat(b"c", 1)]);
    assert_eq!(deleted(&writes), BTreeSet::from([(bound::bound_blocks_table().table, key(10, "").block_key(7))]));
    let (parent, _) = moved(&writes);
    assert_eq!(parent.expect("the reclaim writes the parent").owners().collect::<Vec<_>>(), vec![0], "a parent lists every block there is");
}

#[test]
fn negative_stock_survives_frame_replay_and_only_funds_its_own_group() {
    let empty = view(0, "amount", &[]);
    let request = submit(vec![put_seat(b"credit", -3)]);
    let Resolution::Append(batch) = decide(&empty, &request).unwrap() else { panic!("ordered credit") };
    let bytes = crate::adapter::SubmitFrame::from_batch(batch).encode().unwrap();
    let frame = crate::adapter::SubmitFrame::decode(&bytes).unwrap();
    let BatchOutcome::Writes { writes: recorded, .. } = frame.outcome() else { panic!("credit rows") };
    let mut next = view(0, "amount", &[]);
    for write in recorded {
        if let Write::Put { table, row } = write {
            next.rows.insert((table.clone(), row.key()), vec![row.clone()]);
        }
    }
    let (parent, blocks) = moved(recorded);
    assert_eq!(parent.unwrap().exposure(0), Some(-3));
    assert!(blocks.is_empty());
    let other = submit(vec![put_group_seat(b"other", 1, "other")]);
    let refusal = denied(decide(&next, &other));
    assert_eq!(refusal.bound_denial().unwrap().1.scope, vec![Value::Utf8("other".into())]);
    let group = BTreeSet::from([(bound::bounds_table().table, key(0, "amount").parent_key())]);
    let settled = writes(&next, vec![put_seat(b"debit", 3)]);
    assert_eq!((moved(&settled), deleted(&settled)), ((None, BTreeMap::new()), group.clone()), "the debit takes the whole credit");
    let replaced = submit(vec![put_seat(b"credit", 1)]);
    assert_eq!(denied(decide(&next, &replaced)), capacity(false, &[0], (0, 3)).at(SubmitSite::Primary));
    let no_debt = DecisionVisibility::unrestricted().with_bound_authority(rtdb_value::labels::BoundAuthority::None);
    assert!(matches!(judge_as(&next, &no_debt, vec![delete_seat(b"credit")]), Err(Refusal::Unauthorized)));
    let withdrawn = writes(&next, vec![delete_seat(b"credit")]);
    assert_eq!((moved(&withdrawn), deleted(&withdrawn)), ((None, BTreeMap::new()), group));
}

#[test]
fn wrong_group_duplicate_opening_and_duplicate_debit_cannot_authorize_spending() {
    let debit = refusing_charge("l");
    assert!(BoundDebits::new(vec![debit.clone(), debit]).is_none());
    let mut held = two_owners();
    let storage = (bound::bound_blocks_table().table, key(10, "").block_key(0));
    let original = held.rows[&storage][0].clone();
    let request = submit(vec![put_seat(b"c", 1)]);
    let mut wrong = original.clone();
    wrong.columns.insert("bound".into(), Value::Id(vec![0; 32]));
    for rows in [vec![], vec![wrong], vec![original.clone(), original]] {
        held.rows.insert(storage.clone(), rows);
        assert_eq!(decide(&held, &request).unwrap_err(), Refusal::StoredContradiction { table: bound::bound_blocks_table().table });
    }
}

#[test]
fn a_ledger_that_contradicts_itself_refuses_its_own_scope_alone() {
    let (parents, blocks) = (bound::bounds_table().table, bound::bound_blocks_table().table);
    let group = key(10, "amount");
    let held = |parent: &BoundRow, block: &BlockRow| {
        let mut view = view(10, "amount", &[]);
        with_parent(&mut view, &group, parent);
        with_block(&mut view, &group, 0, block);
        view
    };
    let (mut parent, block) = (BoundRow::new(10), BlockRow { spent: 4, headroom: 0, lease_until: ALIVE, lent_under: 10 });
    parent.free = 6;
    parent.blocks.insert(0, 4);
    let storage = (parents.clone(), group.parent_key());
    let [sound, mut twice, mut torn] = [(); 3].map(|()| held(&parent, &block));
    let row = sound.rows[&storage][0].clone();
    twice.rows.insert(storage.clone(), vec![row.clone(), row]);
    torn.rows.get_mut(&storage).unwrap()[0].columns.insert("blocks".into(), Value::Binary(vec![u8::MAX]));
    let unconserved = held(&BoundRow { free: 5, ..parent.clone() }, &block);
    let another_grant = held(&parent, &BlockRow { spent: 3, ..block });
    let charge = |label| submit(vec![put_group_seat(b"y", 1, label)]);
    assert!(matches!(decide(&sound, &charge("l")), Ok(Resolution::Append(_))));
    for (view, table) in [(twice, &parents), (torn, &parents), (unconserved, &parents), (another_grant, &blocks)] {
        assert_eq!(decide(&view, &charge("l")).unwrap_err(), Refusal::StoredContradiction { table: table.clone() });
        assert!(matches!(decide(&view, &charge("other")), Ok(Resolution::Append(_))));
    }
}

#[test]
fn ledger_cells_never_saturate_and_signed_minimum_can_be_reversed() {
    let group = key(0, "amount");
    assert!(bound::parent_row(&group, &BoundRow::new(u64::MAX)).is_none());
    assert!(bound::block_row(&group, 0, &BlockRow { spent: u64::MAX, ..BlockRow::default() }).is_none());
    let (parent, _) = moved(&writes(&view(0, "amount", &[]), vec![put_seat(b"min", i64::MIN)]));
    let parent = parent.unwrap();
    assert_eq!(parent.exposure(0), Some(i128::from(i64::MIN)));
    let mut held = view(0, "amount", &[seat(b"min", i64::MIN)]);
    with_parent(&mut held, &group, &parent);
    let cleared = writes(&held, vec![delete_seat(b"min")]);
    assert_eq!(moved(&cleared), (None, BTreeMap::new()));
    assert!(deleted(&cleared).contains(&(bound::bounds_table().table, group.parent_key())), "the account holds nothing");
}

/// `seats` with valid time and the sum of `amount` bounded at `max`, holding nothing.
fn period(max: u64) -> View {
    let mut view = view(max, "amount", &[]);
    view.definitions.get_mut(&seats()).unwrap().def.valid_mode = true.into();
    view
}

fn over(id: &[u8], amount: i64, from: Option<i64>, to: Option<i64>, disposition: BoundDisposition) -> Mutation {
    let Mutation::Put { table, mut row } = put_seat(id, amount) else { unreachable!("a put") };
    row.bound_debits = BoundDebits::new(vec![charge(vec![Value::Utf8("l".to_owned())], disposition)]).unwrap();
    (row.valid_from, row.valid_to) = (from.map(Instant::At), to.map(Instant::At));
    Mutation::Put { table, row }
}

fn during(id: &[u8], amount: i64, from: i64, to: i64) -> Mutation { over(id, amount, Some(from), Some(to), BoundDisposition::Refuse) }

fn retract(id: &[u8], from: i64, to: i64) -> Mutation {
    Mutation::Retract {
        table: seats(), place: b"home".to_vec(), id: id.to_vec(), from: Some(Instant::At(from)), to: Some(Instant::At(to)),
        units: Default::default(),
    }
}

/// The quantity of the stored rows at `at`.
fn stored_at(view: &View, at: i64) -> i128 {
    view.rows.iter().filter(|((table, _), _)| *table == seats()).flat_map(|(_, rows)| rows).filter(|row| row.valid.contains(at))
        .map(|row| match row.columns["amount"] { Value::Int64(amount) => i128::from(amount), _ => 0 }).sum()
}

/// The timeline of the bound a view opens with, while it is one leaf: the quantity from each instant where it changes.
fn timeline(view: &View) -> Vec<(i64, i128)> {
    let key = key(0, "amount");
    let Some(rows) = view.rows.get(&(bound::bound_times_table().table, key.time_key(Place::ROOT))) else { return Vec::new() };
    let Some(Node::Leaf(points)) = bound::read_time(&key, Place::ROOT, &rows[0]) else { panic!("one leaf") };
    points.iter().scan(0, |level, point| { *level += point.change; Some((point.at.micros(), *level)) }).collect()
}

/// `view` after `writes`. The timeline must then stand exactly where the stored rows do.
fn after(mut view: View, writes: &[Write]) -> View {
    let replace = |view: &mut View, table: &TableName, key: &[u8], valid: ValidTime, put: Option<&Row>| {
        let slot = view.rows.entry((table.clone(), key.to_vec())).or_default();
        let mut rows: Vec<Row> = slot.iter().flat_map(|row| match row.valid.overwrite_edges(valid) {
            None => vec![row.clone()],
            Some(edges) => edges.into_iter().flatten().map(|valid| Row { valid, ..row.clone() }).collect(),
        }).collect();
        rows.extend(put.cloned());
        *slot = rows;
    };
    for write in writes {
        match write {
            Write::Put { table, row } => {
                let valid = if bound::is_bound_table(table) { ValidTime::ALWAYS } else { row.valid };
                replace(&mut view, table, &row.key(), valid, Some(row));
            }
            Write::Delete { table, key, .. } if bound::is_bound_table(table) => { view.rows.remove(&(table.clone(), key.clone())); }
            Write::Delete { table, key, valid, .. } => replace(&mut view, table, key, valid.at(NOW), None),
            Write::Erase { table, key, units, .. } => {
                if let Some(rows) = view.rows.get_mut(&(table.clone(), key.clone())) { rows.retain(|row| row.units.is_disjoint(units)); }
            }
            _ => {}
        }
    }
    view.rows.retain(|_, rows| !rows.is_empty());
    let levels = timeline(&view);
    let level = |at: i64| levels.iter().rev().find(|(from, _)| *from <= at).map_or(0, |(_, level)| *level);
    let ends = view.rows.iter().filter(|((table, _), _)| *table == seats()).flat_map(|(_, rows)| rows)
        .flat_map(|row| [Some(row.valid.from), row.valid.to]).flatten().chain(levels.iter().map(|(at, _)| *at));
    for at in ends.flat_map(|at| [at.saturating_sub(1), at, at.saturating_add(1)]).filter(|at| *at < i64::MAX) {
        assert_eq!(level(at), stored_at(&view, at), "at {at}");
    }
    view
}

fn committed_over(view: View, ops: Vec<Mutation>) -> View {
    let writes = writes(&view, ops);
    after(view, &writes)
}

fn crossing(view: &View, ops: Vec<Mutation>) -> (bool, BoundCrossing) {
    let refusal = denied(decide(view, &submit(ops)));
    let disclosure = refusal.bound_denial().expect("a capacity refusal").1;
    assert!(disclosure.exact_bound);
    (disclosure.full, disclosure.first_crossing.unwrap())
}

fn at_primary(mutation_index: u32, headroom: u64) -> BoundCrossing { BoundCrossing { site: SubmitSite::Primary, mutation_index, headroom } }

/// Rows dated after the commit were charged nothing when they were judged at the commit's instant alone.
#[test]
fn rows_dated_in_the_future_or_the_past_are_bounded_at_the_instants_they_hold() {
    for (from, to) in [(NOW + 100, NOW + 200), (NOW - 100, NOW - 50)] {
        let held = committed_over(period(10), vec![during(b"a", 6, from, to)]);
        assert_eq!(timeline(&held), [(from, 6), (to, 0)]);
        assert_eq!(crossing(&held, vec![during(b"b", 5, from + 10, to + 10)]), (false, at_primary(0, 4)));
        let held = committed_over(held, vec![during(b"b", 5, to, to + 10)]);
        assert_eq!(timeline(&held), [(from, 6), (to, 5), (to + 10, 0)], "an interval holds no quantity at its own end");
    }
}

/// A row whose validity had passed used to be refunded by nothing, so the bound stayed full.
#[test]
fn a_row_whose_validity_has_passed_leaves_room_now() {
    let held = committed_over(period(10), vec![during(b"a", 10, NOW - 100, NOW)]);
    let held = committed_over(held, vec![during(b"b", 10, NOW, NOW + 50)]);
    assert_eq!(timeline(&held), [(NOW - 100, 10), (NOW + 50, 0)], "a change of zero is no change point");
}

#[test]
fn overwriting_part_of_a_slice_nets_the_slice_its_remainders_and_the_new_row() {
    let held = committed_over(period(10), vec![during(b"a", 10, 200, 300)]);
    let split = writes(&held, vec![during(b"a", 10, 230, 260)]);
    assert!(ledger_puts(&split).is_empty() && deleted(&split).is_empty(), "a split of equal quantity moves no ledger row");
    let held = after(held, &split);
    assert_eq!(held.rows[&(seats(), seat(b"a", 0).key())].len(), 3);
    let held = committed_over(held, vec![during(b"a", 4, 240, 250)]);
    assert_eq!(timeline(&held), [(200, 10), (240, 4), (250, 10), (300, 0)]);
    assert_eq!(crossing(&held, vec![during(b"b", 7, 240, 250)]), (false, at_primary(0, 6)));
    assert_eq!(crossing(&held, vec![during(b"b", 6, 240, 251)]), (true, at_primary(0, 0)), "the last instant is full");
    let held = committed_over(held, vec![during(b"b", 6, 240, 250), retract(b"a", 200, 220)]);
    assert_eq!(timeline(&held), [(220, 10), (300, 0)]);
    // Three slices of one row replaced by one, moving nothing where the quantity is the same.
    let held = committed_over(held, vec![during(b"a", 10, 220, 240)]);
    assert_eq!(timeline(&held), [(220, 10), (300, 0)]);
}

#[test]
fn a_write_that_raises_no_instant_above_the_maximum_is_never_refused() {
    let held = committed_over(period(10), vec![
        over(b"a", 9, Some(200), Some(300), BoundDisposition::Refuse), over(b"b", 6, Some(200), Some(300), BoundDisposition::OweDebt),
    ]);
    assert_eq!(timeline(&held), [(200, 15), (300, 0)], "an owed debit commits what it charges");
    for replaced in [during(b"a", 9, 220, 240), during(b"a", 8, 200, 300), retract(b"a", 250, 260), during(b"c", 10, 300, 400)] {
        committed_over(View { rows: held.rows.clone(), definitions: held.definitions.clone(), ..View::default() }, vec![replaced]);
    }
    assert_eq!(crossing(&held, vec![during(b"c", 1, 299, 400)]), (true, at_primary(0, 0)));
    let mut lowered = held;
    lowered.definitions.insert(seats(), Defined::fresh(TableDef { valid_mode: true.into(), ..bounded(3, "amount") }));
    let lowered = committed_over(lowered, vec![during(b"a", 7, 200, 300)]);
    assert_eq!(crossing(&lowered, vec![during(b"a", 8, 210, 220)]), (true, at_primary(0, 0)), "a lowered maximum refuses only increases");
}

#[test]
fn each_mutation_is_judged_on_what_the_earlier_ones_left_and_settlement_writes_their_net() {
    let held = committed_over(period(10), vec![during(b"a", 10, 200, 300)]);
    let moved = vec![retract(b"a", 250, 300), during(b"b", 10, 250, 300)];
    assert_eq!(timeline(&committed_over(View { rows: held.rows.clone(), definitions: held.definitions.clone(), ..View::default() }, moved.clone())),
        [(200, 10), (300, 0)]);
    let reversed: Vec<_> = moved.into_iter().rev().collect();
    assert_eq!(crossing(&held, reversed), (true, at_primary(0, 0)), "a later retraction frees nothing for an earlier put");
}

#[test]
fn a_period_row_without_ends_starts_at_the_commit_and_never_stops() {
    let open = |from, to| over(b"a", 6, from, to, BoundDisposition::Refuse);
    let held = committed_over(period(10), vec![open(None, None)]);
    assert_eq!(timeline(&held), [(NOW, 6)]);
    let far = i64::MAX - 1;
    assert_eq!(crossing(&held, vec![during(b"b", 5, far, i64::MAX)]), (false, at_primary(0, 4)), "it holds at the last instant");
    let held = committed_over(period(10), vec![open(Some(i64::MIN), Some(i64::MIN + 1))]);
    assert_eq!(timeline(&held), [(i64::MIN, 6), (i64::MIN + 1, 0)]);
    let held = committed_over(held, vec![during(b"b", 10, i64::MIN + 1, 0), during(b"c", 4, i64::MIN, i64::MIN + 1)]);
    assert_eq!(timeline(&held), [(i64::MIN, 10), (0, 0)]);
    assert_eq!(crossing(&held, vec![during(b"d", 1, i64::MIN, i64::MAX)]), (true, at_primary(0, 0)));
}

#[test]
fn a_timeline_row_not_read_yet_is_asked_for_and_refuses_nothing() {
    let mut held = committed_over(period(10), vec![during(b"a", 10, 200, 300)]);
    let root = key(0, "amount").time_key(Place::ROOT);
    held.bounds_unread.insert(root.clone());
    assert_eq!(
        decide(&held, &submit(vec![during(b"b", 1, 200, 300)])).unwrap_err(),
        Refusal::BoundUnread { keys: vec![(bound::bound_times_table().table, root.clone())] },
    );
    held.bounds_unread.clear();
    held.rows.get_mut(&(bound::bound_times_table().table, root)).unwrap()[0].columns.insert("node".into(), Value::Binary(vec![0]));
    assert_eq!(decide(&held, &submit(vec![during(b"b", 1, 200, 300)])).unwrap_err(),
        Refusal::StoredContradiction { table: bound::bound_times_table().table });
}

#[test]
fn a_dated_row_stays_charged_past_its_expiry_until_it_is_removed() {
    let mut view = period(10);
    view.definitions.get_mut(&seats()).unwrap().def.expires = true;
    let Mutation::Put { table, mut row } = during(b"a", 10, 200, 300) else { unreachable!("a put") };
    row.expires = Some(Instant::At(NOW + 1));
    let mut held = committed_over(view, vec![Mutation::Put { table, row }]);
    let stored = held.rows.get_mut(&(seats(), seat(b"a", 0).key())).unwrap();
    stored[0].expires = Some(NOW);
    assert_eq!(crossing(&held, vec![during(b"b", 1, 200, 300)]), (true, at_primary(0, 0)), "an expired row is still stored");
    let page = vec![super::ExpiryEntry { table: seats(), key: seat(b"a", 0).key(), expires: NOW }];
    let swept = super::swept_writes(&held, page);
    assert!(timeline(&after(held, &swept)).is_empty());
}

#[test]
fn an_erase_ends_the_charge_of_every_slice_it_reaches() {
    let def = period(10).definitions.remove(&seats()).unwrap();
    let held = committed_over(period(10), vec![during(b"a", 7, 200, 300), during(b"b", 3, 250, 400)]);
    let row = |id: &[u8], amount, from, to| Row { valid: ValidTime { from, to: Some(to) }, ..seat(id, amount) };
    let whole = BTreeSet::new();
    let writes = rtdb_typed::judge::settle_erased(&Stored(&held), [(&def, &row(b"a", 7, 200, 260), &whole), (&def, &row(b"a", 7, 260, 300), &whole)]).unwrap();
    let mut next = View { rows: held.rows.clone(), definitions: held.definitions.clone(), ..View::default() };
    next.rows.remove(&(seats(), seat(b"a", 0).key()));
    assert_eq!(timeline(&after(next, &writes)), [(250, 3), (400, 0)]);
}

#[test]
fn a_timeline_past_one_leaf_still_bounds_every_instant() {
    let day = 86_400_000_000;
    let mut held = period(10);
    for page in (0..120i64).collect::<Vec<_>>().chunks(20) {
        let ops = page.iter().map(|at| during(format!("r{at}").as_bytes(), 1 + at % 9, at * day, (at + 1) * day)).collect();
        for write in writes(&held, ops) {
            match write {
                Write::Put { table, row } => { held.rows.insert((table, row.key()), vec![row]); }
                Write::Delete { table, key, valid: DeleteValidTime::All, .. } => { held.rows.remove(&(table, key)); }
                _ => {}
            }
        }
    }
    let nodes = held.rows.keys().filter(|(table, _)| *table == bound::bound_times_table().table).count();
    assert!(nodes > 1, "120 change points lie in more than one leaf");
    for at in 0..120i64 {
        let left = 10 - (1 + at % 9);
        assert!(matches!(outcome(&held, &submit(vec![during(b"x", left, at * day, (at + 1) * day)])), BatchOutcome::Writes { .. }));
        assert_eq!(crossing(&held, vec![during(b"x", left + 1, at * day + 5, at * day + 6)]), (false, at_primary(0, left as u64)));
    }
    assert_eq!(crossing(&held, vec![during(b"x", 2, 0, 120 * day)]), (false, at_primary(0, 1)), "the least headroom among the instants crossed");
}
