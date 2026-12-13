//! The commit judge of escrowed bounds (SHARD-v2 R59, R45) over a declared total's bound. Fixtures are guesses (unrun): the bound
//! is on `app.seats`'s total `charges`, grouped and scoped by `label`, and every row here has the label `l`.

use std::{collections::{BTreeMap, BTreeSet}, num::NonZeroU64};

use rtdb_budget::escrow::bound::{BlockRow, BoundRow, LEASE_MICROS, Mode};
use rtdb_index::total::Overflow;
use rtdb_typed::{
    bound::{self, BoundKey, RuntimeBound},
    judge::{BatchOutcome, Resolution},
    model::{ColumnDef, ColumnType, Defined, IndexDef, IndexKind, Row, TableDef, TableName, TotalBound, ValidTime, Value},
    submit::{
        Alternative, BoundContributors, BoundCrossing, BoundDebit, BoundDebits, BoundDisposition, BoundGroup, BoundedAdd, BoundedAddGroup, Branch, Capacity, CapacityDisclosure, Condition, AdmittedBoundFit,
        Mutation, PutRow, Refusal, SYSTEM_PRINCIPAL, Submit,
        SubmitSite, SystemOrigin, Term, Write,
    },
};

use rtdb_value::labels::{DecisionVisibility, ReaderScopeToken};

use super::{View, submit};

const CLEARED: ReaderScopeToken = ReaderScopeToken([11; 32]);

/// The judge's commit time in these tests, and a lease that is alive at it.
const NOW: i64 = 120;
const ALIVE: i64 = NOW + LEASE_MICROS;

fn escrow_claim(issuer: [u8; 32]) -> (rtdb_typed::fence::FenceClaim, rtdb_typed::fence::FenceIncarnation) {
    use rtdb_typed::fence::{FenceClaim, FenceId, FenceIncarnation, FenceKey, FenceLineage, FenceNamespace};
    use rtdb_value::coord::{DatabaseId, Version};

    let database = DatabaseId([3; 16]);
    let fence = FenceId {
        namespace: FenceNamespace::of_principal(issuer),
        key: FenceKey { lineage: FenceLineage::first(database), slot: 1 },
    };
    (FenceClaim { fence, value: NonZeroU64::MIN }, FenceIncarnation { database, marker: Version(2) })
}

fn seats() -> TableName { TableName::new("app", "seats").unwrap() }

fn total_bound(max: u64, sum: &str) -> TotalBound {
    TotalBound::new(sum.to_owned(), max, vec!["label".to_owned()])
}

fn decide(view: &View, submit: &Submit) -> Result<Resolution, Refusal> {
    let visibility = DecisionVisibility::unrestricted().with_reader_scope_token(Some(CLEARED));
    let at = rtdb_value::timestamp::Timestamp(NOW);
    rtdb_typed::judge::SubmitJudge::judge_at(view, &visibility, super::PRINCIPAL, submit, at, super::super::fingerprint, |_| Ok(at))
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
        valid_time: false,
        expires: false,
        place_by: None,
    }
}

fn seat(id: &[u8], amount: i64) -> Row {
    Row {
        id: id.to_vec(), place: b"home".to_vec(), units: Default::default(), valid: ValidTime::ALWAYS, expires: None,
        columns: [("label".to_owned(), Value::Utf8("l".to_owned())), ("amount".to_owned(), Value::Int64(amount))].into(),
    }
}

fn put_seat(id: &[u8], amount: i64) -> Mutation {
    Mutation::Put {
        table: seats(),
        row: PutRow {
            bound_debits: BoundDebits::new(vec![BoundDebit {
                group: BoundGroup { table: seats(), index: "charges".into(), scope: vec![Value::Utf8("l".into())] },
                disposition: BoundDisposition::Refuse,
            }]).unwrap(),
            id: id.to_vec(), place: b"home".to_vec(), units: Default::default(), valid_from: None, valid_to: None, expires: None,
            columns: [
                ("label".to_owned(), Term::Value(Value::Utf8("l".to_owned()))),
                ("amount".to_owned(), Term::Value(Value::Int64(amount))),
            ].into(),
        },
    }
}

fn delete_seat(id: &[u8]) -> Mutation { Mutation::Delete { table: seats(), place: b"home".to_vec(), id: id.to_vec() } }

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

fn key(max: u64, sum: &str) -> BoundKey { BoundKey::of(&seats(), "charges", &total_bound(max, sum), &seat(b"any", 0)) }

fn with_parent(view: &mut View, key: &BoundKey, parent: &BoundRow) {
    view.rows.insert((bound::bounds_table().table, key.parent_key()), vec![bound::parent_row(key, parent)]);
}

fn with_block(view: &mut View, key: &BoundKey, owner: u64, block: &BlockRow) {
    view.rows.insert((bound::bound_blocks_table().table, key.block_key(owner)), vec![bound::block_row(key, owner, block)]);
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
    assert_eq!(denied(decide(&view, &request)), capacity(true, &[], (1, 0)).at(SubmitSite::Primary));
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

#[test]
fn a_zero_maximum_records_uncleared_spend_as_debt() {
    let empty = view(0, "amount", &[]);
    let visibility = DecisionVisibility::unrestricted();
    let writes = committed(&empty, &visibility, vec![put_seat(b"debit", 1)]);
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
    with_parent(&mut full, &key(2, ""), &BoundRow { mode: Mode::Lending, external: Default::default(), max: 2, free: 0, debt: 0, blocks: [(0, 2)].into(), asked: Default::default() });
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
    with_parent(&mut view, &key(10, sum), &BoundRow { mode: Mode::Lending, external: Default::default(), max: 10, free: 0, debt: 0, blocks: [(0, 4), (7, 6)].into(), asked: Default::default() });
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
    with_parent(&mut lowered, &key(3, ""), &BoundRow { mode: Mode::Lending, external: Default::default(), max: 10, free: 4, debt: 0, blocks: [(0, 6)].into(), asked: Default::default() });
    with_block(&mut lowered, &key(3, ""), 0, &BlockRow { spent: 5, headroom: 1, lease_until: ALIVE, lent_under: 10 });
    assert_eq!(denied(decide(&lowered, &submit(vec![put_seat(b"f", 1)]))), capacity(true, &[0], (0, 0)).at(SubmitSite::Primary),
        "headroom lent under 10 does not spend under 3");
    let (parent, blocks) = moved(&writes(&lowered, vec![delete_seat(b"a"), delete_seat(b"b"), delete_seat(b"c")]));
    assert_eq!(parent, None, "a refund asks nobody");
    assert_eq!((blocks[&0].spent, blocks[&0].headroom), (2, 4), "the 5 spent above the new maximum were never refused retroactively");
    let mut refunded = view(3, "", &rows[3..]);
    with_parent(&mut refunded, &key(3, ""), &BoundRow { mode: Mode::Lending, external: Default::default(), max: 10, free: 4, debt: 0, blocks: [(0, 6)].into(), asked: Default::default() });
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
    with_parent(&mut held, &key, &BoundRow { mode: Mode::Lending, external: Default::default(), max: 4, free: 2, debt: 0, blocks: [(0, 2)].into(), asked: Default::default() });
    with_block(&mut held, &key, 0, &BlockRow { spent: 1, headroom: 1, lease_until: ALIVE, lent_under: 4 });

    let redefine = writes(&held, vec![Mutation::Define(bounded(0, "amount"))]);
    let [Write::Define { def, .. }] = redefine.as_slice() else { panic!("a redefine with no escrow writes") };
    held.definitions.get_mut(&seats()).unwrap().def = def.clone();
    let debit = submit(vec![put_seat(b"debit", 1)]);
    assert_eq!(denied(decide(&held, &debit)), capacity(true, &[0], (0, 0)).at(SubmitSite::Primary));

    let refund = writes(&held, vec![delete_seat(b"existing")]);
    let (parent, blocks) = moved(&refund);
    assert_eq!(parent, None);
    assert_eq!((blocks[&0].spent, blocks[&0].live_headroom(0, NOW)), (0, 0));
}

#[test]
fn a_bounded_add_spends_its_delta_on_a_sum_bound() {
    let mut view = view(10, "amount", &[seat(b"a", 3)]);
    with_parent(&mut view, &key(10, "amount"), &BoundRow { mode: Mode::Lending, external: Default::default(), max: 10, free: 5, debt: 0, blocks: [(0, 5)].into(), asked: Default::default() });
    with_block(&mut view, &key(10, "amount"), 0, &BlockRow { spent: 3, headroom: 2, lease_until: ALIVE, lent_under: 10 });
    let add = |delta| Mutation::Add(BoundedAdd {
        bound_debits: Default::default(),
        table: seats(), place: b"home".to_vec(), id: b"a".to_vec(), column: "amount".to_owned(), delta, min: i64::MIN, max: i64::MAX,
        overflow: Overflow::Refuse, expires: None, units_on_create: Default::default(),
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
    let key = BoundKey::of(&seats(), "charges", &bound, &rows[0]);
    with_parent(&mut view, &key, &BoundRow { mode: Mode::Lending, external: Default::default(), max: 2, free: 0, debt: 0, blocks: [(0, 2)].into(), asked: Default::default() });
    with_block(&mut view, &key, 0, &BlockRow { spent: 2, headroom: 0, lease_until: ALIVE, lent_under: 2 });
    view
}

fn put_tenant_seat(id: &[u8]) -> Mutation {
    let Mutation::Put { table, mut row } = put_seat(id, 1) else { unreachable!("a put") };
    row.columns.insert("tenant".to_owned(), Term::Value(Value::Binary(b"low".to_vec())));
    Mutation::Put { table, row }
}

fn judge_as(view: &View, visibility: &rtdb_value::labels::DecisionVisibility, ops: Vec<Mutation>) -> Result<Resolution, Refusal> {
    let at = rtdb_value::timestamp::Timestamp(NOW);
    rtdb_typed::judge::SubmitJudge::judge_at(view, visibility, super::PRINCIPAL, &submit(ops), at, super::super::fingerprint, |_| Ok(at))
}

fn scoped(label: &[u8], token: Option<ReaderScopeToken>) -> DecisionVisibility {
    use rtdb_value::labels::{LabelScope, ReaderScope};
    ReaderScope::scoped(LabelScope { read: [label.to_vec()].into(), write: [label.to_vec()].into() }).for_decision().with_reader_scope_token(token)
}

/// The refusal of `governed`'s full bound at tenant `low` (its scope `scope`), with the fit/full bit only where `cleared`.
fn tenant_capacity(scope: &[&str]) -> Refusal {
    let values = scope.iter().map(|_| Value::Binary(b"low".to_vec())).collect();
    capacity_in(values, true, &[0], &[], (0, 0)).at(SubmitSite::Primary)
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
    let refused = denied(judge_as(&fixed, &scoped(b"low", Some(CLEARED)), vec![put_tenant_seat(b"c")]));
    assert_eq!(refused, tenant_capacity(&["tenant"]), "the bound declares this opaque token");
    let (_, disclosure) = refused.bound_denial().unwrap();
    assert_eq!((&disclosure.table, disclosure.index.as_str(), &disclosure.scope, disclosure.full),
        (&seats(), "charges", &vec![Value::Binary(b"low".to_vec())], true), "the identity the write supplied, and the bit: full");
    assert_eq!(denied(decide(&governed(&[]), &submit(vec![put_tenant_seat(b"c")]))), tenant_capacity(&[]),
        "the declared token also clears this bound across labels");
}

#[test]
fn an_uncleared_refusal_carries_no_fit_bit() {
    let Refusal::CapacityExceeded(capacity) = Capacity::refused(seats(), "charges".to_owned(), Vec::new(), false, true) else {
        unreachable!("a capacity refusal")
    };
    assert_eq!(capacity.disclosure, None);
    for (view, visibility) in [
        (governed(&[]), DecisionVisibility::unrestricted()),
        (governed(&["tenant"]), scoped(b"low", Some(ReaderScopeToken([12; 32])))),
    ] {
        assert!(matches!(outcome_at(judge_as(&view, &visibility, vec![put_tenant_seat(b"c")])), BatchOutcome::Writes { .. }));
    }
}

#[test]
fn an_uncleared_debit_creates_debt_and_commits() {
    for (view, visibility) in [
        (governed(&[]), DecisionVisibility::unrestricted()),
        (governed(&["tenant"]), scoped(b"low", Some(ReaderScopeToken([12; 32])))),
    ] {
        let writes = committed(&view, &visibility, vec![put_tenant_seat(b"c")]);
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
    let (parent, blocks) = moved(&committed(&governed(&scope), &scoped(b"low", Some(ReaderScopeToken([12; 32]))), vec![put_tenant_seat(b"c")]));
    let parent = parent.expect("the parent owes 1");
    let key = BoundKey::of(&seats(), "charges", &TotalBound::new(String::new(), 2, vec!["tenant".to_owned()]),
        &governed_row(b"c"));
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
    assert_eq!(denied(judge_as(&owed, &scoped(b"low", Some(CLEARED)), vec![put_tenant_seat(b"d")])), tenant_capacity(&scope),
        "3 spent against a maximum of 2 with 1 owed: full, for a cleared writer");
    let (parent, refunded) = moved(&committed(&owed, &scoped(b"low", Some(CLEARED)), vec![delete_seat(b"a")]));
    let parent = parent.unwrap();
    assert_eq!((parent.mode, parent.debt, parent.free), (Mode::Exact, 0, 0));
    let still_full = at(&[b"b", b"c"], &parent, &refunded[&0]);
    assert_eq!(denied(judge_as(&still_full, &scoped(b"low", Some(CLEARED)), vec![put_tenant_seat(b"d")])),
        tenant_capacity(&scope));
    let (parent, room) = moved(&committed(&still_full, &scoped(b"low", Some(CLEARED)), vec![delete_seat(b"b")]));
    let parent = parent.unwrap();
    assert_eq!((parent.mode, parent.free), (Mode::Lending, 1));
    assert!(matches!(judge_as(&at(&[b"c"], &parent, &room[&0]), &scoped(b"low", Some(CLEARED)), vec![put_tenant_seat(b"d")]), Ok(Resolution::Append(_))),
        "1 of 2 spent once the debt is paid: the spend borrows the room back");
}

#[test]
fn only_the_arm_a_condition_selects_is_judged_against_a_bound() {
    // `seats` is full at 2. The condition adds 1 to seat `a`'s amount, true while it stays at most `max`; it changes no count.
    let mut full = view(2, "", &[seat(b"a", 1), seat(b"b", 1)]);
    with_parent(&mut full, &key(2, ""), &BoundRow { mode: Mode::Lending, external: Default::default(), max: 2, free: 0, debt: 0, blocks: [(0, 2)].into(), asked: Default::default() });
    with_block(&mut full, &key(2, ""), 0, &BlockRow { spent: 2, headroom: 0, lease_until: ALIVE, lent_under: 2 });
    let condition = |max| BoundedAdd {
        bound_debits: Default::default(),
        table: seats(), place: b"home".to_vec(), id: b"a".to_vec(), column: "amount".to_owned(), delta: 1, min: i64::MIN, max,
        overflow: Overflow::Refuse, expires: None, units_on_create: Default::default(),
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
    assert_eq!(denied(decide(&full, &request(1, within(b"a"), over()))), capacity(true, &[0], (0, 0)).at(SubmitSite::Alternative));
}

fn system(view: &View, origin: SystemOrigin) -> Result<Resolution, Refusal> {
    let submit = Submit::system(super::DATABASE_ID.bytes(), vec![7; 32], origin);
    super::decide_with_principal(view, SYSTEM_PRINCIPAL, &submit)
}

fn system_writes(view: &View, origin: SystemOrigin) -> Vec<Write> {
    match system(view, origin) {
        Ok(Resolution::Append(batch)) => match batch.into_outcome() {
            BatchOutcome::Writes { writes, .. } => writes,
            other => panic!("writes: {other:?}"),
        },
        other => panic!("an appended batch: {other:?}"),
    }
}

#[test]
fn a_bound_denial_attributes_the_net_overlay_and_condition_adds_separately() {
    let rows = [seat(b"a", 3), seat(b"b", 2)];
    let mut full = view(6, "amount", &rows);
    let key = key(6, "amount");
    with_parent(&mut full, &key, &BoundRow { mode: Mode::Lending, external: Default::default(), max: 6, free: 0, debt: 0, blocks: [(0, 6)].into(), asked: Default::default() });
    with_block(&mut full, &key, 0, &BlockRow { spent: 5, headroom: 1, lease_until: ALIVE, lent_under: 6 });
    let add = |id: &[u8], delta| BoundedAdd {
        bound_debits: Default::default(),
        table: seats(), place: b"home".to_vec(), id: id.to_vec(), column: "amount".to_owned(), delta,
        min: i64::MIN, max: i64::MAX, overflow: Overflow::Refuse, expires: None, units_on_create: Default::default(),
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
    let cause = capacity_in(vec![Value::Utf8("l".to_owned())], false, &[1, 3], &[0], (0, 1)).at(SubmitSite::Primary);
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
fn external_escrow_movement_requires_the_current_issuer_or_the_exact_holder() {
    use std::num::NonZeroU64;
    use rtdb_typed::{
        escrow::{AccountId, Action, ChargeRef, Movement, Receipt, Refusal as Denied, Request, fence_owner},
        fence::{FenceClaim, FenceId, FenceIncarnation, FenceKey, FenceLineage, FenceNamespace},
        judge::SubmitJudge,
    };
    use rtdb_value::{coord::{DatabaseId, Version}, labels::BoundAuthority, timestamp::Timestamp};

    let issuer = super::PRINCIPAL;
    let holder = [7; 32];
    let database = DatabaseId([3; 16]);
    let fence = FenceId {
        namespace: FenceNamespace::of_principal(issuer),
        key: FenceKey { lineage: FenceLineage::first(database), slot: 1 },
    };
    let claim = FenceClaim { fence, value: NonZeroU64::MIN };
    let incarnation = FenceIncarnation { database, marker: Version(2) };
    let bound = BoundGroup { table: seats(), index: "charges".into(), scope: vec![Value::Utf8("l".into())] };
    let order = |account_issuer, action| submit(vec![Mutation::ExternalEscrow(Movement {
        bound: bound.clone(),
        request: Request { account: AccountId { issuer: account_issuer, account: [6; 32] }, declaration_generation: NonZeroU64::MIN, action },
    })]);
    let judge = |view: &View, authority, principal, action| {
        let visibility = DecisionVisibility::unrestricted().with_bound_authority(authority);
        let at = Timestamp(NOW);
        let account_issuer = if matches!(action, Action::SettleCapacity { .. }) { principal } else { issuer };
        SubmitJudge::judge_at(view, &visibility, principal, &order(account_issuer, action), at, super::super::fingerprint, |_| Ok(at))
    };
    let issue = Action::Issue { holder, units: 7, fence };
    let mut predecessor = view(10, "", &[]);
    predecessor.escrow_claim = Some(fence_owner(claim, incarnation));
    assert_eq!(judge(&predecessor, BoundAuthority::Write, issuer, issue), Err(Refusal::ExternalEscrow(Denied::Unauthorized)));
    predecessor.escrow_issuer = Some(issuer);
    let Resolution::Append(issued) = judge(&predecessor, BoundAuthority::Write, issuer, issue).unwrap()
        else { panic!("issued block") };
    assert_eq!(issued.escrow(), Some(Receipt::Issued { units: 7 }));
    let BatchOutcome::Writes { writes, .. } = issued.into_outcome() else { panic!("issued accounting") };
    let parent = moved(&writes).0.unwrap();
    with_parent(&mut predecessor, &bound.bound_key(), &parent);

    let replacement = [9; 32];
    predecessor.escrow_issuer = Some(replacement);
    assert_eq!(judge(&predecessor, BoundAuthority::Write, issuer, issue), Err(Refusal::ExternalEscrow(Denied::Unauthorized)));
    let capacity = Action::SettleCapacity { units: 4 };
    assert_eq!(judge(&predecessor, BoundAuthority::Write, issuer, capacity), Err(Refusal::ExternalEscrow(Denied::Unauthorized)));
    let Resolution::Append(settled) = judge(&predecessor, BoundAuthority::Write, replacement, capacity).unwrap()
        else { panic!("ordered capacity answer") };
    assert_eq!(settled.escrow(), Some(Receipt::CapacitySettled { fits: false }));
    let reservation = [5; 32];
    let redeem = Action::Redeem { reservation, units: 2, fence };
    assert_eq!(judge(&predecessor, BoundAuthority::Write, holder, redeem), Err(Refusal::ExternalEscrow(Denied::Unauthorized)));
    assert_eq!(judge(&predecessor, BoundAuthority::EscrowHold, issuer, redeem), Err(Refusal::ExternalEscrow(Denied::Unauthorized)));
    let Resolution::Append(redeemed) = judge(&predecessor, BoundAuthority::EscrowHold, holder, redeem).unwrap()
        else { panic!("redeemed charge") };
    let frame = crate::adapter::SubmitFrame::from_batch(redeemed);
    let frame = crate::adapter::SubmitFrame::decode(&frame.encode().unwrap()).unwrap();
    assert_eq!(frame.escrow(), Some(Receipt::Redeemed { reservation, units: 2 }));
    let BatchOutcome::Writes { writes, .. } = frame.outcome() else { panic!("redeemed accounting") };
    let parent = moved(writes).0.unwrap();
    assert_eq!(parent.external.spent(), Some(2));
    assert_eq!(parent.external.granted(), Some(7));
    with_parent(&mut predecessor, &bound.bound_key(), &parent);
    let charge = ChargeRef { reservation, original_claim: claim, original_incarnation: incarnation };
    assert_eq!(judge(&predecessor, BoundAuthority::Write, issuer, Action::AbandonCharge(charge)),
        Err(Refusal::ExternalEscrow(Denied::Unauthorized)));
    let release = Action::Release(charge);
    predecessor.escrow_issuer = None;
    assert_eq!(judge(&predecessor, BoundAuthority::EscrowRelease, replacement, release),
        Err(Refusal::ExternalEscrow(Denied::Unauthorized)));
    let Resolution::Append(holder_release) = judge(&predecessor, BoundAuthority::EscrowRelease, holder, release).unwrap()
        else { panic!("matching holder settles without an issuer opening") };
    assert_eq!(holder_release.escrow(), Some(Receipt::Released { reservation, returned: 2 }));
    predecessor.escrow_issuer = Some(replacement);
    assert_eq!(judge(&predecessor, BoundAuthority::Write, issuer, release), Err(Refusal::ExternalEscrow(Denied::Unauthorized)));
    let Resolution::Append(issuer_release) = judge(&predecessor, BoundAuthority::EscrowRelease, replacement, release).unwrap()
        else { panic!("current issuer settles the original issuer's charge") };
    assert_eq!(issuer_release.escrow(), holder_release.escrow());

    let operator = rtdb_typed::escrow::OPERATOR_PRINCIPAL;
    let action = Action::AbandonCharge(charge);
    for (number, target) in [issuer, holder].into_iter().enumerate() {
        assert_eq!(judge(&predecessor, BoundAuthority::EscrowOperator, operator, action),
            Err(Refusal::ExternalEscrow(Denied::Unauthorized)));
        let row = rtdb_value::principal_revocation::TerminalPrincipalRevocation::new(
            "cell".into(), target, uuid::Uuid::from_u128(number as u128 + 1),
        ).unwrap();
        predecessor.terminal_revocations.insert(target, row);
    }
    let Resolution::Append(abandonment) = judge(&predecessor, BoundAuthority::EscrowOperator, operator, action).unwrap()
        else { panic!("ordered abandonment") };
    assert_eq!(abandonment.escrow(), Some(Receipt::Abandoned { reservation, units: 2 }));
    let BatchOutcome::Writes { writes, .. } = abandonment.into_outcome() else { panic!("abandonment accounting") };
    let (abandoned, native) = moved(&writes);
    let abandoned = abandoned.unwrap();
    assert_eq!(abandoned.free, parent.free);
    assert_eq!(abandoned.debt, parent.debt);
    assert_eq!(native[&0].spent, 2);
    with_parent(&mut predecessor, &bound.bound_key(), &abandoned);
    assert_eq!(judge(&predecessor, BoundAuthority::Write, replacement, release), Err(Refusal::ExternalEscrow(Denied::Invalid)));

}

#[test]
fn external_redemption_and_installation_fit_share_the_create_once_decision() {
    use rtdb_typed::{
        escrow::{AccountId, Action, ChargeRef, Movement, Receipt, Request, fence_owner, reservation_address},
        filter::{Column, Compare, Filter, Predicate, ValidSelect},
        submit::{Guard, Instant},
    };

    let role = TableName::new("app", "roles").unwrap();
    let mut role_def = bounded(10, "");
    role_def.table = role.clone();
    let group = |table| BoundGroup { table, index: "charges".into(), scope: vec![Value::Utf8("l".into())] };
    let role_bound = group(role.clone());
    let installation = group(seats());
    let holder = [7; 32];
    let account = AccountId { issuer: super::PRINCIPAL, account: [6; 32] };
    let (claim, incarnation) = escrow_claim(account.issuer);
    let fence = claim.fence;
    let movement = |action| Mutation::ExternalEscrow(Movement {
        bound: role_bound.clone(), request: Request { account, declaration_generation: NonZeroU64::MIN, action },
    });
    let setup = |max| {
        let mut predecessor = view(max, "", &[]);
        predecessor.escrow_issuer = Some(account.issuer);
        predecessor.escrow_claim = Some(fence_owner(claim, incarnation));
        predecessor.definitions.get_mut(&seats()).unwrap().def.expires = true;
        predecessor.definitions.insert(role.clone(), Defined::fresh(role_def.clone()));
        let BatchOutcome::Writes { writes, .. } = outcome(&predecessor, &submit(vec![movement(Action::Issue { holder, units: 7, fence })]))
            else { panic!("issued") };
        with_parent(&mut predecessor, &role_bound.bound_key(), &moved(&writes).0.unwrap());
        predecessor
    };
    let order = |id: &[u8]| {
        let reservation = reservation_address(&seats(), &rtdb_value::place::row_key(b"home", id));
        let mut put = put_seat(id, 1);
        let Mutation::Put { row, .. } = &mut put else { unreachable!() };
        row.expires = Some(Instant::At(NOW + 100));
        row.columns.insert("amount".into(), Term::CommitPosition);
        Submit {
            guards: vec![Guard::Absent { predicate: Predicate {
                table: seats(), places: BTreeSet::from([b"home".to_vec()]), families: BTreeSet::new(),
                valid: ValidSelect::All, filter: Some(Filter::Compare {
                    column: Column::Id, op: Compare::Eq, value: Value::Id(id.to_vec()),
                }),
            } }],
            alternative: Some(Alternative {
                condition: Condition::AdmittedBoundFit(AdmittedBoundFit::new(vec![installation.clone()]).unwrap()),
                on_false: Vec::new(),
            }),
            ..submit(vec![movement(Action::Redeem { reservation, units: 2, fence }), put])
        }
    };
    let judge = |view: &View, request: &Submit| {
        let visibility = DecisionVisibility::unrestricted().with_bound_authority(rtdb_value::labels::BoundAuthority::EscrowHold);
        let at = rtdb_value::timestamp::Timestamp(NOW);
        rtdb_typed::judge::SubmitJudge::judge_at_with_fences(view, &visibility, holder, request, at,
            super::super::fingerprint, |_| Ok(at), Some(rtdb_value::coord::Version(9)), None, || Ok(()))
    };
    let request = order(b"attempt");
    let reservation = reservation_address(&seats(), &rtdb_value::place::row_key(b"home", b"attempt"));
    for (max, expected, booked) in [(1, Branch::Primary, true), (0, Branch::Alternative, false)] {
        let Resolution::Append(batch) = judge(&setup(max), &request).unwrap() else { panic!("recorded decision") };
        assert_eq!(batch.escrow_installation().cloned(), booked.then(|| installation.bound_key()));
        let frame = crate::adapter::SubmitFrame::from_batch(batch.at_log_position(rtdb_value::coord::Version(9)).unwrap());
        let frame = crate::adapter::SubmitFrame::decode(&frame.encode().unwrap()).unwrap();
        let BatchOutcome::Writes { branch, writes, fit_denials, .. } = frame.outcome() else { panic!("writes") };
        assert_eq!(*branch, expected);
        assert_eq!(frame.escrow(), booked.then_some(Receipt::Redeemed { reservation, units: 2 }));
        assert_eq!(writes.iter().any(|write| matches!(write, Write::Put { table, row }
            if *table == seats() && row.id == b"attempt" && row.columns.get("amount") == Some(&Value::Int64(9)))), booked);
        assert_eq!(writes.iter().any(|write| matches!(write, Write::Put { table, row }
            if *table == bound::bounds_table().table && row.key() == role_bound.bound_key().parent_key())), booked);
        assert_eq!(fit_denials.as_slice(), if booked { &[][..] } else { std::slice::from_ref(&installation) });
    }

    let mut held = setup(1);
    let Resolution::Append(batch) = judge(&held, &request).unwrap() else { panic!("booked reservation") };
    let BatchOutcome::Writes { writes, .. } = batch.into_outcome() else { panic!("reserved rows") };
    for write in writes {
        let Write::Put { table, row } = write else { panic!("initial acquisition puts only") };
        if table == seats() {
            held.expiry_versions.insert((table.clone(), row.key()), rtdb_index::projection::VersionId {
                iid: [1; 16], system_from: NOW, version: 9, ordinal: 1,
            });
        }
        held.rows.insert((table, row.key()), vec![row]);
    }
    let release = movement(Action::Release(ChargeRef { reservation, original_claim: claim, original_incarnation: incarnation }));
    assert_eq!(judge(&held, &submit(vec![release.clone()])), Err(Refusal::ExternalEscrow(rtdb_typed::escrow::Refusal::Invalid)));
    let end = submit(vec![release, delete_seat(b"attempt")]);
    let Resolution::Append(batch) = judge(&held, &end).unwrap() else { panic!("ordered release") };
    assert_eq!(batch.escrow_installation(), Some(&installation.bound_key()));
    assert_eq!(batch.escrow(), Some(Receipt::Released { reservation, returned: 2 }));
    assert!(matches!(batch.outcome(), BatchOutcome::Writes { writes, .. } if writes.iter()
        .any(|write| matches!(write, Write::Delete { table, .. } if *table == seats()))));
    held.expiry_versions.values_mut().next().unwrap().system_from += 1;
    assert_eq!(judge(&held, &end), Err(Refusal::ExternalEscrow(rtdb_typed::escrow::Refusal::Invalid)));

    let mut occupied = setup(1);
    let existing = seat(b"attempt", 1);
    occupied.rows.insert((seats(), existing.key()), vec![existing]);
    assert_eq!(judge(&occupied, &request), Err(Refusal::AssertFailed { guard: 0 }));
    let mut unguarded = request;
    unguarded.guards.clear();
    assert_eq!(judge(&occupied, &unguarded), Err(Refusal::InvalidMutation { mutation: 0 }));
}

#[test]
fn escrow_capacity_decides_after_settling_all_headroom() {
    use rtdb_typed::escrow::{AccountId, Action, Movement, Receipt, Request};
    let mut predecessor = two_owners();
    predecessor.escrow_issuer = Some(super::PRINCIPAL);
    let bound = BoundGroup { table: seats(), index: "charges".into(), scope: vec![Value::Utf8("l".into())] };
    let request = |action| submit(vec![Mutation::ExternalEscrow(Movement {
        bound: bound.clone(),
        request: Request { account: AccountId { issuer: super::PRINCIPAL, account: [6; 32] }, declaration_generation: NonZeroU64::MIN, action },
    })]);
    let unread = bound.bound_key().block_key(7);
    predecessor.bounds_unread.insert(unread.clone());
    assert_eq!(
        decide(&predecessor, &request(Action::SettleCapacity { units: 5 })),
        Err(Refusal::BoundUnread { keys: vec![(bound::bound_blocks_table().table, unread)] }),
    );
    predecessor.bounds_unread.clear();

    for (units, fits, mode) in [(4, true, Mode::Lending), (5, false, Mode::Exact)] {
        let Resolution::Append(batch) = decide(&predecessor, &request(Action::SettleCapacity { units })).unwrap()
            else { panic!("ordered settlement") };
        let frame = crate::adapter::SubmitFrame::from_batch(batch);
        let frame = crate::adapter::SubmitFrame::decode(&frame.encode().unwrap()).unwrap();
        assert_eq!(frame.escrow(), Some(Receipt::CapacitySettled { fits }));
        let BatchOutcome::Writes { writes, .. } = frame.outcome() else { panic!("settled rows") };
        let (parent, blocks) = moved(writes);
        let parent = parent.unwrap();
        assert_eq!((parent.mode, parent.free, parent.debt), (mode, 4, 0));
        assert!(parent.accounts().is_some_and(|accounts| accounts.conserved()));
        assert_eq!((blocks[&0].spent, blocks[&7].spent), (4, 2));
        assert!(blocks.values().all(|block| block.headroom == 0 && block.lease_until == i64::MIN));
    }
}

#[test]
fn escrow_capacity_defers_a_negative_verdict_for_overdue_reservations() {
    use rtdb_typed::escrow::{AccountId, Action, ChargeRef, Movement, Receipt, Refusal as Denied, Request, Reservation, ReservationEffect, ReleaseAuthority};
    let mut predecessor = view(10, "", &[]);
    let bound = BoundGroup { table: seats(), index: "charges".into(), scope: vec![Value::Utf8("l".into())] };
    let account = AccountId { issuer: super::PRINCIPAL, account: [6; 32] };
    let request = |action| Request { account, declaration_generation: NonZeroU64::MIN, action };
    let holder = [7; 32];
    let reservation = [8; 32];
    let (claim, incarnation) = escrow_claim(account.issuer);
    let block = Movement { bound: bound.clone(), request: request(Action::SettleCapacity { units: 1 }) }
        .block_key(claim, incarnation);
    let mut parent = BoundRow::new(10);
    parent.issue_external(block.clone(), holder, 7).unwrap();
    parent.redeem_external(&block, holder, reservation, 2, 1,
        ReservationEffect::Create(Reservation { address: reservation, created_at: 1, deadline: 10,
            installation_bound: [5; 32] })).unwrap();
    predecessor.escrow_issuer = Some(account.issuer);
    let settle = submit(vec![Mutation::ExternalEscrow(Movement {
        bound: bound.clone(), request: request(Action::SettleCapacity { units: 9 }),
    })]);
    with_parent(&mut predecessor, &bound.bound_key(), &parent);
    assert_eq!(decide(&predecessor, &settle), Err(Refusal::ExternalEscrow(Denied::SettlementRequired { reason: rtdb_typed::escrow::SettlementReason::DueCharges })));

    parent.release_external(&block, reservation, NOW,
        ReservationEffect::End { address: reservation, stored: None }, ReleaseAuthority::CurrentIssuer).unwrap();
    with_parent(&mut predecessor, &bound.bound_key(), &parent);
    let Resolution::Append(batch) = decide(&predecessor, &settle).unwrap() else { panic!("settled demand") };
    assert_eq!(batch.escrow(), Some(Receipt::CapacitySettled { fits: true }));
}

#[test]
fn placed_escrow_due_releases_the_sealed_charge_under_its_exact_deadline() {
    use rtdb_typed::{
        escrow::{AccountId, Action, ChargeRef, Movement, Receipt, Refusal as Denied, Request, Reservation, ReservationEffect, ReleaseAuthority, reservation_address},
        submit::{HistoryWindow, SWEEP_PRINCIPAL},
    };
    use rtdb_value::timestamp::Timestamp;

    let mut predecessor = view(10, "", &[]);
    let group = BoundGroup { table: seats(), index: "charges".into(), scope: vec![Value::Utf8("l".into())] };
    let account = AccountId { issuer: super::PRINCIPAL, account: [6; 32] };
    let holder = [7; 32];
    let (claim, incarnation) = escrow_claim(account.issuer);
    let request = |action| Request { account, declaration_generation: NonZeroU64::MIN, action };
    let address = reservation_address(&seats(), &rtdb_value::place::row_key(b"home", b"attempt"));
    let binding = Reservation { address, created_at: 1, deadline: NOW, installation_bound: [5; 32] };
    let block = Movement { bound: group.clone(), request: request(Action::SettleCapacity { units: 1 }) }
        .block_key(claim, incarnation);
    let mut parent = BoundRow::new(10);
    parent.issue_external(block.clone(), holder, 7).unwrap();
    parent.redeem_external(&block, holder, address, 2, 1,
        ReservationEffect::Create(binding)).unwrap();
    parent.end_external_blocks([&block]).unwrap();
    with_parent(&mut predecessor, &group.bound_key(), &parent);

    let release = |deadline| Submit {
        within: Some(HistoryWindow::NotBefore(Timestamp(deadline))),
        ..submit(vec![
            Mutation::ExternalEscrow(Movement { bound: group.clone(), request: request(Action::Release(ChargeRef { reservation: address, original_claim: claim, original_incarnation: incarnation })) }),
            delete_seat(b"attempt"),
        ])
    };
    assert_eq!(super::decide_with_principal(&predecessor, SWEEP_PRINCIPAL, &release(NOW)), Err(Refusal::InvalidMutation { mutation: 0 }));
    predecessor.placed_escrow_due = true;
    let Resolution::Append(early) = super::decide_with_principal(&predecessor, SWEEP_PRINCIPAL, &release(NOW + 1)).unwrap() else { panic!("ordered early refusal"); };
    assert!(matches!(early.outcome(), BatchOutcome::Refused(Refusal::OutsideWindow(rtdb_typed::submit::WindowSide::Early))));
    assert_eq!(super::decide_with_principal(&predecessor, SWEEP_PRINCIPAL, &release(NOW - 1)), Err(Refusal::ExternalEscrow(Denied::Unauthorized)));
    assert_eq!(super::decide_with_principal(&predecessor, [5; 32], &release(NOW)), Err(Refusal::ExternalEscrow(Denied::Unauthorized)));

    let Resolution::Append(batch) = super::decide_with_principal(&predecessor, SWEEP_PRINCIPAL, &release(NOW)).unwrap() else { panic!("ordered linked release"); };
    let frame = crate::adapter::SubmitFrame::from_batch(batch);
    let frame = crate::adapter::SubmitFrame::decode(&frame.encode().unwrap()).unwrap();
    assert_eq!(frame.escrow(), Some(Receipt::Released { reservation: address, returned: 2 }));
    let BatchOutcome::Writes { writes, .. } = frame.outcome() else { panic!("settled role debit"); };
    let settled = moved(writes).0.unwrap();
    assert_eq!(settled.external.spent(), Some(0));
    assert!(settled.accounts().is_some_and(|accounts| accounts.conserved()));
    with_parent(&mut predecessor, &group.bound_key(), &settled);
    let Resolution::Append(retry) = super::decide_with_principal(&predecessor, SWEEP_PRINCIPAL, &release(NOW)).unwrap() else { panic!("ordered linked retry"); };
    assert_eq!(retry.escrow(), Some(Receipt::Released { reservation: address, returned: 0 }));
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
        assert_eq!(moved(writes).0.unwrap().mode, match expected_branch {
            Branch::Primary => Mode::Lending,
            Branch::Alternative => Mode::Exact,
        });
    }

    let mut other_group = put_seat(b"other", 3);
    let Mutation::Put { row, .. } = &mut other_group else { unreachable!() };
    row.columns.insert("label".into(), Term::Value(Value::Utf8("other".into())));
    let mut req = request(1);
    req.ops.push(other_group);
    let refused = denied(decide(&empty, &req));
    let (branch, disclosure) = refused.bound_denial().unwrap();
    assert_eq!(branch, Branch::Primary);
    assert_eq!(disclosure.scope, vec![Value::Utf8("other".into())]);
}

#[test]
fn a_multi_bound_fit_condition_records_the_failing_targets_even_without_a_denial_write() {
    let receiver = BoundGroup { table: seats(), index: "charges".into(), scope: vec![Value::Utf8("l".into())] };
    let ceiling = BoundGroup { table: seats(), index: "ceiling".into(), scope: Vec::new() };
    let request = |amount| Submit {
        alternative: Some(Alternative {
            condition: Condition::AdmittedBoundFit(AdmittedBoundFit::new(vec![receiver.clone(), ceiling.clone()]).unwrap()),
            on_false: Vec::new(),
        }),
        ..submit(vec![put_seat(b"debit", amount)])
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
    for (amount, expected) in [(2, vec![]), (3, vec![ceiling.clone()]), (6, vec![receiver.clone(), ceiling.clone()])] {
        let Resolution::Append(batch) = decide(&held(def.clone()), &request(amount)).unwrap() else { panic!("recorded decision") };
        let frame = crate::adapter::SubmitFrame::from_batch(batch);
        let frame = crate::adapter::SubmitFrame::decode(&frame.encode().unwrap()).unwrap();
        let BatchOutcome::Writes { branch, writes, fit_denials, .. } = frame.outcome() else { panic!("applied arm") };
        assert_eq!(fit_denials, &expected);
        assert_eq!(writes.iter().filter(|write| match write {
            Write::Put { table, row } if *table == bound::bounds_table().table =>
                bound::read_parent(row).is_some_and(|parent| parent.mode == Mode::Exact),
            _ => false,
        }).count(), expected.len());
        assert_eq!(*branch, if expected.is_empty() { Branch::Primary } else { Branch::Alternative });
    }

    let IndexKind::Total { bound: Some(bound), .. } = &mut def.indexes[1].kind else { unreachable!() };
    let mut unreadable = held(def);
    let receiver_key = key(5, "amount");
    unreadable.bounds_unread.insert(receiver_key.block_key(0));
    assert_eq!(
        decide(&unreadable, &request(6)).unwrap_err(),
        Refusal::ConstraintAboveWriter.at(SubmitSite::Condition),
    );
}

#[test]
fn the_first_crossing_uses_signed_mutation_prefixes_even_when_a_later_write_overwrites_it() {
    let empty = view(5, "amount", &[]);
    let edits = vec![put_seat(b"z", 4), put_seat(b"y", 1), put_seat(b"z", 5), delete_seat(b"z"), put_seat(b"a", 6)];
    let cause = denied(decide(&empty, &submit(edits)));
    let (_, disclosure) = cause.bound_denial().unwrap();
    assert_eq!(disclosure.first_crossing, Some(BoundCrossing { site: rtdb_typed::submit::SubmitSite::Primary, mutation_index: 2, headroom: 5 }));
    assert_eq!(disclosure.contributors.mutations, [1, 4].into());
}

#[test]
fn the_earliest_crossing_refuses_even_when_the_group_finishes_under_its_limit() {
    fn in_group(mut op: Mutation, group: &str) -> Mutation {
        let Mutation::Put { row, .. } = &mut op else { panic!("put") };
        row.columns.insert("label".into(), Term::Value(Value::Utf8(group.into())));
        op
    }

    let empty = view(5, "amount", &[]);
    let edits = vec![
        in_group(put_seat(b"first", 6), "z"),
        in_group(put_seat(b"second", 7), "a"),
        in_group(put_seat(b"first", 2), "z"),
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
    let mut move_to_another_group = put_seat(b"temporary", 0);
    let Mutation::Put { row, .. } = &mut move_to_another_group else { panic!("put") };
    row.columns.insert("label".into(), Term::Value(Value::Utf8("other".into())));

    for undo in [delete_seat(b"temporary"), move_to_another_group] {
        let request = submit(vec![debit.clone(), undo]);
        assert_eq!(
            denied(decide(&empty, &request)),
            capacity(false, &[], (0, 5)).at(SubmitSite::Primary),
        );
    }
}

/// SHARD-v2 R65: a group spent at two owners crosses where the merged signed prefix, ordered by the submitted mutations, first exceeds
/// the group's room before the batch, whichever owner each mutation's row lies at. Written unrun; the fixture rows' owners are guesses.
#[test]
fn the_first_crossing_merges_every_owners_effects_by_submitted_ordinal() {
    let mut view = two_owners();
    for id in [b"a", b"c", b"e"] {
        view.owners.insert(seat(id, 0).key(), 7);
    }
    let ones: Vec<Mutation> = [b"a", b"b", b"c", b"d", b"e"].iter().map(|id| put_seat(*id, 1)).collect();
    assert_eq!(
        denied(decide(&view, &submit(ones))),
        capacity(false, &[0, 1, 2, 3, 4], (4, 4)).at(SubmitSite::Primary),
        "home nets 2 and shard 7 nets 3 against 4 free: only the fifth mutation, at shard 7, crosses",
    );
    let mut sum = two_owners_for("amount");
    sum.owners.insert(seat(b"a", 0).key(), 7);
    let threes = vec![put_seat(b"a", 3), put_seat(b"b", 3)];
    assert_eq!(
        denied(decide(&sum, &submit(threes))),
        capacity(false, &[0, 1], (1, 4)).at(SubmitSite::Primary),
        "the refused owner's own net is 3, under the room of 4: the crossing is the group's, at the second mutation",
    );
}

#[test]
fn a_system_borrow_of_a_runtime_bound_writes_its_parent_and_block_alone() {
    let borrow = SystemOrigin::EscrowBorrow { bound: RuntimeBound::UnpublishedBytes, max: 100, owner: 0, held: 0, need: 10 };
    let writes = system_writes(&view(10, "", &[]), borrow);
    assert!(writes.iter().all(|write| matches!(write, Write::Put { table, .. } if bound::is_bound_table(table))), "only the escrow's rows");
    let (parent, blocks) = moved(&writes);
    assert_eq!(parent.map(|parent| (parent.free, parent.granted(0))), Some((50, 50)));
    assert_eq!((blocks[&0].spent, blocks[&0].headroom, blocks[&0].lease_until), (0, 50, ALIVE));
    let over = SystemOrigin::EscrowBorrow { bound: RuntimeBound::UnpublishedBytes, max: 100, owner: 0, held: 95, need: 6 };
    let runtime = RuntimeBound::UnpublishedBytes.key();
    assert_eq!(system(&view(10, "", &[]), over).unwrap_err(), Capacity::refused(runtime.table, runtime.index, Vec::new(), true, false),
        "95 held and 6 more exceed 100, and no other owner holds any headroom");
}

#[test]
fn a_system_fold_moves_the_ended_owner_s_spent_to_the_receiver_and_deletes_its_block() {
    let key = key(10, "");
    let mut view = view(10, "", &[]);
    with_parent(&mut view, &key, &BoundRow { mode: Mode::Lending, external: Default::default(), max: 10, free: 2, debt: 0, blocks: [(0, 3), (4, 5)].into(), asked: Default::default() });
    with_block(&mut view, &key, 0, &BlockRow { spent: 3, headroom: 0, lease_until: ALIVE, lent_under: 10 });
    with_block(&mut view, &key, 4, &BlockRow { spent: 2, headroom: 3, lease_until: ALIVE, lent_under: 10 });
    let writes = system_writes(&view, SystemOrigin::Fold { from: 4, to: 0, bounds: vec![key.id()] });
    let (parent, blocks) = moved(&writes);
    let parent = parent.expect("the parent moved");
    assert_eq!((parent.free, parent.granted(0), parent.granted(4)), (5, 5, 0), "the headroom went back, what was spent to the receiver");
    assert!(parent.accounts().is_some_and(|accounts| accounts.conserved()));
    assert_eq!(blocks[&0].spent, 5);
    assert!(writes.iter().any(|write| matches!(write, Write::Delete { table, key: deleted, .. }
        if *table == bound::bound_blocks_table().table && *deleted == key.block_key(4))), "no block stays listed for the ended owner");
}

#[test]
fn a_movement_of_bounds_is_refused_to_a_client_and_beside_any_other_operation() {
    let origin = SystemOrigin::Reclaim { bound: RuntimeBound::UnpublishedBytes, max: 10, owner: 0, held: 0 };
    assert_eq!(decide(&view(10, "", &[]), &submit(vec![Mutation::MoveBounds(origin.clone())])).unwrap_err(),
        Refusal::InvalidMutation { mutation: 0 });
    let mixed = Submit { ops: vec![Mutation::MoveBounds(origin), put_seat(b"a", 1)], ..submit(Vec::new()) };
    assert_eq!(super::decide_with_principal(&view(10, "", &[]), SYSTEM_PRINCIPAL, &mixed).unwrap_err(),
        Refusal::InvalidMutation { mutation: 0 });
}

/// The bound rows a batch's writes delete, by table and storage key.
fn deleted(writes: &[Write]) -> BTreeSet<(TableName, Vec<u8>)> {
    writes.iter().filter_map(|write| match write {
        Write::Delete { table, key, .. } if bound::is_bound_table(table) => Some((table.clone(), key.clone())),
        _ => None,
    }).collect()
}

/// Every row of `two_owners`' bound: its parent and the blocks of `Home` and shard 7.
fn every_bound_row() -> BTreeSet<(TableName, Vec<u8>)> {
    let key = key(10, "");
    BTreeSet::from([
        (bound::bounds_table().table, key.parent_key()),
        (bound::bound_blocks_table().table, key.block_key(0)),
        (bound::bound_blocks_table().table, key.block_key(7)),
    ])
}

fn drop_seats() -> Mutation { Mutation::DropTable { table: seats(), permit: [4; 32] } }

/// `view` as it stands once `writes` deleted their bound rows and, where they drop it, the table's definition.
fn applied(mut view: View, writes: &[Write]) -> View {
    for (table, key) in deleted(writes) {
        view.rows.remove(&(table, key));
    }
    if writes.iter().any(|write| matches!(write, Write::Drop(table) if *table == seats())) {
        view.definitions.remove(&seats());
        view.rows.retain(|(table, _), _| *table != seats());
    }
    view
}

#[test]
fn dropping_a_bounded_table_deletes_its_parent_and_every_block_in_the_same_commit() {
    let writes = writes(&two_owners(), vec![drop_seats()]);
    assert!(writes.contains(&Write::Drop(seats())));
    assert_eq!(deleted(&writes), every_bound_row(), "the parent at home and each block where its owner lies");
}

#[test]
fn a_redefine_without_the_bound_deletes_it_and_one_that_moves_the_maximum_rewrites_nothing() {
    let lifted = TableDef { indexes: Vec::new(), ..bounded(10, "") };
    assert_eq!(deleted(&writes(&two_owners(), vec![Mutation::Define(lifted)])), every_bound_row(), "the bounded index dropped");
    let mut unbounded = bounded(10, "");
    if let IndexKind::Total { bound, .. } = &mut unbounded.indexes[0].kind {
        *bound = None;
    }
    assert_eq!(deleted(&writes(&two_owners(), vec![Mutation::Define(unbounded)])), every_bound_row(), "the bound lifted");
    let lowered = writes(&two_owners(), vec![Mutation::Define(bounded(4, ""))]);
    assert!(deleted(&lowered).is_empty() && moved(&lowered) == (None, BTreeMap::new()),
        "a moved maximum binds at the bound's next movement: no row is rewritten");
}

#[test]
fn a_drop_and_a_fresh_define_start_a_fresh_bound() {
    // In one batch: the old rows are deleted and the spend borrows from a parent never lent, listing no owner of before.
    let same = writes(&two_owners(), vec![drop_seats(), Mutation::Define(bounded(10, "")), put_seat(b"c", 1)]);
    assert_eq!(deleted(&same), every_bound_row());
    let (parent, blocks) = moved(&same);
    let parent = parent.expect("the first spend of the new generation borrows");
    assert_eq!((parent.free, parent.owners().collect::<Vec<_>>()), (5, vec![0]), "shard 7's block of the dropped table is not inherited");
    assert_eq!(blocks[&0], BlockRow { spent: 1, headroom: 4, lease_until: ALIVE, lent_under: 10 }, "home's old spent of 4 is not inherited");
    let last = same.iter().rposition(|write| matches!(write, Write::Delete { table, .. } if bound::is_bound_table(table))).unwrap();
    let first_put = same.iter().position(|write| matches!(write, Write::Put { table, .. } if bound::is_bound_table(table))).unwrap();
    assert!(last < first_put, "the new generation's rows are written over the deleted ones");
    // In two: the drop leaves no bound row, and the next definition's first spend finds none.
    let dropped = applied(two_owners(), &writes(&two_owners(), vec![drop_seats()]));
    assert!(dropped.rows.keys().all(|(table, _)| !bound::is_bound_table(table)), "no bound row outlives its table");
    let (parent, blocks) = moved(&writes(&dropped, vec![Mutation::Define(bounded(10, "")), put_seat(b"c", 1)]));
    assert_eq!((parent.map(|parent| parent.free), blocks[&0].spent), (Some(5), 1));
}

#[test]
fn a_reclaim_that_empties_a_block_deletes_it_and_its_parent_no_longer_lists_it() {
    let mut view = view(10, "", &[]);
    with_parent(&mut view, &key(10, ""), &BoundRow { mode: Mode::Lending, external: Default::default(), max: 10, free: 0, debt: 0, blocks: [(0, 4), (7, 6)].into(), asked: Default::default() });
    with_block(&mut view, &key(10, ""), 0, &BlockRow { spent: 4, headroom: 0, lease_until: ALIVE, lent_under: 10 });
    with_block(&mut view, &key(10, ""), 7, &BlockRow { spent: 0, headroom: 6, lease_until: ALIVE, lent_under: 10 });
    let writes = writes(&view, vec![put_seat(b"c", 1)]);
    assert_eq!(deleted(&writes), BTreeSet::from([(bound::bound_blocks_table().table, key(10, "").block_key(7))]));
    let (parent, _) = moved(&writes);
    assert_eq!(parent.expect("the reclaim writes the parent").owners().collect::<Vec<_>>(), vec![0], "a parent lists every block there is");
}
