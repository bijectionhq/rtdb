//! The commit judge of escrowed bounds (SHARD-v2 R59, R45) over a declared total's bound. Fixtures are guesses (unrun): the bound
//! is on `app.seats`'s total `charges`, grouped and scoped by `label`, and every row here has the label `l`.

use std::collections::{BTreeMap, BTreeSet};

use rtdb_budget::escrow::bound::{BlockRow, BoundRow, LEASE_MICROS};
use rtdb_index::total::Overflow;
use rtdb_typed::{
    bound::{self, BoundKey, RuntimeBound},
    judge::{BatchOutcome, Resolution},
    model::{ColumnDef, ColumnType, Defined, IndexDef, IndexKind, Row, TableDef, TableName, TotalBound, ValidTime, Value},
    submit::{BoundedAdd, Mutation, PutRow, Refusal, SYSTEM_PRINCIPAL, Submit, SystemOrigin, Term, Write},
};

use super::{View, decide, outcome, submit};

/// The judge's commit time in these tests, and a lease that is alive at it.
const NOW: i64 = 120;
const ALIVE: i64 = NOW + LEASE_MICROS;

fn seats() -> TableName { TableName::new("app", "seats").unwrap() }

fn total_bound(max: u64, sum: &str) -> TotalBound { TotalBound { sum: sum.to_owned(), max, scope: vec!["label".to_owned()] } }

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
    with_parent(&mut full, &key(2, ""), &BoundRow { max: 2, free: 0, debt: 0, blocks: [(0, 2)].into(), asked: Default::default() });
    with_block(&mut full, &key(2, ""), 0, &BlockRow { spent: 2, headroom: 0, lease_until: ALIVE, lent_under: 2 });
    assert_eq!(decide(&full, &submit(vec![put_seat(b"c", 1)])).unwrap_err(), Refusal::CapacityExceeded);
    let (_, blocks) = moved(&writes(&full, vec![delete_seat(b"a")]));
    assert_eq!((blocks[&0].spent, blocks[&0].headroom), (1, 1), "a refund moves spent back into headroom");
    let (parent, blocks) = moved(&writes(&full, vec![delete_seat(b"a"), put_seat(b"c", 1)]));
    assert!(parent.is_none() && blocks.is_empty(), "a refund in the same batch funds the spend: the batch's net change is judged, here none");
}

/// Two owners: `Home` (0) has spent its block of 4, shard 7 holds 6 of which it spent 2.
fn two_owners() -> View {
    let mut view = view(10, "", &[]);
    with_parent(&mut view, &key(10, ""), &BoundRow { max: 10, free: 0, debt: 0, blocks: [(0, 4), (7, 6)].into(), asked: Default::default() });
    with_block(&mut view, &key(10, ""), 0, &BlockRow { spent: 4, headroom: 0, lease_until: ALIVE, lent_under: 10 });
    with_block(&mut view, &key(10, ""), 7, &BlockRow { spent: 2, headroom: 4, lease_until: ALIVE, lent_under: 10 });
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
    assert!(parent.accounts().conserved());
    let mut five = four;
    five.push(put_seat(b"g", 1));
    assert_eq!(decide(&view, &submit(five)).unwrap_err(), Refusal::CapacityExceeded, "4 + 2 spent and 5 more exceed 10, exactly");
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
    with_parent(&mut lowered, &key(3, ""), &BoundRow { max: 10, free: 4, debt: 0, blocks: [(0, 6)].into(), asked: Default::default() });
    with_block(&mut lowered, &key(3, ""), 0, &BlockRow { spent: 5, headroom: 1, lease_until: ALIVE, lent_under: 10 });
    assert_eq!(decide(&lowered, &submit(vec![put_seat(b"f", 1)])).unwrap_err(), Refusal::CapacityExceeded,
        "headroom lent under 10 does not spend under 3");
    let (parent, blocks) = moved(&writes(&lowered, vec![delete_seat(b"a"), delete_seat(b"b"), delete_seat(b"c")]));
    assert_eq!(parent, None, "a refund asks nobody");
    assert_eq!((blocks[&0].spent, blocks[&0].headroom), (2, 4), "the 5 spent above the new maximum were never refused retroactively");
    let mut refunded = view(3, "", &rows[3..]);
    with_parent(&mut refunded, &key(3, ""), &BoundRow { max: 10, free: 4, debt: 0, blocks: [(0, 6)].into(), asked: Default::default() });
    with_block(&mut refunded, &key(3, ""), 0, &blocks[&0]);
    let (parent, blocks) = moved(&writes(&refunded, vec![put_seat(b"f", 1)]));
    let parent = parent.expect("the spend re-lends under the lowered maximum");
    assert_eq!((parent.max, parent.debt, blocks[&0].spent), (3, 0, 3), "the debt was paid back first");
    assert!(parent.accounts().conserved());
}

#[test]
fn a_bounded_add_spends_its_delta_on_a_sum_bound() {
    let mut view = view(10, "amount", &[seat(b"a", 3)]);
    with_parent(&mut view, &key(10, "amount"), &BoundRow { max: 10, free: 5, debt: 0, blocks: [(0, 5)].into(), asked: Default::default() });
    with_block(&mut view, &key(10, "amount"), 0, &BlockRow { spent: 3, headroom: 2, lease_until: ALIVE, lent_under: 10 });
    let add = |delta| Mutation::Add(BoundedAdd {
        table: seats(), place: b"home".to_vec(), id: b"a".to_vec(), column: "amount".to_owned(), delta, min: i64::MIN, max: i64::MAX,
        overflow: Overflow::Refuse, expires: None, units_on_create: Default::default(),
    });
    let (parent, blocks) = moved(&writes(&view, vec![add(2)]));
    assert_eq!((parent, blocks[&0].spent, blocks[&0].headroom), (None, 5, 0), "within the block: a local add");
    let (parent, blocks) = moved(&writes(&view, vec![add(3)]));
    assert!(parent.is_some(), "past the block: a borrow in the same commit");
    assert_eq!(blocks[&0].spent, 6);
    assert_eq!(decide(&view, &submit(vec![add(8)])).unwrap_err(), Refusal::CapacityExceeded, "3 + 8 exceeds 10");
    let (_, blocks) = moved(&writes(&view, vec![add(-3)]));
    assert_eq!(blocks[&0].spent, 0, "a credit is never refused");
}

#[test]
fn no_submission_defines_or_writes_the_bound_tables() {
    let put = Mutation::Put {
        table: bound::bounds_table().table,
        row: PutRow {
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
    let bound = TotalBound { sum: String::new(), max: 2, scope: scope.iter().map(|name| (*name).to_owned()).collect() };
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
    with_parent(&mut view, &key, &BoundRow { max: 2, free: 0, debt: 0, blocks: [(0, 2)].into(), asked: Default::default() });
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

#[test]
fn a_bound_above_the_writers_clearance_refuses_constraint_above_writer_before_its_fit_is_judged() {
    use rtdb_value::labels::{LabelScope, ReaderScope};
    let cleared = |label: &[u8]| ReaderScope::scoped(LabelScope { read: [label.to_vec()].into(), write: [label.to_vec()].into() }).for_decision();
    let spans = governed(&[]);
    assert_eq!(judge_as(&spans, &cleared(b"low"), vec![put_tenant_seat(b"c")]).unwrap_err(), Refusal::ConstraintAboveWriter,
        "a bound over every label is above a writer cleared for one: refused before the full bound could answer CapacityExceeded");
    assert_eq!(decide(&spans, &submit(vec![put_tenant_seat(b"c")])).unwrap_err(), Refusal::CapacityExceeded, "an unrestricted writer learns the fit");
    let fixed = governed(&["tenant"]);
    assert_eq!(judge_as(&fixed, &cleared(b"low"), vec![put_tenant_seat(b"c")]).unwrap_err(), Refusal::CapacityExceeded,
        "a bound whose scope fixes the writer's own label is within its clearance");
    assert_eq!(judge_as(&fixed, &cleared(b"high"), vec![put_tenant_seat(b"c")]).unwrap_err(), Refusal::ConstraintAboveWriter,
        "a bound at another label is above the writer");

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
fn a_system_borrow_of_a_runtime_bound_writes_its_parent_and_block_alone() {
    let borrow = SystemOrigin::EscrowBorrow { bound: RuntimeBound::UnpublishedBytes, max: 100, owner: 0, held: 0, need: 10 };
    let writes = system_writes(&view(10, "", &[]), borrow);
    assert!(writes.iter().all(|write| matches!(write, Write::Put { table, .. } if bound::is_bound_table(table))), "only the escrow's rows");
    let (parent, blocks) = moved(&writes);
    assert_eq!(parent.map(|parent| (parent.free, parent.granted(0))), Some((50, 50)));
    assert_eq!((blocks[&0].spent, blocks[&0].headroom, blocks[&0].lease_until), (0, 50, ALIVE));
    let over = SystemOrigin::EscrowBorrow { bound: RuntimeBound::UnpublishedBytes, max: 100, owner: 0, held: 95, need: 6 };
    assert_eq!(system(&view(10, "", &[]), over).unwrap_err(), Refusal::CapacityExceeded,
        "95 held and 6 more exceed 100, and no other owner holds any headroom");
}

#[test]
fn a_system_fold_moves_the_ended_owner_s_spent_to_the_receiver_and_deletes_its_block() {
    let key = key(10, "");
    let mut view = view(10, "", &[]);
    with_parent(&mut view, &key, &BoundRow { max: 10, free: 2, debt: 0, blocks: [(0, 3), (4, 5)].into(), asked: Default::default() });
    with_block(&mut view, &key, 0, &BlockRow { spent: 3, headroom: 0, lease_until: ALIVE, lent_under: 10 });
    with_block(&mut view, &key, 4, &BlockRow { spent: 2, headroom: 3, lease_until: ALIVE, lent_under: 10 });
    let writes = system_writes(&view, SystemOrigin::Fold { from: 4, to: 0, bounds: vec![key.id()] });
    let (parent, blocks) = moved(&writes);
    let parent = parent.expect("the parent moved");
    assert_eq!((parent.free, parent.granted(0), parent.granted(4)), (5, 5, 0), "the headroom went back, what was spent to the receiver");
    assert!(parent.accounts().conserved());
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
    with_parent(&mut view, &key(10, ""), &BoundRow { max: 10, free: 0, debt: 0, blocks: [(0, 4), (7, 6)].into(), asked: Default::default() });
    with_block(&mut view, &key(10, ""), 0, &BlockRow { spent: 4, headroom: 0, lease_until: ALIVE, lent_under: 10 });
    with_block(&mut view, &key(10, ""), 7, &BlockRow { spent: 0, headroom: 6, lease_until: ALIVE, lent_under: 10 });
    let writes = writes(&view, vec![put_seat(b"c", 1)]);
    assert_eq!(deleted(&writes), BTreeSet::from([(bound::bound_blocks_table().table, key(10, "").block_key(7))]));
    let (parent, _) = moved(&writes);
    assert_eq!(parent.expect("the reclaim writes the parent").owners().collect::<Vec<_>>(), vec![0], "a parent lists every block there is");
}
