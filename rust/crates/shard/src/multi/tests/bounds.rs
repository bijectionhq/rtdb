//! An escrowed bound on a declared total across shards (SHARD-v2 R59): a spend within the owner's block is its own write, a spend past
//! it borrows from the parent at home by an `Xact`, a refusal comes only after every other owner's headroom is reclaimed at one cut,
//! and at N = 1 every movement is home's own write. Written unrun; the fixtures follow `placed.rs`, and the counts are guesses where
//! marked.

use rtdb_typed::{
    model::{IndexDef, IndexKind, TableDef, TotalBound},
    submit::{self as adapter, Branch, CapacityDisclosure, Evidence},
};
use rtdb_typed::model::{ColumnDef, ColumnType, Value};
use rtdb_value::labels::ReaderScopeToken;

use super::{executor::{Registry, cross_frames}, expiring::{applied, judged, typed, typed_under}, placed::{anchored, definition, name_in, placed, put, written_at}, *};

/// The scope the bounded fixtures declare cleared (SHARD-v2 R64, `Bound.cleared_reader_scopes = 4`): a spend admitted under it is refused
/// at the bound with the fit/full bit, any other is owed as debt. Fixture guess: any 32 bytes name a scope.
pub(super) const CLEARED: ReaderScopeToken = ReaderScopeToken([7; 32]);

/// The placed table with one bound over its row count: at most `max` rows in all.
pub(super) fn bounded(max: u64) -> TableDef {
    TableDef {
        indexes: vec![IndexDef {
            name: "rows".to_owned(),
            kind: IndexKind::Total {
                group_by: vec!["owner".to_owned()], sums: Vec::new(), keeps_erased: false, overflow: Default::default(),
                on_expire: Default::default(), bound: Some(TotalBound { cleared_reader_scopes: [CLEARED].into(), ..TotalBound::new(String::new(), max, Vec::new()) }),
            },
        }],
        ..definition()
    }
}

/// Home and shard 2, which owns the quarter from `0x80`, reading each other, with the bounded table defined.
pub(super) async fn defined(max: u64) -> (Database, ShardWriter, ShardWriter) { defined_as(bounded(max)).await }

/// The same two shards with `bounded` defined.
pub(super) async fn defined_as(bounded: TableDef) -> (Database, ShardWriter, ShardWriter) {
    defined_on(Database::new(), quarter(0x80), bounded).await
}

async fn defined_on(database: Database, range: PlaceRange, bounded: TableDef) -> (Database, ShardWriter, ShardWriter) {
    database.home.place(vec![range], ShardId(2), 1).await.unwrap();
    let registry = Arc::new(Registry::default());
    let mut home = database.writer(ShardId::HOME, HOME_EPOCH.0).await;
    registry.join(&mut home);
    home.catch_up().await.unwrap();
    let request = typed(&home, 1, Vec::new(), vec![adapter::Mutation::Define(bounded)]);
    assert!(applied(&judged(&mut home, request).await));
    let mut two = database.writer(ShardId(2), 1).await;
    registry.join(&mut two);
    two.catch_up().await.unwrap();
    (database, home, two)
}

pub(super) fn xacts(database: &Database) -> usize {
    cross_frames(database).into_iter().filter(|(_, _, record)| matches!(record, ShardRecord::Xact { .. })).count()
}

/// A put of row `id` at `place` by `writer`, anchored at its owner, under retry key `retry`, admitted under the cleared scope.
pub(super) async fn spend(writer: &mut ShardWriter, retry: u8, place: &[u8], id: &[u8]) -> Evidence {
    spend_as(writer, retry, Some(CLEARED), place, id).await
}

/// The same put admitted under `token`: `None` is the least clearance.
pub(super) async fn spend_as(writer: &mut ShardWriter, retry: u8, token: Option<ReaderScopeToken>, place: &[u8], id: &[u8]) -> Evidence {
    let request = anchored(writer, typed_under(writer, retry, token, Vec::new(), vec![put(place, id)]));
    judged(writer, request).await
}

/// The disclosure a recorded refusal of a total bound gives its cleared caller (SHARD-v2 R65): the selected arm and the contributing
/// mutation indices of the recorded `refusal_site`. `None` for anything that is not such a refusal.
pub(super) fn denial(evidence: &Evidence) -> Option<(Branch, &CapacityDisclosure)> {
    match evidence { Evidence::Refused(refusal) => refusal.bound_denial(), _ => None }
}

#[tokio::test]
async fn linked_escrow_redemption_folds_the_role_debit_and_reservation_at_different_owners() {
    let mut installation = bounded(12);
    installation.expires = true;
    let (database, mut home, mut two) = defined_as(installation).await;
    let (_, _, role_owner) = linked_redemption(&database, &mut home, &mut two, true).await;
    let row_log: Arc<dyn HomeLog> = if role_owner == ShardId::HOME {
        database.own_port(ShardId(2)).await.log()
    } else {
        database.log.clone()
    };
    let nomination = row_log.fired_automatic_expiries(Timestamp::MAX, std::num::NonZeroUsize::MIN, None).await.unwrap();
    let escrow = nomination[0].escrow.as_ref().unwrap();
    let writer = if role_owner == ShardId::HOME { &mut two } else { &mut home };
    assert_eq!(writer.head().meta.shard_placement().owner(escrow.cell).shard, writer.shard());
}

#[tokio::test]
async fn linked_escrow_due_refunds_once_at_the_witnessed_deadline_without_an_xact() {
    use std::sync::atomic::{AtomicI64, Ordering};
    use rtdb_typed::bound;

    let clock = Arc::new(AtomicI64::new(1_000));
    let now = Arc::clone(&clock);
    let witness = Arc::new(move || Timestamp(now.load(Ordering::SeqCst)));
    let log = Arc::new(MemoryHomeLog::witnessed_by(logkeeper_contract::Lsn(1), witness.clone()).with_lower(witness));
    let home = Home::new(log.clone(), rtdb_history::frame_header::FrameCoordinates::default(), HOME_EPOCH, Version(0),
        DbHead::genesis([1; 16]));
    let mut installation = bounded(12);
    installation.expires = true;
    let (database, mut home, mut two) = defined_on(Database::over(home, log), PlaceRange::Cells {
        start: u64::MAX.to_be_bytes(), end: None,
    }, installation).await;
    home = home.with_arming_clock(Arc::new(|| 2_000_000));
    let (role, place, owner) = linked_redemption(&database, &mut home, &mut two, false).await;
    assert_eq!(owner, ShardId::HOME);
    let deadlines = database.log.automatic_expiries();
    assert_eq!(deadlines.len(), 1);
    assert!(deadlines[0].escrow.is_some());
    let deadline = deadlines[0].at_micros;
    let before = xacts(&database);
    clock.store(deadline - 1, Ordering::SeqCst);
    assert!(!home.sweep_row_expiry_page().await.unwrap());
    assert_eq!(database.log.automatic_expiries(), deadlines);

    clock.store(deadline, Ordering::SeqCst);
    home.reopen_row_expiry();
    assert!(home.sweep_row_expiry_page().await.unwrap());
    assert!(!home.sweep_row_expiry_page().await.unwrap());
    assert!(database.log.automatic_expiries().is_empty());
    assert_eq!(xacts(&database), before);
    let parents = home.stored_bound_rows(&bound::bounds_table()).await.unwrap();
    let parent = parents.iter().find(|row| row.key() == role.bound_key().parent_key()).and_then(bound::read_parent).unwrap();
    assert_eq!(parent.external.spent(), 0);
    assert!(parent.accounts().conserved());
    let memory = MemoryBudget::new(1 << 20);
    let key = rtdb_value::place::row_key(&place, b"attempt");
    let events = home.read_point(&placed().table_ref(), &EntityId::Binary(key), Some(&EntityId::Binary(place)), &memory).await.unwrap();
    assert_eq!(events.iter().filter(|event| matches!(event.operation, rtdb_format::event::StoredOperation::Delete)).count(), 1);
}

async fn linked_redemption(
    database: &Database, home: &mut ShardWriter, two: &mut ShardWriter, across: bool,
) -> (adapter::BoundGroup, Vec<u8>, ShardId) {
    use rtdb_typed::{
        bound,
        escrow::{AccountId, Action, Movement, Receipt, Request, reservation_address},
        filter::{Column, Compare, Filter, Predicate, ValidSelect},
        model::TableName,
    };

    let role = TableName::new("app", "role_capacity").unwrap();
    let role_def = TableDef { table: role.clone(), ..bounded(10) };
    let define = typed(home, 2, Vec::new(), vec![adapter::Mutation::Define(role_def)]);
    assert!(applied(&judged(home, define).await));
    two.catch_up().await.unwrap();

    let role = adapter::BoundGroup { table: role, index: "rows".into(), scope: Vec::new() };
    let role_key = role.bound_key();
    let (_, role_owner) = rtdb_tx::typed::placer::place_row(home.head(), &bound::bounds_table().table, &role_key.parent_key()).unwrap();
    let quarter = if across && role_owner == ShardId::HOME { 0x80 } else { 0xC0 };
    let place = name_in(home.head().snapshot().lineage_keys(), quarter);
    let id = b"attempt";
    let reservation = reservation_address(&placed(), &rtdb_value::place::row_key(&place, id));
    let issuer = super::expiring::PRINCIPAL;
    let movement = |action| adapter::Mutation::ExternalEscrow(Movement {
        bound: role.clone(),
        request: Request { account: AccountId { issuer, account: [6; 32] }, generation: 1, action },
    });
    let issue = anchored(home, typed_under(home, 3, Some(CLEARED), Vec::new(), vec![
        movement(Action::Issue { holder: issuer, units: 7 }),
    ]));
    let ShardRequest::Plain(issue_write) = &issue else { unreachable!() };
    let issue_owner = home.head().meta.shard_placement().owner(issue_write.anchor.anchor_cell()).shard;
    assert!(applied(&judged(if issue_owner == ShardId::HOME { &mut *home } else { &mut *two }, issue).await));
    home.catch_up().await.unwrap();
    two.catch_up().await.unwrap();

    let guard = adapter::Guard::Absent { predicate: Predicate {
        table: placed(), places: [place.clone()].into(), families: Default::default(), valid: ValidSelect::All,
        filter: Some(Filter::Compare { column: Column::Id, op: Compare::Eq, value: Value::Id(id.to_vec()) }),
    } };
    let put = super::placed::put_with(&place, id, &[], Some(adapter::Instant::CommitTime { plus_micros: 1_000_000 }));
    let ShardRequest::Plain(redeem) = typed(home, 4, vec![guard], vec![movement(Action::Redeem { reservation, units: 2 }), put])
        else { unreachable!() };
    let (_, submit) = redeem.adapter_submit().unwrap();
    let submit = adapter::Submit {
        alternative: Some(adapter::Alternative {
            condition: adapter::Condition::FitsBound(adapter::FitCondition { bound: group("rows", Vec::new()), additional_bounds: Vec::new() }),
            on_false: Vec::new(),
        }),
        ..submit.clone()
    };
    let visibility = rtdb_value::labels::DecisionVisibility::unrestricted().with_reader_scope_token(Some(CLEARED));
    let request = anchored(home, ShardRequest::Plain(GuardedWrite::adapter_admitted(issuer, submit, visibility)));
    let ShardRequest::Plain(write) = &request else { unreachable!() };
    let coordinator = home.head().meta.shard_placement().owner(write.anchor.anchor_cell()).shard;
    let before = xacts(database);
    let writer = if coordinator == ShardId::HOME { &mut *home } else { &mut *two };
    let evidence = judged(writer, ShardRequest::Plain(write.clone())).await;
    assert!(matches!(evidence, Evidence::Applied { branch: Branch::Primary, escrow: Some(Receipt::Redeemed {
        reservation: charged, units: 2,
    }), .. } if charged == reservation));
    assert_eq!(judged(writer, request).await, evidence);
    assert_eq!(xacts(database) - before, across as usize);
    home.catch_up().await.unwrap();
    two.catch_up().await.unwrap();
    let row_writer = if across && role_owner == ShardId::HOME { &*two } else { &*home };
    assert!(written_at(row_writer, &place, id).await);
    let role_writer = if role_owner == ShardId::HOME { home } else { two };
    let parents = role_writer.stored_bound_rows(&bound::bounds_table()).await.unwrap();
    let parent = parents.iter().find(|row| row.key() == role_key.parent_key()).and_then(bound::read_parent).unwrap();
    assert_eq!(parent.external.spent(), 2);
    (role, place, role_owner)
}

#[tokio::test]
async fn a_spend_past_the_block_borrows_by_xact_with_home_and_a_spend_within_it_is_the_owners_own_write() {
    let (database, _home, mut two) = defined(8).await;
    let far = name_in(two.head().snapshot().lineage_keys(), 0x80);
    assert!(applied(&spend(&mut two, 2, &far, b"r1").await), "the first spend borrows from the parent");
    let borrowed = xacts(&database);
    assert!(borrowed >= 1, "the borrow is an Xact between shard 2 and home, the parent's owner");
    // GUESS: the parent lends half of the 8 free, so shard 2 holds 4 and has spent 1.
    assert!(applied(&spend(&mut two, 3, &far, b"r2").await));
    assert_eq!(xacts(&database), borrowed, "a spend within the block asks nobody");
}

#[tokio::test]
async fn a_refusal_comes_only_after_homes_headroom_is_reclaimed_at_one_cut_and_a_refund_makes_room() {
    let (_database, mut home, mut two) = defined(8).await;
    let keys = two.head().snapshot().lineage_keys().clone();
    let (far, near) = (name_in(&keys, 0x80), name_in(&keys, 0xC0));
    assert!(applied(&spend(&mut home, 2, &near, b"h1").await), "home borrows a block of its own and spends 1 of it");
    for (n, retry) in (3u8..10).enumerate() {
        let id = format!("r{n}");
        assert!(applied(&spend(&mut two, retry, &far, id.as_bytes()).await), "shard 2's spend {n} fits once home's unspent headroom is back");
    }
    assert!(denial(&spend(&mut two, 10, &far, b"over").await).is_some(),
        "1 row at home and 7 at shard 2 hold the whole bound: refused, after the reclaim, as a recorded refusal to its cleared caller");
    let delete = anchored(&two, typed(&two, 11, Vec::new(), vec![adapter::Mutation::Delete { table: placed(), place: far.clone(), id: b"r0".to_vec() }]));
    assert!(applied(&judged(&mut two, delete).await), "a refund is never refused");
    assert!(applied(&spend(&mut two, 12, &far, b"again").await), "the refund made room for one more");
}

#[tokio::test]
async fn at_one_owner_every_movement_is_homes_own_write_and_the_bound_refuses_exactly() {
    let database = Database::new();
    let mut home = database.writer(ShardId::HOME, HOME_EPOCH.0).await;
    let unplaced = TableDef { place_by: None, ..bounded(2) };
    let request = typed(&home, 1, Vec::new(), vec![adapter::Mutation::Define(unplaced)]);
    assert!(applied(&judged(&mut home, request).await));
    for retry in [2u8, 3] {
        assert!(applied(&spend_as(&mut home, retry, Some(CLEARED), b"home", &[retry]).await));
    }
    assert!(denial(&spend_as(&mut home, 4, Some(CLEARED), b"home", b"over").await).is_some());
    assert_eq!(xacts(&database), 0, "N = 1 opens no transaction");
}

/// A drop of a bounded table deletes shard 2's block at shard 2 as it folds the drop, so the table defined anew starts every bound
/// unlent: shard 2's first spend after it borrows again, by an `Xact` with home, instead of spending headroom the dropped table lent.
#[tokio::test]
async fn a_dropped_tables_block_is_deleted_where_it_lies_and_the_table_defined_anew_borrows_afresh() {
    let (database, mut home, mut two) = defined(8).await;
    let far = name_in(two.head().snapshot().lineage_keys(), 0x80);
    assert!(applied(&spend(&mut two, 2, &far, b"r1").await), "the first spend borrows, leaving shard 2 headroom of the old table");
    let borrowed = xacts(&database);
    let drop = adapter::Mutation::DropTable { table: placed(), permit: [4; 32] };
    let request = typed(&home, 3, Vec::new(), vec![drop]);
    assert!(applied(&judged(&mut home, request).await), "the drop deletes the parent and every listed block");
    let request = typed(&home, 4, Vec::new(), vec![adapter::Mutation::Define(bounded(8))]);
    assert!(applied(&judged(&mut home, request).await));
    // GUESS: shard 2 folds both globals before its next decision, as its grant carries them.
    assert!(applied(&spend(&mut two, 5, &far, b"r2").await));
    assert_eq!(xacts(&database), borrowed + 1, "the old headroom is gone: shard 2 borrows from the new parent");
}

/// Fills the bound of 2 rows, one at home and one at shard 2, so the next spend is past every owner's headroom after a reclaim across
/// both owners at one cut. Returns shard 2's far place.
async fn full(home: &mut ShardWriter, two: &mut ShardWriter) -> Vec<u8> {
    let keys = two.head().snapshot().lineage_keys().clone();
    let (far, near) = (name_in(&keys, 0x80), name_in(&keys, 0xC0));
    assert!(applied(&spend(home, 2, &near, b"h1").await));
    assert!(applied(&spend(two, 3, &far, b"r1").await));
    far
}

/// SHARD-v2 R64: the admitted reader-scope token rides in the request to the owner that decides it, and is judged there against the bound's
/// cleared set. Cleared, a spend past the bound is refused and the refusal is a recorded receipt that discloses the selected arm and the
/// contributing mutation indices (R65); a forged scope the bound never declared, or none at all, is the least clearance: owed as debt, never
/// refused on fit and never disclosed.
#[tokio::test]
async fn a_token_is_carried_to_a_remote_owner_and_absence_or_a_forged_token_is_the_least_clearance() {
    let (_database, mut home, mut two) = defined(2).await;
    let far = full(&mut home, &mut two).await;

    let (branch, disclosure) = denial(&spend(&mut two, 4, &far, b"over").await).map(|(branch, disclosure)| (branch, disclosure.clone()))
        .expect("the cleared token reached the owner that decided: the refusal is recorded and disclosed");
    assert_eq!(branch, Branch::Primary, "the selected arm of the recorded refusal site");
    assert_eq!(disclosure.contributors.mutations, [0u32].into(), "the one put is the contributing mutation");
    assert!(disclosure.full, "no owner holds any room: the bound is full");

    let forged = spend_as(&mut two, 5, Some(ReaderScopeToken([9; 32])), &far, b"forged").await;
    assert!(applied(&forged), "a token the bound never declared is the least clearance: owed as debt, never refused on fit");
    let absent = spend_as(&mut two, 6, None, &far, b"absent").await;
    assert!(applied(&absent), "no token is the least clearance");
    assert!(denial(&forged).is_none() && denial(&absent).is_none(), "the least clearance is shown no fit verdict");
}

/// A retry of the refused spend, with its key and the token it was admitted under, answers the recorded refusal again: the admitted token
/// is part of the request the receipt binds, so a retry that drops or changes it is another request and does not read the cleared
/// caller's receipt.
#[tokio::test]
async fn a_retry_keeps_the_admitted_token_and_one_without_it_never_reads_the_receipt() {
    let (_database, mut home, mut two) = defined(2).await;
    let far = full(&mut home, &mut two).await;
    let first = spend(&mut two, 4, &far, b"over").await;
    assert!(denial(&first).is_some());

    assert_eq!(spend(&mut two, 4, &far, b"over").await, first, "a retry with the same token answers the same recorded refusal");

    for token in [None, Some(ReaderScopeToken([9; 32]))] {
        let retry = anchored(&two, typed_under(&two, 4, token, Vec::new(), vec![put(&far, b"over")]));
        assert!(two.run(std::slice::from_ref(&retry)).await.remove(0).is_err(), "a retry that drops or swaps the token is a different request under the key");
    }
}

/// SHARD-v2 R65: a refusal of a total bound whose contributors lie at two owners lands as the refusal-only receipt share of the owner of its
/// anchor, with no mutation effect at any owner, and only the cleared caller is shown it. Fixtures are guesses (unrun): one row at home and
/// one at shard 2 fill the bound, and shard 2 coordinates the refused spend, so home is the other owner its reclaim reads.
#[tokio::test]
async fn a_refusal_receipt_lands_across_two_owners_with_no_effect_and_is_shown_only_to_cleared_callers() {
    let (database, mut home, mut two) = defined(2).await;
    let far = full(&mut home, &mut two).await;
    let before = xacts(&database);

    let refused = spend(&mut two, 4, &far, b"over").await;
    assert!(denial(&refused).is_some(), "the cleared caller is shown the refusal");
    assert!(xacts(&database) > before, "the refusal landed as a transaction across the owners its reclaim read, its share the receipt alone");
    assert!(!written_at(&two, &far, b"over").await && !written_at(&home, &far, b"over").await, "no mutation of the refused batch landed at any owner");

    let uncleared = spend_as(&mut two, 5, None, &far, b"over2").await;
    assert!(denial(&uncleared).is_none(), "a caller that is not cleared is shown no refusal of the bound");
}

/// SHARD-v2 R65: a refused spend whose mutations lie at two owners names its first crossing by merging both owners' signed effects by
/// the mutations' original submitted ordinals at the one cut it was decided over, and the receipt keeps that pair across a retry. Written
/// unrun; fixtures are guesses: of a bound of 4, one row at home and one at shard 2 leave a room of 2, and three mutations (far, near,
/// far) put 1, 1, then 1 more at the two owners, so only the third, at shard 2, crosses.
#[tokio::test]
async fn the_first_crossing_merges_both_owners_effects_by_submitted_ordinal_and_replays_with_the_receipt() {
    let (_database, mut home, mut two) = defined(4).await;
    let far = full(&mut home, &mut two).await;
    let near = name_in(two.head().snapshot().lineage_keys(), 0xC0);
    let ops = || vec![put(&far, b"a"), put(&near, b"b"), put(&far, b"c")];
    let request = |writer: &ShardWriter| anchored(writer, typed_under(writer, 4, Some(CLEARED), Vec::new(), ops()));

    let first = request(&two);
    let refused = judged(&mut two, first).await;
    let (_, disclosure) = denial(&refused).expect("the cleared caller is shown the refusal");
    assert_eq!(disclosure.first_crossing, Some(adapter::BoundCrossing { mutation_index: 2, headroom: 2 }),
        "the prefixes 1, 2, 3 against the group's room of 2 cross at the third submitted mutation, whichever owner each lies at");
    assert_eq!(disclosure.contributors.mutations, [0u32, 1, 2].into(), "every owner's mutations contribute to the refused spend");

    let retry = request(&two);
    assert_eq!(judged(&mut two, retry).await, refused, "a retry reads the receipt with the crossing the decision recorded");
    let uncleared = spend_as(&mut two, 5, None, &far, b"over").await;
    assert!(denial(&uncleared).is_none(), "the crossing is shown to cleared callers only");
}

/// Another scope the grouped fixtures clear for their second group. Fixture guess: any 32 bytes name a scope.
const OTHER: ReaderScopeToken = ReaderScopeToken([8; 32]);

/// The placed table whose bound is per `owner` group and whose clearance is the group's own (SHARD-v2 R64, non-key clearance,
/// `Bound.cleared_reader_scope_column = 5`): the bound's key is the `owner` value alone, and the declared Binary column `scopes`, outside
/// both grouping keys, holds each committed row's concatenated 32-byte tokens. A group is cleared for a token only when it has a live
/// committed row and every one of them lists the token; a pending write never clears itself. A group holds at most `max` rows.
fn grouped(max: u64) -> TableDef {
    let mut def = bounded(max);
    def.columns.push(ColumnDef { name: "scopes".to_owned(), ty: ColumnType::Binary, nullable: true, backfill: None });
    let IndexKind::Total { bound, .. } = &mut def.indexes[0].kind else { unreachable!("bounded declares a total") };
    *bound = Some(TotalBound {
        cleared_reader_scope_column: Some("scopes".to_owned()), ..TotalBound::new(String::new(), max, vec!["owner".to_owned()])
    });
    def
}

/// A put of the row `id` at `place` into the group `owner`, its clearance column listing `tokens` (`None`: no clearance value).
fn put_group(place: &[u8], id: &[u8], owner: &str, tokens: Option<&[ReaderScopeToken]>) -> adapter::Mutation {
    let mut columns: std::collections::BTreeMap<String, adapter::Term> =
        [("owner".to_owned(), adapter::Term::Value(Value::Utf8(owner.to_owned())))].into();
    if let Some(tokens) = tokens {
        columns.insert("scopes".to_owned(), adapter::Term::Value(Value::Binary(tokens.iter().flat_map(|token| token.0).collect())));
    }
    adapter::Mutation::Put {
        table: placed(),
        row: adapter::PutRow { id: id.to_vec(), place: place.to_vec(), units: Default::default(), valid_from: None, valid_to: None, expires: None, columns },
    }
}

/// `ops`, anchored at their owner and admitted under `token`.
fn under(writer: &ShardWriter, retry: u8, token: Option<ReaderScopeToken>, ops: Vec<adapter::Mutation>) -> ShardRequest {
    anchored(writer, typed_under(writer, retry, token, Vec::new(), ops))
}

/// Decides the request `build` makes against `writer` and answers its evidence.
async fn decide(writer: &mut ShardWriter, build: impl FnOnce(&ShardWriter) -> ShardRequest) -> Evidence {
    let request = build(writer);
    judged(writer, request).await
}

/// SHARD-v2 R64 (non-key clearance): a group's clearance is its own, read from its committed rows at every owner. Two groups at their bound
/// of 2 each have a committed row on both sides of the split, group `a` clearing `CLEARED` and group `b` clearing `OTHER`; one request spends
/// both across the split. Under `CLEARED` the overflow of `a` is refused and disclosed, naming `a`'s key, and that of `b` is owed as debt;
/// under `OTHER` the groups swap; a token neither group lists is refused nowhere, and the spend's own `scopes` value clears nothing. Written
/// unrun; fixtures are guesses.
#[tokio::test]
async fn a_groups_clearance_is_its_own_on_both_sides_of_a_split() {
    let (_database, _home, mut two) = defined_as(grouped(2)).await;
    let keys = two.head().snapshot().lineage_keys().clone();
    let (far, near) = (name_in(&keys, 0x80), name_in(&keys, 0xC0));

    let fill = under(&two, 2, None, vec![
        put_group(&far, b"a1", "a", Some(&[CLEARED])), put_group(&near, b"a2", "a", Some(&[CLEARED])),
        put_group(&far, b"b1", "b", Some(&[OTHER])), put_group(&near, b"b2", "b", Some(&[OTHER])),
    ]);
    assert!(applied(&judged(&mut two, fill).await), "each group fills its bound of 2, a row of it at each owner");

    let overflow = |writer: &ShardWriter| under(writer, 3, Some(CLEARED), vec![
        put_group(&near, b"n3", "b", Some(&[CLEARED])), put_group(&far, b"f3", "a", None),
    ]);
    let request = overflow(&two);
    let first = judged(&mut two, request).await;
    let (_, disclosure) = denial(&first).expect("both owners' rows of group a list the token: its overflow is refused and disclosed");
    assert_eq!(disclosure.scope, vec![Value::Utf8("a".to_owned())], "the refusal names the group the token clears, never the one it does not");

    let request = under(&two, 4, Some(CLEARED), vec![put_group(&near, b"n4", "b", Some(&[CLEARED])), put_group(&far, b"f4", "b", Some(&[CLEARED]))]);
    let owed = judged(&mut two, request).await;
    assert!(applied(&owed), "the token does not clear group b, whatever the spend's own clearance value says: its overflow is owed as debt");

    let request = under(&two, 5, Some(OTHER), vec![put_group(&near, b"n5", "a", None), put_group(&far, b"f5", "b", None)]);
    let second = judged(&mut two, request).await;
    let (_, disclosure) = denial(&second).expect("the other token clears group b");
    assert_eq!(disclosure.scope, vec![Value::Utf8("b".to_owned())]);

    let request = under(&two, 6, Some(ReaderScopeToken([9; 32])), vec![put_group(&near, b"n6", "a", None), put_group(&far, b"f6", "b", None)]);
    let none = judged(&mut two, request).await;
    assert!(applied(&none) && denial(&none).is_none(), "a token no group lists is the least clearance at every owner");

    let retry = overflow(&two);
    assert_eq!(judged(&mut two, retry).await, first, "a retry under the admitted token reads the recorded refusal of the group it was decided for");
}

/// SHARD-v2 R64 (non-key clearance): the clearance of a group split across owners is judged on every owner's committed rows of it at the one
/// ordered predecessor. Group `c` has a row listing `CLEARED` at shard 2 and one listing only `OTHER` at home; shard 2's own rows alone would
/// clear it for `CLEARED`, but home's row is evidence that it is not, so the overflow at shard 2 is owed as debt under either token. Group
/// `d`, whose rows at both owners list both tokens, is refused under either. Written unrun; fixtures are guesses.
#[tokio::test]
async fn a_split_groups_clearance_needs_every_owners_rows_at_one_cut() {
    let (_database, _home, mut two) = defined_as(grouped(2)).await;
    let keys = two.head().snapshot().lineage_keys().clone();
    let (far, near) = (name_in(&keys, 0x80), name_in(&keys, 0xC0));
    let fill = under(&two, 2, None, vec![
        put_group(&far, b"c1", "c", Some(&[CLEARED])), put_group(&near, b"c2", "c", Some(&[OTHER])),
        put_group(&far, b"d1", "d", Some(&[CLEARED, OTHER])), put_group(&near, b"d2", "d", Some(&[OTHER, CLEARED])),
    ]);
    assert!(applied(&judged(&mut two, fill).await));

    for (retry, token) in [(3u8, CLEARED), (4, OTHER)] {
        let spend = under(&two, retry, Some(token), vec![put_group(&far, &[b'c', retry], "c", Some(&[token]))]);
        let owed = judged(&mut two, spend).await;
        assert!(applied(&owed) && denial(&owed).is_none(),
            "one owner's row of group c does not list the token: the group is not cleared, so its overflow at shard 2 is debt");
    }
    for (retry, token) in [(5u8, CLEARED), (6, OTHER)] {
        let spend = under(&two, retry, Some(token), vec![put_group(&far, &[b'd', retry], "d", None)]);
        let refused = judged(&mut two, spend).await;
        let (_, disclosure) = denial(&refused).expect("every owner's row of group d lists the token: the overflow is refused");
        assert_eq!(disclosure.scope, vec![Value::Utf8("d".to_owned())]);
    }
}

/// SHARD-v2 R59 (zero maximum): a bound of 0 is legal. Across the split, a cleared spend of one row at each owner crosses at the first
/// submitted mutation with zero headroom and is refused as the recorded receipt, which a retry under the same admitted token reads again;
/// the same debit uncleared commits, owed as debt. Written unrun; fixtures are guesses.
#[tokio::test]
async fn a_zero_maximum_refuses_a_cleared_split_spend_at_zero_headroom_and_owes_the_uncleared_one() {
    let (_database, _home, mut two) = defined(0).await;
    let keys = two.head().snapshot().lineage_keys().clone();
    let (far, near) = (name_in(&keys, 0x80), name_in(&keys, 0xC0));
    let request = |writer: &ShardWriter, retry: u8, token| under(writer, retry, token, vec![put(&far, b"z1"), put(&near, b"z2")]);

    let refused = decide(&mut two, |two| request(two, 2, Some(CLEARED))).await;
    let (branch, disclosure) = denial(&refused).expect("the cleared caller is shown the refusal of the zero bound");
    assert_eq!(branch, Branch::Primary);
    assert_eq!(disclosure.first_crossing, Some(adapter::BoundCrossing { mutation_index: 0, headroom: 0 }),
        "the very first submitted mutation crosses a bound of 0, at zero headroom");
    assert_eq!(disclosure.contributors.mutations, [0u32, 1].into(), "both owners' puts contribute");
    assert!(disclosure.full, "a bound of 0 has no room for any spend");
    assert_eq!(decide(&mut two, |two| request(two, 2, Some(CLEARED))).await, refused, "a retry under the admitted token reads the same receipt");
    assert!(!written_at(&two, &far, b"z1").await, "the refused spend landed nowhere");

    let owed = decide(&mut two, |two| request(two, 3, None)).await;
    assert!(applied(&owed) && denial(&owed).is_none(), "the same debit uncleared commits as debt, never refused on fit");
}

/// SHARD-v2 R65: the prefix rule across owners. Of a bound of 4, a row at home and one at shard 2 leave a room of 2. Puts at shard 2, home
/// and shard 2 again cross at the third submitted mutation, so the later refund at home, which would bring the net back to 2, does not
/// save the batch: the receipt names the crossing and a retry reads it. The same mutations with the refund submitted first never cross,
/// so they commit: the order is the submitted one, whichever owner each lies at. Written unrun; fixtures are guesses.
#[tokio::test]
async fn a_prefix_crossing_is_refused_even_when_a_later_refund_at_another_owner_brings_the_net_below_headroom() {
    let (_database, mut home, mut two) = defined(4).await;
    let far = full(&mut home, &mut two).await;
    let near = name_in(two.head().snapshot().lineage_keys(), 0xC0);
    let refund = || adapter::Mutation::Delete { table: placed(), place: near.clone(), id: b"h1".to_vec() };

    let late = || vec![put(&far, b"a"), put(&near, b"b"), put(&far, b"c"), refund()];
    let refused = decide(&mut two, |two| under(two, 4, Some(CLEARED), late())).await;
    let (_, disclosure) = denial(&refused).expect("the third submitted mutation crosses before the refund");
    assert_eq!(disclosure.first_crossing, Some(adapter::BoundCrossing { mutation_index: 2, headroom: 2 }));
    assert_eq!(decide(&mut two, |two| under(two, 4, Some(CLEARED), late())).await, refused, "the receipt keeps the crossing across a retry");
    assert!(written_at(&home, &near, b"h1").await, "the refund of the refused batch landed nowhere");

    let early = vec![refund(), put(&far, b"a"), put(&near, b"b"), put(&far, b"c")];
    let committed = decide(&mut two, |two| under(two, 5, Some(CLEARED), early)).await;
    assert!(applied(&committed), "with the refund first, every prefix fits the room of 2: the cross-owner refund funds the spends");
    home.catch_up().await.unwrap();
    assert!(!written_at(&home, &near, b"h1").await && written_at(&two, &far, b"c").await);
}

/// The placed table with two bounds over its row count, both cleared for `CLEARED`: `rows`, at most `rows` in all, and `per_owner`, at most
/// `per_owner` rows in each `owner` group.
fn two_bounds(rows: u64, per_owner: u64) -> TableDef {
    let mut def = bounded(rows);
    def.indexes.push(IndexDef {
        name: "per_owner".to_owned(),
        kind: IndexKind::Total {
            group_by: vec!["owner".to_owned()], sums: Vec::new(), keeps_erased: false, overflow: Default::default(),
            on_expire: Default::default(),
            bound: Some(TotalBound { cleared_reader_scopes: [CLEARED].into(), ..TotalBound::new(String::new(), per_owner, vec!["owner".to_owned()]) }),
        },
    });
    def
}

fn group(index: &str, scope: Vec<Value>) -> adapter::BoundGroup { adapter::BoundGroup { table: placed(), index: index.to_owned(), scope } }

/// `ops` under a fit condition on `targets`, choosing `on_false` when any target denies them, admitted under `CLEARED`.
fn fitted(writer: &ShardWriter, retry: u8, ops: Vec<adapter::Mutation>, targets: Vec<adapter::BoundGroup>, on_false: Vec<adapter::Mutation>) -> ShardRequest {
    let mut targets = targets.into_iter();
    let condition = adapter::FitCondition { bound: targets.next().expect("a fit names a target"), additional_bounds: targets.collect() };
    let ShardRequest::Plain(plain) = typed(writer, retry, Vec::new(), ops) else { unreachable!("typed builds a plain request") };
    let (principal, submit) = plain.adapter_submit().map(|(principal, submit)| (*principal, submit.clone())).expect("a typed submission");
    let submit = adapter::Submit { alternative: Some(adapter::Alternative { condition: adapter::Condition::FitsBound(condition), on_false }), ..submit };
    let visibility = rtdb_value::labels::DecisionVisibility::unrestricted().with_reader_scope_token(Some(CLEARED));
    anchored(writer, ShardRequest::Plain(GuardedWrite::adapter_admitted(principal, submit, visibility)))
}

/// The selected arm and the failed fit targets an applied answer recorded.
fn fit_outcome(evidence: &Evidence) -> Option<(Branch, Vec<adapter::BoundGroup>)> {
    match evidence { Evidence::Applied { branch, fit_denials, .. } => Some((*branch, fit_denials.clone())), _ => None }
}

/// SHARD-v2 R59 (multi-bound fit): a fit condition over several bounds judges every target at the one ordered cut across the owners. A
/// primary arm with a put at each owner fits `rows` and the group `b` but not the group `a`, which is full at shard 2: the denial arm is
/// chosen and the receipt records exactly the failed target. An effect-free denial lands its receipt alone; one with an effect settles that
/// effect alone, never the primary's; a retry of either reads the shared denial receipt with its failed targets. Written unrun; fixtures are
/// guesses.
#[tokio::test]
async fn a_multi_bound_fit_denial_records_its_failed_targets_and_replays_across_owners() {
    let (_database, mut home, mut two) = defined_as(two_bounds(8, 1)).await;
    let keys = two.head().snapshot().lineage_keys().clone();
    let (far, near) = (name_in(&keys, 0x80), name_in(&keys, 0xC0));
    let fill = under(&two, 2, Some(CLEARED), vec![put_group(&far, b"a1", "a", None)]);
    assert!(applied(&judged(&mut two, fill).await), "group a is at its bound of 1");

    let failed = || group("per_owner", vec![Value::Utf8("a".to_owned())]);
    let targets = || vec![group("rows", Vec::new()), group("per_owner", vec![Value::Utf8("b".to_owned())]), failed()];
    let primary = || vec![put_group(&near, b"b1", "b", None), put_group(&far, b"a2", "a", None)];

    let request = |writer: &ShardWriter| fitted(writer, 3, primary(), targets(), Vec::new());
    let silent = decide(&mut two, request).await;
    assert_eq!(fit_outcome(&silent), Some((Branch::Alternative, vec![failed()])),
        "the effect-free denial records only the target that failed, in request order");
    assert_eq!(decide(&mut two, request).await, silent, "a retry reads the shared denial receipt");

    let request = |writer: &ShardWriter| fitted(writer, 4, primary(), targets(), vec![put_group(&near, b"c1", "c", None)]);
    let chosen = decide(&mut two, request).await;
    assert_eq!(fit_outcome(&chosen), Some((Branch::Alternative, vec![failed()])));
    assert_eq!(decide(&mut two, request).await, chosen, "the retry reads the same denial and its failed targets");
    home.catch_up().await.unwrap();
    two.catch_up().await.unwrap();
    assert!(written_at(&home, &near, b"c1").await, "the chosen arm's effect settled");
    assert!(!written_at(&home, &near, b"b1").await && !written_at(&two, &far, b"a2").await, "no primary effect settled at either owner");

    let fits = decide(&mut two, |two| fitted(two, 5, vec![put_group(&near, b"b2", "b", None)], targets()[..2].to_vec(), Vec::new())).await;
    assert_eq!(fit_outcome(&fits), Some((Branch::Primary, Vec::new())), "every target fits: the primary arm, no failed target");
}

/// SHARD-v2 R65 (multi-bound denial): a refused batch crossing two cleared bounds at once, its puts at both owners, names the earliest
/// crossing, and the one refusal-only receipt replays it. Of `rows` 3 and `per_owner` 1 with group `a` full: the first put (group `a`, at
/// shard 2) crosses `per_owner` and the third crosses `rows`, so the receipt names `per_owner` at mutation 0. Written unrun; fixtures are
/// guesses.
#[tokio::test]
async fn a_batch_crossing_two_bounds_across_owners_names_the_earliest_crossing_and_replays_it() {
    let (_database, _home, mut two) = defined_as(two_bounds(3, 1)).await;
    let keys = two.head().snapshot().lineage_keys().clone();
    let (far, near) = (name_in(&keys, 0x80), name_in(&keys, 0xC0));
    assert!(applied(&decide(&mut two, |two| under(two, 2, Some(CLEARED), vec![put_group(&far, b"a1", "a", None)])).await));

    let ops = || vec![put_group(&far, b"a2", "a", None), put_group(&near, b"b1", "b", None), put_group(&near, b"c1", "c", None)];
    let refused = decide(&mut two, |two| under(two, 3, Some(CLEARED), ops())).await;
    let (_, disclosure) = denial(&refused).expect("both bounds are cleared: the batch is refused and disclosed");
    assert_eq!((disclosure.index.as_str(), disclosure.scope.clone()), ("per_owner", vec![Value::Utf8("a".to_owned())]),
        "the earliest crossing wins across the bounds");
    assert_eq!(disclosure.first_crossing, Some(adapter::BoundCrossing { mutation_index: 0, headroom: 0 }));
    assert_eq!(decide(&mut two, |two| under(two, 3, Some(CLEARED), ops())).await, refused, "the shared refusal-only receipt replays");
    assert!(!written_at(&two, &far, b"a2").await);
}

/// Stages `part` as the part `name` at its owner `writer`, addressed by the cell of the row `row` at `place`, admitted under `CLEARED`
/// (SHARD-v2 R64: a stage commits its admitted token with the part, and the owner's grant accepts only a token some held part carries).
async fn stage_cleared(
    writer: &mut ShardWriter, ground: &rtdb_writer::publication::StagingGround, id: &rtdb_tx::publication::PublicationId,
    place: &[u8], row: &[u8], name: u8, part: rtdb_tx::publication::Part,
) {
    use rtdb_tx::publication::{PartCell, PartKey};
    let key = PartKey { cell: PartCell::at(super::staged::cell_of(writer, place, row)), name: vec![name] };
    let part = part.with_reader_scope_token(Some(CLEARED));
    let root = writer.head().meta.staging_root().clone();
    let (_, edit) = ground.directory().stage(&root, id, key, None, part, ground.limit, None).await.unwrap();
    ground.pages.finish().await.unwrap();
    writer.commit_staging_edit(edit.expect("a new part edits the root"), None).await.unwrap();
}

/// SHARD-v2 R59 (staged Publish fit across owners, wr-clearance): a fit-conditioned Publish whose parts lie at two owners is judged at
/// the one ordered cut over every target, as the plain Xact is. The declaration, the primary arm's put and the denial arm's put are
/// staged at home, and the primary arm's put of the full group `a` at shard 2. The publication commits as one `Xact`, the denial arm is
/// chosen, the receipt records exactly the failed target, only the denial arm settles (at home) and neither primary effect does, both
/// staging roots are released at the one grant, and a retry of the same publication reads the shared denial receipt. Written unrun;
/// fixtures are guesses (the staged helpers are `staged.rs`'s, and a part's token is `CLEARED`).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_staged_publish_fit_across_owners_is_judged_at_one_cut_and_only_the_chosen_arm_settles() {
    use rtdb_fold_persisted::history::StagingRoot;
    use rtdb_tx::publication::Part;
    use rtdb_writer::publication::manifest_across;

    let (database, mut home, mut two) = defined_as(two_bounds(8, 1)).await;
    let keys = two.head().snapshot().lineage_keys().clone();
    let (far, near) = (name_in(&keys, 0x80), name_in(&keys, 0xC0));
    let fill = under(&two, 2, Some(CLEARED), vec![put_group(&far, b"a1", "a", None)]);
    assert!(applied(&judged(&mut two, fill).await), "group a is at its bound of 1");

    let failed = group("per_owner", vec![Value::Utf8("a".to_owned())]);
    let condition = adapter::Condition::FitsBound(adapter::FitCondition {
        bound: group("rows", Vec::new()), additional_bounds: vec![group("per_owner", vec![Value::Utf8("b".to_owned())]), failed.clone()],
    });
    let (ground, id) = (super::staged::ground(), super::staged::publication(&home));
    let at_home = Part::fragment(
        Vec::new(), vec![put_group(&near, b"b1", "b", None)], Some(condition), vec![put_group(&near, b"c1", "c", None)],
    ).unwrap();
    stage_cleared(&mut home, &ground, &id, &near, b"b1", 1, at_home).await;
    let at_two = Part::fragment(Vec::new(), vec![put_group(&far, b"a2", "a", None)], None, Vec::new()).unwrap();
    stage_cleared(&mut two, &ground, &id, &far, b"a2", 2, at_two).await;

    let held = super::staged::holdings(&ground, &id, &[(ShardId::HOME, &home), (ShardId(2), &two)]).await;
    let manifest = manifest_across(&held).unwrap().expect("both owners hold parts");
    let visibility = rtdb_value::labels::DecisionVisibility::unrestricted().with_reader_scope_token(Some(CLEARED));
    let request = ground.directory().prepare_publish_across(&held, &id, manifest, None, None, visibility, home.head().snapshot()).await.unwrap();

    let receipt = home.run(&[ShardRequest::Plain(request.clone())]).await.remove(0).expect("the denial arm commits");
    let evidence = receipt.adapter.clone().expect("a publication answers its adapter evidence");
    assert_eq!(fit_outcome(&evidence), Some((Branch::Alternative, vec![failed])), "the record names only the target that failed");
    let v = super::executor::first_xact(&database);
    assert_eq!(receipt.basis.position(), v, "one Xact decides both owners' parts at the one cut");

    home.catch_up().await.unwrap();
    two.catch_up().await.unwrap();
    assert!(written_at(&home, &near, b"c1").await, "the chosen arm's put settled");
    assert!(!written_at(&home, &near, b"b1").await && !written_at(&two, &far, b"a2").await, "no primary effect settled at either owner");
    assert_eq!(home.head().meta.staging_root(), &StagingRoot::EMPTY, "home released its part at the grant");
    assert_eq!(two.head().meta.staging_root(), &StagingRoot::EMPTY, "shard 2 released its part at the grant");

    let again = home.run(&[ShardRequest::Plain(request)]).await.remove(0).expect("the retry reads the shared receipt");
    assert_eq!(again.adapter, Some(evidence), "a retry of the publication reads the same denial and its failed target");
}
