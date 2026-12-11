//! An escrowed bound on a declared total across shards (SHARD-v2 R59): a spend within the owner's block is its own write, a spend past
//! it borrows from the parent at home by an `Xact`, a refusal comes only after every other owner's headroom is reclaimed at one cut,
//! and at N = 1 every movement is home's own write. Written unrun; the fixtures follow `placed.rs`, and the counts are guesses where
//! marked.

use rtdb_typed::{
    model::{IndexDef, IndexKind, TableDef, TotalBound},
    submit::{self as adapter, Branch, CapacityDisclosure, Evidence},
};
use rtdb_typed::model::{ColumnType, Value};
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
    let database = Database::new();
    database.home.place(vec![quarter(0x80)], ShardId(2), 1).await.unwrap();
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

/// The placed table whose bound is per group (SHARD-v2 R64, `Bound.cleared_reader_scope_column = 5`): the `owner` column holds each group's
/// concatenated 32-byte tokens, and a group holds at most `max` rows.
fn grouped(max: u64) -> TableDef {
    let mut def = bounded(max);
    def.columns[0].ty = ColumnType::Binary;
    let IndexKind::Total { bound, .. } = &mut def.indexes[0].kind else { unreachable!("bounded declares a total") };
    *bound = Some(TotalBound {
        cleared_reader_scope_column: Some("owner".to_owned()), ..TotalBound::new(String::new(), max, vec!["owner".to_owned()])
    });
    def
}

/// A put of the row `id` at `place` into the group named by `tokens`.
fn put_group(place: &[u8], id: &[u8], tokens: &ReaderScopeToken) -> adapter::Mutation {
    adapter::Mutation::Put {
        table: placed(),
        row: adapter::PutRow {
            id: id.to_vec(), place: place.to_vec(), units: Default::default(), valid_from: None, valid_to: None, expires: None,
            columns: [("owner".to_owned(), adapter::Term::Value(Value::Binary(tokens.0.to_vec())))].into(),
        },
    }
}

/// SHARD-v2 R64: a group's clearance is its own, kept with the request to every owner it reaches. Two groups, each at its bound of 1 row at
/// shard 2, clear opposite tokens; one request spends both across the split, home's side and shard 2's. Under the first group's token the
/// spend of the first group is refused and disclosed, naming that group, and the spend of the second is owed as debt; under the other
/// token the groups swap; a token neither group lists is refused nowhere. Written unrun; fixtures are guesses.
#[tokio::test]
async fn a_groups_clearance_is_its_own_on_both_sides_of_a_split() {
    let (_database, _home, mut two) = defined_as(grouped(1)).await;
    let keys = two.head().snapshot().lineage_keys().clone();
    let (far, near) = (name_in(&keys, 0x80), name_in(&keys, 0xC0));
    let under = |writer: &ShardWriter, retry: u8, token: Option<ReaderScopeToken>, ops| anchored(writer, typed_under(writer, retry, token, Vec::new(), ops));

    let fill = under(&two, 2, Some(CLEARED), vec![put_group(&far, b"a1", &CLEARED), put_group(&far, b"a2", &OTHER)]);
    assert!(applied(&judged(&mut two, fill).await), "each group fits its bound of 1");

    let overflow = |writer: &ShardWriter| under(writer, 3, Some(CLEARED), vec![put_group(&near, b"n2", &OTHER), put_group(&far, b"f1", &CLEARED)]);
    let request = overflow(&two);
    let first = judged(&mut two, request).await;
    let (_, disclosure) = denial(&first).expect("the token clears the first group: its overflow at shard 2 is refused and disclosed");
    assert_eq!(disclosure.scope, vec![Value::Binary(CLEARED.0.to_vec())], "the refusal names the group the token clears, never the one it does not");

    let request = under(&two, 4, Some(CLEARED), vec![put_group(&near, b"n2", &OTHER), put_group(&far, b"f2", &OTHER)]);
    let owed = judged(&mut two, request).await;
    assert!(applied(&owed), "the same token does not clear the second group, on either side of the split: its overflow is owed as debt");

    let request = under(&two, 5, Some(OTHER), vec![put_group(&near, b"n3", &CLEARED), put_group(&far, b"f3", &OTHER)]);
    let second = judged(&mut two, request).await;
    let (_, disclosure) = denial(&second).expect("the other token clears the second group");
    assert_eq!(disclosure.scope, vec![Value::Binary(OTHER.0.to_vec())]);

    let request = under(&two, 6, Some(ReaderScopeToken([9; 32])), vec![put_group(&near, b"n4", &CLEARED), put_group(&far, b"f4", &OTHER)]);
    let none = judged(&mut two, request).await;
    assert!(applied(&none) && denial(&none).is_none(), "a token no group lists is the least clearance at every owner");

    let retry = overflow(&two);
    assert_eq!(judged(&mut two, retry).await, first, "a retry under the admitted token reads the recorded refusal of the group it was decided for");
}
