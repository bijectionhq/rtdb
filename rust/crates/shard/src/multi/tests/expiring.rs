//! An expired row is absent to a shard's typed decisions (R11 on SHARD-v2 §6): a typed submission is decided on the
//! shard's speculative head at the version and the time its grant assigned, through `SubmitJudge::judge_at`, and the
//! judge reads every stored row only through its view at that time. Typed submissions are home's work (a shard other
//! than home refuses one `Moved`, and a cross-shard transaction holds only plain rows), so these write on home's
//! shard writer, which decides as every shard does.

use rtdb_typed::{submit::{self as adapter, Evidence, Guard, Instant, Refusal}, filter::{Column, Compare, Filter, Predicate, ValidSelect}, model::{ColumnDef, ColumnType, TableDef, TableName, Value}};

use super::*;

pub(super) const PRINCIPAL: [u8; 32] = [4; 32];

pub(super) fn lasting() -> TableName { TableName::new("app", "lasting").unwrap() }

/// A table with a row lifetime: its rows may carry an `_expires`.
pub(super) fn lasting_definition() -> TableDef {
    TableDef {
        table: lasting(),
        columns: vec![ColumnDef { name: "owner".to_owned(), ty: ColumnType::Utf8, nullable: true, backfill: None }],
        indexes: Vec::new(),
        valid_time: false,
        expires: true,
        place_by: None,
    }
}

/// A put of the row `id` owned by `owner`, expiring at `expires`.
pub(super) fn put_lasting(id: &[u8], owner: &str, expires: Option<Instant>) -> adapter::Mutation {
    adapter::Mutation::Put {
        table: lasting(),
        row: adapter::PutRow {
            bound_debits: Default::default(),
            id: id.to_vec(),
            place: b"home".to_vec(),
            units: Default::default(),
            valid_from: None,
            valid_to: None,
            expires,
            columns: [("owner".to_owned(), adapter::Term::Value(Value::Utf8(owner.to_owned())))].into(),
        },
    }
}

/// The guard that no live row of `lasting` is owned by `owner`.
fn no_live(owner: &str) -> Guard {
    Guard::Absent {
        predicate: Predicate {
            table: lasting(),
            places: [b"home".to_vec()].into(),
            families: Default::default(),
            valid: ValidSelect::All,
            filter: Some(Filter::Compare { column: Column::Field("owner".to_owned()), op: Compare::Eq, value: Value::Utf8(owner.to_owned()) }),
        },
    }
}

/// A typed submission of `ops` under `guards` the writer decides as any other request.
pub(super) fn typed(writer: &ShardWriter, retry: u8, guards: Vec<Guard>, ops: Vec<adapter::Mutation>) -> ShardRequest {
    ShardRequest::Plain(GuardedWrite::adapter(PRINCIPAL, adapter::Submit {
        database_id: rtdb_value::coord::LogId::of(rtdb_value::coord::DatabaseId(writer.head().cut().basis.database_id())).bytes(),
        retry_key: vec![retry; 16],
        guards,
        ops,
        alternative: None,
        within: None,
    }))
}

/// `typed`, admitted under the reader-scope token `token` (SHARD-v2 R64): the token rides in the request, as the admitting writer puts
/// it there, and its absence is the least clearance.
pub(super) fn typed_under(
    writer: &ShardWriter, retry: u8, token: Option<rtdb_value::labels::ReaderScopeToken>, guards: Vec<Guard>, ops: Vec<adapter::Mutation>,
) -> ShardRequest {
    let ShardRequest::Plain(unadmitted) = typed(writer, retry, guards, ops) else { unreachable!("typed builds a plain request") };
    let (principal, submit) = unadmitted.adapter_submit().map(|(principal, submit)| (*principal, submit.clone())).expect("a typed submission");
    let visibility = rtdb_value::labels::DecisionVisibility::unrestricted().with_reader_scope_token(token);
    ShardRequest::Plain(GuardedWrite::adapter_admitted(principal, submit, visibility))
}

/// Decides `request` alone and answers what the judge said of it: `Applied`, or the refusal it answered unrecorded.
pub(super) async fn judged(writer: &mut ShardWriter, request: ShardRequest) -> Evidence {
    let reply = writer.run(std::slice::from_ref(&request)).await.remove(0).unwrap();
    reply.adapter.expect("a typed submission answers its evidence")
}

pub(super) fn applied(evidence: &Evidence) -> bool { matches!(evidence, Evidence::Applied { .. }) }

/// A row is live strictly before its expiry, and the expiry of a put is judged at the time its grant assigned: an
/// expiry at the commit refuses `Expired`, one a microsecond later commits.
#[tokio::test]
async fn a_typed_write_is_judged_at_its_granted_time_and_refuses_a_row_expired_at_it() {
    let database = Database::new();
    let mut home = database.writer(ShardId::HOME, HOME_EPOCH.0).await;
    let define = typed(&home, 1, Vec::new(), vec![adapter::Mutation::Define(lasting_definition())]);
    assert!(applied(&judged(&mut home, define).await));

    let at_commit = typed(&home, 2, Vec::new(), vec![put_lasting(b"r1", "ada", Some(Instant::CommitTime { plus_micros: 0 }))]);
    assert_eq!(judged(&mut home, at_commit).await, Evidence::Unrecorded(Refusal::Expired { mutation: 0 }));

    let after_commit = typed(&home, 3, Vec::new(), vec![put_lasting(b"r1", "ada", Some(Instant::CommitTime { plus_micros: 1 }))]);
    assert!(applied(&judged(&mut home, after_commit).await), "a row expiring after its commit is written");
}

/// An `Absent` guard sees a stored row whose expiry the next grant's time has reached as absent, and one still live
/// as present: the judge reads the row at the granted time, not at the stored version it left unswept.
#[tokio::test]
async fn an_absent_guard_on_a_shard_sees_a_row_expired_at_the_granted_time_as_absent() {
    let database = Database::new();
    let mut home = database.writer(ShardId::HOME, HOME_EPOCH.0).await;
    let define = typed(&home, 1, Vec::new(), vec![adapter::Mutation::Define(lasting_definition())]);
    assert!(applied(&judged(&mut home, define).await));

    // Each grant's time is strictly after the one before it, so the next grant is at or past this row's expiry.
    let short = typed(&home, 2, Vec::new(), vec![put_lasting(b"r1", "ada", Some(Instant::CommitTime { plus_micros: 1 }))]);
    assert!(applied(&judged(&mut home, short).await));
    let long = typed(&home, 3, Vec::new(), vec![put_lasting(b"r2", "bob", Some(Instant::CommitTime { plus_micros: 1_000_000_000 }))]);
    assert!(applied(&judged(&mut home, long).await));

    let expired = typed(&home, 4, vec![no_live("ada")], vec![put_lasting(b"r3", "cy", None)]);
    assert!(applied(&judged(&mut home, expired).await), "the row expired at the granted time is absent to the guard");
    let live = typed(&home, 5, vec![no_live("bob")], vec![put_lasting(b"r4", "di", None)]);
    assert_eq!(judged(&mut home, live).await, Evidence::Unrecorded(Refusal::AssertFailed { guard: 0 }), "a live row is present");
}

/// SHARD-v2 R44: `HeadState::row_lookup` answers what a head holds of one row and nothing of its content: the visible version
/// (the census's own), its cell, its place, its admitted deadline, and the kept-total sections counting it, with the
/// payload-free group of a grouped one whose field the table's birth declaration leaves uncovered (R44). A row of a table
/// that keeps no erased total has no membership, a row never written is `None`, and so is a row of a table never defined.
/// The answer is a [`RowLookup`](rtdb_fold_persisted::head::RowLookup), a value with no cell content to return. GUESSED fixture
/// (unrun): the head's census and files serve the row right after its commit, as the decisions above read it.
#[tokio::test]
async fn a_row_lookup_answers_version_cell_place_deadline_and_kept_membership_and_no_content() {
    use rtdb_tx::typed::placer::row_iid;
    use rtdb_typed::model::{IndexDef, IndexKind};
    use rtdb_value::id::PlacementClass;

    let kept = |keeps_erased: bool| IndexDef {
        name: "by_owner".to_owned(),
        kind: IndexKind::Total {
            group_by: vec!["owner".to_owned()], sums: Vec::new(), keeps_erased, overflow: Default::default(),
            on_expire: Default::default(), bound: None,
        },
    };
    let counted = TableDef { table: TableName::new("app", "counted").unwrap(), indexes: vec![kept(true)], ..lasting_definition() };
    let uncounted = TableDef { table: TableName::new("app", "uncounted").unwrap(), indexes: vec![kept(false)], ..lasting_definition() };
    let put = |table: &TableDef, id: &[u8], expires: Option<Instant>| match put_lasting(id, "ada", expires) {
        adapter::Mutation::Put { row, .. } => adapter::Mutation::Put { table: table.table.clone(), row },
        other => other,
    };

    let database = Database::new();
    let mut home = database.writer(ShardId::HOME, HOME_EPOCH.0).await;
    let define = typed(&home, 1, Vec::new(), vec![
        adapter::Mutation::DefineWithCoverage { def: counted.clone(), visibility: None, uncovered_fields: ["owner".to_owned()].into() },
        adapter::Mutation::Define(uncounted.clone()),
    ]);
    assert!(applied(&judged(&mut home, define).await));
    let write = typed(&home, 2, Vec::new(), vec![
        put(&counted, b"r1", Some(Instant::CommitTime { plus_micros: 1_000_000_000 })),
        put(&counted, b"r2", None),
        put(&uncounted, b"r1", Some(Instant::CommitTime { plus_micros: 1_000_000_000 })),
    ]);
    assert!(applied(&judged(&mut home, write).await));

    let storage = Arc::new(rtdb_unit_store::cache::BufferPool::new(Arc::clone(&database.store), 1 << 20, rtdb_effects::system::monotonic()));
    let head = home.head();
    let locate = |table: &TableDef, id: &[u8]| {
        let table = TableRef::new(&table.table.schema, &table.table.name);
        let iid = row_iid(head.snapshot().lineage_keys(), &PlacementClass::Home, &table, &rtdb_value::place::row_key(b"home", id)).unwrap();
        (table, iid)
    };

    let (table, iid) = locate(&counted, b"r1");
    let row = head.row_lookup(&storage, &table, iid, &rtdb_tx::typed::cells::StoredGroups).await.unwrap().expect("a counted row the head holds is found");
    let table_id = rtdb_fold_persisted::census::table_id(head.snapshot().lineage_keys(), &table);
    let (from, version, ordinal) = head.meta.census_fold().visible_version(table_id, iid).expect("the census holds its visible version");
    assert_eq!(row.version, (from.0, version, ordinal), "the version is the census's own");
    assert_eq!(row.cell, rtdb_value::cell::Cell::Home, "a table placed at home has its rows in the home cell");
    assert_eq!(row.place, b"home".to_vec());
    assert!(row.deadline.is_some_and(|deadline| deadline > from.0), "the admitted deadline is the row's expiry, after its version");
    assert_eq!(row.projections.len(), 1, "the one kept total counts the row");
    let [group] = row.groups.as_slice() else { panic!("the grouped total carries the row's group: {:?}", row.groups) };
    assert_eq!(group.projection, row.projections[0]);
    assert!(!group.expiry_folded, "a total kept on erase that folds nothing on expiry");
    let mut owner = rtdb_value::index_key::ordered_place(b"home");
    assert!(rtdb_value::index_key::ordered_field(&rtdb_value::index_key::FieldValue::Utf8("ada"), &mut owner));
    assert_eq!(group.group.key(), owner.as_slice(), "the group is the uncovered field's ordered value at the row's place, no other field");

    let (table, iid) = locate(&counted, b"r2");
    let row = head.row_lookup(&storage, &table, iid, &rtdb_tx::typed::cells::StoredGroups).await.unwrap().unwrap();
    assert_eq!(row.deadline, None, "a row with no expiry has no deadline");
    assert_eq!(row.projections.len(), 1);

    let (table, iid) = locate(&uncounted, b"r1");
    let row = head.row_lookup(&storage, &table, iid, &rtdb_tx::typed::cells::StoredGroups).await.unwrap().unwrap();
    assert!(row.projections.is_empty() && row.groups.is_empty(), "a table that keeps no erased total has no membership");

    let (table, iid) = locate(&counted, b"never written");
    assert_eq!(head.row_lookup(&storage, &table, iid, &rtdb_tx::typed::cells::StoredGroups).await.unwrap(), None, "a row never written is not found");
    let undefined = TableDef { table: TableName::new("app", "undefined").unwrap(), ..lasting_definition() };
    let (table, iid) = locate(&undefined, b"r1");
    assert_eq!(head.row_lookup(&storage, &table, iid, &rtdb_tx::typed::cells::StoredGroups).await.unwrap(), None, "a table never defined is not found");
}

/// SHARD-v2 R40 (wr-order handoff, Publish's `reserve_on_conflict`): the deciding guard of an unrecorded conflict reaches the adapter
/// from a shard writer exactly as from the single log. The receipt a shard writer answers carries the guard that refused it (the
/// second here, not the first) as request-local evidence, which the adapter seals into the conflict it redeems at home; an applied
/// decision carries none. No shard path, owner or `Xact` coordinator, rebuilds the receipt without it. Unrun.
#[tokio::test]
async fn a_shard_writer_answers_the_deciding_guard_of_an_unrecorded_conflict() {
    let database = Database::new();
    let mut home = database.writer(ShardId::HOME, HOME_EPOCH.0).await;
    let define = typed(&home, 1, Vec::new(), vec![adapter::Mutation::Define(lasting_definition())]);
    assert!(applied(&judged(&mut home, define).await));
    let put = typed(&home, 2, Vec::new(), vec![put_lasting(b"r1", "bob", None)]);
    assert!(applied(&judged(&mut home, put).await));

    let conflicted = typed(&home, 3, vec![no_live("ada"), no_live("bob")], vec![put_lasting(b"r2", "cy", None)]);
    let receipt = home.run(std::slice::from_ref(&conflicted)).await.remove(0).unwrap();
    assert_eq!(receipt.adapter, Some(Evidence::Unrecorded(Refusal::AssertFailed { guard: 1 })));
    assert_eq!(receipt.reservation_guard, Some(no_live("bob")), "the deciding guard itself, not the first of the request");

    let passing = typed(&home, 4, vec![no_live("ada")], vec![put_lasting(b"r3", "di", None)]);
    let receipt = home.run(std::slice::from_ref(&passing)).await.remove(0).unwrap();
    assert!(applied(receipt.adapter.as_ref().unwrap()));
    assert_eq!(receipt.reservation_guard, None, "an applied decision answers no conflict evidence");
}
