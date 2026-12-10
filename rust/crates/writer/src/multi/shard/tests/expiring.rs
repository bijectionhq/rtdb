//! An expired row is absent to a shard's typed decisions (R11 on SHARD-v2 §6): a typed submission is decided on the
//! shard's speculative head at the version and the time its grant assigned, through `SubmitJudge::judge_at`, and the
//! judge reads every stored row only through its view at that time. Typed submissions are home's work (a shard other
//! than home refuses one `Moved`, and a cross-shard transaction holds only plain rows), so these write on home's
//! shard writer, which decides as every shard does.

use {
    rtdb_tx::adapter_request::{self as adapter, Evidence, Guard, Instant, Refusal},
    rtdb_typed::{filter::{Column, Compare, Filter, Predicate, ValidSelect}, model::{ColumnDef, ColumnType, TableDef, TableName, Value}},
};

use super::*;

const PRINCIPAL: [u8; 32] = [4; 32];

pub(super) fn lasting() -> TableName { TableName::new("app", "lasting").unwrap() }

/// A table with a row lifetime: its rows may carry an `_expires`.
pub(super) fn lasting_definition() -> TableDef {
    TableDef {
        table: lasting(),
        columns: vec![ColumnDef { name: "owner".to_owned(), ty: ColumnType::Utf8, nullable: true, backfill: None }],
        indexes: Vec::new(),
        valid_time: false,
        expires: true,
    }
}

/// A put of the row `id` owned by `owner`, expiring at `expires`.
pub(super) fn put_lasting(id: &[u8], owner: &str, expires: Option<Instant>) -> adapter::Mutation {
    adapter::Mutation::Put {
        table: lasting(),
        row: adapter::PutRow {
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
