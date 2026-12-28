//! Run with cargo run -p rtdb-typed-memory --example local.
//! The fixed identity and key belong to this disposable example only.
use std::{collections::BTreeMap, fs, io};

use rtdb_local_log::Directory;
use rtdb_typed_model::{
    changes::{ChangeCursor, ChangeLimits, Changes}, model::{ColumnDef, ColumnType, TableDef, TableName, Value},
    submit::{Evidence, Mutation, PutRow, Submit, Term},
};
use rtdb_typed_engine::interest::PrefixRows;
use rtdb_typed_memory::durable::LocalDatabase;
use {rtdb_storage_encoding::coord::{DatabaseId, LogId, Version}, rtdb_value::timestamp::Timestamp, rtdb_domain::{scope::{DecisionScope, ScopeFilter}, retry_identity::RetryIdentity}};

fn main() -> io::Result<()> {
    let dir = std::env::temp_dir().join(format!("rtdb-{}", uuid::Uuid::new_v4()));
    let id = [1; 16];
    let key = [9; 32];
    let table = TableName::new("app", "notes").unwrap();
    let mut db = LocalDatabase::create(Directory::new(&dir), id, key)?;
    let schema = Mutation::Define(TableDef {
        table: table.clone(),
        columns: vec![ColumnDef { name: "body".into(), ty: ColumnType::Utf8, nullable: true, backfill: None }],
        indexes: vec![], valid_mode: false.into(), expires: false, primary_key: vec!["_id".into()], partition_by: None,
    });
    let put = Mutation::Put { table: table.clone(), row: PutRow {
        key: rtdb_typed_model::model::PrimaryKey { prefix: b"one".to_vec(), suffix: vec![1] },
        units: Default::default(), valid_from: None, valid_to: None, expires: None,
        columns: BTreeMap::from([("body".into(), Term::Value(Value::Utf8("hello".into())))]),
    } };
    for (time, op) in [(1u8, schema), (2, put)] {
        let mut token = [1; 16];
        token[1] = time;
        let request = Submit {
            database_id: LogId::of(DatabaseId(id)).bytes(), retry_key: RetryIdentity::perpetual(token).unwrap(),
            guards: vec![], within: None, ops: vec![op], blinding: None,
        };
        let decision = db.submit(&request, [4; 32], &DecisionScope::unrestricted(), Timestamp(i64::from(time)))?;
        if !matches!(decision, Ok(Evidence::Applied { .. })) {
            return Err(io::Error::other(format!("expected an applied write, got {decision:?}")));
        }
        if time == 1 { db.checkpoint(|| Timestamp(1))?; }
    }
    drop(db);
    let db = LocalDatabase::open(Directory::new(&dir), id, key, || Timestamp(3))?;
    let rows = PrefixRows::new(table, b"one".to_vec()).unwrap();
    let page = db.snapshot()?.changes(
        ChangeCursor::Commit(Version(1)), None, ChangeLimits::default(), rows.selection(), &ScopeFilter::Database,
    ).unwrap();
    let Changes::Page { groups, .. } = page else { panic!("expected retained changes") };
    assert_eq!(groups.len(), 1);
    println!("recovered {} note change(s)", groups[0].events.len());
    drop(db);
    fs::remove_dir_all(dir)
}
