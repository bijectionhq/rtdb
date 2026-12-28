//! The typed table `app.docs`, as a client writes it. Only a typed row is keyed by its place and its id.

use rtdb_tx::transact::GuardedWrite;
use rtdb_tx_contract::receipt::Receipt;
use rtdb_typed_model::{
    model::{ColumnDef, ColumnType, TableDef, TableName, Value},
    submit::{EraseScope, Evidence, Mutation, PutRow, Submit, Term},
};
use {rtdb_storage_encoding::coord::{DatabaseId, LogId}, rtdb_storage_encoding::id::TableRef, rtdb_domain::retry_identity::RetryIdentity};
use uuid::Uuid;

use crate::pipeline::WriterCore;

fn name() -> TableName { TableName::new("app", "docs").unwrap() }

pub fn table() -> TableRef { name().table_ref() }

pub fn define() -> Mutation {
    Mutation::Define(TableDef {
        table: name(),
        columns: vec![ColumnDef { name: "text".into(), ty: ColumnType::Utf8, nullable: false, backfill: None }],
        indexes: vec![], valid_mode: false.into(), expires: false, primary_key: vec!["_id".into()], partition_by: None,
    })
}

pub fn put(place: &[u8], id: u8, text: &str, unit: Option<&[u8]>) -> Mutation {
    Mutation::Put {
        table: name(),
        row: PutRow {
            key: rtdb_typed_model::model::PrimaryKey { prefix: place.to_vec(), suffix: vec![id] }, units: unit.into_iter().map(<[u8]>::to_vec).collect(),
            valid_from: None, valid_to: None, expires: None,
            columns: [("text".into(), Term::Value(Value::Utf8(text.into())))].into(),
        },
    }
}

pub fn erase(unit: &[u8]) -> Mutation {
    Mutation::Erase(EraseScope { scope_keys: [unit.to_vec()].into() })
}

/// Commits `op` to `database` under the retry key `key`.
pub async fn apply(writer: &mut WriterCore, database: Uuid, key: u8, op: Mutation) -> Receipt {
    let receipt = writer.apply_transaction(&GuardedWrite::adapter([4; 32], Submit {
        database_id: LogId::of(DatabaseId::from(database)).bytes(), retry_key: RetryIdentity::perpetual([key; 16]).unwrap(),
        blinding: None, guards: vec![], ops: vec![op], within: None,
    })).await.unwrap();
    assert!(matches!(receipt.adapter, Some(Evidence::Applied { .. })), "write {key}: {receipt:?}");
    receipt
}
