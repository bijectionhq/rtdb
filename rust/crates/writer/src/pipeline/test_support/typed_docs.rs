//! The typed table `app.docs`, as a client writes it. Only a typed row is keyed by its place and its id.

use rtdb_tx::transact::GuardedWrite;
use rtdb_tx_contract::receipt::Receipt;
use rtdb_typed::{
    model::{ColumnDef, ColumnType, TableDef, TableName, Value},
    submit::{EraseUnits, Evidence, Mutation, PutRow, Submit, Term},
};
use {rtdb_value::{coord::{DatabaseId, LogId}, id::TableRef}, rtdb_domain::retry_identity::RetryIdentity};
use uuid::Uuid;

use crate::pipeline::WriterCore;

fn name() -> TableName { TableName::new("app", "docs").unwrap() }

pub fn table() -> TableRef { name().table_ref() }

pub fn define() -> Mutation {
    Mutation::Define(TableDef {
        table: name(),
        columns: vec![ColumnDef { name: "text".into(), ty: ColumnType::Utf8, nullable: false, backfill: None }],
        indexes: vec![], valid_mode: false.into(), expires: false, place_by: None,
    })
}

pub fn put(place: &[u8], id: u8, text: &str, unit: Option<&[u8]>) -> Mutation {
    Mutation::Put {
        table: name(),
        row: PutRow {
            id: vec![id], place: place.to_vec(), units: unit.into_iter().map(<[u8]>::to_vec).collect(), bound_debits: Default::default(),
            valid_from: None, valid_to: None, expires: None,
            columns: [("text".into(), Term::Value(Value::Utf8(text.into())))].into(),
        },
    }
}

pub fn erase(unit: &[u8]) -> Mutation {
    Mutation::Erase(EraseUnits { units: [unit.to_vec()].into(), permit: [7; 32], hold: None, requested_at: None })
}

/// Commits `op` to `database` under the retry key `key`.
pub async fn apply(writer: &mut WriterCore, database: Uuid, key: u8, op: Mutation) -> Receipt {
    let receipt = writer.apply_transaction(&GuardedWrite::adapter([4; 32], Submit {
        database_id: LogId::of(DatabaseId::from(database)).bytes(), retry_key: RetryIdentity::perpetual([key; 16]).unwrap(),
        fence_lineage: None, blinding: None, guards: vec![], ops: vec![op], alternative: None, within: None,
    })).await.unwrap();
    assert!(matches!(receipt.adapter, Some(Evidence::Applied { .. })), "write {key}: {receipt:?}");
    receipt
}
