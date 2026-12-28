//! One table of notes, and a clock that stands where the test puts it.
#![allow(dead_code, reason = "each test binary uses its own part")]
use std::{future::Future, pin::pin, sync::{Arc, atomic::{AtomicI64, Ordering}}, task::{Context, Poll, Waker}};

use bijection_effects::{WallClock, WallTime};
use super::EmbeddedConfig;
use rtdb_typed_model::{
    model::{ColumnDef, ColumnType, TableDef, TableName, Value},
    submit::{EraseScope, Instant, Mutation, PutRow, Submit, Term},
};
use {rtdb_storage_encoding::{coord::{DatabaseId, LogId}, hash::Digest}, rtdb_domain::{retry_identity::RetryIdentity}};

pub const ID: [u8; 16] = [7; 16];
pub const KEY: [u8; 32] = [9; 32];
pub const PRINCIPAL: Digest = [4; 32];
pub const KEY_PREFIX: &[u8] = b"one";

pub const SECOND: i64 = 1_000_000;
pub const MINUTE: i64 = 60 * SECOND;
pub const HOUR: i64 = 60 * MINUTE;
pub const DAY: i64 = 24 * HOUR;
pub const START: i64 = 20_000 * DAY;

pub struct Dial(AtomicI64);

impl Dial {
    pub fn at(micros: i64) -> Arc<Self> { Arc::new(Self(AtomicI64::new(micros))) }
    pub fn set(&self, micros: i64) { self.0.store(micros, Ordering::SeqCst); }
}

impl WallClock for Dial {
    fn now(&self) -> WallTime { WallTime::from_micros(self.0.load(Ordering::SeqCst)) }
}

pub fn config() -> EmbeddedConfig { EmbeddedConfig::new(ID, KEY, rtdb_effects::system::effects()) }

pub fn at(dial: &Arc<Dial>) -> EmbeddedConfig {
    let mut config = config();
    config.effects = rtdb_effects::Effects::new(
        config.effects.monotonic().clone(), dial.clone(), config.effects.entropy().clone(), config.effects.cpu().cloned(),
    );
    config
}

/// The engine in memory never waits.
pub fn wait<F: Future>(future: F) -> F::Output {
    match pin!(future).poll(&mut Context::from_waker(Waker::noop())) {
        Poll::Ready(output) => output,
        Poll::Pending => panic!("the read waits"),
    }
}

pub fn table() -> TableName { TableName::new("app", "notes").unwrap() }

pub fn define() -> Mutation {
    Mutation::Define(TableDef {
        table: table(),
        columns: vec![ColumnDef { name: "text".into(), ty: ColumnType::Utf8, nullable: true, backfill: None }],
        indexes: vec![], valid_mode: false.into(), expires: true, primary_key: vec!["_id".into()], partition_by: None,
    })
}

pub fn row(id: u8, text: &str) -> PutRow {
    PutRow {
        key: rtdb_typed_model::model::PrimaryKey { prefix: KEY_PREFIX.to_vec(), suffix: vec![id] }, units: Default::default(), valid_from: None, valid_to: None, expires: None,
        columns: [("text".into(), Term::Value(Value::Utf8(text.into())))].into(),
    }
}

pub fn put(id: u8, text: &str) -> Mutation { Mutation::Put { table: table(), row: row(id, text) } }

pub fn put_until(id: u8, text: &str, until: i64) -> Mutation {
    Mutation::Put { table: table(), row: PutRow { expires: Some(Instant::At(until)), ..row(id, text) } }
}

pub fn put_of(id: u8, text: &str, unit: &[u8]) -> Mutation {
    Mutation::Put { table: table(), row: PutRow { units: [unit.to_vec()].into(), ..row(id, text) } }
}

pub fn erase(unit: &[u8]) -> Mutation {
    Mutation::Erase(EraseScope { scope_keys: [unit.to_vec()].into() })
}

pub fn request(tag: u8, ops: Vec<Mutation>) -> Submit {
    let mut token = [1; 16];
    token[1] = tag;
    Submit {
        database_id: LogId::of(DatabaseId(ID)).bytes(), retry_key: RetryIdentity::perpetual(token).unwrap(),
        guards: vec![], within: None, ops, blinding: None,
    }
}
