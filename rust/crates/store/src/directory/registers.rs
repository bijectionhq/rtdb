//! Terminal and fork-staging register records, over the generic [`RegisterStore`].

use std::sync::Arc;

use rtdb_value::error::{Anomaly, Result};
use serde::{Serialize, de::DeserializeOwned};

use crate::register::{RegisterStore, Tagged, decode_envelope, encode_envelope};
use crate::{Condition, PutOutcome, Tag};


pub mod fork_staging;
pub mod terminal;

/// The format every record this module writes carries (L8).
pub const FORMAT: u32 = 1;
const SEAL_REGISTER_FORMAT: u32 = 2;

pub fn component(what: &str, value: &str) -> Result<()> {
    if value.contains('/') {
        return Err(Anomaly::incorrect("rtdb.directory/key", format!("A {what} cannot contain '/'")));
    }
    crate::register::check_component(value)
}

pub async fn read<T: DeserializeOwned>(store: &RegisterStore, key: &str) -> Result<Option<Tagged<T>>> {
    read_at(store, key, FORMAT).await
}

pub async fn read_at<T: DeserializeOwned>(store: &RegisterStore, key: &str, format: u32) -> Result<Option<Tagged<T>>> {
    match store.get_tagged(key).await? {
        None => Ok(None),
        Some((bytes, tag)) => Ok(Some(Tagged { value: decode_envelope(format, &bytes)?, tag })),
    }
}

pub async fn cas<T: Serialize>(store: &RegisterStore, key: &str, observed: Option<&Tag>, value: &T) -> Result<PutOutcome> {
    cas_at(store, key, observed, value, FORMAT).await
}

pub async fn cas_at<T: Serialize>(store: &RegisterStore, key: &str, observed: Option<&Tag>, value: &T, format: u32) -> Result<PutOutcome> {
    let expect = observed.map_or(Condition::Absent, |tag| Condition::Matches(tag.clone()));
    store.put_if(key, encode_envelope(format, value)?, expect).await
}

/// Shared records accessed by the cell, writer and fold.
#[derive(Clone)]
pub struct Registers {
    store: RegisterStore,
}

impl Registers {
    pub fn new(store: Arc<dyn crate::ObjectStore>) -> Self { Self::on(RegisterStore::new(store)) }

    pub fn on(store: RegisterStore) -> Self { Self { store } }

    pub fn objects(&self) -> &RegisterStore { &self.store }

    pub fn terminals(&self) -> terminal::TerminalRegisters<'_> {
        terminal::TerminalRegisters { store: &self.store }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::memory::MemoryStore;
    use crate::register::Db;

    pub(super) fn registers() -> Registers { Registers::new(Arc::new(MemoryStore::default())) }

    pub(super) fn db(n: u128) -> Db { Db(uuid::Uuid::from_u128(n)) }
}
