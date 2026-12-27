//! Durable operator evidence shared by the cell control plane and keeper release readers.
#![forbid(unsafe_code)]

pub mod destruction_family;

use destruction_family::keeper_destruction_family;
use rtdb_store::register::{Cell, RegisterKey};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// The operator's create-only register payload. A proposed write alone proves nothing.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DestroyedKeeperStore {
    pub keeper: Uuid,
    pub store: Uuid,
    /// How the operator knows, for the audit.
    pub statement: String,
}

pub const MAX_DESTROYED_STORE_STATEMENT: usize = 1024;

impl DestroyedKeeperStore {
    pub fn key(cell: &Cell, keeper: Uuid, store: Uuid) -> rtdb_value::error::Result<RegisterKey> {
        keeper_destruction_family().key(cell.as_str(), &[&keeper.simple().to_string(), &store.simple().to_string()])
    }
}
