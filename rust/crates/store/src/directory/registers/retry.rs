//! The identity of a lifecycle retry record, shared by the registers that name the request a record answers.

use rtdb_value::error::{Anomaly, Result};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::component;
use crate::directory::{Millis, Pool};

/// The identity of one lifecycle retry record: the hex SHA-256 of the authenticated principal, and the request's retry
/// key in hex. Retry keys are scoped per principal: two principals' equal keys are two records.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RetryId {
    pub principal: String,
    pub key: String,
}

fn hex(bytes: &[u8]) -> String { bytes.iter().map(|byte| format!("{byte:02x}")).collect() }

impl RetryId {
    pub fn new(principal: &str, key: &[u8]) -> Self {
        Self { principal: hex(&Sha256::digest(principal.as_bytes())), key: hex(key) }
    }

    pub fn same_fork_reservation(&self, other: &Self) -> bool {
        self.principal == other.principal && self.fork_nonce().is_some_and(|nonce| Some(nonce) == other.fork_nonce())
    }

    pub fn fork_nonce(&self) -> Option<&str> {
        self.key.get(16..).filter(|nonce| nonce.len() >= 16 && nonce.len() <= 112)
    }

    fn id(&self) -> String { format!("{}.{}", self.principal, self.key) }

    /// The hashed prefix the record and its timer share.
    pub fn prefix(&self) -> u8 { Sha256::digest(self.id().as_bytes())[0] }

    pub fn record_key(&self, pool: &Pool) -> Result<String> {
        component("pool", pool.as_str())?;
        component("principal", &self.principal)?;
        component("retry key", &self.key)?;
        Ok(format!("retry/{pool}/v4/{:02x}/{}/{}", self.prefix(), self.principal, self.key))
    }

    pub fn fork_issued_at(&self) -> Result<Millis> {
        self.key.get(..16).and_then(|prefix| i64::from_str_radix(prefix, 16).ok())
            .ok_or_else(|| Anomaly::incorrect("rtdb.multi/fork-retry-time", "A fork retry key begins with a Unix millisecond timestamp"))
    }
}
