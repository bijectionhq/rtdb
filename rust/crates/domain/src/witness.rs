//! The conditional register port shared by recovery and its storage providers.

use std::num::NonZeroU64;

use async_trait::async_trait;
use rtdb_value::error::Result;

use crate::witness_key::WitnessKey;

/// One item as a strongly consistent read returned it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Stored {
    pub version: NonZeroU64,
    pub value: Vec<u8>,
}

/// The definitive answer to a conditional put.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Put {
    Applied,
    /// The condition failed: the item is absent, present, or at another version than expected.
    Refused,
}

/// The witness backend: one table of single-item registers in three regions.
#[async_trait]
pub trait WitnessRegisters: Send + Sync {
    /// A strongly consistent read, linearized after every put acknowledged before the call began.
    /// A replica that cannot reach another region answers unavailable, never an older item.
    async fn get(&self, key: &WitnessKey) -> Result<Option<Stored>>;

    /// One conditional single-item put: `None` creates an absent item, `Some(version)` replaces exactly that
    /// version, and the stored item carries the next version (one on create).
    /// A concurrent cross-region write, a timeout or a lost reply is an error with prior use unknown,
    /// which the caller settles by reading the item again.
    async fn put(&self, key: &WitnessKey, expected: Option<NonZeroU64>, value: &[u8]) -> Result<Put>;
}
