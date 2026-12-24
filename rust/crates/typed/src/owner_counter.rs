//! Commit-local metering for a deciding Store owner.

use rtdb_value::coord::{DatabaseId, Version};
use serde::Serialize;

use crate::{fence::FenceActor, model::MAX_KEY_BYTES};

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize)]
pub struct Key {
    pub window_end_micros: i64,
    /// An opaque value that the client chooses, such as a random identifier. No erase reaches it, so it must not hold a row
    /// key, a name or anything else about a person, and no unkeyed hash of one. Nothing checks this.
    pub scope: Vec<u8>,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct Add {
    pub key: Key,
    pub close_at_micros: i64,
    pub amount: u64,
}

impl Add {
    pub fn valid(&self) -> bool {
        self.amount > 0 && self.key.valid() && self.close_at_micros > self.key.window_end_micros
    }
}

pub const FEATURE: &str = "typed.owner-counters";
pub const PAGE_SIZE: usize = 64;
/// The counters that one actor may hold pending in one database.
pub const MAX_ACTOR_COUNTERS: usize = 1024;
/// The longest time that a retry may wait: one hour. A counter whose retry waits can be settled in the same tenure only at its
/// time, so a delay without a bound would keep it owed for ever.
pub const MAX_RETRY_DELAY_MICROS: u64 = 3_600_000_000;

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize)]
pub struct Tenure {
    pub database: DatabaseId,
    pub owner: u32,
    pub epoch: u64,
}

/// A counter belongs to the authenticated, stable actor whose adds it holds. An add names no actor, so no caller reaches the
/// counter of another one.
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize)]
pub struct Address {
    pub tenure: Tenure,
    pub actor: FenceActor,
    pub key: Key,
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub enum Outcome {
    Retire,
    Retry { delay_micros: u64, attempt: u32 },
    Park { cause: String },
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct Settlement {
    pub serving_owner: u32,
    pub address: Address,
    pub revision: Version,
    pub outcome: Outcome,
}

impl Key {
    pub fn valid(&self) -> bool {
        self.window_end_micros > 0 && !self.scope.is_empty() && self.scope.len() <= MAX_KEY_BYTES
    }
}

impl Settlement {
    /// Whether a retry waits no longer than it may. A recorded settlement is replayed without this question.
    pub fn waits_within_bound(&self) -> bool {
        match &self.outcome {
            Outcome::Retry { delay_micros, .. } => *delay_micros <= MAX_RETRY_DELAY_MICROS,
            Outcome::Retire | Outcome::Park { .. } => true,
        }
    }

    pub fn valid(&self) -> bool {
        self.address.tenure.epoch > 0
            && self.address.key.valid()
            && self.revision.0 > 0
            && match &self.outcome {
                Outcome::Retire => true,
                Outcome::Retry {
                    delay_micros,
                    attempt,
                } => *delay_micros > 0 && *attempt > 0,
                Outcome::Park { cause } => !cause.is_empty() && cause.len() <= MAX_KEY_BYTES,
            }
    }
}
