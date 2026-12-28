//! Commit-local metering for a deciding Store owner.

use rtdb_storage_encoding::coord::Version;
use serde::Serialize;

use rtdb_schema::model::MAX_KEY_BYTES;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod admission;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod actor;
pub use actor::CounterActor;
use admission::Terms;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod address;
pub use address::{Address, Key, Tenure};

#[derive(Clone, Debug, Eq, PartialEq, Serialize)]
pub struct Add {
    pub key: Key,
    pub close_at_micros: i64,
    pub amount: u64,
}

impl Add {
    pub fn valid(&self) -> bool {
        admission::counter_add(
            self.amount, self.key.window_end_micros, self.key.scope.len(), MAX_KEY_BYTES, self.close_at_micros,
        )
    }
}

pub const PAGE_SIZE: usize = 64;
/// The counters that one actor may hold pending in one database.
pub const MAX_ACTOR_COUNTERS: usize = 1024;
/// The longest time that a retry may wait: one hour. A counter whose retry waits can be settled in the same tenure only at its
/// time, so a delay without a bound would keep it owed for ever.
pub const MAX_RETRY_DELAY_MICROS: u64 = 3_600_000_000;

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
        admission::counter_key(self.window_end_micros, self.scope.len(), MAX_KEY_BYTES)
    }
}

impl Outcome {
    fn terms(&self) -> Terms {
        match self {
            Self::Retire => Terms::Retire,
            Self::Retry { delay_micros, attempt } => Terms::Retry(*delay_micros, *attempt),
            Self::Park { cause } => Terms::Park(cause.len()),
        }
    }
}

impl Settlement {
    /// Whether a retry waits no longer than it may. A recorded settlement is replayed without this question.
    pub fn waits_within_bound(&self) -> bool {
        admission::wait_allowed(self.outcome.terms(), MAX_RETRY_DELAY_MICROS)
    }

    pub fn valid(&self) -> bool {
        admission::settlement(
            self.address.tenure.epoch, self.address.key.valid(), self.revision.0, self.outcome.terms(), MAX_KEY_BYTES,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use super::CounterActor;
    use rtdb_storage_encoding::coord::DatabaseId;

    #[test]
    fn add_requires_a_nonempty_scope_and_time_after_the_window() {
        let mut add = Add {
            key: Key { window_end_micros: i64::MAX - 1, scope: vec![1; MAX_KEY_BYTES] },
            close_at_micros: i64::MAX, amount: u64::MAX,
        };
        assert!(add.valid());
        add.close_at_micros -= 1;
        assert!(!add.valid());
        add.close_at_micros += 1;
        add.key.scope.push(1);
        assert!(!add.valid());
        add.key.scope.clear();
        assert!(!add.key.valid());
    }

    #[test]
    fn the_wait_limit_applies_only_to_new_retries() {
        let mut record = Settlement {
            serving_owner: 0,
            address: Address {
                tenure: Tenure { database: DatabaseId([1; 16]), owner: 0, epoch: 1 },
                actor: CounterActor::new([2; 32]),
                key: Key { window_end_micros: 1, scope: vec![1] },
            },
            revision: Version(1),
            outcome: Outcome::Retry { delay_micros: MAX_RETRY_DELAY_MICROS, attempt: 1 },
        };
        assert!(record.valid() && record.waits_within_bound());
        record.outcome = Outcome::Retry { delay_micros: MAX_RETRY_DELAY_MICROS + 1, attempt: 1 };
        assert!(record.valid() && !record.waits_within_bound());
        record.outcome = Outcome::Retry { delay_micros: 0, attempt: 1 };
        assert!(!record.valid() && record.waits_within_bound());
        record.outcome = Outcome::Park { cause: String::new() };
        assert!(!record.valid());
        record.outcome = Outcome::Retire;
        assert!(record.valid() && record.waits_within_bound());
        record.revision = Version(0);
        assert!(!record.valid());
    }
}
