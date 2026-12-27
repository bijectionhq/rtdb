//! Where the deadline indexes are stored, and the names that their timers carry outside them.

#[path = "store_step.rs"]
#[allow(clippy::indexing_slicing, reason = "The step contracts and loop invariants bound every index.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod store_step;
use store_step as step;

use std::{fmt, sync::Arc};

use rtdb_history::row_deadline::{RowAddress, Slot, row_prefix};
use rtdb_keys::database_secret::{DatabaseSecrets, DatabaseSubkeys};
use rtdb_store::register::{Db, RegisterStore};
use rtdb_value::{error::Result, id::TableRef};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::{DeadlinePages, DueTarget, RowDeadlineTimer};

/// The registers that hold every index of a cell, with the secrets that seal them. A process without the secrets reads and
/// writes no index: each use is an error, and it never takes an index for an absent one.
#[derive(Clone)]
pub struct DeadlineStore {
    objects: RegisterStore,
    secrets: Option<Arc<DatabaseSecrets>>,
}

impl DeadlineStore {
    pub fn new(objects: RegisterStore, secrets: Option<Arc<DatabaseSecrets>>) -> Self { Self { objects, secrets } }

    /// A store in memory, whose secrets are those of memory media.
    pub fn in_memory() -> Self { Self::memory_over(RegisterStore::in_memory()) }

    /// [`Self::in_memory`] over registers that hold other records too.
    pub fn memory_over(objects: RegisterStore) -> Self { Self::new(objects, Some(Arc::new(DatabaseSecrets::memory()))) }

    pub fn objects(&self) -> &RegisterStore { &self.objects }

    pub(super) fn secrets(&self) -> Option<&DatabaseSecrets> { self.secrets.as_deref() }

    /// The names of the timers of `database`, whose index stands.
    pub async fn timer_names(&self, cell: &str, database: Db) -> Result<TimerNames> {
        Ok(TimerNames(DeadlinePages::new(self, cell, database).subkeys().await?))
    }
}

/// The name of one deadline slot outside the index: a digest of its row, its role and its event, keyed by the database.
/// It tells nothing about the row to a reader without the key, and the index at the head resolves it
/// ([`super::RowDeadlineIndex::named_slot`]). The event id alone would not do: it is an unkeyed digest of what armed it.
#[derive(Clone, Copy, Debug, Eq, Hash, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
#[serde(transparent)]
pub struct TimerId(Uuid);

impl TimerId {
    pub fn as_bytes(&self) -> &[u8; 16] { self.0.as_bytes() }

    /// Reads the form that [`fmt::Display`] writes and no other, so that one name has one spelling.
    pub fn parse(name: &str) -> Option<Self> {
        step::parse_name(name.as_bytes()).map(|bytes| Self(Uuid::from_bytes(bytes)))
    }

    /// The place before every name, for a walk in order. No deadline has it.
    pub fn first() -> Self { Self(Uuid::nil()) }

    /// A name that no database derived, for tests of what holds one.
    #[doc(hidden)]
    pub fn of_test(id: u128) -> Self { Self(Uuid::from_u128(id)) }
}

impl fmt::Display for TimerId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { self.0.simple().fmt(f) }
}

/// What the pool stores about one deadline outside the index of its database. It names no row.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EventTimer {
    pub id: TimerId,
    pub table: TableRef,
    pub role: String,
    pub at_micros: i64,
    /// Absent for a database of one shard.
    #[serde(default, skip_serializing_if = "DueTarget::is_unsharded")]
    pub target: DueTarget,
}

/// Derives the names of one database's timers.
#[derive(Clone)]
pub struct TimerNames(pub(super) Arc<DatabaseSubkeys>);

impl TimerNames {
    pub fn id(&self, row: &RowAddress, role: &str, event: Uuid) -> TimerId {
        // A row's prefix is no prefix of another's and an event has one length, so no two slots give the same bytes.
        let mut slot = row_prefix(row);
        slot.extend_from_slice(event.as_bytes());
        slot.extend_from_slice(role.as_bytes());
        TimerId(uuid::Builder::from_custom_bytes(self.0.keyed_name(&slot)).into_uuid())
    }

    pub fn timer(&self, timer: &RowDeadlineTimer) -> EventTimer {
        let row = RowAddress { table: timer.table.clone(), row_key: timer.row_key.clone() };
        EventTimer {
            id: self.id(&row, &timer.role, timer.event_id), table: timer.table.clone(), role: timer.role.clone(),
            at_micros: timer.at_micros, target: timer.target,
        }
    }
}

/// The slot that a [`TimerId`] names in one version of the index.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct NamedSlot {
    pub row: RowAddress,
    pub role: String,
    pub slot: Slot,
    /// A declared interest armed the deadline. Its row ends the interest, and the folded deadlines never hold it.
    pub interest: bool,
}

impl NamedSlot {
    /// The deadline as the index holds it, for a due that `target` owns.
    pub fn timer(&self, target: DueTarget) -> RowDeadlineTimer {
        let armed = self.slot.schedule();
        RowDeadlineTimer {
            target, table: self.row.table.clone(), row_key: self.row.row_key.clone(), role: self.role.clone(),
            at_micros: armed.at_micros, event_id: armed.event_id,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::TimerId;

    #[test]
    fn timer_names_accept_only_the_simple_lowercase_spelling() {
        let id = TimerId::of_test(0x0123456789abcdef_fedcba9876543210);
        let name = "0123456789abcdeffedcba9876543210";
        assert_eq!(id.to_string(), name);
        assert_eq!(TimerId::parse(name), Some(id));
        assert_eq!(TimerId::parse(&name.to_uppercase()), None);
        assert_eq!(TimerId::parse("01234567-89ab-cdef-fedc-ba9876543210"), None);
        assert_eq!(TimerId::parse("0123456789abcdeffedcba987654321g"), None);
        assert_eq!(TimerId::parse(&TimerId::first().to_string()), Some(TimerId::first()));
    }
}
