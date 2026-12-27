//! Where the deadline indexes are stored, and how their timers get the names that they carry outside them.

use std::sync::Arc;

use rtdb_attachment::timer::{DueTarget, EventTimer, TimerId};
use rtdb_history::row_deadline::{RowAddress, Slot, row_prefix};
use rtdb_keys::database_secret::{DatabaseSecrets, DatabaseSubkeys};
use rtdb_store::register::{Db, RegisterStore};
use rtdb_value::error::Result;
use uuid::Uuid;

use super::{DeadlinePages, RowDeadlineTimer};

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

/// Derives the names of one database's timers.
#[derive(Clone)]
pub struct TimerNames(pub(super) Arc<DatabaseSubkeys>);

impl TimerNames {
    pub fn id(&self, row: &RowAddress, role: &str, event: Uuid) -> TimerId {
        // A row's prefix is no prefix of another's and an event has one length, so no two slots give the same bytes.
        let mut slot = row_prefix(row);
        slot.extend_from_slice(event.as_bytes());
        slot.extend_from_slice(role.as_bytes());
        TimerId::of_keyed_name(self.0.keyed_name(&slot))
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
