//! Passive decisions over row timers, removals and page sweeps.
#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::disallowed_methods, clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod deadline_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod head_fence;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod sweep_run;

use std::collections::{BTreeMap, BTreeSet};
use rtdb_attachment::timer::DueTarget;
use rtdb_history::row_deadline::{KeyNamespace, RowAddress, Slots, row_prefix};
use rtdb_value::{id::TableRef, index_key::ordered_instant};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

pub use head_fence::fences_publication;

/// One automatic expiry of a typed row. Multiple valid-time slices can share a deadline.
#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExpiryDeadline {
    pub row: RowAddress,
    pub at_micros: i64,
}

impl ExpiryDeadline {
    pub fn row(row: RowAddress, at_micros: i64) -> Self {
        Self { row, at_micros }
    }

    pub fn time_key(&self) -> Vec<u8> {
        let mut key = KeyNamespace::AutomaticByTime.key();
        key.extend_from_slice(&ordered_instant(self.at_micros));
        key.extend_from_slice(&row_prefix(&self.row));
        key
    }

    pub fn row_key(&self) -> Vec<u8> {
        let mut key = automatic_prefix(row_prefix(&self.row));
        key.extend_from_slice(&ordered_instant(self.at_micros));
        key
    }
}

pub fn automatic_prefix(key: Vec<u8>) -> Vec<u8> {
    KeyNamespace::AutomaticByRow.retag(key)
}

/// One row-deadline slot as the index holds it: the row's table and key, the deadline role, its Store-microsecond time,
/// and the event id it fires under. It holds the row's key, so it stays in memory and in the sealed index. What the pool
/// stores is its [`rtdb_attachment::timer::EventTimer`].
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct RowDeadlineTimer {
    pub table: TableRef,
    pub row_key: Vec<u8>,
    pub role: String,
    pub at_micros: i64,
    pub event_id: Uuid,
    pub target: DueTarget,
}

/// The rows a decided write removes (NoDeadlineOutlivesItsRow): each row it deletes or whose visible version it erases,
/// and each table it drops, every row of which it removes. Every row deadline on a removed row ends in the same
/// decision: each index stages its removal before the write's own deadline edits.
///
/// `slots` are the deadlines of rows that the write leaves in place, which ended because their row showed an erased version
/// since they were armed ([`rtdb_history::row_deadline::ended_slot`]). The write says so, and an arm of the same row that came
/// after that stands.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct RowRemovals {
    pub rows: BTreeSet<RowAddress>,
    pub tables: BTreeSet<TableRef>,
    pub slots: BTreeSet<(RowAddress, String)>,
}

impl RowRemovals {
    pub fn is_empty(&self) -> bool { deadline_step::removals_empty(self.rows.is_empty(), self.tables.is_empty(), self.slots.is_empty()) }

    /// Whether `row` is removed, alone or with its table.
    pub fn removes(&self, row: &RowAddress) -> bool { deadline_step::row_is_removed(self.rows.contains(row), self.tables.contains(&row.table)) }
}

pub fn armed_timers(slots: &BTreeMap<RowAddress, Slots>) -> Vec<RowDeadlineTimer> {
    let mut timers = Vec::new();
    for (row, entry) in slots {
        for (role, armed) in entry.armed() {
            timers.push(RowDeadlineTimer {
                target: DueTarget::Unsharded,
                table: row.table.clone(), row_key: row.row_key.clone(), role: role.to_owned(),
                at_micros: armed.at_micros, event_id: armed.event_id,
            });
        }
    }
    timers
}

/// The timers a rewind from `held` to `restored` arms. A slot it leaves as it was keeps the timer its own append armed.
pub fn rearmed_timers(held: &BTreeMap<RowAddress, Slots>, restored: &BTreeMap<RowAddress, Slots>) -> Vec<RowDeadlineTimer> {
    let mut timers = armed_timers(restored);
    timers.retain(|timer| {
        let row = RowAddress { table: timer.table.clone(), row_key: timer.row_key.clone() };
        held.get(&row).map_or(true, |slots| slots.armed().all(|(role, armed)| {
            deadline_step::should_rearm_timer(true, role == timer.role, armed.event_id == timer.event_id, armed.at_micros == timer.at_micros)
        }))
    });
    timers
}

/// The fired slots a rewind from `held` to `restored` brings back, each as the deadline it was armed as.
pub fn refired_timers(held: &BTreeMap<RowAddress, Slots>, restored: &BTreeMap<RowAddress, Slots>) -> Vec<RowDeadlineTimer> {
    let standing: std::collections::BTreeSet<_> = pending_timers(held).into_iter().map(|timer| timer.event_id).collect();
    let mut timers = pending_timers(restored);
    timers.retain(|timer| !standing.contains(&timer.event_id));
    timers
}

/// The fired slots of `slots` still pending, each as the deadline it was armed as (row, purpose, time and event).
pub fn pending_timers(slots: &BTreeMap<RowAddress, Slots>) -> Vec<RowDeadlineTimer> {
    let mut timers = Vec::new();
    for (row, entry) in slots {
        for (role, fired) in entry.pending() {
            timers.push(RowDeadlineTimer {
                target: DueTarget::Unsharded,
                table: row.table.clone(), row_key: row.row_key.clone(), role: role.to_owned(),
                at_micros: fired.armed.at_micros, event_id: fired.armed.event_id,
            });
        }
    }
    timers
}
