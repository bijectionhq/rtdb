//! How late the row dues of a node's shards are, and whether anything works on those shards.
//!
//! It is kept from what the runner reads anyway, so a scrape reads nothing. The queue belongs to the pool and holds the dues
//! of every database, so one that no node has open counts as any other does.
//!
//! A due is late by the time that the keepers confirmed, as a fire itself judges it, and by no clock of the node: the last
//! witnessed lower bound, moved on by half of what the node has counted since. So the age is never too high for a fast or
//! wrong clock, and it is unknown until the first answer of the keepers.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use logkeeper_contract::effects::{Monotonic, Tick};
use parking_lot::Mutex;
use rtdb_store::register::Millis;

use super::millis;
use crate::due_queue::{DueBucket, DueKind, DueMarker, Retimed};

/// How often the keepers are asked for their time while row dues are fired.
const CONFIRM_EVERY: Duration = Duration::from_secs(60);
/// How long one question may hold up the shard that fired.
pub(super) const CONFIRM_WITHIN: Duration = Duration::from_secs(2);
/// How long a due that did not fire counts by its own deadline after its next fire is due. Another node may have ended it by then.
const HEARD_WITHIN: Millis = 600_000;
/// From when on a late row due is logged, and how often again.
const LOGGED_AFTER: Millis = 600_000;
const LOGGED_AGAIN: Millis = 3_600_000;
/// Of how many dues a new worker of a shard reads the deadlines, and for how long.
pub(super) const READ_AT_MOST: usize = 64;
pub(super) const READ_WITHIN: Duration = Duration::from_secs(2);

/// What a scrape answers.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RowDueReading {
    /// How long the oldest row due is past its time, by the time that the keepers confirmed; `None` while they confirmed none.
    pub late: Option<LateRowDues>,
    /// How long the shards were not listed, or one that the node owns was not worked on.
    pub idle_millis: Millis,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct LateRowDues {
    pub oldest_age_millis: Millis,
    /// The same of the dues that wait for a database that is suspended, resumes or moves.
    pub oldest_waiting_age_millis: Millis,
}

pub(super) struct RowDueWatch {
    monotonic: Arc<dyn Monotonic>,
    watched: Mutex<Watched>,
}

struct Watched {
    confirmed: Option<(Millis, Tick)>,
    asked: Option<Tick>,
    listed: Tick,
    shards: BTreeMap<DueBucket, Shard>,
    /// The row dues that were fired and still stand. A claim can give an item a new id, and its subject stays.
    standing: BTreeMap<(&'static str, String), Standing>,
}

struct Shard {
    served: bool,
    since: Tick,
    /// The time of the first row due that the queue holds, as its worker saw it last.
    first: Option<Millis>,
}

struct Standing {
    deadline: Millis,
    shard: DueBucket,
    waits: bool,
    until: Millis,
    logged: Option<Millis>,
}

pub(super) fn is_row_due(marker: &DueMarker) -> bool {
    matches!(marker.kind, DueKind::RowDeadline | DueKind::RowExpiry) && marker.at > 0
}

fn item(marker: &DueMarker) -> (&'static str, String) { (marker.kind.as_str(), marker.subject().to_owned()) }

impl Watched {
    fn confirmed_now(&self, now: Tick) -> Option<Millis> {
        self.confirmed.map(|(at, seen)| at.saturating_add(millis(now.saturating_duration_since(seen) / 2)))
    }
}

impl RowDueWatch {
    pub(super) fn new(monotonic: Arc<dyn Monotonic>) -> Self {
        let listed = monotonic.now();
        Self {
            monotonic,
            watched: Mutex::new(Watched { confirmed: None, asked: None, listed, shards: BTreeMap::new(), standing: BTreeMap::new() }),
        }
    }

    /// The node read which shards it owns.
    pub(super) fn listed<'a>(&self, owned: impl Iterator<Item = &'a DueBucket>) {
        let now = self.monotonic.now();
        let mut watched = self.watched.lock();
        let mut before = std::mem::take(&mut watched.shards);
        watched.shards = owned
            .map(|shard| (shard.clone(), before.remove(shard).unwrap_or(Shard { served: false, since: now, first: None })))
            .collect();
        // A worker that is not revoked yet still works on what it was given.
        watched.shards.extend(before.into_iter().filter(|(_, shard)| shard.served));
        watched.listed = now;
    }

    pub(super) fn serves(&self, shard: &DueBucket, served: bool) {
        let since = self.monotonic.now();
        let mut watched = self.watched.lock();
        let first = watched.shards.get(shard).and_then(|shard| shard.first);
        watched.shards.insert(shard.clone(), Shard { served, since, first });
    }

    /// The worker of `shard` sees its first row due at `first`.
    pub(super) fn first(&self, shard: &DueBucket, first: Option<Millis>) {
        if let Some(shard) = self.watched.lock().shards.get_mut(shard) { shard.first = first; }
    }

    /// Whether the keepers are to be asked for their time now. It answers so once in [`CONFIRM_EVERY`].
    pub(super) fn asks(&self) -> bool {
        let now = self.monotonic.now();
        let mut watched = self.watched.lock();
        let asks = watched.asked.is_none_or(|asked| now.saturating_duration_since(asked) >= CONFIRM_EVERY);
        if asks { watched.asked = Some(now); }
        asks
    }

    /// The keepers witnessed that `at_micros` has passed.
    pub(super) fn confirm(&self, at_micros: i64) {
        let at = at_micros.div_euclid(1_000);
        let now = self.monotonic.now();
        let mut watched = self.watched.lock();
        if watched.confirmed_now(now).is_none_or(|known| known < at) { watched.confirmed = Some((at, now)); }
    }

    /// The due of `marker` is done, or waits for a new time.
    pub(super) fn ended(&self, marker: &DueMarker) {
        if is_row_due(marker) { self.watched.lock().standing.remove(&item(marker)); }
    }

    /// The due of `marker` stands past its time: `held` is what the queue holds of it, and `again` bounds when more is heard
    /// of it. `waits`: it waits for its database; `None` while its act runs.
    pub(super) fn stands(&self, marker: &DueMarker, held: &Retimed, waits: Option<bool>, now: Millis, again: Millis, code: &str) {
        if !is_row_due(marker) { return; }
        let mut watched = self.watched.lock();
        let confirmed = watched.confirmed_now(self.monotonic.now());
        watched.standing.retain(|_, due| now < due.until);
        let (logged, waited) = watched.standing.get(&item(marker)).map_or((None, false), |due| (due.logged, due.waits));
        let waits = waits.unwrap_or(waited);
        let age = confirmed.map_or(0, |confirmed| confirmed.saturating_sub(held.deadline));
        let logs = age >= LOGGED_AFTER && logged.is_none_or(|logged| age.saturating_sub(logged) >= LOGGED_AGAIN);
        watched.standing.insert(item(marker), Standing {
            deadline: held.deadline, shard: held.work.bucket().clone(), waits, until: again.saturating_add(HEARD_WITHIN),
            logged: if logs { Some(age) } else { logged },
        });
        drop(watched);
        if logs {
            let table = held.payload.as_deref().and_then(|payload| serde_json::from_str::<rtdb_row_deadlines::EventTimer>(payload).ok())
                .map(|timer| timer.table.to_string()).unwrap_or_default();
            let database = marker.db().map(|db| db.to_string()).unwrap_or_default();
            tracing::warn!(database, table, kind = marker.kind.as_str(), minutes = age / 60_000, waits, code, "A row due is past its time and did not fire");
        }
    }

    /// The queue holds the due of `marker` for `deadline`, and under a later time, since an attempt before this worker did not
    /// end it. What this node heard of it itself stays.
    pub(super) fn found(&self, marker: &DueMarker, deadline: Millis, shard: &DueBucket, waits: bool, again: Millis) {
        if !is_row_due(marker) || deadline >= marker.at { return; }
        self.watched.lock().standing.entry(item(marker)).or_insert_with(|| Standing {
            deadline, shard: shard.clone(), waits, until: again.saturating_add(HEARD_WITHIN), logged: None,
        });
    }

    /// `owns`: whether the node still takes the dues of a shard.
    pub(super) fn reading(&self, wall: Millis, owns: impl Fn(&DueBucket) -> bool) -> RowDueReading {
        let now = self.monotonic.now();
        let watched = self.watched.lock();
        let since = |at: Tick| millis(now.saturating_duration_since(at));
        let idle_millis = watched.shards.iter().filter(|(name, shard)| !shard.served && owns(name))
            .map(|(_, shard)| since(shard.since)).fold(since(watched.listed), Millis::max);
        let late = watched.confirmed_now(now).map(|confirmed| {
            let age = |at: Millis| confirmed.saturating_sub(at).max(0);
            let mut late = LateRowDues {
                oldest_age_millis: watched.shards.iter().filter(|(name, _)| owns(name))
                    .filter_map(|(_, shard)| shard.first).map(age).max().unwrap_or(0),
                oldest_waiting_age_millis: 0,
            };
            for due in watched.standing.values().filter(|due| wall < due.until && owns(&due.shard)) {
                let oldest = if due.waits { &mut late.oldest_waiting_age_millis } else { &mut late.oldest_age_millis };
                *oldest = age(due.deadline).max(*oldest);
            }
            late
        });
        RowDueReading { late, idle_millis }
    }
}
