//! The cell's route register (`route/<cell>/`) and its journal (wave 46 R14): every change of a route is one entry of
//! a cell-scoped journal at the next position, and the route register is written only by settling journal entries.
//!
//! The store has single-key CAS, so the journal entry is the commit point and the route slot its settled projection:
//! - an entry is created at the position after the journal's tip, and only after the tip is settled, so the route
//!   register a writer decides on holds every entry below the one it appends, and no entry is ever skipped;
//! - an entry names the exact slot state it applies over (`RoutePrior`), which no other state of that slot ever
//!   carries (a route state carries its own position; a vacancy carries a fresh nonce), so settling is idempotent
//!   and a late settler never applies an entry twice or over a later state;
//! - a route is removed only by settling a `Gone` entry, and a new claim first leaves a fresh vacancy to apply over.
//! The journal keeps its newest [`ROUTE_JOURNAL_RETAINED`] entries; a reader resuming below its floor re-lists.

use futures::{StreamExt, TryStreamExt, stream};
use rtdb_store::register::{CasOutcome, Cell, DEFAULT_CAS_BUDGET, Db, Pool, RegisterKey, UpdateOutcome};
use rtdb_value::error::{Anomaly, Result};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::{ControlFamily, ControlRecords, RouteGeneration, RouteRecord, RouteStamp};

/// The newest route changes the journal keeps: a reader more changes than this behind the tip re-lists.
pub const ROUTE_JOURNAL_RETAINED: u64 = 1 << 20;

/// The most entries below the floor one append trims, so the journal's retained length stays bounded.
const TRIM_STEP: u64 = 4;

/// The most journal positions one route transition contends for before it is refused `LIFECYCLE_CONFLICT`.
const APPEND_BUDGET: usize = 64;

/// The most route register reads in flight at once.
const ROUTE_READS: usize = 32;

/// The most journal keys one tip search lists at once.
const TIP_PAGE: usize = 256;

/// A position of the route journal. Positions are consecutive from 1; [`RoutePosition::ORIGIN`] is before the first.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct RoutePosition(pub u64);

impl RoutePosition {
    pub const ORIGIN: Self = Self(0);

    pub fn next(self) -> Self { Self(self.0.saturating_add(1)) }
}

/// What the route register holds under a name.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum RouteSlot {
    /// No route yet: a claim leaves a vacancy, with a nonce no other vacancy carries, to apply its entry over.
    Vacant { nonce: Uuid },
    Routed(RouteRecord),
}

impl RouteSlot {
    fn identity(&self) -> RoutePrior {
        match self {
            Self::Vacant { nonce } => RoutePrior::Vacant { nonce: *nonce },
            Self::Routed(route) => RoutePrior::At { position: route.position },
        }
    }
}

/// The exact slot state a journal entry applies over.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum RoutePrior {
    Vacant { nonce: Uuid },
    At { position: RoutePosition },
}

/// How one entry changes a database's route.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum RouteChange {
    /// A vacant name now routes to the database in `pool`, at generation 1.
    Claimed { pool: Pool },
    /// The database's route moved from `from` to `to`, at the next generation.
    Moved { from: Pool, to: Pool },
    /// The route that named the database in `pool` is gone: the database's disposal forgot it, or its name passed to
    /// another database.
    Gone { pool: Pool },
}

/// One change of the route register, journalled at `position`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
pub enum RouteEvent {
    Route {
        name: String,
        database: Db,
        incarnation: Uuid,
        generation: RouteGeneration,
        change: RouteChange,
        prior: RoutePrior,
    },
}

/// One route journal entry (`route-journal/<cell>/<position>`), created once and never rewritten.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RouteEntry {
    pub position: RoutePosition,
    pub event: RouteEvent,
}

impl RouteEntry {
    /// The route state settling this entry writes: `None` for a route that is gone.
    fn routed(&self) -> Option<RouteRecord> {
        let RouteEvent::Route { database, incarnation, generation, change, .. } = &self.event;
        match change {
            RouteChange::Claimed { pool } | RouteChange::Moved { to: pool, .. } => Some(RouteRecord {
                pool: pool.clone(),
                database: *database,
                incarnation: *incarnation,
                generation: *generation,
                position: self.position,
            }),
            RouteChange::Gone { .. } => None,
        }
    }
}

/// The journal's bounds (`route-journal-bounds/<cell>/bounds`): `floor` is the oldest retained position, and
/// `through` a lower bound of the newest, advanced after each append.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RouteJournalBounds {
    pub floor: RoutePosition,
    pub through: RoutePosition,
}

impl Default for RouteJournalBounds {
    fn default() -> Self { Self { floor: RoutePosition(1), through: RoutePosition::ORIGIN } }
}

/// One read of the route journal after an exclusive cursor.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RouteChanges {
    /// The entries at the positions after the cursor, consecutive and in order; empty when the cursor is the tip.
    Page(Vec<RouteEntry>),
    /// The cursor lies below the oldest retained position: the reader re-lists the routes and resumes from there.
    Expired { floor: RoutePosition },
    /// The cursor names a position the journal has not reached.
    Ahead { tip: RoutePosition },
}

/// One page of the route register as it stood at `position` or later.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RouteSnapshot {
    /// The settled journal position the listing started at: a reader follows the journal after it.
    pub position: RoutePosition,
    pub routes: Vec<RouteRecord>,
    /// The last route key the page examined, when more may follow.
    pub after: Option<String>,
}

/// One step of a route transition, decided against the route as it stands once every journalled change is settled.
pub(crate) enum RouteStep<T> {
    /// Nothing to change: the transition is complete.
    Done(T),
    /// The vacant name routes to `database` in `pool`.
    Claim { pool: Pool, database: Db },
    /// The route moves to `to`.
    Move { to: Pool },
    /// The route is gone.
    Vacate,
}

fn conflict(name: &str) -> Anomaly {
    Anomaly::from_code(crate::errors::LIFECYCLE_CONFLICT, format!("{name}'s route is contended; retry"))
}

fn unavailable(detail: impl Into<String>) -> Anomaly {
    Anomaly::from_code(crate::errors::ROUTE, detail.into())
}

impl ControlRecords {
    pub fn route_entry_key(&self, cell: &Cell, position: RoutePosition) -> Result<RegisterKey> {
        ControlFamily::RouteJournal.key(cell.as_str(), &[&format!("{:020}", position.0)])
    }

    pub fn route_bounds_key(&self, cell: &Cell) -> Result<RegisterKey> {
        ControlFamily::RouteJournalBounds.key(cell.as_str(), &["bounds"])
    }

    fn route_entry_position(key: &str) -> Result<RoutePosition> {
        key.rsplit('/')
            .next()
            .and_then(|segment| segment.parse::<u64>().ok())
            .map(RoutePosition)
            .ok_or_else(|| unavailable(format!("route journal key {key} names no position")))
    }

    /// The record a listing named, decoded under `family`'s format; `None` once it is gone.
    async fn listed<T: serde::de::DeserializeOwned>(&self, family: ControlFamily, key: &str) -> Result<Option<T>> {
        match self.store.get_tagged(key).await? {
            Some((bytes, _)) => Ok(Some(rtdb_store::register::decode_envelope(family.declaration().format(), &bytes)?)),
            None => Ok(None),
        }
    }

    pub async fn route_bounds(&self, cell: &Cell) -> Result<RouteJournalBounds> {
        Ok(self.route_journal_bounds().read(&self.route_bounds_key(cell)?).await?.map(|bounds| bounds.value).unwrap_or_default())
    }

    /// The journal's newest position: found by listing after the bounds' `through`, which never passes it. The tip
    /// is never trimmed, so an empty listing means `through` is the tip.
    pub async fn route_tip(&self, cell: &Cell) -> Result<RoutePosition> {
        let prefix = ControlFamily::RouteJournal.prefix(cell.as_str(), &[])?;
        let mut tip = self.route_bounds(cell).await?.through;
        loop {
            let after = (tip != RoutePosition::ORIGIN).then(|| self.route_entry_key(cell, tip)).transpose()?;
            let keys = self.store.list(prefix.as_str(), after.as_ref().map(RegisterKey::as_str), TIP_PAGE).await?;
            let Some(last) = keys.last() else { return Ok(tip) };
            tip = Self::route_entry_position(last)?;
            if keys.len() < TIP_PAGE {
                return Ok(tip);
            }
        }
    }

    /// Settles the journal's tip and answers its position: once it returns, the route register holds every entry at
    /// or below that position.
    pub async fn settle_route_tip(&self, cell: &Cell) -> Result<RoutePosition> {
        let tip = self.route_tip(cell).await?;
        if tip == RoutePosition::ORIGIN {
            return Ok(tip);
        }
        let entry = self.route_journal().read(&self.route_entry_key(cell, tip)?).await?.ok_or_else(|| {
            unavailable(format!("route journal entry {} was trimmed while it was the tip; retry", tip.0))
        })?;
        self.settle_route_entry(cell, &entry.value).await?;
        Ok(tip)
    }

    /// Applies `entry` to its route slot when the slot still holds the exact state the entry applies over; any other
    /// state means it was applied already, so a settle is idempotent.
    async fn settle_route_entry(&self, cell: &Cell, entry: &RouteEntry) -> Result<()> {
        let RouteEvent::Route { name, prior, .. } = &entry.event;
        let key = self.route_key_str(cell, name)?;
        let Some(slot) = self.routes().read(&key).await? else { return Ok(()) };
        if slot.value.identity() != *prior {
            return Ok(());
        }
        match entry.routed() {
            Some(route) => {
                let _ = self.routes().cas(&key, Some(&slot.tag), &RouteSlot::Routed(route)).await?;
            }
            None => {
                let _ = self.routes().delete_tagged(&key, &slot.tag).await?;
            }
        }
        Ok(())
    }

    /// Runs one route transition of `name` through the journal: each step is decided against the settled route,
    /// journalled at the position after the tip and settled, until `decide` answers `Done`.
    pub(crate) async fn transit_route<T>(
        &self,
        cell: &Cell,
        name: &str,
        mut decide: impl FnMut(Option<&RouteRecord>) -> Result<RouteStep<T>>,
    ) -> Result<T> {
        let key = self.route_key_str(cell, name)?;
        for _ in 0..APPEND_BUDGET {
            let tip = self.settle_route_tip(cell).await?;
            let slot = self.routes().read(&key).await?;
            let current = match slot.as_ref().map(|slot| &slot.value) {
                Some(RouteSlot::Routed(route)) => Some(route),
                Some(RouteSlot::Vacant { .. }) | None => None,
            };
            let (database, incarnation, generation, change) = match (decide(current)?, current) {
                (RouteStep::Done(value), _) => return Ok(value),
                (RouteStep::Claim { pool, database }, None) => {
                    rtdb_store::register::check_component(pool.as_str())?;
                    (database, Uuid::new_v4(), RouteGeneration::FIRST, RouteChange::Claimed { pool })
                }
                (RouteStep::Move { to }, Some(route)) => {
                    rtdb_store::register::check_component(to.as_str())?;
                    let change = RouteChange::Moved { from: route.pool.clone(), to };
                    (route.database, route.incarnation, route.generation.next(), change)
                }
                (RouteStep::Vacate, Some(route)) => {
                    (route.database, route.incarnation, route.generation, RouteChange::Gone { pool: route.pool.clone() })
                }
                (RouteStep::Claim { .. }, Some(_)) | (RouteStep::Move { .. } | RouteStep::Vacate, None) => {
                    return Err(unavailable(format!("{name}'s route transition does not apply to its route")));
                }
            };
            let prior = match slot {
                Some(slot) => slot.value.identity(),
                None => {
                    let nonce = Uuid::new_v4();
                    match self.routes().create(&key, &RouteSlot::Vacant { nonce }).await? {
                        CasOutcome::Applied(_) => RoutePrior::Vacant { nonce },
                        CasOutcome::Conflict => continue,
                    }
                }
            };
            let entry = RouteEntry {
                position: tip.next(),
                event: RouteEvent::Route { name: name.to_owned(), database, incarnation, generation, change, prior },
            };
            if let CasOutcome::Applied(_) = self.route_journal().create(&self.route_entry_key(cell, entry.position)?, &entry).await? {
                self.settle_route_entry(cell, &entry).await?;
                self.advance_route_journal(cell, entry.position).await?;
            }
        }
        Err(conflict(name))
    }

    /// After an append at `position`: raises `through` to it and the floor towards the retained window, then deletes
    /// the oldest entries below the floor. The floor rises before any delete, so a reader never mistakes a trimmed
    /// position for one not yet written. Contention leaves both for the next append.
    async fn advance_route_journal(&self, cell: &Cell, position: RoutePosition) -> Result<()> {
        let wanted = RoutePosition(position.0.saturating_sub(ROUTE_JOURNAL_RETAINED).saturating_add(1));
        let updated = self.route_journal_bounds().cas_update(&self.route_bounds_key(cell)?, DEFAULT_CAS_BUDGET, |current| {
            let current = current.copied().unwrap_or_default();
            let floor = current.floor.max(RoutePosition(current.floor.0.saturating_add(TRIM_STEP).min(wanted.0)));
            let next = RouteJournalBounds { floor, through: current.through.max(position) };
            Ok((next != current).then_some(next))
        }).await?;
        let floor = match updated {
            UpdateOutcome::Applied(bounds) => bounds.value.floor,
            UpdateOutcome::Unchanged(bounds) => bounds.map(|bounds| bounds.value).unwrap_or_default().floor,
            UpdateOutcome::Contended => return Ok(()),
        };
        let prefix = ControlFamily::RouteJournal.prefix(cell.as_str(), &[])?;
        for key in self.store.list(prefix.as_str(), None, (TRIM_STEP * 2) as usize).await? {
            if Self::route_entry_position(&key)? >= floor {
                break;
            }
            self.store.delete(&key).await?;
        }
        Ok(())
    }

    /// The journal entries after the exclusive cursor `after`, at most `limit`, at consecutive positions.
    pub async fn route_changes(&self, cell: &Cell, after: RoutePosition, limit: usize) -> Result<RouteChanges> {
        let floor = self.route_bounds(cell).await?.floor;
        if after.next() < floor {
            return Ok(RouteChanges::Expired { floor });
        }
        let prefix = ControlFamily::RouteJournal.prefix(cell.as_str(), &[])?;
        let start = (after != RoutePosition::ORIGIN).then(|| self.route_entry_key(cell, after)).transpose()?;
        let keys = self.store.list(prefix.as_str(), start.as_ref().map(RegisterKey::as_str), limit).await?;
        let entries: Vec<_> = stream::iter(keys)
            .map(|key| async move { self.listed::<RouteEntry>(ControlFamily::RouteJournal, &key).await })
            .buffered(ROUTE_READS)
            .try_collect()
            .await?;
        let mut expected = after.next();
        let mut changes = Vec::with_capacity(entries.len());
        for entry in entries {
            match entry {
                Some(entry) if entry.position == expected => {
                    changes.push(entry);
                    expected = expected.next();
                }
                // Entries are created in position order and trimmed from the oldest, so a hole is a trim that passed
                // the cursor while this page was read.
                _ => {
                    let floor = self.route_bounds(cell).await?.floor;
                    if after.next() < floor {
                        return Ok(RouteChanges::Expired { floor });
                    }
                    return Err(unavailable(format!("route journal position {} is missing; retry", expected.0)));
                }
            }
        }
        if changes.is_empty() {
            let tip = self.route_tip(cell).await?;
            if after > tip {
                return Ok(RouteChanges::Ahead { tip });
            }
        }
        Ok(RouteChanges::Page(changes))
    }

    /// One page of the route register, at most `limit` route keys after `after`. The first page (no `start`) settles
    /// the journal's tip and lists from it; a later page carries the first page's position.
    pub async fn route_snapshot(
        &self,
        cell: &Cell,
        start: Option<(RoutePosition, String)>,
        limit: usize,
    ) -> Result<RouteSnapshot> {
        let prefix = ControlFamily::Route.prefix(cell.as_str(), &[])?;
        let (position, after) = match start {
            Some((position, after)) => {
                if !after.starts_with(prefix.as_str()) {
                    return Err(unavailable("a route snapshot cursor names a key outside this cell's routes"));
                }
                (position, Some(after))
            }
            None => (self.settle_route_tip(cell).await?, None),
        };
        let keys = self.store.list(prefix.as_str(), after.as_deref(), limit).await?;
        let more = keys.len() == limit;
        let last = keys.last().cloned();
        let slots: Vec<_> = stream::iter(keys)
            .map(|key| async move { self.listed::<RouteSlot>(ControlFamily::Route, &key).await })
            .buffered(ROUTE_READS)
            .try_collect()
            .await?;
        let routes = slots
            .into_iter()
            .flatten()
            .filter_map(|slot| match slot {
                RouteSlot::Routed(route) => Some(route),
                RouteSlot::Vacant { .. } => None,
            })
            .collect();
        Ok(RouteSnapshot { position, routes, after: last.filter(|_| more) })
    }

    /// Forgets `name`'s route if it still holds the state a disposer observed (`stamp`).
    pub async fn forget_route(&self, cell: &Cell, name: &str, stamp: RouteStamp) -> Result<()> {
        self.transit_route(cell, name, |current| {
            Ok(match current {
                Some(route) if route.stamp() == stamp => RouteStep::Vacate,
                _ => RouteStep::Done(()),
            })
        })
        .await
    }
}

#[cfg(test)]
mod tests;
