//! The cell's route register (`route/<cell>/`) and its journal (wave 46 R14): every change of a route is one entry of
//! a cell-scoped journal at the next position, and the route register is written only by settling journal entries.
//!
//! The journal tip is the commit point, replaced by CAS on one permanent key.
//! The accepted entry is materialized in the feed and applied to the route or closure register before the next CAS.
//! A route state carries the position that wrote it, and a vacancy a fresh nonce, so a late settler cannot apply an
//! entry over a later state.
//! A pool closure and every route admission contend on the same tag, even after old feed keys have been trimmed.
//! The journal keeps its newest [`ROUTE_JOURNAL_RETAINED`] entries; a reader resuming below its floor re-lists.

use futures::{StreamExt, TryStreamExt, stream};
use rtdb_store::register::{CasOutcome, Cell, Db, Pool, RegisterKey, Tagged};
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
    /// The source remains routed while the move holds admission to its destination.
    Moving { route: RouteRecord, to: Pool, position: RoutePosition },
    /// The old route is gone and the successor's claim is already admitted.
    Replacing { pool: Pool, database: Db, position: RoutePosition },
}

impl RouteSlot {
    fn identity(&self) -> RoutePrior {
        match self {
            Self::Vacant { nonce } => RoutePrior::Vacant { nonce: *nonce },
            Self::Routed(route) => RoutePrior::At { position: route.position },
            Self::Moving { position, .. } | Self::Replacing { position, .. } => RoutePrior::At { position: *position },
        }
    }

    pub(super) fn routed(&self) -> Option<&RouteRecord> {
        match self {
            Self::Routed(route) | Self::Moving { route, .. } => Some(route),
            Self::Vacant { .. } | Self::Replacing { .. } => None,
        }
    }

    fn names_pool(&self, pool: &Pool) -> bool {
        self.routed().is_some_and(|route| route.pool == *pool)
            || match self {
                Self::Moving { to, .. } => to == pool,
                Self::Replacing { pool: to, .. } => to == pool,
                Self::Vacant { .. } | Self::Routed(_) => false,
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
    /// The destination is held before the source seals its terminal move.
    MoveReserved { from: Pool, to: Pool },
    /// The feed observes Gone; the slot keeps the already-admitted successor until its Claimed event.
    Replaced { from: Pool, to: Pool, successor: Db },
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
    PoolClosed { pool: Pool },
}

/// One route journal entry (`route-journal/<cell>/<position>`), created once and never rewritten.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RouteEntry {
    pub position: RoutePosition,
    pub event: RouteEvent,
}

/// The permanent projection of a pool closure, retained when its feed event expires.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClosedRoutePool {
    pub pool: Pool,
    pub position: RoutePosition,
}

/// The journal's permanent CAS register (`route-journal-bounds/<cell>/bounds`).
/// `floor` is the oldest retained position and `through` the last accepted position when `entry` is present.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RouteJournalBounds {
    pub floor: RoutePosition,
    pub through: RoutePosition,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub entry: Option<RouteEntry>,
}

impl Default for RouteJournalBounds {
    fn default() -> Self { Self { floor: RoutePosition(1), through: RoutePosition::ORIGIN, entry: None } }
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
    pub closed_pools: Vec<ClosedRoutePool>,
    /// The last route key the page examined, when more may follow.
    pub after: Option<String>,
}

/// One step of a route transition, decided against the route as it stands once every journalled change is settled.
pub(crate) enum RouteStep<T> {
    /// Nothing to change: the transition is complete.
    Done(T),
    /// The vacant name routes to `database` in `pool`.
    Claim { pool: Pool, database: Db },
    /// Admit a pool move before the source seals.
    ReserveMove { to: Pool },
    /// End the old route and admit the successor's claim in the same journal append.
    Replace { pool: Pool, database: Db },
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
        if let Some(bounds) = self.route_journal_bounds().read(&self.route_bounds_key(cell)?).await? {
            return Ok(bounds.value);
        }
        let prefix = ControlFamily::RouteJournal.prefix(cell.as_str(), &[])?;
        let first = self.store.list(prefix.as_str(), None, 1).await?;
        let floor = first.first().map_or(Ok(RoutePosition(1)), |key| Self::route_entry_position(key))?;
        Ok(RouteJournalBounds { floor, ..RouteJournalBounds::default() })
    }

    /// Finds the tip from the previous materialized journal when initializing the CAS register.
    async fn materialized_route_tip(&self, cell: &Cell, mut tip: RoutePosition) -> Result<RoutePosition> {
        let prefix = ControlFamily::RouteJournal.prefix(cell.as_str(), &[])?;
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

    pub async fn route_tip(&self, cell: &Cell) -> Result<RoutePosition> {
        let bounds = self.route_bounds(cell).await?;
        if bounds.entry.is_some() {
            Ok(bounds.through)
        } else {
            self.materialized_route_tip(cell, bounds.through).await
        }
    }

    pub async fn settle_route_tip(&self, cell: &Cell) -> Result<RoutePosition> {
        Ok(self.settled_route_tip(cell).await?.0)
    }

    /// Returns the settled position and the *same* observation of the CAS register.
    async fn settled_route_tip(&self, cell: &Cell) -> Result<(RoutePosition, Option<Tagged<RouteJournalBounds>>)> {
        let observed = self.route_journal_bounds().read(&self.route_bounds_key(cell)?).await?;
        let initial = RouteJournalBounds::default();
        let bounds = observed.as_ref().map_or(&initial, |bounds| &bounds.value);
        let tip = if let Some(entry) = &bounds.entry {
            self.project_route_entry(cell, entry).await?;
            entry.position
        } else {
            let tip = self.materialized_route_tip(cell, bounds.through).await?;
            if tip != RoutePosition::ORIGIN {
                let entry = self.route_journal().read(&self.route_entry_key(cell, tip)?).await?.ok_or_else(|| {
                    unavailable(format!("route journal entry {} was trimmed while it was the tip", tip.0))
                })?;
                self.settle_route_entry(cell, &entry.value).await?;
            }
            tip
        };
        Ok((tip, observed))
    }

    async fn project_route_entry(&self, cell: &Cell, entry: &RouteEntry) -> Result<()> {
        let key = self.route_entry_key(cell, entry.position)?;
        if self.route_journal().read(&key).await?.is_none() {
            self.settle_route_entry(cell, entry).await?;
            if self.route_bounds(cell).await?.floor <= entry.position {
                let _ = self.route_journal().create(&key, entry).await?;
            }
        }
        Ok(())
    }

    /// The materialized feed position a read-only pool may use to begin its snapshot.
    async fn snapshot_route_tip(&self, cell: &Cell) -> Result<RoutePosition> {
        let bounds = self.route_bounds(cell).await?;
        let tip = if let Some(entry) = bounds.entry {
            if self.route_journal().read(&self.route_entry_key(cell, entry.position)?).await?.is_some() {
                return Ok(entry.position);
            }
            entry.position
        } else {
            // Before the first control CAS, the last R14 entry may still need settlement.
            self.materialized_route_tip(cell, bounds.through).await?
        };
        Ok(RoutePosition(tip.0.saturating_sub(1)))
    }

    /// Applies `entry` to its route slot when the slot still holds the exact state the entry applies over; any other
    /// state means it was applied already, so a settle is idempotent.
    async fn settle_route_entry(&self, cell: &Cell, entry: &RouteEntry) -> Result<()> {
        let (name, prior, database, incarnation, generation, change) = match &entry.event {
            RouteEvent::Route { name, prior, database, incarnation, generation, change } => {
                (name, prior, database, incarnation, generation, change)
            }
            RouteEvent::PoolClosed { pool } => {
                let closed = ClosedRoutePool { pool: pool.clone(), position: entry.position };
                let _ = self.route_pool_closures().create(&self.route_pool_closure_key(cell, pool)?, &closed).await?;
                return Ok(());
            }
        };
        let key = self.route_key_str(cell, name)?;
        let Some(slot) = self.routes().read(&key).await? else { return Ok(()) };
        if slot.value.identity() != *prior {
            return Ok(());
        }
        let next = match change {
            RouteChange::Claimed { pool } | RouteChange::Moved { to: pool, .. } => RouteSlot::Routed(RouteRecord {
                pool: pool.clone(),
                database: *database,
                incarnation: *incarnation,
                generation: *generation,
                position: entry.position,
            }),
            RouteChange::MoveReserved { to, .. } => {
                let route = slot.value.routed().ok_or_else(|| unavailable("Move reservation applies to an absent route"))?;
                RouteSlot::Moving { route: route.clone(), to: to.clone(), position: entry.position }
            }
            RouteChange::Replaced { to, successor, .. } => {
                RouteSlot::Replacing { pool: to.clone(), database: *successor, position: entry.position }
            }
            RouteChange::Gone { .. } => {
                let _ = self.routes().delete_tagged(&key, &slot.tag).await?;
                return Ok(());
            }
        };
        let _ = self.routes().cas(&key, Some(&slot.tag), &next).await?;
        Ok(())
    }

    /// Runs one route transition of `name` through the journal: each step is decided against the settled route,
    /// journalled at the position after the tip and settled, until `decide` answers `Done`.
    pub(crate) async fn transit_route<T>(
        &self,
        cell: &Cell,
        name: &str,
        mut decide: impl FnMut(Option<&RouteSlot>) -> Result<RouteStep<T>>,
    ) -> Result<T> {
        let key = self.route_key_str(cell, name)?;
        for _ in 0..APPEND_BUDGET {
            let (tip, observed) = self.settled_route_tip(cell).await?;
            let slot = self.routes().read(&key).await?;
            let state = slot.as_ref().map(|slot| &slot.value);
            let current = state.and_then(RouteSlot::routed);
            let step = match state {
                Some(RouteSlot::Replacing { pool, database, .. }) => {
                    RouteStep::Claim { pool: pool.clone(), database: *database }
                }
                _ => decide(state)?,
            };
            if let Some(RouteSlot::Moving { to, .. }) = state {
                match &step {
                    RouteStep::Done(_) | RouteStep::Vacate => {}
                    RouteStep::Move { to: destination } if to == destination => {}
                    _ => return Err(conflict(name)),
                }
            }
            let (database, incarnation, generation, change) = match (step, current) {
                (RouteStep::Done(value), _) => return Ok(value),
                (RouteStep::Claim { pool, database }, None) => {
                    self.require_open_route_pool(cell, &pool).await?;
                    (database, Uuid::new_v4(), RouteGeneration::FIRST, RouteChange::Claimed { pool })
                }
                (RouteStep::Move { to }, Some(route)) => {
                    self.require_open_route_pool(cell, &to).await?;
                    let change = RouteChange::Moved { from: route.pool.clone(), to };
                    (route.database, route.incarnation, route.generation.next(), change)
                }
                (RouteStep::ReserveMove { to }, Some(route)) => {
                    self.require_open_route_pool(cell, &to).await?;
                    let change = RouteChange::MoveReserved { from: route.pool.clone(), to };
                    (route.database, route.incarnation, route.generation, change)
                }
                (RouteStep::Replace { pool, database }, Some(route)) => {
                    self.require_open_route_pool(cell, &pool).await?;
                    let change = RouteChange::Replaced { from: route.pool.clone(), to: pool, successor: database };
                    (route.database, route.incarnation, route.generation, change)
                }
                (RouteStep::Vacate, Some(route)) => {
                    (route.database, route.incarnation, route.generation, RouteChange::Gone { pool: route.pool.clone() })
                }
                _ => return Err(unavailable(format!("{name}'s route transition does not apply to its route"))),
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
            self.append_route_entry(cell, observed.as_ref(), &entry).await?;
        }
        Err(conflict(name))
    }

    async fn append_route_entry(
        &self,
        cell: &Cell,
        observed: Option<&Tagged<RouteJournalBounds>>,
        entry: &RouteEntry,
    ) -> Result<bool> {
        let wanted = entry.position.0.saturating_sub(ROUTE_JOURNAL_RETAINED).saturating_add(1);
        let previous_floor = match observed {
            Some(bounds) => bounds.value.floor,
            None => self.route_bounds(cell).await?.floor,
        };
        let floor = RoutePosition(previous_floor.0.max(previous_floor.0.saturating_add(TRIM_STEP).min(wanted)));
        let next = RouteJournalBounds { floor, through: entry.position, entry: Some(entry.clone()) };
        let tag = observed.map(|bounds| &bounds.tag);
        match self.route_journal_bounds().cas(&self.route_bounds_key(cell)?, tag, &next).await? {
            CasOutcome::Conflict => Ok(false),
            CasOutcome::Applied(_) => {
                self.project_route_entry(cell, entry).await?;
                if floor > RoutePosition(1) {
                    self.trim_route_journal(cell, floor).await?;
                }
                Ok(true)
            }
        }
    }

    fn route_pool_closure_key(&self, cell: &Cell, pool: &Pool) -> Result<RegisterKey> {
        ControlFamily::RoutePoolClosure.key(cell.as_str(), &[pool.as_str()])
    }

    pub(crate) async fn require_open_route_pool(&self, cell: &Cell, pool: &Pool) -> Result<()> {
        if self.route_pool_closures().read(&self.route_pool_closure_key(cell, pool)?).await?.is_some() {
            return Err(Anomaly::from_code(crate::errors::POOL_CLOSED, format!("Pool {pool} is closed")));
        }
        Ok(())
    }

    /// The closure and incoming route writes contend for the same next journal key.
    /// An empty scan authorizes the closure only if nobody appended against that tip first.
    pub(crate) async fn retire_route_pool(&self, cell: &Cell, pool: &Pool) -> Result<RoutePosition> {
        let key = self.route_pool_closure_key(cell, pool)?;
        for _ in 0..APPEND_BUDGET {
            let (tip, observed) = self.settled_route_tip(cell).await?;
            if let Some(closed) = self.route_pool_closures().read(&key).await? {
                return Ok(closed.value.position);
            }
            if self.route_pool_has_entries(cell, pool).await? {
                return Err(Anomaly::from_code(crate::errors::POOL_NOT_EMPTY, format!("A route still names pool {pool}")));
            }
            let entry = RouteEntry {
                position: tip.next(),
                event: RouteEvent::PoolClosed { pool: pool.clone() },
            };
            if self.append_route_entry(cell, observed.as_ref(), &entry).await? {
                return Ok(entry.position);
            }
        }
        Err(Anomaly::from_code(crate::errors::LIFECYCLE_CONFLICT, format!("Pool {pool}'s retirement is contended; retry")))
    }

    async fn route_pool_has_entries(&self, cell: &Cell, pool: &Pool) -> Result<bool> {
        let prefix = ControlFamily::Route.prefix(cell.as_str(), &[])?;
        let mut after: Option<String> = None;
        loop {
            let keys = self.store.list(prefix.as_str(), after.as_deref(), TIP_PAGE).await?;
            let mut slots = stream::iter(keys.iter())
                .map(|key| self.listed::<RouteSlot>(ControlFamily::Route, key))
                .buffered(ROUTE_READS);
            while let Some(slot) = slots.try_next().await? {
                if slot.is_some_and(|slot| slot.names_pool(pool)) {
                    return Ok(true);
                }
            }
            drop(slots);
            if keys.len() < TIP_PAGE {
                return Ok(false);
            }
            after = keys.into_iter().last();
        }
    }

    /// The CAS raised the floor before a trim deletes any old page keys.
    async fn trim_route_journal(&self, cell: &Cell, floor: RoutePosition) -> Result<()> {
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
        let bounds = self.route_bounds(cell).await?;
        let floor = bounds.floor;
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
        // A control process can stop after its CAS. Its accepted tip is readable from the
        // CAS register until a control process publishes it to the immutable feed.
        if changes.len() < limit
            && let Some(entry) = bounds.entry
            && entry.position == expected
        {
            changes.push(entry);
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
        let routes_prefix = ControlFamily::Route.prefix(cell.as_str(), &[])?;
        let closures_prefix = ControlFamily::RoutePoolClosure.prefix(cell.as_str(), &[])?;
        let (position, after) = match start {
            Some((position, after)) => {
                if !after.starts_with(routes_prefix.as_str()) && !after.starts_with(closures_prefix.as_str()) {
                    return Err(unavailable("a route snapshot cursor names a key outside this cell's routes"));
                }
                (position, Some(after))
            }
            None => (self.snapshot_route_tip(cell).await?, None),
        };
        let closure_after = after.as_deref().filter(|key| key.starts_with(closures_prefix.as_str()));
        let mut routes = Vec::new();
        let mut remaining = limit;
        if closure_after.is_none() {
            let keys = self.store.list(routes_prefix.as_str(), after.as_deref(), limit).await?;
            remaining -= keys.len();
            routes = stream::iter(keys.iter())
                .map(|key| self.listed::<RouteSlot>(ControlFamily::Route, key))
                .buffered(ROUTE_READS)
                .try_filter_map(|slot| async move { Ok(slot.and_then(|slot| slot.routed().cloned())) })
                .try_collect()
                .await?;
            if remaining == 0 {
                return Ok(RouteSnapshot { position, routes, closed_pools: Vec::new(), after: keys.into_iter().last() });
            }
        }
        let keys = self.store.list(closures_prefix.as_str(), closure_after, remaining).await?;
        let closed_pools = stream::iter(keys.iter())
            .map(|key| self.listed::<ClosedRoutePool>(ControlFamily::RoutePoolClosure, key))
            .buffered(ROUTE_READS)
            .try_filter_map(|closed| async move { Ok(closed) })
            .try_collect()
            .await?;
        let after = if keys.len() == remaining { keys.into_iter().last() } else { None };
        Ok(RouteSnapshot { position, routes, closed_pools, after })
    }

    /// Forgets `name`'s route if it still holds the state a disposer observed (`stamp`).
    pub async fn forget_route(&self, cell: &Cell, name: &str, stamp: RouteStamp) -> Result<()> {
        self.transit_route(cell, name, |current| {
            Ok(match current.and_then(RouteSlot::routed) {
                Some(route) if route.stamp() == stamp => RouteStep::Vacate,
                _ => RouteStep::Done(()),
            })
        })
        .await
    }
}

#[cfg(test)]
mod tests;
