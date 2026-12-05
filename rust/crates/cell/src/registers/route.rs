//! Routes name the pool and service tier for a name in a cell.

use std::fmt;
use std::time::Duration;

use rtdb_value::error::{Anomaly, AnomalyCategory, Result};
use serde::{Deserialize, Serialize};

use super::{Tagged, cas_at, component, read_at, routing_hash};
use rtdb_store::directory::{Cell, Db, Pool};
use rtdb_store::directory::RegisterObjects;
use rtdb_store::{PutOutcome, Tag};


/// `route/<cell>/v2/<hh>/<name>`: the pool a name lives in, and its tier. Written by pool lifecycle acts and the operator API.
///
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RouteRecord {
    pub pool: Pool,
    pub tier: Tier,
}

impl RouteRecord {
    pub fn new(pool: Pool, tier: Tier) -> Self { Self { pool, tier } }
}

const ROUTE_FORMAT: u32 = 3;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct RouteEntry {
    pub generation: uuid::Uuid,
    pub claimant: Option<Db>,
    pub route: RouteRecord,
}

const DAY: Duration = Duration::from_secs(86_400);

/// A name's service tier (owner decision O7), carried on its route. It bounds the history window: `Free` keeps at most
/// one day of superseded versions, `Standard` at most 35 days (storage's `MAX_HISTORY_WINDOW`). Only the control
/// process writes it; the node that applies a window re-reads it from the route.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Tier {
    Free,
    #[default]
    Standard,
}

impl Tier {
    /// The widest history window the tier allows: 1 day for `Free`, 35 days for `Standard`.
    pub const fn max_history_window(self) -> Duration {
        match self {
            Self::Free => DAY,
            Self::Standard => Duration::from_secs(35 * 86_400),
        }
    }

    /// The window a new database of the tier keeps unless asked otherwise: 1 day for `Free`, 7 days for `Standard`.
    pub const fn default_history_window(self) -> Duration {
        match self {
            Self::Free => DAY,
            Self::Standard => Duration::from_secs(7 * 86_400),
        }
    }

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Free => "free",
            Self::Standard => "standard",
        }
    }
}

impl fmt::Display for Tier {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result { f.write_str(self.as_str()) }
}

pub struct RouteRegisters<'a> {
    pub(super) store: &'a RegisterObjects,
}

impl RouteRegisters<'_> {
    pub fn route_key(cell: &Cell, name: &str) -> Result<String> {
        component("cell", cell.as_str())?;
        component("name", name)?;
        Ok(format!("route/{cell}/v2/{:02x}/{name}", routing_hash(name)))
    }

    pub async fn route(&self, cell: &Cell, name: &str) -> Result<Option<Tagged<RouteRecord>>> {
        Ok(self.entry(cell, name).await?.map(|entry| Tagged { tag: entry.tag, value: entry.value.route }))
    }

    pub(super) async fn entry(&self, cell: &Cell, name: &str) -> Result<Option<Tagged<RouteEntry>>> {
        read_at(self.store, &Self::route_key(cell, name)?, ROUTE_FORMAT).await
    }

    /// Claims a new route or reuses the same pool and tier for a retry or an in-pool rebind.
    pub async fn claim_route(&self, cell: &Cell, name: &str, pool: &Pool, tier: Tier) -> Result<()> {
        self.claim(cell, name, pool, tier, None, false).await
    }

    pub(crate) async fn claim(&self, cell: &Cell, name: &str, pool: &Pool, tier: Tier, claimant: Option<Db>, vacant: bool) -> Result<()> {
        let wanted = RouteRecord::new(pool.clone(), tier);
        let mut observed = self.entry(cell, name).await?;
        if observed.is_none() {
            component("pool", pool.as_str())?;
            let entry = RouteEntry { generation: uuid::Uuid::new_v4(), claimant, route: wanted.clone() };
            if let PutOutcome::Applied(_) = cas_at(self.store, &Self::route_key(cell, name)?, None, &entry, ROUTE_FORMAT).await? {
                return Ok(());
            }
            observed = self.entry(cell, name).await?;
        }
        match observed {
            Some(route) if route.value.route == wanted
                && (!vacant || route.value.claimant.is_none_or(|owner| Some(owner) == claimant)) => Ok(()),
            Some(route) => Err(Anomaly::new(AnomalyCategory::Conflict, "rtdb/name-taken",
                format!("{name} routes to {} as {}", route.value.route.pool, route.value.route.tier))
                .with_context("name", name.to_owned().into())),
            None => Err(Anomaly::new(AnomalyCategory::Conflict, "rtdb.multi/lifecycle-conflict",
                format!("{name}'s route changed; retry"))),
        }
    }

    /// An operator creates a route or replaces its exact observed version.
    pub async fn put_route(&self, cell: &Cell, name: &str, observed: Option<&Tag>, record: &RouteRecord) -> Result<PutOutcome> {
        component("pool", record.pool.as_str())?;
        let entry = if let Some(expected) = observed {
            let Some(current) = self.entry(cell, name).await?.filter(|current| &current.tag == expected) else {
                return Ok(PutOutcome::Conflict);
            };
            if current.value.route.pool == record.pool {
                RouteEntry { route: record.clone(), ..current.value }
            } else {
                RouteEntry { generation: uuid::Uuid::new_v4(), claimant: None, route: record.clone() }
            }
        } else {
            RouteEntry { generation: uuid::Uuid::new_v4(), claimant: None, route: record.clone() }
        };
        cas_at(self.store, &Self::route_key(cell, name)?, observed, &entry, ROUTE_FORMAT).await
    }

    pub(super) async fn forget(&self, cell: &Cell, name: &str, generation: uuid::Uuid) -> Result<()> {
        while let Some(entry) = self.entry(cell, name).await? {
            if entry.value.generation != generation { break; }
            if self.store.delete_tagged(&Self::route_key(cell, name)?, &entry.tag).await? { break; }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use super::super::decode_at;

    #[test]
    fn a_route_without_a_generation_is_refused() {
        let old = br#"{"format":2,"value":{"pool":"p","tier":"standard"}}"#;
        assert_eq!(decode_at::<RouteEntry>(ROUTE_FORMAT, old).err().unwrap().code, "rtdb.directory/format-unsupported");
    }

    #[test]
    fn tier_bounds() {
        assert_eq!(Tier::Free.max_history_window(), Duration::from_secs(86_400));
        assert_eq!(Tier::Standard.max_history_window(), Duration::from_secs(35 * 86_400));
        assert_eq!(Tier::Free.default_history_window(), Duration::from_secs(86_400));
        assert_eq!(Tier::Standard.default_history_window(), Duration::from_secs(7 * 86_400));
    }
}
