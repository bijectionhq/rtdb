//! Routes name the pool and service tier for a name in a cell.

use std::fmt;
use std::time::Duration;

use rtdb_types::{Anomaly, AnomalyCategory, Result};
use serde::{Deserialize, Serialize};

use super::{Tagged, cas_at, component, read_at, routing_hash, ROUTING_FORMAT};
use rtdb_store::directory::{Cell, Pool};
use rtdb_store::directory::RegisterObjects;
use rtdb_store::{PutOutcome, Tag};


/// `route/<cell>/v2/<hh>/<name>`: the pool a name lives in, and its tier. Written by pool lifecycle acts and the operator API.
///
/// Wire shape (format 2): `{"pool": "<pool>", "tier": "free" | "standard"}`. Every route is written with its tier,
/// `Standard` included (a hard cutover: no reader that predates the field is kept). A route with no `tier` decodes as
/// `Standard`, for robustness only.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RouteRecord {
    pub pool: Pool,
    #[serde(default)]
    pub tier: Tier,
}

impl RouteRecord {
    pub fn new(pool: Pool, tier: Tier) -> Self { Self { pool, tier } }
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
        read_at(self.store, &Self::route_key(cell, name)?, ROUTING_FORMAT).await
    }

    /// Claims a new route or reuses the same pool and tier for a retry or an in-pool rebind.
    pub async fn claim_route(&self, cell: &Cell, name: &str, pool: &Pool, tier: Tier) -> Result<()> {
        let wanted = RouteRecord::new(pool.clone(), tier);
        let mut observed = self.route(cell, name).await?;
        if observed.is_none() {
            if let PutOutcome::Applied(_) = self.put_route(cell, name, None, &wanted).await? {
                return Ok(());
            }
            observed = self.route(cell, name).await?;
        }
        match observed {
            Some(route) if route.value == wanted => Ok(()),
            Some(route) => Err(Anomaly::new(AnomalyCategory::Conflict, "rtdb/name-taken",
                format!("{name} routes to {} as {}", route.value.pool, route.value.tier))
                .with_context("name", name.to_owned().into())),
            None => Err(Anomaly::new(AnomalyCategory::Conflict, "rtdb.multi/lifecycle-conflict",
                format!("{name}'s route changed; retry"))),
        }
    }

    /// An operator creates a route or replaces its exact observed version.
    pub async fn put_route(&self, cell: &Cell, name: &str, observed: Option<&Tag>, record: &RouteRecord) -> Result<PutOutcome> {
        component("pool", record.pool.as_str())?;
        cas_at(self.store, &Self::route_key(cell, name)?, observed, record, ROUTING_FORMAT).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use super::super::{decode_at, encode_at};

    #[test]
    fn every_route_is_written_with_its_tier_and_one_without_reads_as_standard() {
        let old = br#"{"format":1,"value":{"pool":"p"}}"#;
        assert_eq!(decode_at::<RouteRecord>(ROUTING_FORMAT, old).unwrap_err().code, "rtdb.directory/format-unsupported");
        assert_eq!(decode_at::<RouteRecord>(ROUTING_FORMAT, br#"{"format":2,"value":{"pool":"p"}}"#).unwrap(),
            RouteRecord::new(Pool::new("p"), Tier::Standard));
        let standard = encode_at(ROUTING_FORMAT, &RouteRecord::new(Pool::new("p"), Tier::Standard)).unwrap();
        assert_eq!(standard, br#"{"format":2,"value":{"pool":"p","tier":"standard"}}"#.to_vec(), "a standard route names its tier");
        let free = encode_at(ROUTING_FORMAT, &RouteRecord::new(Pool::new("p"), Tier::Free)).unwrap();
        assert_eq!(free, br#"{"format":2,"value":{"pool":"p","tier":"free"}}"#.to_vec());
        assert_eq!(decode_at::<RouteRecord>(ROUTING_FORMAT, &free).unwrap().tier, Tier::Free);
        assert_eq!(decode_at::<RouteRecord>(ROUTING_FORMAT, br#"{"format":2,"value":{"pool":"p","tier":"standard"}}"#).unwrap().tier, Tier::Standard);
        assert!(decode_at::<RouteRecord>(ROUTING_FORMAT, br#"{"format":2,"value":{"pool":"p","tier":"gold"}}"#).is_err());
        assert_eq!(Tier::Free.max_history_window(), Duration::from_secs(86_400));
        assert_eq!(Tier::Standard.max_history_window(), Duration::from_secs(35 * 86_400));
        assert_eq!(Tier::Free.default_history_window(), Duration::from_secs(86_400));
        assert_eq!(Tier::Standard.default_history_window(), Duration::from_secs(7 * 86_400));
    }
}
