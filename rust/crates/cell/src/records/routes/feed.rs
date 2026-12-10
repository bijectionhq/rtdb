//! Read-only paging of one pool's route journal and route references.

use super::*;

impl ControlRecords {
    /// The materialized feed position a read-only pool may use to begin its snapshot.
    async fn snapshot_route_tip(&self, cell: &Cell, pool: &Pool) -> Result<RoutePosition> {
        let Some(bounds) = self.route_bounds(cell, pool).await? else { return Ok(RoutePosition::ORIGIN) };
        let entry = bounds.entry;
        if self.route_journal().read(&self.route_entry_key(cell, pool, entry.position)?).await?.is_some() {
            return Ok(entry.position);
        }
        Ok(RoutePosition(entry.position.0 - 1))
    }

    /// The journal entries after the exclusive pool cursor, at most `limit`, at consecutive positions.
    pub async fn route_changes(&self, cell: &Cell, pool: &Pool, after: RoutePosition, limit: usize) -> Result<RouteChanges> {
        let bounds = self.route_bounds(cell, pool).await?;
        let floor = bounds.as_ref().map_or(RoutePosition(1), |bounds| bounds.floor);
        if after.next() < floor {
            return Ok(RouteChanges::Expired { floor });
        }
        let tip = bounds.as_ref().map_or(RoutePosition::ORIGIN, |bounds| bounds.entry.position);
        if after > tip {
            return Ok(RouteChanges::Ahead { tip });
        }
        if after == tip || limit == 0 {
            return Ok(RouteChanges::Page(Vec::new()));
        }

        let prefix = self.route_journal_prefix(cell, pool)?;
        let start = (after != RoutePosition::ORIGIN).then(|| self.route_entry_key(cell, pool, after)).transpose()?;
        let keys = self.store.list(prefix.as_str(), start.as_ref().map(RegisterKey::as_str), limit).await?;
        let entries: Vec<Option<RouteEntry>> = stream::iter(keys)
            .map(|key| async move { self.listed(ControlFamily::RouteJournal, &key).await })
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
                _ => return self.route_gap(cell, pool, after, expected).await,
            }
        }
        // The last accepted entry is readable even when control stopped before publishing it.
        if changes.len() < limit
            && let Some(bounds) = bounds
            && bounds.entry.position == expected
        {
            changes.push(bounds.entry);
        } else if changes.len() < limit && expected <= tip {
            return self.route_gap(cell, pool, after, expected).await;
        }
        Ok(RouteChanges::Page(changes))
    }

    async fn route_gap(&self, cell: &Cell, pool: &Pool, after: RoutePosition, expected: RoutePosition) -> Result<RouteChanges> {
        let floor = self.route_bounds(cell, pool).await?.map_or(RoutePosition(1), |bounds| bounds.floor);
        if after.next() < floor {
            return Ok(RouteChanges::Expired { floor });
        }
        Err(unavailable(format!("route journal position {} is missing in {pool}; retry", expected.0)))
    }

    /// The first page takes a published cut before listing the pool's currently routed names.
    pub async fn route_snapshot(
        &self, cell: &Cell, pool: &Pool, start: Option<(RoutePosition, String)>, limit: usize,
    ) -> Result<RouteSnapshot> {
        let prefix = self.pool_reference_prefix(cell, pool)?;
        let (position, after) = match start {
            Some((position, after)) => {
                if !after.starts_with(prefix.as_str()) {
                    return Err(unavailable("a route snapshot continuation names another pool"));
                }
                (position, Some(after))
            }
            None => (self.snapshot_route_tip(cell, pool).await?, None),
        };
        let closed_pools = if after.is_none() {
            self.route_pool_closures().read(&self.route_pool_closure_key(cell, pool)?).await?
                .into_iter().map(|closed| closed.value).collect()
        } else {
            Vec::new()
        };
        let keys = self.store.list(prefix.as_str(), after.as_deref(), limit).await?;
        let routes = stream::iter(&keys)
            .map(|key| self.indexed_route(cell, pool, key))
            .buffered(ROUTE_READS)
            .try_filter_map(|slot| async move {
                Ok(slot.and_then(|slot| slot.routed().filter(|route| route.pool == *pool).cloned()))
            })
            .try_collect()
            .await?;
        let after = if keys.len() == limit { keys.into_iter().last() } else { None };
        Ok(RouteSnapshot { position, routes, closed_pools, after })
    }
}
