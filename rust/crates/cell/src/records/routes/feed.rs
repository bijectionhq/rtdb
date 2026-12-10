//! Read-only paging of the route journal and route register.

use super::*;

impl ControlRecords {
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
}
