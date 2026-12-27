//! Read-only paging of one pool's route journal and route references.

use std::ops::ControlFlow;

use super::*;

#[path = "feed_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod feed_step;

fn start_read(
    bounds: Option<&RouteJournalBounds>, after: RoutePosition, limit: usize,
) -> ControlFlow<RouteChanges, (RoutePosition, RoutePosition)> {
    let floor = bounds.map_or(RoutePosition(1), |bounds| bounds.floor);
    let tip = bounds.map_or(RoutePosition::ORIGIN, |bounds| bounds.page.tip());
    match phase_step::resume(after.0, floor.0, tip.0, limit) {
        phase_step::Resume::Expired => ControlFlow::Break(RouteChanges::Expired { floor }),
        phase_step::Resume::Ahead => ControlFlow::Break(RouteChanges::Ahead { tip }),
        phase_step::Resume::Empty => ControlFlow::Break(RouteChanges::Page(Vec::new())),
        phase_step::Resume::Read(first) => ControlFlow::Continue((tip, RoutePosition(first))),
    }
}

impl ControlRecords {
    /// The materialized feed position a read-only pool may use to begin its snapshot.
    pub async fn snapshot_route_tip(&self, cell: &Cell, pool: &Pool) -> Result<RoutePosition> {
        let Some(bounds) = self.route_bounds(cell, pool).await? else { return Ok(RoutePosition::ORIGIN) };
        let page = bounds.page;
        if self.route_journal().read(&self.route_page_key(cell, pool, page.tip())?).await?.is_some() {
            return Ok(page.tip());
        }
        Ok(RoutePosition(page.first.position.0 - 1))
    }

    /// The journal entries after the exclusive pool cursor, at most `limit`, at consecutive positions.
    pub async fn route_changes(&self, cell: &Cell, pool: &Pool, after: RoutePosition, limit: usize) -> Result<RouteChanges> {
        let bounds = self.route_bounds(cell, pool).await?;
        let (tip, mut expected) = match start_read(bounds.as_ref(), after, limit) {
            ControlFlow::Break(reply) => return Ok(reply),
            ControlFlow::Continue(start) => start,
        };
        let archived = self.archived_pages(cell, pool, after, tip, limit).await?;
        // The observed bounds include the last accepted page, even if its projection stopped mid-page.
        let pages = stream::iter(archived)
            .map(|key| async move { self.listed::<RouteJournalPage>(ControlFamily::RouteJournal, &key).await })
            .buffered(ROUTE_READS)
            .chain(stream::iter(bounds.map(|bounds| Ok(Some(bounds.page)))));
        futures::pin_mut!(pages);
        let mut changes = Vec::new();
        while let Some(page) = pages.try_next().await? {
            let Some(page) = page else { return self.route_gap(cell, pool, after, expected).await };
            for entry in page.into_entries() {
                match phase_step::take_entry(after.0, &mut expected.0, entry.position.0, tip.0, limit, &mut changes, entry) {
                    phase_step::Progress::More => continue,
                    phase_step::Progress::Gap => return self.route_gap(cell, pool, after, expected).await,
                    phase_step::Progress::Done => return Ok(RouteChanges::Page(changes)),
                }
            }
        }
        self.route_gap(cell, pool, after, expected).await
    }

    /// The keys of the pages after the cursor that the journal archived before the page of its tip.
    async fn archived_pages(
        &self, cell: &Cell, pool: &Pool, after: RoutePosition, tip: RoutePosition, limit: usize,
    ) -> Result<Vec<String>> {
        let prefix = self.route_journal_prefix(cell, pool)?;
        // Pages are keyed by their last position, so this also lists the page containing after + 1.
        let start = feed_step::resumes_listing(after.0).then(|| self.route_page_key(cell, pool, after)).transpose()?;
        let keys = self.store.list(prefix.as_str(), start.as_ref().map(RegisterKey::as_str), limit).await?.into_items();
        let mut archived = Vec::with_capacity(keys.len());
        for key in keys {
            if !feed_step::is_archived(Self::route_page_tip(&key)?.0, tip.0) {
                break;
            }
            archived.push(key);
        }
        Ok(archived)
    }

    async fn route_gap(&self, cell: &Cell, pool: &Pool, after: RoutePosition, expected: RoutePosition) -> Result<RouteChanges> {
        let floor = self.route_bounds(cell, pool).await?.map_or(RoutePosition(1), |bounds| bounds.floor);
        if phase_step::cursor_expired(after.0, floor.0) {
            return Ok(RouteChanges::Expired { floor });
        }
        Err(unavailable(format!("route journal position {} is missing in {pool}; retry", expected.0)))
    }

    /// Pool marks are create-only projections independent of journal
    /// retention. A concurrent closure beyond the first page's settled
    /// position must not hide a drain already covered by that position.
    pub(super) async fn pool_standing(
        &self, cell: &Cell, pool: &Pool, start: RoutePosition,
    ) -> Result<(Vec<ClosedRoutePool>, Vec<ClosedRoutePool>)> {
        let covered = |mark: &ClosedRoutePool| -> Result<bool> {
            if mark.pool != *pool || mark.position == RoutePosition::ORIGIN {
                return Err(unavailable("invalid pool standing in the route register"));
            }
            Ok(feed_step::covered_mark(mark.position.0, start.0))
        };
        if let Some(retired) = self.route_pool_retired(cell, pool).await? && covered(&retired)? {
            return Ok((vec![retired], Vec::new()));
        }
        if let Some(drain) = self.route_pool_draining(cell, pool).await? && covered(&drain)? {
            return Ok((Vec::new(), vec![drain]));
        }
        Ok((Vec::new(), Vec::new()))
    }

    /// The first page takes a published cut before listing the pool's current routes. A database whose route does not decode is
    /// told as unread, and the others are listed.
    pub async fn route_snapshot(
        &self, cell: &Cell, pool: &Pool, start: Option<(RoutePosition, String)>, limit: usize,
    ) -> Result<RouteSnapshot> {
        let prefix = self.pool_reference_prefix(cell, pool)?;
        let scope = start.as_ref().map(|(_, after)| after.starts_with(prefix.as_str()));
        if !phase_step::in_scope(scope) {
            return Err(unavailable("a route snapshot continuation names another pool"));
        }
        let (position, after, closed_pools, draining_pools) = match start {
            Some((position, after)) => (position, Some(after), Vec::new(), Vec::new()),
            None => {
                let position = self.snapshot_route_tip(cell, pool).await?;
                let (closed, draining) = self.pool_standing(cell, pool, position).await?;
                (position, None, closed, draining)
            }
        };
        let page = self.store.list(prefix.as_str(), after.as_deref(), limit).await?;
        let after = page.resume().cloned();
        let mut slots = stream::iter(page.into_items())
            .map(|key| async move { self.indexed_route(cell, pool, &key).await })
            .buffered(ROUTE_READS);
        let (mut routes, mut unread) = (Vec::new(), Vec::new());
        while let Some((database, slot)) = slots.try_next().await? {
            match slot {
                Indexed::Held(slot) => routes.extend(slot.routed().filter(|route| route.pool == *pool).cloned()),
                Indexed::Unknown(why) => unread.push(UnreadRoute { database, why }),
                Indexed::Elsewhere => {}
            }
        }
        Ok(RouteSnapshot { position, routes, unread, closed_pools, draining_pools, after })
    }
}
