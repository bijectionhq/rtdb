//! One journal reader per node feeds held route reads through a bounded in-memory view.

use std::{collections::BTreeMap, sync::{Arc, Mutex}, time::Duration};

use rtdb_effects::{Monotonic, Tick};
use rtdb_store::register::Cell;
use rtdb_value::error::{Anomaly, Result};
use tokio::sync::{Notify, Semaphore, watch};
use tokio_util::sync::CancellationToken;

use crate::records::{ControlRecords, RouteChanges, RoutePosition};

const PAGE_LIMIT: usize = 1024;
const MAX_WAITERS: usize = 256;
const REFRESH_INTERVAL: Duration = Duration::from_millis(200);

/// Monitor shared by the follower and a node's held route reads.
pub(super) struct RouteView {
    interest: Mutex<BTreeMap<RoutePosition, usize>>,
    wake: Notify,
    slots: Semaphore,
    page: watch::Sender<Option<(RoutePosition, RouteChanges)>>,
}

impl Default for RouteView {
    fn default() -> Self {
        Self {
            interest: Mutex::default(),
            wake: Notify::new(),
            slots: Semaphore::new(MAX_WAITERS),
            page: watch::channel(None).0,
        }
    }
}

struct Interest<'a> {
    view: &'a RouteView,
    after: RoutePosition,
}

impl Drop for Interest<'_> {
    fn drop(&mut self) {
        let mut interest = self.view.interest.lock().expect("route interests");
        let count = interest.get_mut(&self.after).expect("held route interest");
        *count -= 1;
        if *count == 0 {
            interest.remove(&self.after);
        }
    }
}

impl RouteView {
    fn oldest(&self) -> Option<RoutePosition> {
        self.interest.lock().expect("route interests").first_key_value().map(|(after, _)| *after)
    }

    pub(super) async fn hold(
        &self, after: RoutePosition, limit: usize, clock: &dyn Monotonic, deadline: Tick,
    ) -> Result<RouteChanges> {
        let _slot = self.slots.try_acquire().map_err(|_| {
            Anomaly::from_code(crate::errors::ROUTE, "Too many held route reads on this node")
        })?;
        let mut page = self.page.subscribe();
        *self.interest.lock().expect("route interests").entry(after).or_default() += 1;
        let _interest = Interest { view: self, after };
        self.wake.notify_one();
        let mut timeout = clock.sleep_until(deadline);
        loop {
            if let Some((start, changes)) = &*page.borrow_and_update()
                && let Some(answer) = answer(*start, changes, after, limit)
            {
                return Ok(answer);
            }
            tokio::select! {
                _ = &mut timeout => return Ok(RouteChanges::Page(Vec::new())),
                _ = page.changed() => {}
            }
        }
    }
}

fn answer(start: RoutePosition, changes: &RouteChanges, after: RoutePosition, limit: usize) -> Option<RouteChanges> {
    match changes {
        RouteChanges::Page(entries) => {
            let offset = usize::try_from(after.0.checked_sub(start.0)?).ok()?;
            let rest = entries.get(offset..)?;
            (!rest.is_empty()).then(|| RouteChanges::Page(rest.iter().take(limit).cloned().collect()))
        }
        RouteChanges::Expired { floor } if after.next() < *floor => Some(RouteChanges::Expired { floor: *floor }),
        RouteChanges::Ahead { tip } if after == start => Some(RouteChanges::Ahead { tip: *tip }),
        _ => None,
    }
}

/// Active journal reader supervised by the node. It makes no store requests while the view has no waiters.
pub struct RouteViewFollower {
    pub(super) records: ControlRecords,
    pub(super) cell: Cell,
    pub(super) view: Arc<RouteView>,
}

impl RouteViewFollower {
    pub async fn run(self, clock: Arc<dyn Monotonic>, cancelled: CancellationToken) {
        loop {
            let Some(after) = self.view.oldest() else {
                tokio::select! {
                    _ = cancelled.cancelled() => return,
                    _ = self.view.wake.notified() => {}
                }
                continue;
            };
            let changes = tokio::select! {
                _ = cancelled.cancelled() => return,
                changes = self.records.route_changes(&self.cell, after, PAGE_LIMIT) => changes,
            };
            match changes {
                Ok(changes) => { self.view.page.send_replace(Some((after, changes))); }
                Err(error) => {
                    tracing::warn!(code = %error.code.name, "Could not refresh the held route view");
                }
            };
            tokio::select! {
                _ = cancelled.cancelled() => return,
                _ = clock.sleep(REFRESH_INTERVAL) => {}
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use futures::{pin_mut, poll};
    use rtdb_effects::system::SystemEffects;
    use rtdb_store::register::Pool;

    use crate::records::{RouteEntry, RouteEvent};

    use super::*;

    #[tokio::test]
    async fn held_routes_park_and_share_a_page_from_the_view() {
        let view = RouteView::default();
        let clock = SystemEffects::new();
        let after = RoutePosition(2);
        let deadline = clock.now() + Duration::from_secs(30);
        let first = view.hold(after, 1, &clock, deadline);
        let second = view.hold(after, 1, &clock, deadline);
        pin_mut!(first, second);
        assert!(poll!(&mut first).is_pending());
        assert!(poll!(&mut second).is_pending());
        let entry = RouteEntry {
            position: RoutePosition(3), event: RouteEvent::PoolClosed { pool: Pool::new("other") },
        };
        let page = RouteChanges::Page(vec![entry]);
        view.page.send_replace(Some((after, page.clone())));
        assert_eq!(first.await.unwrap(), page);
        assert_eq!(second.await.unwrap(), page);
        assert_eq!(view.oldest(), None);
    }

    #[tokio::test]
    async fn a_held_route_at_its_deadline_releases_its_interest() {
        let view = RouteView::default();
        let clock = SystemEffects::new();
        let page = view.hold(RoutePosition::ORIGIN, 1, &clock, clock.now()).await.unwrap();
        assert_eq!(page, RouteChanges::Page(Vec::new()));
        assert_eq!(view.oldest(), None);
        assert_eq!(view.slots.available_permits(), MAX_WAITERS);
    }
}
