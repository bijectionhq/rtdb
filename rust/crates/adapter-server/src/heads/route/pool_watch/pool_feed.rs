use rtdb_budget::memory::MemoryBudget;
use rtdb_cell::head_access::FeedSignal;

use super::*;
use crate::protocol::{PoolFeedSubscription, watch_bytes_refusal};

struct PoolFeedSubscriber {
    node: Arc<NodeHeads>,
    principal: Arc<Principal>,
    selection: proto::PoolWatchRequest,
    cursors: DatabaseCursors,
    _position_memory: Option<Arc<MemoryReservation>>,
    signal: FeedSignal,
    catch_up: bool,
    memory: Arc<MemoryBudget>,
}

impl PoolWatch {
    pub(in crate::heads::route) async fn subscribe_feed(
        &self, node: Arc<NodeHeads>, principal: Arc<Principal>, mut selection: proto::PoolWatchRequest,
        memory: Arc<MemoryBudget>,
    ) -> Reply<PoolFeedSubscription> {
        if !selection.row_selections.is_empty() {
            row_feed::parse_selections(&selection.row_selections)?;
        }
        let (ranges, _, database) = self
            .resolve_row_scope(&node, &principal, &selection.intervals, selection.database_id.as_deref())
            .await?;
        let grant = principal.workload_grant().ok_or(Reason::Forbidden(Empty {}))?;
        let target = database.map_or(Target::Feed(&ranges), |db| Target::Database(*db.as_bytes(), &ranges[0].start));
        self.admit(&node, grant, &selection.pool, &ranges, target).await?;
        let signal = match database {
            Some(db) => node.access.database_feed_signal(&self.pool, &ranges[0].start, db),
            None => node.access.feed_signal(&self.pool, ranges.into()),
        }
        .ok_or(Reason::Unavailable(Empty {}))?;
        let cursors = database_cursors(std::mem::take(&mut selection.databases));
        let subscriber = PoolFeedSubscriber {
            node, principal, selection, cursors, _position_memory: None, signal, catch_up: true, memory,
        };
        Ok(stream::try_unfold(subscriber, |mut subscriber| async move {
            let page = subscriber.next_page().await?;
            Ok(Some((page, subscriber)))
        }).boxed())
    }
}

impl PoolFeedSubscriber {
    async fn next_page(&mut self) -> Reply<proto::PoolWatchPage> {
        let watch = self.node.pool_watch.get().ok_or(Reason::Unavailable(Empty {}))?;
        loop {
            if !self.catch_up {
                self.signal.changed().await;
            }

            let _read = self.memory.try_reserve(2 * CHANGE_BYTES).ok_or_else(watch_bytes_refusal)?;
            let read = watch.poll_interval(
                &self.node, &self.principal, self.selection.clone(), None, &self.cursors,
            ).await;
            let ReadPage { page, full } = match read {
                Err(Reason::Unavailable(_)) => {
                    drop(_read);
                    self.catch_up = true;
                    tokio::time::sleep(std::time::Duration::from_millis(250)).await;
                    continue;
                }
                read => read?,
            };
            self.catch_up = full;
            if page.snapshot_reset {
                self.cursors.clear();
            }
            let advanced = self.selection.position != page.position;
            if advanced {
                let bytes = page.position.as_ref().map_or(0, Message::encoded_len);
                self._position_memory = Some(self.memory.try_reserve(4 * bytes).ok_or_else(watch_bytes_refusal)?);
                self.selection.position = page.position.clone();
            }
            for cursor in page.changes.iter().filter_map(|change| change.cursor.as_ref()) {
                let bytes = 4 * (cursor.encoded_len() + std::mem::size_of::<HeldCursor>());
                let memory = self.memory.try_reserve(bytes).ok_or_else(watch_bytes_refusal)?;
                self.cursors.insert(cursor.database_id.clone(), HeldCursor {
                    cursor: cursor.clone(), _memory: Some(memory),
                });
            }
            if advanced
                || full
                || !page.changes.is_empty()
                || !page.pool_lifecycle.is_empty()
                || !page.row_changes.is_empty()
                || !page.row_dues.is_empty()
                || page.snapshot_reset
            {
                return Ok(page);
            }
        }
    }
}
