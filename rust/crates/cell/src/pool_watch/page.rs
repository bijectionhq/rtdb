use std::{collections::VecDeque, future::Future, time::Duration};

use bytes::Bytes;
use logkeeper_contract::DbRef;
use rtdb_types::feed_key::FeedInterval;

use super::{HeadChange, HeadFeedPage, KeeperWatchCursor, KeeperWatchEntry, KeeperWatchPage};

const MAX_WAIT_MILLIS: u32 = 30_000;
const LIVENESS_RECHECK: Duration = Duration::from_secs(5);

pub enum Entry {
    Head(HeadChange),
    Seal(KeeperWatchEntry),
}

impl Entry {
    pub fn address(&self) -> &DbRef {
        match self { Self::Head(change) => &change.db, Self::Seal(change) => &change.genesis.db }
    }

    pub fn key(&self) -> &Bytes {
        match self { Self::Head(change) => &change.feed_key, Self::Seal(change) => &change.feed_key }
    }

    pub fn encoded_bytes(&self) -> usize {
        match self { Self::Head(change) => change.encoded_bytes, Self::Seal(change) => change.encoded_bytes }
    }

    fn sequence(&self) -> u64 {
        match self { Self::Head(change) => change.sequence, Self::Seal(change) => change.sequence }
    }
}

pub enum Position {
    Head { shard: String, sequence: u64, through: u64 },
    Keeper { keeper: u128, range: FeedInterval, cursor: KeeperWatchCursor },
}

enum SourcePosition {
    Head { shard: String, sequence: u64, through: u64 },
    Keeper { keeper: u128, range: FeedInterval, held: Option<KeeperWatchCursor>, complete: KeeperWatchCursor },
}

pub struct PageSource {
    position: SourcePosition,
    entries: VecDeque<Entry>,
    more: bool,
}

impl PageSource {
    pub fn head(page: HeadFeedPage) -> Self {
        Self {
            position: SourcePosition::Head { shard: page.shard, sequence: page.after, through: page.through },
            entries: page.entries.into_iter().map(Entry::Head).collect(),
            more: page.more,
        }
    }

    pub fn keeper(keeper: u128, range: FeedInterval, held: Option<KeeperWatchCursor>, page: KeeperWatchPage, limit: usize) -> Self {
        Self {
            position: SourcePosition::Keeper { keeper, range, held, complete: page.next },
            more: page.entries.len() == limit,
            entries: page.entries.into_iter().map(Entry::Seal).collect(),
        }
    }

    fn advance(&mut self, sequence: u64) {
        self.entries.pop_front();
        match &mut self.position {
            SourcePosition::Head { sequence: cursor, .. } => *cursor = sequence,
            SourcePosition::Keeper { held, complete, .. } => {
                *held = Some(if self.entries.is_empty() { *complete } else { KeeperWatchCursor { sequence, ..*complete } });
            }
        }
    }

    pub fn needs_refill(&self) -> bool { self.more && self.entries.is_empty() }

    pub fn position(self) -> Option<Position> {
        match self.position {
            SourcePosition::Head { shard, sequence, through } => Some(Position::Head { shard, sequence, through }),
            SourcePosition::Keeper { keeper, range, held, complete } => {
                let cursor = if self.entries.is_empty() { Some(complete) } else { held };
                cursor.map(|cursor| Position::Keeper { keeper, range, cursor })
            }
        }
    }
}

pub enum Applied {
    Consumed,
    AwaitingPredecessor,
    PageFull,
}

#[derive(Debug, PartialEq, Eq)]
pub enum Drain {
    Continue(u32),
    Full(u32),
}

pub async fn drain<E, C: Send>(
    sources: &mut [PageSource],
    start: u32,
    context: &mut C,
    mut apply: impl for<'a> FnMut(&'a mut C, &'a Entry) -> futures::future::BoxFuture<'a, Result<Applied, E>> + Send,
) -> Result<Option<Drain>, E> {
    let mut consumed = false;
    let offset = (start as usize).checked_rem(sources.len()).unwrap_or_default();
    loop {
        let mut progressed = false;
        for step in 0..sources.len() {
            let index = (offset + step) % sources.len();
            let source = &mut sources[index];
            let Some(entry) = source.entries.front() else { continue };
            match apply(context, entry).await? {
                Applied::Consumed => {
                    let sequence = entry.sequence();
                    source.advance(sequence);
                    progressed = true;
                    consumed = true;
                }
                Applied::AwaitingPredecessor => {}
                Applied::PageFull => return Ok(Some(Drain::Full(index as u32))),
            }
        }
        if !progressed {
            return Ok((consumed || sources.iter().all(|source| source.entries.is_empty())).then_some(Drain::Continue(offset as u32)));
        }
    }
}

pub async fn wait_for_change<P, R, E, Fut>(
    mut signal: impl AsyncFnMut(), wait_millis: u32, mut position: Option<P>, mut read: impl FnMut(Option<P>) -> Fut,
    changed: impl Fn(&R) -> bool, next_position: impl Fn(&R) -> Option<P>,
) -> Result<Option<R>, E>
where
    Fut: Future<Output = Result<R, E>>,
{
    let cap = tokio::time::sleep(Duration::from_millis(u64::from(wait_millis.min(MAX_WAIT_MILLIS))));
    tokio::pin!(cap);
    let mut latest = None;
    loop {
        let page = tokio::select! {
            biased;
            _ = &mut cap => return Ok(latest),
            page = read(position.take()) => page?,
        };
        if changed(&page) {
            return Ok(Some(page));
        }
        position = next_position(&page);
        latest = Some(page);
        tokio::select! {
            biased;
            _ = &mut cap => return Ok(latest),
            _ = signal() => {}
            _ = tokio::time::sleep(LIVENESS_RECHECK) => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{cell::Cell, future::{pending, ready}};
    use tokio::sync::Notify;

    use super::*;

    #[tokio::test]
    async fn drain_preserves_the_first_entry_that_does_not_fit() {
        let mut sources = [PageSource::head(HeadFeedPage {
            shard: "61".into(), after: 0, through: 100, more: true,
            entries: (1..=100).map(|sequence| HeadChange {
                shard: "61".into(), sequence,
                db: DbRef { cell: logkeeper_contract::CellId::new("cell").unwrap(), pool: logkeeper_contract::PoolId::new("pool").unwrap(), db: logkeeper_contract::DbId(1) },
                feed_key: Bytes::from_static(b"a"), kind: super::super::ChangeKind::Created, head: None, detail: Bytes::new(), encoded_bytes: 1,
            }).collect(),
        })];
        let mut count = 0;
        assert_eq!(drain(&mut sources, 0, &mut count, |count, _| Box::pin(async move {
            if *count == 65 { return Ok::<_, ()>(Applied::PageFull); }
            *count += 1;
            Ok(Applied::Consumed)
        })).await, Ok(Some(Drain::Full(0))));
        assert_eq!(count, 65);
        assert!(matches!(sources[0].entries.front(), Some(entry) if entry.sequence() == 66));
        assert!(matches!(&sources[0].position, SourcePosition::Head { sequence: 65, through: 100, .. }));
        assert!(!sources[0].needs_refill());
        assert_eq!(drain(&mut sources, 0, &mut count, |count, _| Box::pin(async move {
            *count += 1;
            Ok::<_, ()>(Applied::Consumed)
        })).await, Ok(Some(Drain::Continue(0))));
        assert_eq!(count, 100);
        assert!(sources[0].needs_refill());
    }

    #[tokio::test(start_paused = true)]
    async fn a_held_pool_watch_returns_on_a_due_signal_and_keeps_its_progress() {
        let signal = Notify::new();
        let due = Cell::new(false);
        let cursor = Some(12);
        let request = wait_for_change(async || { signal.notified().await; }, MAX_WAIT_MILLIS, None, |prior| {
            if due.get() {
                assert_eq!(prior, cursor);
            }
            ready(Ok::<_, ()>((due.get(), cursor)))
        }, |page| page.0, |page| page.1);
        tokio::pin!(request);
        assert!(futures::poll!(&mut request).is_pending());
        due.set(true);
        signal.notify_waiters();
        assert_eq!(futures::poll!(&mut request), std::task::Poll::Ready(Ok(Some((true, cursor)))));
    }

    #[tokio::test(start_paused = true)]
    async fn a_held_pool_watch_uses_the_liveness_recheck_after_five_seconds() {
        let reads = Cell::new(0);
        let request = wait_for_change(async || { pending::<()>().await; }, MAX_WAIT_MILLIS, None, |_| {
            reads.set(reads.get() + 1);
            ready(Ok::<_, ()>(()))
        }, |_| false, |_| None::<()>);
        tokio::pin!(request);
        assert!(futures::poll!(&mut request).is_pending());
        tokio::time::advance(Duration::from_millis(4999)).await;
        assert!(futures::poll!(&mut request).is_pending());
        assert_eq!(reads.get(), 1);
        tokio::time::advance(Duration::from_millis(1)).await;
        assert!(futures::poll!(&mut request).is_pending());
        assert_eq!(reads.get(), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn a_held_pool_watch_returns_its_empty_position_at_the_thirty_second_cap() {
        let signal = Notify::new();
        let cursor = Some(14);
        let request = wait_for_change(async || { signal.notified().await; }, u32::MAX, None, |_| {
            ready(Ok::<_, ()>((false, cursor)))
        }, |page| page.0, |page| page.1);
        tokio::pin!(request);
        assert!(futures::poll!(&mut request).is_pending());
        tokio::time::advance(Duration::from_millis(29_999)).await;
        assert!(futures::poll!(&mut request).is_pending());
        tokio::time::advance(Duration::from_millis(1)).await;
        assert_eq!(request.await, Ok(Some((false, cursor))));
    }
}
