use std::collections::VecDeque;

use bytes::Bytes;
use logkeeper_contract::{DbRef, OwnerCursor};
use rtdb_log::feed_key::FeedInterval;

use super::{HeadChange, HeadFeedPage, KeeperWatchEntry, KeeperWatchPage};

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
    Keeper { range: FeedInterval, cursor: OwnerCursor, successors: Vec<OwnerCursor> },
}

enum SourcePosition {
    Head { shard: String, sequence: u64, through: u64 },
    Keeper { range: FeedInterval, held: Option<OwnerCursor>, complete: OwnerCursor, successors: Vec<OwnerCursor> },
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

    pub fn keeper(range: FeedInterval, held: Option<OwnerCursor>, page: KeeperWatchPage, limit: usize) -> Self {
        let held = Some(held.unwrap_or_else(|| OwnerCursor { seq: 0, ..page.next.clone() }));
        Self {
            more: page.entries.len() == limit && page.successors.is_empty(),
            position: SourcePosition::Keeper { range, held, complete: page.next, successors: page.successors },
            entries: page.entries.into_iter().map(Entry::Seal).collect(),
        }
    }

    fn advance(&mut self, sequence: u64) {
        self.entries.pop_front();
        match &mut self.position {
            SourcePosition::Head { sequence: cursor, .. } => *cursor = sequence,
            SourcePosition::Keeper { held, complete, .. } => {
                *held = Some(OwnerCursor { seq: sequence, ..complete.clone() });
            }
        }
    }

    pub fn needs_refill(&self) -> bool { self.more && self.entries.is_empty() }

    pub fn position(self) -> Option<Position> {
        match self.position {
            SourcePosition::Head { shard, sequence, through } => Some(Position::Head { shard, sequence, through }),
            SourcePosition::Keeper { range, held, complete, successors } => {
                if self.entries.is_empty() {
                    Some(Position::Keeper { range, cursor: complete, successors })
                } else {
                    held.map(|cursor| Position::Keeper { range, cursor, successors: Vec::new() })
                }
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_partial_page_keeps_the_issuing_cursor_until_translated_entries_are_consumed() {
        use logkeeper_contract::{AdvanceStream, CellId, FeedKeyRange, KeeperId, PoolId, Scope};

        let scope = Scope { cell: CellId::new("cell").unwrap(), pool: PoolId::new("pool").unwrap() };
        let stream = AdvanceStream { scope, birth: 1, range: FeedKeyRange::default() };
        let held = OwnerCursor { stream: stream.clone(), owner: KeeperId(1), generation: 7, seq: 900 };
        let next = OwnerCursor { stream, owner: KeeperId(2), generation: 8, seq: 3 };
        let range = FeedInterval::root(b'a');
        let source = |entries| PageSource {
            entries, more: false,
            position: SourcePosition::Keeper { range: range.clone(), held: Some(held.clone()), complete: next.clone(), successors: Vec::new() },
        };
        let make_entries = || (2..=3).map(|sequence| Entry::Head(HeadChange {
            shard: "61".into(), sequence,
            db: DbRef { cell: next.stream.scope.cell.clone(), pool: next.stream.scope.pool.clone(), db: logkeeper_contract::DbId(1) },
            feed_key: Bytes::from_static(b"a"), kind: super::super::ChangeKind::Created, previous_writer_epoch: None,
            head: None, detail: Bytes::new(), encoded_bytes: 1,
        })).collect();

        assert!(matches!(source(make_entries()).position(), Some(Position::Keeper { cursor, .. }) if cursor == held));

        let mut partial = source(make_entries());
        partial.advance(2);
        assert!(matches!(
            partial.position(),
            Some(Position::Keeper { cursor, .. }) if cursor == (OwnerCursor { seq: 2, ..next.clone() })
        ));

        let mut consumed = source(make_entries());
        consumed.advance(2);
        consumed.advance(3);
        assert!(matches!(consumed.position(), Some(Position::Keeper { cursor, .. }) if cursor == next));
    }

    #[tokio::test]
    async fn drain_preserves_the_first_entry_that_does_not_fit() {
        let mut sources = [PageSource::head(HeadFeedPage {
            shard: "61".into(), after: 0, through: 100, more: true,
            entries: (1..=100).map(|sequence| HeadChange {
                shard: "61".into(), sequence,
                db: DbRef { cell: logkeeper_contract::CellId::new("cell").unwrap(), pool: logkeeper_contract::PoolId::new("pool").unwrap(), db: logkeeper_contract::DbId(1) },
                feed_key: Bytes::from_static(b"a"), kind: super::super::ChangeKind::Created, previous_writer_epoch: None, head: None, detail: Bytes::new(), encoded_bytes: 1,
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

}
