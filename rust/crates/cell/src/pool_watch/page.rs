use std::collections::VecDeque;

use bytes::Bytes;
use logkeeper_contract::DbRef;
use rtdb_log::feed_key::FeedInterval;

use super::{HeadChange, HeadFeedPage, KeeperWatchCursor, KeeperWatchEntry, KeeperWatchPage};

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

#[cfg(test)]
mod tests {
    use super::*;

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
