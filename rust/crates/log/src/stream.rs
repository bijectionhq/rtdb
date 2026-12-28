//! The feed is a discovery mechanism. Only verified reads establish history.
use rtdb_storage_encoding::coord::{DatabaseId, Lsn};

use crate::{SourceId, StorageRefusal, StoreId};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FeedCursor {
    pub source: SourceId,
    pub store: StoreId,
    pub sequence: u64,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct CommitHint {
    pub database: DatabaseId,
    pub through: Lsn,
}

#[derive(Debug)]
pub struct CommitPage {
    pub from: FeedCursor,
    pub next: FeedCursor,
    pub hints: Vec<CommitHint>,
}

impl CommitPage {
    pub fn continues(&self, previous: FeedCursor) -> bool { self.from == previous }
    pub fn is_current(&self) -> bool { self.from == self.next }
}

pub struct CommitStream {
    pub(crate) source: SourceId,
    pub(crate) reader: logkeeper::ReadCommits,
}

impl CommitStream {
    pub async fn read_commits(&self, since_wal_seq: u64, max: u32) -> Result<CommitPage, StorageRefusal> {
        let page = self.reader.read_commits(since_wal_seq, max).await?;
        let cursor = |sequence| FeedCursor { source: self.source, store: StoreId(page.store.0), sequence };
        Ok(CommitPage {
            from: cursor(page.from_wal_seq),
            next: cursor(page.next_wal_seq),
            hints: page.commits.into_iter().map(|item| CommitHint {
                database: DatabaseId::from_log_number(item.log.0),
                through: Lsn(item.end_lsn.0),
            }).collect(),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn empty_page_can_advance_and_offsets_are_store_specific() {
        let from = FeedCursor { source: SourceId(1), store: StoreId(2), sequence: 3 };
        let page = CommitPage { from, next: FeedCursor { sequence: 5, ..from }, hints: Vec::new() };
        assert!(!page.is_current());
        assert!(page.continues(from));
        assert!(!page.continues(FeedCursor { source: SourceId(2), ..from }));
        assert!(!page.continues(FeedCursor { store: StoreId(1), ..from }));
        assert!(!page.continues(FeedCursor { sequence: 2, ..from }));
    }
}
