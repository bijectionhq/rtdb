//! Reads of each followed database's own head, at a fixed period.
//!
//! The owner of a keeper range decides what a feed read of that range returns and when a wait on it ends. A follower that
//! asked nobody else could be kept from an advance for good. The head register and a quorum of the segment's keepers
//! answer here, so a hidden advance is delivered from the log, or the follower is told its history is incomplete.
//!
//! A database that no page ever named cannot be read this way unless the follower asked for it by id: that its range
//! exists, and that it is in it, stays the owner's word.

use rtdb_pool_feed::{FeedPoint, HeadReads};

use super::*;

/// What one database's head read is applied for.
pub(super) struct HeadRead<'a> {
    pub(super) verifier: &'a PoolFeedVerifier,
    pub(super) capability: &'a AdmittedCapability,
    pub(super) ranges: &'a [FeedInterval],
    pub(super) database: uuid::Uuid,
    /// The position the follower started from. It is told of nothing at or below it.
    pub(super) from: u64,
    /// The follower asked for this database by id and holds no head of it, so a live one is news as well.
    pub(super) by_id: bool,
}

/// What the follower holds. `unheld` is the head version to assume while it holds no head.
pub(super) fn held_point(state: Option<&proto::PoolWatchDatabaseCursor>, from: u64, unheld: u64) -> FeedPoint {
    FeedPoint {
        version: state.and_then(|state| state.head.as_ref()).map_or(unheld, |head| head.version),
        committed: state.and_then(|state| state.committed.as_ref()).map_or(from, |cut| cut.position.max(from)),
    }
}

impl PoolWatch {
    /// Judges `change`, the head just read, against the follower's cursor and applies what the range owners left out.
    /// `None` says the head could not be read now, or is no longer in this pool.
    ///
    /// Refuses `IncompleteHistory` when the advance seen by the previous read is still undelivered.
    pub(super) async fn settle_head(
        &self, read: &HeadRead<'_>, change: Option<FeedChange>, seen: &mut HeadReads, cursors: &DatabaseCursors,
        changes: &mut PageChanges,
    ) -> Reply<()> {
        let state = cursors.get(read.database.as_bytes().as_slice()).map(|held| &held.cursor);
        if seen.overdue(held_point(state, read.from, 0)) {
            return Err(incomplete());
        }
        let Some(change) = change else { return Ok(()) };
        let committed = change.seal.as_ref().map(|(_, seal)| seal.last);
        let recorded = change.head.recorded();
        let point = FeedPoint {
            version: change.head_version,
            committed: committed.map_or(recorded, |last| last.max(recorded)).0,
        };
        // A live head the follower was never given says nothing it does not know. An ended one does.
        let unheld = if read.by_id || matches!(change.head, Head::End { .. }) { 0 } else { change.head_version };
        if !seen.read(held_point(state, read.from, unheld), point) {
            return Ok(());
        }
        match self.apply_head(read, &change, committed, state, cursors, changes).await {
            // The log could not supply it now. If no owner does either, the next read says so.
            Ok(()) | Err(Reason::IncompleteHistory(_) | Reason::Unavailable(_) | Reason::Busy(_)) => Ok(()),
            Err(reason) => Err(reason),
        }
    }

    /// Applies the head as a feed entry, under the same continuity checks. When the writer moved to a new segment, the
    /// rest of the held one is delivered first.
    async fn apply_head(
        &self, read: &HeadRead<'_>, change: &FeedChange, committed: Option<Lsn>,
        state: Option<&proto::PoolWatchDatabaseCursor>, cursors: &DatabaseCursors, changes: &mut PageChanges,
    ) -> Reply<()> {
        let applied = self
            .apply_feed_change(read.verifier, read.capability, read.ranges, change, committed, cursors, changes)
            .await?;
        let (Applied::AwaitingPredecessor, Some(state)) = (applied, state) else { return Ok(()) };
        let Some(Head::Hot { genesis, .. }) = cursor_head(read.verifier, &change.db, state)? else { return Ok(()) };
        let Some(seal) = read.verifier.segment_end(&genesis).await.map_err(|error| refusal(&error))? else {
            return Ok(());
        };
        let rest = FeedChange {
            db: change.db.clone(),
            feed_key: change.feed_key.clone(),
            head_version: state.head.as_ref().map_or(0, |head| head.version),
            kind: FeedChangeKind::Hot { writer_epoch: genesis.predecessor_end().0 },
            head: Head::hot(genesis.clone()),
            source_id: 0,
            source_seq: 0,
            seal: Some((Arc::new(genesis), seal)),
            birth: None,
        };
        let applied = self
            .apply_feed_change(read.verifier, read.capability, read.ranges, &rest, Some(seal.last), cursors, changes)
            .await?;
        if applied == Applied::Consumed {
            self.apply_feed_change(read.verifier, read.capability, read.ranges, change, committed, cursors, changes)
                .await?;
        }
        Ok(())
    }
}
