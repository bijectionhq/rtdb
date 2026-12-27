//! Reads of each followed database's own head, at a fixed period.
//!
//! The feed names a database when a keeper reports a commit in it, or after a gap. A head that changed without a commit, as
//! at a suspension or a drop, is named by neither, and a keeper can keep a commit to itself. The head register and a quorum of
//! the segment's keepers answer here, so such an advance is delivered from the log, or the follower is told its history is
//! incomplete.
//!
//! A database that no page ever named is not read this way unless the follower asked for it by id.

use rtdb_pool_feed::{FeedPoint, HeadReads};

use super::*;
use super::pool_watch_step::{head_progress, held_version, observe_head, predecessor, retry_head, unheld_version};

/// What one database's head read is applied for.
pub(super) struct HeadRead<'a> {
    pub(super) reader: FeedReader<'a>,
    pub(super) database: uuid::Uuid,
    /// The position the follower started from. It is told of nothing at or below it.
    pub(super) from: u64,
    /// The follower asked for this database by id and holds no head of it, so a live one is news as well.
    pub(super) by_id: bool,
}

/// What the follower holds. `unheld` is the head version to assume while it holds no head.
pub(super) fn held_point(state: Option<&proto::PoolWatchDatabaseCursor>, from: u64, unheld: u64) -> FeedPoint {
    FeedPoint {
        version: held_version(state.and_then(|state| state.head.as_ref()).map(|head| head.version), unheld),
        committed: head_progress(from, state.and_then(|state| state.committed.as_ref()).and_then(|cut| cut.position)),
    }
}

/// What the head and the keeper quorum of `change` show.
fn told_point(change: &FeedChange) -> FeedPoint {
    FeedPoint {
        version: change.head_version,
        committed: head_progress(change.head.recorded().0, change.seal.as_ref().map(|(_, seal)| seal.last.0)),
    }
}

impl PoolWatch {
    /// Applies `change`, which the feed told, unless the follower holds all of it. A commit is named by each keeper that holds
    /// it and once more after a gap, so one change comes several times.
    pub(super) async fn apply_told(
        &self, reader: &FeedReader<'_>, change: &FeedChange, cursors: &DatabaseCursors, changes: &mut PageChanges,
    ) -> Reply<Applied> {
        let state = changes.cursor(cursors, change.db.db.as_bytes()).filter(|state| state.head.is_some());
        if state.is_some_and(|state| held_point(Some(state), 0, 0).covers(told_point(change))) {
            return Ok(Applied::Consumed);
        }
        self.apply_head(reader, change, cursors, changes).await
    }

    /// Judges `change`, the head just read, against the follower's cursor and applies what the feed left out.
    /// `None` says the head could not be read now, or is no longer in this pool.
    ///
    /// Refuses `IncompleteHistory` when the advance seen by the previous read is still undelivered.
    pub(super) async fn settle_head(
        &self, read: &HeadRead<'_>, change: Option<FeedChange>, seen: &mut HeadReads, cursors: &DatabaseCursors,
        changes: &mut PageChanges,
    ) -> Reply<()> {
        let state = cursors.get(read.database.as_bytes().as_slice()).map(|held| &held.cursor);
        let overdue = seen.overdue(held_point(state, read.from, 0));
        let Some(change) = observe_head(overdue, change, incomplete())? else { return Ok(()) };
        // A live head the follower was never given says nothing it does not know. An ended one does.
        let unheld = unheld_version(read.by_id, matches!(change.head, Head::Ended { .. }), change.head_version);
        if !seen.read(held_point(state, read.from, unheld), told_point(&change)) {
            return Ok(());
        }
        match self.apply_head(&read.reader, &change, cursors, changes).await {
            // The log could not supply it now. If the feed does not either, the next read says so.
            Ok(_) | Err(Reason::IncompleteHistory(_) | Reason::Unavailable(_) | Reason::ReplicationDiffers(_) | Reason::Busy(_)) => Ok(()),
            Err(reason) => Err(reason),
        }
    }

    /// Applies the head as a feed entry, under the same continuity checks. When the writer moved to a new segment, the
    /// rest of the held one is delivered first.
    async fn apply_head(
        &self, reader: &FeedReader<'_>, change: &FeedChange, cursors: &DatabaseCursors, changes: &mut PageChanges,
    ) -> Reply<Applied> {
        let committed = change.seal.as_ref().map(|(_, seal)| seal.last);
        let applied = self.apply_feed_change(reader, change, committed, cursors, changes).await?;
        let state = changes.cursor(cursors, change.db.db.as_bytes()).cloned();
        let Some(state) = predecessor(applied, state) else { return Ok(applied) };
        let Some(HeldHead::Stands(Head::Open { genesis, .. })) = cursor_head(reader.verifier, &change.db, &state)? else { return Ok(applied) };
        let Some(seal) = reader.verifier.segment_end(&genesis).await.map_err(|error| refusal(&error))? else {
            return Ok(applied);
        };
        let last = seal.last;
        let rest = FeedChange {
            db: change.db.clone(),
            feed_key: change.feed_key.clone(),
            head_version: held_version(state.head.as_ref().map(|head| head.version), 0),
            kind: FeedChangeKind::Hot { writer_epoch: genesis.predecessor_end().0 },
            head: Head::open(genesis.clone()),
            source_id: 0,
            source_seq: 0,
            seal: Some((Arc::new(genesis), seal)),
            birth: None,
        };
        let applied = self.apply_feed_change(reader, &rest, Some(last), cursors, changes).await?;
        if retry_head(applied) {
            return self.apply_feed_change(reader, change, committed, cursors, changes).await;
        }
        Ok(applied)
    }
}
