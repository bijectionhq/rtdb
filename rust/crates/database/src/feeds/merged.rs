//! The change feed of a database of several shards (SHARD-v1 §4, §7): a k-way merge of its streams' feeds by version.
//!
//! - Each stream reads its own applied batches and its own `rtdb$batches`, which is stream-local; the feed unions them.
//! - A version two streams both hold (a cross-shard version, §6) is emitted once, as one group.
//! - Progress is the minimum completeness of the merged streams: the feed passes no version a stream may still write
//!   below.
//! - Cursors are versions, so a feed resumes across a split: a stream contributes only the versions it owns, above the
//!   version it was born at, and a receiver's adopted tail is never emitted twice.
//!
//! A database of one shard reads one stream, which is [`change_page`] itself.

use rtdb_value::labels::ReaderScope;
use std::collections::{BTreeSet, BinaryHeap};

use crate::{retained_batches::{AppliedBatch, FeedHistory}, sharded_read::PlacementChange};
use rtdb_value::{error::{Anomaly, Result}, coord::Cut as Basis};

use super::feed::{CHANGE_IMAGE_READ_BYTES, ChangeGroup, ChangeOrder, ChangePage, ChangeSource, Changes, append_change_rows, change_page};

/// One stream of a merged feed.
pub struct StreamFeed<'a> {
    /// The stream's head and files: its batches, its `rtdb$batches` and its before images.
    pub source: ChangeSource<'a>,
    /// The version the stream was born at: it contributes only versions above it (0 for home). A split's receiver is
    /// born at its `Place`, so the giver's tail it adopted is the giver's to emit.
    pub born: u64,
    /// The version the stream is complete through (V5), which its head has applied: no frame of it at or below this
    /// lands later, and every one is in `source`.
    pub complete: u64,
}

/// Merges `streams`, each ascending by version, into one ascending sequence, with every version two streams both hold
/// emitted once, holding each stream's item in stream order.
pub fn merge_by_version<T>(streams: Vec<Vec<(u64, T)>>) -> Vec<(u64, Vec<T>)> {
    struct Next(u64, usize);
    impl PartialEq for Next { fn eq(&self, other: &Self) -> bool { (self.0, self.1) == (other.0, other.1) } }
    impl Eq for Next {}
    impl PartialOrd for Next { fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> { Some(self.cmp(other)) } }
    // A min-heap on (version, stream).
    impl Ord for Next { fn cmp(&self, other: &Self) -> std::cmp::Ordering { (other.0, other.1).cmp(&(self.0, self.1)) } }

    let mut streams: Vec<std::iter::Peekable<std::vec::IntoIter<(u64, T)>>> =
        streams.into_iter().map(|stream| stream.into_iter().peekable()).collect();
    let mut heap: BinaryHeap<Next> = streams.iter_mut().enumerate()
        .filter_map(|(index, stream)| stream.peek().map(|(version, _)| Next(*version, index))).collect();
    let mut merged: Vec<(u64, Vec<T>)> = Vec::new();
    while let Some(Next(version, index)) = heap.pop() {
        let Some((_, item)) = streams[index].next() else { continue };
        if let Some(next) = streams[index].peek() {
            heap.push(Next(next.0, index));
        }
        match merged.last_mut() {
            Some((last, items)) if *last == version => items.push(item),
            _ => merged.push((version, vec![item])),
        }
    }
    merged
}

/// The versions in `(after, upper]` each stream contributes: those above the stream's birth.
pub fn owned_window(after: u64, upper: u64, born: u64) -> Option<(u64, u64)> {
    let after = after.max(born);
    (after < upper).then_some((after, upper))
}

/// The window `(from, to]` of versions whose placement changes a page carries: the versions the page covers, which a
/// page's neighbours never overlap, so a `Place` is emitted once. Going up it is `(after, through]`; going down the
/// page read the versions above its resume point `through`, up to `upper`.
fn placement_window(descending: bool, after: u64, through: u64, upper: u64) -> (u64, u64) {
    if descending { (through, upper) } else { (after, through) }
}

/// A page of the feed of a database of several shards (SHARD-v1 §4). `streams[0]` is home's, whose database id the
/// cursors name and whose head carries the restore boundaries (global records). One stream is [`change_page`].
///
/// `changes` are the placement changes the database's `Place` records left (SHARD-v2 ix-interface 3, from the placement
/// map the feed reads through): the page carries those at versions in the window it covers, `(after, through]` going up
/// and `(through, upper]` going down, so each is emitted once, ordered at its `Place` version, across pages.
pub async fn merged_change_page(
    streams: &[StreamFeed<'_>], request: &Changes, scope: &ReaderScope, changes: impl Fn(u64, u64) -> Vec<PlacementChange>,
) -> Result<ChangePage> {
    let home = match streams {
        [] => return Err(Anomaly::from_code(crate::errors::READ_EMPTY, "A feed reads at least one stream")),
        [one] => {
            let source = ChangeSource { head: one.source.head, storage: one.source.storage, memory: one.source.memory,
                floor: one.source.floor, generation: one.source.generation };
            return change_page(source, request, scope).await;
        }
        [home, ..] => home,
    };
    let database_id = home.source.head.cut().basis.database_id();
    let position = |basis: Basis| {
        if basis.database_id() != database_id {
            return Err(Anomaly::from_code(crate::errors::FOREIGN_BASIS, "The basis belongs to another database id"));
        }
        Ok(basis.position())
    };
    request.require_limit()?;
    let after = request.after.map(position).transpose()?.unwrap_or(0);
    if streams.iter().any(|stream| after < stream.source.floor) {
        return Err(Anomaly::from_code(crate::errors::CURSOR_EXPIRED, "The changes cursor is below the retained floor"));
    }
    let until = request.until.map(position).transpose()?;
    if until.is_some_and(|until| until < after) {
        return Err(Anomaly::from_code(crate::errors::CHANGE_RANGE, "The change interval is inverted"));
    }
    // Progress: no stream may still write at or below it.
    let head = streams.iter().map(|stream| stream.complete).min().unwrap_or(0);
    if after > head {
        return Err(Anomaly::from_code(crate::errors::CHANGE_BASIS_AHEAD, "The requested basis is not complete on every shard"));
    }
    let bound = FeedHistory::from_head(home.source.head).bound(after, until.unwrap_or(u64::MAX).min(head))?;
    let upper = bound.through;
    let mut read = Vec::with_capacity(streams.len());
    for (index, stream) in streams.iter().enumerate() {
        let Some((from, to)) = owned_window(after, upper, stream.born) else {
            read.push(Vec::new());
            continue;
        };
        let batches = stream.source.batches(&request.tables, from, to).await?;
        read.push(batches.into_iter().map(|batch| (batch.cut.basis.position(), (index, batch))).collect());
    }
    let merged = merge_by_version::<(usize, AppliedBatch)>(read);
    let descending = request.order == ChangeOrder::Descending;
    let order: Box<dyn Iterator<Item = &(u64, Vec<(usize, AppliedBatch)>)> + Send> =
        if descending { Box::new(merged.iter().rev()) } else { Box::new(merged.iter()) };
    let mut page = Vec::new();
    let mut next = None;
    for (version, parts) in order {
        if page.len() == request.limit {
            next = Some(*version);
            break;
        }
        let mut rows = Vec::new();
        // The rows earlier parts of the version emitted. Two shards' parts of a cross-shard version write disjoint
        // places; a row two parts both hold is one batch held twice, by a stream that adopted its file from another
        // (a receiver reopened at a wake, or home after a merge), and is emitted once.
        let mut emitted = BTreeSet::new();
        for (index, batch) in parts {
            let source = &streams[*index].source;
            let writes: Vec<_> = batch.writes.iter()
                .filter(|write| !emitted.contains(&(write.table.clone(), write.event.iid)))
                .filter(|write| source.exposes_table(scope, &write.table, batch.cut.system_time))
                .collect();
            let before = source.storage.point_histories(
                source.head, batch.previous, writes.iter().map(|write| (write.table.clone(), write.event.iid)),
                CHANGE_IMAGE_READ_BYTES, scope,
            ).await?;
            for write in &writes {
                let previous = before.point(&write.table, write.event.iid)?;
                let previous: Vec<_> = previous.iter()
                    .filter(|event| source.exposes_table(scope, &write.table, event.system_from)).cloned().collect();
                let mut written = write.event.clone();
                crate::visibility::project_event_at_cut(source.head, &write.table, batch.cut.basis, &mut written, scope);
                append_change_rows(&mut rows, &write.table, &write.id, &written, &previous, request.images)?;
            }
            emitted.extend(writes.iter().map(|write| (write.table.clone(), write.event.iid)));
        }
        if rows.is_empty() && *scope != ReaderScope::Unrestricted { continue; }
        let cut = parts.first().map(|(_, batch)| batch.cut)
            .ok_or_else(|| Anomaly::from_code(crate::errors::TRANSACTION_ORDER, "A merged version holds a batch"))?;
        page.push(ChangeGroup { cut, rows });
    }
    let through = match (descending, next, page.last()) {
        (true, Some(next), _) => next,
        (false, Some(_), Some(group)) => group.cut.basis.position(),
        (true, None, _) => after,
        _ => upper.max(after),
    };
    let (from, to) = placement_window(descending, after, through, upper);
    let placements = changes(from, to);
    Ok(ChangePage {
        restored: bound.restored,
        groups: page,
        placements,
        through: Basis::new(database_id, through),
        complete: next.is_none() && until.is_none_or(|until| until <= head),
        key_generation: home.source.generation,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_placement_windows_of_successive_pages_never_overlap_so_a_place_is_emitted_once() {
        // Up: pages (0, 5], (5, 9], (9, 12] cover every version once.
        let up = [placement_window(false, 0, 5, 12), placement_window(false, 5, 9, 12), placement_window(false, 9, 12, 12)];
        assert_eq!(up, [(0, 5), (5, 9), (9, 12)]);
        // Down: the first page read (7, 12] and resumed at 7, the next read (3, 7], and the last (0, 3].
        let down = [placement_window(true, 0, 7, 12), placement_window(true, 0, 3, 7), placement_window(true, 0, 0, 3)];
        assert_eq!(down, [(7, 12), (3, 7), (0, 3)]);
    }

    #[test]
    fn the_feed_merges_its_streams_by_version_and_emits_a_version_two_streams_hold_once() {
        let merged = merge_by_version(vec![vec![(1, 'a'), (4, 'a'), (6, 'a')], vec![(2, 'b'), (4, 'b')], vec![], vec![(3, 'c')]]);
        assert_eq!(merged, vec![(1, vec!['a']), (2, vec!['b']), (3, vec!['c']), (4, vec!['a', 'b']), (6, vec!['a'])]);
        assert_eq!(merge_by_version(vec![vec![(5, ())]]), vec![(5, vec![()])], "one stream is itself");
    }

    /// A feed read in pages over a split at version 6: the giver holds 3, 5 and 9; the receiver, born at the split,
    /// adopted the giver's 5 and then wrote 7 and 10.
    fn page(after: u64, upper: u64, limit: usize) -> Vec<u64> {
        page_of(&[(vec![3, 5, 9], 0), (vec![5, 7, 10], 6)], after, upper, limit)
    }

    /// The versions a page of `streams`, each its versions and the version it was born at, emits in `(after, upper]`.
    fn page_of(streams: &[(Vec<u64>, u64)], after: u64, upper: u64, limit: usize) -> Vec<u64> {
        let read = streams.iter().map(|(versions, born)| match owned_window(after, upper, *born) {
            Some((from, to)) => versions.iter().filter(|version| from < **version && **version <= to).map(|version| (*version, ())).collect(),
            None => Vec::new(),
        }).collect();
        merge_by_version(read).into_iter().map(|(version, _)| version).take(limit).collect()
    }

    #[test]
    fn a_feed_resumes_across_a_split_from_a_version_cursor_and_never_emits_an_adopted_version_twice() {
        assert_eq!(page(0, 10, 100), vec![3, 5, 7, 9, 10], "the adopted 5 is the giver's alone");
        let first = page(0, 10, 2);
        assert_eq!(first, vec![3, 5]);
        let resumed = page(*first.last().unwrap(), 10, 100);
        assert_eq!(resumed, vec![7, 9, 10], "the version cursor resumes on both sides of the split");
        assert_eq!(page(4, 8, 100), vec![5, 7], "progress bounds the page: nothing above the minimum completeness");
    }

    /// A feed read across a split at 6 and then a merge at 11. Before the merge the giver, home, holds 3, 5 and 9, and
    /// the receiver, born at 6, adopted 5 and wrote 7 and 10. The merge retires the receiver: home takes its files back,
    /// so home alone holds every version, 5 twice (its own and the receiver's copy), and goes on to write 12.
    #[test]
    fn a_feed_resumes_across_a_split_and_then_a_merge_from_a_version_cursor() {
        let split = [(vec![3, 5, 9], 0), (vec![5, 7, 10], 6)];
        let merged = [(vec![3, 5, 5, 7, 9, 10, 12], 0)];
        let first = page_of(&split, 0, 10, 3);
        assert_eq!(first, vec![3, 5, 7], "a page read while both shards ran");
        let resumed = page_of(&merged, *first.last().unwrap(), 12, 100);
        assert_eq!(resumed, vec![9, 10, 12], "the cursor resumes on home alone, with the receiver's 10 now home's");
        assert_eq!(page_of(&merged, 0, 12, 100), vec![3, 5, 7, 9, 10, 12], "the copy of 5 home took back is one version");
        let wake = [(vec![3, 5, 9], 0), (vec![3, 5, 7, 10], 0)];
        assert_eq!(page_of(&wake, 0, 10, 100), vec![3, 5, 7, 9, 10],
            "a receiver reopened at a wake, born 0, shares the versions it adopted, each emitted once");
    }
}
