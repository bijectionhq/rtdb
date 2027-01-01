//! Where a reader of the pool feed stands: one place in the write-ahead log of each keeper, and the heads it still has to
//! read after a gap.

use std::{ops::{Deref, DerefMut}, sync::Arc};

use bytes::BufMut;
use rtdb_log::{CommitPage, FeedCursor, SourceId, StoreId};
use rtdb_value::error::{Anomaly, Result};

use super::{cursor_step, errors, position_step, ring_step::{self, Ring}};

const POSITION_TAG: &[u8] = b"rtdb/pool-feed-pos/v3\0";
const JOINED_BYTES: usize = 16 + 1;
const AT_BYTES: usize = JOINED_BYTES + 16 + 8;

/// How far a reader has read one keeper.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum KeeperPoint {
    /// The keeper joined the pool's segments after the reader began, and was not read yet. Nothing is missing only if its
    /// log still holds its first row.
    Joined,
    At { store: StoreId, wal_seq: u64 },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct KeeperCursor {
    pub keeper: SourceId,
    pub point: KeeperPoint,
}

impl KeeperCursor {
    /// The exclusive position to ask the keeper for.
    pub(crate) fn since(&self) -> u64 {
        match self.point {
            KeeperPoint::Joined => 0,
            KeeperPoint::At { wal_seq, .. } => wal_seq,
        }
    }

    /// Whether `page` goes on from here without a gap.
    pub(crate) fn is_continued_by(&self, page: &CommitPage) -> bool {
        match self.point {
            KeeperPoint::Joined => page.from.source == self.keeper && page.from.sequence == 0,
            KeeperPoint::At { store, wal_seq } => page.continues(FeedCursor { source: self.keeper, store, sequence: wal_seq }),
        }
    }
}

/// A delivered page and its reader share the snapshot until one of them advances.
#[derive(Clone, Debug, PartialEq, Eq)]
struct KeeperCursors(Arc<Vec<KeeperCursor>>);

impl Deref for KeeperCursors {
    type Target = Vec<KeeperCursor>;

    fn deref(&self) -> &Self::Target { &self.0 }
}

impl DerefMut for KeeperCursors {
    fn deref_mut(&mut self) -> &mut Self::Target { Arc::make_mut(&mut self.0) }
}

/// Where a reader of the feed stands. The keepers that are read next come first.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FeedPosition {
    cursors: KeeperCursors,
    owed: Option<Ring>,
}

impl FeedPosition {
    pub fn new(cursors: Vec<KeeperCursor>) -> Self { Self { cursors: KeeperCursors(Arc::new(cursors)), owed: None } }

    pub fn cursors(&self) -> &[KeeperCursor] { &self.cursors }

    /// Whether a gap left heads to read.
    pub fn owes_heads(&self) -> bool { self.owed.is_some() }

    pub(crate) fn ring(&self) -> Option<Ring> { self.owed }

    pub(crate) fn owe_heads(&mut self) { self.owed = Some(ring_step::owe(self.owed)); }

    pub(crate) fn set_ring(&mut self, ring: Option<Ring>) { self.owed = ring; }

    pub(crate) fn holds(&self, keeper: SourceId) -> bool { self.cursors.iter().any(|held| held.keeper == keeper) }

    /// Begins to read each of `keepers` that the reader does not read yet.
    pub(crate) fn join(&mut self, keepers: &[SourceId]) {
        for keeper in keepers {
            if !self.holds(*keeper) {
                self.cursors.push(KeeperCursor { keeper: *keeper, point: KeeperPoint::Joined });
            }
        }
    }

    /// Moves past `page` of `keeper`. A page that does not go on from where the reader stands leaves every head to read,
    /// because a commit of any database can be missing before it.
    pub(crate) fn take(&mut self, keeper: SourceId, page: &CommitPage) {
        let Some(held) = self.cursors.iter_mut().find(|held| held.keeper == keeper) else { return };
        let continued = held.is_continued_by(page);
        held.point = KeeperPoint::At { store: page.next.store, wal_seq: page.next.sequence };
        if !continued {
            self.owe_heads();
        }
    }

    /// Stops reading `keeper`.
    pub(crate) fn leave(&mut self, keeper: SourceId) { self.cursors.retain(|held| held.keeper != keeper); }

    /// Lets the keepers that `read` does not hold be read first.
    pub(crate) fn pass_turn(&mut self, read: &[SourceId]) {
        self.cursors.sort_by_key(|held| read.contains(&held.keeper));
    }

    /// Writes the count of cursors and each cursor, then the ring. All numbers are big-endian. A cursor is the keeper, a
    /// presence byte, and the store and the position where the keeper was read. The ring is a tag byte, then a presence byte
    /// with the database it stands at, and the database it ends at where the tag names one.
    pub fn encode(&self) -> Result<Vec<u8>> {
        let count = u32::try_from(self.cursors.len()).map_err(|e| Anomaly::from_code(errors::POOL_FEED_CODEC, e.to_string()))?;
        let cursors = self.cursors.iter().map(|cursor| match cursor.point {
            KeeperPoint::Joined => JOINED_BYTES,
            KeeperPoint::At { .. } => AT_BYTES,
        }).sum::<usize>();
        let ring = self.owed.map_or(1, |Ring { after, until }| {
            let (_, end) = ring_step::until_frame(until);
            2 + 16 * (usize::from(after.is_some()) + usize::from(end.is_some()))
        });
        let mut out = Vec::with_capacity(POSITION_TAG.len() + 4 + cursors + ring);
        out.extend_from_slice(POSITION_TAG);
        out.put_u32(count);
        for cursor in self.cursors.iter() {
            out.put_u128(cursor.keeper.0);
            match cursor.point {
                KeeperPoint::Joined => out.put_u8(position_step::presence_tag(false)),
                KeeperPoint::At { store, wal_seq } => {
                    out.put_u8(position_step::presence_tag(true));
                    out.put_u128(store.0);
                    out.put_u64(wal_seq);
                }
            }
        }
        encode_ring(&mut out, self.owed);
        Ok(out)
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let malformed = |detail: &'static str| Anomaly::from_code(errors::MALFORMED_POSITION, detail);
        let mut body = bytes.strip_prefix(POSITION_TAG).ok_or_else(|| malformed("Unknown PoolFeed position tag"))?;
        let position = decode_body(&mut body).ok_or_else(|| malformed("Invalid PoolFeed position body"))?;
        if !cursor_step::body_complete(body.len()) {
            return Err(malformed("Invalid PoolFeed position body"));
        }
        Ok(position)
    }
}

const NO_RING: u8 = 0;

fn encode_ring(out: &mut Vec<u8>, ring: Option<Ring>) {
    let Some(Ring { after, until }) = ring else { return out.put_u8(NO_RING) };
    let (tag, end) = ring_step::until_frame(until);
    out.put_u8(tag);
    out.put_u8(position_step::presence_tag(after.is_some()));
    for database in [after, end].into_iter().flatten() {
        out.put_u128(database);
    }
}

fn decode_body(input: &mut &[u8]) -> Option<FeedPosition> {
    let count = take_u32(input)? as usize;
    if count > input.len().checked_sub(1)? / JOINED_BYTES {
        return None;
    }
    // Bound the initial reservation until the cursor tags and keeper identities have been checked.
    let mut position = FeedPosition::new(Vec::with_capacity(count.min(128)));
    let mut keepers = std::collections::BTreeSet::new();
    for _ in 0..count {
        let cursor = decode_cursor(input)?;
        if !keepers.insert(cursor.keeper.0) {
            return None;
        }
        position.cursors.push(cursor);
    }
    position.owed = decode_ring(input)?;
    Some(position)
}

fn decode_cursor(input: &mut &[u8]) -> Option<KeeperCursor> {
    let keeper = SourceId(take_u128(input)?);
    let point = if position_step::is_present(take_u8(input)?)? {
        KeeperPoint::At { store: StoreId(take_u128(input)?), wal_seq: take_u64(input)? }
    } else {
        KeeperPoint::Joined
    };
    Some(KeeperCursor { keeper, point })
}

/// The outer `None` is a body that no writer writes.
fn decode_ring(input: &mut &[u8]) -> Option<Option<Ring>> {
    let tag = take_u8(input)?;
    if tag == NO_RING {
        return Some(None);
    }
    let after = position_step::is_present(take_u8(input)?)?;
    let after = take_database(input, after)?;
    let end = take_database(input, ring_step::names_end(tag)?)?;
    Some(Some(Ring { after, until: ring_step::until_of(tag, end)? }))
}

/// The outer `None` is an input that ends before the database that it has to hold.
fn take_database(input: &mut &[u8], present: bool) -> Option<Option<u128>> {
    if present { take_u128(input).map(Some) } else { Some(None) }
}

fn take_bytes<const N: usize>(input: &mut &[u8]) -> Option<[u8; N]> {
    let (&bytes, rest) = (*input).split_first_chunk::<N>()?;
    *input = rest;
    Some(bytes)
}

fn take_u8(input: &mut &[u8]) -> Option<u8> { take_bytes(input).map(u8::from_be_bytes) }

fn take_u32(input: &mut &[u8]) -> Option<u32> { take_bytes(input).map(u32::from_be_bytes) }

fn take_u64(input: &mut &[u8]) -> Option<u64> { take_bytes(input).map(u64::from_be_bytes) }

fn take_u128(input: &mut &[u8]) -> Option<u128> { take_bytes(input).map(u128::from_be_bytes) }

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ring_step::Until;

    fn cursor(keeper: u128, store: u128, wal_seq: u64) -> KeeperCursor {
        KeeperCursor { keeper: SourceId(keeper), point: KeeperPoint::At { store: StoreId(store), wal_seq } }
    }

    fn page(store: u128, from_wal_seq: u64, next_wal_seq: u64) -> CommitPage {
        let cursor = |sequence| FeedCursor { source: SourceId(1), store: StoreId(store), sequence };
        CommitPage { from: cursor(from_wal_seq), next: cursor(next_wal_seq), hints: Vec::new() }
    }

    #[test]
    fn a_delivered_cursor_snapshot_detaches_only_on_mutation() {
        let sent = FeedPosition::new(vec![cursor(1, 7, 4), cursor(2, 8, 3)]);
        let mut next = sent.clone();
        next.join(&[SourceId(1)]);
        next.owe_heads();
        assert!(std::ptr::eq(sent.cursors(), next.cursors()));
        assert!(!sent.owes_heads());
        next.take(SourceId(1), &page(7, 4, 9));
        assert_ne!(sent.cursors().as_ptr(), next.cursors().as_ptr());
        next.pass_turn(&[SourceId(1)]);
        assert_eq!(sent.cursors(), &[cursor(1, 7, 4), cursor(2, 8, 3)]);
        assert_eq!(next.cursors(), &[cursor(2, 8, 3), cursor(1, 7, 9)]);
    }

    #[test]
    fn a_position_reads_back_as_it_was_written() {
        let joined = KeeperCursor { keeper: SourceId(u128::MAX), point: KeeperPoint::Joined };
        for ring in [
            None,
            Some(Ring { after: None, until: Until::End }),
            Some(Ring { after: Some(4), until: Until::Wrap(4) }),
            Some(Ring { after: None, until: Until::At(u128::MAX) }),
        ] {
            let mut position = FeedPosition::new(vec![cursor(9, 3, u64::MAX), joined, cursor(1, 2, 0)]);
            position.set_ring(ring);
            let bytes = position.encode().unwrap();
            assert_eq!(bytes.len(), bytes.capacity());
            assert_eq!(FeedPosition::decode(&bytes).unwrap(), position);
        }
        let none = FeedPosition::new(Vec::new());
        assert_eq!(FeedPosition::decode(&none.encode().unwrap()).unwrap(), none);
    }

    #[test]
    fn a_position_that_no_reader_wrote_is_refused() {
        let mut position = FeedPosition::new(vec![cursor(1, 2, 3)]);
        position.owe_heads();
        let whole = position.encode().unwrap();
        for cut in 0..whole.len() {
            assert_eq!(FeedPosition::decode(&whole[..cut]).unwrap_err().code, errors::MALFORMED_POSITION, "cut at {cut}");
        }
        let mut tagged = whole.clone();
        let tag = whole.len() - 2;
        assert_eq!(tagged[tag..], [1, 0], "a ring to the end, from the first database");
        tagged[tag] = 4;
        let trailing = [whole.as_slice(), &[0]].concat();
        let twice = FeedPosition::new(vec![cursor(1, 2, 3), cursor(1, 2, 4)]).encode().unwrap();
        let impossible = [POSITION_TAG, &u32::MAX.to_be_bytes(), &[NO_RING]].concat();
        for bytes in [tagged, trailing, twice, impossible, b"rtdb/pool-feed-pos/v2\0\0\0\0\0\0\0\0\0".to_vec()] {
            assert_eq!(FeedPosition::decode(&bytes).unwrap_err().code, errors::MALFORMED_POSITION);
        }
    }

    #[test]
    fn a_page_from_another_place_or_store_leaves_every_head_to_read() {
        let after = |page: CommitPage| {
            let mut position = FeedPosition::new(vec![cursor(1, 7, 4)]);
            position.take(SourceId(1), &page);
            (position.cursors().to_vec(), position.owes_heads())
        };
        assert_eq!(after(page(7, 4, 9)), (vec![cursor(1, 7, 9)], false));
        assert_eq!(after(page(7, 6, 9)), (vec![cursor(1, 7, 9)], true), "the keeper dropped rows");
        assert_eq!(after(page(8, 4, 9)), (vec![cursor(1, 8, 9)], true), "another store numbers its own rows");
    }

    #[test]
    fn a_keeper_that_joins_is_whole_only_from_its_first_row() {
        let after = |from| {
            let mut position = FeedPosition::new(Vec::new());
            position.join(&[SourceId(1), SourceId(1)]);
            assert_eq!(position.cursors().len(), 1);
            position.take(SourceId(1), &page(7, from, 9));
            position.owes_heads()
        };
        assert!(!after(0));
        assert!(after(3));
    }
}
