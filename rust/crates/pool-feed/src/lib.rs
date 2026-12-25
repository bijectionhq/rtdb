//! Single pool-feed reader (`PoolFeed`) and per-subscriber Active Object (`FeedSubscription`)
//! over Logkeeper's head-advance stream ONLY
//! (Pass C §1.8, §2, §3.3, §3.5, T27, T28, T29, T31, T32, binding Amendment 7 & Amendment 11,
//! and coordinator C5 definition against Logkeeper LKVIEW-v1).
//!
//! Binding LKVIEW-v1 / C5 contract:
//! - [`PoolFeed`] and [`FeedSubscription`] read keeper advances ONLY through the passive
//!   [`KeeperAdvanceSource`] port (`lookup`, `read`, `replay`, `await_advance`).
//! - A caught-up subscriber waits on the keeper itself (Pass C T29): a bounded long-poll on the
//!   owner-addressed advance read, which answers once a range's tail passes the cursor or the
//!   bound elapses. No node-wide broker or local signal wakes a subscriber.
//! - [`RangeCursor`] holds `{ range_id, at }` where `at` is Logkeeper's opaque position in that
//!   range; RTDB never assumes sequence 0 and never synthesises a start cursor.
//! - A range is closed for a client ONLY when a page ends with [`RangePageEnd::Successors`]; a
//!   change of view epoch never closes a range by itself.
//! - A cursor is drained when every entry up to its terminal [`RangePageEnd::Successors`] page
//!   has been consumed. [`expand_drained`] replaces a drained predecessor with interval-filtered
//!   successors at the exact `start_cursors` carried by the terminal page.
//! - A merged successor starts ONLY after every predecessor intersecting the client's interval
//!   has drained.
//! - On `CursorExpired` (or keeper floor past cursor), inline lossless repair invokes `replay`
//!   from the exact cursor position (never skipping `[at, keeper_floor)`), replays a closed
//!   predecessor's certified tail up to its terminal page, and descends into successors by their
//!   exact `start_cursors`. A replay refusal produces an explicit
//!   [`Continuity::Reset`] with [`ResetReason::Gap`] and never advances past the gap silently.
#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]

#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use bytes::{Buf, BufMut, Bytes};
use following::{Cancellation, End, FeedAct, FeedNews, Following};
use futures::{FutureExt, future::BoxFuture};
use logkeeper_contract::{
    AcceptedPage, BatchSeal, DbRef, DurablePoint, EndCause, Head, Lsn, Predecessor, ReadResult, Refusal, RootBasis, Scope,
    SegmentGenesis, SegmentRef, chain_base, root_digest,
};
use rtdb_effects::actor::{Desk, Sources, drive_exclusive};
use rtdb_log::{feed_key::FeedInterval, head_annex::HeadAnnex};
use rtdb_log::scoped_head::HeadObservation;
use rtdb_log::segment_continuity::{ContinuityRefusal, SegmentContinuation};
use rtdb_history::writer_evidence::{BatchEnd, VerifiedSeal};
use rtdb_value::error::{Anomaly, Result};
use serde::{Deserialize, Serialize};
use tokio_util::sync::CancellationToken;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
mod advance;
pub use advance::{IncompleteHistory, SealStep};
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod feed_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod following;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod head_read;
pub use head_read::{Claim, FeedPoint, HeadReads, HeadSweeps, OwnerWord};
pub mod errors;

const POSITION_TAG_V1: &[u8] = b"rtdb/pool-feed-pos/v1\0";
const POSITION_TAG_V2: &[u8] = b"rtdb/pool-feed-pos/v2\0";

/// Bound of one caught-up advance wait: the keeper answers by then even when nothing advanced.
pub const ADVANCE_WAIT: Duration = Duration::from_secs(30);

/// How often a follower reads each followed database's head from its register and its segment's keepers, whatever the
/// range owners answer. While those reads succeed, an advance no owner reports is delivered by the first read after it
/// commits, or the follower is told by the second that its history is incomplete. A subscription to one database ends when
/// two of them in a row give no head.
pub const HEAD_READ_PERIOD: Duration = Duration::from_secs(30);

/// Identity of one Logkeeper LKVIEW-v1 stream range: `(interval, birth_view)`.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RangeId {
    pub interval: FeedInterval,
    pub birth_view: u64,
}

/// Cursor within one Logkeeper LKVIEW-v1 range.
///
/// `at` is Logkeeper's opaque position in that range (e.g. owner cursor / exact source vector).
/// Logkeeper numbers successor sub-streams from 1; RTDB never assumes 0 and never synthesises `at`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RangeCursor {
    pub range_id: RangeId,
    pub at: Vec<u8>,
}

/// Range reference returned by [`KeeperAdvanceSource::lookup`] or [`RangePageEnd::Successors`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RangeRef {
    pub range_id: RangeId,
    pub start_cursor: RangeCursor,
}

/// Opaque pool-feed position covering the client's interval.
///
/// Every key in the client's interval is covered by one live cursor in `cursors`, except during a
/// merge while sibling predecessors are still draining; the merged successor waits in
/// `pending_merges` at its exact terminal start cursor until every intersecting predecessor drains.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FeedPosition {
    pub cursors: Vec<RangeCursor>,
    #[serde(default)]
    pub pending_merges: Vec<RangeCursor>,
}

impl FeedPosition {
    pub fn new(cursors: Vec<RangeCursor>) -> Self {
        Self { cursors, pending_merges: Vec::new() }
    }

    pub fn is_empty(&self) -> bool {
        self.cursors.is_empty() && self.pending_merges.is_empty()
    }

    /// Writes the live cursors followed by pending merge cursors, each list prefixed by its count.
    /// Each cursor stores its birth view, start key, optional end key (presence byte then key),
    /// and opaque keeper bytes in that order.
    /// Counts and byte lengths are big-endian u32s, and birth views are big-endian u64s.
    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut out = POSITION_TAG_V2.to_vec();
        encode_cursors(&mut out, &self.cursors)?;
        encode_cursors(&mut out, &self.pending_merges)?;
        Ok(out)
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        if let Some(mut body) = bytes.strip_prefix(POSITION_TAG_V2) {
            let malformed = || {
                Anomaly::from_code(crate::errors::MALFORMED_POSITION, "Invalid PoolFeed v2 position body")
            };
            let cursors = decode_cursors(&mut body).ok_or_else(malformed)?;
            let pending_merges = decode_cursors(&mut body).ok_or_else(malformed)?;
            if !body.is_empty() {
                return Err(malformed());
            }
            return Ok(Self { cursors, pending_merges });
        }
        if let Some(body) = bytes.strip_prefix(POSITION_TAG_V1) {
            return serde_json::from_slice(body)
                .map_err(|e| Anomaly::from_code(crate::errors::MALFORMED_POSITION, e.to_string()));
        }
        Err(Anomaly::from_code(crate::errors::MALFORMED_POSITION, "Unknown PoolFeed position tag"))
    }
}

fn encode_cursors(out: &mut Vec<u8>, cursors: &[RangeCursor]) -> Result<()> {
    encode_length(out, cursors.len())?;
    for RangeCursor { range_id, at } in cursors {
        out.put_u64(range_id.birth_view);
        encode_cursor_bytes(out, &range_id.interval.start)?;
        out.put_u8(u8::from(range_id.interval.end.is_some()));
        if let Some(end) = &range_id.interval.end {
            encode_cursor_bytes(out, end)?;
        }
        encode_cursor_bytes(out, at)?;
    }
    Ok(())
}

fn encode_cursor_bytes(out: &mut Vec<u8>, bytes: &[u8]) -> Result<()> {
    encode_length(out, bytes.len())?;
    out.extend_from_slice(bytes);
    Ok(())
}

fn encode_length(out: &mut Vec<u8>, len: usize) -> Result<()> {
    let len = u32::try_from(len).map_err(|e| Anomaly::from_code(crate::errors::POOL_FEED_CODEC, e.to_string()))?;
    out.put_u32(len);
    Ok(())
}

fn take_u8(input: &mut &[u8]) -> Option<u8> {
    match input.try_get_u8() {
        Ok(value) => Some(value),
        Err(_) => None,
    }
}

fn take_u32(input: &mut &[u8]) -> Option<u32> {
    match input.try_get_u32() {
        Ok(value) => Some(value),
        Err(_) => None,
    }
}

fn take_u64(input: &mut &[u8]) -> Option<u64> {
    match input.try_get_u64() {
        Ok(value) => Some(value),
        Err(_) => None,
    }
}

fn decode_one_cursor(input: &mut &[u8]) -> Option<RangeCursor> {
    let birth_view = take_u64(input)?;
    let start = decode_cursor_bytes(input)?;
    let end = match take_u8(input)? {
        0 => None,
        1 => Some(decode_cursor_bytes(input)?),
        _ => return None,
    };
    let at = decode_cursor_bytes(input)?;
    Some(RangeCursor { range_id: RangeId { interval: FeedInterval { start, end }, birth_view }, at })
}

fn decode_cursors(input: &mut &[u8]) -> Option<Vec<RangeCursor>> {
    let count = take_u32(input)?;
    let mut cursors = Vec::new();
    for _ in 0..count {
        cursors.push(decode_one_cursor(input)?);
    }
    Some(cursors)
}

fn decode_cursor_bytes(input: &mut &[u8]) -> Option<Vec<u8>> {
    let len = take_u32(input)? as usize;
    let (bytes, remaining) = input.split_at_checked(len)?;
    *input = remaining;
    Some(bytes.to_vec())
}

/// Pure intersection test restricted to keys within `client_interval`.
fn ranges_overlap_in_selection(
    left: &FeedInterval,
    right: &FeedInterval,
    selection: &[FeedInterval],
) -> bool {
    left.intersect(right).is_some_and(|overlap| intersects_selection(&overlap, selection))
}

fn intersects_selection(interval: &FeedInterval, selection: &[FeedInterval]) -> bool {
    selection.iter().any(|selected| interval.intersects(selected))
}

fn validate_more_range(range_id: &RangeId, next_cursor: &RangeCursor) -> std::result::Result<(), String> {
    if &next_cursor.range_id != range_id {
        return Err(format!(
            "More cursor range mismatch: expected {:?}, got {:?}",
            range_id, next_cursor.range_id
        ));
    }
    Ok(())
}

/// Pure step: advances a non-closed range cursor to `next_cursor` after a [`RangePageEnd::More`]
/// page. Never closes the range (a view epoch change never closes a range).
pub fn apply_more(
    position: &FeedPosition,
    range_id: &RangeId,
    next_cursor: RangeCursor,
) -> std::result::Result<FeedPosition, String> {
    validate_more_range(range_id, &next_cursor)?;
    let mut next = position.clone();
    let Some(slot) = next.cursors.iter_mut().find(|c| &c.range_id == range_id) else {
        return Err(format!("Cursor for range {:?} not present in FeedPosition", range_id));
    };
    *slot = next_cursor;
    Ok(next)
}

fn validate_successors(
    ranges: &[RangeRef],
    start_cursors: &[RangeCursor],
) -> std::result::Result<(), String> {
    if !feed_step::successors_header_valid(ranges.len(), start_cursors.len()) {
        return Err(format!(
            "Terminal Successors length mismatch: {} ranges vs {} start_cursors",
            ranges.len(),
            start_cursors.len()
        ));
    }
    for (range_ref, cursor) in ranges.iter().zip(start_cursors.iter()) {
        if !feed_step::successor_entry_valid(range_ref.range_id == cursor.range_id, range_ref.start_cursor == *cursor) {
            return Err(format!(
                "Terminal Successors cursor mismatch for range {:?}",
                range_ref.range_id
            ));
        }
    }
    Ok(())
}

/// Pure step: replaces a drained predecessor with its interval-filtered successors using ONLY the
/// exact `start_cursors` carried by the terminal [`RangePageEnd::Successors`] page.
///
/// A merged successor is held in `pending_merges` and activated only once NO live cursor in
/// `position.cursors` still overlaps that successor within `client_interval`.
pub fn expand_drained(
    position: &FeedPosition,
    selection: &[FeedInterval],
    drained_id: &RangeId,
    ranges: &[RangeRef],
    start_cursors: &[RangeCursor],
) -> std::result::Result<FeedPosition, String> {
    validate_successors(ranges, start_cursors)?;
    if !position.cursors.iter().any(|c| &c.range_id == drained_id) {
        return Err(format!("Drained range {:?} not live in FeedPosition", drained_id));
    }

    let mut next = position.clone();
    next.cursors.retain(|c| &c.range_id != drained_id);
    enqueue_successors(&mut next, selection, start_cursors);
    activate_successors(&mut next, selection);
    Ok(next)
}

fn enqueue_successors(
    next: &mut FeedPosition,
    selection: &[FeedInterval],
    start_cursors: &[RangeCursor],
) {
    for cursor in start_cursors {
        if !intersects_selection(&cursor.range_id.interval, selection) {
            continue;
        }
        let already_live = next.cursors.iter().any(|c| c.range_id == cursor.range_id);
        let already_pending = next.pending_merges.iter().any(|c| c.range_id == cursor.range_id);
        if !already_live && !already_pending {
            next.pending_merges.push(cursor.clone());
        }
    }
}

fn activate_successors(next: &mut FeedPosition, selection: &[FeedInterval]) {
    let mut ready = Vec::new();
    let mut still_pending = Vec::new();
    for candidate in next.pending_merges.drain(..) {
        let blocked_by_live = next.cursors.iter().any(|live| {
            ranges_overlap_in_selection(
                &live.range_id.interval,
                &candidate.range_id.interval,
                selection,
            )
        });
        if blocked_by_live {
            still_pending.push(candidate);
        } else {
            ready.push(candidate);
        }
    }
    next.pending_merges = still_pending;
    next.cursors.extend(ready);
    next.cursors.sort_by(|a, b| a.range_id.cmp(&b.range_id));
}

/// Pure step: builds an initial [`FeedPosition`] from [`KeeperAdvanceSource::lookup`] results,
/// keeping only ranges intersecting `client_interval` and using their exact `start_cursor`s.
pub fn initial_position_from_lookup(
    selection: &[FeedInterval],
    ranges: Vec<RangeRef>,
) -> std::result::Result<FeedPosition, String> {
    let mut starts = std::collections::BTreeMap::new();
    for range_ref in ranges {
        if range_ref.start_cursor.range_id != range_ref.range_id {
            return Err(format!(
                "Lookup RangeRef cursor mismatch for range {:?}",
                range_ref.range_id
            ));
        }
        if intersects_selection(&range_ref.range_id.interval, selection) {
            // Validate every occurrence, but retain only the first cursor per range.
            starts.entry(range_ref.range_id).or_insert(range_ref.start_cursor);
        }
    }
    Ok(FeedPosition::new(starts.into_values().collect()))
}

/// Pure classification of a committed head transition (Pass C §3.3, T28, T31, T32, Amendment 7).
///
/// Carries no cause field, no database-deadline `Due` kind, and no `RootsRotated` event
/// (pass M's grant-root follower delivers rotations). Keeps `RowDue` per Amendment 7.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FeedChangeKind {
    Hot { writer_epoch: u64 },
    Cold { through: u64 },
    Suspended,
    Resuming,
    Quarantined,
    /// Kept per binding Amendment 7: row-deadline fired root advanced.
    RowDue { fired_root: [u8; 32] },
    Ended(FeedEndKind),
}

/// The lifecycle notification for an ended head.
/// The head carries the keeper's end details, and cell lifecycle replay verifies terminal evidence.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FeedEndKind {
    Dropped,
    Continued,
    Split,
    Lost,
}

/// The lifecycle state the control plane projects from the head's standing record.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FeedStanding {
    Serving,
    Suspended,
    Resuming,
    Quarantined,
    /// How the End of the head says that the database ended. Every ended head comes with it.
    Ended(FeedEndKind),
}

fn head_shape(head: &Head) -> feed_step::HeadShape {
    match head {
        Head::Hot { .. } => feed_step::HeadShape::Hot,
        Head::Cold(_) => feed_step::HeadShape::Cold,
        Head::End { .. } => feed_step::HeadShape::End,
    }
}

fn standing_tag(standing: FeedStanding) -> feed_step::StandingTag {
    match standing {
        FeedStanding::Serving => feed_step::StandingTag::Serving,
        FeedStanding::Suspended => feed_step::StandingTag::Suspended,
        FeedStanding::Resuming => feed_step::StandingTag::Resuming,
        FeedStanding::Quarantined => feed_step::StandingTag::Quarantined,
        FeedStanding::Ended(_) => feed_step::StandingTag::Ended,
    }
}

fn classify_head_error(head: &Head) -> Anomaly {
    let detail = match head {
        Head::End { .. } => "An ended head came without how it ended",
        Head::Hot { .. } | Head::Cold(_) => "A head without an End came as ended",
    };
    Anomaly::from_code(errors::POOL_FEED_CODEC, detail)
}

fn materialize_change(change: feed_step::ClassifiedChange, head: &Head, standing: FeedStanding) -> FeedChangeKind {
    match change {
        feed_step::ClassifiedChange::Ended => match standing {
            FeedStanding::Ended(kind) => FeedChangeKind::Ended(kind),
            _ => FeedChangeKind::Ended(FeedEndKind::Dropped),
        },
        feed_step::ClassifiedChange::Quarantined => FeedChangeKind::Quarantined,
        feed_step::ClassifiedChange::Suspended => FeedChangeKind::Suspended,
        feed_step::ClassifiedChange::Resuming => FeedChangeKind::Resuming,
        feed_step::ClassifiedChange::Hot => FeedChangeKind::Hot { writer_epoch: head.recorded().0 },
        feed_step::ClassifiedChange::Cold | feed_step::ClassifiedChange::RowDue => {
            FeedChangeKind::Cold { through: head.recorded().0 }
        }
    }
}

/// Pure head classifier (T28): inspects the committed `Head`, `HeadAnnex`, and projected standing. A head and a standing
/// of which only one says that the database ended are refused, because a subscriber takes a drop for the proof that the data goes.
pub fn classify_head(
    head: &Head,
    annex: &HeadAnnex,
    standing: &FeedStanding,
    previous_fired_root: Option<[u8; 32]>,
) -> Result<FeedChangeKind> {
    let row_due = annex.row_deadlines.fired.is_some() && annex.row_deadlines.fired != previous_fired_root;
    let change = feed_step::classify_head_step(head_shape(head), standing_tag(*standing), row_due)
        .ok_or_else(|| classify_head_error(head))?;
    if let feed_step::ClassifiedChange::RowDue = change {
        if let Some(fired_root) = annex.row_deadlines.fired
            && previous_fired_root != Some(fired_root)
        {
            return Ok(FeedChangeKind::RowDue { fired_root });
        }
    }
    Ok(materialize_change(change, head, *standing))
}

/// One classified head change delivered in a [`FeedPage`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FeedChange {
    pub db: DbRef,
    pub feed_key: Bytes,
    pub head_version: u64,
    pub head: Head,
    pub source_id: u64,
    pub source_seq: u64,
    pub kind: FeedChangeKind,
    pub seal: Option<(Arc<SegmentGenesis>, BatchSeal)>,
    pub birth: Option<Bytes>,
}

/// Why a [`FeedPage`] lost continuity (Pass C §3.5, LKVIEW-v1 lossless repair).
/// No path advances past a gap silently; the subscriber handles `Gap` explicitly by re-deriving
/// from heads.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ResetReason {
    Gap {
        range: RangeId,
        from: Vec<u8>,
        to: Vec<u8>,
    },
}

/// Continuity indicator carried by every [`FeedPage`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Continuity {
    Continuous,
    Reset { reason: ResetReason },
}

/// Whether a [`FeedPage`] read every advance available at its `position`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FeedPageEnd {
    /// Every live cursor reported no further advance: nothing is pending past `position`.
    CaughtUp,
    /// The read stopped early (its limit, or a gap it delivers on the next read): more is
    /// pending past `position`, and the reader must read again from it.
    More,
}

/// One page returned by [`PoolFeed`] for the cell API to render directly (I09-50).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FeedPage {
    pub changes: Vec<FeedChange>,
    pub position: FeedPosition,
    pub continuity: Continuity,
    pub end: FeedPageEnd,
    pub horizons: FeedHorizons,
}

/// What the owner of each live or pending keeper range in the selection said about its completeness. It is no claim: only
/// [`HeadSweeps::claim`] makes one of it.
pub type FeedHorizons = std::collections::BTreeMap<RangeId, OwnerWord>;

fn page_horizons(position: &FeedPosition, sampled: &FeedHorizons) -> FeedHorizons {
    position.cursors.iter().chain(&position.pending_merges).map(|cursor| {
        (cursor.range_id.clone(), sampled.get(&cursor.range_id).copied().unwrap_or(OwnerWord::new(None)))
    }).collect()
}

/// One raw advance entry returned by [`KeeperAdvanceSource::read`] or [`KeeperAdvanceSource::replay`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KeeperAdvance {
    pub db: DbRef,
    pub feed_key: Bytes,
    pub head_version: u64,
    pub head: Head,
    pub annex_bytes: Bytes,
    /// The decoded control state, with any decode error retained until this entry is selected.
    pub standing: Result<FeedStanding>,
    pub previous_fired_root: Option<[u8; 32]>,
    pub source_id: u64,
    pub source_seq: u64,
    pub seal: Option<(Arc<SegmentGenesis>, BatchSeal)>,
    /// The birth the head states, absent when it states none. A birth that cannot be read is an error, never an absent one,
    /// and like the control state it is retained until this entry is selected.
    pub birth: Result<Option<Bytes>>,
}

/// Terminal or continuing end of a single range page from Logkeeper LKVIEW-v1.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RangePageEnd {
    /// Range remains open; resume from `next_cursor`.
    /// A change in view epoch never closes a range by itself.
    More { next_cursor: RangeCursor },
    /// Range is closed after this page's entries; `ranges` and `start_cursors` carry the
    /// split/merge successors and their exact start cursors (numbered from 1 per successor
    /// sub-stream by Logkeeper).
    Successors {
        ranges: Vec<RangeRef>,
        start_cursors: Vec<RangeCursor>,
    },
}

/// One page returned by [`KeeperAdvanceSource::read`] or [`KeeperAdvanceSource::replay`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RangePage {
    pub entries: Vec<KeeperAdvance>,
    pub end: RangePageEnd,
    /// The keeper's inclusive acceptance-time watermark, in Unix microseconds. It is one owner's word, so a node passes it
    /// on only through [`HeadSweeps::claim`].
    /// It describes available advances, including any past this page's cursor.
    pub complete_through_us: Option<i64>,
}

/// Exact gap reported when keeper-floor replay refuses a span (removed prefix or source backfill gap).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReplayGap {
    pub range: RangeId,
    pub from: Vec<u8>,
    pub to: Vec<u8>,
}

/// Span requested from [`KeeperAdvanceSource::replay`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReplaySpan<'a> {
    /// Inclusive upper bound: a sampled horizon for replay or the reported floor for live repair.
    pub to: Option<Vec<u8>>,
    pub limit: usize,
    /// The admitted selection, which can be narrower than the keeper range.
    pub selection: &'a [FeedInterval],
}

/// Outcome of [`KeeperAdvanceSource::replay`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ReplayOutcome {
    Page { page: RangePage, examined: usize },
    ReplayRefused { gap: ReplayGap },
}

/// Error from [`KeeperAdvanceSource::read`] or [`KeeperAdvanceSource::replay`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ReadRangeError {
    /// Live read fell behind retention or keeper floor passed `cursor`: repair must call `replay`
    /// from `cursor`'s exact position without skipping `[cursor.at, keeper_floor)`.
    CursorExpired { keeper_floor: Vec<u8> },
    /// Malformed keeper frame that ends the subscription immediately.
    MalformedFrame { detail: String },
    /// The keeper refused the request.
    KeeperRefused(Refusal),
}

/// Answer of a bounded [`KeeperAdvanceSource::await_advance`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AdvanceWait {
    /// The range's tail passed the cursor (or its owner left the range), so a read may find advances.
    Advanced,
    /// The bound elapsed with the range's tail still at the cursor.
    Elapsed,
}

/// Passive keeper advance-stream port backing [`PoolFeed`] and [`FeedSubscription`] (LKVIEW-v1).
///
#[async_trait]
pub trait KeeperAdvanceSource: Send + Sync {
    /// Returns the ranges intersecting the union, with a single directory view.
    async fn lookup(&self, selection: &[FeedInterval]) -> std::result::Result<Vec<RangeRef>, Refusal>;

    /// Reads up to `limit` advances from `cursor` in its range.
    async fn read(
        &self,
        cursor: &RangeCursor,
        limit: usize,
    ) -> std::result::Result<RangePage, ReadRangeError>;

    /// Checks the range's exclusive start and inclusive sampled ceiling without keeper I/O.
    fn admits_replay_bounds(&self, after: &RangeCursor, through: &RangeCursor) -> bool;

    /// Bounded replay from `cursor`'s exact source vector over `span`.
    async fn replay(
        &self,
        cursor: &RangeCursor,
        span: &ReplaySpan<'_>,
    ) -> std::result::Result<ReplayOutcome, ReadRangeError>;

    /// Bounded held read at `cursor`'s owner: answers [`AdvanceWait::Advanced`] once the tail of
    /// `cursor`'s range at `cursor`'s owner passes `cursor` (or the owner left the range), or
    /// [`AdvanceWait::Elapsed`] once `bound` elapses with nothing past it. The owner holds the
    /// read and wakes it on its own append. An owner at its cap of held reads answers
    /// [`ReadRangeError::KeeperRefused`] with `Busy`, which the subscriber's bounded backoff absorbs.
    async fn await_advance(
        &self,
        cursor: &RangeCursor,
        bound: Duration,
    ) -> std::result::Result<AdvanceWait, ReadRangeError>;
}

fn decode_advances(
    selection: &[FeedInterval],
    entries: Vec<KeeperAdvance>,
    out: &mut Vec<FeedChange>,
) -> std::result::Result<(), FeedPollError> {
    for adv in entries {
        if !selection.iter().any(|interval| interval.contains(&adv.feed_key)) {
            continue;
        }
        let annex = HeadAnnex::decode(&adv.annex_bytes).ok_or_else(|| {
            FeedPollError::MalformedFrame { detail: "Invalid HeadAnnex bytes on keeper advance".into() }
        })?;
        let standing = adv.standing.map_err(|e| {
            FeedPollError::MalformedFrame { detail: e.to_string() }
        })?;
        let birth = adv.birth.map_err(|e| {
            FeedPollError::MalformedFrame { detail: e.to_string() }
        })?;
        let kind = classify_head(&adv.head, &annex, &standing, adv.previous_fired_root).map_err(|e| {
            FeedPollError::MalformedFrame { detail: e.to_string() }
        })?;
        out.push(FeedChange {
            db: adv.db,
            feed_key: adv.feed_key,
            head_version: adv.head_version,
            head: adv.head,
            source_id: adv.source_id,
            source_seq: adv.source_seq,
            kind,
            seal: adv.seal,
            birth,
        });
    }
    Ok(())
}

/// The single cell pool-feed reader (Pass C §1.8, §2, §3.3, §3.5, I05-19, I09-50).
pub struct PoolFeed {
    source: Arc<dyn KeeperAdvanceSource>,
}

/// A span of retained changes. It always names its start: without one the span would be empty and complete, and a reader
/// that has seen nothing would take that answer for "nothing is there".
pub struct FeedReplay<'a> {
    pub after: &'a FeedPosition,
    pub continuation: Option<&'a FeedPosition>,
    pub through: &'a FeedPosition,
}

impl PoolFeed {
    pub fn new(source: Arc<dyn KeeperAdvanceSource>) -> Self {
        Self { source }
    }

    fn map_wait_outcome(
        waited: std::result::Result<AdvanceWait, ReadRangeError>,
    ) -> std::result::Result<AdvanceWait, FeedPollError> {
        match waited {
            Ok(waited) => Ok(waited),
            // An expired cursor is repaired by the next read.
            Err(ReadRangeError::CursorExpired { .. }) => Ok(AdvanceWait::Advanced),
            Err(ReadRangeError::MalformedFrame { detail }) => Err(FeedPollError::MalformedFrame { detail }),
            Err(ReadRangeError::KeeperRefused(refusal)) => Err(FeedPollError::KeeperRefused(refusal)),
        }
    }

    /// Waits until any live range of `position` advances past its cursor at its owner, or `bound`
    /// elapses. A position holding no live range has nothing to wait on, so it waits out `bound`
    /// before the next read looks its ranges up again.
    pub async fn await_advance(
        &self,
        position: &FeedPosition,
        bound: Duration,
    ) -> std::result::Result<AdvanceWait, FeedPollError> {
        if position.cursors.is_empty() {
            tokio::time::sleep(bound).await;
            return Ok(AdvanceWait::Elapsed);
        }
        if rtdb_effects::buggify!("pool_feed::delay_advance_subscription") {
            rtdb_effects::yield_now().await;
        }
        let waits = position.cursors.iter().map(|cursor| self.source.await_advance(cursor, bound));
        let (waited, _, _) = futures::future::select_all(waits).await;
        Self::map_wait_outcome(waited)
    }

    /// Looks up the initial [`FeedPosition`] covering `interval` from the keeper advance source.
    pub async fn lookup(
        &self,
        selection: &[FeedInterval],
    ) -> std::result::Result<FeedPosition, FeedPollError> {
        let ranges = self.source.lookup(selection).await.map_err(FeedPollError::KeeperRefused)?;
        initial_position_from_lookup(selection, ranges)
            .map_err(|detail| FeedPollError::MalformedFrame { detail })
    }

    /// Consumes a prefix of the sampled retained span. A live read or watermark cannot extend it.
    pub async fn read_replay_page(
        &self,
        selection: &[FeedInterval],
        replay: &FeedReplay<'_>,
        limit: usize,
    ) -> std::result::Result<FeedPage, FeedPollError> {
        let through = replay.through;
        if !through.pending_merges.is_empty() {
            return Err(FeedPollError::InvalidReplaySpan);
        }
        let start = replay.continuation.unwrap_or(replay.after);
        // Check every comparable endpoint before routing any range, including the original start
        // when a continuation is supplied. The source owns the cursor encoding and comparison.
        for position in [Some(through), Some(replay.after), replay.continuation].into_iter().flatten() {
            let mut ids = BTreeSet::new();
            for cursor in position.cursors.iter().chain(&position.pending_merges) {
                if !ids.insert(&cursor.range_id) || !intersects_selection(&cursor.range_id.interval, selection) {
                    return Err(FeedPollError::InvalidReplaySpan);
                }
                if let Some(end) = through.cursors.iter().find(|end| end.range_id == cursor.range_id)
                    && !self.source.admits_replay_bounds(cursor, end)
                {
                    return Err(FeedPollError::InvalidReplaySpan);
                }
            }
        }

        let mut position = start.clone();
        let mut changes = Vec::new();
        let mut continuity = Continuity::Continuous;
        let mut remaining = limit.max(1);
        let mut advanced = false;
        if start != through {
            // These are keeper control ranges. A changed vector can only close the span with
            // retained rollover evidence from the keeper.
            let uncovered = start.pending_merges.first()
                .or_else(|| start.cursors.iter().find(|cursor| {
                    !through.cursors.iter().any(|end| end.range_id == cursor.range_id)
                }))
                .or_else(|| through.cursors.iter().find(|end| {
                    !start.cursors.iter().any(|cursor| cursor.range_id == end.range_id)
                }));
            if let Some(cursor) = uncovered {
                continuity = Continuity::Reset { reason: ResetReason::Gap {
                    range: cursor.range_id.clone(), from: cursor.at.clone(), to: Vec::new(),
                }};
            } else {
                for cursor in &mut position.cursors {
                    let end = through.cursors.iter().find(|end| end.range_id == cursor.range_id)
                        .ok_or(FeedPollError::InvalidReplaySpan)?;
                    if rtdb_effects::buggify!("pool_feed::delay_bounded_replay") {
                        rtdb_effects::yield_now().await;
                    }
                    while remaining > 0 && &*cursor != end {
                        let span = ReplaySpan { to: Some(end.at.clone()), limit: remaining, selection };
                        let (page, scanned) = match self.source.replay(cursor, &span).await {
                            Ok(ReplayOutcome::Page { page, examined }) => (page, examined),
                            Ok(ReplayOutcome::ReplayRefused { gap }) => {
                                if gap.range != cursor.range_id || gap.from != cursor.at || gap.to != end.at {
                                    return Err(FeedPollError::MalformedFrame {
                                        detail: "Keeper replay gap is outside the sampled span".into(),
                                    });
                                }
                                if !advanced {
                                    continuity = Continuity::Reset { reason: ResetReason::Gap {
                                        range: gap.range, from: gap.from, to: gap.to,
                                    }};
                                }
                                let horizons = page_horizons(&position, &FeedHorizons::new());
                                return Ok(FeedPage { changes, position, continuity, end: FeedPageEnd::More, horizons });
                            }
                            Err(ReadRangeError::MalformedFrame { detail }) => return Err(FeedPollError::MalformedFrame { detail }),
                            Err(ReadRangeError::KeeperRefused(refusal)) => return Err(FeedPollError::KeeperRefused(refusal)),
                            Err(ReadRangeError::CursorExpired { .. }) => return Err(FeedPollError::MalformedFrame {
                                detail: "Bounded replay returned CursorExpired instead of a gap".into(),
                            }),
                        };
                        let RangePage { entries, end: page_end, .. } = page;
                        let RangePageEnd::More { next_cursor } = page_end else {
                            return Err(FeedPollError::MalformedFrame { detail: "Bounded replay crossed a keeper range".into() });
                        };
                        if scanned < entries.len() || scanned > remaining || next_cursor == *cursor
                            || scanned == 0 && next_cursor != *end
                            || next_cursor.range_id != cursor.range_id || !self.source.admits_replay_bounds(&next_cursor, end)
                        {
                            return Err(FeedPollError::MalformedFrame { detail: "Invalid bounded keeper replay prefix".into() });
                        }
                        decode_advances(selection, entries, &mut changes)?;
                        remaining -= scanned;
                        *cursor = next_cursor;
                        advanced = true;
                    }
                }
            }
        }
        let complete = matches!(continuity, Continuity::Continuous)
            && position.cursors.iter().all(|cursor| through.cursors.contains(cursor));
        // Equivalent coverage can arrive in a different order from the sampled ceiling.
        if complete && position != *through {
            position = through.clone();
        }
        Ok(FeedPage {
            changes, horizons: page_horizons(&position, &FeedHorizons::new()), position, continuity,
            end: if complete { FeedPageEnd::CaughtUp } else { FeedPageEnd::More },
        })
    }

    /// Reads one [`FeedPage`] for `interval` starting at `position` (clients ask only by
    /// feed-key interval, Amendment 11), performing inline lossless replay repair whenever a live
    /// read reports `CursorExpired`.
    pub async fn read_page(
        &self,
        selection: &[FeedInterval],
        position: Option<&FeedPosition>,
        limit: usize,
    ) -> std::result::Result<FeedPage, FeedPollError> {
        let mut pos = match position {
            Some(existing) if !existing.is_empty() => {
                let selected = |cursors: &[RangeCursor]| cursors.iter()
                    .filter(|cursor| intersects_selection(&cursor.range_id.interval, selection))
                    .cloned().collect();
                let mut position = FeedPosition {
                    cursors: selected(&existing.cursors),
                    pending_merges: selected(&existing.pending_merges),
                };
                activate_successors(&mut position, selection);
                position
            }
            _ => self.lookup(selection).await?,
        };
        let mut changes = Vec::new();
        let mut remaining = limit.max(1);
        // A stationary live range is sampled once per page, even without a watermark.
        let mut sampled = FeedHorizons::new();
        let mut advanced = false;
        while remaining > 0 {
            // A moving More keeps its turn, and a range that a drain activated is read too, wherever it sorts.
            let open = |at: usize| pos.cursors.get(at).is_some_and(|held| !sampled.contains_key(&held.range_id));
            let Some(index) = rtdb_value::rows::first(pos.cursors.len(), open) else { break };
            let Some(cursor) = pos.cursors.get(index) else {
                return Err(FeedPollError::MalformedFrame { detail: "The range to read is gone from its position".into() });
            };

            let read_limit = if rtdb_effects::buggify!("pool_feed::short_range_read") { 1 } else { remaining };
            let read_result = self.source.read(cursor, read_limit).await;
            if rtdb_effects::buggify!("pool_feed::delay_range_reply") {
                rtdb_effects::yield_now().await;
            }
            let (page, examined, from_replay) = match read_result {
                Ok(page) => {
                    let examined = page.entries.len();
                    (page, examined, false)
                }
                Err(ReadRangeError::CursorExpired { keeper_floor }) => {
                    let span = ReplaySpan { to: Some(keeper_floor), limit: remaining, selection };
                    match self.source.replay(cursor, &span).await {
                        Ok(ReplayOutcome::Page { page, examined }) => (page, examined, true),
                        Ok(ReplayOutcome::ReplayRefused { gap }) => {
                            if advanced || !changes.is_empty() {
                                // Settle the verified prefix, including one with no selected changes;
                                // do not advance `cursor`, so the next read surfaces `Reset`.
                                return Ok(FeedPage {
                                    changes,
                                    horizons: page_horizons(&pos, &sampled),
                                    position: pos,
                                    continuity: Continuity::Continuous,
                                    end: FeedPageEnd::More,
                                });
                            }
                            return Ok(FeedPage {
                                changes: Vec::new(),
                                horizons: FeedHorizons::new(),
                                position: pos,
                                continuity: Continuity::Reset {
                                    reason: ResetReason::Gap {
                                        range: gap.range,
                                        from: gap.from,
                                        to: gap.to,
                                    },
                                },
                                end: FeedPageEnd::More,
                            });
                        }
                        Err(ReadRangeError::MalformedFrame { detail }) => {
                            return Err(FeedPollError::MalformedFrame { detail });
                        }
                        Err(ReadRangeError::KeeperRefused(r)) => {
                            return Err(FeedPollError::KeeperRefused(r));
                        }
                        Err(ReadRangeError::CursorExpired { .. }) => {
                            return Err(FeedPollError::MalformedFrame {
                                detail: "Replay returned CursorExpired instead of ReplayRefused".into(),
                            });
                        }
                    }
                }
                Err(ReadRangeError::MalformedFrame { detail }) => {
                    return Err(FeedPollError::MalformedFrame { detail });
                }
                Err(ReadRangeError::KeeperRefused(r)) => {
                    return Err(FeedPollError::KeeperRefused(r));
                }
            };

            if examined < page.entries.len() || examined > remaining {
                return Err(FeedPollError::MalformedFrame { detail: "Keeper page exceeded its examination limit".into() });
            }
            decode_advances(selection, page.entries, &mut changes)?;
            remaining -= examined;

            match page.end {
                RangePageEnd::More { next_cursor } => {
                    if next_cursor == *cursor {
                        if examined != 0 {
                            return Err(FeedPollError::MalformedFrame {
                                detail: "Keeper page examined advances without advancing its cursor".into(),
                            });
                        }
                        if from_replay {
                            return Err(FeedPollError::MalformedFrame {
                                detail: "Replay made no progress on expired cursor".into(),
                            });
                        }
                        sampled.insert(cursor.range_id.clone(), OwnerWord::new(page.complete_through_us));
                    } else {
                        validate_more_range(&cursor.range_id, &next_cursor)
                            .map_err(|detail| FeedPollError::MalformedFrame { detail })?;
                        let Some(held) = pos.cursors.get_mut(index) else {
                            return Err(FeedPollError::MalformedFrame { detail: "The range that was read is gone from its position".into() });
                        };
                        *held = next_cursor;
                        advanced = true;
                    }
                }
                RangePageEnd::Successors { ranges, start_cursors } => {
                    let next_pos =
                        expand_drained(&pos, selection, &cursor.range_id, &ranges, &start_cursors)
                            .map_err(|detail| FeedPollError::MalformedFrame { detail })?;
                    advanced |= next_pos != pos;
                    pos = next_pos;
                }
            }
        }

        Ok(FeedPage {
            changes,
            horizons: page_horizons(&pos, &sampled),
            position: pos,
            continuity: Continuity::Continuous,
            end: if remaining == 0 { FeedPageEnd::More } else { FeedPageEnd::CaughtUp },
        })
    }
}

/// Error from a single [`PoolFeed::read_page`] attempt.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FeedPollError {
    InvalidReplaySpan,
    KeeperRefused(Refusal),
    MalformedFrame { detail: String },
}

/// Typed terminal end of a [`FeedSubscription`] (Pass C §2, §3.3, I05-16, I05-18, I09-51).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FeedEnd {
    /// The keeper denied the feed scope.
    NotInScope,
    /// The owner rejected the request as malformed.
    MalformedRequest,
    /// Storage denied the request definitively.
    StorageDenied { operation: logkeeper_contract::ObjectOperation, object: String },
    /// The keeper's reply failed integrity checks.
    Corrupted,
    /// Bounded backoff exhausted; carries the resumable [`FeedPosition`].
    Unavailable { position: Option<FeedPosition> },
    /// Malformed keeper frame ended the subscription immediately (never loops forever).
    MalformedFrame { detail: String },
    /// Cancelled cleanly by subscriber or shutdown.
    Cancelled,
}

impl FeedEnd {
    pub fn into_anomaly(self) -> Anomaly {
        match self {
            Self::NotInScope => rtdb_log::log_error(Refusal::NotInScope),
            Self::StorageDenied { operation, object } => rtdb_log::log_error(Refusal::StorageDenied { operation, object }),
            Self::MalformedRequest => rtdb_log::log_error(Refusal::Malformed),
            Self::Corrupted => rtdb_log::log_error(Refusal::Corrupted),
            Self::Unavailable { .. } => Anomaly::from_code(crate::errors::UNAVAILABLE, "Pool feed subscription ended after bounded backoff"),
            Self::MalformedFrame { detail } => Anomaly::from_code(crate::errors::POOL_FEED_MALFORMED_FRAME, detail),
            Self::Cancelled => Anomaly::from_code(crate::errors::CANCELLED, "Pool feed subscription cancelled"),
        }
    }
}

/// Bounded backoff configuration for [`FeedSubscription`] (no 250 ms forever loop, I05-16, I09-51).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SubscriptionConfig {
    pub max_consecutive_failures: u32,
    pub initial_backoff: Duration,
    pub max_backoff: Duration,
    pub page_limit: usize,
    /// Bound of each caught-up [`PoolFeed::await_advance`].
    pub advance_wait: Duration,
}

impl Default for SubscriptionConfig {
    fn default() -> Self {
        Self {
            max_consecutive_failures: 5,
            initial_backoff: Duration::from_millis(50),
            max_backoff: Duration::from_secs(5),
            page_limit: 256,
            advance_wait: ADVANCE_WAIT,
        }
    }
}

/// Per-subscriber Active Object over the keeper's bounded advance wait, bounded backoff
/// deadline, and cancellation, with inline lossless repair (Pass C §2, §3.3, §3.5).
/// [`Following`] decides, and [`drive_exclusive`] is its loop.
pub struct FeedSubscription {
    feed: Arc<PoolFeed>,
    selection: Vec<FeedInterval>,
    position: Option<FeedPosition>,
    config: SubscriptionConfig,
}

impl FeedSubscription {
    pub fn new(
        feed: Arc<PoolFeed>,
        selection: Vec<FeedInterval>,
        initial_position: Option<FeedPosition>,
        config: SubscriptionConfig,
    ) -> Self {
        Self { feed, selection, position: initial_position, config }
    }

    pub fn position(&self) -> Option<&FeedPosition> { self.position.as_ref() }

    /// Runs the subscription until a scope denial, malformed request, integrity failure, bounded unavailability, or cancellation,
    /// delivering each page with changes, new completeness evidence, or a continuity reset.
    ///
    /// Inline lossless repair runs inside [`PoolFeed::read_page`]. When a continuous page carries
    /// backlog, the next page is read immediately; once caught up or after a `Reset`,
    /// the loop awaits cancellation or the keeper's
    /// bounded [`PoolFeed::await_advance`] on the page's position, then reads again.
    /// A scope denial, malformed request, or integrity failure immediately ends a read, replay, or wait.
    /// Other keeper refusals from waits count toward the same bounded backoff as a failed read.
    pub async fn run<F, Fut>(
        self,
        cancellation: CancellationToken,
        deliver: F,
    ) -> FeedEnd
    where
        F: FnMut(FeedPage) -> Fut + Send,
        Fut: std::future::Future<Output = bool> + Send,
    {
        let most = self.config.max_consecutive_failures;
        let mut desk = FeedDesk { subscription: self, deliver, horizons: FeedHorizons::new(), page: None, broken: None };
        let followed = drive_exclusive(Following::new(most), &mut desk, &mut Cancel(cancellation)).await;
        #[allow(clippy::expect_used, reason = "`drive_exclusive` answers only an ended core, and it is broken only by a refusal that the desk filed. A made-up end would tell the subscriber a wrong position.")]
        match followed.end().expect("the subscription has ended") {
            End::Cancelled => FeedEnd::Cancelled,
            End::Unavailable => FeedEnd::Unavailable { position: desk.subscription.position },
            End::Broken => desk.broken.expect("a broken subscription has its answer"),
        }
    }
}

/// The owner's cancellation of a subscription.
struct Cancel(CancellationToken);

impl Sources<Following, FeedNews> for Cancel {
    fn sources(&mut self, _: &Following) -> Vec<(Cancellation, BoxFuture<'_, FeedNews>)> {
        vec![(Cancellation, self.0.cancelled().map(|()| FeedNews::Cancelled).boxed())]
    }
}

/// Reads, delivers and waits for one subscription, as its [`Following`] decides.
struct FeedDesk<F> {
    subscription: FeedSubscription,
    deliver: F,
    /// The horizons of the last page that was delivered.
    horizons: FeedHorizons,
    /// The page to deliver.
    page: Option<FeedPage>,
    broken: Option<FeedEnd>,
}

impl<F> Sources<Following, FeedNews> for FeedDesk<F> {
    fn sources(&mut self, _: &Following) -> Vec<(Cancellation, BoxFuture<'_, FeedNews>)> {
        Vec::new()
    }
}

impl<F, Fut> Desk<Following, FeedNews> for FeedDesk<F>
where
    F: FnMut(FeedPage) -> Fut + Send,
    Fut: std::future::Future<Output = bool> + Send,
{
    fn hear(&mut self, news: FeedNews) -> FeedNews {
        news
    }

    async fn carry_out(&mut self, act: FeedAct) -> FeedNews {
        let FeedSubscription { feed, selection, position, config } = &mut self.subscription;
        match act {
            FeedAct::Read => match feed.read_page(selection, position.as_ref(), config.page_limit).await {
                Ok(page) => self.take_in(page),
                Err(error) => self.refused(error),
            },
            FeedAct::Deliver => {
                #[allow(clippy::expect_used, reason = "Only a page that tells something is delivered, and the desk filed it. The position is past it already, so a lost page would be a silent gap.")]
                let page = self.page.take().expect("a page to deliver");
                FeedNews::Delivered { more: (self.deliver)(page).await }
            }
            FeedAct::Wait => {
                #[allow(clippy::expect_used, reason = "A wait follows only a page, and each page sets the position.")]
                let position = position.as_ref().expect("a page was read");
                match feed.await_advance(position, config.advance_wait).await {
                    Ok(_) => FeedNews::Waited,
                    Err(error) => self.refused(error),
                }
            }
            FeedAct::Pause { refusals } => {
                sleep_pause(*config, refusals).await;
                FeedNews::Paused
            }
        }
    }
}

async fn sleep_pause(config: SubscriptionConfig, refusals: u32) {
    let shift = feed_step::backoff_shift(refusals);
    let pause = config.initial_backoff.saturating_mul(1u32 << shift).min(config.max_backoff);
    tokio::time::sleep(pause).await;
}

impl<F> FeedDesk<F> {
    fn take_in(&mut self, page: FeedPage) -> FeedNews {
        let is_reset = matches!(page.continuity, Continuity::Reset { .. });
        let horizon_advanced = page.horizons != self.horizons && page.horizons.values().any(OwnerWord::is_given);
        let feed_step::PageDisposition { tells, caught_up } = feed_step::page_disposition(
            page.changes.is_empty(),
            page.end == FeedPageEnd::CaughtUp,
            is_reset,
            horizon_advanced,
        );
        self.subscription.position = Some(page.position.clone());
        if tells {
            self.horizons.clone_from(&page.horizons);
            self.page = Some(page);
        }
        FeedNews::Page { tells, caught_up }
    }

    fn refused(&mut self, error: FeedPollError) -> FeedNews {
        let end = match error {
            FeedPollError::MalformedFrame { detail } => FeedEnd::MalformedFrame { detail },
            FeedPollError::InvalidReplaySpan | FeedPollError::KeeperRefused(Refusal::Malformed) => FeedEnd::MalformedRequest,
            FeedPollError::KeeperRefused(Refusal::NotInScope) => FeedEnd::NotInScope,
            FeedPollError::KeeperRefused(Refusal::Corrupted) => FeedEnd::Corrupted,
            FeedPollError::KeeperRefused(Refusal::StorageDenied { operation, object }) => {
                FeedEnd::StorageDenied { operation, object }
            }
            FeedPollError::KeeperRefused(_) => return FeedNews::Refused,
        };
        self.broken = Some(end);
        FeedNews::Broken
    }
}

/// Head, genesis, and batch-seal continuity verification over a pool's log, runnable with every
/// database detached.
pub struct PoolFeedVerifier {
    log: rtdb_log::PoolLog,
}

impl PoolFeedVerifier {
    pub fn new(log: rtdb_log::PoolLog) -> Self {
        Self { log }
    }

    pub fn scope(&self) -> &Scope { &self.log.scope }

    /// Refuses a head that does not verify as `Corrupted`, and one of another replication policy as [`Refusal::OtherReplication`].
    pub fn verify_head(&self, address: &DbRef, observed: &HeadObservation) -> ReadResult<()> {
        let db = rtdb_log::log_address::database(address);
        let log = self.log.database(db);
        if !feed_step::head_binding_matches(&log.db == address, observed.head.pool == address.pool) {
            return Err(Refusal::Corrupted);
        }
        match &observed.head.value {
            Head::Hot { segment, writer, genesis } => {
                if !feed_step::hot_genesis_matches(genesis.db == *address, genesis.id() == *segment, genesis.writer == *writer) {
                    return Err(Refusal::Corrupted);
                }
                self.verify_genesis(genesis)?;
            }
            Head::End { cause: EndCause::Terminal { last: Some(last), .. }, .. } =>
                self.log.verifier.now().replication().refuse_other(&last.members)?,
            _ => {}
        }
        log.check_head(&observed.head.value).map_err(|refusal| match refusal {
            Refusal::OtherReplication { .. } => refusal,
            _ => Refusal::Corrupted,
        })
    }

    fn check_genesis_policy_and_scope(&self, genesis: &SegmentGenesis) -> ReadResult<()> {
        let policy = self.log.verifier.now().replication();
        policy.refuse_other(&genesis.members)?;
        if let Predecessor::Root {
            basis: RootBasis::Fork { parent, .. } | RootBasis::Lost { durable: DurablePoint::Fork { parent, .. }, .. }, ..
        } = &genesis.predecessor
        {
            policy.refuse_other(&parent.genesis().members)?;
        }
        let verifier = self.log.verifier.as_ref();
        if !feed_step::genesis_scope_valid(
            genesis.well_formed_with_replication(verifier.now().replication()),
            genesis.db.cell == self.log.scope.cell,
            genesis.db.pool == self.log.scope.pool,
        ) {
            return Err(Refusal::Corrupted);
        }
        Ok(())
    }

    /// Refuses a segment that does not verify as `Corrupted`, and one of another replication policy as
    /// [`Refusal::OtherReplication`]. What the segment names below it is of the same log, so only the parent of a fork can be of
    /// another policy there.
    pub fn verify_genesis(&self, genesis: &SegmentGenesis) -> ReadResult<()> {
        self.check_genesis_policy_and_scope(genesis)?;
        let verifier = self.log.verifier.as_ref();
        if !genesis.verify_kept_writer_binding(verifier) {
            return Err(Refusal::Corrupted);
        }
        let continues = match &genesis.predecessor {
            Predecessor::Empty => true,
            Predecessor::Checkpoint(checkpoint) => checkpoint.verify_evidence(verifier).is_ok(),
            Predecessor::Root { through, chain, basis, .. } => {
                basis.check(&genesis.db, *through, chain, genesis.masking_base, None, verifier).is_ok()
            }
            Predecessor::Segment { id, base, members, end, chain, seal, fence, checkpoint, header: _ } => {
                let fenced = base.0.checked_sub(1).map(|before| fence.check_for(*id, Lsn(before), members, verifier));
                let checkpoint_ok = checkpoint.as_ref().map(|checkpoint| checkpoint.verify_evidence(verifier).is_ok());
                feed_step::segment_predecessor_continues(
                    fenced_end_matches(fenced, *end, *chain),
                    seal_matches_end(seal.as_ref().map(|seal| (seal.last, seal.chain)), *end, *chain),
                    option_true(checkpoint_ok),
                )
            }
        };
        if continues { Ok(()) } else { Err(Refusal::Corrupted) }
    }

    fn links_cold_split(previous: &logkeeper_contract::ColdImage, next: &Head) -> std::result::Result<(), IncompleteHistory> {
        let logkeeper_contract::ColdImage { cut: logkeeper_contract::Cut { through, chain, last_masking }, root, basis } = previous;
        if let Head::End {
            end, root: ended_root, chain: ended_chain, basis: ended_basis, last_masking: ended_masking,
            cause: EndCause::Split { .. },
        } = next
            && !feed_step::cold_split_matches(
                end == through,
                ended_root.as_ref() == Some(root),
                ended_chain == chain,
                ended_basis == basis,
                ended_masking == last_masking,
            )
        {
            return Err(IncompleteHistory);
        }
        Ok(())
    }

    fn links_cold_to_hot(previous: &logkeeper_contract::ColdImage, next: &Head) -> std::result::Result<(), IncompleteHistory> {
        let logkeeper_contract::ColdImage { cut: logkeeper_contract::Cut { through, chain, .. }, root, basis } = previous;
        let Head::Hot { genesis, .. } = next else { return Ok(()); };
        let linked = match &genesis.predecessor {
            Predecessor::Empty => matches!(basis, RootBasis::Empty),
            Predecessor::Checkpoint(checkpoint) => basis.checkpoint() == Some(checkpoint.as_ref()),
            Predecessor::Root { digest, through: cut, chain: digest_chain, basis: previous_basis } =>
                feed_step::cold_root_predecessor_matches(*digest == root_digest(root), cut == through, digest_chain == chain, previous_basis == basis),
            Predecessor::Segment { .. } => false,
        };
        if linked { Ok(()) } else { Err(IncompleteHistory) }
    }

    fn links_hot_head(
        &self, previous: &SegmentGenesis, last: Option<VerifiedSeal>, next: &Head,
    ) -> std::result::Result<bool, IncompleteHistory> {
        let held = last.as_ref().filter(|seal| seal.end().segment == previous.id()).map(VerifiedSeal::seal);
        let point = match next {
            Head::Hot { genesis, .. } if matches!(&genesis.predecessor, Predecessor::Segment { .. }) => {
                match genesis.continuation_of(previous, held, Some(self.log.verifier.as_ref())) {
                    Ok(end) => Some((end.last, end.chain)),
                    Err(ContinuityRefusal::HeldBehind) => return Ok(false),
                    Err(_) => return Err(IncompleteHistory),
                }
            }
            Head::Hot { .. } => return Err(IncompleteHistory),
            Head::Cold(..) | Head::End { .. } => next.checkpoint()
                .filter(|cp| cp.genesis().id() == previous.id()).map(|cp| (cp.through, cp.chain)),
        };
        match point {
            Some((through, chain)) => check_hot_point(held, previous, through, chain),
            None => Ok(true),
        }
    }

    pub fn links_head(
        &self, previous: Option<Head>, last: Option<VerifiedSeal>, next: &Head, is_lost: bool,
    ) -> std::result::Result<bool, IncompleteHistory> {
        if is_lost { return Ok(true); }
        let seal_bound = last.as_ref().map(VerifiedSeal::seal).map(|seal| seal.commit.min(seal.last));
        match &previous {
            Some(Head::Cold(cold)) => {
                Self::links_cold_split(cold, next)?;
                Self::links_cold_to_hot(cold, next)?;
            }
            Some(Head::Hot { genesis, .. }) => {
                if !self.links_hot_head(genesis, last, next)? {
                    return Ok(false);
                }
            }
            Some(Head::End { .. }) | None => {}
        }
        if let Some(bound) = seal_bound
            && next.recorded() < bound
        {
            return Err(IncompleteHistory);
        }
        Ok(true)
    }

    pub async fn check_seal_step(
        &self,
        current: Option<Head>,
        prior: Option<VerifiedSeal>,
        feed_key: &[u8],
        genesis: &Arc<SegmentGenesis>,
        seal: &BatchSeal,
    ) -> ReadResult<SealStep> {
        self.verify_genesis(genesis)?;
        if feed_key != genesis.feed_key.as_bytes() { return Err(Refusal::Corrupted); }
        let target = VerifiedSeal::verify(genesis, seal).map_err(|_| Refusal::Corrupted)?;
        let segment_id = target.end().segment;
        if let Some(step) = non_hot_seal_step(&current, segment_id, seal) {
            return Ok(step);
        }
        self.advance_hot_seal(prior, target, segment_id, genesis, seal).await
    }

    async fn advance_hot_seal(
        &self,
        prior: Option<VerifiedSeal>,
        target: VerifiedSeal,
        segment_id: logkeeper_contract::SegmentId,
        genesis: &Arc<SegmentGenesis>,
        seal: &BatchSeal,
    ) -> ReadResult<SealStep> {
        let end = if let Some(held) = prior.filter(|held| held.end().segment == segment_id) {
            let step = advance::classify(&held, &target).map_err(|_| Refusal::Corrupted)?;
            if step != SealStep::Wait { return Ok(step); }
            held.end()
        } else {
            match genesis_seal_end(genesis, seal)? {
                SealInit::Done(step) => return Ok(step),
                SealInit::Bridge(end) => end,
            }
        };
        self.bridge_seal_gap(end, target, genesis, seal).await
    }

    async fn bridge_seal_gap(
        &self,
        mut end: BatchEnd,
        target: VerifiedSeal,
        genesis: &Arc<SegmentGenesis>,
        seal: &BatchSeal,
    ) -> ReadResult<SealStep> {
        let log = self.log.database(rtdb_log::log_address::database(&genesis.db));
        let segment = SegmentRef::new(genesis.as_ref().clone());
        loop {
            let page = match log.segments.seals_after(&segment, end.last, 64).await {
                Ok(page) if !page.is_empty() => page,
                Ok(_) | Err(Refusal::NotFound | Refusal::Trimmed { .. } | Refusal::Punctured | Refusal::Lapsed) => return Ok(SealStep::Wait),
                Err(error) => return Err(error),
            };
            end = advance::bridge(end, &target, &page, |candidate| VerifiedSeal::verify(genesis, candidate).is_ok())
                .ok_or(Refusal::Corrupted)?;
            if end.last == seal.previous_last { return Ok(SealStep::Advance); }
        }
    }

    pub async fn current_head(&self, address: &DbRef) -> Result<HeadObservation> {
        let log = self.log.database(rtdb_log::log_address::database(address));
        log.observe_head().await.map_err(rtdb_log::log_error)
    }

    /// How far a time this node reads can lie from the one a keeper stamps at the same moment, in microseconds.
    pub fn clock_spread_us(&self) -> i64 {
        let bounds = self.log.fleet_clock_bounds();
        match i64::try_from(bounds.max_behind_us.saturating_add(bounds.max_ahead_us)) {
            Ok(spread) => spread,
            Err(_) => i64::MAX,
        }
    }

    /// The last batch a keeper quorum holds committed in `genesis`'s segment, `None` when it holds none or was dropped.
    pub async fn segment_end(&self, genesis: &SegmentGenesis) -> Result<Option<BatchSeal>> {
        let log = self.log.database(rtdb_log::log_address::database(&genesis.db));
        match log.segments.latest_seal(&SegmentRef::new(genesis.clone())).await {
            Ok(seal) => Ok(seal),
            Err(Refusal::NotFound | Refusal::Punctured | Refusal::Lapsed | Refusal::Trimmed { .. }) => Ok(None),
            Err(error) => Err(rtdb_log::log_error(error)),
        }
    }

    async fn read_time_window_page(
        log: &rtdb_log::database_scope::DatabaseLog,
        segment: &SegmentRef,
        from: Lsn,
        count: usize,
        through: Lsn,
    ) -> Result<Option<AcceptedPage>> {
        let page = match log.segments.read(segment, from, count).await {
            Ok(page) => page,
            Err(Refusal::NotFound | Refusal::Punctured | Refusal::Lapsed | Refusal::Trimmed { .. }) => return Ok(None),
            Err(error) => return Err(rtdb_log::log_anomaly(error)),
        };
        if feed_step::time_at_page_exact(page.from.0, from.0, page.records.len(), count) {
            return Ok(Some(page));
        }
        match log.segments.read(segment, through, 1).await {
            Ok(page) if page.from == through && !page.records.is_empty() => Ok(Some(page)),
            Ok(_) | Err(Refusal::NotFound | Refusal::Punctured | Refusal::Lapsed | Refusal::Trimmed { .. }) => Ok(None),
            Err(error) => Err(rtdb_log::log_anomaly(error)),
        }
    }

    fn scan_page_for_batch_time(
        log: &rtdb_log::database_scope::DatabaseLog,
        segment: &SegmentRef,
        page: AcceptedPage,
    ) -> Result<Option<i64>> {
        let segment = segment.clone();
        for (at, _) in page.records.iter().rev() {
            let frame = rtdb_log::segment_log::commitment::verify_opening(&segment, &page, *at, log.verifier.now().replication())?;
            if let rtdb_history::frame_facts::FrameClock::Batch(time) = log.facts().clock(&frame)? {
                return Ok(Some(time.0));
            }
        }
        Ok(None)
    }

    pub async fn time_at(&self, genesis: &SegmentGenesis, before: Lsn, at: Lsn) -> Result<WatchTime> {
        let log = self.log.database(rtdb_log::log_address::database(&genesis.db));
        let segment = SegmentRef::new(genesis.clone());
        let floor = before.max(genesis.predecessor_end());
        let mut through = at;
        while let Some((from, count)) = feed_step::time_at_window(floor.0, through.0) {
            let Some(page) = Self::read_time_window_page(&log, &segment, Lsn(from), count, through).await? else {
                return Ok(WatchTime::Missing);
            };
            through = Lsn(page.from.0 - 1);
            if let Some(time) = Self::scan_page_for_batch_time(&log, &segment, page)? {
                return Ok(WatchTime::Batch(time));
            }
        }
        Ok(if floor == before { WatchTime::NoBatch } else { WatchTime::Missing })
    }
}

fn fenced_end_matches<E>(
    fenced: Option<std::result::Result<(Lsn, [u8; 32], bool), E>>,
    end: Lsn,
    chain: [u8; 32],
) -> bool {
    matches!(fenced, Some(Ok(found)) if found == (end, chain, true))
}

fn seal_matches_end(seal: Option<(Lsn, [u8; 32])>, end: Lsn, chain: [u8; 32]) -> bool {
    match seal {
        Some((last, seal_chain)) => last == end && seal_chain == chain,
        None => true,
    }
}

fn option_true(value: Option<bool>) -> bool {
    match value {
        Some(ok) => ok,
        None => true,
    }
}

fn check_hot_point(
    held: Option<&BatchSeal>,
    previous: &SegmentGenesis,
    through: Lsn,
    chain: [u8; 32],
) -> std::result::Result<bool, IncompleteHistory> {
    let before = held.map_or_else(|| (previous.predecessor_end(), chain_base(previous.id())), |seal| (seal.last, seal.chain));
    if before.0 < through { return Ok(false); }
    if before != (through, chain) { return Err(IncompleteHistory); }
    Ok(true)
}

enum SealInit {
    Done(SealStep),
    Bridge(BatchEnd),
}

fn non_hot_seal_step(
    current: &Option<Head>,
    segment_id: logkeeper_contract::SegmentId,
    seal: &BatchSeal,
) -> Option<SealStep> {
    let is_lost_end = matches!(current, Some(Head::End { cause: EndCause::Lost { .. }, .. }));
    if !is_lost_end && matches!(current, Some(Head::Hot { segment, .. }) if *segment == segment_id) {
        return None;
    }
    let recorded_ge = current.as_ref().is_some_and(|head| head.recorded() >= seal.last);
    Some(if feed_step::non_hot_seal_is_duplicate(is_lost_end, recorded_ge) {
        SealStep::Duplicate
    } else {
        SealStep::Wait
    })
}

fn genesis_seal_end(
    genesis: &Arc<SegmentGenesis>,
    seal: &BatchSeal,
) -> ReadResult<SealInit> {
    let initial = BatchEnd::genesis(genesis);
    if seal.previous_last == initial.last && seal.previous == initial.chain {
        return Ok(SealInit::Done(SealStep::Advance));
    }
    if initial.last >= seal.previous_last { return Err(Refusal::Corrupted); }
    Ok(SealInit::Bridge(initial))
}

pub enum WatchTime {
    Batch(i64),
    NoBatch,
    Missing,
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, VecDeque};

    use logkeeper_contract::{CellId, ColdImage, Cut, DbId, EMPTY_CHAIN, Lsn, RootBasis};
    use parking_lot::Mutex;
    use rtdb_log::deadline::RowDeadlineRoots;

    use super::*;

    fn interval(start: &[u8], end: Option<&[u8]>) -> FeedInterval {
        FeedInterval { start: start.to_vec(), end: end.map(|e| e.to_vec()) }
    }

    fn range_id(start: &[u8], end: Option<&[u8]>, birth_view: u64) -> RangeId {
        RangeId { interval: interval(start, end), birth_view }
    }

    fn cursor(range_id: &RangeId, seq: u64) -> RangeCursor {
        RangeCursor { range_id: range_id.clone(), at: seq.to_be_bytes().to_vec() }
    }

    fn cursor_seq(at: &[u8]) -> u64 {
        u64::from_be_bytes(at.try_into().expect("8-byte test cursor"))
    }

    fn range_ref(range_id: &RangeId, start_seq: u64) -> RangeRef {
        RangeRef { range_id: range_id.clone(), start_cursor: cursor(range_id, start_seq) }
    }

    fn advance(feed_key: &[u8], head_version: u64, source_id: u64, source_seq: u64) -> KeeperAdvance {
        KeeperAdvance {
            db: DbRef {
                cell: CellId::new("cell").unwrap(),
                pool: logkeeper_testkit::test_pool("pool"),
                db: DbId(head_version as u128),
            },
            feed_key: Bytes::copy_from_slice(feed_key),
            head_version,
            head: Head::Cold(ColdImage {
                cut: Cut { through: Lsn(head_version), chain: EMPTY_CHAIN, last_masking: Lsn(0) },
                root: Bytes::new(),
                basis: RootBasis::Empty,
            }),
            annex_bytes: Bytes::new(),
            standing: Ok(FeedStanding::Serving),
            previous_fired_root: None,
            source_id,
            source_seq,
            seal: None,
            birth: Ok(None),
        }
    }

    /// Simulated LKVIEW-v1 range state for deterministic C5 tests.
    /// Each range stores entries starting at `first_seq` (Logkeeper numbers successor sub-streams
    /// from 1), a `live_floor` below which `read` returns `CursorExpired`, a `replay_floor` below
    /// which `replay` returns `ReplayRefused`, and an optional terminal `successors` list.
    struct MockRange {
        first_seq: u64,
        live_floor: u64,
        replay_floor: u64,
        entries: Vec<KeeperAdvance>,
        successors: Option<Vec<RangeRef>>,
        /// Optional scripted limit on how many entries are currently visible (to stagger drains).
        visible_len: Option<usize>,
        repeat_cursor: bool,
        complete_through_us: Option<i64>,
    }

    impl MockRange {
        fn new(first_seq: u64, entries: Vec<KeeperAdvance>) -> Self {
            Self {
                first_seq,
                live_floor: first_seq,
                replay_floor: first_seq,
                entries,
                successors: None,
                visible_len: None,
                repeat_cursor: false,
                complete_through_us: None,
            }
        }

        fn serve_from(&self, range_id: &RangeId, at: u64, limit: usize) -> RangePage {
            let visible = self.visible_len.unwrap_or(self.entries.len()).min(self.entries.len());
            let offset = at.saturating_sub(self.first_seq) as usize;
            let end = (offset + limit).min(visible);
            let slice = if offset < end { self.entries[offset..end].to_vec() } else { Vec::new() };
            let next_seq = if self.repeat_cursor { at } else { self.first_seq + end as u64 };
            let reached_full_end = end == self.entries.len();
            if reached_full_end {
                if let Some(successors) = &self.successors {
                    let start_cursors = successors.iter().map(|r| r.start_cursor.clone()).collect();
                    return RangePage {
                        entries: slice,
                        complete_through_us: self.complete_through_us,
                        end: RangePageEnd::Successors {
                            ranges: successors.clone(),
                            start_cursors,
                        },
                    };
                }
            }
            RangePage {
                entries: slice,
                complete_through_us: self.complete_through_us,
                end: RangePageEnd::More { next_cursor: cursor(range_id, next_seq) },
            }
        }
    }

    struct MockSource {
        initial: Mutex<Vec<RangeRef>>,
        ranges: Mutex<BTreeMap<RangeId, MockRange>>,
        read_log: Mutex<Vec<(RangeId, u64)>>,
        replay_log: Mutex<Vec<(RangeId, u64, Option<u64>)>>,
        scripted_errors: Mutex<VecDeque<ReadRangeError>>,
        stall_reads: bool,
        appended: tokio::sync::Notify,
    }

    impl MockSource {
        fn new(initial: Vec<RangeRef>, ranges: BTreeMap<RangeId, MockRange>) -> Self {
            Self {
                initial: Mutex::new(initial),
                ranges: Mutex::new(ranges),
                read_log: Mutex::new(Vec::new()),
                replay_log: Mutex::new(Vec::new()),
                scripted_errors: Mutex::new(VecDeque::new()),
                stall_reads: false,
                appended: tokio::sync::Notify::new(),
            }
        }

        /// Appends `entry` to the tail of `range`, as a keeper accepting a later seal would.
        fn append(&self, range: &RangeId, entry: KeeperAdvance) {
            self.ranges.lock().get_mut(range).expect("scripted range").entries.push(entry);
            self.appended.notify_waiters();
        }

        fn tail(&self, range: &RangeId) -> Option<u64> {
            let ranges = self.ranges.lock();
            let range = ranges.get(range)?;
            let visible = range.visible_len.unwrap_or(range.entries.len()).min(range.entries.len());
            Some(range.first_seq + visible as u64)
        }
    }

    #[async_trait]
    impl KeeperAdvanceSource for MockSource {
        fn admits_replay_bounds(&self, after: &RangeCursor, through: &RangeCursor) -> bool {
            after.range_id == through.range_id && cursor_seq(&after.at) <= cursor_seq(&through.at)
        }

        async fn lookup(&self, selection: &[FeedInterval]) -> std::result::Result<Vec<RangeRef>, Refusal> {
            Ok(self
                .initial
                .lock()
                .iter()
                .filter(|r| intersects_selection(&r.range_id.interval, selection))
                .cloned()
                .collect())
        }

        async fn read(
            &self,
            cur: &RangeCursor,
            limit: usize,
        ) -> std::result::Result<RangePage, ReadRangeError> {
            if let Some(err) = self.scripted_errors.lock().pop_front() {
                return Err(err);
            }
            let seq = cursor_seq(&cur.at);
            self.read_log.lock().push((cur.range_id.clone(), seq));
            if self.stall_reads {
                std::future::pending::<()>().await;
            }
            let ranges = self.ranges.lock();
            let range = ranges
                .get(&cur.range_id)
                .ok_or(ReadRangeError::KeeperRefused(Refusal::NotFound))?;
            if seq < range.live_floor {
                return Err(ReadRangeError::CursorExpired {
                    keeper_floor: range.live_floor.to_be_bytes().to_vec(),
                });
            }
            Ok(range.serve_from(&cur.range_id, seq, limit))
        }

        async fn replay(
            &self,
            cur: &RangeCursor,
            span: &ReplaySpan<'_>,
        ) -> std::result::Result<ReplayOutcome, ReadRangeError> {
            let seq = cursor_seq(&cur.at);
            let to = span.to.as_deref().map(cursor_seq);
            self.replay_log.lock().push((cur.range_id.clone(), seq, to));
            let ranges = self.ranges.lock();
            let range = ranges
                .get(&cur.range_id)
                .ok_or(ReadRangeError::KeeperRefused(Refusal::NotFound))?;
            if seq < range.replay_floor {
                return Ok(ReplayOutcome::ReplayRefused {
                    gap: ReplayGap {
                        range: cur.range_id.clone(),
                        from: cur.at.clone(),
                        to: range.replay_floor.to_be_bytes().to_vec(),
                    },
                });
            }
            let limit = to.map_or(span.limit, |ceiling| span.limit.min(ceiling.saturating_sub(seq) as usize));
            let page = range.serve_from(&cur.range_id, seq, limit);
            let examined = page.entries.len();
            Ok(ReplayOutcome::Page { page, examined })
        }

        async fn await_advance(
            &self,
            cur: &RangeCursor,
            bound: Duration,
        ) -> std::result::Result<AdvanceWait, ReadRangeError> {
            let deadline = tokio::time::Instant::now() + bound;
            loop {
                let appended = self.appended.notified();
                tokio::pin!(appended);
                appended.as_mut().enable();
                let tail = self
                    .tail(&cur.range_id)
                    .ok_or(ReadRangeError::KeeperRefused(Refusal::NotFound))?;
                if tail > cursor_seq(&cur.at) {
                    return Ok(AdvanceWait::Advanced);
                }
                tokio::select! {
                    _ = appended => {}
                    _ = tokio::time::sleep_until(deadline) => return Ok(AdvanceWait::Elapsed),
                }
            }
        }
    }

    #[tokio::test]
    async fn a_caught_up_subscription_receives_a_later_append() {
        let client_interval = interval(b"", None);
        let p = range_id(b"", None, 1);
        let mut map = BTreeMap::new();
        map.insert(p.clone(), MockRange::new(1, vec![advance(b"\x10", 1, 1, 1)]));
        let src = Arc::new(MockSource::new(vec![range_ref(&p, 1)], map));
        let feed = Arc::new(PoolFeed::new(src.clone()));
        let sub = FeedSubscription::new(
            feed,
            vec![client_interval],
            Some(FeedPosition::new(vec![cursor(&p, 1)])),
            SubscriptionConfig { advance_wait: Duration::from_secs(3600), ..SubscriptionConfig::default() },
        );
        let cancel = CancellationToken::new();
        let (pages, mut delivered) = tokio::sync::mpsc::unbounded_channel::<FeedPage>();
        let run = tokio::spawn(sub.run(cancel.clone(), move |page| {
            let sent = pages.send(page).is_ok();
            async move { sent }
        }));

        let first = tokio::time::timeout(Duration::from_secs(5), delivered.recv()).await.unwrap().unwrap();
        assert_eq!(first.changes.iter().map(|c| c.source_seq).collect::<Vec<_>>(), vec![1]);
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(src.read_log.lock().len(), 3, "the backlog read drains to the tail, one caught-up read, then the subscription waits");

        src.append(&p, advance(b"\x20", 2, 1, 2));
        let second = tokio::time::timeout(Duration::from_secs(5), delivered.recv())
            .await
            .expect("the append wakes the caught-up subscription long before its wait's bound")
            .unwrap();
        assert_eq!(second.changes.iter().map(|c| c.source_seq).collect::<Vec<_>>(), vec![2]);
        assert_eq!(second.continuity, Continuity::Continuous);

        cancel.cancel();
        assert_eq!(tokio::time::timeout(Duration::from_secs(5), run).await.unwrap().unwrap(), FeedEnd::Cancelled);
    }

    #[tokio::test]
    async fn cancellation_wins_over_a_caught_up_advance_wait() {
        let client_interval = interval(b"", None);
        let p = range_id(b"", None, 1);
        let mut map = BTreeMap::new();
        map.insert(p.clone(), MockRange::new(1, Vec::new()));
        let src = Arc::new(MockSource::new(vec![range_ref(&p, 1)], map));
        let feed = Arc::new(PoolFeed::new(src.clone()));
        let sub = FeedSubscription::new(
            feed,
            vec![client_interval],
            Some(FeedPosition::new(vec![cursor(&p, 1)])),
            SubscriptionConfig { advance_wait: Duration::from_secs(3600), ..SubscriptionConfig::default() },
        );
        let cancel = CancellationToken::new();
        let run = tokio::spawn(sub.run(cancel.clone(), |_| async { true }));
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert_eq!(src.read_log.lock().len(), 1);
        assert!(!run.is_finished());

        cancel.cancel();
        assert_eq!(tokio::time::timeout(Duration::from_secs(5), run).await.unwrap().unwrap(), FeedEnd::Cancelled);
    }

    #[tokio::test(start_paused = true)]
    async fn an_elapsed_advance_wait_reads_again_without_delivering_an_empty_page() {
        let client_interval = interval(b"", None);
        let p = range_id(b"", None, 1);
        let mut map = BTreeMap::new();
        map.insert(p.clone(), MockRange::new(1, Vec::new()));
        let src = Arc::new(MockSource::new(vec![range_ref(&p, 1)], map));
        let feed = Arc::new(PoolFeed::new(src.clone()));
        let sub = FeedSubscription::new(
            feed,
            vec![client_interval],
            Some(FeedPosition::new(vec![cursor(&p, 1)])),
            SubscriptionConfig { advance_wait: Duration::from_secs(1), ..SubscriptionConfig::default() },
        );
        let cancel = CancellationToken::new();
        let delivered = Arc::new(Mutex::new(0usize));
        let delivered_cb = Arc::clone(&delivered);
        let run = tokio::spawn(sub.run(cancel.clone(), move |_| {
            *delivered_cb.lock() += 1;
            async { true }
        }));
        tokio::time::sleep(Duration::from_millis(2500)).await;
        assert_eq!(src.read_log.lock().len(), 3, "one read, then one per elapsed bound");
        assert_eq!(*delivered.lock(), 0);
        cancel.cancel();
        assert_eq!(run.await.unwrap(), FeedEnd::Cancelled);
    }

    #[tokio::test]
    async fn cancellation_releases_a_pending_keeper_page_read() {
        let range = range_id(b"", None, 1);
        let start = FeedPosition::new(vec![cursor(&range, 1)]);
        let mut source = MockSource::new(vec![range_ref(&range, 1)], BTreeMap::new());
        source.stall_reads = true;
        let source = Arc::new(source);
        let feed = Arc::new(PoolFeed::new(source.clone()));
        let subscription = FeedSubscription::new(
            feed, vec![interval(b"", None)], Some(start), SubscriptionConfig::default(),
        );
        let cancellation = CancellationToken::new();
        let run = subscription.run(cancellation.clone(), |_| async { panic!("no page was ready") });
        tokio::pin!(run);

        assert!(futures::poll!(&mut run).is_pending());
        assert_eq!(*source.read_log.lock(), vec![(range, 1)]);
        cancellation.cancel();
        assert_eq!(futures::poll!(&mut run), std::task::Poll::Ready(FeedEnd::Cancelled));
    }

    #[tokio::test]
    async fn cancellation_waits_for_an_in_flight_delivery_before_reading_again() {
        let id = range_id(b"", None, 1);
        let source = Arc::new(MockSource::new(
            vec![range_ref(&id, 1)],
            BTreeMap::from([(id.clone(), MockRange::new(1, vec![advance(b"a", 1, 1, 1)]))]),
        ));
        let subscription = FeedSubscription::new(
            Arc::new(PoolFeed::new(source.clone())), vec![interval(b"", None)], None,
            SubscriptionConfig { page_limit: 1, ..SubscriptionConfig::default() },
        );
        let cancellation = CancellationToken::new();
        let release = tokio::sync::Notify::new();
        let gate = &release;
        let run = subscription.run(cancellation.clone(), |page| {
            assert_eq!(page.position.cursors, vec![cursor(&id, 2)]);
            async move {
                gate.notified().await;
                true
            }
        });
        tokio::pin!(run);

        assert!(futures::poll!(&mut run).is_pending());
        cancellation.cancel();
        assert!(futures::poll!(&mut run).is_pending());
        release.notify_one();
        assert_eq!(futures::poll!(&mut run), std::task::Poll::Ready(FeedEnd::Cancelled));
        assert_eq!(*source.read_log.lock(), vec![(id.clone(), 1)]);
    }

    #[test]
    fn feed_position_v2_is_compact_and_preserves_live_and_pending_cursors() {
        let position = FeedPosition {
            cursors: vec![
                RangeCursor {
                    range_id: range_id(b"\0", Some(b"\x80"), u64::MAX),
                    at: (0..=u8::MAX).collect(),
                },
                cursor(&range_id(b"\x80", None, 1), 7),
            ],
            pending_merges: vec![cursor(&range_id(b"\0", None, 2), 0x1234)],
        };
        let legacy = [POSITION_TAG_V1, &serde_json::to_vec(&position).unwrap()].concat();
        let encoded = position.encode().unwrap();
        assert!(encoded.starts_with(b"rtdb/pool-feed-pos/v2\0"));
        assert!(encoded.len() < legacy.len() / 2);
        assert_eq!(FeedPosition::decode(&encoded).unwrap(), position);
        assert_eq!(FeedPosition::decode(&legacy).unwrap(), position);
        assert_eq!(FeedPosition::decode(&FeedPosition::default().encode().unwrap()).unwrap(), FeedPosition::default());
    }

    #[test]
    fn feed_position_decodes_legacy_v1_without_pending_merges() {
        let legacy = b"rtdb/pool-feed-pos/v1\0{\"cursors\":[{\"range_id\":{\"interval\":{\"start\":[],\"end\":null},\"birth_view\":1},\"at\":[0,0,0,0,0,0,0,7]}]}";
        assert_eq!(
            FeedPosition::decode(legacy).unwrap(),
            FeedPosition::new(vec![cursor(&range_id(b"", None, 1), 7)])
        );
    }

    #[test]
    fn feed_position_rejects_bad_tags_and_incomplete_or_trailing_v2_bytes() {
        let position = FeedPosition::new(vec![cursor(&range_id(b"", Some(b"\x80"), 1), 7)]);
        let encoded = position.encode().unwrap();
        let body = encoded.strip_prefix(POSITION_TAG_V2).unwrap();
        let unknown_version = [b"rtdb/pool-feed-pos/v3\0".as_slice(), body].concat();
        let trailing_bytes = [encoded.as_slice(), b"\0"].concat();
        for bytes in [&unknown_version[..], &trailing_bytes[..], &encoded[..encoded.len() - 1]] {
            assert_eq!(FeedPosition::decode(bytes).unwrap_err().code, errors::MALFORMED_POSITION);
        }
    }

    #[test]
    fn lookup_rejects_the_first_bad_identity_even_on_duplicates_and_excluded_ranges() {
        let selection = [interval(b"a", Some(b"m"))];
        let left = range_id(b"a", Some(b"m"), 1);
        let right = range_id(b"m", None, 1);
        let bad_duplicate = RangeRef { range_id: left.clone(), start_cursor: cursor(&right, 4) };
        let bad_excluded = RangeRef { range_id: right.clone(), start_cursor: cursor(&left, 5) };
        for (first, second) in [
            (bad_duplicate.clone(), bad_excluded.clone()),
            (bad_excluded, bad_duplicate),
        ] {
            let expected = format!("Lookup RangeRef cursor mismatch for range {:?}", first.range_id);
            let refs = vec![range_ref(&left, 7), range_ref(&left, 99), first, second];
            assert_eq!(initial_position_from_lookup(&selection, refs), Err(expected));
        }
    }

    #[tokio::test]
    async fn narrowing_a_restart_releases_only_merges_without_selected_predecessors() {
        let outside = range_id(b"a", Some(b"b"), 1);
        let ready = range_id(b"a", Some(b"c"), 2);
        let live = range_id(b"c", Some(b"d"), 1);
        let blocked = range_id(b"c", None, 2);
        let excluded = range_id(b"d", None, 3);
        let start = FeedPosition {
            cursors: vec![cursor(&live, 6), cursor(&outside, 2)],
            pending_merges: vec![cursor(&blocked, 11), cursor(&excluded, 12), cursor(&ready, 9)],
        };
        let saved = start.encode().unwrap();
        let source = Arc::new(MockSource::new(Vec::new(), BTreeMap::from([
            (ready.clone(), MockRange::new(9, Vec::new())),
            (live.clone(), MockRange::new(6, Vec::new())),
        ])));
        let feed = PoolFeed::new(source.clone());
        let selection = [interval(b"b", Some(b"d"))];
        let page = feed.read_page(&selection, Some(&start), 1).await.unwrap();
        assert_eq!(start.encode().unwrap(), saved);
        assert_eq!(page.position.cursors, [cursor(&ready, 9), cursor(&live, 6)]);
        assert_eq!(page.position.pending_merges, [cursor(&blocked, 11)]);
        assert_eq!(*source.read_log.lock(), [(ready, 9), (live, 6)]);
        assert_eq!(page.end, FeedPageEnd::CaughtUp);
    }

    #[tokio::test]
    async fn completion_restores_sample_order_but_cannot_hide_a_duplicate_original_start() {
        let selection = [interval(b"a", None)];
        let left = range_id(b"a", Some(b"m"), 1);
        let right = range_id(b"m", None, 1);
        let through = FeedPosition::new(vec![cursor(&right, 7), cursor(&left, 3)]);
        let resume = FeedPosition::new(vec![cursor(&left, 3), cursor(&right, 7)]);
        let duplicate = FeedPosition::new(vec![cursor(&left, 1), cursor(&left, 2)]);
        let source = Arc::new(MockSource::new(Vec::new(), BTreeMap::new()));
        let feed = PoolFeed::new(source.clone());
        let replay = FeedReplay { after: &resume, continuation: Some(&resume), through: &through };
        let page = feed.read_replay_page(&selection, &replay, 1).await.unwrap();
        assert_eq!(page.position, through);
        assert_eq!(page.end, FeedPageEnd::CaughtUp);
        let invalid = FeedReplay { after: &duplicate, ..replay };
        assert!(matches!(feed.read_replay_page(&selection, &invalid, 1).await, Err(FeedPollError::InvalidReplaySpan)));
        assert!(source.replay_log.lock().is_empty());
        assert!(source.read_log.lock().is_empty());
    }

    #[test]
    fn advancing_a_cursor_and_draining_a_predecessor_updates_the_position() {
        let p = range_id(b"", None, 1);
        let pos = FeedPosition::new(vec![cursor(&p, 7)]);

        // `apply_more` advances a range cursor without closing it, and refuses a mismatched range id.
        let advanced = apply_more(&pos, &p, cursor(&p, 9)).unwrap();
        assert_eq!(advanced.cursors, vec![cursor(&p, 9)]);
        let other = range_id(b"\x80", None, 2);
        assert!(apply_more(&pos, &p, cursor(&other, 1)).is_err());

        // A client whose interval touches only one side of a merge activates the merged successor
        // immediately once that single intersecting predecessor drains.
        let narrow = interval(b"\x00", Some(b"\x40"));
        let p1 = range_id(b"\x00", Some(b"\x80"), 1);
        let merged = range_id(b"\x00", None, 2);
        let m_ref = range_ref(&merged, 1);
        let next = expand_drained(
            &FeedPosition::new(vec![cursor(&p1, 5)]),
            &[narrow],
            &p1,
            &[m_ref.clone()],
            &[m_ref.start_cursor.clone()],
        )
        .unwrap();
        assert_eq!(next.cursors, vec![m_ref.start_cursor]);
        assert!(next.pending_merges.is_empty());
    }

    #[test]
    fn classify_head_handles_standing_terminal_and_amendment_7_row_due() {
        let cold = Head::Cold(ColdImage {
            cut: Cut { through: Lsn(5), chain: EMPTY_CHAIN, last_masking: Lsn(0) },
            root: Bytes::new(),
            basis: RootBasis::Empty,
        });
        let mut annex = HeadAnnex::default();
        annex.row_deadlines = RowDeadlineRoots { slots: None, fired: Some([9; 32]) };
        assert_eq!(
            classify_head(&cold, &annex, &FeedStanding::Serving, None).unwrap(),
            FeedChangeKind::RowDue { fired_root: [9; 32] }
        );
        assert_eq!(
            classify_head(&cold, &annex, &FeedStanding::Serving, Some([9; 32])).unwrap(),
            FeedChangeKind::Cold { through: 5 }
        );
        let ended = FeedStanding::Ended(FeedEndKind::Dropped);
        assert!(classify_head(&cold, &HeadAnnex::default(), &ended, None).is_err(), "a living database is never told as dropped");
    }

    fn ended_head(cause: EndCause) -> Head {
        Head::End {
            end: Lsn(5),
            root: None,
            chain: EMPTY_CHAIN,
            basis: RootBasis::Empty,
            last_masking: Lsn(0),
            cause,
        }
    }

    #[test]
    fn an_ended_head_is_never_classified_without_how_it_ended() {
        for memo in [Bytes::new(), Bytes::from_static(b"memo")] {
            let head = ended_head(EndCause::Terminal { last: None, held: None, memo });
            assert!(classify_head(&head, &HeadAnnex::default(), &FeedStanding::Serving, None).is_err());
            let continued = FeedStanding::Ended(FeedEndKind::Continued);
            assert_eq!(
                classify_head(&head, &HeadAnnex::default(), &continued, None).unwrap(),
                FeedChangeKind::Ended(FeedEndKind::Continued)
            );
        }
    }

    #[test]
    fn invalid_standing_is_refused_only_for_selected_advances() {
        let mut malformed = advance(b"a", 1, 1, 1);
        malformed.standing = Err(Anomaly::from_code(errors::POOL_FEED_CODEC, "Invalid standing"));
        let mut changes = Vec::new();
        decode_advances(&[interval(b"b", None)], vec![malformed.clone()], &mut changes).unwrap();
        assert!(changes.is_empty());
        assert!(matches!(
            decode_advances(&[interval(b"a", None)], vec![malformed], &mut changes),
            Err(FeedPollError::MalformedFrame { .. })
        ));
        assert!(changes.is_empty());
    }

    /// A fork whose birth cannot be read must not reach a reader as a database that was never forked.
    #[test]
    fn an_unreadable_birth_is_refused_only_for_selected_advances() {
        let mut malformed = advance(b"a", 1, 1, 1);
        malformed.birth = Err(Anomaly::from_code(errors::POOL_FEED_CODEC, "Invalid birth"));
        let mut changes = Vec::new();
        decode_advances(&[interval(b"b", None)], vec![malformed.clone()], &mut changes).unwrap();
        assert!(changes.is_empty());
        assert!(matches!(
            decode_advances(&[interval(b"a", None)], vec![malformed], &mut changes),
            Err(FeedPollError::MalformedFrame { .. })
        ));
        assert!(changes.is_empty());
    }

    #[tokio::test]
    async fn idle_ranges_keep_first_lookup_cursors_and_resample_on_the_next_page() {
        let ids: Vec<_> = (0..256_u16).map(|key| {
            range_id(&key.to_be_bytes(), Some(&(key + 1).to_be_bytes()), 1)
        }).collect();
        let mut refs: Vec<_> = ids.iter().rev().map(|id| range_ref(id, 7)).collect();
        refs.push(range_ref(&ids[0], 99));
        let ranges = ids.iter().map(|id| (id.clone(), MockRange::new(7, Vec::new()))).collect();
        let source = Arc::new(MockSource::new(refs, ranges));
        let feed = PoolFeed::new(source.clone());
        let selection = [interval(b"", None)];
        let page = feed.read_page(&selection, None, 1).await.unwrap();
        assert_eq!(page.end, FeedPageEnd::CaughtUp);
        assert_eq!(*source.read_log.lock(), ids.iter().map(|id| (id.clone(), 7)).collect::<Vec<_>>());
        assert_eq!(page.horizons, ids.iter().cloned().map(|id| (id, OwnerWord::new(None))).collect::<FeedHorizons>());

        source.append(&ids[0], advance(&0_u16.to_be_bytes(), 1, 1, 1));
        let next = feed.read_page(&selection, Some(&page.position), 1).await.unwrap();
        assert_eq!(next.end, FeedPageEnd::More);
        assert_eq!(next.position.cursors[0], cursor(&ids[0], 8));
        assert_eq!(next.changes.len(), 1);
        assert_eq!(source.read_log.lock().len(), ids.len() + 1);
    }

    #[tokio::test]
    async fn earlier_activation_rewinds_without_rereading_an_idle_range() {
        let early = range_id(b"a", Some(b"b"), 2);
        let idle = range_id(b"b", Some(b"c"), 1);
        let drained = range_id(b"c", Some(b"d"), 1);
        let tail = range_id(b"d", None, 1);
        let mut terminal = MockRange::new(1, Vec::new());
        terminal.successors = Some(vec![range_ref(&early, 9)]);
        let source = Arc::new(MockSource::new(
            vec![range_ref(&idle, 1), range_ref(&drained, 1), range_ref(&tail, 1)],
            BTreeMap::from([
                (idle.clone(), MockRange::new(1, Vec::new())),
                (drained.clone(), terminal),
                (early.clone(), MockRange::new(9, vec![advance(b"a", 1, 1, 1)])),
                (tail.clone(), MockRange::new(1, vec![advance(b"d", 2, 2, 1)])),
            ]),
        ));
        let page = PoolFeed::new(source.clone()).read_page(&[interval(b"", None)], None, 2).await.unwrap();
        assert_eq!(*source.read_log.lock(), vec![
            (idle.clone(), 1), (drained, 1), (early.clone(), 9), (early.clone(), 10), (tail.clone(), 1),
        ]);
        assert_eq!(page.position.cursors, vec![cursor(&early, 10), cursor(&idle, 1), cursor(&tail, 2)]);
        assert_eq!(page.end, FeedPageEnd::More);
    }

    #[tokio::test]
    async fn split_drained_mid_page_hands_off_to_successors_at_exact_start_cursors() {
        let client_interval = interval(b"\x00", Some(b"\xc0"));
        let parent = range_id(b"\x00", None, 1);
        let left = range_id(b"\x00", Some(b"\x80"), 2);
        let mid = range_id(b"\x80", Some(b"\xc0"), 2);
        let outside = range_id(b"\xc0", None, 2);

        let mut p_range = MockRange::new(
            1,
            vec![
                advance(b"\x10", 1, 1, 1),
                advance(b"\x90", 2, 1, 2),
            ],
        );
        // Logkeeper numbers successor sub-streams from 1 (and here uses exact start cursors 1, 1, 1).
        p_range.successors = Some(vec![
            range_ref(&left, 1),
            range_ref(&mid, 1),
            range_ref(&outside, 1),
        ]);
        let l_range = MockRange::new(1, vec![advance(b"\x20", 3, 1, 3), advance(b"\x30", 4, 1, 4)]);
        let m_range = MockRange::new(1, vec![advance(b"\x95", 5, 1, 5)]);
        let o_range = MockRange::new(1, vec![advance(b"\xd0", 99, 1, 99)]);

        let mut map = BTreeMap::new();
        map.insert(parent.clone(), p_range);
        map.insert(left.clone(), l_range);
        map.insert(mid.clone(), m_range);
        map.insert(outside.clone(), o_range);

        let src = Arc::new(MockSource::new(vec![range_ref(&parent, 1)], map));
        let feed = PoolFeed::new(src.clone());

        // Page limit 6 drains parent mid-page (2 entries) and continues into left (2) and mid (1),
        // skipping `outside` because it does not intersect `client_interval`.
        let page = feed.read_page(std::slice::from_ref(&client_interval), None, 6).await.unwrap();
        assert_eq!(page.continuity, Continuity::Continuous);
        let seqs: Vec<u64> = page.changes.iter().map(|c| c.source_seq).collect();
        assert_eq!(seqs, vec![1, 2, 3, 4, 5]);
        assert_eq!(page.position.cursors, vec![cursor(&left, 3), cursor(&mid, 2)]);
        assert!(page.position.pending_merges.is_empty());
        // Verify exact start cursors (1, never synthesised 0) were used on successors, and `outside` was never read.
        let reads = src.read_log.lock().clone();
        assert!(reads.contains(&(left.clone(), 1)));
        assert!(reads.contains(&(mid.clone(), 1)));
        assert!(!reads.iter().any(|(r, _)| r == &outside));
    }

    #[tokio::test]
    async fn merge_starts_successor_only_after_every_intersecting_predecessor_is_drained() {
        let client_interval = interval(b"\x00", None);
        let p1 = range_id(b"\x00", Some(b"\x80"), 1);
        let p2 = range_id(b"\x80", None, 1);
        let merged = range_id(b"\x00", None, 2);

        let mut r1 = MockRange::new(1, vec![advance(b"\x10", 1, 1, 1)]);
        r1.successors = Some(vec![range_ref(&merged, 1)]);

        // P2 initially exposes only 1 of its 2 entries so it stays open while P1 drains.
        let mut r2 = MockRange::new(
            1,
            vec![advance(b"\x90", 2, 2, 1), advance(b"\xa0", 3, 2, 2)],
        );
        r2.visible_len = Some(1);
        r2.successors = Some(vec![range_ref(&merged, 1)]);

        let rm = MockRange::new(
            1,
            vec![advance(b"\x20", 4, 1, 2), advance(b"\xb0", 5, 2, 3)],
        );

        let mut map = BTreeMap::new();
        map.insert(p1.clone(), r1);
        map.insert(p2.clone(), r2);
        map.insert(merged.clone(), rm);

        let src = Arc::new(MockSource::new(vec![range_ref(&p1, 1), range_ref(&p2, 1)], map));
        let feed = PoolFeed::new(src.clone());

        // First read: P1 drains completely, P2 delivers 1 entry and stays open (`More`).
        // `merged` MUST stay in `pending_merges` and MUST NOT be read yet.
        let page1 = feed.read_page(std::slice::from_ref(&client_interval), None, 10).await.unwrap();
        assert_eq!(page1.continuity, Continuity::Continuous);
        assert_eq!(page1.changes.len(), 2);
        assert_eq!(page1.position.cursors, vec![cursor(&p2, 2)]);
        assert_eq!(page1.position.pending_merges, vec![cursor(&merged, 1)]);
        assert!(!src.read_log.lock().iter().any(|(r, _)| r == &merged));

        // Now release P2's final entry so P2 drains into `merged`.
        src.ranges.lock().get_mut(&p2).unwrap().visible_len = None;
        let page2 = feed.read_page(std::slice::from_ref(&client_interval), Some(&page1.position), 10).await.unwrap();
        assert_eq!(page2.continuity, Continuity::Continuous);
        let versions: Vec<u64> = page2.changes.iter().map(|c| c.head_version).collect();
        assert_eq!(versions, vec![3, 4, 5]);
        assert_eq!(page2.position.cursors, vec![cursor(&merged, 3)]);
        assert!(page2.position.pending_merges.is_empty());
        assert!(src.read_log.lock().contains(&(merged.clone(), 1)));
    }

    #[tokio::test]
    async fn expiry_across_closed_predecessor_replays_certified_tail_and_descends_into_successors() {
        let client_interval = interval(b"\x00", None);
        let pred = range_id(b"\x00", None, 1);
        let s1 = range_id(b"\x00", Some(b"\x80"), 2);
        let s2 = range_id(b"\x80", None, 2);

        // Predecessor closed after seq 4; live_floor moved past cursor (to 6) while replay_floor is 1.
        let mut r_pred = MockRange::new(
            1,
            vec![
                advance(b"\x10", 1, 1, 1),
                advance(b"\x20", 2, 1, 2),
                advance(b"\x30", 3, 1, 3),
                advance(b"\x40", 4, 1, 4),
            ],
        );
        r_pred.live_floor = 6;
        r_pred.replay_floor = 1;
        r_pred.successors = Some(vec![range_ref(&s1, 1), range_ref(&s2, 1)]);

        // Successor S1 is also expired at seq 1..2; S2 is live at seq 1.
        let mut r_s1 = MockRange::new(
            1,
            vec![advance(b"\x15", 5, 1, 5), advance(b"\x25", 6, 1, 6)],
        );
        r_s1.live_floor = 3;
        r_s1.replay_floor = 1;
        let r_s2 = MockRange::new(1, vec![advance(b"\x90", 7, 1, 7)]);

        let mut map = BTreeMap::new();
        map.insert(pred.clone(), r_pred);
        map.insert(s1.clone(), r_s1);
        map.insert(s2.clone(), r_s2);

        let src = Arc::new(MockSource::new(vec![range_ref(&pred, 1)], map));
        let feed = Arc::new(PoolFeed::new(src.clone()));
        let initial = FeedPosition::new(vec![cursor(&pred, 2)]);
        let sub = FeedSubscription::new(
            feed,
            vec![client_interval],
            Some(initial),
            SubscriptionConfig { page_limit: 2, ..SubscriptionConfig::default() },
        );

        let cancel = CancellationToken::new();
        let delivered = Arc::new(Mutex::new(Vec::<FeedPage>::new()));
        let delivered_cb = Arc::clone(&delivered);
        let cancel_cb = cancel.clone();
        let end = sub
            .run(cancel, move |page| {
                let mut guard = delivered_cb.lock();
                guard.push(page);
                let total: usize = guard.iter().map(|p| p.changes.len()).sum();
                if total >= 6 {
                    cancel_cb.cancel();
                }
                async { true }
            })
            .await;
        assert_eq!(end, FeedEnd::Cancelled);

        let pages = delivered.lock();
        assert!(pages.iter().all(|p| p.continuity == Continuity::Continuous));
        let seqs: Vec<u64> = pages.iter().flat_map(|p| &p.changes).map(|c| c.source_seq).collect();
        // Starting from cursor seq 2, ZERO entries skipped across closed predecessor or expired successor!
        assert_eq!(seqs, vec![2, 3, 4, 5, 6, 7]);
        let replays = src.replay_log.lock().clone();
        assert_eq!(replays[0].0, pred);
        assert_eq!(replays[0].1, 2, "replay must start from exact cursor 2, never skipping to live_floor 6");
        assert!(replays.iter().any(|(r, from, _)| r == &s1 && *from == 1));
    }

    #[tokio::test]
    async fn sampled_keeper_split_or_merge_without_rollover_evidence_keeps_the_gap() {
        let selection = [interval(b"a", Some(b"z"))];
        let predecessor = range_id(b"a", Some(b"z"), 1);
        let left = range_id(b"a", Some(b"m"), 2);
        let right = range_id(b"m", Some(b"z"), 2);
        let merged = range_id(b"a", Some(b"z"), 3);
        let split = vec![cursor(&left, 1), cursor(&right, 1)];
        let source = Arc::new(MockSource::new(Vec::new(), BTreeMap::new()));
        let feed = PoolFeed::new(source.clone());
        for (start, end, lost) in [
            (vec![cursor(&predecessor, 9)], split.clone(), predecessor),
            (split, vec![cursor(&merged, 1)], left),
        ] {
            let after = FeedPosition::new(start);
            let through = FeedPosition::new(end);
            let replay = FeedReplay { after: &after, through: &through, continuation: None };
            let page = feed.read_replay_page(&selection, &replay, 16).await.unwrap();
            assert_eq!(page.continuity, Continuity::Reset {
                reason: ResetReason::Gap { range: lost, from: after.cursors[0].at.clone(), to: Vec::new() },
            });
            assert_eq!(page.position, after);
            assert_eq!(page.end, FeedPageEnd::More);
            assert!(page.changes.is_empty());
        }
        assert!(source.read_log.lock().is_empty());
        assert!(source.replay_log.lock().is_empty());
    }

    #[tokio::test]
    async fn replay_refusal_produces_explicit_reset_gap_without_advancing_cursor() {
        let client_interval = interval(b"\x00", None);
        let pred = range_id(b"\x00", None, 1);

        let mut r_pred = MockRange::new(1, vec![advance(b"\x10", 1, 1, 1)]);
        r_pred.live_floor = 10;
        r_pred.replay_floor = 8;

        let mut map = BTreeMap::new();
        map.insert(pred.clone(), r_pred);

        let src = Arc::new(MockSource::new(vec![range_ref(&pred, 1)], map));
        let feed = Arc::new(PoolFeed::new(src));
        let stuck_cursor = cursor(&pred, 3);
        let sub = FeedSubscription::new(
            feed,
            vec![client_interval],
            Some(FeedPosition::new(vec![stuck_cursor.clone()])),
            SubscriptionConfig::default(),
        );

        let seen = Arc::new(Mutex::new(Vec::<FeedPage>::new()));
        let seen_cb = Arc::clone(&seen);
        let end = sub
            .run(CancellationToken::new(), move |page| {
                seen_cb.lock().push(page);
                // Subscriber handles explicit Reset by stopping to re-derive from heads.
                async { false }
            })
            .await;
        assert_eq!(end, FeedEnd::Cancelled);

        let pages = seen.lock();
        assert_eq!(pages.len(), 1);
        assert!(pages[0].changes.is_empty());
        assert_eq!(
            pages[0].continuity,
            Continuity::Reset {
                reason: ResetReason::Gap {
                    range: pred.clone(),
                    from: 3u64.to_be_bytes().to_vec(),
                    to: 8u64.to_be_bytes().to_vec(),
                }
            }
        );
        // Cursor was NOT silently advanced past the gap.
        assert_eq!(pages[0].position.cursors, vec![stuck_cursor]);
    }

    #[tokio::test]
    async fn consumed_sequences_are_contiguous_per_source_across_splits_merges_and_repairs() {
        let client_interval = interval(b"\x00", None);
        let root = range_id(b"\x00", None, 1);
        let s1 = range_id(b"\x00", Some(b"\x80"), 2);
        let s2 = range_id(b"\x80", None, 2);
        let merged = range_id(b"\x00", None, 3);

        // Two sources (1 and 2) interleave across root -> split (s1, s2) -> merge (merged).
        // Source 1: seq 1..=6; Source 2: seq 1..=5.
        let mut r_root = MockRange::new(
            1,
            vec![
                advance(b"\x10", 1, 1, 1),
                advance(b"\x90", 2, 2, 1),
                advance(b"\x20", 3, 1, 2),
            ],
        );
        r_root.successors = Some(vec![range_ref(&s1, 1), range_ref(&s2, 1)]);

        // S1 expires behind live_floor=3 so inline repair replays seq 1..=3 without skipping.
        let mut r_s1 = MockRange::new(
            1,
            vec![
                advance(b"\x30", 4, 1, 3),
                advance(b"\x40", 5, 1, 4),
                advance(b"\x50", 6, 2, 2),
            ],
        );
        r_s1.live_floor = 3;
        r_s1.replay_floor = 1;
        r_s1.successors = Some(vec![range_ref(&merged, 1)]);

        // S2 drains after S1.
        let mut r_s2 = MockRange::new(
            1,
            vec![
                advance(b"\xa0", 7, 2, 3),
                advance(b"\xb0", 8, 1, 5),
                advance(b"\xc0", 9, 2, 4),
            ],
        );
        r_s2.successors = Some(vec![range_ref(&merged, 1)]);

        let r_merged = MockRange::new(
            1,
            vec![
                advance(b"\x60", 10, 1, 6),
                advance(b"\xd0", 11, 2, 5),
            ],
        );

        let mut map = BTreeMap::new();
        map.insert(root.clone(), r_root);
        map.insert(s1.clone(), r_s1);
        map.insert(s2.clone(), r_s2);
        map.insert(merged.clone(), r_merged);

        let src = Arc::new(MockSource::new(vec![range_ref(&root, 1)], map));
        let feed = Arc::new(PoolFeed::new(src));
        let sub = FeedSubscription::new(
            feed,
            vec![client_interval],
            None,
            SubscriptionConfig { page_limit: 2, ..SubscriptionConfig::default() },
        );

        let cancel = CancellationToken::new();
        let per_source = Arc::new(Mutex::new(BTreeMap::<u64, Vec<u64>>::new()));
        let per_source_cb = Arc::clone(&per_source);
        let cancel_cb = cancel.clone();
        let end = sub
            .run(cancel, move |page| {
                assert_eq!(page.continuity, Continuity::Continuous);
                let mut guard = per_source_cb.lock();
                for change in page.changes {
                    guard.entry(change.source_id).or_default().push(change.source_seq);
                }
                let total: usize = guard.values().map(Vec::len).sum();
                if total >= 11 {
                    cancel_cb.cancel();
                }
                async { true }
            })
            .await;
        assert_eq!(end, FeedEnd::Cancelled);

        let guard = per_source.lock();
        assert_eq!(guard.get(&1).cloned(), Some(vec![1, 2, 3, 4, 5, 6]));
        assert_eq!(guard.get(&2).cloned(), Some(vec![1, 2, 3, 4, 5]));
    }

    #[tokio::test]
    async fn subscription_denies_keeper_scope_without_retrying() {
        let p = range_id(b"", None, 1);
        let src = Arc::new(MockSource::new(vec![range_ref(&p, 1)], BTreeMap::new()));
        src.scripted_errors.lock().extend([
            ReadRangeError::KeeperRefused(Refusal::NotInScope),
            ReadRangeError::MalformedFrame { detail: "second read".into() },
        ]);
        let feed = Arc::new(PoolFeed::new(src.clone()));
        let sub = FeedSubscription::new(
            feed,
            vec![interval(b"", None)],
            Some(FeedPosition::new(vec![cursor(&p, 1)])),
            SubscriptionConfig::default(),
        );
        let end = sub.run(CancellationToken::new(), |_| async { panic!("no page was admitted") }).await;
        assert_eq!(end, FeedEnd::NotInScope);
        assert_eq!(end.into_anomaly().code, rtdb_log::errors::LOG_SCOPE);
        assert_eq!(src.scripted_errors.lock().len(), 1);
    }

    #[tokio::test]
    async fn subscription_ends_in_typed_unavailable_or_malformed_frame() {
        let client_interval = interval(b"", None);
        let p = range_id(b"", None, 1);
        let pos = FeedPosition::new(vec![cursor(&p, 1)]);

        // Bounded backoff ends in typed Unavailable carrying resumable position.
        let mut map = BTreeMap::new();
        map.insert(p.clone(), MockRange::new(1, Vec::new()));
        let src = Arc::new(MockSource::new(vec![range_ref(&p, 1)], map));
        src.scripted_errors.lock().push_back(ReadRangeError::KeeperRefused(Refusal::Unreachable));
        src.scripted_errors.lock().push_back(ReadRangeError::KeeperRefused(Refusal::Unreachable));
        let feed = Arc::new(PoolFeed::new(src));
        let sub = FeedSubscription::new(
            feed,
            vec![client_interval.clone()],
            Some(pos.clone()),
            SubscriptionConfig {
                max_consecutive_failures: 2,
                initial_backoff: Duration::from_millis(1),
                max_backoff: Duration::from_millis(2),
                page_limit: 10,
                advance_wait: ADVANCE_WAIT,
            },
        );
        assert_eq!(
            sub.run(CancellationToken::new(), |_| async { true }).await,
            FeedEnd::Unavailable { position: Some(pos.clone()) }
        );

        // Malformed frame ends immediately in typed MalformedFrame.
        let mut map = BTreeMap::new();
        map.insert(p.clone(), MockRange::new(1, Vec::new()));
        let src = Arc::new(MockSource::new(vec![range_ref(&p, 1)], map));
        src.scripted_errors
            .lock()
            .push_back(ReadRangeError::MalformedFrame { detail: "corrupt".into() });
        let feed = Arc::new(PoolFeed::new(src));
        let sub = FeedSubscription::new(feed, vec![client_interval], Some(pos), SubscriptionConfig::default());
        assert_eq!(
            sub.run(CancellationToken::new(), |_| async { true }).await,
            FeedEnd::MalformedFrame { detail: "corrupt".into() }
        );
    }

    #[tokio::test]
    async fn continuous_changes_before_gap_are_delivered_first_then_reset() {
        let client_interval = interval(b"\x00", None);
        let left = range_id(b"\x00", Some(b"\x80"), 1);
        let right = range_id(b"\x80", None, 1);

        let r_left = MockRange::new(1, vec![advance(b"\x10", 1, 1, 1)]);
        let mut r_right = MockRange::new(1, vec![advance(b"\x90", 2, 2, 1)]);
        r_right.live_floor = 10;
        r_right.replay_floor = 8;

        let mut map = BTreeMap::new();
        map.insert(left.clone(), r_left);
        map.insert(right.clone(), r_right);

        let src = Arc::new(MockSource::new(vec![range_ref(&left, 1), range_ref(&right, 1)], map));
        let feed = PoolFeed::new(src);
        let start_pos = FeedPosition::new(vec![cursor(&left, 1), cursor(&right, 2)]);

        // First page delivers the continuous change consumed from `left` before hitting `right`'s
        // replay refusal, without advancing `right`'s cursor.
        let first = feed.read_page(std::slice::from_ref(&client_interval), Some(&start_pos), 10).await.unwrap();
        assert_eq!(first.continuity, Continuity::Continuous);
        assert_eq!(first.end, FeedPageEnd::More);
        assert_eq!(first.changes.len(), 1);
        assert_eq!(first.changes[0].source_seq, 1);
        assert_eq!(first.position.cursors, vec![cursor(&left, 2), cursor(&right, 2)]);

        // Second page has no continuous changes left on `left` and immediately surfaces `Reset`.
        let second = feed.read_page(std::slice::from_ref(&client_interval), Some(&first.position), 10).await.unwrap();
        assert!(second.changes.is_empty());
        assert_eq!(
            second.continuity,
            Continuity::Reset {
                reason: ResetReason::Gap {
                    range: right.clone(),
                    from: 2u64.to_be_bytes().to_vec(),
                    to: 8u64.to_be_bytes().to_vec(),
                }
            }
        );
        assert_eq!(second.end, FeedPageEnd::More);
        assert_eq!(second.position.cursors, vec![cursor(&left, 2), cursor(&right, 2)]);
    }

    #[tokio::test]
    async fn filtered_keeper_prefix_advances_before_the_next_ranges_gap() {
        let selection = [interval(b"\x20", Some(b"\xa0"))];
        let left = range_id(b"\x00", Some(b"\x80"), 1);
        let right = range_id(b"\x80", None, 1);
        let mut kept = MockRange::new(1, vec![advance(b"\x10", 1, 1, 1)]);
        kept.complete_through_us = Some(10);
        let mut lost = MockRange::new(1, Vec::new());
        lost.live_floor = 8;
        lost.replay_floor = 8;
        let source = Arc::new(MockSource::new(
            vec![range_ref(&left, 1), range_ref(&right, 1)],
            BTreeMap::from([(left.clone(), kept), (right.clone(), lost)]),
        ));
        let start = FeedPosition::new(vec![cursor(&left, 1), cursor(&right, 1)]);
        let feed = PoolFeed::new(source.clone());

        let prefix = feed.read_page(&selection, Some(&start), 10).await.unwrap();
        assert!(prefix.changes.is_empty());
        assert_eq!(prefix.continuity, Continuity::Continuous);
        assert_eq!(prefix.end, FeedPageEnd::More);
        assert_eq!(prefix.position.cursors, vec![cursor(&left, 2), cursor(&right, 1)]);
        assert_eq!(prefix.horizons, FeedHorizons::from([(left.clone(), OwnerWord::new(Some(10))), (right.clone(), OwnerWord::new(None))]));

        source.read_log.lock().clear();
        let gap = feed.read_page(&selection, Some(&prefix.position), 10).await.unwrap();
        assert_eq!(gap.position, prefix.position);
        assert_eq!(gap.continuity, Continuity::Reset {
            reason: ResetReason::Gap { range: right.clone(), from: cursor(&right, 1).at, to: cursor(&right, 8).at },
        });
        assert_eq!(*source.read_log.lock(), vec![(left, 2), (right, 1)]);
    }

    #[tokio::test]
    async fn unavailable_resumes_after_an_undelivered_filtered_prefix() {
        let idle = range_id(b"a", Some(b"b"), 1);
        let active = range_id(b"b", Some(b"d"), 1);
        let missing = range_id(b"d", None, 1);
        let source = Arc::new(MockSource::new(
            vec![range_ref(&idle, 1), range_ref(&active, 1), range_ref(&missing, 1)],
            BTreeMap::from([
                (idle.clone(), MockRange::new(1, Vec::new())),
                (active.clone(), MockRange::new(1, vec![advance(b"b", 1, 1, 1)])),
            ]),
        ));
        let sub = FeedSubscription::new(
            Arc::new(PoolFeed::new(source.clone())),
            vec![idle.interval.clone(), interval(b"c", None)],
            None,
            SubscriptionConfig { page_limit: 1, max_consecutive_failures: 1, ..SubscriptionConfig::default() },
        );
        let end = sub.run(CancellationToken::new(), |_| async { false }).await;
        let resume = FeedPosition::new(vec![cursor(&idle, 1), cursor(&active, 2), cursor(&missing, 1)]);
        assert_eq!(end, FeedEnd::Unavailable { position: Some(resume) });
        assert_eq!(*source.read_log.lock(), vec![
            (idle.clone(), 1), (active.clone(), 1), (idle, 1), (active, 2), (missing, 1),
        ]);
    }

    #[tokio::test]
    async fn examined_keeper_page_with_an_unchanged_cursor_refuses_once() {
        let selection = [interval(b"\x20", None)];
        let range = range_id(b"\x00", None, 1);
        let mut malformed = MockRange::new(1, vec![advance(b"\x10", 1, 1, 1)]);
        malformed.repeat_cursor = true;
        let source = Arc::new(MockSource::new(
            vec![range_ref(&range, 1)], BTreeMap::from([(range.clone(), malformed)]),
        ));
        let start = FeedPosition::new(vec![cursor(&range, 1)]);
        let feed = PoolFeed::new(source.clone());

        assert_eq!(
            feed.read_page(&selection, Some(&start), 1).await,
            Err(FeedPollError::MalformedFrame {
                detail: "Keeper page examined advances without advancing its cursor".into(),
            }),
        );
        assert_eq!(*source.read_log.lock(), vec![(range, 1)]);
    }

    #[tokio::test]
    async fn replay_pages_stop_at_the_sampled_cursor_after_an_append() {
        let selection = [interval(b"\x00", None)];
        let range = range_id(b"\x00", None, 1);
        let retained = MockRange::new(1, vec![advance(b"\x10", 1, 1, 1), advance(b"\x10", 2, 1, 2)]);
        let source = Arc::new(MockSource::new(
            vec![range_ref(&range, 3)], BTreeMap::from([(range.clone(), retained)]),
        ));
        let feed = PoolFeed::new(source.clone());
        let after = FeedPosition::new(vec![cursor(&range, 1)]);
        let through = feed.lookup(&selection).await.unwrap();
        source.ranges.lock().get_mut(&range).unwrap().entries.push(advance(b"\x10", 3, 1, 3));

        let replay = FeedReplay { after: &after, continuation: None, through: &through };
        let first = feed.read_replay_page(&selection, &replay, 1).await.unwrap();
        assert_eq!(first.end, FeedPageEnd::More);
        assert_eq!(first.changes.iter().map(|change| change.source_seq).collect::<Vec<_>>(), vec![1]);

        let replay = FeedReplay { continuation: Some(&first.position), ..replay };
        let last = feed.read_replay_page(&selection, &replay, 1).await.unwrap();
        assert_eq!(last.end, FeedPageEnd::CaughtUp);
        assert_eq!(last.position, through);
        assert_eq!(last.changes.iter().map(|change| change.source_seq).collect::<Vec<_>>(), vec![2]);
        assert!(source.read_log.lock().is_empty());
        assert_eq!(*source.replay_log.lock(), vec![(range.clone(), 1, Some(3)), (range, 2, Some(3))]);

        let watch = feed.read_page(&selection, Some(&last.position), 1).await.unwrap();
        assert_eq!(watch.changes.iter().map(|change| change.source_seq).collect::<Vec<_>>(), vec![3]);
    }

    #[tokio::test]
    async fn a_read_cut_by_its_limit_reports_more_and_the_read_that_drains_reports_caught_up() {
        let client_interval = interval(b"\x00", None);
        let only = range_id(b"\x00", None, 1);
        let mut range = MockRange::new(
            1,
            vec![advance(b"\x10", 1, 1, 1), advance(b"\x20", 2, 1, 2), advance(b"\x30", 3, 1, 3)],
        );
        range.complete_through_us = Some(40);
        let src = Arc::new(MockSource::new(vec![range_ref(&only, 1)], BTreeMap::from([(only.clone(), range)])));
        let feed = PoolFeed::new(src);

        let cut = feed.read_page(std::slice::from_ref(&client_interval), None, 2).await.unwrap();
        assert_eq!(cut.end, FeedPageEnd::More);
        assert_eq!(cut.changes.iter().map(|c| c.source_seq).collect::<Vec<_>>(), vec![1, 2]);
        assert_eq!(cut.position.cursors, vec![cursor(&only, 3)]);
        assert_eq!(cut.horizons, FeedHorizons::from([(only.clone(), OwnerWord::new(None))]));

        let rest = feed.read_page(std::slice::from_ref(&client_interval), Some(&cut.position), 10).await.unwrap();
        assert_eq!(rest.end, FeedPageEnd::CaughtUp);
        assert_eq!(rest.changes.iter().map(|c| c.source_seq).collect::<Vec<_>>(), vec![3]);
        assert_eq!(rest.position.cursors, vec![cursor(&only, 4)]);
        assert_eq!(rest.horizons, FeedHorizons::from([(only, OwnerWord::new(Some(40)))]));
    }

    #[tokio::test]
    async fn a_disjoint_selection_has_independent_range_horizons() {
        let left = range_id(b"a", Some(b"b"), 3);
        let gap = range_id(b"b", Some(b"c"), 3);
        let right = range_id(b"c", Some(b"d"), 4);
        let mut fast = MockRange::new(1, Vec::new());
        fast.complete_through_us = Some(120);
        let slow = MockRange::new(1, Vec::new());
        let source = Arc::new(MockSource::new(
            vec![range_ref(&left, 1), range_ref(&gap, 1), range_ref(&right, 1)],
            BTreeMap::from([(left.clone(), fast), (right.clone(), slow)]),
        ));
        let feed = PoolFeed::new(source.clone());
        let wider = FeedPosition::new(vec![cursor(&left, 1), cursor(&gap, 1), cursor(&right, 1)]);
        let page = feed.read_page(&[left.interval.clone(), right.interval.clone()], Some(&wider), 3).await.unwrap();
        assert_eq!(page.horizons, FeedHorizons::from([(left.clone(), OwnerWord::new(Some(120))), (right.clone(), OwnerWord::new(None))]));
        assert_eq!(*source.read_log.lock(), vec![(left, 1), (right, 1)]);
    }

    #[tokio::test]
    async fn a_subscription_delivers_a_watermark_without_any_change() {
        let shard = range_id(b"a", Some(b"b"), 1);
        let mut range = MockRange::new(1, Vec::new());
        range.complete_through_us = Some(40);
        let source = Arc::new(MockSource::new(vec![range_ref(&shard, 1)], BTreeMap::from([(shard.clone(), range)])));
        let sub = FeedSubscription::new(
            Arc::new(PoolFeed::new(source)),
            vec![shard.interval.clone()],
            None,
            SubscriptionConfig::default(),
        );
        let end = tokio::time::timeout(Duration::from_secs(5), sub.run(CancellationToken::new(), |page| {
            assert!(page.changes.is_empty());
            assert_eq!(page.horizons, FeedHorizons::from([(shard.clone(), OwnerWord::new(Some(40)))]));
            async { false }
        })).await.unwrap();
        assert_eq!(end, FeedEnd::Cancelled);
    }
}
