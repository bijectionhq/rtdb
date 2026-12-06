//! The stage-1 topology of one database (SHARD-v1 §8, §9, V8): giving places to a new shard, and the receiving side's
//! takeover of the giver's tail.
//!
//! Every move is a [`Handoff`]: home's global `Place` record at version `v`, after which the giver answers `Moved` for
//! the moved places (their versions above `v` become holes), then, once the giver is complete through `v`, the
//! receiver's `Adopted` record, keyed by `v`. In stage 1 `Adopted` names a range of home's log and copies no byte: the
//! receiver reads the giver's frames there where they lie ([`StreamTail`]).
//!
//! At N = 1 nothing here runs: no `Place` and no `Adopted` is written.

use std::sync::Arc;

use logkeeper_contract::Lsn;
use rtdb_format::log_record::shard::{AdoptedTail, PlaceRange, ShardId};
use rtdb_fold_persisted::meta::{PlacedRange, ShardPlacement};
use rtdb_log::frame_header::FrameStream;
use rtdb_value::{error::{Anomaly, AnomalyCategory, Result}, position::Version};

use super::{Bound, CommittedFrame, GlobalRecord, Home, MemoryHomeLog, ShardWriter};

/// The code of the refusal of a move the placement map does not allow: places the giver does not own, `Home`, or a
/// split to a shard a `Place` already named.
pub const TOPOLOGY_INVALID: &str = "rtdb.shard/topology-invalid";

/// The code of the refusal to adopt while the giver still holds a version at or below the `Place` that it has neither
/// written nor released (V5). The caller adopts again once it has.
pub const GIVER_INCOMPLETE: &str = "rtdb.shard/giver-incomplete";

/// The top of the four-byte prefix space, the exclusive end of a range that reaches it.
const TOP: u64 = 1 << 32;

fn invalid(message: &str) -> Anomaly { Anomaly::incorrect(TOPOLOGY_INVALID, message.to_owned()) }

/// Reads one stream's committed frames from home's log, where they lie (SHARD-v1 §4, stage-1 tailing).
#[async_trait::async_trait]
pub trait StreamTail: Send + Sync {
    /// `shard`'s committed frames whose versions lie in `(after, through]`, in version order, at their log positions.
    async fn tail(&self, shard: ShardId, after: Version, through: Version) -> Result<Vec<CommittedFrame>>;
}

#[async_trait::async_trait]
impl StreamTail for MemoryHomeLog {
    async fn tail(&self, shard: ShardId, after: Version, through: Version) -> Result<Vec<CommittedFrame>> {
        let mut tail = Vec::new();
        for (lsn, frame) in self.frames() {
            if stream_shard(frame.coordinates.stream) != shard {
                continue;
            }
            let version = frame.version(lsn)?;
            if after < version && version <= through {
                tail.push(CommittedFrame { version, lsn, record: frame.record });
            }
        }
        Ok(tail)
    }
}

/// The shard a frame's stream names.
pub fn stream_shard(stream: FrameStream) -> ShardId {
    match stream {
        FrameStream::Home => ShardId::HOME,
        FrameStream::Shard { shard, .. } => ShardId(shard.get()),
    }
}

/// One move of places between shards (V8): from the `Place` at `place`, `places` belong to `receiver` under `epoch`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Handoff {
    pub giver: ShardId,
    pub receiver: ShardId,
    pub places: Vec<PlaceRange>,
    pub epoch: u64,
    /// The version of the `Place`.
    pub place: Version,
    /// The log position of the `Place` in home's log, which the adopted tail's reference spans.
    pub place_lsn: Lsn,
}

/// Splits `places`, which `giver` owns, off to the new shard `receiver` under its first epoch (SHARD-v1 §9 steps 3 and
/// 4): home appends the global `Place`, and `giver`, which is idle while borrowed here, applies it at once, so from the
/// `Place`'s version on it answers `Moved` for the moved places and their versions above it are holes.
///
/// `Home` never moves, and a split gives places only to a shard no `Place` has named.
pub async fn split(home: &Arc<Home>, giver: &mut ShardWriter, receiver: ShardId, places: Vec<PlaceRange>) -> Result<Handoff> {
    let placement = home.placement();
    if receiver == ShardId::HOME || placement.epoch(receiver).is_some() {
        return Err(invalid("A split gives places to a new shard"));
    }
    if places.is_empty() || !places.iter().all(|range| owns(&placement, giver.shard(), range)) {
        return Err(invalid("A split gives only prefix ranges its giver owns"));
    }
    let epoch = 1;
    let Bound { lsn, through, .. } = home.place(places.clone(), receiver, epoch).await?;
    giver.catch_up().await?;
    Ok(Handoff { giver: giver.shard(), receiver, places, epoch, place: through, place_lsn: lsn })
}

/// The receiving side of a split (SHARD-v1 §9 steps 2 and 5): once the giver is complete through the `Place`, the
/// receiver takes over the giver's frames above `frontier` through the `Place`, with home's global records over the
/// same versions, and appends `Adopted` naming that range of home's log. Its state for the moved places then equals
/// the giver's at the `Place` (V8).
///
/// `receiver` is built with [`ShardWriter::new`] over the giver's state at its newest root, whose version frontier is
/// `frontier`, so it applies the tail before anything home forwards it. `Adopted` is idempotent, keyed by the `Place`'s
/// version: a receiver that adopted it already appends nothing and answers `None`.
pub async fn adopt(
    home: &Home, log: &dyn StreamTail, handoff: &Handoff, receiver: &mut ShardWriter, frontier: Version,
) -> Result<Option<Bound>> {
    if receiver.shard() != handoff.receiver {
        return Err(invalid("Only the shard a Place gave places to adopts its tail"));
    }
    if receiver.adopted(handoff.place) {
        return Ok(None);
    }
    if !home.complete_through(handoff.giver, handoff.place) {
        return Err(Anomaly::new(AnomalyCategory::Busy, GIVER_INCOMPLETE,
            "The giver holds a version below the Place it has not written; adopt once it is complete"));
    }
    let frames = log.tail(handoff.giver, frontier, handoff.place).await?;
    let applied = receiver.applied_through();
    let unapplied: Vec<CommittedFrame> = frames.iter().filter(|frame| frame.version > applied).cloned().collect();
    let globals = if handoff.giver == ShardId::HOME {
        // Home's own tail holds its global records.
        Vec::new()
    } else {
        global_records(log, frontier.max(applied), handoff.place).await?
    };
    receiver.apply_tail(&unapplied, globals, handoff.place)?;
    receiver.append_adopted(handoff.place, handoff.giver, None, reference(&frames, handoff.place_lsn)).await
}

/// Home's global records in `(after, through]`: the frames of its stream that gate the grants of other shards (V6).
pub(super) async fn global_records(log: &dyn StreamTail, after: Version, through: Version) -> Result<Vec<GlobalRecord>> {
    let mut globals = Vec::new();
    for frame in log.tail(ShardId::HOME, after, through).await? {
        // A record that cannot be classified without its settled effects is taken as a global one, as home takes it.
        if rtdb_tx::log_entry::gates_shard_grants(&frame.record, None).unwrap_or(true) {
            globals.push(GlobalRecord { version: frame.version, record: frame.record });
        }
    }
    Ok(globals)
}

/// The stage-1 reference to an adopted tail: the range of home's log that holds the `Place` and every frame of the
/// giver's tail. Home's log carries the streams in arrival order, so a frame of the giver at a version below the
/// `Place` may lie after it; completeness through the `Place` puts every one in the log before the reference is taken.
pub(super) fn reference(frames: &[CommittedFrame], place: Lsn) -> AdoptedTail {
    let first = frames.iter().map(|frame| frame.lsn.0).min().map_or(place.0, |first| first.min(place.0));
    let last = frames.iter().map(|frame| frame.lsn.0).max().map_or(place.0, |last| last.max(place.0));
    AdoptedTail::Reference { first, last }
}

/// Whether every prefix of `range` belongs to `shard` by `placement`: inside one of its ranges, or, for home, inside
/// no other shard's range. `Home` never moves.
fn owns(placement: &ShardPlacement, shard: ShardId, range: &PlaceRange) -> bool {
    let PlacedRange::Prefixes { start, end } = PlacedRange::from(range) else { return false };
    let end = end.map_or(TOP, u64::from);
    if u64::from(start) >= end {
        return false;
    }
    let overlaps = |owned: &PlacedRange| matches!(*owned,
        PlacedRange::Prefixes { start: first, end: last } if u64::from(first) < end && u64::from(start) < last.map_or(TOP, u64::from));
    if shard == ShardId::HOME {
        placement.shards().all(|other| !placement.ranges_of(other).iter().any(|owned| overlaps(owned)))
    } else {
        placement.ranges_of(shard).iter().any(|owned| matches!(*owned,
            PlacedRange::Prefixes { start: first, end: last } if first <= start && end <= last.map_or(TOP, u64::from)))
    }
}

