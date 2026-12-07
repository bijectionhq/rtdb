//! The stage-1 topology of one database (SHARD-v1 §8, §9, V8): giving places to a new shard, and the receiving side's
//! takeover of the giver's tail.
//!
//! Every move is a [`Handoff`]: home's global `Place` record at version `v`, after which the giver answers `Moved` for
//! the moved places (their versions above `v` become holes), then, once the giver is complete through `v`, the
//! receiver's `Adopted` record, keyed by `v`. In stage 1 `Adopted` names a range of home's log and copies no byte: the
//! receiver reads the giver's frames there where they lie ([`StreamTail`]).
//!
//! A merge runs the same steps the other way (§8): [`give_back`] appends `Place{R_B -> H}`, [`take_back`] has H adopt
//! B's tail and re-admit B's live files as its own in a catalog-only `Publish`, and [`retire`] ends B and drops it from
//! the root of roots.
//!
//! A dead shard writer is failed over with home's unilateral `Place` of its places to itself under the next epoch
//! ([`fail_over`], through [`Home::fence`]), and its successor runs on the node the pool ring ranks first for it.
//!
//! At N = 1 nothing here runs: no `Place` and no `Adopted` is written.

use std::sync::Arc;

use logkeeper_contract::Lsn;
use rtdb_format::log_record::shard::{AdoptedTail, PlaceRange, ShardId};
use rtdb_fold_persisted::{meta::{PlacedRange, ShardPlacement}, pages::ShardRoot};
use rtdb_log::frame_header::FrameStream;
use rtdb_tx::transact::TransactState;
use rtdb_value::{error::{Anomaly, AnomalyCategory, Result}, coord::Version};

use super::{Bound, CommittedFrame, GlobalRecord, Home, MemoryHomeLog, SHARD_TAIL_BELOW_HEAD, ShardFlush, ShardWriter};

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
    receiver.apply_tail(&unapplied, globals, handoff.place, &handoff.places).await?;
    receiver.zero_census_moments()?;
    receiver.append_adopted(handoff.place, handoff.giver, None, reference(&frames, handoff.place_lsn)).await
}

/// Gives every place `giver` owns back to `receiver` under the receiver's epoch (SHARD-v1 §8 step 1): home appends
/// the global `Place{R_B -> H}` at v, and both writers, idle while borrowed here, apply it at once, so from v the giver
/// answers `Moved` for R_B and the receiver serves it. Home never merges into another shard.
pub async fn give_back(home: &Arc<Home>, giver: &mut ShardWriter, receiver: &mut ShardWriter) -> Result<Handoff> {
    if giver.shard() == ShardId::HOME || giver.shard() == receiver.shard() {
        return Err(invalid("Home never merges into another shard, and no shard merges into itself"));
    }
    giver.catch_up().await?;
    let places: Vec<PlaceRange> = giver.places().iter().map(place_range).collect();
    if places.is_empty() {
        return Err(invalid("A merging shard owns some place"));
    }
    // Home's epoch is its writer epoch, which the placement map never holds.
    let epoch = if receiver.shard() == ShardId::HOME { home.home_epoch().0 } else { receiver.epoch() };
    let Bound { lsn, through, .. } = home.place(places.clone(), receiver.shard(), epoch).await?;
    giver.catch_up().await?;
    receiver.catch_up().await?;
    Ok(Handoff { giver: giver.shard(), receiver: receiver.shard(), places, epoch, place: through, place_lsn: lsn })
}

/// The receiving side of a merge (SHARD-v1 §8 steps 2 and 3): once the giver is complete through the `Place`, the
/// receiver takes over the giver's frames above the giver's root through the `Place`, appends `Adopted` naming them and
/// `giver_root`, the giver's newest root as the root of roots lists it, and re-admits every live file of the giver's
/// catalog as its own at the `Adopted`'s version, with `producer` its own and `first` unchanged.
///
/// A tail transaction at or below the receiver's head is refused [`SHARD_TAIL_BELOW_HEAD`] with nothing applied: the
/// giver flushes it into its catalog first, so the tail is empty and the files carry it. Each step is idempotent, so a
/// refused or interrupted call is made again.
pub async fn take_back(
    home: &Home, log: &dyn StreamTail, handoff: &Handoff, giver: &ShardWriter, receiver: &mut ShardWriter,
    giver_root: Option<&ShardRoot>,
) -> Result<Option<Bound>> {
    if receiver.shard() != handoff.receiver || giver.shard() != handoff.giver {
        return Err(invalid("Only the shards a Place names merge by it"));
    }
    if !home.complete_through(handoff.giver, handoff.place) {
        return Err(Anomaly::new(AnomalyCategory::Busy, GIVER_INCOMPLETE,
            "The giver holds a version below the Place it has not written; merge once it is complete"));
    }
    if receiver.adopted(handoff.place) {
        return Ok(None);
    }
    let frames = log.tail(handoff.giver, giver.head().catalog.frontier(), handoff.place).await?;
    let before = receiver.head().meta.census_fold().clone();
    receiver.apply_tail(&frames, Vec::new(), handoff.place, &handoff.places).await?;
    let root = giver_root.map(|root| root.root.digest);
    let adopted = receiver.append_adopted(handoff.place, handoff.giver, root, reference(&frames, handoff.place_lsn)).await?;
    let at = adopted.as_ref().map_or(handoff.place, |bound| bound.through);
    let mut merged_census = before;
    merged_census.readmit(giver.head().meta.census_fold())?;
    receiver.readmit_with_census(at, giver.head(), merged_census).await?;
    Ok(adopted)
}

/// Ends `giver` once it has merged and owns no place (SHARD-v1 §8 steps 4 and 5), and drops its entry from the root of
/// roots that `roots`, home's writer, keeps in its catalog. Returns the ended shard's state for disposal; in stage 1
/// its frames stay in home's log.
pub fn retire(giver: ShardWriter, roots: &mut ShardWriter) -> Result<TransactState> {
    if roots.shard() != ShardId::HOME {
        return Err(invalid("Home's catalog holds the root of roots"));
    }
    if giver.shard() == ShardId::HOME || !giver.places().is_empty() {
        return Err(invalid("A shard other than home ends once it owns no place"));
    }
    let shard = giver.shard();
    let dropped = {
        let catalog = &roots.head().catalog;
        catalog.shard_roots().iter().any(|root| root.shard == shard).then(|| {
            catalog.with_shard_roots(catalog.shard_roots().iter().filter(|root| root.shard != shard).cloned().collect())
        })
    };
    if let Some(catalog) = dropped {
        roots.rebase_catalog(catalog?)?;
    }
    Ok(giver.end())
}

/// A shard merged into home.
pub struct Merged {
    pub handoff: Handoff,
    /// Where home's `Adopted` landed.
    pub adopted: Option<Bound>,
    /// The ended shard's state.
    pub ended: TransactState,
}

/// Merges `giver` into home, whose writer is `home_writer` (SHARD-v1 §8): [`give_back`], [`take_back`], flushing the
/// giver through the `Place` with `flush` first where home's head is past its tail, then [`retire`]. `giver_root` is
/// the giver's newest root as the root of roots lists it.
pub async fn merge_into_home(
    home: &Arc<Home>, log: &dyn StreamTail, flush: &dyn ShardFlush, mut giver: ShardWriter, home_writer: &mut ShardWriter,
    giver_root: Option<ShardRoot>,
) -> Result<Merged> {
    let handoff = give_back(home, &mut giver, home_writer).await?;
    let adopted = match take_back(home, log, &handoff, &giver, home_writer, giver_root.as_ref()).await {
        Err(error) if error.code == SHARD_TAIL_BELOW_HEAD => {
            let root = flush.flush(&mut giver, handoff.place).await?;
            take_back(home, log, &handoff, &giver, home_writer, Some(&root)).await?
        }
        adopted => adopted?,
    };
    let ended = retire(giver, home_writer)?;
    Ok(Merged { handoff, adopted, ended })
}

/// The node of `nodes`, the pool ring, that runs `shard`'s successor writer after a failover (SHARD-v1 §9, stage 1):
/// the first by rendezvous rank of `database ‖ shard` other than `failed`, so every node that reads the same ring
/// chooses the same one, whatever order it lists the ring in. `None` when no other node is on the ring.
const SHARD_FAILOVER_DOMAIN: &[u8] = b"rtdb.writer.shard-failover.v1\0";

pub fn successor_node<'a>(database: uuid::Uuid, shard: ShardId, nodes: &'a [String], failed: &str) -> Option<&'a String> {
    let key = format!("{database}/{}", shard.0);
    rtdb_value::rendezvous::rank(SHARD_FAILOVER_DOMAIN, &key, nodes, |node| node.as_str()).into_iter().find(|node| node.as_str() != failed)
}

/// A shard writer failed over: its new epoch, and the node its successor runs on.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FailedOver {
    pub shard: ShardId,
    pub epoch: u64,
    pub node: Option<String>,
}

/// Fails over `shard`, whose writer on `failed` died (SHARD-v1 §9, stage 1): home appends the unilateral
/// `Place{places -> (shard, epoch + 1)}` that fences the old epoch ([`Home::fence`], V9), whose unwritten versions are
/// holes from then on, and the successor's node is chosen on the ring ([`successor_node`]). The successor opens a
/// [`ShardWriter`] under the new epoch, which takes over the shard's committed frames from home.
pub async fn fail_over(home: &Arc<Home>, database: uuid::Uuid, shard: ShardId, nodes: &[String], failed: &str) -> Result<FailedOver> {
    let epoch = home.fence(shard).await?;
    Ok(FailedOver { shard, epoch, node: successor_node(database, shard, nodes, failed).cloned() })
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

/// The record's form of a placement map range.
pub(super) fn place_range(range: &PlacedRange) -> PlaceRange {
    match *range {
        PlacedRange::Home => PlaceRange::Home,
        PlacedRange::Prefixes { start, end } => PlaceRange::Prefixes { start: start.to_be_bytes(), end: end.map(u32::to_be_bytes) },
    }
}
