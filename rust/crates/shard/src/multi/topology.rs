//! The topology of one database (SHARD-v1 §8, §9, V8, SHARD-v2 §2): giving places to a new shard, and handing places back.
//!
//! Every move is a [`Handoff`]: home's global `Place` record at version `v`, after which the giver answers `Moved` for
//! the moved places (their versions above `v` become holes), then, once the giver is complete through `v`, the
//! receiver's `Adopted` record, keyed by `v`. Every shard owns its own Logkeeper database, so the receiver's `Adopted`
//! carries the giver's tail above its root copied, at most `U` bytes ([`crate::adopt_own`], [`crate::merge_own_into_home`]).
//!
//! A merge runs the same steps the other way (§8): [`give_back`] appends `Place{R_B -> H}`, home's writer adopts B's
//! tail and re-admits B's live files as its own in a catalog-only `Publish` ([`crate::merge_own_into_home`]), and
//! [`retire`] ends B and drops it from the root of roots.
//!
//! A dead shard writer is failed over by its own database's takeover and home's fence of its epoch
//! ([`crate::fail_over_own`]), and its successor runs on the node the pool ring ranks first for it.
//!
//! At N = 1 nothing here runs: no `Place` and no `Adopted` is written.

pub(crate) mod handoff;
pub(crate) mod park;

use std::sync::Arc;

use rtdb_format::log_record::shard::{PlaceRange, ShardId};
use rtdb_fold_persisted::history::{PlacedRange, ShardPlacement};
use rtdb_history::frame_header::FrameStream;
use rtdb_tx::transact::TransactState;
use rtdb_value::{error::{Anomaly, Result}, coord::Version};

use crate::{Bound, CommittedFrame, GlobalRecord, Home, MemoryHomeLog, ShardWriter};

/// The code of the refusal of a move the placement map does not allow: places the giver does not own, `Home`, or a
/// split to a shard a `Place` already named.
pub const TOPOLOGY_INVALID: &str = "rtdb.shard/topology-invalid";

/// The code of the refusal to adopt while the giver still holds a version at or below the `Place` that it has neither
/// written nor released (V5). The caller adopts again once it has.
pub const GIVER_INCOMPLETE: &str = "rtdb.shard/giver-incomplete";

pub(crate) fn invalid(message: &str) -> Anomaly { Anomaly::from_code(crate::errors::TOPOLOGY_INVALID, message.to_owned()) }

/// Reads one stream's committed frames from a log that holds it: home's log holds home's stream alone, and a shard's own
/// database holds that shard's (SHARD-v2 §2).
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
            if stream_shard(frame.coordinates.stream) != Some(shard) {
                continue;
            }
            let version = frame.version(lsn)?;
            if after < version && version <= through {
                tail.push(CommittedFrame { version, lsn, record: frame.record, sections: frame.sections });
            }
        }
        Ok(tail)
    }
}

/// The shard a frame's stream names.
pub fn stream_shard(stream: FrameStream) -> Option<ShardId> {
    match stream {
        FrameStream::Home => Some(ShardId::HOME),
        FrameStream::Shard { shard, .. } => Some(ShardId(shard.get())),
        FrameStream::Control => None,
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
}

/// The handoff of the split of `places` from `giver` to `receiver` that `placement` already holds, `None` before it ran:
/// what a repeated split, asked again after a lost reply, answers instead of a second `Place`.
pub fn appended_split(placement: &ShardPlacement, giver: ShardId, receiver: ShardId, places: &[PlaceRange]) -> Option<Handoff> {
    let named: Vec<PlacedRange> = places.iter().map(PlacedRange::from).collect();
    let epoch = 1;
    placement.changes(0, placement.version()).into_iter()
        .find(|change| change.to.shard == receiver && change.to.epoch == Some(epoch))
        .filter(|change| change.places == named && change.from.len() == 1 && change.from.contains(&giver))
        .map(|change| Handoff { giver, receiver, places: places.to_vec(), epoch, place: Version(change.version) })
}

/// The version of the `Place` that gave every place of `shard` back to home, once `placement` shows it merged (it owns no
/// place and its stream no longer lives in a database of its own); `None` while it holds a place, and for a shard no
/// `Place` ever gave places away.
pub fn merged_at(placement: &ShardPlacement, shard: ShardId) -> Option<Version> {
    if shard == ShardId::HOME || placement.epoch(shard).is_none() || !placement.ranges_of(shard).is_empty() {
        return None;
    }
    placement.changes(0, placement.version()).into_iter().rev()
        .find(|change| change.to.shard == ShardId::HOME && change.from.contains(&shard))
        .map(|change| Version(change.version))
}

/// The state a receiver split off a giver starts from (SHARD-v1 §9 step 6, SHARD-v2 §2): the giver's `base` head, its files
/// taken over by reference under the receiver's catalog id `catalog` with no copy, the receiver's `places` as its own, no
/// listed shard roots, and the census of the moved places alone. The in-process split and the seated node's adoption build
/// the receiver's base through this one function.
pub(crate) fn split_receiver_base(
    base: &rtdb_fold_persisted::head::HeadState, catalog: rtdb_value::coord::SpaceId, places: Vec<PlaceRange>,
) -> Result<rtdb_fold_persisted::head::HeadState> {
    let ranges = places.iter().map(PlacedRange::from).collect::<Vec<_>>();
    let base = base.census_for_split_receiver(|cell| ranges.iter().any(|range| range.holds(cell)))?;
    let catalog = base.catalog().with_catalog_id(catalog).with_places(Some(places))?.with_shard_roots(Vec::new())?;
    // The receiver holds no staged publication of its giver's: its parts reach it by the range-filtered handoff, those whose
    // cells moved and no others (SHARD-v2 R37, R57 §7).
    let meta = Arc::new(base.meta.without_staging());
    Ok(base.with_catalog(Arc::new(catalog)).with_meta(meta))
}

/// Splits `places`, which `giver` owns, off to the new shard `receiver` under its first epoch (SHARD-v1 §9 steps 3 and
/// 4): home appends the global `Place`, and `giver`, which is idle while borrowed here, applies it at once, so from the
/// `Place`'s version on it answers `Moved` for the moved places and their versions above it are holes.
///
/// `Home` never moves, and a split gives places only to a shard no `Place` has named.
pub async fn split(home: &Arc<Home>, giver: &mut ShardWriter, receiver: ShardId, places: Vec<PlaceRange>) -> Result<Handoff> {
    split_seated(home, giver, receiver, places, None).await
}

/// [`split`] for a receiver whose writer runs on `seat`: the `Place` records the node in the same record (SHARD-v2 R4).
pub async fn split_seated(
    home: &Arc<Home>, giver: &mut ShardWriter, receiver: ShardId, places: Vec<PlaceRange>, seat: Option<String>,
) -> Result<Handoff> {
    let placement = home.placement();
    if receiver == ShardId::HOME || placement.epoch(receiver).is_some() {
        return Err(invalid("A split gives places to a new shard"));
    }
    require_split_interval(&placement, &places, giver.applied_through())?;
    if places.is_empty() || !places.iter().all(|range| owns(&placement, giver.shard(), range)) {
        return Err(invalid("A split gives only cell ranges its giver owns"));
    }
    let epoch = 1;
    let Bound { through, .. } = match seat {
        Some(seat) => home.place_seated(places.clone(), receiver, epoch, seat).await?,
        None => home.place(places.clone(), receiver, epoch).await?,
    };
    giver.catch_up().await?;
    // In the same handoff (SHARD-v2 R59): the giver keeps the places it did not give, and so its blocks, but the headroom it holds goes
    // back to the parent, so the receiver finds it free to borrow and a refusal at the receiver means the database as a whole reached
    // its bound. The giver alone may give its headroom back (U is spent in memory), so it states what it holds and folds it by a
    // system `Xact` before the handoff returns and the receiver serves; its next admission borrows again.
    giver.fold_own_headroom().await?;
    Ok(Handoff { giver: giver.shard(), receiver, places, epoch, place: through })
}

/// Gives every place `giver` owns back to `receiver` under the receiver's epoch (SHARD-v1 §8 step 1): home appends
/// the global `Place{R_B -> H}` at v, and both writers, idle while borrowed here, apply it at once, so from v the giver
/// answers `Moved` for R_B and the receiver serves it. Home never merges into another shard.
pub async fn give_back(home: &Arc<Home>, giver: &mut ShardWriter, receiver: &mut ShardWriter) -> Result<Handoff> {
    if giver.shard() == ShardId::HOME || giver.shard() == receiver.shard() {
        return Err(invalid("Home never merges into another shard, and no shard merges into itself"));
    }
    giver.catch_up().await?;
    // The bounds the giver holds blocks of, read while it still owns its places (SHARD-v2 R59): the handoff folds them below.
    let bounds = giver.own_bounds().await?;
    let places: Vec<PlaceRange> = giver.places().iter().map(place_range).collect();
    if places.is_empty() {
        return Err(invalid("A merging shard owns some place"));
    }
    // Home's epoch is its writer epoch, which the placement map never holds.
    let epoch = if receiver.shard() == ShardId::HOME { home.home_epoch().0 } else { receiver.epoch() };
    let Bound { through, .. } = home.place(places.clone(), receiver.shard(), epoch).await?;
    giver.catch_up().await?;
    receiver.catch_up().await?;
    // In the same handoff (SHARD-v2 R59): the giver owns nothing from the `Place` on, so it spends nothing more, and the receiver folds
    // the giver's blocks into its own by a system `Xact`. What the giver spent is the receiver's, its headroom goes back to the parent,
    // and no block stays listed for the shard the merge ends.
    receiver.fold_blocks_of(giver.shard(), bounds).await?;
    giver.catch_up().await?;
    Ok(Handoff { giver: giver.shard(), receiver: receiver.shard(), places, epoch, place: through })
}

/// Ends `giver` once it has merged and owns no place (SHARD-v1 §8 steps 4 and 5), and drops its entry from the root of
/// roots that `roots`, home's writer, keeps in its catalog. Returns the ended shard's state for disposal.
pub fn retire(giver: ShardWriter, roots: &mut ShardWriter) -> Result<TransactState> {
    if roots.shard() != ShardId::HOME {
        return Err(invalid("Home's catalog holds the root of roots"));
    }
    if giver.shard() == ShardId::HOME || !giver.places().is_empty() {
        return Err(invalid("A shard other than home ends once it owns no place"));
    }
    let shard = giver.shard();
    drop_shard_root(roots, shard)?;
    Ok(giver.end())
}

/// Drops `shard`'s entry from the root of roots that `roots`, home's writer, keeps in its catalog; nothing where it holds
/// none, so it is safe to repeat.
pub(crate) fn drop_shard_root(roots: &mut ShardWriter, shard: ShardId) -> Result<()> {
    let dropped = {
        let catalog = roots.head().catalog();
        catalog.shard_roots().iter().any(|root| root.shard == shard).then(|| {
            catalog.with_shard_roots(catalog.shard_roots().iter().filter(|root| root.shard != shard).cloned().collect())
        })
    };
    if let Some(catalog) = dropped {
        roots.rebase_catalog(catalog?)?;
    }
    Ok(())
}

/// A shard merged into home.
pub struct Merged {
    pub handoff: Handoff,
    /// Where home's `Adopted` landed.
    pub adopted: Option<Bound>,
    /// The ended shard's state.
    pub ended: TransactState,
}

/// The node of `candidates`, the pool's live data-plane nodes ([`crate::SeatCandidates`]), that runs `shard`'s successor
/// writer after a failover (SHARD-v2 §7): the first by rendezvous rank of `database ‖ shard ‖ seat_epoch` other than
/// `failed`, so every driver that reads the same candidates and the same epoch chooses the same one, whatever order it
/// lists them in, and a retry converges on it. The seat-epoch fence still decides which driver's act wins. `None` when no
/// candidate other than `failed` is live, and the caller then fails nothing over.
const SHARD_FAILOVER_DOMAIN: &[u8] = b"rtdb.writer.shard-failover.v1\0";

pub fn successor_node<'a>(
    database: uuid::Uuid, shard: ShardId, seat_epoch: u64, candidates: &'a [String], failed: &str,
) -> Option<&'a String> {
    let key = format!("{database}/{}/{seat_epoch}", shard.0);
    rtdb_value::rendezvous::rank(SHARD_FAILOVER_DOMAIN, &key, candidates, |node| node.as_str()).into_iter().find(|node| node.as_str() != failed)
}

/// A shard writer failed over: its new epoch, and the node its successor runs on.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FailedOver {
    pub shard: ShardId,
    pub epoch: u64,
    pub node: Option<String>,
}

/// Home's global records in `(after, through]`: the frames of its stream that gate the grants of other shards (V6).
pub(crate) async fn global_records(log: &dyn StreamTail, after: Version, through: Version) -> Result<Vec<GlobalRecord>> {
    let mut globals = Vec::new();
    for frame in log.tail(ShardId::HOME, after, through).await? {
        if super::home::ships_to_shards(&frame.record, &frame.sections) {
            globals.push(GlobalRecord { version: frame.version, record: frame.record, sections: frame.sections });
        }
    }
    Ok(globals)
}

/// The fewest versions between two splits that touch the same cells (SHARD-v2 R57 §7). A guessed figure (marked: tune with the
/// first split benchmark); the placement map itself has no cap on the slices of a place.
pub const MIN_SPLIT_INTERVAL: u64 = 1024;

/// Refuses [`SPLIT_TOO_SOON`](crate::errors::SPLIT_TOO_SOON) a split of cells that a `Place` moved less than
/// [`MIN_SPLIT_INTERVAL`] versions below `now`: the split planner's gate (SHARD-v2 R57 §7), applied before the `Place` is
/// appended, never by the fold, so a replay refuses no `Place` that already folded.
pub(crate) fn require_split_interval(placement: &ShardPlacement, places: &[PlaceRange], now: Version) -> Result<()> {
    let named: Vec<PlacedRange> = places.iter().map(PlacedRange::from).collect();
    let recent = placement.changes(placement.version().min(now.0).saturating_sub(MIN_SPLIT_INTERVAL), placement.version()).into_iter()
        .any(|change| now.0.saturating_sub(change.version) < MIN_SPLIT_INTERVAL
            && change.places.iter().any(|moved| named.iter().any(|range| moved.overlaps(range))));
    if recent {
        return Err(Anomaly::from_code(crate::errors::SPLIT_TOO_SOON, "These cells were split off too recently to be split again"));
    }
    Ok(())
}

/// Whether every cell of `range` belongs to `shard` by `placement`: inside one of its ranges, joined, or, for home, inside no
/// other shard's range. `Home` never moves, and an empty range is no one's.
pub(crate) fn owns(placement: &ShardPlacement, shard: ShardId, range: &PlaceRange) -> bool {
    let named = PlacedRange::from(range);
    let Some(cells) = named.cells() else { return false };
    if shard == ShardId::HOME {
        placement.shards().all(|other| !placement.ranges_of(other).iter().any(|owned| owned.overlaps(&named)))
    } else {
        PlacedRange::coalesced(&placement.ranges_of(shard)).iter().any(|owned| owned.cells().is_some_and(|owned| owned.covers(&cells)))
    }
}

/// The record's form of a placement map range.
pub(crate) fn place_range(range: &PlacedRange) -> PlaceRange {
    match *range {
        PlacedRange::Home => PlaceRange::Home,
        PlacedRange::Prefixes { start, end } => PlaceRange::Prefixes { start: start.to_be_bytes(), end: end.map(u32::to_be_bytes) },
        PlacedRange::Cells { start, end } => PlaceRange::Cells { start: start.to_be_bytes(), end: end.map(u64::to_be_bytes) },
    }
}
