//! The versioned placement map of a database of more than one shard (SHARD-v1 §1, V3, V9): the shard that owns each
//! place, and each shard's current epoch.
//! Only a reserved `Place` changes the topology. The register also carries the ordering authority's reservation journal,
//! which a database of one shard can hold without a placement.
//!
//! Stage 2 (SHARD-v1 §9 "Moving a shard to stage 2", V7) adds three of home's global records to it: `Prepare`, the
//! database home is about to create for a shard; `Stream`, the database whose log holds a shard's versions above the
//! record's; and the `Mark` (SHARD-v2 §3), whose lease is the bound below which home grants versions and times to a
//! shard that writes its own log, and whose last grants the map folds so that a home root checkpoint carries the full
//! vector. A database that never moved a shard to stage 2 folds none of them, and encodes no byte of them.

use std::{collections::{BTreeMap, BTreeSet}, num::NonZeroU32, sync::Arc};

use prost::Message;
use rtdb_format::log_record::shard::{FlushedGiver, LastGrant, MarkIssued, PlaceRange, ReservationEvent, ShardId, ShardRecord};
use rtdb_value::schema::{Framed, Schema, SchemaId};
use rtdb_history::{Entry, Section};
use rtdb_value::{coord::Version, cell::{Cell, CellMask, CellRange}, error::{Anomaly, Result}, id::Place, timestamp::Timestamp, unit_digest::UnitAnchorKey};
use serde::{Deserialize, Serialize};

use crate::{proto, schemas::{
    PLACEMENT_TRAIL_ID, PLACEMENT_TRAIL_NAME, SHARD_PLACEMENT_SNAPSHOT_ID, SHARD_PLACEMENT_SNAPSHOT_NAME,
}};
use super::unit_scope::{AnchorChange, BindingPremises, CarriedScopes, Registration, ScopedGrantEntry, UnitAnchor, UnitScopes};
use rtdb_typed::erase::binding::{BindingPoint, BoundUnit};

mod mark_fold;
pub use mark_fold::{MarkFoldState, MarkOpening, TrailOpening};

/// The refusal of a `Place` record that the placement map cannot fold: an empty cell range, `Home` given to a shard
/// other than home, an epoch below the shard's current one, or a range map that is not in canonical form.
pub const PLACEMENT_INVALID: &str = "rtdb.shard/placement-invalid";

/// The interval map of the placement map: by a range's first cell, its exclusive end and its owner. A persistent map, so the
/// trail's steps share structure and a `Place` costs the ranges it changes, not a clone of the map (SHARD-v2 R57 §7).
type RangeMap = imbl::OrdMap<u64, (u128, u32)>;

fn fenceable_stream(shard: ShardId, independent: bool, ranges: &RangeMap) -> bool {
    shard != ShardId::HOME && (independent || ranges.iter().any(|(_, (_, owner))| *owner == shard.0))
}

/// Each shard's epoch, shared across the trail's steps as the ranges are.
type EpochMap = imbl::OrdMap<u32, u64>;

/// The most bytes a placement snapshot may hold when it decodes (SHARD-v2 R57 §7): a bound by the record's size, as the other
/// persisted records are bounded, in place of a count of slices per place. A guessed figure.
const MAX_PLACEMENT_SNAPSHOT_BYTES: usize = 16 << 20;

/// The top of the 64-bit cell space, the exclusive end of a range that reaches it.
const TOP: u128 = 1 << 64;

/// A place range as the placement map keeps it: `Home`, the four-byte iid prefixes `[start, end)` read big-endian (`end`
/// `None` reaching the top of the prefix space), or the 64-bit cells `[start, end)` (`end` `None` reaching the top of the
/// cell space), the only range that names a boundary inside a place (SHARD-v2 R57 §1, §2).
///
/// **Granularity.** The unit of ownership is a cell, `iid[0..8]`; a `Prefixes { s, e }` range is the cells
/// `[s << 32, e << 32)` and nothing else, so a record written before cells existed folds as it always did. The `Place`
/// fold ([`ShardPlacement::place`]) carves the map, an interval map over the cell space, at the `start` and `end` the record
/// names, and a place is split exactly where a boundary falls inside it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub enum PlacedRange {
    Home,
    Prefixes { start: u32, end: Option<u32> },
    /// SHARD-v2 R57, additive. A hint or a record that names one is refused by a node that predates it.
    Cells { start: u64, end: Option<u64> },
}

impl From<&PlaceRange> for PlacedRange {
    fn from(range: &PlaceRange) -> Self {
        match range {
            PlaceRange::Home => Self::Home,
            PlaceRange::Prefixes { start, end } => Self::Prefixes {
                start: u32::from_be_bytes(*start),
                end: end.map(u32::from_be_bytes),
            },
            PlaceRange::Cells { start, end } => Self::Cells {
                start: u64::from_be_bytes(*start),
                end: end.map(u64::from_be_bytes),
            },
        }
    }
}

impl PlacedRange {
    /// The range of the cells `[start, end)` (`end` up to `2^64`) in its one canonical form: `Prefixes` where both bounds lie
    /// on place boundaries, `Cells` otherwise, so two ranges over the same cells are equal as values.
    pub fn of_cells(start: u64, end: u128) -> Self {
        match PlaceRange::of_cells(start, end) {
            PlaceRange::Prefixes { start, end } => Self::Prefixes { start: u32::from_be_bytes(start), end: end.map(u32::from_be_bytes) },
            PlaceRange::Cells { start, end } => Self::Cells { start: u64::from_be_bytes(start), end: end.map(u64::from_be_bytes) },
            PlaceRange::Home => Self::Home,
        }
    }

    /// The cells `[start, end)` this range holds, `end` up to `2^64`; `None` for `Home`, which holds none. An empty or
    /// inverted range has `end <= start`, which a fold refuses.
    pub fn bounds(&self) -> Option<(u64, u128)> {
        match *self {
            Self::Home => None,
            Self::Prefixes { start, end } => Some((u64::from(start) << 32, end.map_or(TOP, |end| u128::from(end) << 32))),
            Self::Cells { start, end } => Some((start, end.map_or(TOP, u128::from))),
        }
    }

    /// The cells of this range as a [`CellRange`], `None` for `Home` and for an empty range.
    pub fn cells(&self) -> Option<CellRange> { self.bounds().and_then(|(start, end)| CellRange::wide(u128::from(start), end)) }

    /// Whether the cell `cell` falls in this range: `Home` holds only the `Home` cell, a cell range its cells.
    pub fn holds(&self, cell: Cell) -> bool {
        match (self, cell) {
            (Self::Home, Cell::Home) => true,
            (Self::Home, Cell::At(_)) | (_, Cell::Home) => false,
            (range, Cell::At(cell)) => range.bounds().is_some_and(|(start, end)| start <= cell && u128::from(cell) < end),
        }
    }

    /// The ranges `ranges` hold, coalesced into maximal runs in cell order, each in its canonical form: what two sets of
    /// ranges are compared by (SHARD-v2 R57 §2), so a range written as `Prefixes` and the same cells written as `Cells`, or two
    /// adjacent ranges and the one they make, are equal. `Home` holds no cell and is dropped.
    pub fn coalesced(ranges: &[Self]) -> Vec<Self> {
        let cells = ranges.iter().filter_map(Self::cells).collect::<Vec<_>>();
        CellRange::coalesce(cells).into_iter().map(|run| Self::of_cells(run.start, run.end_wide())).collect()
    }

    /// Whether some cell lies in both `left` and `right`.
    pub fn overlaps(&self, other: &Self) -> bool {
        matches!((self.cells(), other.cells()), (Some(left), Some(right)) if left.overlaps(&right))
    }
}

/// The shard that owns a place, under the epoch the placement map names for it. Home's epoch is its writer epoch,
/// which the map never holds, so it is `None` there.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Owner {
    pub shard: ShardId,
    pub epoch: Option<u64>,
}

/// Who holds a cell at a cut and whether it has adopted what gave it the cell (SHARD-v2 R63): the owner, the version of
/// the `Place` that gave the owner the cell, and whether the owner's durable stream holds that `Place`'s `Adopted`.
///
/// **One rule of adoption.** A `Place` is adopted by its receiver once home recorded the receiver's `Adopted`
/// ([`ShardRecord::Adoption`], folded here), or a root of the receiver's own that home lists lies above the `Place` (the
/// root was written after the adoption). A cell no `Place` the map holds moved to its owner, and a cell home owns, are
/// adopted from the start.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Custody {
    pub owner: Owner,
    /// The version of the newest `Place` at or below the cut that moved the cell to `owner` (a failover over the same
    /// ranges is one), `None` where no `Place` the map still holds did, and for home.
    pub place: Option<u64>,
    pub adopted: bool,
}

#[derive(Clone, Copy)]
enum Placing {
    MergeIntoHome,
    KeepGivers,
}

/// The placement map: an interval map over the 64-bit cell space, disjoint cell ranges each owned by a shard other than
/// home, and each such shard's current epoch. Home owns `Home` and every cell no range covers.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShardPlacement {
    /// The version of the last `Place` folded, 0 while none has.
    version: u64,
    /// By the range's first cell: its exclusive end, up to `2^64`, and the shard that owns it.
    ranges: RangeMap,
    /// Each shard's current epoch, by shard number. Home has none here.
    epochs: EpochMap,
    /// Each shard whose stream lives in its own database (stage 2), by shard number.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    streams: Arc<BTreeMap<u32, OwnStream>>,
    /// Each database home prepared for a shard (`Prepare`) and named in no `Stream` yet, by shard number: a new home
    /// disposes of one whose shard no `Place` names (SHARD-v1 §9 step 1).
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    prepared: Arc<BTreeMap<u32, OwnStream>>,
    /// The capacity of the first durable Prepare on this database's own version line.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    capacity: Option<NonZeroU32>,
    /// The lease of the newest durable `Mark` (V7).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    lease: Option<VersionLease>,
    /// The `w` of the newest durable `Mark` (SHARD-v2 §3): every grant at or below it is accounted for in `last_grants`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    mark_w: Option<u64>,
    /// The last version granted to each shard at which it owes a record, as the durable Marks list them, by shard
    /// number. A full Mark replaces it, a delta sets the shards it lists.
    #[serde(default, skip_serializing_if = "imbl::OrdMap::is_empty")]
    last_grants: imbl::OrdMap<u32, u64>,
    /// Each shard's issued bound, by shard number (SHARD-v2 R60 §1 F1): no version above it is one at which the shard owes or
    /// receives a record until a later durable Mark raises it. Raised by every Mark that names the shard, full or delta, and never
    /// lowered, so a declared loss chooses its cut from it and never from `last_grants`, which a release lowers.
    #[serde(default, skip_serializing_if = "imbl::OrdMap::is_empty")]
    issued: imbl::OrdMap<u32, u64>,
    /// The version of the newest `Place` that bumped each shard's epoch, by shard number: a shard fenced at or past a
    /// version is complete through it whatever its stream holds (V5').
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    fences: Arc<BTreeMap<u32, u64>>,
    /// The current owner epochs for which Home has begun a Keeper fence (R87 X.26).
    #[serde(skip)]
    fence_intents: Arc<BTreeMap<u32, u64>>,
    /// The units an erase by unit closed, by the unit's digest (`rtdb_value::unit_digest::UnitDigest`), each with the
    /// version of the erase's global record, which every shard stamps at its own version (SHARD-v2 A13): the shard's
    /// erased-units ledger, which its writer reads at the version below a decision and a replay of home's log rebuilds.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    erased_units: Arc<BTreeMap<[u8; 32], u64>>,
    /// The node that holds each shard's writer seat, by shard number, as the `Place` that seated it recorded it
    /// (SHARD-v2 R4). A shard that runs in home's process has none. The seat is set by the same record as the shard's
    /// ranges and epoch, and a failover's `Place` moves it with the epoch.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    seats: Arc<BTreeMap<u32, String>>,
    /// Every database that held a shard's stream and gave it back (`Stream` of the nil id, or of another database), by
    /// shard number: the earlier storage incarnations of the shard (SHARD-v2 R1). A history floor receipt covers a shard
    /// only once each of them is collected or gone, so the record outlives the merge that retired the database.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    retired: Arc<BTreeMap<u32, BTreeSet<[u8; 16]>>>,
    /// Every shard database a merge gave back to home, by database (SHARD-v2 R60 P1 §4 P2′): folded at the merge's `Place`, which
    /// empties the shard, and ended at its `Stream{shard -> nil}`. Kept as `retired` is, so the retired-database pass judges P2′
    /// on the merge's `Place` and a birth finds a giver merged above its cut. A database that never merged a shard folds none.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    merged: Arc<BTreeMap<[u8; 16], MergedStream>>,
    /// The adoptions home recorded (`Adoption`, SHARD-v2 R63), by shard number and then by the version of the `Place` the
    /// shard adopted, each with the version of the `Adoption` record: the durable evidence that a receiver's stream holds
    /// the `Adopted` of that `Place`, which a reader that sees only home's log judges a deadline holder by. A database of
    /// one shard folds none.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    adoptions: Arc<BTreeMap<u32, BTreeMap<u64, u64>>>,
    /// Closing Places stay pending until the receiver's durable Adopted is observed by Home.
    #[serde(skip)]
    flushed_places: Arc<BTreeMap<Version, ShardRecord>>,
    /// The live turns of home's reservation book (`Reservation`, SHARD-v2 R40), by sequence: a `Reserved` adds one, an `Ended` or
    /// a `Lapsed` removes it. Every replay of home's log and every root checkpoint carries them, so a new home rebuilds the book
    /// and honours the tickets the old one issued. A database of one shard folds none.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    reservations: Arc<BTreeMap<u64, LiveReservation>>,
    /// Granted redemptions survive the end of their turn, so reopening a checkpoint cannot revive a consumed conflict.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    reservation_redemptions: Arc<BTreeMap<rtdb_typed::reservation::ConflictId, ReservationRedemption>>,
    /// The newest in-place restore that fenced home's book (SHARD-v2 R60 §3, "Reservation book"): the restore's own fold lapses
    /// every live turn and every turn at or below its `through`, live, settled or lapsed, belongs to an incarnation it ended.
    /// Folded at the `Restored` itself on every replay of a placed database, so a home that takes over refuses every pre-restore
    /// ticket as the home that restored did. A database never placed folds none, and encodes no byte of it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    reservation_fence: Option<rtdb_typed::reservation::RestoreFence>,
    /// The units' scopes this shard holds (SHARD-v2 §5.1, R56): where the database stands in registering, which every shard
    /// folds from home's first `Prepare` and first `Place`, the anchor table rows whose cells this shard owns, the markers of
    /// its writes, and, at home, the scoped grants whose entries it owes. A database never placed folds none, and encodes no
    /// byte of them.
    #[serde(default)]
    scopes: Arc<UnitScopes>,
    /// The fold a home Mark commits to (R79 §3.1): the trail, the tenures, the owner segment index and the rest of what a
    /// Mark's `MarkFold` is computed from. Persisted in the snapshot's `mark_fold`; a database never placed holds none.
    #[serde(skip)]
    mark_fold: MarkFoldState,
    #[serde(skip)]
    owner_index: mark_fold::OwnerIndex,
    /// X.11's first-open check. The snapshot carries it beside the Mark fold.
    #[serde(skip)]
    xact_cutover: Option<(Version, Timestamp)>,
    /// The retained states for [`ShardPlacement::owner_at`], carried by the placement checkpoint.
    #[serde(skip)]
    trail: PlacementTrail,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
struct FirstSplitCoverage {
    home: bool,
    cells: rtdb_value::cell::CellMask,
}

impl FirstSplitCoverage {
    fn from_places(places: &[PlaceRange]) -> Result<Self> {
        let mut home = false;
        let mut cells = Vec::new();
        for place in places {
            match place {
                PlaceRange::Home => home = true,
                place => cells.push(PlacedRange::from(place).cells()
                    .ok_or_else(|| invalid_snapshot("First-split coverage names a nonempty range"))?),
            }
        }
        Ok(Self { home, cells: rtdb_value::cell::CellMask::of(cells) })
    }

}

/// The typed event a `Place` leaves in the change feed (SHARD-v2 ix-interface 3): at its version `version`, `places` moved
/// from the shards `from` to `to`. The query layer re-routes the live queries on those places by it and wakes them.
///
/// A failover, a `Place` over the same ranges at epoch + 1, is one too: `from` holds the shard itself and `to` the same
/// shard under its new epoch, because the owner's epoch changed. A `Place` of no range moves no place and emits none.
/// Each `Place` emits exactly one, ordered at its version.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PlacementChange {
    /// The version of the `Place`.
    pub version: u64,
    /// The ranges the `Place` named, as folded.
    pub places: Vec<PlacedRange>,
    /// The shards that owned any of `places` just below `version`, home included where it did.
    pub from: BTreeSet<ShardId>,
    /// The receiving shard and the epoch it holds from `version` (`None` for home).
    pub to: Owner,
}

/// A shard's continuous ownership of at least one selected cell, clipped to the requested window.
/// Both endpoints are inclusive.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Tenure {
    pub from: Version,
    pub to: Version,
}

/// One state of the placement map in the trail of its `Place` folds: the ranges and epochs from `version` until the
/// next step.
#[derive(Clone, Debug)]
struct PlacementStep {
    version: u64,
    ranges: RangeMap,
    epochs: EpochMap,
    /// What the `Place` that made this state moved; `None` for the state the trail began at.
    change: Option<PlacementChange>,
}

/// The retained versions of the placement map that [`ShardPlacement::owner_at`] answers past cuts from.
/// Checkpoints carry the trail once a `Place` has folded (§2.10-H.10).
#[derive(Clone, Debug, Default)]
struct PlacementTrail(Arc<Vec<PlacementStep>>);

impl PartialEq for PlacementTrail {
    fn eq(&self, _: &Self) -> bool { true }
}

impl Eq for PlacementTrail {}

/// The databases of a placed database's owners, as its durable placement names them (SHARD-v2 R53,
/// [`ShardPlacement::owner_databases`]): `current`, each holding an owner's own stream now, and `retired`, each having held
/// one and not yet collected. A database is in one of the two at most.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct OwnerDatabases {
    pub current: BTreeSet<uuid::Uuid>,
    pub retired: BTreeSet<uuid::Uuid>,
}

impl OwnerDatabases {
    /// The inventory of a whole fork family: `other`'s owners joined with these; a database current in either is current.
    pub fn extend(&mut self, other: &Self) {
        self.current.extend(other.current.iter().copied());
        self.retired.extend(other.retired.iter().copied());
        let current = &self.current;
        self.retired.retain(|database| !current.contains(database));
    }
}

/// A shard's own database (SHARD-v1 §9, stage 2): its Logkeeper database id, and the version of home's record that
/// named it, above which the shard's versions lie in that database.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct OwnStream {
    pub database: [u8; 16],
    pub since: u64,
}

impl OwnStream {
    pub fn database(&self) -> uuid::Uuid { uuid::Uuid::from_bytes(self.database) }
}

/// A shard's own database a merge gave back to home (SHARD-v2 R60 P1 §4 P2′): it held `shard`'s stream from the record at
/// `since`, the merge whose `Place` is at `place` gave the shard's last cells to home, and the `Stream{shard -> nil}` at `ended`
/// retired it (`None` until it folds). The giver answers its moved cells below `place`, so it is retained, undisposed and seatable,
/// until P2′ holds, and a birth at a cut below `place` finds it here.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MergedStream {
    shard: u32,
    since: u64,
    place: u64,
    ended: Option<u64>,
}

impl MergedStream {
    /// The shard whose stream the database held.
    pub fn shard(&self) -> ShardId { ShardId(self.shard) }

    /// The version of the record that named the database, above which the shard's versions lay in it.
    pub fn since(&self) -> u64 { self.since }

    /// `v_m`: the version of the merge's `Place`, which gave the shard's last cells to home.
    pub fn place(&self) -> u64 { self.place }

    /// The version of the `Stream{shard -> nil}` that retired the database: the merge procedure finished (its `Adopted`, which
    /// lies below it, composed the giver's root). `None` while the merge is in flight.
    pub fn ended(&self) -> Option<u64> { self.ended }

    /// Whether the database held the shard's stream at the cut `at`: from its `Stream` up to, not including, the merge's `Place`.
    pub fn held_at(&self, at: u64) -> bool { self.since < at && at < self.place }
}

/// One live turn of home's reservation book, as the `Reservation` records fold it (SHARD-v2 R40): whose it is, the canonical
/// requirement it holds, the system microsecond it lapses at and its guard footprint in the typed layer's canonical bytes, which this
/// map carries opaque. The book a home rebuilds on resume is these turns; one a record of `Ended` or `Lapsed` follows is gone.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct LiveReservation {
    pub principal: [u8; 32],
    pub requirement: rtdb_value::reservation::Requirement,
    pub lapse: i64,
    pub footprint: Vec<u8>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    lease_micros: Option<u64>,
}

impl LiveReservation {
    /// The lease this turn was charged at its grant (SHARD-v2 R40), which it holds of both stocks while it lives; `None` for a
    /// turn recorded `Reserved`, which holds what remains of its lease.
    pub fn lease_micros(&self) -> Option<u64> { self.lease_micros }
}

/// A durable grant receipt, with its original charge of one reservation and `lease_micros` of lease time.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReservationRedemption {
    pub sequence: u64,
    pub lapse: i64,
    pub lease_micros: u64,
    /// The principal the grant was issued to; `None` for a receipt that predates the field, which is never replayed.
    #[serde(default)]
    pub principal: Option<[u8; 32]>,
}

impl ReservationRedemption {
    /// The original grant this receipt records, as the redeemer's reply: the ticket, never a fresh turn. A turn that has since
    /// settled or lapsed is not reopened, because the ticket is judged on its own (a settled attempt replays its receipt, a
    /// lapsed one ends `Expired`).
    pub fn grant(&self, database: [u8; 16]) -> rtdb_typed::reservation::Grant {
        let lapse = Timestamp(self.lapse);
        rtdb_typed::reservation::Grant {
            ticket: rtdb_typed::reservation::Ticket::new(database, self.sequence, lapse), lapse, count: 1, lease_micros: self.lease_micros,
        }
    }
}

/// What the durable book says of a redeeming conflict identity (SHARD-v2 R40).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RedemptionState {
    /// The identity was never redeemed: a first grant may be recorded.
    Fresh,
    /// The same attempt of the same principal redeems again, its reply having been lost: the original grant, whether its turn is
    /// live, settled or lapsed.
    Replay(ReservationRedemption),
    /// The identity was redeemed for another principal (or by a receipt that cannot say): refused `reservation-redeemed`.
    Refused,
}

/// V7: home grants no version above `through_version` and no system time above `through_micros` to a shard that writes
/// its own log until a later lease, carried by a `Mark`, is durable on home's log.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct VersionLease {
    pub through_version: u64,
    pub through_micros: i64,
    /// SHARD-v2 R40: no reservation sequence above it is issued until a later lease is durable; 0 is none.
    #[serde(default)]
    pub through_reservation: u64,
}

impl ShardPlacement {
    /// A database of one shard has folded no `Place`: its snapshot records nothing. The anchors are never in it (a root names
    /// them on a page of its own, SHARD-v2 §5.1 §2), and none exists without the registration it does record.
    pub fn is_absent(&self) -> bool {
        self.version == 0 && self.ranges.is_empty() && self.epochs.is_empty() && self.streams.is_empty() && self.prepared.is_empty()
            && self.lease.is_none() && self.mark_w.is_none() && self.last_grants.is_empty() && self.issued.is_empty() && self.fences.is_empty()
            && self.fence_intents.is_empty() && self.erased_units.is_empty()
            && self.seats.is_empty() && self.retired.is_empty() && self.merged.is_empty() && self.adoptions.is_empty()
            && self.scopes.snapshot_is_empty() && self.mark_fold.is_empty()
    }

    /// Projects the durable Control fold into home's checkpoint while the appender holds the log.
    /// Row-owned anchor and marker state comes from this writer's own fold.
    pub fn with_home_controls(mut self, home: &Self) -> Self {
        self.lease = home.lease;
        self.mark_w = home.mark_w;
        self.last_grants.clone_from(&home.last_grants);
        self.issued.clone_from(&home.issued);
        self.fence_intents.clone_from(&home.fence_intents);
        self.set_mark_fold_state(home.mark_fold.clone());
        if self.scopes.grants() != home.scopes.grants() {
            Arc::make_mut(&mut self.scopes).set_home_grants(&home.scopes);
        }
        self
    }

    /// The units' scopes this shard holds (SHARD-v2 §5.1): its anchors, its markers, where the database stands in registering
    /// and, at home, the scoped grants owed.
    pub fn unit_scopes(&self) -> &UnitScopes { &self.scopes }

    /// Whether every write and stage registers the units it lands (SHARD-v2 §5.1 K3): the database folded its first split's
    /// `Prepare`, and does from then on, merged back to one shard or not. Never in a database never placed (N = 1).
    pub fn registers_units(&self) -> bool { self.scopes.registers() }

    /// Whether a placed checkpoint records the completed Xact cutover check.
    pub fn xact_cutover(&self) -> Option<(Version, Timestamp)> { self.xact_cutover }

    fn fold_xact_cutover(&mut self, version: Version, time: Timestamp) -> Result<()> {
        if !self.registers_units() || version == Version(0) {
            return Err(invalid_snapshot("An Xact cutover check needs a placed database and a positive version"));
        }
        if self.xact_cutover.is_some_and(|checked| checked != (version, time)) {
            return Err(invalid_snapshot("The checked Xact cutover cannot move"));
        }
        self.xact_cutover = Some((version, time));
        Ok(())
    }

    /// Whether an erase by unit is a scoped `Xact` that gates nobody (SHARD-v2 §5.1 K1): the database folded its first
    /// `Place`, which appends only once home's registration scan completed, and is from then on. Never in a database never
    /// placed (N = 1).
    pub fn scopes_erasure(&self) -> bool { self.scopes.scoped() }

    /// The parts of `requested` whose first-split registration is still owed.
    pub fn first_split_unscanned(&self, requested: &[PlaceRange]) -> Result<Vec<PlaceRange>> {
        let target = FirstSplitCoverage::from_places(requested)?;
        let covered = &self.mark_fold.first_split_coverage;
        let remaining = target.cells.minus(&covered.cells);
        Ok((target.home && !covered.home).then_some(PlaceRange::Home).into_iter()
            .chain(remaining.runs().iter().map(|range| PlaceRange::of_cells(range.start, range.end_wide())))
            .collect())
    }

    /// Whether a scoped erase still needs a copy at home for pre-Prepare rows (R87 K5′).
    pub fn first_split_incomplete(&self) -> bool {
        let coverage = &self.mark_fold.first_split_coverage;
        self.registers_units() && (!coverage.home || !coverage.cells.covers(&CellRange::ALL))
    }

    /// The anchor `change` folded at the row of `unit` (K2, K4, K6): only the shard that owns `unit`'s anchor cell folds one.
    pub fn fold_anchor(&self, unit: &rtdb_value::unit_digest::UnitAnchorKey, change: &AnchorChange) -> Result<Self> {
        let mut next = self.clone();
        next.scopes = Arc::new(self.scopes.fold_anchor(unit, change)?);
        Ok(next)
    }

    /// This map holding `rows` as its anchor table: the rows of the anchor-table page a root names (SHARD-v2 §5.1 §2), which an
    /// install restores, since the snapshot carries no anchor.
    pub(crate) fn with_anchors(&self, rows: BTreeMap<rtdb_value::unit_digest::UnitAnchorKey, UnitAnchor>) -> Self {
        let mut next = self.clone();
        next.scopes = Arc::new(self.scopes.with_anchors(rows));
        next
    }

    /// The marker `(unit, place)` folded at this owner (K3).
    pub fn fold_marker(&self, unit: &[u8; 32], place: Place) -> Self {
        let mut next = self.clone();
        next.scopes = Arc::new(self.scopes.fold_marker(unit, place));
        next
    }

    /// Records a binding verdict in the carrier owner's fold, after its marker has folded.
    pub fn fold_binding_premise(&self, point: BindingPoint, unit: BoundUnit, carrier: Place) -> Result<Self> {
        let mut next = self.clone();
        if self.is_unit_erased(&unit.anchor().digest().0) || !Arc::make_mut(&mut next.scopes).record_binding(point, unit, carrier) {
            return Err(Anomaly::from_code(crate::errors::FOLD_MISMATCH, "A binding premise requires a matching live carrier registration"));
        }
        Ok(next)
    }

    pub(super) fn discard_binding_premises(&mut self, digests: impl IntoIterator<Item = [u8; 32]>) {
        for digest in digests {
            Arc::make_mut(&mut self.scopes).erase_binding(&digest);
        }
    }

    /// What a `Place` moving `moved` carries of this giver's scopes to its receiver (K13): the anchors of the cells it moves,
    /// the markers of every place it meets, and every closure the giver folded.
    pub fn moved_scopes(&self, moved: &[PlacedRange]) -> CarriedScopes {
        let cells: Vec<(u64, u128)> = moved.iter().filter_map(PlacedRange::bounds).collect();
        let home = moved.contains(&PlacedRange::Home);
        self.scopes.moved(&cells, home, &self.erased_units)
    }

    /// This map with `carried` joined: the receiver's side of a `Place` (K13). Each carried closure keeps the version it
    /// already holds here, else the giver's.
    pub fn with_carried_scopes(&self, carried: &CarriedScopes) -> Self {
        let mut next = self.clone();
        for (digest, &closed_at) in &carried.closures {
            Arc::make_mut(&mut next.erased_units).entry(*digest).or_insert(closed_at);
        }
        next.scopes = Arc::new(self.scopes.with_carried(carried, &next.erased_units));
        next
    }

    /// The databases that held `shard`'s stream before its current one, in database order (SHARD-v2 R1).
    /// Every retired database with the shard whose stream it held: what a merge disposed of, which a disposal drives to its
    /// receipt until each is erased (SHARD-v2 R1).
    pub fn retired(&self) -> impl Iterator<Item = (ShardId, uuid::Uuid)> + '_ {
        self.retired.iter().flat_map(|(&shard, databases)| {
            databases.iter().map(move |database| (ShardId(shard), uuid::Uuid::from_bytes(*database)))
        })
    }

    /// The merge that gave `database` back to home, `None` for a database no merge retired: one a `Prepare` orphaned, or one
    /// lost to a successor (SHARD-v2 R60 P1 §4 P2′).
    pub fn merged_stream(&self, database: uuid::Uuid) -> Option<MergedStream> { self.merged.get(database.as_bytes()).copied() }

    /// Whether the merge whose `Place` is at `place` finished: the map folded the `Stream{giver -> nil}` that retired its giver
    /// (SHARD-v2 R60 P1 §3). A root at or above that `Stream` holds the merge's `Adopted`, so its image keeps no composed entry
    /// of it ([`crate::catalog::BoundedCatalog::with_head_image`]).
    pub fn merge_finished(&self, place: u64) -> bool {
        self.merged.values().any(|merged| merged.place == place && merged.ended.is_some())
    }

    /// Every database a merge gave back to home, with its merge (SHARD-v2 R60 P1 §4).
    pub fn merged_streams(&self) -> impl Iterator<Item = (uuid::Uuid, MergedStream)> + '_ {
        self.merged.iter().map(|(database, merged)| (uuid::Uuid::from_bytes(*database), *merged))
    }

    /// The database that held `shard`'s stream at the cut `at`: its current one where that one was named at or below `at`, else
    /// the database a merge above `at` gave back (SHARD-v2 R60 P1 §4, a giver merged above a birth's cut). `None` where the shard's
    /// versions at `at` lie in no database of its own this map knows.
    /// A successor named above `at` holds its lost predecessor's history, so the current database answers where no merge does.
    pub fn database_at(&self, shard: ShardId, at: u64) -> Option<uuid::Uuid> {
        let current = self.streams.get(&shard.0);
        if let Some(stream) = current.filter(|stream| stream.since < at) {
            return Some(stream.database());
        }
        self.merged.iter().find(|(_, merged)| merged.shard == shard.0 && merged.held_at(at)).map(|(database, _)| uuid::Uuid::from_bytes(*database))
            .or_else(|| current.map(OwnStream::database))
    }

    pub fn retired_of(&self, shard: ShardId) -> impl Iterator<Item = uuid::Uuid> + '_ {
        self.retired.get(&shard.0).into_iter().flatten().map(|database| uuid::Uuid::from_bytes(*database))
    }

    /// The complete owner inventory this map holds (SHARD-v2 R53): every database whose own stream an owner writes now, and
    /// every database that held one and is not yet collected. A family's purge settles over it from durable placement
    /// alone, so no owner is woken, and no member's resolution record is read, to name the databases that may hold an
    /// erased unit's versions in their files or logs. Home's stream lives in the database's own log, which is not listed.
    pub fn owner_databases(&self) -> OwnerDatabases {
        let current: BTreeSet<uuid::Uuid> = self.own_streams().map(|(_, stream)| stream.database()).collect();
        let retired = self.retired().map(|(_, database)| database).filter(|database| !current.contains(database)).collect();
        OwnerDatabases { current, retired }
    }

    /// The node that holds `shard`'s writer seat, as its newest `Place` recorded it; `None` for home, for a shard that
    /// runs in home's process, and for a shard no `Place` seated.
    pub fn seat_of(&self, shard: ShardId) -> Option<&str> { self.seats.get(&shard.0).map(String::as_str) }

    /// Whether home accepts `shard`'s registration of a segment under `epoch` from `seat` (R79 §3.2, S2): the shard is placed
    /// other than home, `epoch` is its current epoch, and `seat` is the node the `Place` that seated it recorded (`None` for a
    /// shard that runs in home's process, which has no seat). A zombie seat, a stale epoch and a forged owner are refused.
    pub fn accepts_segment(&self, shard: ShardId, epoch: u64, seat: Option<&str>) -> bool {
        shard != ShardId::HOME && self.epochs.get(&shard.0) == Some(&epoch) && self.seat_of(shard) == seat
            && !self.has_fence_intent(shard, epoch)
    }

    /// Whether Home has durably barred this owner epoch before its fence.
    pub fn has_fence_intent(&self, shard: ShardId, epoch: u64) -> bool {
        self.fence_intents.get(&shard.0) == Some(&epoch)
    }

    /// Whether `node` holds `shard`'s writer seat.
    pub fn is_seated(&self, shard: ShardId, node: &str) -> bool { self.seat_of(shard) == Some(node) }

    /// The shards whose writer seat is `node`, in shard order: what the node starts (SHARD-v2 R4).
    pub fn seated_on<'a>(&'a self, node: &'a str) -> impl Iterator<Item = ShardId> + 'a {
        self.seats.iter().filter(move |(_, seat)| seat.as_str() == node).map(|(&shard, _)| ShardId(shard))
    }

    /// Whether an erase of the unit with `digest` is folded: the unit is closed (SHARD-v2 A13). A shard folds every
    /// global record before any later version, so the map holds the erases stamped below the version it decides at.
    pub fn is_unit_erased(&self, digest: &[u8; 32]) -> bool { self.erased_units.contains_key(digest) }

    /// The closing copy of a unit, including a closure carried from the previous owner.
    pub fn unit_closed_at(&self, digest: &[u8; 32]) -> Option<u64> {
        self.erased_units.get(digest).copied()
    }

    pub(super) fn unmarked_closure_copies(&self, database_mark: Option<u64>) -> BTreeSet<u64> {
        self.erased_units.values().copied().filter(|&at| database_mark.is_none_or(|mark| at > mark)).collect()
    }

    /// Closes the units `digests` at the version `at` of the erase's global record; a unit closed already keeps its
    /// first version, so a record folded twice, once in a root and once in a replay, changes nothing.
    pub fn close_units(&self, digests: &[[u8; 32]], at: u64) -> Self {
        let mut next = self.clone();
        for digest in digests {
            Arc::make_mut(&mut next.erased_units).entry(*digest).or_insert(at);
            Arc::make_mut(&mut next.scopes).erase_binding(digest);
        }
        next
    }

    /// `shard`'s own database, where its stream lives in stage 2; `None` for a shard whose stream is in home's log.
    pub fn stream_of(&self, shard: ShardId) -> Option<OwnStream> { self.streams.get(&shard.0).copied() }

    /// Every shard whose stream lives in its own database, in shard order.
    pub fn own_streams(&self) -> impl Iterator<Item = (ShardId, OwnStream)> + '_ {
        self.streams.iter().map(|(&shard, &stream)| (ShardId(shard), stream))
    }

    /// The width recorded by Home's first Prepare, absent before that transition.
    pub fn capacity(&self) -> Option<NonZeroU32> { self.capacity }

    /// Every database home prepared and has not named in a `Stream`, by shard.
    pub fn prepared(&self) -> impl Iterator<Item = (ShardId, OwnStream)> + '_ {
        self.prepared.iter().map(|(&shard, &stream)| (ShardId(shard), stream))
    }

    /// The databases home prepared for a shard no `Place` has named (SHARD-v2 §2), by shard: a split that crashed or aborted
    /// between its `Prepare` and its `Place`. Such a database holds nothing but its empty genesis, since nothing is written
    /// into a receiver before the `Place` that names it is durable, so it is disposed of with no history lost.
    pub fn unplaced(&self) -> impl Iterator<Item = (ShardId, OwnStream)> + '_ {
        self.prepared().filter(|(shard, _)| self.epoch(*shard).is_none())
    }

    /// The databases a pool move of this database must fence at `End{Moved}` and adopt at the destination (SHARD-v2 §2, §8):
    /// every stream in its own database, and every database a `Place` named whose `Stream` is not yet durable. A parked
    /// database merged every shard into home first (`parks_as_one` checks none is left), so a sealed head lists none; a
    /// listed one is a merge that did not finish, which the move refuses rather than carry.
    pub fn independent_streams(&self) -> impl Iterator<Item = (ShardId, OwnStream)> + '_ {
        self.own_streams().chain(self.prepared().filter(|(shard, _)| self.epoch(*shard).is_some()))
    }

    /// The databases that hold nothing a move could carry and are ended, not moved: every unplaced prepared database and
    /// every retired one. A move answers `Busy` until each one's head is ended (or its log is gone), so no source database
    /// is left Hot or Cold behind the route that leaves its pool.
    pub fn ended_owners(&self) -> impl Iterator<Item = uuid::Uuid> + '_ {
        self.unplaced().map(|(_, own)| own.database())
            .chain(self.retired().map(|(_, database)| database))
    }

    /// The newest durable version lease (V7), `None` before the first.
    pub fn lease(&self) -> Option<VersionLease> { self.lease }

    /// The `w` of the newest durable Mark (SHARD-v2 §3), `None` before the first.
    pub fn mark_w(&self) -> Option<u64> { self.mark_w }

    /// The system time of the line at the newest Mark's `w`, when carried.
    pub fn mark_time_floor(&self) -> Option<i64> { self.mark_fold.time_floor }

    /// The last version granted to each shard at which it owes a record, as the durable Marks list them (SHARD-v2 §3):
    /// the full vector a reader starting at a home root takes.
    pub fn last_grants(&self) -> impl Iterator<Item = (ShardId, u64)> + '_ {
        self.last_grants.iter().map(|(&shard, &version)| (ShardId(shard), version))
    }

    /// The last version granted to `shard` that it owes a record at, `None` where no Mark lists it.
    pub fn last_grant(&self, shard: ShardId) -> Option<u64> { self.last_grants.get(&shard.0).copied() }

    /// `shard`'s durable issued bound (SHARD-v2 R60 §1 F1): no version above it is one at which `shard` owes or receives a
    /// record. `None` where no durable Mark named the shard: nothing was ever issued to it as a shard writing its own database.
    pub fn issued(&self, shard: ShardId) -> Option<u64> { self.issued.get(&shard.0).copied() }

    /// Every shard's durable issued bound, as a full Mark and the root of roots' vector carry them (SHARD-v2 R60 §1 F1).
    pub fn issued_bounds(&self) -> impl Iterator<Item = (ShardId, u64)> + '_ {
        self.issued.iter().map(|(&shard, &version)| (ShardId(shard), version))
    }

    /// The version of the newest `Place` that bumped `shard`'s epoch, `0` with none (V9): the shard is complete through
    /// it, since nothing of its old epoch lands after the fence.
    pub fn fenced_through(&self, shard: ShardId) -> u64 { self.fences.get(&shard.0).copied().unwrap_or(0) }

    /// Folds the `Prepare` at version `at`: home is about to create `database` for `shard`. Home's own stream is its
    /// database's log, so home is never prepared.
    pub(crate) fn prepare(&mut self, shard: ShardId, database: [u8; 16], at: u64) -> Result<()> {
        if shard == ShardId::HOME || shard.0 == rtdb_history::frame_header::FrameStream::CONTROL_ORDINAL {
            return Err(Anomaly::from_code(crate::errors::PLACEMENT_INVALID, "A Prepare names a shard with an independent stream"));
        }
        // A database an earlier `Prepare` named that no `Stream` took up is orphaned by this one: it is retired, so its
        // disposal is driven to a receipt from the record as a merged shard's is, and it is never forgotten (SHARD-v2 §2).
        let orphan = Arc::make_mut(&mut self.prepared).insert(shard.0, OwnStream { database, since: at }).map(|own| own.database).filter(|old| *old != database);
        if let Some(orphan) = orphan {
            Arc::make_mut(&mut self.retired).entry(shard.0).or_default().insert(orphan);
        }
        Ok(())
    }

    /// Folds the `Stream` at version `at`: above it, `shard`'s versions lie in `database`. The nil id gives the stream
    /// back to home's log, as a shard that merged back into home leaves it.
    pub(crate) fn stream(&mut self, shard: ShardId, database: [u8; 16], at: u64) -> Result<()> {
        if shard == ShardId::HOME || shard.0 == rtdb_history::frame_header::FrameStream::CONTROL_ORDINAL {
            return Err(Anomaly::from_code(crate::errors::PLACEMENT_INVALID, "A Stream names a shard with an independent stream"));
        }
        if self.streams.get(&shard.0).is_some_and(|current| at <= current.since) {
            return Err(Anomaly::from_code(crate::errors::TRANSACTION_ORDER, "A Stream folds above the shard's last one"));
        }
        // A `Stream` that names another database than the one prepared leaves the prepared one orphaned: retired likewise.
        if let Some(orphan) = Arc::make_mut(&mut self.prepared).remove(&shard.0).map(|own| own.database).filter(|old| *old != database) {
            Arc::make_mut(&mut self.retired).entry(shard.0).or_default().insert(orphan);
        }
        if let Some(gave) = self.streams.get(&shard.0).map(|current| current.database).filter(|gave| *gave != database) {
            Arc::make_mut(&mut self.retired).entry(shard.0).or_default().insert(gave);
            // The merge procedure finished: its `Adopted` composed the giver's root below this record (SHARD-v2 R60 P1 §4).
            if database == [0; 16] && let Some(merged) = Arc::make_mut(&mut self.merged).get_mut(&gave).filter(|merged| merged.ended.is_none()) {
                merged.ended = Some(at);
            }
        }
        if database == [0; 16] {
            Arc::make_mut(&mut self.fence_intents).remove(&shard.0);
            Arc::make_mut(&mut self.streams).remove(&shard.0);
        } else {
            Arc::make_mut(&mut self.streams).insert(shard.0, OwnStream { database, since: at });
        }
        self.refresh_owner(shard.0);
        Ok(())
    }

    /// Folds the `ShardSuccession` at version `at` (SHARD-v2 R60 L2): above it `shard`'s stream lives in `database`, the successor
    /// born from the lost database's durable checkpoint, under `epoch`, which fences every older epoch as a failover's `Place`
    /// does, and the lost database is retired. It moves no range. A repeat of the same succession, which a superseding record
    /// that lowers the cut is (L7), changes nothing; any other must raise the shard's epoch.
    pub(crate) fn succeed(&mut self, shard: ShardId, database: [u8; 16], epoch: u64, at: u64) -> Result<()> {
        let current = self.epochs.get(&shard.0).copied();
        if shard == ShardId::HOME || current.is_none() {
            return Err(Anomaly::from_code(crate::errors::PLACEMENT_INVALID, "A succession names a placed shard other than home"));
        }
        let same = current == Some(epoch) && self.streams.get(&shard.0).is_some_and(|stream| stream.database == database);
        if same {
            return Ok(());
        }
        if current.is_some_and(|current| epoch <= current) {
            return Err(Anomaly::from_code(crate::errors::PLACEMENT_INVALID, "A succession raises the lost shard's epoch"));
        }
        let lost = self.streams.get(&shard.0).map(|stream| stream.database);
        self.stream(shard, database, at)?;
        // A giver lost between its merge's `Place` and its `Adopted` (SHARD-v2 R60 P1 §3, L-a): its successor, built from the lost
        // database's durable checkpoint and log, completes the merge, so the merge retires the successor's database.
        if let Some(lost) = lost && let Some(merging) = self.merged.get(&lost).copied().filter(|merging| merging.ended.is_none()) {
            Arc::make_mut(&mut self.merged).remove(&lost);
            Arc::make_mut(&mut self.merged).insert(database, merging);
        }
        self.epochs.insert(shard.0, epoch);
        Arc::make_mut(&mut self.fences).insert(shard.0, at);
        self.placed_epoch(shard, current, epoch, at);
        self.refresh_owner(shard.0);
        Ok(())
    }

    /// Folds a `Mark` (SHARD-v2 §3). Its lease never shrinks, so an older one folded late changes nothing; a lease of
    /// version 0 is no lease (a Mark written before any lease). A full vector replaces the one the map holds, a delta
    /// sets the shards it lists, and the map's `w` never falls. A shard's last grant is the last version granted to it
    /// that is not a hole, so a later Mark may list a lower one than an earlier did once a grant was released; a
    /// predicted participant (an entry with `owed`) is at least the version it owes its copy at.
    ///
    /// Its issued bounds raise each shard's (SHARD-v2 R60 §1 F1), and never lower one, whether the Mark is full or a delta.
    pub(crate) fn marked(&mut self, w: u64, lease: VersionLease, last_grant: &LastGrant, issued: &[MarkIssued]) {
        self.lease_step(lease, issued);
        self.mark_grants(w, last_grant);
    }

    fn mark_grants(&mut self, w: u64, last_grant: &LastGrant) {
        if last_grant.is_full() {
            self.last_grants = imbl::OrdMap::new();
        }
        for grant in last_grant.grants().iter().filter(|grant| grant.owed.is_none()) {
            self.last_grants.insert(grant.shard.0, grant.version);
        }
        for grant in last_grant.grants().iter().filter(|grant| grant.owed.is_some()) {
            let held = self.last_grant(grant.shard).unwrap_or(0);
            self.last_grants.insert(grant.shard.0, held.max(grant.version));
        }
        self.fold_owner_grants(last_grant);
        self.mark_w = Some(self.mark_w.map_or(w, |held| held.max(w)));
    }

    fn lease_step(&mut self, lease: VersionLease, issued: &[MarkIssued]) {
        if lease.through_version > 0 {
            self.leased(lease);
        }
        for bound in issued {
            let held = self.issued(bound.shard).unwrap_or(0);
            self.issued.insert(bound.shard.0, held.max(bound.version));
        }
    }

    /// A Control entry opens its epoch at the promised first grant.
    fn control_tenure(&mut self, epoch: u64, tenure_from: Option<u64>) -> Result<()> {
        let open = self.mark_fold.tenures().last();
        if let Some(from) = tenure_from {
            let lease_before = self.lease.map_or(0, |lease| lease.through_version);
            if from <= lease_before || open.is_some_and(|open| epoch <= open.home_epoch) {
                return Err(Anomaly::from_code(crate::errors::FOLD_MISMATCH, "A new home tenure starts above the preceding lease and epoch"));
            }
            return self.tenure(epoch, from, lease_before);
        }
        if open.is_some_and(|open| epoch == open.home_epoch) {
            return Ok(());
        }
        Err(Anomaly::from_code(crate::errors::FOLD_MISMATCH, "The first Control entry of a home epoch must name its tenure start"))
    }

    /// Folds a Mark of `home_epoch` at version `at`: its tenure (R79 §3.1, V9′), then its lease and listing.
    fn mark_step(&mut self, w: u64, lease: VersionLease, last_grant: &LastGrant, issued: &[MarkIssued], home_epoch: u64, at: u64) -> Result<()> {
        let lease_before = self.lease.map_or(0, |lease| lease.through_version);
        self.tenure(home_epoch, at, lease_before)?;
        self.marked(w, lease, last_grant, issued);
        Ok(())
    }

    /// The fold digest a Mark at version `at` with these fields commits to over this map (R79 §3.1): what home writes in
    /// the Mark it composes, and what every replay of home's log recomputes when it folds it.
    #[allow(clippy::too_many_arguments)]
    pub fn compose_mark_fold(
        &self, w: u64, lease_v: u64, lease_t: i64, lease_r: u64, last_grant: &LastGrant, issued: &[MarkIssued], home_epoch: u64, at: u64,
    ) -> Result<[u8; 32]> {
        self.prepare_owner_index();
        let mut next = self.clone();
        next.mark_step(w, VersionLease { through_version: lease_v, through_micros: lease_t, through_reservation: lease_r }, last_grant, issued, home_epoch, at)?;
        Ok(next.mark_fold(w, lease_v, lease_t, home_epoch).digest())
    }

    /// The digest for a Control Mark over this prefix, after any Lease in its append group.
    pub fn compose_control_mark_fold(
        &self, w: u64, last_grant: &LastGrant, home_epoch: u64, tenure_from: Option<u64>,
    ) -> Result<[u8; 32]> {
        self.prepare_owner_index();
        let mut next = self.clone();
        next.control_tenure(home_epoch, tenure_from)?;
        next.mark_grants(w, last_grant);
        let (lease_v, lease_t) = next.lease.map_or((0, 0), |lease| (lease.through_version, lease.through_micros));
        Ok(next.mark_fold(w, lease_v, lease_t, home_epoch).digest())
    }

    /// The durable closing Places still awaiting their receiver.
    pub fn flushed_places(&self) -> impl Iterator<Item = (Version, ShardId, &[FlushedGiver])> {
        self.flushed_places.iter().filter_map(|(&at, record)| match record {
            ShardRecord::FlushedPlace { shard, givers, .. } => Some((at, *shard, givers.as_slice())),
            _ => None,
        })
    }

    /// Reconstructs an untrimmed-in-meaning predecessor for carries after opening a checkpoint at the pending Place.
    pub fn with_flushed_predecessor(&self, place: Version) -> Result<Self> {
        let predecessor = place.0.saturating_sub(1);
        if predecessor >= self.trail_floor() { return Ok(self.clone()); }
        let Some(ShardRecord::FlushedPlace { givers, .. }) = self.flushed_places.get(&place) else {
            return Err(Anomaly::from_code(crate::errors::PLACEMENT_INVALID, "No flushed Place supplies the carry predecessor"));
        };
        let mut ranges = self.ranges.clone();
        for giver in givers {
            for range in &giver.places {
                let Some((start, end)) = range.cell_bounds() else { continue };
                carve(&mut ranges, start, end);
                if giver.shard != ShardId::HOME {
                    ranges.insert(start, (end, giver.shard.0));
                    join(&mut ranges, start);
                }
            }
        }
        let mut next = self.clone();
        let trail = Arc::make_mut(&mut next.trail.0);
        if trail.is_empty() {
            trail.push(PlacementStep { version: self.version, ranges: self.ranges.clone(), epochs: self.epochs.clone(), change: None });
        }
        trail.insert(0, PlacementStep { version: predecessor, ranges, epochs: self.epochs.clone(), change: None });
        Ok(next)
    }

    /// Refuses a durable adoption that differs from the giver roots or share of its closing Place.
    pub fn require_flushed_place(&self, place: Version, receiver: ShardId, givers: &[FlushedGiver]) -> Result<()> {
        if matches!(self.flushed_places.get(&place), Some(ShardRecord::FlushedPlace { shard, givers: expected, .. })
            if *shard == receiver && expected == givers)
        {
            return Ok(());
        }
        Err(Anomaly::from_code(crate::errors::PLACEMENT_INVALID, "An Adopted must match the receiver and flushed giver shares of its Place"))
    }

    fn fold_flushed_place(&mut self, record: &ShardRecord, at: u64) -> Result<()> {
        let ShardRecord::FlushedPlace { places, shard, epoch, givers } = record else { unreachable!() };
        let invalid = |message| Anomaly::from_code(crate::errors::PLACEMENT_INVALID, message);
        if *shard != ShardId::HOME && (self.epoch(*shard) != Some(*epoch) || self.ranges_of(*shard).is_empty()) {
            return Err(invalid("A flushed Place requires an existing receiving owner at its current epoch"));
        }
        let mask = |places: &[PlaceRange]| CellMask::of(places.iter().filter_map(|range| PlacedRange::from(range).cells()));
        let moved = mask(places);
        let owners = self.partition_cells_at(&moved, self.version)?;
        if moved.is_empty() || givers.len() != owners.len() || givers.windows(2).any(|pair| pair[0].shard >= pair[1].shard)
            || givers.iter().any(|giver| giver.shard == *shard || giver.frontier.0 >= at
                || owners.get(&giver.shard) != Some(&mask(&giver.places)))
        {
            return Err(invalid("A flushed Place must name the exact predecessor owners and shares with roots below it"));
        }
        self.place_cells(&places.iter().map(PlacedRange::from).collect::<Vec<_>>(), *shard, *epoch, at, Placing::KeepGivers)?;
        Arc::make_mut(&mut self.flushed_places).insert(Version(at), record.clone());
        self.push_trail(rtdb_history::mark_fold::TrailKind::Place, at);
        Ok(())
    }

    /// Folds the `Adoption` at version `at` (SHARD-v2 R63): `shard`'s stream holds the `Adopted` of the `Place` at `place`.
    /// It names a placed shard other than home and a `Place` the map folded below the record; one the shard adopted
    /// already keeps the version of its first record, so a repeated record changes nothing.
    pub(crate) fn adoption(&mut self, shard: ShardId, place: u64, at: u64) -> Result<()> {
        if shard == ShardId::HOME || !self.epochs.contains_key(&shard.0) || place == 0 || place >= at || place > self.version {
            return Err(Anomaly::from_code(crate::errors::PLACEMENT_INVALID,
                "An adoption names a placed shard other than home and a Place the map folded below the record"));
        }
        Arc::make_mut(&mut self.adoptions).entry(shard.0).or_default().entry(place).or_insert(at);
        if matches!(self.flushed_places.get(&Version(place)), Some(ShardRecord::FlushedPlace { shard: receiver, .. }) if *receiver == shard) {
            Arc::make_mut(&mut self.flushed_places).remove(&Version(place));
        }
        Ok(())
    }

    /// Folds the `Reservation` event for the turn `sequence` (SHARD-v2 R40). A `Reserved` holds the turn; one the map holds
    /// already keeps its first record, so a repeated record changes nothing. An `Ended` or a `Lapsed` of a turn the map does not
    /// hold changes nothing either: the turn was ended already, or its `Reserved` is below a root the map restored from. A turn
    /// has a sequence above 0, a footprint within [`rtdb_typed::reservation::MAX_FOOTPRINT_BYTES`] and a lapse that is a time.
    pub(crate) fn reservation(&mut self, sequence: u64, event: &ReservationEvent) -> Result<()> {
        match event {
            ReservationEvent::Reserved { principal, requirement, lapse, footprint } => {
                if sequence == 0 || footprint.len() as u64 > rtdb_typed::reservation::MAX_FOOTPRINT_BYTES {
                    return Err(Anomaly::from_code(crate::errors::PLACEMENT_INVALID,
                        "A reservation has a sequence above 0 and a footprint within its byte budget"));
                }
                // A turn issued before a restore whose record lands after it is never live (SHARD-v2 R60 §3).
                if !self.fenced(sequence) {
                    Arc::make_mut(&mut self.reservations).entry(sequence).or_insert_with(|| LiveReservation {
                        principal: *principal, requirement: requirement.clone(), lapse: *lapse, footprint: footprint.clone(), lease_micros: None,
                    });
                }
            }
            ReservationEvent::Redeemed { principal, requirement, lapse, footprint, predecessor, attempt, lease_micros } => {
                use rtdb_typed::reservation::{ConflictId, Footprint, MAX_FOOTPRINT_BYTES};

                let conflict = ConflictId { predecessor: *predecessor, attempt: *attempt };
                let receipt = ReservationRedemption { sequence, lapse: *lapse, lease_micros: *lease_micros, principal: Some(*principal) };
                if let Some(granted) = self.reservation_redemptions.get(&conflict) {
                    return if *granted == receipt { Ok(()) } else {
                        Err(Anomaly::from_code(crate::errors::PLACEMENT_INVALID, "A conflict can fund only its first reservation"))
                    };
                }
                if sequence == 0 || *lease_micros == 0 || self.reservations.contains_key(&sequence)
                    || footprint.len() as u64 > MAX_FOOTPRINT_BYTES
                    || !Footprint::decode_all(footprint).is_ok_and(|footprint| footprint.len() == 1)
                {
                    return Err(Anomaly::from_code(crate::errors::PLACEMENT_INVALID, "A redemption requires a fresh turn, a positive lease and an encoded footprint"));
                }
                Arc::make_mut(&mut self.reservation_redemptions).insert(conflict, receipt);
                // The conflict is consumed either way; a turn issued before a restore is never live (SHARD-v2 R60 §3).
                if !self.fenced(sequence) {
                    Arc::make_mut(&mut self.reservations).insert(sequence, LiveReservation {
                        principal: *principal, requirement: requirement.clone(), lapse: *lapse, footprint: footprint.clone(), lease_micros: Some(*lease_micros),
                    });
                }
            }
            ReservationEvent::Ended | ReservationEvent::Lapsed => {
                Arc::make_mut(&mut self.reservations).remove(&sequence);
            }
        }
        Ok(())
    }

    /// Whether the turn `sequence` was issued in an incarnation a restore ended (SHARD-v2 R60 §3).
    fn fenced(&self, sequence: u64) -> bool { self.reservation_fence.is_some_and(|fence| sequence <= fence.through) }

    /// This map after the in-place restore whose marker is `marker`, at the cut `cap` (time `cap_time`), of a placed database
    /// (SHARD-v2 R60 §3, "Reservation book"): no fold of the book, the incarnation rule holds. Every live turn lapses at the
    /// restore itself, and the fence names the highest sequence that could have been issued before it (the durable lease bound
    /// of V9′, every live turn and every grant receipt), above which the book resumes, so no pre-restore ticket is ever admitted
    /// and no sequence is reused. A database never placed folds nothing: at N = 1 the restore marker itself fences the
    /// single-log sequence, which lies above the head at issue, and the map's bytes stay as they were.
    pub(crate) fn restore_reservations(&self, marker: u64, cap: u64, cap_time: Option<i64>) -> Self {
        if ShardPlacement::is_absent(self) {
            return self.clone();
        }
        let issued = self.lease.map_or(0, |lease| lease.through_reservation)
            .max(self.reservations.keys().next_back().copied().unwrap_or(0))
            .max(self.reservation_redemptions.values().map(|receipt| receipt.sequence).max().unwrap_or(0))
            .max(self.reservation_fence.map_or(0, |fence| fence.through));
        let mut next = self.clone();
        Arc::make_mut(&mut next.reservations).clear();
        next.reservation_fence = Some(rtdb_typed::reservation::RestoreFence { through: issued, marker, cap, cap_time });
        // R79 §3.1, §6: the restore's undone interval, its incarnation and its trail leaf.
        next.restored_fold(marker, cap);
        next
    }

    /// The newest in-place restore that fenced home's book, if any (SHARD-v2 R60 §3): what a ticket or turn at or below its
    /// `through` is refused `rtdb/reservation-restored` by, at every owner that judges a ticket before its receipt.
    pub fn reservation_fence(&self) -> Option<rtdb_typed::reservation::RestoreFence> { self.reservation_fence }

    /// The live turns of home's reservation book, in sequence order: what a home that takes over rebuilds it from.
    pub fn reservations(&self) -> impl Iterator<Item = (u64, &LiveReservation)> { self.reservations.iter().map(|(&sequence, turn)| (sequence, turn)) }

    /// Judges a redemption of `conflict` by `principal` against the durable book. The one rule of the single-log writer and of
    /// home: the same attempt of the same caller replays its original grant; a different caller of the identity is refused, and
    /// so is the same caller with a different attempt at the same predecessor (one grant per caller and conflict).
    pub fn redemption_state(&self, conflict: rtdb_typed::reservation::ConflictId, principal: [u8; 32]) -> RedemptionState {
        match self.reservation_redemptions.get(&conflict) {
            None if self.redeemed_by_another_attempt(conflict, principal) => RedemptionState::Refused,
            None => RedemptionState::Fresh,
            Some(receipt) if receipt.principal == Some(principal) => RedemptionState::Replay(*receipt),
            Some(_) => RedemptionState::Refused,
        }
    }

    /// Whether `principal` was granted a turn at `conflict`'s predecessor by a different attempt.
    fn redeemed_by_another_attempt(&self, conflict: rtdb_typed::reservation::ConflictId, principal: [u8; 32]) -> bool {
        use rtdb_typed::reservation::ConflictId;

        let at = |attempt| ConflictId { predecessor: conflict.predecessor, attempt };
        self.reservation_redemptions.range(at([0; 32])..=at([u8::MAX; 32])).any(|(_, receipt)| receipt.principal == Some(principal))
    }

    /// The original grant of a conflict, even if its turn has finished or lapsed.
    pub fn reservation_redemption(&self, conflict: rtdb_typed::reservation::ConflictId) -> Option<ReservationRedemption> {
        self.reservation_redemptions.get(&conflict).copied()
    }

    /// Charges live redemptions for their original lease. An older Reserved record has only its remaining lease.
    pub fn reservation_charges(&self, now: Timestamp, incarnation: u64) -> impl Iterator<Item = rtdb_typed::reservation::LiveCharge> + '_ {
        use rtdb_typed::reservation::LiveCharge;

        self.reservations().filter(move |(sequence, turn)| *sequence > incarnation && turn.lapse > now.0).map(move |(_, turn)| LiveCharge {
            principal: turn.principal, class: turn.requirement.digest(), lease_micros: turn.lease_micros.unwrap_or(turn.lapse.abs_diff(now.0)),
        })
    }

    /// Reopens the durable reservation book independently of the placement topology.
    pub fn reservation_book(&self, now: Timestamp, incarnation: u64) -> Result<rtdb_typed::reservation::Book> {
        use rtdb_typed::reservation::{Book, Footprint, Reservation};

        let mut book = Book::default();
        for receipt in self.reservation_redemptions.values() {
            book.resume_above(receipt.sequence);
        }
        if let Some(lease) = self.lease {
            book.resume_above(lease.through_reservation);
        }
        if let Some(fence) = self.reservation_fence {
            book.fence(fence);
        }
        for (sequence, live) in self.reservations() {
            book.resume_above(sequence);
            if sequence > incarnation && live.lapse > now.0 {
                let footprint = Footprint::decode_all(&live.footprint).map_err(|_| {
                    Anomaly::from_code(crate::errors::PLACEMENT_INVALID, "A live reservation has an invalid footprint")
                })?;
                book.restore(sequence, Reservation {
                    principal: live.principal, requirement: live.requirement.clone(), footprint, lapse: Timestamp(live.lapse),
                });
            }
        }
        Ok(book)
    }

    fn leased(&mut self, lease: VersionLease) {
        self.lease = Some(match self.lease {
            Some(current) => VersionLease {
                through_version: current.through_version.max(lease.through_version),
                through_micros: current.through_micros.max(lease.through_micros),
                through_reservation: current.through_reservation.max(lease.through_reservation),
            },
            None => lease,
        });
    }

    /// The version of the last `Place` folded: the map's version, which a `Moved` refusal names.
    pub fn version(&self) -> u64 { self.version }

    /// The oldest cut the map answers, including after a checkpoint restore.
    /// A cell with no retained change was already owned at this cut (SHARD-v2 R60 P1 §4).
    pub fn trail_floor(&self) -> u64 { self.trail.0.first().map_or(self.version, |step| step.version) }

    /// HT: a placed history can only be captured if its trail covers the history floor.
    pub fn require_hold_trail(&self, history_floor: u64) -> Result<()> {
        if self.version != 0 && (self.trail.0.is_empty() || self.trail_floor() > history_floor) {
            return Err(broken_trail("The placement trail does not cover the history floor"));
        }
        Ok(())
    }

    pub(super) fn trim_hold_trail(&self, requested: u64, history_floor: u64) -> Self {
        let through = requested.min(history_floor);
        let steps = &self.trail.0;
        let keep = steps.partition_point(|step| step.version <= through).saturating_sub(1);
        let mut next = self.clone();
        if keep > 0 {
            Arc::make_mut(&mut next.trail.0).drain(..keep);
        }
        next
    }

    /// The shard that owns `cell`, and its epoch: the row-scoped owner at the map's version.
    pub fn owner(&self, cell: Cell) -> Owner { self.owner_in(&self.ranges, &self.epochs, cell) }

    /// The shard that owns `cell` at the cut `at`, and its epoch then: the map as the `Place` records at or below `at`
    /// left it, so a cell moved by a `Place` at `v` has its old owner at `v - 1` and its new one at `v`, and a failover
    /// (a `Place` over the same ranges at epoch + 1) changes the epoch at its version. Home owns `Cell::Home` and every
    /// cell no range covers, with no epoch here. The one owner of a row (SHARD-v2 R57 §2): a cell is never owned by two
    /// shards at one cut.
    ///
    /// Answers from the retained placement trail, including after a checkpoint restore.
    /// A cut below the trail floor is refused [`crate::errors::PLACEMENT_TRIMMED`].
    /// A database that has never placed answers home at every cut.
    pub fn owner_at(&self, cell: Cell, at: u64) -> Result<Owner> {
        let (ranges, epochs) = self.maps_at(at)?;
        Ok(self.owner_in(ranges, epochs, cell))
    }

    /// R97's anchor owner at the same cut used for row-cell ownership.
    pub fn unit_anchor_owner_at(&self, anchor: UnitAnchorKey, at: u64) -> Result<Owner> {
        self.owner_at(anchor.cell(), at)
    }

    /// R100 K7: the publishers are exactly the owners of the erased units' anchor cells at the predecessor.
    pub fn scoped_erase_publishers(&self, version: u64, grant: &ScopedGrantEntry) -> Result<BTreeSet<ShardId>> {
        let predecessor = version.checked_sub(1).ok_or_else(|| {
            Anomaly::from_code(crate::errors::ERASE_LEDGER, "A scoped erase has no predecessor")
        })?;
        let mut publishers = BTreeSet::new();
        for &anchor in &grant.units {
            let publisher = self.unit_anchor_owner_at(anchor, predecessor)?.shard;
            if !grant.participants.contains(&publisher.0) {
                return Err(Anomaly::from_code(crate::errors::ERASE_LEDGER,
                    "The scoped erase's anchor owner is absent from its durable participants"));
            }
            publishers.insert(publisher);
        }
        Ok(publishers)
    }

    /// The custody of `cell` at the cut `at`: [`Self::owner_at`], the `Place` that gave the owner the cell, and whether the
    /// owner has adopted it by the one rule of [`Custody`]. `roots` is the shard roots home's catalog lists, which carry
    /// the second half of the rule. The adoption counts from the version of its record: at a cut below it the owner had
    /// not adopted. Replays from the map alone, so a recovered home, a follower and the cell's hot-home replay give the
    /// verdict the shard's own readers give.
    pub fn custody_at(&self, cell: Cell, at: u64, roots: &[crate::catalog::ShardRoot]) -> Result<Custody> {
        self.custody_judged(cell, at, at, roots)
    }

    /// [`Self::custody_at`] with the adoption judged at `judged` (at or above `at`) rather than at `at` (SHARD-v2 R60 P1 §4, the
    /// owner's ruling on D′): the owner of `cell` at `at` and the `Place` at or below `at` that gave it the cell, adopted where
    /// home recorded its `Adopted` at or below `judged`, or one of `roots` lies above the `Place`. A birth at `u` that finds a
    /// cell's owner had not adopted its `Place` by `u` asks the giver, the owner just below that `Place`, and judges the giver's
    /// own adoption at `u` as well: home records an `Adopted` after the receiver's stream holds it, so a giver's record may land
    /// after it gave the cell on.
    pub fn custody_judged(&self, cell: Cell, at: u64, judged: u64, roots: &[crate::catalog::ShardRoot]) -> Result<Custody> {
        let owner = self.owner_at(cell, at)?;
        let closing = self.flushed_places.iter().find_map(|(&place, record)| match record {
            ShardRecord::FlushedPlace { places, shard, .. } if place.0 <= at && *shard == owner.shard
                && places.iter().any(|range| PlacedRange::from(range).holds(cell)) => Some(place.0),
            _ => None,
        });
        if let Some(place) = closing {
            return Ok(Custody { owner, place: Some(place), adopted: false });
        }
        if owner.shard == ShardId::HOME {
            return Ok(Custody { owner, place: None, adopted: true });
        }
        let place = self.changes(0, at).into_iter().rev()
            .find(|change| change.to == owner && change.places.iter().any(|range| range.holds(cell)))
            .map(|change| change.version);
        let adopted = place.is_none_or(|place| {
            self.adoptions.get(&owner.shard.0).and_then(|places| places.get(&place)).is_some_and(|recorded| *recorded <= judged)
                || roots.iter().any(|root| root.shard == owner.shard && root.frontier.0 > place)
        });
        Ok(Custody { owner, place, adopted })
    }

    /// Whether `shard` adopted the `Place` at `place` as of the map's version: home recorded its `Adopted`.
    pub fn adopted(&self, shard: ShardId, place: u64) -> bool {
        self.adoptions.get(&shard.0).is_some_and(|places| places.contains_key(&place))
    }

    /// The `Place` versions `shard` adopted that home recorded, in order.
    pub fn adopted_places(&self, shard: ShardId) -> impl Iterator<Item = u64> + '_ {
        self.adoptions.get(&shard.0).into_iter().flat_map(|places| places.keys().copied())
    }

    /// The owner of every cell of `place` at the map's version, in cell order: the maximal runs of one owner, which tile the
    /// place's `2^32` cells with no gap and no overlap (SHARD-v2 R57 §4). A place that was never split is one run. `Home`
    /// has no cells and names none: its owner is always home ([`Self::sole_owner`]).
    pub fn owners(&self, place: Place) -> Vec<(CellRange, Owner)> { self.owners_in(&self.ranges, &self.epochs, place) }

    /// [`Self::owners`] at the cut `at`: the place-scoped owners, each with the cells it holds, as the `Place` records at
    /// or below `at` left them.
    /// A cut below the retained trail floor is refused [`crate::errors::PLACEMENT_TRIMMED`].
    pub fn owners_at(&self, place: Place, at: u64) -> Result<Vec<(CellRange, Owner)>> {
        let (ranges, epochs) = self.maps_at(at)?;
        Ok(self.owners_in(ranges, epochs, place))
    }

    /// The one owner of the whole of `place` at the map's version, `None` where several shards own cells of it: the fast
    /// path of a place that was never split, which is every place at N = 1. `Home` is home's.
    pub fn sole_owner(&self, place: Place) -> Option<Owner> { Self::sole_of(self.owners(place), self.home(), place) }

    /// [`Self::sole_owner`] at the cut `at`. A caller whose rule holds only for a place one shard owns refuses
    /// [`crate::errors::PLACE_SPLIT`] on `None`, until the rule is written per owner.
    pub fn sole_owner_at(&self, place: Place, at: u64) -> Result<Option<Owner>> {
        Ok(Self::sole_of(self.owners_at(place, at)?, self.home(), place))
    }

    /// The one owner of the whole of `place` at the map's version, refused [`crate::errors::PLACE_SPLIT`] where several shards
    /// own cells of it. A rule that is not yet written per owner (SHARD-v2 R57 §3) asks a place its owner by this: it fails
    /// closed, retryably, instead of deciding as if one shard held what several do.
    pub fn require_sole_owner(&self, place: Place) -> Result<Owner> {
        self.sole_owner(place).ok_or_else(|| split_place(place))
    }

    /// [`Self::require_sole_owner`] at the cut `at`.
    pub fn require_sole_owner_at(&self, place: Place, at: u64) -> Result<Owner> {
        self.sole_owner_at(place, at)?.ok_or_else(|| split_place(place))
    }

    /// Whether `shard` owns the whole of `place` at the map's version. A place several shards own, `shard` among them, is
    /// refused [`crate::errors::PLACE_SPLIT`] as [`Self::require_sole_owner`] refuses it; one `shard` owns no cell of is not its.
    pub fn owns_place(&self, shard: ShardId, place: Place) -> Result<bool> {
        match self.sole_owner(place) {
            Some(owner) => Ok(owner.shard == shard),
            None if self.owners(place).iter().any(|(_, owner)| owner.shard == shard) => Err(split_place(place)),
            None => Ok(false),
        }
    }

    /// The shards that own any cell of `place` at the map's version, home alone for `Home`.
    pub fn owner_shards(&self, place: Place) -> BTreeSet<ShardId> {
        match place {
            Place::Home => BTreeSet::from([ShardId::HOME]),
            Place::At(_) => self.owners(place).into_iter().map(|(_, owner)| owner.shard).collect(),
        }
    }

    /// The shards that own any cell of `place` at the cut `at`, home alone for `Home`: the owner set a place-scoped read
    /// or a guard asks, at most the shard count.
    pub fn owner_shards_at(&self, place: Place, at: u64) -> Result<BTreeSet<ShardId>> {
        Ok(match place {
            Place::Home => BTreeSet::from([ShardId::HOME]),
            Place::At(_) => self.owners_at(place, at)?.into_iter().map(|(_, owner)| owner.shard).collect(),
        })
    }

    /// Every shard that owns cells of a split place at the map's version (SHARD-v2 R57 §5): the owners a guard over a placed
    /// table reads at `v - 1` and commits an Xact over. A place is split only where a range begins or ends inside it, so only
    /// the places at the ends of the ranges are asked; empty while no range cuts a place, as at N = 1.
    pub fn split_owners(&self) -> BTreeSet<ShardId> {
        let ends: BTreeSet<u32> = self.ranges.iter().flat_map(|(&start, &(end, _))| [(start >> 32) as u32, ((end - 1) >> 32) as u32]).collect();
        ends.into_iter().map(|place| Place::At(place.to_be_bytes())).map(|place| self.owners(place))
            .filter(|runs| runs.len() > 1).flatten().map(|(_, owner)| owner.shard).collect()
    }

    /// Whether more than one shard owns cells of `place` at the map's version.
    pub fn is_split(&self, place: Place) -> bool { self.sole_owner(place).is_none() }

    fn sole_of(mut owners: Vec<(CellRange, Owner)>, home: Owner, place: Place) -> Option<Owner> {
        match (place, owners.len()) {
            (Place::Home, _) => Some(home),
            (Place::At(_), 1) => owners.pop().map(|(_, owner)| owner),
            _ => None,
        }
    }

    fn owner_in(&self, ranges: &RangeMap, epochs: &EpochMap, cell: Cell) -> Owner {
        let Cell::At(cell) = cell else { return self.home() };
        match ranges.range(..=cell).next_back() {
            Some((_, &(end, shard))) if u128::from(cell) < end => Owner { shard: ShardId(shard), epoch: epochs.get(&shard).copied() },
            _ => self.home(),
        }
    }

    fn owners_in(&self, ranges: &RangeMap, epochs: &EpochMap, place: Place) -> Vec<(CellRange, Owner)> {
        let Some(window) = place.cells() else { return Vec::new() };
        shard_runs(ranges, window.start as u128, window.end_wide()).into_iter()
            .filter_map(|(start, end, shard)| {
                let owner = if shard == 0 { self.home() } else { Owner { shard: ShardId(shard), epoch: epochs.get(&shard).copied() } };
                CellRange::wide(start, end).map(|range| (range, owner))
            }).collect()
    }

    fn maps_at(&self, at: u64) -> Result<(&RangeMap, &EpochMap)> {
        let step = self.step_at(at)?;
        Ok(step.map_or((&self.ranges, &self.epochs), |step| (&step.ranges, &step.epochs)))
    }

    fn step_at(&self, at: u64) -> Result<Option<&PlacementStep>> {
        let steps = &self.trail.0;
        let floor = steps.first().map_or(self.version, |step| step.version);
        if at < floor {
            return Err(Anomaly::from_code(crate::errors::PLACEMENT_TRIMMED,
                "The placement map no longer holds the Place records below the cut")
                .with_context("cut", at.into()).with_context("floor", floor.into()));
        }
        Ok(steps.partition_point(|step| step.version <= at).checked_sub(1).map(|index| &steps[index]))
    }

    /// Non-home ranges at the cut, in cell order, with their exclusive end (up to `2^64`) and owner.
    pub(crate) fn cell_ranges_at(&self, at: u64) -> Result<impl Iterator<Item = (u64, u128, ShardId)> + '_> {
        let ranges = self.step_at(at)?.map_or(&self.ranges, |step| &step.ranges);
        Ok(ranges.iter().map(|(&start, &(end, shard))| (start, end, ShardId(shard))))
    }

    /// The cells `shard` owns at the cut `at`, as maximal ranges in cell order (SHARD-v2 R57 §4): for a shard other than home,
    /// its ranges joined; for home, the gaps between every other shard's, which with them tile the whole 64-bit cell space,
    /// so that table-level Coverage over every owner's answer tiles all `2^64` cells. Refused
    /// [`crate::errors::PLACEMENT_TRIMMED`] below the version the map stands at.
    pub fn cells_of_at(&self, shard: ShardId, at: u64) -> Result<Vec<CellRange>> {
        let (ranges, _) = self.maps_at(at)?;
        Ok(shard_runs(ranges, 0, TOP).into_iter().filter(|&(_, _, of)| of == shard.0)
            .filter_map(|(first, last, _)| CellRange::wide(first, last)).collect())
    }

    /// The first ownership runs of a physical scan at its retained cut.
    pub fn scan_runs_at(&self, selected: CellRange, at: u64, limit: std::num::NonZeroUsize) -> Result<Vec<(CellRange, ShardId)>> {
        let (ranges, _) = self.maps_at(at)?;
        Ok(shard_runs_in(ranges, u128::from(selected.start), selected.end_wide(), limit.get())
            .into_iter().map(|(start, end, shard)| {
                (CellRange::wide(start, end).expect("a placement run is nonempty"), ShardId(shard))
            }).collect())
    }

    /// Partitions the selected cells by their owners at the retained cut.
    /// Home owns the gaps between named shards' ranges.
    pub fn partition_cells_at(&self, selected: &CellMask, at: u64) -> Result<BTreeMap<ShardId, CellMask>> {
        let (ranges, _) = self.maps_at(at)?;
        let mut parts = BTreeMap::<ShardId, Vec<CellRange>>::new();
        for run in selected.runs() {
            for (start, end, shard) in shard_runs(ranges, u128::from(run.start), run.end_wide()) {
                let cells = CellRange::wide(start, end).expect("a placement run is a nonempty cell range");
                parts.entry(ShardId(shard)).or_default().push(cells);
            }
        }
        Ok(parts.into_iter().map(|(shard, cells)| (shard, CellMask::of(cells))).collect())
    }

    /// Every shard that owned `place` at `after` or at some version of `(after, through]` (SHARD-v2 R58): the owners a
    /// feed of that window over `place` reads, whose complete-through bounds it. A window that starts below the version
    /// the map stands at begins there, since a trimmed trail names no older owner. Home alone for a database of one
    /// shard, which folded no `Place`.
    pub fn owners_between(&self, place: Place, after: u64, through: u64) -> Result<std::collections::BTreeSet<ShardId>> {
        let floor = self.trail.0.first().map_or(self.version, |step| step.version);
        let start = after.max(floor);
        let mut owners = self.owner_shards_at(place, start)?;
        for step in self.trail.0.iter().filter(|step| start < step.version && step.version <= through) {
            owners.extend(self.owner_shards_at(place, step.version)?);
        }
        Ok(owners)
    }

    /// Every shard that owned `cell` at `after` or at some version of `(after, through]` (SHARD-v2 R61): the owners whose copy of an
    /// event of that cell a feed over that window may have to read, a retired giver included. The cell form of
    /// [`Self::owners_between`], with its flooring: a window that starts below the version the map stands at begins there. The work is
    /// one lookup per placement step in the window ([`Self::steps_between`]), never a walk of the log.
    pub fn cell_owners_between(&self, cell: Cell, after: u64, through: u64) -> Result<std::collections::BTreeSet<ShardId>> {
        let floor = self.trail.0.first().map_or(self.version, |step| step.version);
        let start = after.max(floor);
        let mut owners = std::collections::BTreeSet::from([self.owner_at(cell, start)?.shard]);
        for step in self.trail.0.iter().filter(|step| step.version > start && step.version <= through) {
            owners.insert(self.owner_at(cell, step.version)?.shard);
        }
        Ok(owners)
    }

    /// How many placement steps lie in `(after, through]`: the bound on the work of [`Self::cell_owners_between`] per cell.
    pub fn steps_between(&self, after: u64, through: u64) -> usize {
        self.trail.0.iter().filter(|step| after < step.version && step.version <= through).count()
    }

    /// Whether this map folded a `Place` at a version in `(after, through]`: a map that stands at `after` and was not handed
    /// that `Place` names its shard's cells at `through` by an older map than the cut's (SHARD-v2 R57 §4).
    pub fn placed_between(&self, after: u64, through: u64) -> bool {
        let within = |version: u64| after < version && version <= through;
        within(self.version) || self.trail.0.iter().any(|step| within(step.version))
    }

    /// The placement changes of the `Place` records at versions in `(after, through]`, in version order, each once
    /// (SHARD-v2 ix-interface 3): what a change feed emits for that window.
    /// A restored map answers from its retained trail.
    pub fn changes(&self, after: u64, through: u64) -> Vec<PlacementChange> {
        self.trail.0.iter().filter(|step| after < step.version && step.version <= through)
            .filter_map(|step| step.change.clone()).collect()
    }

    /// Owners of any selected place in the inclusive retained window, including givers that left placement.
    /// The caller checks that the requested window starts at or above the placement trail floor.
    pub fn historical_owners(
        &self, places: &BTreeSet<Place>, from: Version, to: Version,
    ) -> BTreeSet<(ShardId, Tenure)> {
        self.tenures(from, to, |ranges| {
            places.iter().flat_map(|place| match place.cells() {
                Some(cells) => Self::givers_in(ranges, cells.start, cells.end_wide()),
                None => BTreeSet::from([ShardId::HOME]),
            }).collect()
        })
    }

    /// Owners of any cell in the inclusive retained window, home included: a placed member's whole placement history, which a
    /// legal hold over that member captures (§2.10-H.19 U11). The caller checks HT first ([`Self::require_hold_trail`]).
    pub fn historical_owners_everywhere(&self, from: Version, to: Version) -> BTreeSet<(ShardId, Tenure)> {
        self.tenures(from, to, |ranges| {
            let mut owners = Self::givers_in(ranges, CellRange::ALL.start, CellRange::ALL.end_wide());
            owners.insert(ShardId::HOME);
            owners
        })
    }

    /// Each continuous tenure in the inclusive window of the shards `owners` names in each trail step's ranges.
    fn tenures(
        &self, from: Version, to: Version, owners: impl Fn(&RangeMap) -> BTreeSet<ShardId>,
    ) -> BTreeSet<(ShardId, Tenure)> {
        let mut history = BTreeSet::new();
        if from > to || from.0 < self.trail_floor() {
            return history;
        }
        let steps = &self.trail.0;
        let first = steps.partition_point(|step| step.version <= from.0);
        let ranges = first.checked_sub(1).map_or(&self.ranges, |i| &steps[i].ranges);
        let mut open: BTreeMap<_, _> = owners(ranges).into_iter().map(|shard| (shard, from)).collect();
        for step in steps[first..].iter().take_while(|step| step.version <= to.0) {
            let now = owners(&step.ranges);
            open.retain(|&shard, start| {
                if now.contains(&shard) {
                    return true;
                }
                history.insert((shard, Tenure { from: *start, to: Version(step.version - 1) }));
                false
            });
            for shard in now {
                open.entry(shard).or_insert(Version(step.version));
            }
        }
        history.extend(open.into_iter().map(|(shard, from)| (shard, Tenure { from, to })));
        history
    }

    /// The shards that own any cell in `[start, end)` now, home where no range covers it.
    fn givers(&self, start: u64, end: u128) -> impl Iterator<Item = ShardId> + '_ {
        Self::givers_in(&self.ranges, start, end).into_iter()
    }

    fn givers_in(ranges: &RangeMap, start: u64, end: u128) -> BTreeSet<ShardId> {
        shard_runs(ranges, u128::from(start), end).into_iter().map(|(_, _, shard)| ShardId(shard)).collect()
    }

    /// The shards that own any cell of `range` now, home where no range covers a cell of it: who a `Place` of `range` takes
    /// cells from, and so whose gate it joins. `Home` is home's; an empty range names none.
    pub fn range_owners(&self, range: &PlacedRange) -> BTreeSet<ShardId> {
        match range.bounds() {
            None => BTreeSet::from([ShardId::HOME]),
            Some((start, end)) if u128::from(start) < end => self.givers(start, end).collect(),
            Some(_) => BTreeSet::new(),
        }
    }

    /// The current epoch of `shard`, `None` for home and for a shard no `Place` named.
    pub fn epoch(&self, shard: ShardId) -> Option<u64> {
        if shard == ShardId::HOME { None } else { self.epochs.get(&shard.0).copied() }
    }

    /// Every shard other than home that a `Place` named, in shard order.
    pub fn shards(&self) -> impl Iterator<Item = ShardId> + '_ { self.epochs.keys().map(|&shard| ShardId(shard)) }

    /// Current independently stored counters are swept in owner order.
    pub fn counter_owners_after(&self, after: Option<ShardId>) -> impl Iterator<Item = (ShardId, uuid::Uuid)> + '_ {
        use std::ops::Bound::{Excluded, Unbounded};
        let lower = after.map_or(Unbounded, |owner| Excluded(owner.0));
        self.streams.range((lower, Unbounded)).map(|(&owner, stream)| (ShardId(owner), stream.database()))
    }

    /// The owners of a placed table at the map's version, as the deciding shard `own` asks them: every shard that owns a range,
    /// home and `own` itself. A read or a guard over a whole placed table (section coverage, a witness's parts) asks every one
    /// of them and conjoins their answers; one left out would leave its rows unseen.
    pub fn placed_table_owners(&self, own: ShardId) -> BTreeSet<ShardId> {
        self.shards().filter(|shard| !self.ranges_of(*shard).is_empty()).chain([ShardId::HOME, own]).collect()
    }

    /// Whether a non-home shard currently owns any place prefix.
    pub fn has_placed_owners(&self) -> bool { !self.ranges.is_empty() }

    /// Whether home holds every cell and every stream (SHARD-v2 §2, R46, R60 P1 §4): no shard owns a range and no shard's stream
    /// lies in a database of its own, so each merge's `Adopted` composed its giver's root into home's, and home's log answers the
    /// whole version line, the history every past owner wrote included. A parked database holds this, and so a sealed one does. A
    /// database never placed holds it trivially; the placement trail of a merged one remains.
    pub fn held_by_home(&self) -> bool {
        self.independent_streams().next().is_none() && self.shards().all(|shard| self.ranges_of(shard).is_empty())
    }

    /// The ranges `shard` owns, in cell order, each in its canonical form ([`PlacedRange::of_cells`]): `Prefixes` where a range
    /// moves whole places, `Cells` where a boundary falls inside one. Home's are every cell no other shard's range covers.
    pub fn ranges_of(&self, shard: ShardId) -> Vec<PlacedRange> {
        self.ranges.iter().filter(|(_, (_, owner))| *owner == shard.0)
            .map(|(&start, &(end, _))| PlacedRange::of_cells(start, end))
            .collect()
    }

    /// Folds the `Place` at version `at`: from it, `places` belong to `shard` under `epoch`.
    /// A range given back to home leaves the map; every other range is carved out of the ranges it overlaps. A range
    /// may begin or end inside a place, which splits it. The map stays in canonical form (no empty
    /// range, no two adjacent ranges of one owner: they are joined, ranges sorted and disjoint), whatever the configuration of
    /// the node that folds it; there is no bound on the slices of a place.
    /// A refusal leaves the map as it was.
    pub(crate) fn place(&mut self, places: &[PlacedRange], shard: ShardId, epoch: u64, at: u64) -> Result<()> {
        self.place_cells(places, shard, epoch, at, Placing::MergeIntoHome)
    }

    fn place_cells(&mut self, places: &[PlacedRange], shard: ShardId, epoch: u64, at: u64, placing: Placing) -> Result<()> {
        if at <= self.version {
            return Err(Anomaly::from_code(crate::errors::TRANSACTION_ORDER, "A Place folds above the placement map's version"));
        }
        let invalid = |message: &str| Anomaly::from_code(crate::errors::PLACEMENT_INVALID, message.to_owned());
        if shard.0 == rtdb_history::frame_header::FrameStream::CONTROL_ORDINAL {
            return Err(invalid("A Place cannot name the reserved Control stream"));
        }
        if shard != ShardId::HOME && self.epochs.get(&shard.0).is_some_and(|current| epoch < *current) {
            return Err(invalid("A Place names an epoch below the shard's current one"));
        }
        let mut next = self.ranges.clone();
        let mut moved = Vec::new();
        let mut changed_owners = Vec::new();
        let mut from = BTreeSet::new();
        for range in places {
            let (start, end) = match *range {
                PlacedRange::Home if shard == ShardId::HOME => continue,
                PlacedRange::Home => return Err(invalid("Home stays with home")),
                PlacedRange::Prefixes { .. } | PlacedRange::Cells { .. } => range.bounds().ok_or_else(|| invalid("Home stays with home"))?,
            };
            if u128::from(start) >= end {
                return Err(invalid("A Place names an empty cell range"));
            }
            let mut changed = false;
            for giver in self.givers(start, end) {
                changed |= giver != shard;
                from.insert(giver);
            }
            if changed {
                changed_owners.push((start, end));
            }
            moved.push(*range);
            carve(&mut next, start, end);
            if shard != ShardId::HOME {
                next.insert(start, (end, shard.0));
                join(&mut next, start);
            }
        }
        let trail = Arc::make_mut(&mut self.trail.0);
        if trail.is_empty() {
            trail.push(PlacementStep { version: self.version, ranges: self.ranges.clone(), epochs: self.epochs.clone(), change: None });
        }
        // A `Place` that gives home a shard's last cells is a merge (SHARD-v2 R60 P1 §4 P2′): the shard's own database is the giver
        // the merge retires, recorded with the `Place`'s version.
        if shard == ShardId::HOME && matches!(placing, Placing::MergeIntoHome) {
            for giver in from.iter().filter(|giver| **giver != ShardId::HOME) {
                let emptied = !next.values().any(|(_, owner)| *owner == giver.0);
                if let Some(stream) = self.streams.get(&giver.0).filter(|_| emptied) {
                    Arc::make_mut(&mut self.merged).entry(stream.database).or_insert(MergedStream { shard: giver.0, since: stream.since, place: at, ended: None });
                }
                // R79 §3.1: a merge fences the giver it empties at its final version.
                if emptied {
                    self.merge_fence(*giver, at);
                }
            }
        }
        Arc::make_mut(&mut self.scopes).displace_binding_premises(&changed_owners);
        self.ranges = next;
        let previous = self.epochs.get(&shard.0).copied();
        self.placed_epoch(shard, previous, epoch, at);
        if shard != ShardId::HOME {
            if self.epochs.get(&shard.0).is_some_and(|current| epoch > *current) {
                Arc::make_mut(&mut self.fences).insert(shard.0, at);
            }
            self.epochs.insert(shard.0, epoch);
            self.refresh_owner(shard.0);
        }
        self.version = at;
        let to = Owner { shard, epoch: self.epoch(shard) };
        let change = (!moved.is_empty()).then(|| PlacementChange { version: at, places: moved, from, to });
        Arc::make_mut(&mut self.trail.0).push(PlacementStep { version: at, ranges: self.ranges.clone(), epochs: self.epochs.clone(), change });
        Ok(())
    }

    /// Seats `shard`'s writer on `node`, in the record that just placed it: a seat of a shard no `Place` named, of home, or
    /// of no node is refused.
    fn seat(&mut self, shard: ShardId, node: &str) -> Result<()> {
        if shard == ShardId::HOME || node.is_empty() || !self.epochs.contains_key(&shard.0) {
            return Err(Anomaly::from_code(crate::errors::PLACEMENT_INVALID, "A seat names a node and a placed shard other than home"));
        }
        Arc::make_mut(&mut self.seats).insert(shard.0, node.to_owned());
        Ok(())
    }

    fn home(&self) -> Owner { Owner { shard: ShardId::HOME, epoch: None } }
}

impl ShardPlacement {
    /// Folds the SHARD-v1 record of the frame at version `at` (Pass B §3.4, SHARD-v1 §9, V7): a `Place`, `Prepare`,
    /// `Stream` or `Mark` changes the map, and every other shard record leaves it as it was. A refusal leaves
    /// the map as it was.
    pub fn fold_record(&self, record: &ShardRecord, at: u64) -> Result<Self> {
        self.fold_frame(record, at, false)
    }

    pub(super) fn fold_control_frame(&self, record: &ShardRecord, at: u64) -> Result<Self> {
        if self.is_absent() || !record.is_control_entry() {
            return Err(Anomaly::from_code(crate::errors::FOLD_MISMATCH, "A Control frame requires a prepared home and a placement-control record"));
        }
        self.fold_frame(record, at, true)
    }

    fn fold_frame(&self, record: &ShardRecord, at: u64, control: bool) -> Result<Self> {
        let mut next = self.clone();
        match record {
            ShardRecord::CutoverChecked { time } => next.fold_xact_cutover(Version(at), *time)?,
            ShardRecord::Place { places, shard, epoch, seat } => {
                next.place(&places.iter().map(PlacedRange::from).collect::<Vec<_>>(), *shard, *epoch, at)?;
                if let Some(seat) = seat {
                    next.seat(*shard, seat)?;
                }
                // SHARD-v2 §5.1 K1 (R56): from the first `Place` on an erase by unit is a scoped `Xact`, for good.
                next.scopes = Arc::new(next.scopes.registered(Registration::Placed));
                next.push_trail(rtdb_history::mark_fold::TrailKind::Place, at);
            }
            ShardRecord::FlushedPlace { .. } => next.fold_flushed_place(record, at)?,
            ShardRecord::AdoptedRoots { place, givers } => {
                next.require_flushed_place(Version(*place), ShardId::HOME, givers)?;
                Arc::make_mut(&mut next.flushed_places).remove(&Version(*place));
            }
            ShardRecord::Prepare { shard, database, capacity } => {
                let capacity = NonZeroU32::new(*capacity).filter(|width| shard.0 < width.get())
                    .ok_or_else(|| invalid_snapshot("A Prepare requires a capacity that includes its receiver"))?;
                if next.capacity.is_some_and(|held| held != capacity) {
                    return Err(invalid_snapshot("A Prepare cannot change Home's capacity"));
                }
                next.prepare(*shard, database.into_bytes(), at)?;
                next.capacity = Some(capacity);
                // SHARD-v2 §5.1 K3 (R56): from the first split's `Prepare` on every write and stage registers, for good.
                next.scopes = Arc::new(next.scopes.registered(Registration::Scanning));
            }
            ShardRecord::ScanCovered { places } => {
                if !next.scopes.registers() {
                    return Err(invalid_snapshot("First-split coverage follows the first Prepare"));
                }
                let added = FirstSplitCoverage::from_places(places)?;
                let coverage = Arc::make_mut(&mut next.mark_fold.first_split_coverage);
                coverage.home |= added.home;
                coverage.cells = coverage.cells.union(&added.cells);
            }
            ShardRecord::Stream { shard, database } => {
                next.stream(*shard, database.into_bytes(), at)?;
                next.push_trail(rtdb_history::mark_fold::TrailKind::Stream, at);
            }
            ShardRecord::Mark { w, lease_v, lease_t, lease_r, last_grant, issued, home_epoch, fold, time_floor, tenure_from } => {
                let lease = VersionLease { through_version: *lease_v, through_micros: *lease_t, through_reservation: *lease_r };
                if control {
                    // R87 X.36.1: a Control Mark keeps its Control position `at`; `w` is the cut it certifies, at or below that
                    // position and never below an earlier Mark's cut.
                    if *w > at || self.mark_w.is_some_and(|held| *w < held) {
                        return Err(Anomaly::from_code(crate::errors::FOLD_MISMATCH,
                            "A Control Mark certifies a cut at or below its header version and at or above the previous Mark's"));
                    }
                    next.control_tenure(*home_epoch, *tenure_from)?;
                    next.mark_grants(*w, last_grant);
                } else {
                    if tenure_from.is_some() {
                        return Err(Anomaly::from_code(crate::errors::FOLD_MISMATCH, "An explicit Mark tenure start requires Control"));
                    }
                    next.mark_step(*w, lease, last_grant, issued, *home_epoch, at)?;
                }
                // R79 §3.1, CR6: the fold is a function of home's log; a Mark whose digest is not the one this replay
                // computes is a writer fault.
                let (fold_lease_v, fold_lease_t) = if control {
                    next.lease.map_or((0, 0), |lease| (lease.through_version, lease.through_micros))
                } else {
                    (*lease_v, *lease_t)
                };
                let opening = next.mark_fold(*w, fold_lease_v, fold_lease_t, *home_epoch);
                if opening.digest() != *fold {
                    return Err(Anomaly::from_code(crate::errors::FOLD_MISMATCH, format!(
                        "The Mark at version {at} commits to a fold this replay of home's log does not compute",
                    )));
                }
                if next.mark_w == Some(*w) {
                    next.mark_fold.time_floor = *time_floor;
                }
                if opening.placed_from > 0 {
                    next.retain_mark_opening(opening);
                }
            }
            ShardRecord::Lease { lease_v, lease_t, lease_r, issued, home_epoch, tenure_from } => {
                if !control {
                    return Err(Anomaly::from_code(crate::errors::PLACEMENT_INVALID, "A Lease must be on Control"));
                }
                next.control_tenure(*home_epoch, *tenure_from)?;
                next.lease_step(VersionLease { through_version: *lease_v, through_micros: *lease_t, through_reservation: *lease_r }, issued);
            }
            ShardRecord::FenceIntent { shard, epoch, .. } => {
                if !control || !next.registers_units() || *epoch == 0
                    || next.epoch(*shard) != Some(*epoch)
                    || !fenceable_stream(*shard, next.stream_of(*shard).is_some(), &next.ranges)
                {
                    return Err(Anomaly::from_code(crate::errors::PLACEMENT_INVALID,
                        "A FenceIntent belongs to the current epoch of a placed owner on Home Control"));
                }
                Arc::make_mut(&mut next.fence_intents).insert(shard.0, *epoch);
            }
            ShardRecord::LossBatch { .. } | ShardRecord::LossOwnerDecided { .. } => {
                if !control || !next.scopes_erasure() {
                    return Err(Anomaly::from_code(crate::errors::PLACEMENT_INVALID,
                        "Owner loss batches and decisions require placed Home Control"));
                }
            }
            ShardRecord::Adoption { place, shard } => next.adoption(*shard, *place, at)?,
            ShardRecord::Xact { .. } | ShardRecord::Held { .. } | ShardRecord::Copy { .. } | ShardRecord::Adopted { .. } => {}
            // SHARD-v2 R60 L1: a declared loss changes no placement; home holds the pause it begins, and a resumed home derives it
            // again from the lost database's ended head.
            // R79 §3.1: it is a trail leaf, and sets the restoring bound the certificate's `known_loss` is judged by.
            ShardRecord::ShardLossDeclared { c0, .. } => {
                next.declared_loss(*c0, at);
                next.push_trail(rtdb_history::mark_fold::TrailKind::ShardLossDeclared, at);
            }
            ShardRecord::ShardSuccession { shard, database, epoch, cut: _ } => {
                let previous = next.epochs.get(&shard.0).copied();
                next.succeed(*shard, database.into_bytes(), *epoch, at)?;
                if previous != Some(*epoch) {
                    next.push_trail(rtdb_history::mark_fold::TrailKind::ShardSuccession, at);
                }
            }
            // R79 §3.2 (S2): an owner segment indexes only under its shard's current epoch, as the prefix it follows decides it: one
            // whose epoch a fence overtook before it landed indexes nothing (home answers its writer refused), so a zombie seat's
            // segment is never registered. It is no trail leaf: a segment is judged under the judging Mark (S1).
            ShardRecord::OwnerSegment { shard, epoch, segment, genesis_digest, base_lsn } => {
                if *shard != ShardId::HOME && next.epochs.get(&shard.0) == Some(epoch)
                    && !next.has_fence_intent(*shard, *epoch)
                {
                    next = next.with_segment(rtdb_history::mark_fold::SegmentEntry {
                        shard: shard.0, epoch: *epoch, base_lsn: *base_lsn, segment: *segment, genesis_digest: *genesis_digest,
                    });
                }
            }
            ShardRecord::Reservation { sequence, event } => next.reservation(*sequence, event)?,
            ShardRecord::ScopedGrant { v, coordinator, participants, scope, marked } => {
                let entry = ScopedGrantEntry {
                    coordinator: coordinator.0, participants: participants.iter().map(|shard| shard.0).collect(),
                    units: scope.units.clone(), plan: scope.plan, resolves: scope.resolves,
                };
                next.scopes = Arc::new(next.scopes.granted(*v, entry, *marked));
            }
        }
        Ok(next)
    }
}

impl ShardPlacement {
    pub(super) fn snapshot_sections(&self, history_floor: u64) -> Result<Vec<Section>> {
        self.require_hold_trail(history_floor)?;
        self.trim_hold_trail(history_floor, history_floor).encode_sections()
    }

    fn encode_sections(&self) -> Result<Vec<Section>> {
        let mut sections = vec![Framed::encode(&self.placement_snapshot()?)?.into_untyped()];
        if self.version != 0 && !self.trail.0.is_empty() {
            sections.push(Framed::encode(&PlacementTrailSnapshot(self.trail.snapshot()))?.into_untyped());
        }
        Ok(sections)
    }

    pub(super) fn restore_sections(sections: &Entry) -> Result<Self> {
        if let Some(placement) = sections.section(PlacementSnapshot::NAME) {
            let trail = sections.section(PlacementTrailSnapshot::NAME);
            if placement.bytes().len().saturating_add(trail.map_or(0, |section| section.bytes().len())) > MAX_PLACEMENT_SNAPSHOT_BYTES {
                return Err(invalid_snapshot("The placement snapshot is over its byte budget"));
            }
            let PlacementSnapshot(snapshot) = placement.decode()?;
            let trail = trail.map(Section::decode::<PlacementTrailSnapshot>).transpose()?.map(|trail| trail.0);
            Self::from_snapshot(snapshot, trail)
        } else if sections.section(PlacementTrailSnapshot::NAME).is_some() {
            Err(broken_trail("A placement trail requires its placement snapshot"))
        } else {
            Ok(Self::default())
        }
    }

    /// The placement returned by the pool seat protocol, with every retained trail step.
    pub fn encode_placement(&self) -> Result<Vec<u8>> {
        Entry::new(self.encode_sections()?)?.encode()
    }

    /// Reads the pool seat protocol's placement and trail together.
    pub fn decode_placement(bytes: &[u8]) -> Result<Self> {
        let sections = Entry::try_decode(bytes)?;
        if sections.section(PlacementSnapshot::NAME).is_none() {
            return Err(invalid_snapshot("The seat reply has no placement snapshot"));
        }
        Self::restore_sections(&sections)
    }

    /// Empty topology and an empty reservation journal need no snapshot.
    pub(super) fn snapshot_is_absent(&self) -> bool {
        ShardPlacement::is_absent(self) && self.reservations.is_empty() && self.reservation_redemptions.is_empty()
            && self.reservation_fence.is_none()
    }
}

/// The checkpoint family for the current placement map and reservation journal.
pub struct PlacementSnapshot(pub(super) proto::ShardPlacementSnapshot);

impl Schema for PlacementSnapshot {
    const NAME: &'static str = SHARD_PLACEMENT_SNAPSHOT_NAME;
    const ID: SchemaId = SHARD_PLACEMENT_SNAPSHOT_ID;

    fn encode(&self) -> Result<Vec<u8>> { Ok(self.0.encode_to_vec()) }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        if bytes.len() > MAX_PLACEMENT_SNAPSHOT_BYTES {
            return Err(invalid_snapshot("The placement snapshot is over its byte budget"));
        }
        let snapshot = proto::ShardPlacementSnapshot::decode(bytes).map_err(|error| invalid_snapshot(error.to_string()))?;
        Ok(Self(snapshot))
    }
}

/// The lazy checkpoint family for the retained states of a placed database.
pub struct PlacementTrailSnapshot(proto::PlacementTrailSnapshot);

impl Schema for PlacementTrailSnapshot {
    const NAME: &'static str = PLACEMENT_TRAIL_NAME;
    const ID: SchemaId = PLACEMENT_TRAIL_ID;

    fn encode(&self) -> Result<Vec<u8>> { Ok(self.0.encode_to_vec()) }

    fn try_decode(bytes: &[u8]) -> Result<Self> {
        proto::PlacementTrailSnapshot::decode(bytes).map(Self)
            .map_err(|_| broken_trail("The placement trail does not decode"))
    }
}

// Home Controls wrap the existing Mark bytes without changing the placement descriptor.
// The leading zero is outside the Mark fold's state version.
const FENCE_INTENTS_PREFIX: &[u8] = b"\0fence-intents\0";
const FLUSHED_PLACES_PREFIX: &[u8] = b"\0flushed-places\0";

#[derive(Message)]
struct ControlSnapshot {
    #[prost(bytes, tag = "1")]
    mark: Vec<u8>,
    #[prost(bool, tag = "2")]
    cutover_checked: bool,
    #[prost(message, repeated, tag = "3")]
    fence_intents: Vec<proto::ShardEpochEntry>,
    #[prost(uint64, optional, tag = "4")]
    cutover_at: Option<u64>,
    #[prost(sint64, optional, tag = "5")]
    cutover_time: Option<i64>,
}

#[derive(Message)]
struct FlushedPlacesSnapshot {
    #[prost(bytes, tag = "1")]
    placement_control: Vec<u8>,
    #[prost(message, repeated, tag = "2")]
    entries: Vec<FlushedPlaceSnapshot>,
}

#[derive(Message)]
struct FlushedPlaceSnapshot {
    #[prost(uint64, tag = "1")]
    at: u64,
    #[prost(bytes, tag = "2")]
    record: Vec<u8>,
}

impl ShardPlacement {
    fn placement_snapshot(&self) -> Result<PlacementSnapshot> {
        let stream = |(&shard, stream): (&u32, &OwnStream)| proto::OwnStreamEntry {
            shard: Some(shard), database: Some(stream.database.to_vec()), since: Some(stream.since),
        };
        let flushed_places = self.flushed_places.iter().map(|(at, record)| Ok(FlushedPlaceSnapshot {
            at: at.0, record: record.encode()?,
        })).collect::<Result<Vec<_>>>()?;
        let mut snapshot = proto::ShardPlacementSnapshot {
            version: Some(self.version),
            ranges: Vec::new(),
            cells: encode_cells(&self.ranges),
            epochs: self.epochs.iter().map(|(&shard, &epoch)| proto::ShardEpochEntry { shard: Some(shard), epoch: Some(epoch) }).collect(),
            streams: self.streams.iter().map(stream).collect(),
            prepared: self.prepared.iter().map(stream).collect(),
            capacity: self.capacity.map(NonZeroU32::get),
            lease: self.lease.map(|lease| proto::VersionLeaseEntry {
                through_version: Some(lease.through_version), through_micros: Some(lease.through_micros),
                through_reservation: (lease.through_reservation > 0).then_some(lease.through_reservation),
            }),
            mark_w: self.mark_w,
            last_grants: self.last_grants.iter().map(|(&shard, &version)| proto::LastGrantEntry { shard: Some(shard), version: Some(version) }).collect(),
            issued: self.issued.iter().map(|(&shard, &version)| proto::LastGrantEntry { shard: Some(shard), version: Some(version) }).collect(),
            fences: self.fences.iter().map(|(&shard, &version)| proto::ShardFenceEntry { shard: Some(shard), version: Some(version) }).collect(),
            erased_units: self.erased_units.iter().map(|(digest, &version)| proto::ErasedUnitEntry {
                digest: Some(digest.to_vec()), version: Some(version),
            }).collect(),
            seats: self.seats.iter().map(|(&shard, node)| proto::ShardSeatEntry { shard: Some(shard), node: Some(node.clone()) }).collect(),
            retired: self.retired.iter().flat_map(|(&shard, databases)| databases.iter().map(move |database| proto::RetiredStreamEntry {
                shard: Some(shard), database: Some(database.to_vec()),
            })).collect(),
            adoptions: self.adoptions.iter().flat_map(|(&shard, places)| places.iter().map(move |(&place, &at)| proto::AdoptionEntry {
                shard: Some(shard), place: Some(place), at: Some(at),
            })).collect(),
            reservations: self.reservations.iter().map(|(&sequence, turn)| proto::ReservationEntry {
                sequence: Some(sequence), principal: Some(turn.principal.to_vec()), requirement: turn.requirement.encode(),
                lapse: Some(turn.lapse), footprint: Some(turn.footprint.clone()),
            }).collect(),
            // The anchors are not snapshotted: a root names them on an anchor-table page (SHARD-v2 §5.1 §2).
            registration: self.scopes.registration().code(),
            markers: self.scopes.markers().iter().map(|(unit, place)| proto::UnitMarkerEntry {
                unit: Some(unit.to_vec()), place: Some(place_bytes(*place)),
            }).collect(),
            binding_premises: self.scopes.binding_premises().iter().map(|(point, unit)| proto::BindingPremiseEntry {
                cell: Some(point.cell), subject: Some(point.subject.to_vec()), unit: Some(unit.bytes()),
            }).collect(),
            scoped_grants: self.scopes.grants().iter().map(|(&v, grant)| proto::ScopedGrantEntry {
                v: Some(v), coordinator: Some(grant.coordinator), participants: grant.participants.iter().copied().collect(),
                units: grant.units.iter().map(|unit| unit.digest().0.to_vec()).collect(),
                unit_cells: grant.units.iter().map(|unit| unit.cell_number()).collect(), plan: Some(grant.plan.to_vec()),
                issuer: grant.resolves.map(|(issuer, _)| issuer.to_vec()), position: grant.resolves.map(|(_, position)| position),
            }).collect(),
            reservation_redemptions: self.reservation_redemptions.iter().map(|(conflict, receipt)| proto::ReservationRedemptionEntry {
                predecessor: Some(conflict.predecessor), attempt: Some(conflict.attempt.to_vec()), sequence: Some(receipt.sequence),
                lapse: Some(receipt.lapse), lease_micros: Some(receipt.lease_micros), principal: receipt.principal.map(|principal| principal.to_vec()),
            }).collect(),
            reservation_fence: self.reservation_fence.map(|fence| proto::ReservationFenceEntry {
                through: Some(fence.through), marker: Some(fence.marker), cap: Some(fence.cap), cap_time: fence.cap_time,
            }),
            merged: self.merged.iter().map(|(database, merged)| proto::MergedStreamEntry {
                shard: Some(merged.shard), database: Some(database.to_vec()), since: Some(merged.since), place: Some(merged.place),
                ended: merged.ended,
            }).collect(),
            mark_fold: (self.registers_units() || !self.mark_fold.is_empty()).then(|| {
                let mark = self.mark_fold.encode();
                if !self.fence_intents.is_empty() || self.xact_cutover.is_some() {
                    let control = ControlSnapshot {
                        mark,
                        cutover_checked: self.xact_cutover.is_some(),
                        fence_intents: self.fence_intents.iter().map(|(&shard, &epoch)| proto::ShardEpochEntry {
                            shard: Some(shard), epoch: Some(epoch),
                        }).collect(),
                        cutover_at: self.xact_cutover.map(|(at, _)| at.0),
                        cutover_time: self.xact_cutover.map(|(_, time)| time.0),
                    };
                    [FENCE_INTENTS_PREFIX, control.encode_to_vec().as_slice()].concat()
                } else {
                    mark
                }
            }),
        };
        if !flushed_places.is_empty() {
            let extended = FlushedPlacesSnapshot { placement_control: snapshot.mark_fold.take().unwrap_or_default(), entries: flushed_places };
            snapshot.mark_fold = Some([FLUSHED_PLACES_PREFIX, extended.encode_to_vec().as_slice()].concat());
        }
        Ok(PlacementSnapshot(snapshot))
    }

    /// Validates the current map and restores the trail against that map.
    fn from_snapshot(snapshot: proto::ShardPlacementSnapshot, trail: Option<proto::PlacementTrailSnapshot>) -> Result<Self> {
        if !snapshot.ranges.is_empty() {
            return Err(invalid_snapshot("A placement snapshot of cells holds no prefix range"));
        }
        let field = |name: &str| invalid_snapshot(format!("The placement snapshot requires {name}"));
        let not_home = |shard: u32| if shard == ShardId::HOME.0 { Err(invalid_snapshot("Home's placement is implicit")) } else { Ok(shard) };
        let ranges = snapshot_cells(snapshot.cells)?;
        let epochs = snapshot_epochs(snapshot.epochs)?;
        let streams = |entries: Vec<proto::OwnStreamEntry>| {
            let mut streams = BTreeMap::new();
            for entry in entries {
                let shard = not_home(entry.shard.ok_or_else(|| field("a stream's shard"))?)?;
                let database = entry.database.and_then(|bytes| bytes.try_into().ok()).ok_or_else(|| field("a 16-byte stream database"))?;
                let stream = OwnStream { database, since: entry.since.ok_or_else(|| field("a stream's version"))? };
                if streams.insert(shard, stream).is_some() {
                    return Err(invalid_snapshot("A shard has one stream"));
                }
            }
            Ok(streams)
        };
        let seats = snapshot_seats(snapshot.seats, &epochs)?;
        let mut retired = BTreeMap::<u32, BTreeSet<[u8; 16]>>::new();
        for entry in snapshot.retired {
            let shard = not_home(entry.shard.ok_or_else(|| field("a retired stream's shard"))?)?;
            let database: [u8; 16] = entry.database.and_then(|bytes| bytes.try_into().ok()).ok_or_else(|| field("a 16-byte retired database"))?;
            if database == [0; 16] || !retired.entry(shard).or_default().insert(database) {
                return Err(invalid_snapshot("A shard retires a database once, and never the nil id"));
            }
        }
        let mut merged = BTreeMap::<[u8; 16], MergedStream>::new();
        for entry in snapshot.merged {
            let shard = not_home(entry.shard.ok_or_else(|| field("a merged stream's shard"))?)?;
            let database: [u8; 16] = entry.database.and_then(|bytes| bytes.try_into().ok()).ok_or_else(|| field("a 16-byte merged database"))?;
            let stream = MergedStream {
                shard, since: entry.since.ok_or_else(|| field("a merged stream's version"))?,
                place: entry.place.ok_or_else(|| field("a merge's Place"))?, ended: entry.ended,
            };
            if database == [0; 16] || stream.place <= stream.since || stream.ended.is_some_and(|ended| ended <= stream.place)
                || stream.ended.is_some() != retired.get(&shard).is_some_and(|databases| databases.contains(&database))
                || merged.insert(database, stream).is_some()
            {
                return Err(invalid_snapshot("A merge retires a database once, above its Place, and the ended ones are retired"));
            }
        }
        let mut adoptions = BTreeMap::<u32, BTreeMap<u64, u64>>::new();
        for entry in snapshot.adoptions {
            let shard = not_home(entry.shard.ok_or_else(|| field("an adoption's shard"))?)?;
            let place = entry.place.ok_or_else(|| field("an adoption's place"))?;
            let at = entry.at.ok_or_else(|| field("an adoption's record version"))?;
            if !epochs.contains_key(&shard) || place >= at || adoptions.entry(shard).or_default().insert(place, at).is_some() {
                return Err(invalid_snapshot("A placed shard adopts a Place once, below the record that says so"));
            }
        }
        let mut reservations = BTreeMap::<u64, LiveReservation>::new();
        for entry in snapshot.reservations {
            let sequence = entry.sequence.filter(|sequence| *sequence > 0).ok_or_else(|| field("a reservation's sequence above 0"))?;
            let turn = LiveReservation {
                principal: entry.principal.and_then(|bytes| bytes.try_into().ok()).ok_or_else(|| field("a 32-byte reservation principal"))?,
                requirement: rtdb_value::reservation::Requirement::decode(&entry.requirement)
                    .map_err(|_| field("a canonical R68 reservation requirement"))?,
                lapse: entry.lapse.ok_or_else(|| field("a reservation's lapse"))?,
                footprint: entry.footprint.ok_or_else(|| field("a reservation's footprint"))?,
                lease_micros: None,
            };
            if turn.footprint.len() as u64 > rtdb_typed::reservation::MAX_FOOTPRINT_BYTES || reservations.insert(sequence, turn).is_some() {
                return Err(invalid_snapshot("A reservation is held once, within its footprint's byte budget"));
            }
        }
        let mut reservation_redemptions = BTreeMap::new();
        let mut redeemed_turns = BTreeSet::new();
        for entry in snapshot.reservation_redemptions {
            let conflict = rtdb_typed::reservation::ConflictId {
                predecessor: entry.predecessor.ok_or_else(|| field("a redemption's predecessor"))?,
                attempt: entry.attempt.and_then(|bytes| bytes.try_into().ok()).ok_or_else(|| field("a 32-byte redemption attempt"))?,
            };
            let receipt = ReservationRedemption {
                sequence: entry.sequence.filter(|sequence| *sequence > 0).ok_or_else(|| field("a redemption's sequence above 0"))?,
                lapse: entry.lapse.ok_or_else(|| field("a redemption's lapse"))?,
                lease_micros: entry.lease_micros.filter(|lease| *lease > 0).ok_or_else(|| field("a redemption's positive lease"))?,
                principal: entry.principal.map(|bytes| bytes.try_into().map_err(|_| field("a 32-byte redemption principal"))).transpose()?,
            };
            if !redeemed_turns.insert(receipt.sequence) || reservation_redemptions.insert(conflict, receipt).is_some() {
                return Err(invalid_snapshot("A conflict and its turn can be redeemed only once"));
            }
            if let Some(turn) = reservations.get_mut(&receipt.sequence) {
                if turn.lapse != receipt.lapse {
                    return Err(invalid_snapshot("A redeemed turn keeps its original lapse"));
                }
                turn.lease_micros = Some(receipt.lease_micros);
            }
        }
        let reservation_fence = snapshot.reservation_fence.map(|fence| Ok::<_, Anomaly>(rtdb_typed::reservation::RestoreFence {
            through: fence.through.ok_or_else(|| field("a reservation fence's sequence"))?,
            marker: fence.marker.ok_or_else(|| field("a reservation fence's restore marker"))?,
            cap: fence.cap.ok_or_else(|| field("a reservation fence's cut"))?,
            cap_time: fence.cap_time,
        })).transpose()?;
        if reservation_fence.is_some_and(|fence| reservations.keys().next().is_some_and(|&first| first <= fence.through)) {
            return Err(invalid_snapshot("No live reservation lies at or below the restore fence"));
        }
        let own_streams = streams(snapshot.streams)?;
        let mut fence_intents = BTreeMap::new();
        let mut flushed_places = BTreeMap::new();
        let (mark_fold, xact_cutover) = match snapshot.mark_fold {
            Some(bytes) => {
                let extended = bytes.strip_prefix(FLUSHED_PLACES_PREFIX).map(FlushedPlacesSnapshot::decode)
                    .transpose().map_err(|error| invalid_snapshot(error.to_string()))?;
                if let Some(extended) = &extended {
                    if snapshot.registration.is_none() || extended.entries.is_empty() {
                        return Err(invalid_snapshot("A flushed Place checkpoint requires a prepared database and its pending Places"));
                    }
                    for entry in &extended.entries {
                        let record = ShardRecord::try_decode(&entry.record)?;
                        if !matches!(record, ShardRecord::FlushedPlace { .. })
                            || entry.at == 0 || Some(entry.at) > snapshot.version
                            || flushed_places.insert(Version(entry.at), record).is_some()
                        {
                            return Err(invalid_snapshot("A flushed Place checkpoint must contain one entry per Place at or below its cut"));
                        }
                    }
                }
                let bytes = extended.as_ref().map_or(bytes.as_slice(), |extended| extended.placement_control.as_slice());
                let control = bytes.strip_prefix(FENCE_INTENTS_PREFIX).map(ControlSnapshot::decode)
                    .transpose().map_err(|error| invalid_snapshot(error.to_string()))?;
                let mut cutover = None;
                if let Some(control) = &control {
                    cutover = match (control.cutover_checked, control.cutover_at, control.cutover_time) {
                        (false, None, None) => None,
                        (true, Some(at), Some(time)) if at > 0 => Some((Version(at), Timestamp(time))),
                        _ => return Err(invalid_snapshot("A checked Xact cutover needs its version and time")),
                    };
                    if snapshot.registration.is_none() || (control.fence_intents.is_empty() && cutover.is_none()) {
                        return Err(invalid_snapshot("A Home Control snapshot needs a prepared database and a control"));
                    }
                    for entry in &control.fence_intents {
                        let shard = not_home(entry.shard.ok_or_else(|| field("a fence intent's shard"))?)?;
                        let epoch = entry.epoch.filter(|epoch| *epoch > 0).ok_or_else(|| field("a fence intent's positive epoch"))?;
                        if epochs.get(&shard) != Some(&epoch)
                            || !fenceable_stream(ShardId(shard), own_streams.contains_key(&shard), &ranges)
                            || fence_intents.insert(shard, epoch).is_some()
                        {
                            return Err(invalid_snapshot("A fence intent names one current placed owner epoch"));
                        }
                    }
                }
                let mark_bytes = control.as_ref().map_or(bytes, |control| control.mark.as_slice());
                let mark = MarkFoldState::decode(mark_bytes)
                    .ok_or_else(|| invalid_snapshot("The placement snapshot's Mark fold does not decode"))?;
                (mark, cutover)
            }
            None if snapshot.registration.is_some() => return Err(invalid_snapshot("A prepared placement requires its Mark fold")),
            None => (MarkFoldState::default(), None),
        };
        if *mark_fold.first_split_coverage != FirstSplitCoverage::default() && snapshot.registration.is_none() {
            return Err(invalid_snapshot("Only a prepared database has first-split coverage"));
        }
        if mark_fold.time_floor.is_some() && snapshot.mark_w.is_none() {
            return Err(invalid_snapshot("The Mark time floor requires a Mark version"));
        }
        let erased_units = erased_units(snapshot.erased_units)?;
        let scopes = unit_scopes(snapshot.registration, snapshot.markers, snapshot.scoped_grants, snapshot.binding_premises, &erased_units)?;
        if xact_cutover.is_some() && !scopes.registers() {
            return Err(invalid_snapshot("Only a prepared database records an Xact cutover check"));
        }
        let capacity = snapshot.capacity.map(|width| NonZeroU32::new(width)
            .filter(|width| width.get() > 1)
            .ok_or_else(|| invalid_snapshot("A prepared Home's capacity includes at least two shards")))
            .transpose()?;
        if scopes.registration() == Registration::Scanning && capacity.is_none() {
            return Err(invalid_snapshot("A first-split checkpoint requires the Prepare capacity"));
        }
        let version = snapshot.version.ok_or_else(|| field("its version"))?;
        let trail = PlacementTrail::restore(trail, version, &ranges, &epochs)?;
        Ok(Self {
            version,
            ranges,
            epochs,
            streams: Arc::new(own_streams),
            prepared: Arc::new(streams(snapshot.prepared)?),
            capacity,
            lease: snapshot.lease.map(|lease| Ok::<_, Anomaly>(VersionLease {
                through_version: lease.through_version.ok_or_else(|| field("a lease's version"))?,
                through_micros: lease.through_micros.ok_or_else(|| field("a lease's time"))?,
                through_reservation: lease.through_reservation.unwrap_or(0),
            })).transpose()?,
            mark_w: snapshot.mark_w,
            last_grants: versions_by_shard(snapshot.last_grants.into_iter().map(|entry| (entry.shard, entry.version)), "a last grant")?,
            issued: versions_by_shard(snapshot.issued.into_iter().map(|entry| (entry.shard, entry.version)), "an issued bound")?,
            fences: Arc::new(versions_by_shard(snapshot.fences.into_iter().map(|entry| (entry.shard, entry.version)), "a fence")?.into_iter().collect()),
            fence_intents: Arc::new(fence_intents),
            erased_units: Arc::new(erased_units),
            scopes: Arc::new(scopes),
            reservation_redemptions: Arc::new(reservation_redemptions),
            reservation_fence,
            seats: Arc::new(seats),
            reservations: Arc::new(reservations),
            retired: Arc::new(retired),
            merged: Arc::new(merged),
            adoptions: Arc::new(adoptions),
            mark_fold,
            owner_index: mark_fold::OwnerIndex::default(),
            xact_cutover,
            flushed_places: Arc::new(flushed_places),
            trail,
        })
    }
}

impl PlacementTrail {
    fn snapshot(&self) -> proto::PlacementTrailSnapshot {
        let mut prior: Option<&PlacementStep> = None;
        let steps = self.0.iter().map(|step| {
            let saved = proto::PlacementTrailStep {
                version: Some(step.version),
                cells: prior.is_none().then(|| encode_cells(&step.ranges)).unwrap_or_default(),
                epochs: step.epochs.iter().filter(|(shard, epoch)| {
                    prior.is_none_or(|prior| prior.epochs.get(*shard) != Some(*epoch))
                }).map(|(&shard, &epoch)| proto::ShardEpochEntry { shard: Some(shard), epoch: Some(epoch) }).collect(),
                change: step.change.as_ref().map(PlacementChange::trail_snapshot),
            };
            prior = Some(step);
            saved
        }).collect();
        proto::PlacementTrailSnapshot { floor: self.0.first().map(|step| step.version), steps }
    }

    fn restore(wire: Option<proto::PlacementTrailSnapshot>, version: u64, current: &RangeMap, current_epochs: &EpochMap) -> Result<Self> {
        let wire = match (version, wire) {
            (0, None) => return Ok(Self::default()),
            (0, Some(_)) => return Err(broken_trail("An unplaced snapshot carries a placement trail")),
            (_, None) => return Err(broken_trail("A placed snapshot requires its placement trail")),
            (_, Some(wire)) => wire,
        };
        let mut steps: Vec<PlacementStep> = Vec::new();
        for step in wire.steps {
            let at = step.version.ok_or_else(|| broken_trail("A trail step requires its version"))?;
            let change = step.change.map(|change| PlacementChange::restore_trail(at, change)).transpose()?;
            let mut epochs = snapshot_epochs(step.epochs)?;
            let mut ranges = snapshot_cells(step.cells)?;
            if let Some(prior) = steps.last() {
                if at <= prior.version || !ranges.is_empty() {
                    return Err(broken_trail("Placement trail deltas must increase in version and carry no base cells"));
                }
                let mut next_epochs = prior.epochs.clone();
                for (&shard, &epoch) in &epochs {
                    if next_epochs.get(&shard).is_some_and(|&old| old >= epoch) {
                        return Err(broken_trail("A placement trail epoch delta must advance its shard"));
                    }
                    next_epochs.insert(shard, epoch);
                }
                epochs = next_epochs;
                ranges = prior.ranges.clone();
                if let Some(change) = &change {
                    let mut givers = BTreeSet::new();
                    for place in &change.places {
                        let (start, end) = place.bounds().ok_or_else(|| broken_trail("Only ranged cells move in a placement trail"))?;
                        givers.extend(ShardPlacement::givers_in(&prior.ranges, start, end));
                        carve(&mut ranges, start, end);
                        if change.to.shard != ShardId::HOME {
                            ranges.insert(start, (end, change.to.shard.0));
                            join(&mut ranges, start);
                        }
                    }
                    if givers != change.from {
                        return Err(broken_trail("A placement trail change does not name its previous owners"));
                    }
                }
            }
            if let Some(change) = &change
                && (epochs.get(&change.to.shard.0).copied() != change.to.epoch
                    || (change.to.shard != ShardId::HOME && change.to.epoch.is_none()))
            {
                return Err(broken_trail("A placement trail change requires its receiver's epoch"));
            }
            steps.push(PlacementStep { version: at, ranges, epochs, change });
        }
        if wire.floor.is_none() || steps.first().map(|step| step.version) != wire.floor
            || steps.last().is_none_or(|step| step.version != version || &step.ranges != current || &step.epochs != current_epochs)
        {
            return Err(broken_trail("A placement trail must cover its floor and end at the checkpoint map"));
        }
        Ok(Self(Arc::new(steps)))
    }
}

impl PlacementChange {
    fn trail_snapshot(&self) -> proto::PlacementTrailChange {
        proto::PlacementTrailChange {
            places: self.places.iter().map(|range| match range {
                PlacedRange::Home => unreachable!("The fold records only moved ranges"),
                PlacedRange::Prefixes { start, end } => proto::PlacementTrailRange { start: Some(u64::from(*start)), end: end.map(u64::from), prefixes: true },
                PlacedRange::Cells { start, end } => proto::PlacementTrailRange { start: Some(*start), end: *end, prefixes: false },
            }).collect(),
            givers: self.from.iter().map(|shard| shard.0).collect(),
            receiver: Some(self.to.shard.0),
            epoch: self.to.epoch,
        }
    }

    fn restore_trail(version: u64, saved: proto::PlacementTrailChange) -> Result<Self> {
        let invalid = || broken_trail("A placement trail change requires ranges, givers and a receiver");
        let places = saved.places.into_iter().map(|place| {
            let start = place.start.ok_or_else(invalid)?;
            let range = if place.prefixes {
                PlacedRange::Prefixes {
                    start: u32::try_from(start).map_err(|_| invalid())?,
                    end: place.end.map(u32::try_from).transpose().map_err(|_| invalid())?,
                }
            } else {
                PlacedRange::Cells { start, end: place.end }
            };
            range.cells().ok_or_else(invalid)?;
            Ok(range)
        }).collect::<Result<Vec<_>>>()?;
        let from: BTreeSet<_> = saved.givers.iter().copied().map(ShardId).collect();
        let shard = ShardId(saved.receiver.ok_or_else(invalid)?);
        if places.is_empty() || from.is_empty() || from.len() != saved.givers.len()
            || shard.0 == rtdb_history::frame_header::FrameStream::CONTROL_ORDINAL
        {
            return Err(invalid());
        }
        Ok(Self { version, places, from, to: Owner { shard, epoch: saved.epoch } })
    }
}

fn encode_cells(ranges: &RangeMap) -> Vec<proto::PlacedCellEntry> {
    ranges.iter().map(|(&start, &(end, shard))| proto::PlacedCellEntry {
        start: Some(start), end: (end < TOP).then_some(end as u64), shard: Some(shard),
    }).collect()
}

fn snapshot_cells(entries: Vec<proto::PlacedCellEntry>) -> Result<RangeMap> {
    let mut ranges = RangeMap::new();
    let mut reached = 0u128;
    let mut last_owner: Option<(u128, u32)> = None;
    for range in entries {
        let start = range.start.ok_or_else(|| invalid_snapshot("A placement range requires its start"))?;
        let end = range.end.map_or(TOP, u128::from);
        let shard = range.shard.ok_or_else(|| invalid_snapshot("A placement range requires its owner"))?;
        if shard == ShardId::HOME.0 {
            return Err(invalid_snapshot("Home's placement is implicit"));
        }
        if u128::from(start) < reached || u128::from(start) >= end || end > TOP {
            return Err(invalid_snapshot("Placement ranges must be nonempty, disjoint and in cell order"));
        }
        if last_owner.is_some_and(|(reach, owner)| reach == u128::from(start) && owner == shard) {
            return Err(invalid_snapshot("Adjacent placement ranges of one owner must be one range"));
        }
        reached = end;
        last_owner = Some((end, shard));
        ranges.insert(start, (end, shard));
    }
    Ok(ranges)
}

fn snapshot_epochs(entries: Vec<proto::ShardEpochEntry>) -> Result<EpochMap> {
    let mut epochs = EpochMap::new();
    for entry in entries {
        let shard = entry.shard.ok_or_else(|| invalid_snapshot("A placement epoch requires its shard"))?;
        let epoch = entry.epoch.ok_or_else(|| invalid_snapshot("A placement epoch requires its number"))?;
        if shard == ShardId::HOME.0 || epochs.insert(shard, epoch).is_some() {
            return Err(invalid_snapshot("An owner other than home has one epoch"));
        }
    }
    Ok(epochs)
}

fn broken_trail(message: &str) -> Anomaly {
    Anomaly::from_code(rtdb_log::errors::LOG_CORRUPTED, message)
}

/// A place as a unit's registration persists it (SHARD-v2 §5.1 §2): no bytes for `Home`, its four-byte iid prefix otherwise.
fn place_bytes(place: Place) -> Vec<u8> {
    match place {
        Place::Home => Vec::new(),
        Place::At(prefix) => prefix.to_vec(),
    }
}

fn snapshot_place(bytes: Vec<u8>) -> Result<Place> {
    match bytes.len() {
        0 => Ok(Place::Home),
        4 => Ok(Place::At(bytes.try_into().expect("four bytes"))),
        _ => Err(invalid_snapshot("A registered place is home or a 4-byte prefix")),
    }
}

fn digest(bytes: Option<Vec<u8>>, what: &str) -> Result<[u8; 32]> {
    bytes.and_then(|bytes| bytes.try_into().ok()).ok_or_else(|| invalid_snapshot(format!("The placement snapshot requires a 32-byte {what}")))
}

/// The unit scopes of a snapshot (SHARD-v2 §5.1): a registration of 1 (scanning) or 2 (placed), each grant once, every digest
/// 32 bytes. The snapshot holds no anchor: an install restores those from the root's anchor-table page (§2).
fn unit_scopes(
    registration: Option<u32>, markers: Vec<proto::UnitMarkerEntry>, grants: Vec<proto::ScopedGrantEntry>,
    premises: Vec<proto::BindingPremiseEntry>, closed: &BTreeMap<[u8; 32], u64>,
) -> Result<UnitScopes> {
    let registration = Registration::of_code(registration)
        .ok_or_else(|| invalid_snapshot("A registration is scanning or placed"))?;
    let markers = markers.into_iter().map(|entry| Ok((
        digest(entry.unit, "marker unit")?,
        snapshot_place(entry.place.ok_or_else(|| invalid_snapshot("The placement snapshot requires a marker's place"))?)?,
    ))).collect::<Result<BTreeSet<_>>>()?;
    let mut owed = BTreeMap::new();
    for entry in grants {
        let v = entry.v.ok_or_else(|| invalid_snapshot("The placement snapshot requires a scoped grant's version"))?;
        let coordinator = entry.coordinator.ok_or_else(|| invalid_snapshot("The placement snapshot requires a scoped grant's coordinator"))?;
        let resolves = match (entry.issuer, entry.position) {
            (None, None) => None,
            (Some(issuer), Some(position)) => Some((
                issuer.try_into().map_err(|_| invalid_snapshot("A derived erase names its issuer by 16 bytes"))?, position,
            )),
            _ => return Err(invalid_snapshot("A derived erase names its family erase's issuer and position both")),
        };
        if entry.units.len() != entry.unit_cells.len() {
            return Err(invalid_snapshot("A scoped grant needs an R97 cell for each unit"));
        }
        let mut seen = BTreeSet::new();
        let units = entry.units.into_iter().zip(entry.unit_cells).map(|(unit, cell)| {
            let unit = digest(Some(unit), "scoped unit")?;
            if !seen.insert(unit) { return Err(invalid_snapshot("A scoped grant names each unit once")); }
            Ok(UnitAnchorKey::from_parts(cell, rtdb_value::unit_digest::UnitDigest(unit)))
        }).collect::<Result<_>>()?;
        let grant = ScopedGrantEntry {
            coordinator,
            participants: entry.participants.into_iter().collect(),
            units,
            plan: digest(entry.plan, "scoped plan")?,
            resolves,
        };
        if !grant.participants.contains(&coordinator) || grant.units.is_empty() || owed.insert(v, grant).is_some() {
            return Err(invalid_snapshot("A scoped grant is owed once, names a unit and counts its coordinator among its participants"));
        }
    }
    let mut binding_premises = BindingPremises::default();
    let mut points = BTreeSet::new();
    for entry in premises {
        let point = BindingPoint {
            cell: entry.cell.ok_or_else(|| invalid_snapshot("A binding premise needs its cell"))?,
            subject: digest(entry.subject, "binding subject")?,
        };
        let unit = entry.unit.as_deref().and_then(BoundUnit::from_bytes)
            .ok_or_else(|| invalid_snapshot("A binding premise needs an R97 binding unit"))?;
        let unit_digest = unit.anchor().digest().0;
        if closed.contains_key(&unit_digest)
            || markers.range((unit_digest, Place::Home)..).next().is_none_or(|(digest, _)| *digest != unit_digest)
            || !points.insert(point)
            || !binding_premises.insert(point, unit)
        {
            return Err(invalid_snapshot("A binding premise must be unique and have a live local marker"));
        }
    }
    Ok(UnitScopes::from_snapshot(registration, markers, owed, binding_premises))
}

/// The seats of a snapshot: each placed shard's node once, a node name that is not empty.
fn snapshot_seats(entries: Vec<proto::ShardSeatEntry>, epochs: &EpochMap) -> Result<BTreeMap<u32, String>> {
    let mut seats = BTreeMap::new();
    for entry in entries {
        let shard = entry.shard.ok_or_else(|| invalid_snapshot("The placement snapshot requires a seat's shard"))?;
        let node = entry.node.filter(|node| !node.is_empty()).ok_or_else(|| invalid_snapshot("The placement snapshot requires a seat's node"))?;
        if !epochs.contains_key(&shard) {
            return Err(invalid_snapshot("A seat names a placed shard"));
        }
        if seats.insert(shard, node).is_some() {
            return Err(invalid_snapshot("A shard has one seat"));
        }
    }
    Ok(seats)
}

/// The erased-unit ledger of a snapshot: each 32-byte digest once, with its version.
fn erased_units(entries: Vec<proto::ErasedUnitEntry>) -> Result<BTreeMap<[u8; 32], u64>> {
    let mut units = BTreeMap::new();
    for entry in entries {
        let digest: [u8; 32] = entry.digest.and_then(|bytes| bytes.try_into().ok())
            .ok_or_else(|| invalid_snapshot("The placement snapshot requires a 32-byte erased-unit digest"))?;
        let version = entry.version.ok_or_else(|| invalid_snapshot("The placement snapshot requires an erased unit's version"))?;
        if units.insert(digest, version).is_some() {
            return Err(invalid_snapshot("An erased unit has one entry"));
        }
    }
    Ok(units)
}

/// The `(shard, version)` entries of a snapshot as a map: each shard once, every field present.
fn versions_by_shard(entries: impl Iterator<Item = (Option<u32>, Option<u64>)>, what: &str) -> Result<imbl::OrdMap<u32, u64>> {
    let mut versions = imbl::OrdMap::new();
    for (shard, version) in entries {
        let shard = shard.ok_or_else(|| invalid_snapshot(format!("The placement snapshot requires {what}'s shard")))?;
        let version = version.ok_or_else(|| invalid_snapshot(format!("The placement snapshot requires {what}'s version")))?;
        if versions.insert(shard, version).is_some() {
            return Err(invalid_snapshot(format!("A shard has one entry for {what}")));
        }
    }
    Ok(versions)
}

fn split_place(place: Place) -> Anomaly {
    Anomaly::from_code(crate::errors::PLACE_SPLIT, "Several shards own cells of this place, and the rule that asked has no per-owner form yet")
        .with_context("place", format!("{place:?}").into())
}

fn invalid_snapshot(message: impl Into<String>) -> Anomaly {
    Anomaly::from_code(crate::errors::INVALID_PLACEMENT_SNAPSHOT, message)
}

/// The maximal runs of `[start, end)`, in cell order, each with the shard that owns it: `0` (home) for a cell no range
/// covers. Adjacent runs of one shard are one run, so the count of a place's runs is its slices.
fn shard_runs(ranges: &RangeMap, start: u128, end: u128) -> Vec<(u128, u128, u32)> {
    shard_runs_in(ranges, start, end, usize::MAX)
}

fn shard_runs_in(ranges: &RangeMap, start: u128, end: u128, limit: usize) -> Vec<(u128, u128, u32)> {
    fn push(runs: &mut Vec<(u128, u128, u32)>, first: u128, last: u128, shard: u32) {
        if first >= last {
            return;
        }
        match runs.last_mut() {
            Some((_, reach, held)) if *held == shard && *reach == first => *reach = last,
            _ => runs.push((first, last, shard)),
        }
    }

    let mut runs = Vec::new();
    let mut cursor = start;
    let begin = u64::try_from(start).ok().and_then(|start| ranges.range(..=start).next_back().map(|(&first, _)| first));
    for (&first, &(last, shard)) in ranges.range(begin.unwrap_or(0)..) {
        let first = u128::from(first);
        if first >= end {
            break;
        }
        if last <= cursor {
            continue;
        }
        let from = first.max(cursor);
        push(&mut runs, cursor, from, 0);
        let to = last.min(end);
        push(&mut runs, from, to, shard);
        cursor = to;
        if runs.len() >= limit {
            runs.truncate(limit);
            return runs;
        }
    }
    push(&mut runs, cursor, end, 0);
    runs
}

/// Joins the range that begins at `start` with the ranges of the same owner that end where it begins or begin where it
/// ends, so the map keeps no two adjacent ranges of one owner (its canonical form, SHARD-v2 R57 §7).
fn join(ranges: &mut RangeMap, start: u64) {
    let Some(&(mut end, shard)) = ranges.get(&start) else { return };
    let mut first = start;
    let before = ranges.range(..start).next_back().map(|(&first, &held)| (first, held));
    if let Some((previous, (reach, owner))) = before {
        if reach == u128::from(start) && owner == shard {
            ranges.remove(&start);
            first = previous;
            ranges.insert(first, (end, shard));
        }
    }
    if end < TOP {
        let after = end as u64;
        if let Some(&(reach, owner)) = ranges.get(&after) {
            if owner == shard {
                ranges.remove(&after);
                end = reach;
                ranges.insert(first, (end, shard));
            }
        }
    }
}

/// Removes `[start, end)` from `ranges`, keeping the parts of each overlapped range outside it.
fn carve(ranges: &mut RangeMap, start: u64, end: u128) {
    let overlapped: Vec<(u64, u128, u32)> = ranges.iter()
        .filter(|&(&first, &(last, _))| u128::from(first) < end && u128::from(start) < last)
        .map(|(&first, &(last, shard))| (first, last, shard))
        .collect();
    for (first, last, shard) in overlapped {
        ranges.remove(&first);
        if first < start {
            ranges.insert(first, (u128::from(start), shard));
        }
        if end < last {
            // `end < last <= 2^64`, so `end` is a cell.
            ranges.insert(end as u64, (last, shard));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn prefixes(start: u32, end: Option<u32>) -> PlacedRange { PlacedRange::Prefixes { start, end } }

    /// The `Place` record giving the prefixes `[start, end)` to shard 1 under epoch 1.
    fn place_record(start: u32, end: u32) -> ShardRecord {
        ShardRecord::Place {
            places: vec![PlaceRange::Prefixes { start: start.to_be_bytes(), end: Some(end.to_be_bytes()) }], shard: ShardId(1), epoch: 1, seat: None,
        }
    }

    fn at(prefix: u32) -> Place { Place::At(prefix.to_be_bytes()) }

    /// The one owner of `place`, a place no test here splits.
    fn owner(placement: &ShardPlacement, place: Place) -> Owner { placement.sole_owner(place).expect("an unsplit place") }

    fn owner_at(placement: &ShardPlacement, place: Place, cut: u64) -> Result<Owner> {
        placement.sole_owner_at(place, cut).map(|owner| owner.expect("an unsplit place"))
    }

    /// The cell at coordinate `coordinate` of the place with prefix `prefix`.
    fn cell(prefix: u32, coordinate: u32) -> Cell { Cell::At(u64::from(prefix) << 32 | u64::from(coordinate)) }

    fn cells(start: u64, end: Option<u64>) -> PlacedRange { PlacedRange::Cells { start, end } }

    // GUESSED fixture (unrun): the trail steps the three `place` calls fold.
    #[test]
    fn historical_owners_everywhere_name_every_tenure_of_every_cell() -> Result<()> {
        let mut map = ShardPlacement::default();
        let upper = cells((7u64 << 32) + 1, Some(8 << 32));
        let other = prefixes(9, Some(10));
        map.place(&[upper], ShardId(2), 1, 20)?;
        map.place(&[other], ShardId(3), 1, 25)?;
        map.place(&[upper], ShardId::HOME, 0, 30)?;
        let tenure = |from, to| Tenure { from: Version(from), to: Version(to) };
        assert_eq!(map.historical_owners_everywhere(Version(20), Version(35)), BTreeSet::from([
            (ShardId::HOME, tenure(20, 35)),
            (ShardId(2), tenure(20, 29)),
            (ShardId(3), tenure(25, 35)),
        ]));
        Ok(())
    }

    #[test]
    fn historical_owners_keep_the_giver_of_half_a_place_until_its_merge() -> Result<()> {
        let mut map = ShardPlacement::default();
        let whole = prefixes(7, Some(8));
        let upper = cells((7u64 << 32) + 1, Some(8 << 32));
        map.place(&[whole], ShardId(1), 1, 10)?;
        map.place(&[upper], ShardId(2), 1, 20)?;
        map.place(&[upper], ShardId::HOME, 0, 30)?;
        let tenure = |from, to| Tenure { from: Version(from), to: Version(to) };
        assert_eq!(map.historical_owners(&BTreeSet::from([at(7)]), Version(6), Version(35)), BTreeSet::from([
            (ShardId::HOME, tenure(6, 9)),
            (ShardId(1), tenure(10, 35)),
            (ShardId(2), tenure(20, 29)),
            (ShardId::HOME, tenure(30, 35)),
        ]));
        Ok(())
    }

    #[test]
    fn an_unplaced_database_has_no_placement_and_everything_is_home_s() {
        let placement = ShardPlacement::default();
        assert!(placement.is_absent());
        assert_eq!(owner(&placement, Place::Home), Owner { shard: ShardId::HOME, epoch: None });
        assert_eq!(owner(&placement, at(7)).shard, ShardId::HOME);
    }

    #[test]
    fn r97_a_minter_picks_one_owner_within_a_split_place() {
        let mut placement = ShardPlacement::default();
        let place = 7u32;
        let left_cell = u64::from(place) << 32;
        let boundary = left_cell + 13;
        let right_end = u64::from(place + 1) << 32;
        placement.place(&[cells(left_cell, Some(boundary))], ShardId(1), 1, 10).unwrap();
        placement.place(&[cells(boundary, Some(right_end))], ShardId(2), 1, 11).unwrap();

        let left = UnitAnchorKey::of(&(boundary - 1).to_be_bytes()).unwrap();
        let right = UnitAnchorKey::of(&boundary.to_be_bytes()).unwrap();
        assert_eq!(left.cell().place(), right.cell().place());
        assert_eq!(placement.owners_at(at(place), 11).unwrap().len(), 2);
        assert_eq!(placement.unit_anchor_owner_at(left, 11).unwrap().shard, ShardId(1));
        assert_eq!(placement.unit_anchor_owner_at(right, 10).unwrap().shard, ShardId::HOME);
        assert_eq!(placement.unit_anchor_owner_at(right, 11).unwrap().shard, ShardId(2));
    }

    #[test]
    fn a_home_prefix_anchor_stays_home_across_split_move_merge_and_failover() {
        let unit = UnitAnchorKey::of(&[0xff; 8]).unwrap();
        let top = cells(u64::from(u32::MAX) << 32, None);
        let mut placement = ShardPlacement::default()
            .fold_anchor(&unit, &AnchorChange::Register { place: Place::Home }).unwrap();
        placement.place(&[top], ShardId(1), 1, 10).unwrap();
        placement.place(&[top], ShardId(2), 1, 20).unwrap();
        placement.place(&[top], ShardId(2), 2, 30).unwrap();
        placement.place(&[PlacedRange::Home], ShardId::HOME, 2, 31).unwrap();
        placement.place(&[top], ShardId::HOME, 0, 40).unwrap();
        assert_eq!(placement.epoch(ShardId(2)), Some(2));
        assert!(placement.unit_scopes().anchor(&unit).is_some());
        for (cut, top_owner) in [(0, 0), (10, 1), (20, 2), (30, 2), (31, 2), (40, 0)] {
            assert_eq!(placement.owner_at(Cell::At(u64::MAX), cut).unwrap().shard, ShardId(top_owner));
            assert_eq!(placement.unit_anchor_owner_at(unit, cut).unwrap().shard, ShardId::HOME);
        }
        assert!(placement.place(&[PlacedRange::Home], ShardId(3), 1, 41).is_err());
    }

    #[test]
    fn a_place_covering_the_top_cell_carries_no_home_anchor() {
        let home = UnitAnchorKey::of(&[0xff; 8]).unwrap();
        let numeric = UnitAnchorKey::of(&(u64::MAX - 1).to_be_bytes()).unwrap();
        let carrier = Place::At([0xff; 4]);
        let giver = ShardPlacement::default()
            .fold_anchor(&home, &AnchorChange::Register { place: carrier }).unwrap()
            .fold_anchor(&numeric, &AnchorChange::Register { place: carrier }).unwrap();
        let top = cells(u64::from(u32::MAX) << 32, None);
        assert!(top.holds(Cell::At(u64::MAX)));
        let carry = giver.moved_scopes(&[top]);
        assert_eq!(carry.anchors.keys().copied().collect::<Vec<_>>(), [numeric]);
        let receiver = ShardPlacement::default().with_carried_scopes(&carry);
        assert!(receiver.unit_scopes().anchor(&numeric).is_some());
        assert!(receiver.unit_scopes().anchor(&home).is_none());
        assert!(giver.unit_scopes().anchor(&home).is_some());
    }

    /// ix-placeset SHARD handoff (SHARD-v2 §2, R46, R60 P1 §4): home holds every cell and stream only once each shard gave both
    /// back, while the placement trail remains. Fixtures are guesses (unrun): shard 1's stream lies in database `[7; 16]`.
    #[test]
    fn home_holds_every_cell_and_stream_once_each_shard_merged_back() {
        let mut placement = ShardPlacement::default();
        assert!(placement.held_by_home(), "a database never placed");
        placement.place(&[prefixes(0x4000_0000, Some(0x8000_0000))], ShardId(1), 1, 10).unwrap();
        placement.stream(ShardId(1), [7; 16], 11).unwrap();
        assert!(!placement.held_by_home(), "shard 1 owns a range in its own database");
        placement.place(&[prefixes(0x4000_0000, Some(0x8000_0000))], ShardId::HOME, 0, 12).unwrap();
        assert!(!placement.held_by_home(), "shard 1's stream still lies in its own database");
        placement.stream(ShardId(1), [0; 16], 13).unwrap();
        assert!(placement.held_by_home(), "the merge gave the range and the stream back to home");
        assert!(!placement.is_absent(), "the placement trail remains");
    }

    // Fixtures are guesses (unrun): the prefix range [0, 0x1000) goes to shard 1 at version 10 and to shard 2 at 14.
    #[test]
    fn a_window_over_a_place_names_every_owner_it_had_in_the_window_and_home_alone_at_one_shard() {
        use std::collections::BTreeSet;
        let mut placement = ShardPlacement::default();
        assert_eq!(placement.owners_between(at(5), 0, 100).unwrap(), BTreeSet::from([ShardId::HOME]));
        placement.place(&[prefixes(0, Some(0x1000))], ShardId(1), 1, 10).unwrap();
        placement.place(&[prefixes(0, Some(0x1000))], ShardId(2), 1, 14).unwrap();
        let owners = |after, through| placement.owners_between(at(5), after, through).unwrap();
        assert_eq!(owners(10, 13), BTreeSet::from([ShardId(1)]), "between the two Places: shard 1 alone");
        assert_eq!(owners(12, 20), BTreeSet::from([ShardId(1), ShardId(2)]), "a move inside the window names the giver and the receiver");
        assert_eq!(owners(14, 20), BTreeSet::from([ShardId(2)]));
        assert_eq!(placement.owners_between(at(0x2000), 0, 20).unwrap(), BTreeSet::from([ShardId::HOME]), "a place no Place named stays home's");
    }

    // SHARD-v2 R61. Fixtures are guesses (unrun): as above, the prefix range [0, 0x1000) goes to shard 1 at version 10 and to shard 2 at 14.
    #[test]
    fn a_cell_names_every_owner_it_had_in_a_window_by_one_lookup_per_placement_step() {
        use std::collections::BTreeSet;
        let mut placement = ShardPlacement::default();
        placement.place(&[prefixes(0, Some(0x1000))], ShardId(1), 1, 10).unwrap();
        placement.place(&[prefixes(0, Some(0x1000))], ShardId(2), 1, 14).unwrap();
        let owners = |cell, after, through| placement.cell_owners_between(cell, after, through).unwrap();
        assert_eq!(owners(cell(5, 3), 10, 13), BTreeSet::from([ShardId(1)]));
        assert_eq!(owners(cell(5, 3), 12, 20), BTreeSet::from([ShardId(1), ShardId(2)]), "a move inside the window names the giver and the receiver");
        assert_eq!(owners(cell(5, 3), 14, 20), BTreeSet::from([ShardId(2)]));
        assert_eq!(owners(cell(0x2000, 0), 0, 20), BTreeSet::from([ShardId::HOME]), "a cell no Place named stays home's");
        assert_eq!(owners(Cell::Home, 0, 20), BTreeSet::from([ShardId::HOME]));
        assert_eq!(placement.steps_between(12, 20), 1);
        assert_eq!(placement.steps_between(9, 20), 2);
        assert_eq!(placement.steps_between(14, 20), 0, "the window is open below and closed above");
    }

    #[test]
    fn a_place_moves_its_ranges_and_sets_the_shard_s_epoch() {
        let mut placement = ShardPlacement::default();
        placement.place(&[prefixes(0x4000_0000, Some(0x8000_0000))], ShardId(1), 3, 10).unwrap();
        assert_eq!(placement.version(), 10);
        assert_eq!(owner(&placement, at(0x4000_0000)), Owner { shard: ShardId(1), epoch: Some(3) });
        assert_eq!(owner(&placement, at(0x7fff_ffff)).shard, ShardId(1));
        assert_eq!(owner(&placement, at(0x8000_0000)).shard, ShardId::HOME, "the end is exclusive");
        assert_eq!(owner(&placement, at(0x3fff_ffff)).shard, ShardId::HOME);

        // A split carves a range out of shard 1's.
        placement.place(&[prefixes(0x5000_0000, Some(0x6000_0000))], ShardId(2), 1, 12).unwrap();
        assert_eq!(owner(&placement, at(0x4fff_ffff)).shard, ShardId(1));
        assert_eq!(owner(&placement, at(0x5000_0000)), Owner { shard: ShardId(2), epoch: Some(1) });
        assert_eq!(owner(&placement, at(0x6000_0000)).shard, ShardId(1));
        assert_eq!(placement.ranges_of(ShardId(1)), vec![prefixes(0x4000_0000, Some(0x5000_0000)), prefixes(0x6000_0000, Some(0x8000_0000))]);

        // A merge gives shard 2's range back to home.
        placement.place(&[prefixes(0x5000_0000, Some(0x6000_0000))], ShardId::HOME, 0, 14).unwrap();
        assert_eq!(owner(&placement, at(0x5000_0000)).shard, ShardId::HOME);

        // A range reaching the top of the prefix space.
        placement.place(&[prefixes(0xc000_0000, None)], ShardId(3), 1, 15).unwrap();
        assert_eq!(owner(&placement, at(u32::MAX)).shard, ShardId(3));
    }

    #[test]
    fn a_failover_place_bumps_the_epoch_and_an_older_epoch_is_refused() {
        let mut placement = ShardPlacement::default();
        let range = [prefixes(0, Some(0x1000))];
        placement.place(&range, ShardId(1), 1, 5).unwrap();
        placement.place(&range, ShardId(1), 2, 6).unwrap();
        assert_eq!(owner(&placement, at(1)).epoch, Some(2));
        let before = placement.clone();
        let refused = placement.place(&range, ShardId(1), 1, 7).unwrap_err();
        assert_eq!(refused.code.name, PLACEMENT_INVALID);
        assert_eq!(placement, before, "a refusal leaves the map as it was");
    }

    #[test]
    fn a_place_refuses_home_for_another_shard_an_empty_range_and_a_version_that_does_not_advance() {
        let mut placement = ShardPlacement::default();
        assert_eq!(placement.place(&[PlacedRange::Home], ShardId(1), 1, 3).unwrap_err().code.name, PLACEMENT_INVALID);
        assert_eq!(placement.place(&[prefixes(5, Some(5))], ShardId(1), 1, 3).unwrap_err().code.name, PLACEMENT_INVALID);
        placement.place(&[prefixes(5, Some(9))], ShardId(1), 1, 3).unwrap();
        assert_eq!(placement.place(&[prefixes(9, Some(12))], ShardId(1), 1, 3).unwrap_err().code.name, "rtdb/transaction-order");
        placement.place(&[PlacedRange::Home], ShardId::HOME, 0, 4).unwrap();
    }

    #[test]
    fn a_root_image_snapshots_no_placement_until_a_place_folds_and_round_trips_one() {
        use crate::history::DbHead;
        let inventory = crate::catalog::roots::host_inventory();
        let meta = DbHead::genesis([1; 16]);
        assert!(meta.snapshots().unwrap().section(SHARD_PLACEMENT_SNAPSHOT_NAME).is_none(), "N = 1 writes no placement byte");
        let placed = meta.fold_shard_record(&place_record(1, 9), 4).unwrap();
        let snapshots = placed.snapshots().unwrap();
        let placement = snapshots.section(SHARD_PLACEMENT_SNAPSHOT_NAME).unwrap();
        assert_eq!(placement.schema(), PlacementSnapshot::ID);
        let mut wrong_schema = PlacementSnapshot::ID;
        wrong_schema.0[0] ^= 1;
        let wrong = Framed::from_parts(placement.family().into(), wrong_schema, placement.bytes().to_vec());
        assert_eq!(wrong.decode::<PlacementSnapshot>().err().unwrap().code, rtdb_value::errors::BEHIND_SCHEMA);
        let trail = snapshots.section(PlacementTrailSnapshot::NAME).unwrap();
        let without_trail = Entry::new(snapshots.sections().iter()
            .filter(|section| section.family() != trail.family()).cloned().collect()).unwrap();
        assert_eq!(DbHead::restore(&without_trail, &inventory).unwrap_err().code, rtdb_log::errors::LOG_CORRUPTED);
        let decoded = DbHead::restore(&snapshots, &inventory).unwrap();
        assert_eq!(decoded.shard_placement(), placed.shard_placement());
        assert_eq!(owner(decoded.shard_placement(), at(3)), Owner { shard: ShardId(1), epoch: Some(1) });
    }

    #[test]
    fn a_stream_moves_a_shard_to_its_own_database_and_the_nil_id_gives_it_back() {
        let mut placement = ShardPlacement::default();
        placement.prepare(ShardId(1), [9; 16], 3).unwrap();
        assert_eq!(placement.prepared().collect::<Vec<_>>(), vec![(ShardId(1), OwnStream { database: [9; 16], since: 3 })]);
        assert!(!placement.is_absent());
        placement.stream(ShardId(1), [9; 16], 4).unwrap();
        assert_eq!(placement.prepared().count(), 0, "a Stream names the prepared database");
        assert_eq!(placement.stream_of(ShardId(1)), Some(OwnStream { database: [9; 16], since: 4 }));
        assert_eq!(placement.stream(ShardId(1), [8; 16], 4).unwrap_err().code.name, "rtdb/transaction-order");
        placement.stream(ShardId(1), [0; 16], 9).unwrap();
        assert_eq!(placement.stream_of(ShardId(1)), None, "the nil id gives the stream back to home's log");
        assert_eq!(placement.retired_of(ShardId(1)).collect::<Vec<_>>(), vec![uuid::Uuid::from_bytes([9; 16])], "the database it held is retired, not forgotten");
        let decoded = ShardPlacement::decode_placement(&placement.encode_placement().unwrap()).unwrap();
        assert_eq!(decoded.retired_of(ShardId(1)).collect::<Vec<_>>(), placement.retired_of(ShardId(1)).collect::<Vec<_>>());
        placement.prepare(ShardId(1), [7; 16], 10).unwrap();
        assert_eq!(placement.unplaced().count(), 1, "a prepared database no Place names is unplaced");
        assert_eq!(placement.independent_streams().count(), 0, "an unplaced database holds nothing a move could carry");
        assert_eq!(placement.ended_owners().collect::<std::collections::BTreeSet<_>>(),
            [uuid::Uuid::from_bytes([9; 16]), uuid::Uuid::from_bytes([7; 16])].into(), "unplaced and retired databases are ended, not moved");
        placement.stream(ShardId(1), [7; 16], 11).unwrap();
        assert_eq!(placement.retired_of(ShardId(1)).count(), 1, "a database that never held the stream back is not retired");
        // A second Prepare, or a Stream of another database, orphans the first: it is retired, never forgotten.
        placement.prepare(ShardId(2), [5; 16], 12).unwrap();
        placement.prepare(ShardId(2), [6; 16], 13).unwrap();
        assert_eq!(placement.retired_of(ShardId(2)).collect::<Vec<_>>(), vec![uuid::Uuid::from_bytes([5; 16])]);
        placement.stream(ShardId(2), [4; 16], 14).unwrap();
        assert_eq!(placement.retired_of(ShardId(2)).count(), 2, "a Stream of another database orphans the prepared one");
        assert_eq!(placement.prepare(ShardId::HOME, [1; 16], 10).unwrap_err().code.name, PLACEMENT_INVALID);
        assert_eq!(placement.stream(ShardId::HOME, [1; 16], 10).unwrap_err().code.name, PLACEMENT_INVALID);
    }

    /// SHARD-v2 R53: the owner inventory names every database an owner writes now and every one that held a stream and is not
    /// yet collected, from the map alone; a family's inventory joins its members', a database current anywhere being current.
    #[test]
    fn the_owner_inventory_names_every_current_and_retired_owner_database() {
        let id = uuid::Uuid::from_bytes;
        let mut placement = ShardPlacement::default();
        assert_eq!(placement.owner_databases(), OwnerDatabases::default(), "a database of one shard has no owner database");
        placement.prepare(ShardId(1), [9; 16], 3).unwrap();
        placement.stream(ShardId(1), [9; 16], 4).unwrap();
        placement.prepare(ShardId(2), [5; 16], 5).unwrap();
        placement.stream(ShardId(2), [4; 16], 6).unwrap();
        placement.stream(ShardId(1), [0; 16], 9).unwrap();
        let owners = placement.owner_databases();
        assert_eq!(owners.current, BTreeSet::from([id([4; 16])]));
        assert_eq!(owners.retired, BTreeSet::from([id([9; 16]), id([5; 16])]), "a merged stream and an orphaned prepare are retired");
        let decoded = ShardPlacement::decode_placement(&placement.encode_placement().unwrap()).unwrap();
        assert_eq!(decoded.owner_databases(), owners, "the inventory is durable");

        let mut family = owners.clone();
        family.extend(&OwnerDatabases { current: BTreeSet::from([id([9; 16]), id([3; 16])]), retired: BTreeSet::from([id([4; 16])]) });
        assert_eq!(family.current, BTreeSet::from([id([4; 16]), id([9; 16]), id([3; 16])]));
        assert_eq!(family.retired, BTreeSet::from([id([5; 16])]), "a database current in a member is never settled as retired");
    }

    fn seated(shard: u32, epoch: u64, seat: Option<&str>) -> ShardRecord {
        ShardRecord::Place {
            places: vec![PlaceRange::Prefixes { start: [0x40, 0, 0, 0], end: Some([0x80, 0, 0, 0]) }],
            shard: ShardId(shard), epoch, seat: seat.map(str::to_owned),
        }
    }

    #[test]
    fn a_place_records_the_shard_s_seat_in_the_same_record_and_a_failover_moves_it() {
        let placed = ShardPlacement::default().fold_record(&seated(1, 1, Some("node-a")), 4).unwrap();
        assert_eq!(placed.epoch(ShardId(1)), Some(1));
        assert_eq!(placed.seat_of(ShardId(1)), Some("node-a"), "the Place that gives the ranges seats the writer");
        assert!(placed.is_seated(ShardId(1), "node-a") && !placed.is_seated(ShardId(1), "node-b"));
        assert_eq!(placed.seated_on("node-a").collect::<Vec<_>>(), vec![ShardId(1)]);
        assert_eq!(placed.seated_on("node-b").count(), 0);
        assert_eq!(owner_at(&placed, Place::At([0x40, 0, 0, 0]), 4).unwrap(), Owner { shard: ShardId(1), epoch: Some(1) },
            "the owner and its seat are of the one record");

        let failed_over = placed.fold_record(&seated(1, 2, Some("node-b")), 9).unwrap();
        assert_eq!(failed_over.epoch(ShardId(1)), Some(2));
        assert_eq!(failed_over.seat_of(ShardId(1)), Some("node-b"), "the failover's Place reseats the successor's node");

        let home = ShardRecord::Place { places: vec![PlaceRange::Home], shard: ShardId::HOME, epoch: 0, seat: Some("node-a".to_owned()) };
        assert_eq!(placed.fold_record(&home, 10).unwrap_err().code.name, PLACEMENT_INVALID, "home has no seat");
        let unseated = placed.fold_record(&seated(1, 3, None), 12).unwrap();
        assert_eq!(unseated.seat_of(ShardId(1)), Some("node-a"), "a Place that names no seat leaves the recorded one");
    }

    #[test]
    fn a_placement_without_a_seat_is_byte_identical_and_a_seat_survives_a_snapshot() {
        let plain = ShardPlacement::default().fold_record(&seated(1, 1, None), 4).unwrap();
        assert_eq!(plain.seat_of(ShardId(1)), None);
        assert!(plain.placement_snapshot().unwrap().0.seats.is_empty(), "no seat, no seat byte");
        let with_seat = plain.fold_record(&seated(1, 2, Some("node-a")), 9).unwrap();
        let decoded = ShardPlacement::decode_placement(&with_seat.encode_placement().unwrap()).unwrap();
        assert_eq!(decoded, with_seat);
        assert_eq!(decoded.seat_of(ShardId(1)), Some("node-a"));
        let json = serde_json::to_string(&plain).unwrap();
        assert!(!json.contains("seats"), "an unseated map's self-describing form carries no seats key");
        let refused = proto::ShardPlacementSnapshot { seats: vec![proto::ShardSeatEntry { shard: Some(7), node: Some("a".into()) }], version: Some(0), ..Default::default() };
        assert_eq!(ShardPlacement::from_snapshot(refused, None).unwrap_err().code.name, crate::errors::INVALID_PLACEMENT_SNAPSHOT.name, "a seat names a placed shard");
    }

    fn mark(w: u64, lease_v: u64, last_grant: LastGrant) -> ShardRecord {
        ShardRecord::Mark { time_floor: None, tenure_from: None, issued: Vec::new(), w, lease_v, lease_t: 50, lease_r: 0, last_grant, home_epoch: 1, fold: [0; 32] }
    }

    impl ShardPlacement {
        /// Folds `record`, a Mark sealed with the fold this map computes for it (R79 §3.1), as home writes one.
        fn fold_sealed(&self, record: &ShardRecord, at: u64) -> Result<Self> { self.fold_record(&sealed(self, record, at), at) }
    }

    /// `record` with the fold digest `placement` computes for it at `at`, where it is a Mark.
    fn sealed(placement: &ShardPlacement, record: &ShardRecord, at: u64) -> ShardRecord {
        match record {
            ShardRecord::Mark { w, lease_v, lease_t, lease_r, last_grant, issued, home_epoch, time_floor, .. } => ShardRecord::Mark {
                time_floor: *time_floor, tenure_from: None, w: *w, lease_v: *lease_v, lease_t: *lease_t, lease_r: *lease_r, last_grant: last_grant.clone(), issued: issued.clone(),
                home_epoch: *home_epoch,
                fold: placement.compose_mark_fold(*w, *lease_v, *lease_t, *lease_r, last_grant, issued, *home_epoch, at).unwrap(),
            },
            other => other.clone(),
        }
    }

    fn grant(shard: u32, version: u64) -> rtdb_format::log_record::shard::MarkGrant {
        rtdb_format::log_record::shard::MarkGrant { shard: ShardId(shard), version, owed: None }
    }

    #[test]
    fn a_mark_s_lease_never_shrinks_and_a_lease_of_version_zero_is_none() {
        let placement = ShardPlacement::default()
            .fold_sealed(&mark(5, 0, LastGrant::Delta(vec![])), 5).unwrap();
        assert_eq!(placement.lease(), None, "a Mark written before any lease carries none");
        let placement = placement.fold_sealed(&mark(9, 100, LastGrant::Delta(vec![])), 9).unwrap()
            .fold_sealed(&ShardRecord::Mark { time_floor: None, tenure_from: None, issued: Vec::new(), w: 12, lease_v: 90, lease_t: 70, lease_r: 0, last_grant: LastGrant::Delta(vec![]), home_epoch: 1, fold: [0; 32] }, 12).unwrap();
        assert_eq!(placement.lease(), Some(VersionLease { through_version: 100, through_micros: 70, through_reservation: 0 }));
    }

    #[test]
    fn checkpoint_retains_only_the_current_mark_floor() -> Result<()> {
        let with_floor = |w, time_floor| ShardRecord::Mark {
            w, lease_v: 0, lease_t: 50, lease_r: 0, last_grant: LastGrant::Delta(vec![]),
            issued: Vec::new(), home_epoch: 1, fold: [0; 32], time_floor, tenure_from: None,
        };
        let placement = ShardPlacement::default().fold_sealed(&with_floor(10, Some(40)), 10)?
            .fold_sealed(&with_floor(9, Some(30)), 11)?;
        let bytes = placement.encode_placement()?;
        assert_eq!(ShardPlacement::decode_placement(&bytes)?.mark_time_floor(), Some(40));

        let mut wire = placement.placement_snapshot()?.0;
        wire.mark_w = None;
        assert_eq!(ShardPlacement::from_snapshot(wire, None).unwrap_err().code,
            crate::errors::INVALID_PLACEMENT_SNAPSHOT);
        let next = placement.fold_sealed(&with_floor(12, None), 12)?;
        assert_eq!(ShardPlacement::decode_placement(&next.encode_placement()?)?.mark_time_floor(), None);
        Ok(())
    }

    /// SHARD-v2 R60 §1 F1: a Mark's issued bounds raise each shard's, full or delta, and never lower one, so a release that
    /// lowers a last grant leaves the bound; the bounds survive a root snapshot, and a map no Mark issued anything in writes no byte
    /// of them.
    #[test]
    fn issued_bounds_only_rise_and_survive_a_snapshot() {
        use rtdb_format::log_record::shard::MarkIssued;
        let issued = |w: u64, last_grant: LastGrant, bounds: &[(u32, u64)]| ShardRecord::Mark {
            time_floor: None, tenure_from: None, w, lease_v: 0, lease_t: 50, lease_r: 0, last_grant,
            issued: bounds.iter().map(|&(shard, version)| MarkIssued { shard: ShardId(shard), version }).collect(),
            home_epoch: 1, fold: [0; 32],
        };
        let none = ShardPlacement::default().fold_sealed(&mark(5, 0, LastGrant::Delta(vec![grant(1, 4)])), 5).unwrap();
        assert_eq!(none.issued(ShardId(1)), None, "a Mark that names no bound raises none");
        let wire = none.placement_snapshot().unwrap().0;
        assert!(wire.issued.is_empty(), "no bound, no byte");

        let raised = none.fold_sealed(&issued(10, LastGrant::Delta(vec![grant(1, 9)]), &[(1, 1_000)]), 10).unwrap()
            .fold_sealed(&issued(20, LastGrant::Full(vec![grant(1, 3)]), &[(1, 700), (2, 2_000)]), 20).unwrap();
        assert_eq!(raised.issued(ShardId(1)), Some(1_000), "a full Mark naming a lower bound lowers nothing");
        assert_eq!(raised.issued(ShardId(2)), Some(2_000));
        assert_eq!(raised.last_grant(ShardId(1)), Some(3), "the last grant, unlike the bound, falls with a release");
        assert_eq!(raised.issued_bounds().collect::<Vec<_>>(), vec![(ShardId(1), 1_000), (ShardId(2), 2_000)]);
        assert_eq!(ShardPlacement::decode_placement(&raised.encode_placement().unwrap()).unwrap(), raised);
    }

    #[test]
    fn a_delta_mark_sets_the_last_grants_it_lists_and_a_full_one_replaces_the_vector() {
        let placement = ShardPlacement::default()
            .fold_sealed(&mark(10, 0, LastGrant::Full(vec![grant(1, 7), grant(2, 9)])), 10).unwrap()
            .fold_sealed(&mark(20, 0, LastGrant::Delta(vec![grant(1, 15), grant(3, 18)])), 20).unwrap();
        assert_eq!(placement.mark_w(), Some(20));
        assert_eq!(placement.last_grants().collect::<Vec<_>>(), vec![(ShardId(1), 15), (ShardId(2), 9), (ShardId(3), 18)]);
        let full = placement.fold_sealed(&mark(30, 0, LastGrant::Full(vec![grant(2, 25)])), 30).unwrap();
        assert_eq!(full.last_grants().collect::<Vec<_>>(), vec![(ShardId(2), 25)], "a full Mark lists every shard");
        assert_eq!(full.last_grant(ShardId(1)), None);
        assert!(!full.is_absent());
        let released = placement.fold_sealed(&mark(40, 0, LastGrant::Delta(vec![grant(1, 8)])), 40).unwrap();
        assert_eq!(released.last_grant(ShardId(1)), Some(8), "a grant released since lowers the shard's last grant");
        let owed = rtdb_format::log_record::shard::MarkGrant { shard: ShardId(2), version: 33, owed: Some(ShardId(1)) };
        let predicted = placement.fold_sealed(&mark(50, 0, LastGrant::Delta(vec![owed])), 50).unwrap();
        assert_eq!(predicted.last_grant(ShardId(2)), Some(33), "a predicted participant owes its copy at the transaction's version");
    }

    #[test]
    fn an_erased_unit_ledger_keeps_its_first_version_and_round_trips_a_snapshot() {
        let closed = ShardPlacement::default().close_units(&[[1; 32]], 7);
        assert!(!closed.is_absent());
        assert!(closed.is_unit_erased(&[1; 32]) && !closed.is_unit_erased(&[2; 32]));
        assert_eq!(closed.close_units(&[[1; 32]], 9), closed, "a record folded again changes nothing");
        let decoded = ShardPlacement::decode_placement(&closed.encode_placement().unwrap()).unwrap();
        assert_eq!(decoded, closed);
        let wire = closed.placement_snapshot().unwrap().0;
        assert_eq!(wire.erased_units.len(), 1);
        assert!(ShardPlacement::from_snapshot(proto::ShardPlacementSnapshot {
            version: Some(0), erased_units: vec![proto::ErasedUnitEntry { digest: Some(vec![1; 3]), version: Some(1) }], ..Default::default()
        }, None).is_err(), "a digest of another length is refused");
    }

    #[test]
    fn a_prepared_placement_requires_current_scan_coverage() {
        let moving = PlaceRange::of_cells(10, 30);
        let prepared = ShardPlacement::default().fold_record(
            &ShardRecord::Prepare { shard: ShardId(1), database: uuid::Uuid::from_u128(1), capacity: 16 }, 1,
        ).unwrap();
        let bytes = prepared.encode_placement().unwrap();
        let reopened = ShardPlacement::decode_placement(&bytes).unwrap();
        assert_eq!(reopened.first_split_unscanned(std::slice::from_ref(&moving)).unwrap(), vec![moving]);

        let mut wire = prepared.placement_snapshot().unwrap().0;
        let mut fold = wire.mark_fold.take().unwrap();
        assert_eq!(ShardPlacement::from_snapshot(wire.clone(), None).unwrap_err().code,
            crate::errors::INVALID_PLACEMENT_SNAPSHOT);
        for retired in 1..=4 {
            fold[0] = retired;
            wire.mark_fold = Some(fold.clone());
            assert_eq!(ShardPlacement::from_snapshot(wire.clone(), None).unwrap_err().code,
                crate::errors::INVALID_PLACEMENT_SNAPSHOT);
        }
    }

    #[test]
    fn fence_intent_survives_the_control_checkpoint_and_bars_only_its_epoch() {
        let shard = ShardId(1);
        let database = uuid::Uuid::from_u128(2);
        let place = |epoch| ShardRecord::Place {
            places: vec![PlaceRange::of_cells(1, 5)], shard, epoch, seat: Some("writer".to_owned()),
        };
        let open = ShardPlacement::default()
            .fold_record(&ShardRecord::Prepare { shard, database, capacity: 16 }, 1).unwrap()
            .fold_record(&ShardRecord::Stream { shard, database }, 2).unwrap()
            .fold_record(&place(1), 3).unwrap()
            .fold_record(&ShardRecord::CutoverChecked { time: Timestamp(24) }, 4).unwrap();
        let intent = ShardRecord::FenceIntent { shard, epoch: 1, batch: None };
        assert_eq!(open.fold_record(&intent, 3).unwrap_err().code, crate::errors::PLACEMENT_INVALID);

        let pending = open.fold_control_frame(&intent, 4).unwrap();
        assert_eq!(pending.fold_control_frame(&intent, 4).unwrap(), pending);
        let projected = open.clone().with_home_controls(&pending);
        let recovered = ShardPlacement::decode_placement(&projected.encode_placement().unwrap()).unwrap();
        assert_eq!(recovered.xact_cutover(), Some((Version(4), Timestamp(24))));
        assert_eq!(recovered.mark_fold_state(), open.mark_fold_state());
        assert!(recovered.has_fence_intent(shard, 1));
        assert!(!recovered.accepts_segment(shard, 1, Some("writer")));
        assert!(!recovered.has_fence_intent(shard, 2));
        let zombie = ShardRecord::OwnerSegment {
            shard, epoch: 1, segment: [5; 16], genesis_digest: [6; 32], base_lsn: 1,
        };
        assert_eq!(recovered.fold_control_frame(&zombie, 4).unwrap(), recovered);

        let successor = recovered.fold_record(&place(2), 5).unwrap();
        assert!(!successor.has_fence_intent(shard, 1));
        assert!(successor.accepts_segment(shard, 2, Some("writer")));
    }

    #[test]
    fn a_home_log_owner_fence_intent_round_trips_until_its_new_place() {
        let shard = ShardId(1);
        let place = |shard, epoch| ShardRecord::Place { shard, epoch, places: vec![PlaceRange::of_cells(1, 5)], seat: None };
        let open = ShardPlacement::default()
            .fold_record(&ShardRecord::Prepare { shard, database: uuid::Uuid::from_u128(2), capacity: 16 }, 1).unwrap()
            .fold_record(&place(shard, 1), 2).unwrap();
        assert!(open.stream_of(shard).is_none());
        let intent = ShardRecord::FenceIntent { shard, epoch: 1, batch: None };
        assert!(open.fold_control_frame(&ShardRecord::FenceIntent { shard: ShardId::HOME, epoch: 1, batch: None }, 2).is_err());
        let pending = open.fold_control_frame(&intent, 2).unwrap();
        let recovered = ShardPlacement::decode_placement(&pending.encode_placement().unwrap()).unwrap();
        assert!(recovered.has_fence_intent(shard, 1));
        assert!(!recovered.fold_record(&place(shard, 2), 3).unwrap().has_fence_intent(shard, 1));
        let merged = open.fold_record(&place(ShardId::HOME, 0), 3).unwrap();
        assert!(merged.fold_control_frame(&intent, 3).is_err());
        let merged = recovered.fold_record(&place(ShardId::HOME, 0), 3).unwrap();
        let reopened = ShardPlacement::decode_placement(&merged.encode_placement().unwrap()).unwrap();
        assert!(!reopened.has_fence_intent(shard, 1));
    }

    #[test]
    fn cutover_checked_is_a_placed_snapshot_field_with_the_same_mark_bytes() {
        let never = ShardPlacement::default();
        let marker = ShardRecord::CutoverChecked { time: Timestamp(0) };
        assert_eq!(never.fold_record(&marker, 2).unwrap_err().code, crate::errors::INVALID_PLACEMENT_SNAPSHOT);
        let never_wire = never.placement_snapshot().unwrap().0;
        assert!(never_wire.mark_fold.is_none());

        let prepared = never.fold_record(
            &ShardRecord::Prepare { shard: ShardId(1), database: uuid::Uuid::from_u128(1), capacity: 16 }, 1,
        ).unwrap();
        let before = prepared.encode_placement().unwrap();
        let wire_before = prepared.placement_snapshot().unwrap().0;
        let mark = prepared.mark_fold_state().encode();
        assert_eq!(wire_before.mark_fold.as_deref(), Some(mark.as_slice()));
        assert_eq!(ShardPlacement::decode_placement(&before).unwrap().xact_cutover(), None);

        let checked = prepared.fold_record(&marker, 2).unwrap();
        let after = checked.encode_placement().unwrap();
        let opened = ShardPlacement::decode_placement(&after).unwrap();
        assert_eq!(opened.xact_cutover(), Some((Version(2), Timestamp(0))));
        assert_eq!(opened.mark_fold_state(), checked.mark_fold_state());
        assert_eq!(opened.fold_record(&marker, 2).unwrap().encode_placement().unwrap(), after);
        assert!(opened.fold_record(&marker, 3).is_err());

        let mut forged = checked.placement_snapshot().unwrap().0;
        let mut incomplete = forged.clone();
        let bytes = incomplete.mark_fold.as_deref().unwrap().strip_prefix(FENCE_INTENTS_PREFIX).unwrap();
        let mut control = ControlSnapshot::decode(bytes).unwrap();
        control.cutover_time = None;
        incomplete.mark_fold = Some([FENCE_INTENTS_PREFIX, control.encode_to_vec().as_slice()].concat());
        assert_eq!(ShardPlacement::from_snapshot(incomplete, None).unwrap_err().code,
            crate::errors::INVALID_PLACEMENT_SNAPSHOT);
        forged.registration = None;
        assert_eq!(ShardPlacement::from_snapshot(forged, None).unwrap_err().code,
            crate::errors::INVALID_PLACEMENT_SNAPSHOT);
    }

    #[test]
    fn scan_coverage_keeps_half_open_cell_boundaries_through_a_placement_snapshot() {
        let moving = PlaceRange::of_cells(10, 30);
        let keep = PlaceRange::of_cells(30, 40);
        let prepared = ShardPlacement::default().fold_record(
            &ShardRecord::Prepare { shard: ShardId(1), database: uuid::Uuid::from_u128(1), capacity: 16 }, 1,
        ).unwrap();
        let placement = prepared.fold_record(&ShardRecord::ScanCovered { places: vec![PlaceRange::of_cells(10, 20)] }, 2).unwrap()
            .fold_record(&ShardRecord::ScanCovered { places: vec![PlaceRange::of_cells(20, 30)] }, 3).unwrap()
            .fold_record(&ShardRecord::Place { places: vec![moving.clone()], shard: ShardId(1), epoch: 1, seat: None }, 4).unwrap();
        let reopened = ShardPlacement::decode_placement(&placement.encode_placement().unwrap()).unwrap();
        assert!(reopened.first_split_incomplete());
        assert!(reopened.first_split_unscanned(&[moving]).unwrap().is_empty());
        assert_eq!(reopened.first_split_unscanned(&[PlaceRange::of_cells(20, 40), PlaceRange::Home]).unwrap(),
            vec![PlaceRange::Home, keep]);
    }

    #[test]
    fn prepare_capacity_survives_a_checkpoint_without_a_stream() {
        let first = ShardRecord::Prepare { shard: ShardId(1), database: uuid::Uuid::from_u128(4), capacity: 8 };
        let placed = ShardPlacement::default().fold_record(&first, 1).unwrap();
        assert_eq!(placed.own_streams().next(), None);
        let restored = ShardPlacement::decode_placement(&placed.encode_placement().unwrap()).unwrap();
        assert_eq!(restored.capacity(), NonZeroU32::new(8));
        assert!(restored.registers_units());
        let mut missing = placed.placement_snapshot().unwrap().0;
        missing.capacity = None;
        assert_eq!(ShardPlacement::from_snapshot(missing, None).unwrap_err().code, crate::errors::INVALID_PLACEMENT_SNAPSHOT);

        let grow = ShardRecord::Prepare { shard: ShardId(3), database: uuid::Uuid::from_u128(6), capacity: 9 };
        assert_eq!(restored.fold_record(&grow, 2).unwrap_err().code, crate::errors::INVALID_PLACEMENT_SNAPSHOT);
        assert!(ShardPlacement::default().placement_snapshot().unwrap().0.capacity.is_none());
    }

    /// SHARD-v2 §5.1: a shard's scopes, its registration, its markers and home's owed grants survive a root snapshot.
    /// An install restores the anchors from the root's anchor-table page (§2).
    /// A database never placed encodes none of them.
    #[test]
    fn unit_scopes_round_trip_a_snapshot_without_their_anchors_and_a_never_placed_database_encodes_none() {
        use rtdb_format::log_record::shard::ScopedErase;
        let never = ShardPlacement::default();
        let wire = never.placement_snapshot().unwrap().0;
        assert!(wire.registration.is_none() && wire.markers.is_empty() && wire.scoped_grants.is_empty());
        assert!(wire.mark_fold.is_none());
        assert!(!never.registers_units() && !never.scopes_erasure());

        let prepared = never.fold_record(&ShardRecord::Prepare { shard: ShardId(1), database: uuid::Uuid::from_u128(9), capacity: 16 }, 3).unwrap();
        assert!(prepared.registers_units() && !prepared.scopes_erasure(), "the first split's scan runs before any erase is scoped");
        let placed = prepared.fold_record(&seated(1, 1, None), 4).unwrap();
        assert!(placed.registers_units() && placed.scopes_erasure());
        let scoped = placed
            .fold_anchor(&UnitAnchorKey::of(&[1; 8]).unwrap(), &AnchorChange::Register { place: Place::At([0x40, 0, 0, 1]) }).unwrap()
            .fold_anchor(&UnitAnchorKey::of(&[1; 8]).unwrap(), &AnchorChange::Erasing { plan: [7; 32], since_micros: 50, attempt: crate::history::AnchorAttempt::Unqualified }).unwrap()
            .fold_anchor(&UnitAnchorKey::of(&[2; 8]).unwrap(), &AnchorChange::Register { place: Place::Home }).unwrap()
            .fold_anchor(&UnitAnchorKey::of(&[2; 8]).unwrap(), &AnchorChange::Erasing { plan: [8; 32], since_micros: 51, attempt: crate::history::AnchorAttempt::Unqualified }).unwrap()
            .fold_anchor(&UnitAnchorKey::of(&[2; 8]).unwrap(), &AnchorChange::Close { plan: [8; 32], at: 9, attempt: crate::history::AnchorAttempt::Unqualified }).unwrap()
            .fold_anchor(&UnitAnchorKey::of(&[2; 8]).unwrap(), &AnchorChange::Compact).unwrap()
            .fold_marker(&[1; 32], Place::At([0x40, 0, 0, 1])).fold_marker(&[2; 32], Place::Home)
            .fold_record(&ShardRecord::ScopedGrant {
                v: 12, coordinator: ShardId(1), participants: vec![ShardId::HOME, ShardId(1)],
                scope: ScopedErase { units: vec![UnitAnchorKey::of(&[1; 8]).unwrap()], plan: [7; 32], resolves: Some(([3; 16], 40)) }, marked: 0,
            }, 11).unwrap();
        assert_eq!(scoped.unit_scopes().grants().len(), 1);
        assert!(scoped.unit_scopes().is_marked(&[1; 32], Place::At([0x40, 0, 0, 1])));
        let bytes = scoped.encode_placement().unwrap();
        assert!(!bytes.windows(32).any(|window| window == [8u8; 32]), "the snapshot holds no anchor row: only unit 2's anchor names plan 8");
        let decoded = ShardPlacement::decode_placement(&bytes).unwrap();
        assert!(decoded.unit_scopes().anchors().is_empty(), "the snapshot carries no anchor");
        assert_eq!(decoded.with_anchors(scoped.unit_scopes().anchors().clone()), scoped);
        assert!(ShardPlacement::from_snapshot(proto::ShardPlacementSnapshot {
            version: Some(0), registration: Some(3), ..Default::default()
        }, None).is_err(), "a registration that is neither scanning nor placed");
    }

    /// SHARD-v2 §5.1 §2: a map whose only state is its anchors records nothing in its snapshot, so it writes none, and the map
    /// restored from no snapshot with its anchors is the map.
    #[test]
    fn a_map_holding_only_anchors_writes_no_snapshot() {
        let anchored = ShardPlacement::default()
            .fold_anchor(&UnitAnchorKey::of(&[1; 8]).unwrap(), &AnchorChange::Register { place: Place::At([0x5a, 0x6b, 0x7c, 0x8d]) }).unwrap();
        assert!(anchored.snapshot_is_absent(), "its snapshot records nothing");
        assert_eq!(ShardPlacement::default().with_anchors(anchored.unit_scopes().anchors().clone()), anchored);
    }

    #[test]
    fn binding_premise_requires_a_marker_and_cannot_reappear_after_closure_retirement() {
        let point = BindingPoint { cell: 0x3000_0000_0000_0000, subject: [9; 32] };
        let unit = BoundUnit::new_dated(point.cell, 0, [3; 10]).unwrap();
        let digest = unit.anchor().digest().0;
        let carrier = Place::At([0x40, 0, 0, 0]);
        let prior = ShardPlacement::default();
        assert!(prior.fold_binding_premise(point, unit, carrier).is_err());
        let marked = prior.fold_marker(&digest, carrier);
        assert_eq!(marked.unit_scopes().binding_at(&point, carrier), None);
        let live = marked.fold_binding_premise(point, unit, carrier).unwrap();
        let reopened = ShardPlacement::decode_placement(&live.encode_placement().unwrap()).unwrap();
        assert_eq!(reopened.unit_scopes().binding_at(&point, carrier), Some(unit));
        assert_eq!(reopened.unit_scopes().binding_at(&point, Place::Home), None);

        let moved = [PlacedRange::Prefixes { start: 0x4000_0000, end: Some(0x8000_0000) }];
        let receiver = prior.with_carried_scopes(&reopened.moved_scopes(&moved));
        assert_eq!(receiver.unit_scopes().binding_at(&point, carrier), Some(unit));
        let mut closed = receiver.close_units(&[digest], 7);
        assert!(closed.fold_binding_premise(point, unit, carrier).is_err());
        Arc::make_mut(&mut closed.erased_units).remove(&digest);
        assert_eq!(closed.unit_scopes().binding_at(&point, carrier), None);
        assert_eq!(ShardPlacement::decode_placement(&closed.encode_placement().unwrap()).unwrap(), closed);
        let erased_giver = reopened.close_units(&[digest], 8);
        let settled = receiver.with_carried_scopes(&erased_giver.moved_scopes(&moved));
        assert_eq!(settled.unit_scopes().binding_at(&point, carrier), None);

        let places = vec![PlaceRange::Prefixes { start: [0x40, 0, 0, 0], end: Some([0x80, 0, 0, 0]) }];
        let away = reopened.fold_record(&ShardRecord::Place {
            places: places.clone(), shard: ShardId(1), epoch: 1, seat: None,
        }, 12).unwrap();
        assert!(away.unit_scopes().is_marked(&digest, carrier));
        assert_eq!(away.unit_scopes().binding_at(&point, carrier), None);
        let back = away.fold_record(&ShardRecord::Place { places, shard: ShardId::HOME, epoch: 0, seat: None }, 20).unwrap();
        assert_eq!(back.unit_scopes().binding_at(&point, carrier), None);
    }

    /// SHARD-v2 §5.1 K13: a `Place` carries the giver's closures with the anchors and markers it moves, and the receiver keeps
    /// a closure it folded first at its own version.
    #[test]
    fn k13_a_receiver_joins_the_giver_s_closures_anchors_and_markers() {
        let low = UnitAnchorKey::from_parts(0x4000_0000_0000_0000, rtdb_value::unit_digest::UnitDigest([0x90; 32]));
        let giver = ShardPlacement::default().close_units(&[[9; 32]], 7)
            .fold_anchor(&low, &AnchorChange::Register { place: Place::At([0x40, 0, 0, 0]) }).unwrap()
            .fold_marker(&low.digest().0, Place::At([0x40, 0, 0, 0]));
        let carried = giver.moved_scopes(&[PlacedRange::Prefixes { start: 0x4000_0000, end: Some(0x8000_0000) }]);
        assert_eq!(carried.anchors.keys().copied().collect::<Vec<_>>(), vec![low]);
        let receiver = ShardPlacement::default().close_units(&[[9; 32]], 5).with_carried_scopes(&carried);
        assert!(receiver.is_unit_erased(&[9; 32]) && receiver.unit_scopes().anchor(&low).is_some());
        assert!(receiver.unit_scopes().is_marked(&low.digest().0, Place::At([0x40, 0, 0, 0])));
        assert_eq!(receiver.with_carried_scopes(&carried), receiver, "a carry folded twice");
    }

    #[test]
    fn a_place_that_bumps_an_epoch_fences_the_shard_at_its_version() {
        let placement = ShardPlacement::default()
            .fold_record(&ShardRecord::Place { places: vec![PlaceRange::Prefixes { start: [0, 0, 0, 0], end: Some([0x80, 0, 0, 0]) }], shard: ShardId(1), epoch: 1, seat: None }, 4).unwrap();
        assert_eq!(placement.fenced_through(ShardId(1)), 0, "a first Place fences nothing");
        let fenced = placement
            .fold_record(&ShardRecord::Place { places: vec![PlaceRange::Prefixes { start: [0, 0, 0, 0], end: Some([0x80, 0, 0, 0]) }], shard: ShardId(1), epoch: 2, seat: None }, 9).unwrap();
        assert_eq!(fenced.fenced_through(ShardId(1)), 9);
        let decoded = ShardPlacement::decode_placement(&fenced.encode_placement().unwrap()).unwrap();
        assert_eq!(decoded, fenced, "the fence and the last grants survive a snapshot");
    }

    #[test]
    fn a_placement_snapshot_without_stage_2_holds_no_stream_and_round_trips_one() {
        use crate::history::DbHead;
        use prost::Message as _;
        let placed = DbHead::genesis([1; 16]).fold_shard_record(&place_record(1, 9), 4).unwrap();
        let wire = placed.shard_placement().placement_snapshot().unwrap().0;
        assert!(wire.streams.is_empty() && wire.prepared.is_empty() && wire.lease.is_none() && wire.last_grants.is_empty(), "stage 1 writes no stage-2 entry");
        let streamed = placed.fold_shard_record(&ShardRecord::Stream { shard: ShardId(1), database: uuid::Uuid::from_u128(5) }, 6).unwrap();
        let mark = ShardRecord::Mark { time_floor: None, tenure_from: None, issued: Vec::new(), w: 7, lease_v: 1_000, lease_t: 2_000, lease_r: 30, last_grant: LastGrant::Full(vec![grant(1, 6)]), home_epoch: 1, fold: [0; 32] };
        let moved = streamed.fold_shard_record(&sealed(streamed.shard_placement(), &mark, 7), 7).unwrap();
        let decoded = DbHead::restore(&moved.snapshots().unwrap(), &crate::catalog::roots::host_inventory()).unwrap();
        assert_eq!(decoded.shard_placement(), moved.shard_placement());
        assert_eq!(decoded.shard_placement().stream_of(ShardId(1)).unwrap().since, 6);
        assert_eq!(decoded.shard_placement().lease(), Some(VersionLease { through_version: 1_000, through_micros: 2_000, through_reservation: 30 }),
            "the reservation bound survives the snapshot (SHARD-v2 R40)");
        assert_eq!(decoded.shard_placement().last_grant(ShardId(1)), Some(6));
    }

    #[test]
    fn the_placement_register_folds_the_frame_s_shard_record_and_round_trips_its_snapshot() {
        let empty = ShardPlacement::default();
        let place = ShardRecord::Place {
            places: vec![PlaceRange::Prefixes { start: [0x40, 0, 0, 0], end: Some([0x80, 0, 0, 0]) }], shard: ShardId(1), epoch: 2, seat: None,
        };
        let placed = empty.fold_record(&place, 5).unwrap();
        assert_eq!(owner(&placed, at(0x4000_0000)), Owner { shard: ShardId(1), epoch: Some(2) });
        let staged = placed.fold_record(&ShardRecord::Prepare { shard: ShardId(1), database: uuid::Uuid::from_u128(7), capacity: 16 }, 6).unwrap()
            .fold_record(&ShardRecord::Stream { shard: ShardId(1), database: uuid::Uuid::from_u128(7) }, 7).unwrap()
            .fold_sealed(&ShardRecord::Mark { time_floor: None, tenure_from: None, issued: Vec::new(), w: 8, lease_v: 9, lease_t: 10, lease_r: 0, last_grant: LastGrant::Delta(vec![]), home_epoch: 1, fold: [0; 32] }, 8).unwrap()
            .fold_record(&ShardRecord::Copy { v: 3, kind: rtdb_format::log_record::shard::CopyKind::Void }, 9).unwrap();
        assert_eq!(staged.stream_of(ShardId(1)).map(|stream| stream.since), Some(7));
        assert_eq!(ShardPlacement::decode_placement(&staged.encode_placement().unwrap()).unwrap(), staged);
        assert_eq!(ShardPlacement::decode_placement(&empty.encode_placement().unwrap()).unwrap(), empty);
        assert_eq!(placed.fold_record(&place, 5).unwrap_err().code.name, "rtdb/transaction-order", "a refused Place leaves the map");
    }

    #[test]
    fn a_placement_snapshot_with_overlapping_or_home_owned_ranges_is_refused() {
        let snapshot = |ranges: Vec<(u64, Option<u64>, u32)>| proto::ShardPlacementSnapshot {
            version: Some(1),
            cells: ranges.into_iter().map(|(start, end, shard)| proto::PlacedCellEntry { start: Some(start), end, shard: Some(shard) }).collect(),
            ..Default::default()
        };
        let mut valid = ShardPlacement::default();
        valid.place(&[cells(0, Some(10))], ShardId(1), 1, 1).unwrap();
        valid.place(&[cells(10, None)], ShardId(2), 1, 2).unwrap();
        assert_eq!(ShardPlacement::decode_placement(&valid.encode_placement().unwrap()).unwrap().ranges_of(ShardId(2)),
            vec![cells(10, None)]);
        for refused in [vec![(0, Some(10), 1), (5, Some(20), 2)], vec![(4, Some(4), 1)], vec![(9, Some(4), 1)], vec![(0, Some(10), 0)], vec![(10, None, 1), (11, None, 2)]] {
            assert_eq!(ShardPlacement::from_snapshot(snapshot(refused), None).unwrap_err().code.name, "rtdb.shard/invalid-placement-snapshot");
        }
        let legacy = proto::ShardPlacementSnapshot {
            version: Some(1), ranges: vec![proto::PlacedRangeEntry { start: Some(0), end: Some(10), shard: Some(1) }], ..Default::default()
        };
        assert_eq!(ShardPlacement::from_snapshot(legacy, None).unwrap_err().code.name, "rtdb.shard/invalid-placement-snapshot", "prefix ranges belong to the earlier schema");
    }

    #[test]
    fn the_owner_of_a_moved_place_changes_at_the_place_version_and_not_before() {
        let mut placement = ShardPlacement::default();
        placement.place(&[prefixes(0x4000_0000, Some(0x8000_0000))], ShardId(1), 1, 10).unwrap();
        placement.place(&[prefixes(0x5000_0000, Some(0x6000_0000))], ShardId(2), 1, 20).unwrap();
        let moved = at(0x5500_0000);
        assert_eq!(owner_at(&placement, moved, 10).unwrap(), Owner { shard: ShardId(1), epoch: Some(1) });
        assert_eq!(owner_at(&placement, moved, 19).unwrap(), Owner { shard: ShardId(1), epoch: Some(1) }, "before the Place version");
        assert_eq!(owner_at(&placement, moved, 20).unwrap(), Owner { shard: ShardId(2), epoch: Some(1) }, "at the Place version");
        assert_eq!(owner_at(&placement, moved, 1_000).unwrap(), owner(&placement, moved), "after it, the current owner");
        assert_eq!(owner_at(&placement, at(0x4000_0000), 20).unwrap().shard, ShardId(1), "a place the Place left alone keeps its owner");
        assert_eq!(owner_at(&placement, moved, 9).unwrap().shard, ShardId::HOME, "before any Place everything is home's");
        assert_eq!(owner_at(&placement, Place::Home, 15).unwrap().shard, ShardId::HOME);
    }

    #[test]
    fn a_failover_place_changes_the_owner_s_epoch_at_its_version() {
        let mut placement = ShardPlacement::default();
        placement.place(&[prefixes(0x4000_0000, Some(0x8000_0000))], ShardId(1), 1, 10).unwrap();
        placement.place(&[prefixes(0x4000_0000, Some(0x8000_0000))], ShardId(1), 2, 30).unwrap();
        assert_eq!(owner_at(&placement, at(0x4100_0000), 29).unwrap(), Owner { shard: ShardId(1), epoch: Some(1) });
        assert_eq!(owner_at(&placement, at(0x4100_0000), 30).unwrap(), Owner { shard: ShardId(1), epoch: Some(2) });
    }

    #[test]
    fn hold_trail_survives_checkpoint_and_keeps_a_merged_away_giver() {
        let mut placement = ShardPlacement::default();
        placement.place(&[prefixes(5, Some(6))], ShardId(1), 1, 10).unwrap();
        placement.stream(ShardId(2), [2; 16], 15).unwrap();
        placement.place(&[prefixes(5, Some(6))], ShardId(2), 1, 20).unwrap();
        placement.place(&[prefixes(5, Some(6))], ShardId::HOME, 1, 30).unwrap();
        placement = placement.trim_hold_trail(30, 12);
        assert_eq!(placement.trail_floor(), 10);
        let sections = Entry::new(placement.snapshot_sections(12).unwrap()).unwrap();
        assert_eq!(sections.section(PlacementTrailSnapshot::NAME).unwrap().schema(), PlacementTrailSnapshot::ID);
        let restored = ShardPlacement::restore_sections(&sections).unwrap();
        restored.require_hold_trail(12).unwrap();
        assert_eq!(restored.changes(10, 30), placement.changes(10, 30));
        assert_eq!(restored.historical_owners(&BTreeSet::from([at(5)]), Version(12), Version(31)), BTreeSet::from([
            (ShardId(1), Tenure { from: Version(12), to: Version(19) }),
            (ShardId(2), Tenure { from: Version(20), to: Version(29) }),
            (ShardId::HOME, Tenure { from: Version(30), to: Version(31) }),
        ]));
        assert_eq!(restored.require_hold_trail(9).unwrap_err().code, rtdb_log::errors::LOG_CORRUPTED);
        let placement_only = Entry::new(vec![sections.section(PlacementSnapshot::NAME).unwrap().clone()]).unwrap();
        assert_eq!(ShardPlacement::restore_sections(&placement_only).unwrap_err().code, rtdb_log::errors::LOG_CORRUPTED);

        let trail_only = Entry::new(vec![sections.section(PlacementTrailSnapshot::NAME).unwrap().clone()]).unwrap();
        assert_eq!(ShardPlacement::restore_sections(&trail_only).unwrap_err().code, rtdb_log::errors::LOG_CORRUPTED);

        let unplaced = ShardPlacement::default().encode_placement().unwrap();
        let unplaced = Entry::try_decode(&unplaced).unwrap();
        assert!(unplaced.section(PlacementTrailSnapshot::NAME).is_none());
        let stray_trail = Entry::new(unplaced.sections().iter().chain(trail_only.sections()).cloned().collect()).unwrap();
        assert_eq!(ShardPlacement::restore_sections(&stray_trail).unwrap_err().code, rtdb_log::errors::LOG_CORRUPTED);
    }

    #[test]
    fn an_unplaced_database_answers_home_at_every_cut() {
        let placement = ShardPlacement::default();
        for cut in [0, 1, u64::MAX] {
            assert_eq!(owner_at(&placement, at(5), cut).unwrap(), Owner { shard: ShardId::HOME, epoch: None });
        }
    }

    #[test]
    fn each_place_leaves_one_change_at_its_version_naming_the_givers_and_the_receiver_s_epoch() {
        let mut placement = ShardPlacement::default();
        placement.place(&[prefixes(0x4000_0000, Some(0x8000_0000))], ShardId(1), 1, 10).unwrap();
        // A split: shard 2 takes part of shard 1's range and part that was home's.
        placement.place(&[prefixes(0x7000_0000, Some(0x9000_0000))], ShardId(2), 1, 20).unwrap();
        // A failover: the same ranges under epoch + 1.
        placement.place(&[prefixes(0x7000_0000, Some(0x9000_0000))], ShardId(2), 2, 30).unwrap();
        // A merge gives them back to home; a Place of no range moves no place.
        placement.place(&[prefixes(0x7000_0000, Some(0x9000_0000))], ShardId::HOME, 0, 40).unwrap();
        placement.place(&[], ShardId(1), 2, 50).unwrap();
        let all = placement.changes(0, u64::MAX);
        assert_eq!(all.iter().map(|change| change.version).collect::<Vec<_>>(), vec![10, 20, 30, 40], "once each, at the Place version");
        assert_eq!(all[0].from, BTreeSet::from([ShardId::HOME]));
        assert_eq!(all[0].to, Owner { shard: ShardId(1), epoch: Some(1) });
        assert_eq!(all[1].places, vec![prefixes(0x7000_0000, Some(0x9000_0000))]);
        assert_eq!(all[1].from, BTreeSet::from([ShardId::HOME, ShardId(1)]), "both the giving shard and the home part");
        assert_eq!(all[1].to, Owner { shard: ShardId(2), epoch: Some(1) });
        assert_eq!(all[2].from, BTreeSet::from([ShardId(2)]), "a failover gives from the shard itself");
        assert_eq!(all[2].to, Owner { shard: ShardId(2), epoch: Some(2) }, "to the same shard under the next epoch");
        assert_eq!(all[3].to, Owner { shard: ShardId::HOME, epoch: None });
        assert_eq!(all[3].from, BTreeSet::from([ShardId(2)]));
        assert_eq!(placement.changes(10, 30).iter().map(|change| change.version).collect::<Vec<_>>(), vec![20, 30], "a window is (after, through]");
        assert!(placement.changes(40, u64::MAX).is_empty());
        assert!(ShardPlacement::default().changes(0, u64::MAX).is_empty(), "N = 1 emits none");
    }

    #[test]
    fn a_place_range_converts_from_the_record_s_big_endian_prefixes() {
        let range = PlaceRange::Prefixes { start: [0x40, 0, 0, 1], end: None };
        assert_eq!(PlacedRange::from(&range), prefixes(0x4000_0001, None));
        assert_eq!(PlacedRange::from(&PlaceRange::Home), PlacedRange::Home);
        assert!(prefixes(0x4000_0001, None).holds(cell(u32::MAX, 5)));
        assert!(!prefixes(0x4000_0001, None).holds(cell(0x4000_0000, u32::MAX)), "the cells of the prefix below it are not its");
        assert!(prefixes(0x4000_0001, None).holds(cell(0x4000_0001, 0)));
        assert!(!prefixes(0x4000_0001, None).holds(Cell::Home));
        assert!(PlacedRange::Home.holds(Cell::Home));
        assert!(!PlacedRange::Home.holds(cell(1, 1)));
    }

    #[test]
    fn a_place_inside_a_place_splits_it_and_owners_at_tiles_its_cells_by_owner() {
        let mut placement = ShardPlacement::default();
        let split = at(7);
        assert_eq!(placement.owners(split), vec![(Place::At([0, 0, 0, 7]).cells().unwrap(), Owner { shard: ShardId::HOME, epoch: None })], "an unplaced place is one run of home's");
        assert!(placement.owners(Place::Home).is_empty(), "home has no cells to name");
        assert_eq!(placement.sole_owner(Place::Home), Some(Owner { shard: ShardId::HOME, epoch: None }));
        // Shard 1 takes all of place 7; then shard 2 takes the upper half of its cells.
        placement.place(&[prefixes(7, Some(8))], ShardId(1), 1, 10).unwrap();
        assert_eq!(placement.sole_owner(split), Some(Owner { shard: ShardId(1), epoch: Some(1) }));
        let half = 7u64 << 32 | 0x8000_0000;
        placement.place(&[cells(half, Some(8 << 32))], ShardId(2), 4, 20).unwrap();
        let lower = CellRange { start: 7 << 32, end: Some(half) };
        let upper = CellRange { start: half, end: Some(8 << 32) };
        assert_eq!(placement.owners(split), vec![
            (lower, Owner { shard: ShardId(1), epoch: Some(1) }),
            (upper, Owner { shard: ShardId(2), epoch: Some(4) }),
        ]);
        assert!(placement.is_split(split) && placement.sole_owner(split).is_none(), "a split place has no sole owner");
        assert!(!placement.is_split(at(8)) && !placement.is_split(Place::Home));
        assert_eq!(placement.owner(cell(7, 0x7fff_ffff)).shard, ShardId(1));
        assert_eq!(placement.owner(cell(7, 0x8000_0000)).shard, ShardId(2), "the end of one slice is the start of the next");
        assert_eq!(placement.owner(cell(7, u32::MAX)).shard, ShardId(2));
        assert_eq!(placement.owner(cell(8, 0)).shard, ShardId::HOME);
        assert_eq!(placement.owner(Cell::Home).shard, ShardId::HOME);
        assert_eq!(placement.ranges_of(ShardId(1)), vec![cells(7 << 32, Some(half))], "a range ending inside a place is written as cells");
        assert_eq!(placement.ranges_of(ShardId(2)), vec![cells(half, Some(8 << 32))]);
        // The cut decides: before 20 the whole place is shard 1's.
        assert_eq!(placement.owners_at(split, 19).unwrap().len(), 1);
        assert_eq!(placement.sole_owner_at(split, 19).unwrap(), Some(Owner { shard: ShardId(1), epoch: Some(1) }));
        assert_eq!(placement.sole_owner_at(split, 20).unwrap(), None);
        assert_eq!(placement.owners_at(split, 20).unwrap(), placement.owners(split));
        assert_eq!(placement.owner_at(cell(7, 0x9000_0000), 19).unwrap().shard, ShardId(1));
        assert_eq!(placement.owner_at(cell(7, 0x9000_0000), 20).unwrap().shard, ShardId(2));
        assert_eq!(placement.owner_shards_at(split, 20).unwrap(), BTreeSet::from([ShardId(1), ShardId(2)]));
        assert_eq!(placement.owner_shards_at(Place::Home, 20).unwrap(), BTreeSet::from([ShardId::HOME]));
        assert_eq!(placement.owners_between(split, 0, 100).unwrap(), BTreeSet::from([ShardId::HOME, ShardId(1), ShardId(2)]));
    }

    #[test]
    fn the_owners_of_a_place_tile_its_cell_space_at_every_cut() {
        let mut placement = ShardPlacement::default();
        placement.place(&[cells(5 << 32 | 100, Some(5 << 32 | 900))], ShardId(1), 1, 10).unwrap();
        placement.place(&[cells(5 << 32 | 500, Some(6 << 32 | 40))], ShardId(2), 1, 20).unwrap();
        placement.place(&[cells(5 << 32 | 300, Some(5 << 32 | 600))], ShardId::HOME, 0, 30).unwrap();
        for cut in [0, 10, 15, 20, 25, 30, 99] {
            for place in [at(4), at(5), at(6), at(7), Place::At([0xff; 4])] {
                let owners = placement.owners_at(place, cut).unwrap();
                let whole = place.cells().unwrap();
                let ranges: Vec<CellRange> = owners.iter().map(|(range, _)| *range).collect();
                assert_eq!(CellRange::tiles(&ranges, &whole), Ok(()), "place {place:?} at {cut}: {owners:?}");
                assert!(owners.windows(2).all(|pair| pair[0].1 != pair[1].1), "the runs are maximal");
            }
        }
        let owners = placement.owners_at(at(5), 99).unwrap().into_iter().map(|(range, owner)| (range.start as u32, owner.shard.0)).collect::<Vec<_>>();
        assert_eq!(owners, vec![(0, 0), (100, 1), (300, 0), (600, 2)], "home's runs count, and a later Place carves an earlier one");
    }

    #[test]
    fn a_thousand_alternating_ranges_of_one_place_are_accepted_and_the_trail_shares_the_map() {
        let mut placement = ShardPlacement::default();
        // Every other ten cells of place 9 to shard 1: no bound on the slices of a place (SHARD-v2 R57 §7).
        for index in 0..1000u64 {
            let start = 9u64 << 32 | index * 20;
            placement.place(&[cells(start, Some(start + 10))], ShardId(1), 1, index + 1).unwrap();
        }
        assert_eq!(placement.owners(at(9)).len(), 2000, "1000 runs of shard 1, with the home runs between and after");
        assert_eq!(placement.ranges_of(ShardId(1)).len(), 1000, "non-adjacent ranges of one owner are legal");
        assert_eq!(placement.owners_at(at(9), 1).unwrap().len(), 2, "the cut sees the first Place alone");
    }

    #[test]
    fn adjacent_ranges_of_one_owner_are_joined_on_fold_and_refused_in_a_snapshot() {
        let mut placement = ShardPlacement::default();
        placement.place(&[cells(9 << 32, Some(9 << 32 | 10))], ShardId(1), 1, 1).unwrap();
        placement.place(&[cells(9 << 32 | 10, Some(9 << 32 | 20))], ShardId(1), 1, 2).unwrap();
        assert_eq!(placement.ranges_of(ShardId(1)), vec![cells(9 << 32, Some(9 << 32 | 20))], "the second Place joins the first");
        placement.place(&[cells(9 << 32 | 5, Some(9 << 32 | 8))], ShardId(2), 1, 3).unwrap();
        placement.place(&[cells(9 << 32 | 5, Some(9 << 32 | 8))], ShardId(1), 1, 4).unwrap();
        assert_eq!(placement.ranges_of(ShardId(1)), vec![cells(9 << 32, Some(9 << 32 | 20))], "a hole filled by the same owner joins both sides");
        let entries = vec![
            proto::PlacedCellEntry { start: Some(9 << 32), end: Some(9 << 32 | 10), shard: Some(1) },
            proto::PlacedCellEntry { start: Some(9 << 32 | 10), end: Some(9 << 32 | 20), shard: Some(1) },
        ];
        let snapshot = proto::ShardPlacementSnapshot { version: Some(1), cells: entries, ..Default::default() };
        assert_eq!(ShardPlacement::from_snapshot(snapshot, None).unwrap_err().code.name, "rtdb.shard/invalid-placement-snapshot");
    }

    #[test]
    fn a_non_canonical_trail_is_refused_on_replay() {
        // An empty range is refused by the fold, as the replay of a record stream runs it.
        let record = ShardRecord::Place {
            places: vec![PlaceRange::Cells { start: (9u64 << 32).to_be_bytes(), end: Some((9u64 << 32).to_be_bytes()) }],
            shard: ShardId(1), epoch: 1, seat: None,
        };
        assert_eq!(ShardPlacement::default().fold_record(&record, 1).unwrap_err().code.name, PLACEMENT_INVALID);
    }

    #[test]
    fn the_split_owners_are_every_owner_of_a_place_a_range_cuts_and_none_while_no_place_is_cut() {
        let mut placement = ShardPlacement::default();
        assert!(placement.split_owners().is_empty(), "N = 1: no range, no split place");
        placement.place(&[prefixes(3, Some(4))], ShardId(1), 1, 10).unwrap();
        assert!(placement.split_owners().is_empty(), "a range that moves whole places cuts none");
        placement.place(&[cells(5 << 32 | 0x8000_0000, Some(6 << 32))], ShardId(2), 1, 20).unwrap();
        assert_eq!(placement.split_owners(), BTreeSet::from([ShardId::HOME, ShardId(2)]), "home keeps the other half of place 5");
        placement.place(&[cells(5 << 32 | 0x8000_0000, Some(6 << 32))], ShardId::HOME, 1, 30).unwrap();
        assert!(placement.split_owners().is_empty(), "given back, the place is whole");
    }

    #[test]
    fn a_range_that_gives_a_slice_back_merges_the_place_and_the_cells_of_two_prefixes_compare_equal_as_one_range() {
        let mut placement = ShardPlacement::default();
        let half = 3u64 << 32 | 0x8000_0000;
        placement.place(&[prefixes(3, Some(4))], ShardId(1), 1, 10).unwrap();
        placement.place(&[cells(half, Some(4 << 32))], ShardId(2), 1, 20).unwrap();
        assert!(placement.is_split(at(3)));
        // Merge back: shard 2's slice returns to shard 1, and the two runs are one.
        placement.place(&[cells(half, Some(4 << 32))], ShardId(1), 1, 30).unwrap();
        assert!(!placement.is_split(at(3)), "adjacent cells of one owner are one slice");
        assert_eq!(placement.sole_owner(at(3)).unwrap().shard, ShardId(1));
        assert_eq!(placement.owners_at(at(3), 20).unwrap().len(), 2, "the cut still sees the split");
        assert_eq!(
            PlacedRange::coalesced(&[cells(3 << 32, Some(half)), cells(half, Some(4 << 32))]),
            vec![prefixes(3, Some(4))], "two adjacent ranges are the one range, written as the prefixes it moves whole");
        assert_eq!(PlacedRange::coalesced(&[prefixes(3, Some(4)), PlacedRange::Home]), PlacedRange::coalesced(&[cells(3 << 32, Some(4 << 32))]));
        assert!(cells(3 << 32 | 5, Some(3 << 32 | 9)).overlaps(&prefixes(3, Some(4))));
        assert!(!cells(3 << 32 | 5, Some(3 << 32 | 9)).overlaps(&prefixes(4, None)));
    }

    #[test]
    fn at_one_shard_every_cell_is_home_s_in_one_run_and_the_map_encodes_no_byte() {
        let placement = ShardPlacement::default();
        for cut in [0, 7, u64::MAX] {
            for place in [Place::Home, at(0), at(0x7fff_ffff), at(u32::MAX)] {
                assert_eq!(placement.sole_owner_at(place, cut).unwrap(), Some(Owner { shard: ShardId::HOME, epoch: None }));
                assert!(placement.owners_at(place, cut).unwrap().len() <= 1, "an unplaced place is one run of home's");
            }
            assert_eq!(placement.owner_at(cell(3, 9), cut).unwrap(), Owner { shard: ShardId::HOME, epoch: None });
            assert_eq!(placement.cells_of_at(ShardId::HOME, cut).unwrap(), vec![CellRange::ALL], "home holds every cell");
            assert!(placement.cells_of_at(ShardId(1), cut).unwrap().is_empty());
        }
        assert!(placement.is_absent(), "no placement byte is folded at N = 1");
        assert_eq!(placement.range_owners(&prefixes(1, Some(2))), BTreeSet::from([ShardId::HOME]));
        assert_eq!(placement.range_owners(&PlacedRange::Home), BTreeSet::from([ShardId::HOME]));
        assert_eq!(placement.owner_shards(at(5)), BTreeSet::from([ShardId::HOME]));
        let mut placed = ShardPlacement::default();
        placed.place(&[cells(5 << 32 | 8, Some(6 << 32))], ShardId(2), 1, 4).unwrap();
        assert_eq!(placed.range_owners(&prefixes(5, Some(6))), BTreeSet::from([ShardId::HOME, ShardId(2)]), "a range over a slice names its giver and home's rest");
        assert_eq!(placed.cells_of_at(ShardId::HOME, 4).unwrap(), vec![CellRange { start: 0, end: Some(5 << 32 | 8) }, CellRange { start: 6 << 32, end: None }]);
        assert_eq!(placed.cells_of_at(ShardId(2), 4).unwrap(), vec![CellRange { start: 5 << 32 | 8, end: Some(6 << 32) }]);
        assert_eq!(placed.require_sole_owner(at(5)).unwrap_err().code, crate::errors::PLACE_SPLIT);
        assert_eq!(placed.require_sole_owner_at(at(5), 4).unwrap_err().code, crate::errors::PLACE_SPLIT);
        assert_eq!(placed.require_sole_owner_at(at(5), 3).unwrap().shard, ShardId::HOME, "before the Place the place is one run");
        assert_eq!(placed.owns_place(ShardId(2), at(5)).unwrap_err().code, crate::errors::PLACE_SPLIT, "a shard that owns part of a split place owns no whole of it");
        assert!(!placed.owns_place(ShardId(3), at(5)).unwrap(), "a shard that owns none of it owns none of it");
        assert!(placed.owns_place(ShardId::HOME, Place::Home).unwrap());
        assert!(placed.owns_place(ShardId::HOME, at(9)).unwrap());
    }

    #[test]
    fn a_place_range_that_is_empty_in_cells_is_refused_and_a_cell_range_converts_from_the_record() {
        let mut placement = ShardPlacement::default();
        assert_eq!(placement.place(&[cells(9, Some(9))], ShardId(1), 1, 3).unwrap_err().code.name, PLACEMENT_INVALID);
        assert_eq!(placement.place(&[cells(9, Some(2))], ShardId(1), 1, 3).unwrap_err().code.name, PLACEMENT_INVALID);
        let record = PlaceRange::Cells { start: 9u64.to_be_bytes(), end: None };
        assert_eq!(PlacedRange::from(&record), cells(9, None));
        assert_eq!(PlacedRange::from(&record).bounds(), Some((9, 1 << 64)));
        assert_eq!(PlacedRange::from(&PlaceRange::Prefixes { start: [0, 0, 0, 2], end: None }).bounds(), Some((2 << 32, 1 << 64)));
    }

    // Fixtures are guesses (unrun): shard 1 takes prefix 5 at version 10 under epoch 1.
    fn adoption_record(shard: u32, place: u64) -> ShardRecord { ShardRecord::Adoption { place, shard: ShardId(shard) } }

    #[test]
    fn a_flushed_place_checkpoints_its_exact_giver_partition_until_adopted() {
        use rtdb_value::{coord::Lsn, object::{ObjectName, ObjectRef, ObjectSpace}};

        let prepare = ShardRecord::Prepare { shard: ShardId(1), database: uuid::Uuid::from_bytes([7; 16]), capacity: 16 };
        let one = cells(10, Some(20));
        let two = cells(20, Some(30));
        let to = |range: PlacedRange, shard| ShardRecord::Place {
            places: vec![PlaceRange::of_cells(range.bounds().unwrap().0, range.bounds().unwrap().1)], shard: ShardId(shard), epoch: 1, seat: None,
        };
        let before = ShardPlacement::default().fold_record(&prepare, 1).unwrap()
            .fold_record(&to(one.clone(), 1), 2).unwrap()
            .fold_record(&to(two.clone(), 2), 3).unwrap();
        let giver = |range: PlacedRange, shard| FlushedGiver {
            shard: ShardId(shard), places: vec![PlaceRange::of_cells(range.bounds().unwrap().0, range.bounds().unwrap().1)],
            root: ObjectRef { name: ObjectName { space: ObjectSpace::from_bytes([shard as u8; 32]), seq: 4 }, digest: [3; 32] },
            frontier: Version(4), through: Lsn(4),
        };
        let givers = vec![giver(one.clone(), 1), giver(two.clone(), 2)];
        let closing = |givers| ShardRecord::FlushedPlace {
            places: vec![PlaceRange::of_cells(10, 20), PlaceRange::of_cells(20, 30)],
            shard: ShardId::HOME, epoch: 1, givers,
        };
        assert!(before.fold_record(&closing(vec![giver(one.clone(), 2), giver(two.clone(), 1)]), 5).is_err());
        let placed = before.fold_record(&closing(givers.clone()), 5).unwrap();
        let restored = ShardPlacement::decode_placement(&placed.encode_placement().unwrap()).unwrap();
        assert_eq!(restored.flushed_places().collect::<Vec<_>>(), vec![(Version(5), ShardId::HOME, givers.as_slice())]);
        assert!(restored.fold_record(&ShardRecord::AdoptedRoots { place: 5, givers: vec![givers[0].clone()] }, 6).is_err());
        let finished = restored.fold_record(&ShardRecord::AdoptedRoots { place: 5, givers }, 6).unwrap();
        assert!(finished.flushed_places().next().is_none());
        assert_eq!(finished.owner(Cell::At(25)).shard, ShardId::HOME);
    }

    #[test]
    fn an_adoption_folds_once_below_its_record_for_a_placed_shard_and_is_refused_otherwise() {
        let mut placement = ShardPlacement::default();
        placement.place(&[prefixes(5, Some(6))], ShardId(1), 1, 10).unwrap();
        assert!(!placement.adopted(ShardId(1), 10));
        let adopted = placement.fold_record(&adoption_record(1, 10), 12).unwrap();
        assert!(adopted.adopted(ShardId(1), 10));
        assert_eq!(adopted.adopted_places(ShardId(1)).collect::<Vec<_>>(), vec![10]);
        let again = adopted.fold_record(&adoption_record(1, 10), 15).unwrap();
        assert_eq!(again, adopted, "a repeated adoption keeps the version of its first record");
        for (record, why) in [
            (adoption_record(0, 10), "home adopts nothing"),
            (adoption_record(2, 10), "a shard no Place named"),
            (adoption_record(1, 11), "a Place the map has not folded"),
            (adoption_record(1, 0), "no Place at version 0"),
        ] {
            assert_eq!(placement.fold_record(&record, 12).unwrap_err().code.name, PLACEMENT_INVALID, "{why}");
        }
        assert_eq!(placement.fold_record(&adoption_record(1, 10), 10).unwrap_err().code.name, PLACEMENT_INVALID, "below its record");
    }

    #[test]
    fn the_custody_of_a_moved_cell_is_adopted_from_the_version_of_its_adoption_record() {
        let mut placement = ShardPlacement::default();
        placement.place(&[prefixes(5, Some(6))], ShardId(1), 1, 10).unwrap();
        let moved = Cell::in_place(at(5), 0);
        let before = placement.custody_at(moved, 11, &[]).unwrap();
        assert_eq!((before.owner.shard, before.place, before.adopted), (ShardId(1), Some(10), false), "a committed Place before Adopted");
        let adopted = placement.fold_record(&adoption_record(1, 10), 12).unwrap();
        assert!(!adopted.custody_at(moved, 11, &[]).unwrap().adopted, "a cut below the record had not adopted");
        let after = adopted.custody_at(moved, 12, &[]).unwrap();
        assert_eq!((after.place, after.adopted), (Some(10), true));
        let home_cell = Cell::in_place(at(9), 0);
        let home = adopted.custody_at(home_cell, 12, &[]).unwrap();
        assert_eq!((home.owner.shard, home.place, home.adopted), (ShardId::HOME, None, true), "home's cell is answered at once");
    }

    #[test]
    fn the_adoption_evidence_round_trips_a_snapshot_and_an_unadopted_map_encodes_none() {
        let mut placement = ShardPlacement::default();
        placement.place(&[prefixes(5, Some(6))], ShardId(1), 1, 10).unwrap();
        assert!(placement.placement_snapshot().unwrap().0.adoptions.is_empty(), "no adoption, no byte");
        assert!(!serde_json::to_string(&placement).unwrap().contains("adoptions"));
        let adopted = placement.fold_record(&adoption_record(1, 10), 12).unwrap();
        let decoded = ShardPlacement::decode_placement(&adopted.encode_placement().unwrap()).unwrap();
        assert_eq!(decoded, adopted);
        assert!(decoded.adopted(ShardId(1), 10), "the evidence survives a restart from a root");
        let refused = proto::ShardPlacementSnapshot {
            version: Some(0), adoptions: vec![proto::AdoptionEntry { shard: Some(7), place: Some(1), at: Some(2) }], ..Default::default()
        };
        assert_eq!(ShardPlacement::from_snapshot(refused, None).unwrap_err().code.name, crate::errors::INVALID_PLACEMENT_SNAPSHOT.name);
    }

    /// SHARD-v2 R60 §3: a placed map's restore lapses every live turn at the restore itself and fences every sequence that could
    /// have been issued before it (the durable lease bound included); a turn issued before it whose record lands after it is never
    /// live, though its redemption stays consumed; the book a home rebuilds refuses every pre-restore ticket naming the marker and
    /// resumes above the fence; the fence round-trips a root snapshot; a database never placed is unchanged, byte for byte. (Unrun.)
    #[test]
    fn a_restore_fences_the_book_at_its_own_record_and_a_map_never_placed_is_unchanged() {
        use rtdb_typed::{filter::{Predicate, ValidSelect}, model::TableName, reservation::{ConflictId, Footprint, Refusal, RestoreFence, Ticket}};

        let footprint = || Footprint::Predicate(Predicate {
            table: TableName::new("app", "events").unwrap(), places: [b"one".to_vec()].into(),
            families: Default::default(), valid: ValidSelect::All, filter: None,
        });
        let unplaced = ShardPlacement::default().fold_record(&reserved(3, 900), 12).unwrap();
        assert_eq!(unplaced.restore_reservations(40, 30, Some(300)), unplaced, "N = 1: the restore marker fences, the map is unchanged");

        let mut placement = ShardPlacement::default();
        placement.place(&[prefixes(5, Some(6))], ShardId(1), 1, 10).unwrap();
        let held = placement.fold_record(&reserved(3, 900), 12).unwrap().fold_record(&reserved(4, 950), 13).unwrap();
        let mut leased = held.clone();
        leased.leased(VersionLease { through_version: 20, through_micros: 2_000, through_reservation: 9 });
        let restored = leased.restore_reservations(40, 30, Some(300));
        let fence = RestoreFence { through: 9, marker: 40, cap: 30, cap_time: Some(300) };
        assert_eq!(restored.reservation_fence(), Some(fence), "the fence covers the lease bound, above every issued sequence");
        assert_eq!(restored.reservations().count(), 0, "every live turn lapses at the restore itself");

        let late = restored.fold_record(&reserved(5, 990), 41).unwrap();
        assert_eq!(late.reservations().count(), 0, "a pre-restore turn whose record lands after the restore is never live");
        let conflict = ConflictId { predecessor: 8, attempt: [3; 32] };
        let redeemed = restored.fold_record(&ShardRecord::Reservation { sequence: 6, event: ReservationEvent::Redeemed {
            principal: [1; 32], requirement: rtdb_value::reservation::Requirement::Public, lapse: 990,
            footprint: Footprint::encode_all(&[footprint()]).unwrap(),
            predecessor: conflict.predecessor, attempt: conflict.attempt, lease_micros: 50,
        } }, 42).unwrap();
        assert!(redeemed.reservation_redemption(conflict).is_some() && redeemed.reservations().count() == 0,
            "the conflict is consumed but its pre-restore turn is never live");

        let mut book = restored.reservation_book(Timestamp(20), 0).unwrap();
        assert_eq!(book.sequence(), 9, "the book resumes above the fence");
        assert_eq!(book.admit([1; 16], [1; 32], Some(&Ticket::new([1; 16], 3, Timestamp(900))), Timestamp(20)),
            Err(Refusal::Restored { database: [1; 16], fence }));
        let decoded = ShardPlacement::decode_placement(&restored.encode_placement().unwrap()).unwrap();
        assert_eq!(decoded, restored, "the fence survives a restart from a root");
        let again = restored.restore_reservations(50, 45, None);
        assert_eq!(again.reservation_fence().map(|fence| (fence.through, fence.marker)), Some((9, 50)), "a later restore keeps the highest fence");
    }

    fn reserved(sequence: u64, lapse: i64) -> ShardRecord {
        ShardRecord::Reservation { sequence, event: ReservationEvent::Reserved { principal: [1; 32], requirement: rtdb_value::reservation::Requirement::clauses(&[[[2; 32]]], |set| set).unwrap(), lapse, footprint: vec![9, 9] } }
    }

    /// SHARD-v2 R40: the placement map folds home's reservation records into the book a new home rebuilds, a turn once, an end or
    /// a lapse removing it, a root snapshot carrying the live turns and a map without any encoding none. (Unrun.)
    #[test]
    fn the_reservation_book_folds_once_ends_with_its_turn_and_round_trips_a_snapshot() {
        let mut placement = ShardPlacement::default();
        placement.place(&[prefixes(5, Some(6))], ShardId(1), 1, 10).unwrap();
        assert!(placement.placement_snapshot().unwrap().0.reservations.is_empty(), "no turn, no byte");
        let held = placement.fold_record(&reserved(3, 900), 12).unwrap().fold_record(&reserved(4, 950), 13).unwrap();
        assert_eq!(held.reservations().map(|(sequence, turn)| (sequence, turn.lapse)).collect::<Vec<_>>(), [(3, 900), (4, 950)]);
        let again = held.fold_record(&reserved(3, 1), 14).unwrap();
        assert_eq!(again, held, "a repeated record keeps the first");
        let decoded = ShardPlacement::decode_placement(&held.encode_placement().unwrap()).unwrap();
        assert_eq!(decoded, held, "the live turns survive a restart from a root");
        let ended = held.fold_record(&ShardRecord::Reservation { sequence: 3, event: ReservationEvent::Ended }, 15).unwrap()
            .fold_record(&ShardRecord::Reservation { sequence: 4, event: ReservationEvent::Lapsed }, 16).unwrap();
        assert_eq!(ended.reservations().count(), 0, "an end and a lapse remove their turns");
        assert!(ended.fold_record(&ShardRecord::Reservation { sequence: 3, event: ReservationEvent::Ended }, 17).is_ok(), "ending a gone turn changes nothing");
        assert_eq!(placement.fold_record(&reserved(0, 900), 12).unwrap_err().code.name, PLACEMENT_INVALID);
        let forged = proto::ShardPlacementSnapshot {
            version: Some(0), reservations: vec![proto::ReservationEntry {
                sequence: Some(1), principal: Some(vec![0; 31]), requirement: rtdb_value::reservation::Requirement::Public.encode(), lapse: Some(1), footprint: Some(Vec::new()),
            }], ..Default::default()
        };
        assert_eq!(ShardPlacement::from_snapshot(forged, None).unwrap_err().code.name, crate::errors::INVALID_PLACEMENT_SNAPSHOT.name);
    }

    #[test]
    fn a_redeemed_conflict_cannot_issue_again_after_its_turn_ends_and_home_reopens() {
        use rtdb_typed::{filter::{Predicate, ValidSelect}, model::TableName, reservation::{ConflictId, Footprint}};

        let conflict = ConflictId { predecessor: 8, attempt: [4; 32] };
        let footprint = Footprint::encode_all(&[Footprint::Predicate(Predicate {
            table: TableName::new("app", "events").unwrap(), places: [b"one".to_vec()].into(),
            families: Default::default(), valid: ValidSelect::All, filter: None,
        })]).unwrap();
        let reserve = |sequence| ShardRecord::Reservation { sequence, event: ReservationEvent::Redeemed {
            principal: [1; 32], requirement: rtdb_value::reservation::Requirement::clauses(&[[[2; 32]]], |set| set).unwrap(), lapse: 900, footprint: footprint.clone(),
            predecessor: conflict.predecessor, attempt: conflict.attempt, lease_micros: 300,
        } };
        let held = ShardPlacement::default().fold_record(&reserve(3), 12).unwrap();
        let reopened = ShardPlacement::decode_placement(&held.encode_placement().unwrap()).unwrap();
        assert_eq!(held.reservations().count(), 1);
        assert!(held.fold_record(&reserve(4), 13).is_err());
        assert_eq!(held.reservation_charges(Timestamp(850), 0).collect::<Vec<_>>(), reopened.reservation_charges(Timestamp(850), 0).collect::<Vec<_>>());
        let charge = reopened.reservation_charges(Timestamp(899), 0).next().unwrap();
        assert_eq!(charge.lease_micros, 300);
        let requirement = rtdb_value::reservation::Requirement::clauses(&[[[2; 32]]], |set| set).unwrap();
        assert_eq!(charge.class, requirement.digest());
        assert!(reopened.reservation_charges(Timestamp(900), 0).next().is_none());

        for event in [ReservationEvent::Ended, ReservationEvent::Lapsed] {
            let ended = held.fold_record(&ShardRecord::Reservation { sequence: 3, event }, 14).unwrap();
            let reopened = ShardPlacement::decode_placement(&ended.encode_placement().unwrap()).unwrap();
            assert_eq!(reopened.reservation_redemption(conflict), Some(ReservationRedemption { sequence: 3, lapse: 900, lease_micros: 300, principal: Some([1; 32]) }));
            assert!(reopened.reservation_charges(Timestamp(899), 0).next().is_none());
            let receipt = ReservationRedemption { sequence: 3, lapse: 900, lease_micros: 300, principal: Some([1; 32]) };
            assert_eq!(reopened.redemption_state(conflict, [1; 32]), RedemptionState::Replay(receipt), "the same caller replays, ended or lapsed");
            assert_eq!(reopened.redemption_state(conflict, [2; 32]), RedemptionState::Refused, "another caller is refused");
            assert_eq!(reopened.redemption_state(ConflictId { predecessor: 8, attempt: [5; 32] }, [1; 32]), RedemptionState::Refused,
                "the same caller with a new attempt at the same predecessor is refused");
            assert_eq!(reopened.redemption_state(ConflictId { predecessor: 8, attempt: [5; 32] }, [2; 32]), RedemptionState::Fresh);
            assert_eq!(reopened.redemption_state(ConflictId { predecessor: 9, attempt: [5; 32] }, [1; 32]), RedemptionState::Fresh);
            assert_eq!(reopened.fold_record(&reserve(3), 15).unwrap().reservations().count(), 0);
            assert!(reopened.fold_record(&reserve(4), 15).is_err());
        }
    }

    /// SHARD-v2 R60 P1 §4 P2′ (unrun): a `Place` that gives home a shard's last cells records the shard's database as a merged
    /// giver at the `Place`, its `Stream{shard -> nil}` ends it, a birth at a cut below the `Place` finds it, a giver lost mid-merge
    /// hands the merge to its successor, a root snapshot carries it, and a map that never merged encodes none of it.
    #[test]
    fn a_merge_records_its_giver_at_the_place_and_ends_it_at_the_stream() {
        let (giver, successor) = ([7; 16], [8; 16]);
        let mut placement = ShardPlacement::default();
        placement.stream(ShardId(1), giver, 5).unwrap();
        placement.place(&[prefixes(5, Some(6))], ShardId(1), 1, 10).unwrap();
        assert!(placement.placement_snapshot().unwrap().0.merged.is_empty(), "no merge, no byte");
        let unmerged = placement.clone();
        placement.place(&[prefixes(5, Some(6))], ShardId::HOME, 0, 20).unwrap();
        let merging = placement.merged_stream(uuid::Uuid::from_bytes(giver)).expect("the merge's Place records its giver");
        assert_eq!((merging.shard(), merging.since(), merging.place(), merging.ended()), (ShardId(1), 5, 20, None));
        assert_eq!(placement.database_at(ShardId(1), 15), Some(uuid::Uuid::from_bytes(giver)), "the giver held the shard below the Place");
        assert_eq!(placement.database_at(ShardId(1), 20), Some(uuid::Uuid::from_bytes(giver)), "its stream is current until the Stream");

        // L-a: the giver is lost mid-merge, and its successor completes the merge.
        let mut lost = placement.clone();
        lost.succeed(ShardId(1), successor, 2, 22).unwrap();
        assert!(lost.merged_stream(uuid::Uuid::from_bytes(giver)).is_none(), "the lost database no longer carries the merge");
        assert_eq!(lost.merged_stream(uuid::Uuid::from_bytes(successor)).map(|merged| merged.place()), Some(20), "its successor does");

        placement.stream(ShardId(1), [0; 16], 25).unwrap();
        assert_eq!(placement.merged_stream(uuid::Uuid::from_bytes(giver)).and_then(|merged| merged.ended()), Some(25), "the Stream ends the merge");
        assert_eq!(placement.database_at(ShardId(1), 15), Some(uuid::Uuid::from_bytes(giver)), "a birth below the Place finds the retired giver");
        assert_eq!(placement.database_at(ShardId(1), 30), None, "no database holds the shard above its merge");
        let decoded = ShardPlacement::decode_placement(&placement.encode_placement().unwrap()).unwrap();
        assert_eq!(decoded, placement, "the merged giver survives a restart from a root");
        assert!(unmerged.merged_streams().next().is_none(), "a Place that gives home nothing merges nothing");

        let forged = proto::ShardPlacementSnapshot {
            version: Some(0), merged: vec![proto::MergedStreamEntry {
                shard: Some(1), database: Some(giver.to_vec()), since: Some(5), place: Some(20), ended: Some(25),
            }], ..Default::default()
        };
        assert_eq!(ShardPlacement::from_snapshot(forged, None).unwrap_err().code.name, crate::errors::INVALID_PLACEMENT_SNAPSHOT.name,
            "an ended merge names a retired database");
    }

    #[test]
    fn ledger_publishers_use_the_anchor_owners_before_the_grant_after_merge_and_loss() {
        let placed = |shard, epoch| ShardRecord::Place {
            places: vec![PlaceRange::of_cells(10, 30)], shard, epoch, seat: None,
        };
        let old_owner = ShardId(1);
        let anchor = UnitAnchorKey::from_parts(12, rtdb_value::unit_digest::UnitDigest([2; 32]));
        let grant = ScopedGrantEntry {
            coordinator: 1, participants: BTreeSet::from([1]), units: vec![anchor], plan: [7; 32], resolves: None,
        };
        let before = ShardPlacement::default().fold_record(&placed(old_owner, 1), 5).unwrap();
        let lost = uuid::Uuid::from_u128(10);
        let successor = uuid::Uuid::from_u128(11);
        let succeeded = before.fold_record(&ShardRecord::ShardLossDeclared {
            shard: old_owner, lost, successor, c0: 6, batch: None,
        }, 7).unwrap().fold_record(&ShardRecord::ShardSuccession {
            shard: old_owner, database: successor, epoch: 2, cut: 6,
        }, 10).unwrap();
        let merged = succeeded.fold_record(&placed(ShardId::HOME, 0), 11).unwrap();
        assert_eq!(merged.scoped_erase_publishers(9, &grant).unwrap(), BTreeSet::from([old_owner]));
        assert!(merged.scoped_erase_publishers(12, &grant).is_err());
    }

    /// R79 §3.1, CR6: a Mark's fold is recomputed by every replay; a forged or stale digest, and a zombie home's Mark under an
    /// older home epoch, are refused `rtdb.shard/fold-mismatch`, and the trail, the merge fence and the tenure rows follow home's log.
    #[test]
    fn a_mark_whose_fold_is_not_the_replay_s_is_refused_and_the_fold_follows_home_s_log() {
        let place = |shard: u32, epoch: u64, start: u8| ShardRecord::Place {
            places: vec![PlaceRange::Prefixes { start: [start, 0, 0, 0], end: Some([start + 1, 0, 0, 0]) }], shard: ShardId(shard), epoch, seat: None,
        };
        let placed = ShardPlacement::default().fold_record(&place(1, 1, 0x40), 5).unwrap();
        assert_eq!(placed.mark_fold_state().placed_from(), 5);
        assert_eq!(placed.mark_fold_state().trail_hashes().len(), 1, "the Place is a trail leaf");
        let marked = placed.fold_sealed(&mark(6, 0, LastGrant::Full(vec![grant(1, 6)])), 6).unwrap();
        let forged = ShardRecord::Mark { time_floor: None, tenure_from: None, issued: Vec::new(), w: 7, lease_v: 0, lease_t: 50, lease_r: 0, last_grant: LastGrant::Delta(vec![]), home_epoch: 1, fold: [1; 32] };
        assert_eq!(marked.fold_record(&forged, 7).unwrap_err().code, crate::errors::FOLD_MISMATCH, "a forged fold");
        let stale = sealed(&placed, &mark(7, 0, LastGrant::Delta(vec![])), 7);
        assert_eq!(marked.fold_record(&stale, 7).unwrap_err().code, crate::errors::FOLD_MISMATCH, "a fold composed over an older prefix");
        let resumed = marked.fold_sealed(&ShardRecord::Mark { time_floor: None, tenure_from: None, issued: Vec::new(), w: 8, lease_v: 0, lease_t: 50, lease_r: 0, last_grant: LastGrant::Delta(vec![]), home_epoch: 2, fold: [0; 32] }, 8).unwrap();
        assert_eq!(resumed.mark_fold_state().tenures().len(), 2, "a new home epoch opens a tenure row");
        let zombie = mark(9, 0, LastGrant::Delta(vec![]));
        assert_eq!(resumed.compose_mark_fold(9, 0, 50, 0, &LastGrant::Delta(vec![]), &[], 1, 9).unwrap_err().code, crate::errors::FOLD_MISMATCH);
        assert_eq!(resumed.fold_record(&zombie, 9).unwrap_err().code, crate::errors::FOLD_MISMATCH, "a zombie home's Mark");
        assert_eq!(ShardPlacement::decode_placement(&resumed.encode_placement().unwrap()).unwrap(), resumed, "the fold state survives a root");
        let merged = resumed.fold_record(&ShardRecord::Place {
            places: vec![PlaceRange::Prefixes { start: [0x40, 0, 0, 0], end: Some([0x41, 0, 0, 0]) }], shard: ShardId::HOME, epoch: 0, seat: None,
        }, 12).unwrap();
        let giver = merged.owner_rows().into_iter().find(|row| row.shard == 1).unwrap();
        assert_eq!(giver.fenced_through, 11, "a merge fences its giver at its final version");
        assert_eq!(merged.mark_fold_state().trail_hashes().len(), 2);
    }

    /// R79 §3.1, CR8: a database never placed folds no trail, tenure or segment, and its snapshot carries no byte of them.
    #[test]
    fn a_database_never_placed_carries_no_fold_state() {
        let unplaced = ShardPlacement::default().restore_reservations(40, 30, Some(300));
        assert!(unplaced.mark_fold_state().is_empty());
        let wire = unplaced.placement_snapshot().unwrap().0;
        assert!(wire.mark_fold.is_none());
    }

    /// R79 §3.2 (S1, S2): an owner segment indexes under its shard's current epoch and recorded seat only (a fenced seat's
    /// indexes nothing), a later registration at the same or a lower base supersedes, and the index survives a root snapshot.
    #[test]
    fn owner_segments_index_under_the_current_epoch_supersede_and_survive_a_snapshot() {
        let registered = |shard, epoch, segment: u8, base_lsn| ShardRecord::OwnerSegment {
            shard: ShardId(shard), epoch, segment: [segment; 16], genesis_digest: [segment; 32], base_lsn,
        };
        let mut placement = ShardPlacement::default();
        placement.place(&[PlacedRange::Prefixes { start: 5, end: Some(6) }], ShardId(1), 1, 10).unwrap();
        let indexed = placement.fold_record(&registered(1, 1, 7, 30), 11).unwrap();
        assert_eq!(indexed.segment_holding(1, 1, 31).map(|entry| entry.segment), Some([7; 16]));
        assert!(indexed.accepts_segment(ShardId(1), 1, None));
        assert!(!indexed.accepts_segment(ShardId(1), 2, None), "a later epoch the map does not hold (forged)");
        assert!(!indexed.accepts_segment(ShardId(1), 1, Some("zombie")), "another seat than the Place recorded");
        assert!(!indexed.accepts_segment(ShardId::HOME, 0, None), "home's segments are not indexed");
        let zombie = indexed.fold_record(&registered(1, 9, 8, 40), 12).unwrap();
        assert_eq!(zombie.owner_segments().count(), 1, "a registration under an epoch the map does not hold indexes nothing");
        let retried = indexed.fold_record(&registered(1, 1, 8, 50), 12).unwrap().fold_record(&registered(1, 1, 9, 45), 13).unwrap();
        assert_eq!(retried.owner_segments().map(|entry| (entry.base_lsn, entry.segment[0])).collect::<Vec<_>>(), [(30, 7), (45, 9)],
            "a retried roll at a lower base supersedes: one segment per log range");
        let decoded = ShardPlacement::decode_placement(&retried.encode_placement().unwrap()).unwrap();
        assert_eq!(decoded.owner_segments().collect::<Vec<_>>(), retried.owner_segments().collect::<Vec<_>>(), "the index survives a root");
    }

    /// R79 §6: a restore of a placed database moves the fold's incarnation to its marker, keyed by the marker's home log
    /// position (the value its header's control fields commit to), and retains its undone interval; a map never placed keeps
    /// no fold.
    #[test]
    fn a_restore_moves_the_incarnation_to_the_marker_s_log_position_and_retains_its_undone_interval() {
        use rtdb_history::frame_header::RestoredControlFields;
        use rtdb_history::mark_fold::{Incarnation, UndoneLeaf};

        let unplaced = ShardPlacement::default();
        assert_eq!(unplaced.restore_reservations(50, 30, Some(300)).restored_at_position(50, 47), unplaced, "N = 1: no fold");

        let mut placement = ShardPlacement::default();
        placement.place(&[prefixes(5, Some(6))], ShardId(1), 1, 10).unwrap();
        let restored = placement.restore_reservations(50, 30, Some(300));
        assert_eq!(restored.mark_fold(60, 90, 0, 1).incarnation.marker_lsn, 0, "the position comes from the replay that folds it");
        let restored = restored.restored_at_position(50, 47);
        let fields = RestoredControlFields {
            marker_position: logkeeper_contract::Lsn(47), marker_version: rtdb_value::coord::Version(50),
            cap_position: rtdb_value::coord::Version(30), cap_time_micros: Some(300), previous_marker: None, restore_time_micros: Some(300),
        };
        let fold = restored.mark_fold(60, 90, 0, 1);
        assert_eq!(fold.incarnation, Incarnation::of_restored(&fields));
        assert_eq!(restored.mark_fold_state().undone(), [UndoneLeaf { cap_version: 30, marker_version: 50 }]);
        assert_eq!(restored.restored_at_position(49, 12).mark_fold(60, 90, 0, 1).incarnation, fold.incarnation,
            "only the replay of the newest marker names its position");
    }

    /// R79 §3.1: the placed tables a first `Place` finds are committed by its trail leaf, and every later change of the set
    /// is a `Tables` leaf of its own; an unchanged set adds nothing.
    #[test]
    fn retained_certificate_openings_survive_newer_topology_and_a_snapshot() {
        use crate::history::DbHead;

        let placed = DbHead::genesis([1; 16]).fold_shard_record(&place_record(1, 9), 4).unwrap();
        let placement = placed.shard_placement();
        let marked = placement.fold_sealed(&mark(5, 400, LastGrant::Full(vec![])), 5).unwrap();
        let original = marked.mark_fold_state().judge().unwrap().clone();
        let changed = marked.with_placed_tables([17].into(), 6);
        let snapshot = MarkFoldState::decode(&changed.mark_fold_state().encode()).unwrap();
        assert_eq!(snapshot.judge(), Some(&original));
        assert_eq!(original.fold.trail.size() + 1, snapshot.trail_hashes().len() as u64);
        assert!(snapshot.trail_opening(0).unwrap().tables.is_empty());
        assert_eq!(snapshot.trail_opening(1).unwrap().tables[0].oid, 17);
    }

    #[test]
    fn a_change_of_the_placed_tables_is_a_trail_leaf_once_the_database_is_placed() {
        use rtdb_history::mark_fold::TrailKind;

        let seeded = ShardPlacement::default().with_placed_tables([7].into(), 4);
        assert!(seeded.mark_fold_state().trail().is_empty(), "before the first Place the set is seeded, no leaf");
        let placed = seeded.fold_record(&place_record(5, 6), 10).unwrap();
        let first = placed.mark_fold_state().trail().values().next().copied().unwrap();
        assert_eq!(first.tables, rtdb_history::mark_fold::tree_of(&[rtdb_history::mark_fold::TableLeaf { oid: 7 }]),
            "the first Place's leaf commits to the tables placed before it");
        let same = placed.with_placed_tables([7].into(), 12);
        assert_eq!(same.mark_fold_state().trail().len(), placed.mark_fold_state().trail().len(), "an unchanged set adds no leaf");
        let grown = placed.with_placed_tables([7, 9].into(), 12);
        let last = grown.mark_fold_state().trail().values().next_back().copied().unwrap();
        assert_eq!((last.kind, last.version), (TrailKind::Tables, 12));
        assert_eq!(grown.mark_fold_state().placed_tables(), &BTreeSet::from([7, 9]));
    }
}
