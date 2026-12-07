use std::{any::Any, collections::{BTreeMap, BTreeSet}, sync::Arc, time::Duration};

/// Persistent ordered map: cloning is O(1) and an insert through a shared clone copies only the path to the changed
/// leaf. Internal to this module; no signature exposes it.
type Map<K, V> = imbl::OrdMap<K, V>;

use {
    rtdb_value::{error::{Anomaly, AnomalyCategory, AnomalyKind, Result}, id::{Iid, TableRef}, ordered::StructFields, timestamp::Timestamp, value::Value, coord::Version, coord::Cut as Basis},
    rtdb_budget::kernel::{Cut as KernelCut, ForkEdge as KernelEdge, DatabaseId, LineageId},
};
use {rtdb_fold_core::ancestry::Ancestor, rtdb_source_state::{CredentialRef, Cursor, DecodeEnvironment, Frontier, FrontierFixed, HaltedReason, MapperSpec, RefusalPolicy, SourceKindId, SourceRegister, UpstreamId}};
use serde::{Deserialize, Serialize};
use rtdb_history::lineage::fork_pins::{ForkPins, PinnedRoot};

mod addresses;
mod custody;
mod custody_placement;
mod custody_release;
mod definitions;
mod erasure;
mod fork_child;
mod missing_key;
mod pins;
mod lineage;
mod restore;
mod retention;
mod group_counts;
mod schema;
mod scoped_hold;
mod shard_placement;
mod source;
mod view;
pub use view::FoldMetaView;
pub use addresses::Addresses;
pub(crate) use erasure::Erasure;
pub use fork_child::fork_depth_overflow;
pub use missing_key::{Absence, UNIT_UNREADABLE, unit_unreadable};
pub use pins::HeldPin;
pub use shard_placement::{
    OwnStream, Owner as PlaceOwner, PLACEMENT_INVALID, PlacedRange, ShardPlacement, VersionLease, lease_effect, place_effect, prepare_effect,
    stream_effect,
};
pub use restore::{FeedRestore, KeptFork, MAX_RESTORES, Restore, RestoreCoverage, RestoreRecord};
pub use group_counts::{CountedGroup, GROUP_COUNT_COLUMNS, GroupCount, MAX_GROUP_COUNT_STEPS, group_counts_table, keeps_group_counts};
pub use custody::{CustodyGroupAt, CustodyInventory};
pub(crate) use custody::Custody;
pub(crate) use lineage::Lineage;
pub(crate) use definitions::Definitions;
use rtdb_history::admission::{AdmittedSchemas, SchemaAdmitted, SchemaInventory};
pub(crate) use source::Source;
pub(crate) use retention::Retention;
pub use custody_placement::{
    CustodyAddress, CustodyOccurrence, CustodyPlacementEntry, CustodyPlacementId, CustodyReservation, CustodyTarget, DerivedCustodyReservation,
    PlacedOccurrence, ReservationRequest,
};
pub use schema::{DeclaredSchema, TEMPORAL_COLUMNS, TableSchema};
pub use source::{
    EraseRef, Reinstated, SourcePhase, rebound as source_rebound,
};
pub use scoped_hold::scoped_publication_version;
use crate::scoped_hold::ScopedHoldCommand;
#[cfg(test)]
use crate::scoped_hold::{HoldRequest, PublicationAddress, PublicationRow, ScopedHold};
use scoped_hold::HeldScope;
use {rtdb_value::coord::TimedCut as Cut, rtdb_history::lineage::RestoreMark};
use crate::custody_release::{CustodyGroupId, CustodyRelease};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct IndexDefinition {
    pub name: String,
    pub column: String,
    #[serde(default)]
    pub additional_columns: Vec<String>,
}

impl IndexDefinition {
    pub fn columns(&self) -> impl Iterator<Item = &str> {
        std::iter::once(self.column.as_str()).chain(self.additional_columns.iter().map(String::as_str))
    }

    pub fn is_compound(&self) -> bool { !self.additional_columns.is_empty() }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum RankedIndexKind {
    Search { analyzer: String, history: bool },
    Spatial,
    Ivf { dimensions: u32, recall_bits: u64 },
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RankedIndexDefinition {
    pub columns: Vec<String>,
    pub kind: RankedIndexKind,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RankedIndexDeclaration {
    pub definition: RankedIndexDefinition,
    pub position: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CountRange {
    pub table: TableRef,
    pub index: String,
    pub lower: Option<Vec<u8>>,
    pub upper: Option<Vec<u8>>,
    pub valid_at: Option<Timestamp>,
    pub n: u64,
}

impl CountRange {
    pub fn check(&self, index: &IndexDefinition) -> Result<()> {
        if self.lower.as_ref().zip(self.upper.as_ref()).is_some_and(|(lower, upper)| lower > upper) {
            return Err(Anomaly::incorrect("rtdb/invalid-range", "Index lower bound exceeds its upper bound"));
        }
        if index.is_compound() && (self.lower.is_some() || self.upper.is_some()) {
            return Err(Anomaly::unsupported("rtdb/compound-index-range", "A compound index count needs an unbounded range"));
        }
        Ok(())
    }

    /// Whether a visible row's cells count towards this range of `index`.
    pub fn counts(&self, index: &IndexDefinition, cells: &StructFields<Value>) -> bool {
        if index.is_compound() {
            return index.columns().all(|column| cells.get(column).is_some_and(|value| !matches!(value, Value::Null | Value::Undefined)));
        }
        cells.get(&index.column).and_then(index_key).is_some_and(|key| {
            self.lower.as_ref().is_none_or(|lower| key >= lower.as_slice())
                && self.upper.as_ref().is_none_or(|upper| key < upper.as_slice())
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct GroupedCount {
    pub column: String,
    pub prefix_bytes: Option<u32>,
    pub equals: BTreeMap<String, Vec<u8>>,
    pub valid_at: Option<Timestamp>,
    pub n: u64,
}

impl GroupedCount {
    /// The group a visible row counts towards, or `None` when the row does not qualify.
    pub fn group<'a>(&self, cells: &'a StructFields<Value>) -> Result<Option<&'a [u8]>> {
        if !self.equals.iter().all(|(column, expected)| binary_cell(cells.get(column)) == Some(expected.as_slice())) {
            return Ok(None);
        }
        let invalid = || Anomaly::incorrect("rtdb/constraint-key", "A qualifying row needs a binary group key of the declared width");
        let key = binary_cell(cells.get(&self.column)).ok_or_else(invalid)?;
        let width = self.prefix_bytes.map_or(key.len(), |width| width as usize);
        key.get(..width).map(Some).ok_or_else(invalid)
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct BranchTable {
    pub schema: TableSchema,
    pub indexes: BTreeMap<String, IndexDefinition>,
    #[serde(default)]
    pub ranked_indexes: BTreeMap<String, RankedIndexDeclaration>,
    pub ttl_micros: Option<u64>,
    pub constraints: BTreeMap<String, CountRange>,
    #[serde(default)]
    pub grouped_constraints: BTreeMap<String, GroupedCount>,
    pub generation: u64,
    pub dropped: bool,
    #[serde(default)]
    pub visibility: Option<Visibility>,
    #[serde(default)]
    pub single_label_per_tx: bool,
    /// Declared erasable: the adapter's erase action may name the table.
    pub erasable: bool,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Visibility {
    pub column: String,
}

impl Visibility {
    pub fn label<'a>(&self, cells: &'a StructFields<Value>) -> Option<&'a [u8]> {
        match cells.get(&self.column)? {
            Value::Binary(label) | Value::FixedSizeBinary(label) if !label.is_empty() => Some(label),
            _ => None,
        }
    }
}

fn binary_cell(value: Option<&Value>) -> Option<&[u8]> {
    match value {
        Some(Value::Binary(bytes) | Value::FixedSizeBinary(bytes)) => Some(bytes),
        _ => None,
    }
}

pub fn index_key(value: &Value) -> Option<&[u8]> {
    match value {
        Value::Binary(key) | Value::FixedSizeBinary(key) => Some(key),
        Value::Utf8(key) => Some(key.as_bytes()),
        _ => None,
    }
}

/// One definition of a table, at the transaction that set it.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(from = "DefinedWire", into = "DefinedWire")]
pub(crate) struct Defined {
    pub(crate) basis: Basis,
    /// `None` only for a definition folded before definitions carried their time.
    pub(crate) system_time: Option<Timestamp>,
    pub(crate) definition: BranchTable,
    /// What the evicted definitions before this one contributed to the runs that reach back through them; set only on
    /// the oldest retained definition.
    pub(crate) carried: Carried,
}

/// The start of each run an evicted definition belonged to and its oldest retained successor continues, so that
/// eviction changes no index version and no counting epoch.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Carried {
    /// By index name: the basis since which the index has been declared unchanged.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub(crate) index_since: BTreeMap<String, Basis>,
    /// By grouped constraint: the position of its counting epoch.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub(crate) count_epochs: BTreeMap<String, u64>,
}

impl Carried {
    fn is_empty(&self) -> bool { self.index_since.is_empty() && self.count_epochs.is_empty() }
}

impl Defined {
    fn set_by(&self, time: Timestamp) -> bool { self.system_time.is_none_or(|set| set <= time) }

    /// Whether no read at or after `floor` resolves to this definition, given its successor `next`.
    fn superseded_by(next: &Self, floor: Timestamp) -> bool { next.system_time.is_some_and(|set| set <= floor) }

    /// The runs `next` continues from this definition, which is being evicted.
    fn carry_into(&self, next: &mut Self) {
        let (previous, current) = (&self.definition, &next.definition);
        let mut carried = Carried::default();
        for (name, index) in &current.indexes {
            if !previous.dropped && !current.dropped && previous.indexes.get(name) == Some(index) {
                carried.index_since.insert(name.clone(), self.carried.index_since.get(name).copied().unwrap_or(self.basis));
            }
        }
        for constraint in current.grouped_constraints.keys() {
            if group_counts::keeps_group_counts(Some(previous), current, constraint) {
                let epoch = self.carried.count_epochs.get(constraint).copied().unwrap_or(self.basis.position());
                carried.count_epochs.insert(constraint.clone(), epoch);
            }
        }
        next.carried = carried;
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(untagged)]
enum DefinedWire {
    Carrying(Basis, BranchTable, Timestamp, Carried),
    Timed(Basis, BranchTable, Timestamp),
    Untimed(Basis, BranchTable),
}

impl From<DefinedWire> for Defined {
    fn from(wire: DefinedWire) -> Self {
        match wire {
            DefinedWire::Carrying(basis, definition, time, carried) => Self { basis, system_time: Some(time), definition, carried },
            DefinedWire::Timed(basis, definition, time) => Self { basis, system_time: Some(time), definition, carried: Carried::default() },
            DefinedWire::Untimed(basis, definition) => Self { basis, system_time: None, definition, carried: Carried::default() },
        }
    }
}

impl From<Defined> for DefinedWire {
    fn from(defined: Defined) -> Self {
        match defined.system_time {
            Some(time) if !defined.carried.is_empty() => Self::Carrying(defined.basis, defined.definition, time, defined.carried),
            Some(time) => Self::Timed(defined.basis, defined.definition, time),
            None => Self::Untimed(defined.basis, defined.definition),
        }
    }
}

/// The fork edge to the predecessor this database was forked from, in a form the catalog top page can carry.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ForkEdge {
    pub predecessor: [u8; 32],
    pub through: u64,
    pub evidence: [u8; 32],
}

impl From<KernelEdge> for ForkEdge {
    fn from(lineage: KernelEdge) -> Self {
        Self { predecessor: lineage.predecessor.database_id.0, through: lineage.predecessor.through.0, evidence: lineage.evidence }
    }
}

impl From<ForkEdge> for KernelEdge {
    fn from(lineage: ForkEdge) -> Self {
        Self {
            predecessor: KernelCut { database_id: DatabaseId(lineage.predecessor), through: Version(lineage.through) },
            evidence: lineage.evidence,
        }
    }
}

/// One cap per FoldMeta map (G20). Anything that would grow with rows or batches is not held here at all.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FoldMetaLimits {
    pub tables: usize,
    pub definitions_per_table: usize,
    pub scoped_holds: usize,
    pub pins: usize,
}

impl Default for FoldMetaLimits {
    fn default() -> Self {
        Self {
            tables: 16_384, definitions_per_table: 256, scoped_holds: 256,
            pins: 64,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum FoldMetaEffect {
    Define { table: TableRef, definition: BranchTable },
    CreateCustodyGroup { group: CustodyGroupId },
    RevokeCustodyGroup { group: CustodyGroupId },
    ReserveCustodyPlacement { group: CustodyGroupId, reservation: ReservationRequest },
    ActivateCustodyOccurrence { group: CustodyGroupId, occurrence: PlacedOccurrence },
    ActivateDerivedCustodyOccurrence { group: CustodyGroupId, occurrence: PlacedOccurrence, reservation: DerivedCustodyReservation },
    CustodyRelease(CustodyRelease),
    /// `floor` is the history floor when the hold was decided, which bounds from below the system time its basis reads.
    ScopedHold { command: ScopedHoldCommand, observed_at: Timestamp, floor: Timestamp },
    /// Sets the database's history window; logged as a `HistoryWindow` record, never in a transaction.
    SetHistoryWindow { micros: u64 },
    /// No current file is a fork ancestor's under a cap at or below `at` any more: each such cap is dropped.
    /// `at` is the record's version (engine audit A11).
    ForkMaterialized { at: u64 },
    /// A `Fork` pinned `pin`, this database's root, for the fork child `child`.
    ForkPinned { child: [u8; 16], pin: PinnedRoot },
    /// A `ForkReleased` dropped `child`'s pin: the child has a registered root of its own, or has been disposed.
    ForkReleased { child: [u8; 16] },
    /// A `HistoryPin` holds the database's history from `time` on under `name` until `expires`, at most
    /// [`MAX_HISTORY_WINDOW`] after `time`; logged, never in a transaction.
    /// `at` is the position of that record, absent for an effect checked before it is logged.
    Pin {
        name: String,
        time: Timestamp,
        expires: Timestamp,
        #[serde(default)]
        at: Option<u64>,
        /// The feed cursor a feed hold was taken from.
        #[serde(default)]
        after: Option<u64>,
    },
    /// A `HistoryPinReleased` drops the pin `name`.
    ReleasePin { name: String },
    /// Binds or rebinds the database's external source (Pass F §2, X7).
    BindSource {
        owner: [u8; 16],
        kind: SourceKindId,
        settings: Vec<u8>,
        credential: CredentialRef,
        decode_env: DecodeEnvironment,
        mapper: MapperSpec,
        refusal_policy: RefusalPolicy,
        cursor: Option<Cursor>,
        frontier: Option<Frontier>,
        upstream: Option<UpstreamId>,
        from_start: bool,
    },
    /// An ingest record consumed upstream through `end`, optionally fixing the frontier atomically.
    AdvanceSource {
        bound_at: u64,
        end: Cursor,
        frontier_fixed: Option<FrontierFixed>,
        reinstated: Vec<Reinstated>,
    },
    /// Halts the running binding at `bound_at` with a durable `HaltedReason` (Pass F X12).
    HaltSource {
        bound_at: u64,
        reason: HaltedReason,
    },
    /// Clears a superseded upstream lease after `DueRunner` releases it (Pass F X7-k).
    LeaseReleased {
        generation: u64,
    },
    /// An entry's header folded a keeper witness whose lower bound on now is `lo`; the pins it passes expire.
    Witnessed { lo: Timestamp },
    /// Stops the database's external source.
    UnbindSource,
    /// A `Place` record at version `at`: from it, `places` belong to the shard numbered `shard` under `epoch`
    /// (SHARD-v1 §9, V9); logged, never in a transaction.
    PlaceShard { places: Vec<PlacedRange>, shard: u32, epoch: u64, at: u64 },
    /// A `Prepare` record at version `at`: home is about to create the database `database` for the shard numbered
    /// `shard` (SHARD-v1 §9 step 1, stage 2); logged, never in a transaction.
    PrepareShard { shard: u32, database: [u8; 16], at: u64 },
    /// A `Stream` record at version `at`: above it, the shard numbered `shard` writes its versions in the database
    /// `database`, the nil id giving its stream back to home's log (SHARD-v1 §9); logged, never in a transaction.
    StreamShard { shard: u32, database: [u8; 16], at: u64 },
    /// A `VersionLease` record (V7, stage 2); logged, never in a transaction.
    LeaseVersions { through_version: u64, through_micros: i64 },
}

impl FoldMetaEffect {
    /// The table of the row this effect names by its id, which folding it keys into an oid and an iid.
    pub fn addressed_table(&self) -> Option<&TableRef> {
        match self {
            Self::ReserveCustodyPlacement { reservation, .. } => Some(&reservation.target.table),
            Self::ActivateCustodyOccurrence { occurrence, .. } | Self::ActivateDerivedCustodyOccurrence { occurrence, .. } => {
                Some(&occurrence.target.table)
            }
            Self::ScopedHold { command: ScopedHoldCommand::Retain(hold), .. } => Some(&hold.publication.table),
            _ => None,
        }
    }
}

fn is_zero(micros: &u64) -> bool { *micros == 0 }

fn is_first_depth(depth: &u32) -> bool { *depth == 0 }

/// A fork at a cut below its basis root: the events of every file the catalog admitted at or before `at`, the root's
/// position, are visible only at or below `system_time`, the cut's, which `position` names in the parent's log.
/// A file the database id admitted later is its own and uncapped; its compaction applies the cap while reading the
/// capped inputs, so an output is never capped.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ForkCap {
    /// The basis root's log position for a fork, or the `Restored` record's version for a restore. It is compared with
    /// versions (file admissions, `ForkMaterialized`), so it stays untyped until a split stream gives a fork's cap the
    /// root's frontier (engine audit A10); at one aligned stream they are equal.
    pub at: u64,
    /// The version of the cut, in the parent's line (engine audit A10).
    pub position: u64,
    pub system_time: Timestamp,
}

/// The most history a database may keep versions for in its current files.
pub const MAX_HISTORY_WINDOW: Duration = Duration::from_secs(35 * 24 * 60 * 60);

/// The history window of a database whose log sets none (O7).
pub const DEFAULT_HISTORY_WINDOW: Duration = Duration::from_secs(7 * 24 * 60 * 60);

/// The name-bearing part of [`FoldMeta`]: table definitions and pin names.
/// A catalog keeps it in its schema page, the one page that holds names; FoldMeta's own encoding skips it.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct NamedMeta {
    #[serde(default, with = "entries", skip_serializing_if = "Map::is_empty")]
    definitions: Map<TableRef, Arc<Vec<Defined>>>,
    #[serde(default, with = "entries", skip_serializing_if = "Map::is_empty")]
    pins: Map<String, HeldPin>,
    #[serde(default, with = "entries", skip_serializing_if = "Map::is_empty")]
    kept_names: Map<[u8; 16], String>,
}

impl crate::root_metadata::RootMetadata for FoldMeta {
    type Names = NamedMeta;

    fn schema_names(&self) -> Option<NamedMeta> {
        let names = self.named();
        (!names.is_empty()).then_some(names)
    }

    fn with_schema_names(self, names: NamedMeta) -> Self { self.with_named(names) }

    fn census(&self) -> &crate::census::CensusFold { self.census_fold() }

    fn with_census(self, census: crate::census::CensusFold) -> Self { self.with_census_fold(census) }
}

impl crate::root_metadata::CustodyRevocations for FoldMeta {
    fn revoked_at(&self, group: CustodyGroupId) -> Option<rtdb_value::coord::Version> {
        self.custody().revoked_positions().find(|(revoked, _)| *revoked == group).map(|(_, at)| at)
    }
}

impl NamedMeta {
    pub fn is_empty(&self) -> bool {
        self.definitions.is_empty() && self.pins.is_empty() && self.kept_names.is_empty()
    }
}

/// How far the fold has read: the cut it stands at, and the keeper-witnessed lower bound on now it has folded.
#[derive(Clone, Copy, Debug)]
struct Head {
    cut: Cut,
    /// What a pin's expiry is judged against, rather than any node's clock. Absent until a witness folds.
    witnessed_lo: Option<Timestamp>,
}

impl Head {
    /// The witnessed bound never falls.
    fn witness(&mut self, lo: Timestamp) {
        self.witnessed_lo = Some(self.witnessed_lo.map_or(lo, |folded| folded.max(lo)));
    }
}

/// One census register installed in this database's history, in force from log position `at` onward.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CensusRegisterAt {
    pub at: u64,
    pub time: Timestamp,
    pub register: rtdb_format::census::CensusRegister,
}

/// The bounded non-row state a writer folds alongside its rows: table definitions, custody, store-writer epoch,
/// scoped holds, fork edge and lineage.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(try_from = "FoldMetaWire", into = "FoldMetaWire")]
pub struct FoldMeta {
    head: Head,
    lineage: Lineage,
    definitions: Definitions,
    custody: Custody,
    retention: Retention,
    admitted: AdmittedSchemas,
    erasure: Erasure,
    source: Source,
    shard_placement: ShardPlacement,
    census: Arc<crate::census::CensusFold>,
    census_registers: Arc<Vec<CensusRegisterAt>>,
    filtered_birth_census: Option<Arc<crate::census::FilteredBirthCensus>>,
    #[serde(skip)]
    limits: FoldMetaLimits,
    #[serde(skip)]
    read_masks: ReadMaskMemo,
}

/// FoldMeta as it is encoded in a root, field for field, so that its CBOR bytes do not depend on how FoldMeta groups
/// its state.
#[derive(Serialize, Deserialize)]
struct FoldMetaWire {
    head: Cut,
    lineage: LineageId,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    edge: Option<ForkEdge>,
    #[serde(default, with = "entries", skip_serializing_if = "Map::is_empty")]
    custody: Map<CustodyGroupId, Arc<custody::CustodyGroup>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    latest_custody_revocation: Option<Basis>,
    placement_floor: CustodyPlacementId,
    #[serde(default, with = "entries", skip_serializing_if = "Map::is_empty")]
    scoped_holds: Map<([u8; 32], [u8; 16]), HeldScope>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    admitted_schemas: Vec<u8>,
    #[serde(default, skip_serializing_if = "is_zero")]
    history_window_micros: u64,
    #[serde(default, skip_serializing_if = "is_first_depth")]
    fork_depth: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    succeeds_loss: Option<[u8; 16]>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    ancestors: Vec<Ancestor>,
    #[serde(default, with = "entries", skip_serializing_if = "Map::is_empty")]
    fork_pins: ForkPins,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    fork_caps: Vec<ForkCap>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    restores: Vec<Restore>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    evicted_restore: Option<RestoreMark>,
    #[serde(default, with = "entries", skip_serializing_if = "Map::is_empty")]
    erase_by: Map<u64, Timestamp>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    erasures_closed_through: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    witnessed_lo: Option<Timestamp>,
    #[serde(default)]
    source: SourceRegister,
    changed_catalog: Option<Basis>,
    #[serde(default, skip_serializing_if = "ShardPlacement::is_absent")]
    shard_placement: ShardPlacement,
    census: crate::census::CensusSummary,
    census_registers: Arc<Vec<CensusRegisterAt>>,
    filtered_birth_census: Option<Arc<crate::census::FilteredBirthCensus>>,
    #[serde(with = "entries")]
    applied_lineage_erases: Map<[u8; 16], u64>,
    #[serde(with = "entries")]
    applied_lineage_revocations: Map<[u8; 16], u64>,
}

impl From<FoldMeta> for FoldMetaWire {
    fn from(meta: FoldMeta) -> Self {
        let FoldMeta { head: Head { cut: head, witnessed_lo }, lineage: Lineage { id: lineage, edge, depth: fork_depth, succeeds_loss, ancestors, caps: fork_caps, restores, evicted_restore, fork_pins, .. }, definitions: Definitions { changed: changed_catalog, .. }, custody: Custody { groups: custody, latest_revocation: latest_custody_revocation, placement_floor }, retention: Retention { scoped: scoped_holds, window_micros: history_window_micros, .. }, admitted, erasure: Erasure { deadlines: erase_by, closed_through: erasures_closed_through, applied_lineage_erases, applied_lineage_revocations }, source: Source { register: source }, shard_placement, census, census_registers, filtered_birth_census, .. } = meta;
        let admitted_schemas = admitted.encode_bytes().unwrap_or_default();
        Self { head, lineage, edge, custody, latest_custody_revocation, placement_floor, scoped_holds, admitted_schemas, history_window_micros, fork_depth, succeeds_loss, ancestors, fork_pins, fork_caps, restores, evicted_restore, erase_by, erasures_closed_through, witnessed_lo, source, changed_catalog, shard_placement, census: census.summary(), census_registers, filtered_birth_census, applied_lineage_erases, applied_lineage_revocations }
    }
}

impl TryFrom<FoldMetaWire> for FoldMeta {
    type Error = Anomaly;

    fn try_from(wire: FoldMetaWire) -> Result<Self> {
        let FoldMetaWire { head, lineage, edge, custody, latest_custody_revocation, placement_floor, scoped_holds, admitted_schemas, history_window_micros, fork_depth, succeeds_loss, ancestors, fork_pins, fork_caps, restores, evicted_restore, erase_by, erasures_closed_through, witnessed_lo, source, changed_catalog, shard_placement, census, census_registers, filtered_birth_census, applied_lineage_erases, applied_lineage_revocations } = wire;
        let admitted = AdmittedSchemas::decode_bytes(&admitted_schemas)?;
        let census: crate::census::CensusFold = census.into();
        if census_registers.is_empty()
            || !census_registers.windows(2).all(|pair| pair[0].at < pair[1].at)
            || census_registers.last().is_none_or(|last| &last.register != census.aggregate().register())
        {
            return Err(Anomaly::fault("rtdb.census/register-mismatch", "The census register history does not match the active fold"));
        }
        Ok(Self { head: Head { cut: head, witnessed_lo }, lineage: Lineage { id: lineage, edge, depth: fork_depth, succeeds_loss, ancestors, caps: fork_caps, restores, evicted_restore, fork_pins, kept_names: Default::default() }, custody: Custody { groups: custody, latest_revocation: latest_custody_revocation, placement_floor }, retention: Retention { scoped: scoped_holds, pins: Default::default(), window_micros: history_window_micros }, admitted, erasure: Erasure { deadlines: erase_by, closed_through: erasures_closed_through, applied_lineage_erases, applied_lineage_revocations }, source: Source { register: source }, definitions: Definitions { tables: Default::default(), changed: changed_catalog }, shard_placement, census: Arc::new(census), census_registers, filtered_birth_census, limits: Default::default(), read_masks: Default::default() })
    }
}

/// A reader's masks for one metadata version, built only if it reads through a custody revocation.
#[derive(Default)]
struct ReadMaskMemo(parking_lot::Mutex<Option<Box<dyn Any + Send + Sync>>>);

impl Clone for ReadMaskMemo {
    fn clone(&self) -> Self { Self::default() }
}

impl std::fmt::Debug for ReadMaskMemo {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { formatter.write_str("ReadMaskMemo") }
}

impl FoldMeta {
    /// Retains a read's mask cache with this metadata version and clears it on a metadata clone.
    pub fn memoize_read_masks<T: Any + Send + Sync, R>(&self, update: impl FnOnce(Option<&T>) -> (Option<T>, R)) -> R {
        let mut masks = self.read_masks.0.lock();
        let (updated, result) = update(masks.as_deref().and_then(|previous| previous.downcast_ref()));
        if let Some(updated) = updated {
            *masks = Some(Box::new(updated));
        }
        result
    }

    pub fn new(database_id: [u8; 16]) -> Self {
        let register = rtdb_format::census::CensusRegister::ungrouped();
        Self {
            head: Head { cut: Cut { basis: Basis::new(database_id, 0), system_time: Timestamp::MIN }, witnessed_lo: None },
            lineage: Lineage::genesis(database_id),
            definitions: Definitions::default(), custody: Custody::default(),
            retention: Retention::default(),
            admitted: AdmittedSchemas::default(), erasure: Erasure::default(), source: Source::default(),
            shard_placement: ShardPlacement::default(),
            census: Arc::new(crate::census::CensusFold::empty(register.clone())),
            census_registers: Arc::new(vec![CensusRegisterAt { at: 0, time: Timestamp::MIN, register }]),
            filtered_birth_census: None,
            limits: FoldMetaLimits::default(), read_masks: ReadMaskMemo::default(),
        }
    }

    pub fn with_limits(mut self, limits: FoldMetaLimits) -> Self {
        self.limits = limits;
        self
    }

    pub fn with_edge(mut self, edge: KernelEdge) -> Self {
        self.lineage.edge = Some(edge.into());
        self
    }

    pub fn limits(&self) -> FoldMetaLimits { self.limits }
    pub fn named(&self) -> NamedMeta {
        NamedMeta {
            definitions: self.definitions.tables.clone(), pins: self.retention.pins.clone(),
            kept_names: self.lineage.kept_names.clone(),
        }
    }
    pub fn with_named(mut self, named: NamedMeta) -> Self {
        let NamedMeta { definitions, pins, kept_names } = named;
        self.definitions.tables = definitions;
        self.retention.pins = pins;
        self.lineage.kept_names = kept_names;
        self
    }
    pub fn head(&self) -> Cut { self.head.cut }

    /// The newest keeper-witnessed lower bound on now this fold holds.
    pub fn witnessed_lo(&self) -> Option<Timestamp> { self.head.witnessed_lo }
    pub(crate) fn lineage(&self) -> &Lineage { &self.lineage }
    pub(crate) fn erasure(&self) -> &Erasure { &self.erasure }
    pub(crate) fn definitions(&self) -> &Definitions { &self.definitions }
    pub(crate) fn retention(&self) -> &Retention { &self.retention }
    pub(crate) fn custody(&self) -> &Custody { &self.custody }
    pub(crate) fn source(&self) -> &Source { &self.source }

    pub fn admitted_schemas(&self) -> &AdmittedSchemas { &self.admitted }

    pub fn census_register(&self) -> &rtdb_format::census::CensusRegister { self.census.aggregate().register() }

    pub fn census_register_at(&self, position: u64) -> &rtdb_format::census::CensusRegister {
        self.census_registers.iter().rev()
            .find(|entry| entry.at <= position)
            .map(|entry| &entry.register)
            .unwrap_or_else(|| self.census_register())
    }

    pub fn census_aggregate(&self) -> &crate::census::Aggregate { self.census.aggregate() }

    pub fn census_fold(&self) -> &crate::census::CensusFold { &self.census }

    pub fn census_fold_mut(&mut self) -> &mut crate::census::CensusFold { Arc::make_mut(&mut self.census) }

    pub fn with_census_fold(mut self, census: crate::census::CensusFold) -> Self {
        self.census = Arc::new(census);
        self
    }

    pub fn with_edited_census(mut self, at: u64, floor: Timestamp, census: crate::census::CensusFold) -> Self {
        let register = census.aggregate().register().clone();
        let time = self.head.cut.system_time;
        self.census = Arc::new(census);
        let history = Arc::make_mut(&mut self.census_registers);
        let evicted = history.windows(2).take_while(|pair| pair[1].time < floor).count();
        if evicted > 0 {
            history.drain(..evicted);
        }
        if history.last().is_some_and(|last| last.at == at) {
            history.last_mut().expect("nonempty").register = register;
        } else {
            history.push(CensusRegisterAt { at, time, register });
        }
        self
    }

    pub fn truncate_census_registers(mut self, position: u64) -> Self {
        let kept: Vec<_> = self.census_registers.iter()
            .filter(|entry| entry.at <= position)
            .cloned()
            .collect();
        let kept = if kept.is_empty() {
            vec![CensusRegisterAt { at: 0, time: Timestamp::MIN, register: self.census_register_at(position).clone() }]
        } else {
            kept
        };
        let active = kept.last().expect("nonempty").register.clone();
        if self.census.aggregate().register() != &active {
            self.census = Arc::new(crate::census::CensusFold::empty(active));
        }
        self.census_registers = Arc::new(kept);
        self
    }

    pub fn with_census_register(mut self, census: rtdb_format::census::CensusRegister) -> Self {
        self.census = Arc::new(crate::census::CensusFold::empty(census.clone()));
        self.census_registers = Arc::new(vec![CensusRegisterAt { at: 0, time: Timestamp::MIN, register: census }]);
        self
    }

    pub fn filtered_birth_census(&self) -> Option<&crate::census::FilteredBirthCensus> {
        self.filtered_birth_census.as_deref()
    }

    pub fn with_filtered_birth_census(mut self, census: crate::census::FilteredBirthCensus) -> Self {
        self.filtered_birth_census = Some(Arc::new(census));
        self
    }

    /// The placement map (SHARD-v1 §1), absent in a database of one shard.
    pub fn shard_placement(&self) -> &ShardPlacement { &self.shard_placement }

    /// This fold, marked as the successor of `lost`'s declared loss.
    pub fn succeeding_loss(mut self, lost: [u8; 16]) -> Self {
        self.lineage.succeeds_loss = Some(lost);
        self
    }

    /// A fork child's ancestors: `parent`, forked from at `at`, then the parent's own.
    pub fn with_ancestors(mut self, parent: [u8; 16], at: u64, parent_meta: &FoldMeta) -> Self {
        self.lineage.ancestors = std::iter::once(Ancestor { database_id: parent, forked_at: at })
            .chain(parent_meta.lineage.ancestors.iter().copied())
            .collect();
        self.erasure.applied_lineage_erases = parent_meta.erasure.applied_lineage_erases.clone();
        self.erasure.applied_lineage_revocations = parent_meta.erasure.applied_lineage_revocations.clone();
        self
    }

    /// This fold once no file a cap at or below `at` names remains: each such cap is dropped and, once no cap remains
    /// and the birth edge lies at or below `at`, the fork depth resets to zero.
    pub fn materialized_through(&self, at: u64) -> Self {
        let mut next = self.clone();
        next.lineage.materialize(at);
        next
    }

    /// Folds a per-family [`SchemaAdmitted`] into the admitted-schema register, refusing any schema id
    /// unreadable by `inventory` with [`rtdb_format::BEHIND_SCHEMA`].
    pub fn admit_schemas(&self, admission: SchemaAdmitted, inventory: &SchemaInventory) -> Result<Self> {
        let mut next = self.clone();
        next.admitted = self.admitted.apply(admission, inventory)?;
        Ok(next)
    }

    pub fn advance(&self, cut: Cut) -> Result<Self> {
        let commit_ts = self.census.moment_time().max(cut.system_time);
        self.advance_at(cut, commit_ts)
    }

    /// Advances the head cut to `cut` and the census fold's timeline to `cut.system_time` at `commit_ts`,
    /// keeping moment timestamps driven by the batch's keeper-witnessed commit time rather than bitemporal `system_time`.
    pub fn advance_at(&self, cut: Cut, commit_ts: Timestamp) -> Result<Self> {
        self.require_database_id(cut.basis)?;
        if cut.basis <= self.head.cut.basis || cut.system_time < self.head.cut.system_time {
            return Err(Anomaly::fault("rtdb/transaction-order", "The applied transaction cut must advance position and system time"));
        }
        let mut next = self.clone();
        next.census_fold_mut().advance_at(cut.system_time, commit_ts)?;
        next.head.cut = cut;
        Ok(next)
    }

    /// Applies the effect of a control record at the head with no history floor, so a full definition history evicts
    /// nothing. A control record names no row, so an effect that does ([`FoldMetaEffect::addressed_table`]) faults.
    /// A refusal leaves `self` as it was, including a full map's `Busy`.
    pub fn apply(&self, effect: FoldMetaEffect) -> Result<Self> {
        let mut next = self.clone();
        next.apply_effect(effect, Timestamp::MIN, None)?;
        next.require_limits()?;
        Ok(next)
    }

    /// Applies the effect of home's global record at `version` on a shard other than home (SHARD-v1 V6) as
    /// [`FoldMeta::apply`] does, stamped at home's cut `(version, time)`: a definition, a catalog change or a custody
    /// group it sets or revokes carries the version and the time home's own fold gives it, so a basis home issued, a
    /// read by time and a restore to a cap judge it as home does. The shard's own cut stays where it is, and a lookup
    /// at it sees the effect ([`FoldMeta::lookup_basis`]). Nothing calls this at N = 1; at the head's own
    /// version and time it is [`FoldMeta::apply`].
    pub fn apply_global(&self, effect: FoldMetaEffect, version: u64, time: Timestamp) -> Result<Self> {
        let mut next = self.clone();
        next.head.cut = Cut { basis: Basis::new(self.head.cut.basis.database_id(), version), system_time: time };
        next.apply_effect(effect, Timestamp::MIN, None)?;
        next.head.cut = self.head.cut;
        next.require_limits()?;
        Ok(next)
    }

    /// Applies one resolved effect at the head above the image's history floor `floor`
    /// (the catalog root's read floor), which a full definition history may evict below.
    /// The leader's resolve and every replica's apply pass the floor of the head they apply over, so they evict alike.
    /// `addresses` keys the rows the effect names, over the catalog of the write that carries it.
    pub fn apply_above(&self, effect: FoldMetaEffect, floor: Timestamp, addresses: &Addresses<'_>) -> Result<Self> {
        let mut next = self.clone();
        next.apply_effect(effect, floor, Some(addresses))?;
        next.require_limits()?;
        Ok(next)
    }

    /// Hands `effect` to the sub-fold it changes. `Witnessed` alone changes two, the head and the retention, which
    /// drops the pins the new bound expires; both land in the one value this call returns.
    fn apply_effect(&mut self, effect: FoldMetaEffect, floor: Timestamp, addresses: Option<&Addresses<'_>>) -> Result<()> {
        let addressed = || addresses.ok_or_else(unaddressed);
        let head = self.head.cut;
        let own = head.basis.database_id();
        match effect {
            FoldMetaEffect::Define { table, definition } => {
                self.definitions.define(table, definition, head, floor, self.limits.definitions_per_table)?;
            }
            FoldMetaEffect::CreateCustodyGroup { group } => self.custody.create_group(group, head)?,
            FoldMetaEffect::RevokeCustodyGroup { group } => self.custody.revoke_group(group, head)?,
            FoldMetaEffect::ReserveCustodyPlacement { group, reservation } => {
                self.custody.reserve(group, reservation.address(addressed()?)?, head.basis)?;
            }
            FoldMetaEffect::ActivateCustodyOccurrence { group, occurrence } => {
                self.custody.activate(group, occurrence.address(addressed()?)?, None, head)?;
            }
            FoldMetaEffect::ActivateDerivedCustodyOccurrence { group, occurrence, reservation } => {
                self.custody.activate(group, occurrence.address(addressed()?)?, Some(reservation), head)?;
            }
            FoldMetaEffect::CustodyRelease(release) => self.custody.apply_release(release, head)?,
            FoldMetaEffect::ScopedHold { command, observed_at, floor } => self.retention.apply_scoped(command, observed_at, floor, addresses)?,
            FoldMetaEffect::SetHistoryWindow { micros } => self.retention.set_window(micros)?,
            FoldMetaEffect::ForkPinned { child, pin } => self.lineage.fork_pins.pin_fork(child, pin)?,
            FoldMetaEffect::ForkReleased { child } => self.lineage.fork_pins.release_fork(&child),
            FoldMetaEffect::Pin { name, time, expires, at, after } => {
                self.retention.apply_pin(name, HeldPin { time, expires, at, after }, self.head.witnessed_lo, self.limits.pins)?;
            }
            FoldMetaEffect::ReleasePin { name } => self.retention.release_pin(&name, self.head.witnessed_lo),
            FoldMetaEffect::ForkMaterialized { at } => self.lineage.materialize(at),
            FoldMetaEffect::Witnessed { lo } => {
                self.head.witness(lo);
                self.retention.expire_pins(self.head.witnessed_lo);
            }
            FoldMetaEffect::BindSource {
                owner, kind, settings, credential, decode_env, mapper, refusal_policy,
                cursor, frontier, upstream, from_start,
            } => self.source.bind(
                owner, kind, settings, credential, decode_env, mapper, refusal_policy,
                cursor, frontier, upstream, from_start, head,
            )?,
            FoldMetaEffect::AdvanceSource { bound_at, end, frontier_fixed, reinstated } => {
                self.source.advance(own, head.basis.position(), bound_at, end, frontier_fixed, reinstated)?;
            }
            FoldMetaEffect::HaltSource { bound_at, reason } => {
                self.source.halt(own, head.basis.position(), bound_at, reason)?;
            }
            FoldMetaEffect::LeaseReleased { generation } => {
                self.source.lease_released(own, head.basis.position(), generation)?;
            }
            FoldMetaEffect::UnbindSource => self.source.unbind(own, head.basis.position())?,
            FoldMetaEffect::PlaceShard { places, shard, epoch, at } => {
                self.shard_placement.place(&places, rtdb_format::log_record::shard::ShardId(shard), epoch, at)?;
            }
            FoldMetaEffect::PrepareShard { shard, database, at } => {
                self.shard_placement.prepare(rtdb_format::log_record::shard::ShardId(shard), database, at)?;
            }
            FoldMetaEffect::StreamShard { shard, database, at } => {
                self.shard_placement.stream(rtdb_format::log_record::shard::ShardId(shard), database, at)?;
            }
            FoldMetaEffect::LeaseVersions { through_version, through_micros } => {
                self.shard_placement.leased(VersionLease { through_version, through_micros });
            }
        }
        Ok(())
    }

    fn require_limits(&self) -> Result<()> {
        let limits = &self.limits;
        let full = [
            ("tables", self.definitions.tables.len() > limits.tables),
            ("scoped-holds", self.retention.scoped.len() > limits.scoped_holds),
            ("pins", self.retention.pins.len() > limits.pins),
        ];
        match full.into_iter().find(|(_, full)| *full) {
            Some((map, _)) => Err(Anomaly::new(AnomalyCategory::Busy, "rtdb/fold-meta-full", format!("The database's {map} budget is full"))
                .with_context("map", map.into())),
            None => Ok(()),
        }
    }

    pub(crate) fn require_database_id(&self, basis: Basis) -> Result<()> {
        if basis.database_id() != self.head.cut.basis.database_id() {
            return Err(Anomaly::incorrect("rtdb/foreign-basis", "The basis belongs to another database id"));
        }
        Ok(())
    }

    /// Checks that `basis` names an applied position of this database id; batch times live in `rtdb$batches`.
    pub fn require_applied(&self, basis: Basis) -> Result<()> {
        self.require_database_id(basis)?;
        if basis > self.head.cut.basis {
            return Err(Anomaly::new(AnomalyCategory::NotFound, "rtdb/unknown-basis", "The database has no transaction at this basis")
                .with_kind(AnomalyKind::UnknownBasis));
        }
        Ok(())
    }

    /// The live definition of `table` at the head.
    pub fn table(&self, table: &TableRef) -> Option<&BranchTable> {
        self.definitions.definition(table, self.lookup_basis(self.head.cut.basis)).filter(|definition| !definition.dropped)
    }

    /// The basis a positional lookup of the metadata at `basis` reads at. A shard other than home folds each of home's
    /// global records stamped at its version `vg` (V6, [`FoldMeta::apply_global`]), which may lie above the shard's own
    /// cut, and folds it before any later version of its own. A lookup at the head reads the metadata as it stands, every
    /// global record folded; one at any other version `b` reads what was set at or below `b`, home's records by home's
    /// versions. Home stamps nothing above its head, so at home and at N = 1 a lookup reads what it read at `basis`.
    pub(crate) fn lookup_basis(&self, basis: Basis) -> Basis {
        if basis == self.head.cut.basis { Basis::new(basis.database_id(), u64::MAX) } else { basis }
    }

    /// Whether the live definition of `table` at the head declares an index an accelerator answers from: an ordered
    /// index, or a ranked one (search, spatial or vector).
    pub fn declares_accelerators(&self, table: &TableRef) -> bool {
        self.table(table).is_some_and(|definition| !definition.indexes.is_empty() || !definition.ranked_indexes.is_empty())
    }
}

/// Maps serialize as a sequence of `(key, value)` pairs.
mod entries {
    use serde::{Deserialize, Deserializer, Serialize, Serializer, de::Error};

    use super::Map;

    pub fn serialize<K: Serialize + Ord + Clone, V: Serialize + Clone, S: Serializer>(
        map: &Map<K, V>, serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        serializer.collect_seq(map.iter())
    }

    pub fn deserialize<'de, K, V, D>(deserializer: D) -> std::result::Result<Map<K, V>, D::Error>
    where
        K: Deserialize<'de> + Ord + Clone,
        V: Deserialize<'de> + Clone,
        D: Deserializer<'de>,
    {
        let mut map = Map::new();
        for (key, value) in Vec::<(K, V)>::deserialize(deserializer)? {
            if map.insert(key, value).is_some() {
                return Err(D::Error::custom("duplicate fold metadata entry"));
            }
        }
        Ok(map)
    }
}

/// An effect that names a row reached a fold with no catalog to key it by: a control record carried it.
fn unaddressed() -> Anomaly {
    Anomaly::fault("rtdb.fold/unaddressed-effect", "A control record names a row")
}

#[cfg(test)]
mod tests {
    #[test]
    fn fold_metadata_without_the_placement_floor_is_refused() {
        let meta = super::FoldMeta::new([1; 16]);
        let mut bytes = Vec::new();
        ciborium::into_writer(&meta, &mut bytes).unwrap();
        let mut wire: ciborium::Value = ciborium::from_reader(bytes.as_slice()).unwrap();
        let ciborium::Value::Map(fields) = &mut wire else { panic!("fold metadata encodes a map") };
        fields.retain(|(key, _)| key.as_text() != Some("placement_floor"));
        bytes.clear();
        ciborium::into_writer(&wire, &mut bytes).unwrap();
        assert!(ciborium::from_reader::<super::FoldMeta, _>(bytes.as_slice()).is_err());
    }

    use super::*;
    use rtdb_value::{id::EntityId, logical::LogicalType};

    fn cut(position: u64) -> Cut {
        Cut { basis: Basis::new([1; 16], position), system_time: Timestamp(position as i64) }
    }

    #[test]
    fn a_full_map_refuses_busy_and_leaves_the_state_unchanged() -> Result<()> {
        let limits = FoldMetaLimits { tables: 1, ..FoldMetaLimits::default() };
        let meta = FoldMeta::new([1; 16]).with_limits(limits).advance(cut(1))?;
        let define = |table: &str| FoldMetaEffect::Define { table: TableRef::new("public", table), definition: BranchTable::default() };
        let meta = meta.apply(define("a"))?;
        let refused = meta.apply(define("b")).unwrap_err();
        assert_eq!((refused.category, refused.code.as_str()), (AnomalyCategory::Busy, "rtdb/fold-meta-full"));
        assert_eq!(meta.definitions().tables(meta.head().basis).count(), 1);
        assert!(meta.apply(define("a")).is_ok(), "a further definition of a known table takes no table slot");
        Ok(())
    }

    #[test]
    fn the_history_window_is_set_up_to_35_days() -> Result<()> {
        let meta = FoldMeta::new([1; 16]);
        assert_eq!(meta.retention().history_window(), Duration::ZERO);
        let most = u64::try_from(MAX_HISTORY_WINDOW.as_micros()).unwrap();
        let set = meta.apply(FoldMetaEffect::SetHistoryWindow { micros: most })?;
        assert_eq!(set.retention().history_window(), MAX_HISTORY_WINDOW);
        assert_eq!(set.apply(FoldMetaEffect::SetHistoryWindow { micros: 0 })?.retention().history_window(), Duration::ZERO, "a window can shrink");
        assert_eq!(set.apply(FoldMetaEffect::SetHistoryWindow { micros: most + 1 }).unwrap_err().code, "rtdb.multi/history-window");
        Ok(())
    }

    #[test]
    fn admitted_schemas_fold_forward_and_refuse_unreadable_ids() {
        let inventory = crate::catalog::roots::host_inventory();
        let meta = FoldMeta::new([1; 16]);
        assert!(meta.admitted_schemas().is_empty());
        let admission = meta.admitted_schemas().admissions(&inventory).unwrap().unwrap();
        let admitted = meta.admit_schemas(admission, &inventory).unwrap();
        assert!(admitted.admitted_schemas().admissions(&inventory).unwrap().is_none());
        let unknown = SchemaAdmitted::from_single("rtdb.test.Unknown", rtdb_format::schema::SchemaId([9; 32]));
        assert_eq!(admitted.admit_schemas(unknown, &inventory).unwrap_err().code, rtdb_format::BEHIND_SCHEMA);
    }

    #[test]
    fn definitions_are_read_as_of_their_basis() -> Result<()> {
        let table = TableRef::new("public", "docs");
        let meta = FoldMeta::new([1; 16]).advance(cut(1))?
            .apply(FoldMetaEffect::Define { table: table.clone(), definition: BranchTable::default() })?
            .advance(cut(2))?
            .apply(FoldMetaEffect::Define { table: table.clone(), definition: BranchTable { dropped: true, ..BranchTable::default() } })?;
        assert!(meta.definitions().definition(&table, cut(1).basis).is_some_and(|definition| !definition.dropped));
        assert!(meta.table(&table).is_none());
        assert_eq!(meta.definitions().tables(cut(1).basis).count(), 1);
        assert!(meta.require_applied(cut(3).basis).is_err());
        Ok(())
    }

    fn declared(columns: &[(&str, rtdb_value::logical::ScalarType)]) -> BranchTable {
        let fields = columns.iter().map(|(name, ty)| ((*name).to_owned(), LogicalType::Scalar(ty.clone()))).collect();
        BranchTable { schema: TableSchema::default().declare(&fields).unwrap(), ..BranchTable::default() }
    }

    fn timed(position: u64, time: i64) -> Cut {
        Cut { basis: Basis::new([1; 16], position), system_time: Timestamp(time) }
    }

    #[test]
    fn an_as_of_read_before_an_alter_resolves_the_old_definition() -> Result<()> {
        use rtdb_value::logical::ScalarType::{I64, Utf8};
        let table = TableRef::new("public", "docs");
        let old = declared(&[("_id", I64)]);
        let altered = declared(&[("_id", I64), ("name", Utf8)]);
        let meta = FoldMeta::new([1; 16]).advance(timed(1, 100))?
            .apply(FoldMetaEffect::Define { table: table.clone(), definition: old.clone() })?
            .advance(timed(2, 300))?
            .apply(FoldMetaEffect::Define { table: table.clone(), definition: altered.clone() })?;
        assert_eq!(meta.definitions().definition_at(&table, Timestamp(99)), None);
        assert_eq!(meta.definitions().definition_at(&table, Timestamp(100)), Some(&old));
        assert_eq!(meta.definitions().definition_at(&table, Timestamp(299)), Some(&old));
        assert_eq!(meta.definitions().definition_at(&table, Timestamp(300)), Some(&altered));
        assert_eq!(meta.definitions().tables_at(Timestamp(200)).map(|(_, definition)| definition.schema.columns()).collect::<Vec<_>>(), [old.schema.columns()]);
        Ok(())
    }

    #[test]
    fn a_definition_keeps_its_time_through_the_root_encoding_and_an_untimed_one_still_decodes() {
        let defined = Defined {
            basis: Basis::new([1; 16], 2), system_time: Some(Timestamp(300)), definition: BranchTable::default(), carried: Carried::default(),
        };
        let mut bytes = Vec::new();
        ciborium::into_writer(&defined, &mut bytes).unwrap();
        assert_eq!(ciborium::from_reader::<Defined, _>(bytes.as_slice()).unwrap(), defined);
        let mut untimed = Vec::new();
        ciborium::into_writer(&(defined.basis, BranchTable::default()), &mut untimed).unwrap();
        assert_eq!(ciborium::from_reader::<Defined, _>(untimed.as_slice()).unwrap(), Defined { system_time: None, ..defined });
    }

    #[test]
    fn a_full_definition_history_refuses_the_ddl_rather_than_evicting() -> Result<()> {
        let limits = FoldMetaLimits { definitions_per_table: 2, ..FoldMetaLimits::default() };
        let table = TableRef::new("public", "docs");
        let define = |generation| FoldMetaEffect::Define { table: table.clone(), definition: BranchTable { generation, ..BranchTable::default() } };
        let meta = FoldMeta::new([1; 16]).with_limits(limits).advance(timed(1, 100))?.apply(define(1))?
            .advance(timed(2, 200))?.apply(define(2))?
            .advance(timed(3, 300))?;
        let refused = meta.apply(define(3)).unwrap_err();
        assert_eq!((refused.category, refused.code.as_str()), (AnomalyCategory::Busy, "rtdb/definition-history-full"));
        assert_eq!(meta.definitions().definition_at(&table, Timestamp(150)).map(|definition| definition.generation), Some(1));
        assert_eq!(meta.table(&table).map(|definition| definition.generation), Some(2));
        Ok(())
    }

    fn define_at(meta: &FoldMeta, table: &TableRef, position: u64, definition: BranchTable, floor: Timestamp) -> Result<FoldMeta> {
        let (catalog, key) = (crate::table_catalog::TableCatalog::default(), rtdb_testkit::keys::lineage_keys());
        meta.advance(timed(position, position as i64 * 10))?
            .apply_above(FoldMetaEffect::Define { table: table.clone(), definition }, floor, &Addresses::new(&catalog, &key))
    }

    fn generation(generation: u64) -> BranchTable { BranchTable { generation, ..BranchTable::default() } }

    #[test]
    fn three_hundred_definitions_under_an_advancing_floor_all_succeed() -> Result<()> {
        let table = TableRef::new("public", "docs");
        let mut meta = FoldMeta::new([1; 16]);
        for position in 1..=300 {
            // The floor trails the head by one definition: everything but the newest two is unreachable.
            let floor = Timestamp((position as i64 - 1) * 10);
            meta = define_at(&meta, &table, position, generation(position), floor)?;
        }
        assert_eq!(meta.table(&table).map(|definition| definition.generation), Some(300));
        assert_eq!(meta.definitions().definition_at(&table, Timestamp(2990)).map(|definition| definition.generation), Some(299));
        Ok(())
    }

    #[test]
    fn under_a_fixed_floor_the_definition_past_the_cap_refuses() -> Result<()> {
        let table = TableRef::new("public", "docs");
        let floor = Timestamp(10);
        let mut meta = FoldMeta::new([1; 16]);
        for position in 1..=256 {
            meta = define_at(&meta, &table, position, generation(position), floor)?;
        }
        let refused = define_at(&meta, &table, 257, generation(257), floor).unwrap_err();
        assert_eq!((refused.category, refused.code.as_str()), (AnomalyCategory::Busy, "rtdb/definition-history-full"));
        assert_eq!(meta.definitions().definition_at(&table, floor).map(|definition| definition.generation), Some(1));
        Ok(())
    }

    #[test]
    fn eviction_keeps_the_definition_in_force_at_the_floor_and_every_run_start() -> Result<()> {
        let limits = FoldMetaLimits { definitions_per_table: 3, ..FoldMetaLimits::default() };
        let table = TableRef::new("public", "docs");
        let index = IndexDefinition { name: "by_name".into(), column: "name".into(), additional_columns: Vec::new() };
        let indexed = |ttl| BranchTable {
            indexes: BTreeMap::from([(index.name.clone(), index.clone())]), ttl_micros: Some(ttl), ..BranchTable::default()
        };
        let mut meta = FoldMeta::new([1; 16]).with_limits(limits);
        for position in 1..=3 {
            meta = define_at(&meta, &table, position, indexed(position), Timestamp::MIN)?;
        }
        // At 25 the second definition is in force: the first is superseded, the second is kept.
        let meta = define_at(&meta, &table, 4, indexed(4), Timestamp(25))?;
        assert_eq!(meta.definitions().definition_at(&table, Timestamp(25)).and_then(|definition| definition.ttl_micros), Some(2));
        assert_eq!(meta.definitions().definition_at(&table, Timestamp(40)).and_then(|definition| definition.ttl_micros), Some(4));
        assert_eq!(meta.definitions().index_version(&table, &index, meta.head().basis), Some(timed(1, 10).basis),
            "the index's version reaches back through the evicted definition");
        let mut bytes = Vec::new();
        ciborium::into_writer(&meta.definitions.tables[&table][0], &mut bytes).unwrap();
        assert_eq!(ciborium::from_reader::<Defined, _>(bytes.as_slice()).unwrap(), meta.definitions.tables[&table][0], "the carried run survives a root");
        Ok(())
    }

    #[test]
    fn a_custody_group_change_after_a_read_does_not_reach_it() -> Result<()> {
        let (early, late) = ([1; 16], [2; 16]);
        let meta = FoldMeta::new([1; 16]).advance(timed(1, 100))?
            .apply(FoldMetaEffect::CreateCustodyGroup { group: early })?
            .advance(timed(2, 300))?
            .apply(FoldMetaEffect::RevokeCustodyGroup { group: early })?
            .apply(FoldMetaEffect::CreateCustodyGroup { group: late })?;
        assert_eq!(meta.custody().group_at(early, Timestamp(200)), Some(CustodyGroupAt::Live));
        assert_eq!(meta.custody().group_at(early, Timestamp(300)), Some(CustodyGroupAt::Revoked(timed(2, 300).basis)));
        assert_eq!(meta.custody().group_at(late, Timestamp(200)), None);
        assert!(meta.custody().has_groups_at_time(Timestamp(200)));
        assert!(!meta.custody().has_groups_at_time(Timestamp(99)));
        Ok(())
    }

    #[test]
    fn the_root_encoding_keeps_the_field_order() -> Result<()> {
        let meta = FoldMeta::new([1; 16]).advance(timed(1, 100))?.apply(FoldMetaEffect::CreateCustodyGroup { group: [1; 16] })?;
        let mut bytes = Vec::new();
        ciborium::into_writer(&meta, &mut bytes).unwrap();
        let ciborium::Value::Map(entries) = ciborium::from_reader::<ciborium::Value, _>(bytes.as_slice()).unwrap() else { panic!("FoldMeta encodes as a map") };
        let keys: Vec<_> = entries.iter().map(|(key, _)| key.as_text().unwrap().to_owned()).collect();
        assert_eq!(keys, [
            "head", "lineage", "custody", "placement_floor", "changed_catalog",
            "census", "census_registers", "filtered_birth_census",
            "applied_lineage_erases", "applied_lineage_revocations",
        ]);
        Ok(())
    }

    #[test]
    fn the_head_only_advances() -> Result<()> {
        let meta = FoldMeta::new([1; 16]).advance(cut(2))?;
        assert!(meta.advance(cut(2)).is_err());
        assert!(meta.advance(Cut { basis: Basis::new([2; 16], 3), system_time: Timestamp(3) }).is_err());
        Ok(())
    }

    fn hold_request(table: TableRef, id: EntityId) -> HoldRequest {
        ScopedHold {
            id: [1; 16], owner: [2; 32], basis: Basis::new([1; 16], 1), valid_at: Timestamp(1), expires_at: Timestamp(1_000),
            publication: PublicationRow { table, id }, publication_written: Basis::new([1; 16], 1),
        }
    }

    #[test]
    fn a_scoped_hold_keeps_the_floor_it_was_decided_under_until_it_is_released() -> Result<()> {
        let docs = TableRef::new("public", "docs");
        let (catalog, key) = (crate::table_catalog::TableCatalog::default().with_entries_for([docs.clone()])?, rtdb_testkit::keys::lineage_keys());
        let addresses = Addresses::new(&catalog, &key);
        let hold = hold_request(docs.clone(), EntityId::Integer(1));
        let retain = FoldMetaEffect::ScopedHold { command: ScopedHoldCommand::Retain(hold), observed_at: Timestamp(10), floor: Timestamp(5) };
        let meta = FoldMeta::new([1; 16]).advance(cut(1))?.apply_above(retain, Timestamp::MIN, &addresses)?;
        assert_eq!(meta.retention().oldest_scoped_hold_floor(), Some(Timestamp(5)), "the horizon stays at or below the hold's floor");
        assert_eq!(meta.retention().scoped_hold([1; 16], [2; 32]).map(|hold| hold.publication), Some(PublicationAddress {
            table: catalog.entry(&docs).unwrap().oid, iid: key.table(&docs).of(&EntityId::Integer(1)),
        }), "the hold names its publication by oid and keyed iid");
        let release = FoldMetaEffect::ScopedHold {
            command: ScopedHoldCommand::Release { id: [1; 16], owner: [2; 32] }, observed_at: Timestamp(20), floor: Timestamp(50),
        };
        assert_eq!(meta.apply(release)?.retention().oldest_scoped_hold_floor(), None);
        Ok(())
    }

    #[test]
    fn a_control_record_cannot_fold_an_effect_that_names_a_row() -> Result<()> {
        let hold = hold_request(TableRef::new("public", "docs"), EntityId::Integer(1));
        let retain = FoldMetaEffect::ScopedHold { command: ScopedHoldCommand::Retain(hold), observed_at: Timestamp(10), floor: Timestamp(5) };
        let refused = FoldMeta::new([1; 16]).advance(cut(1))?.apply(retain).unwrap_err();
        assert_eq!((refused.category, refused.code.as_str()), (AnomalyCategory::Fault, "rtdb.fold/unaddressed-effect"));
        Ok(())
    }

    #[test]
    fn encoded_fold_metadata_holds_no_natural_id_and_no_table_name() -> Result<()> {
        let secrets = TableRef::new("public", "patient_secrets");
        let publications = TableRef::new("public", "press_releases");
        let secret = EntityId::String("patient-4711-record".into());
        let publication = EntityId::String("release-2026-ward-b".into());
        let catalog = crate::table_catalog::TableCatalog::default().with_entries_for([secrets.clone(), publications.clone()])?;
        let key = rtdb_testkit::keys::lineage_keys();
        let addresses = Addresses::new(&catalog, &key);
        let group = [5; 16];
        let meta = FoldMeta::new([1; 16]).advance(cut(1))?
            .apply(FoldMetaEffect::CreateCustodyGroup { group })?
            .apply_above(FoldMetaEffect::ActivateCustodyOccurrence { group, occurrence: PlacedOccurrence {
                placement_id: [4; 16], target: CustodyTarget { table: secrets.clone(), id: secret.clone(), valid: rtdb_value::time::Interval::ALL },
                written: Basis::new([1; 16], 1), written_at: Timestamp(1), receipt_key: Vec::new(), ordinal: 0, carrier_sha256: [1; 32], envelope_sha256: [2; 32],
                reservation: None, link_sha256: None,
            } }, Timestamp::MIN, &addresses)?
            .apply_above(FoldMetaEffect::ScopedHold {
                command: ScopedHoldCommand::Retain(hold_request(publications.clone(), publication.clone())),
                observed_at: Timestamp(1), floor: Timestamp::MIN,
            }, Timestamp::MIN, &addresses)?;
        assert!(meta.custody().has_address(&secrets, &secret, &addresses), "the folded target still matches the row it names");
        assert!(meta.custody().has_relation(&secrets, &addresses));
        assert!(!meta.custody().has_relation(&publications, &addresses));
        let mut encoded = Vec::new();
        ciborium::into_writer(&meta, &mut encoded).unwrap();
        let holds = |needle: &str| encoded.windows(needle.len()).any(|window| window == needle.as_bytes());
        for needle in ["patient-4711-record", "release-2026-ward-b", "patient_secrets", "press_releases"] {
            assert!(!holds(needle), "the encoded fold metadata holds {needle}");
        }
        Ok(())
    }

    #[test]
    fn census_register_history_tracks_edits_evicts_below_floor_and_validates_decode() -> Result<()> {
        use rtdb_format::census::{CensusGroup, CensusRegister};

        let r1 = CensusRegister::new(1, vec![CensusGroup { name: "a".into(), prefix: b"a/".to_vec() }])?;
        let r2 = CensusRegister::new(2, vec![CensusGroup { name: "b".into(), prefix: b"b/".to_vec() }])?;
        let r3 = CensusRegister::new(3, vec![CensusGroup { name: "c".into(), prefix: b"c/".to_vec() }])?;

        let meta = FoldMeta::new([1; 16]).with_census_register(r1.clone())
            .advance(timed(2, 100))?
            .with_edited_census(3, Timestamp::MIN, crate::census::CensusFold::empty(r2.clone()))
            .advance(timed(5, 200))?;
        assert_eq!(meta.census_register(), &r2);
        assert_eq!(meta.census_register_at(0), &r1);
        assert_eq!(meta.census_register_at(2), &r1);
        assert_eq!(meta.census_register_at(3), &r2);
        assert_eq!(meta.census_register_at(5), &r2);

        let mut encoded = Vec::new();
        ciborium::into_writer(&meta, &mut encoded).unwrap();
        let decoded: FoldMeta = ciborium::from_reader(encoded.as_slice()).unwrap();
        assert_eq!(decoded.census_register_at(2), &r1);
        assert_eq!(decoded.census_register_at(3), &r2);

        let evicted = meta.with_edited_census(6, Timestamp(150), crate::census::CensusFold::empty(r3.clone()));
        assert_eq!(evicted.census_registers.len(), 2);
        assert_eq!(evicted.census_register_at(3), &r2);
        assert_eq!(evicted.census_register_at(5), &r2);
        assert_eq!(evicted.census_register_at(6), &r3);

        let mut wire: FoldMetaWire = evicted.clone().into();
        wire.census_registers = Arc::new(Vec::new());
        assert_eq!(FoldMeta::try_from(wire).unwrap_err().code, "rtdb.census/register-mismatch");

        let mut wire: FoldMetaWire = evicted.into();
        wire.census_registers = Arc::new(vec![CensusRegisterAt { at: 0, time: Timestamp::MIN, register: r1 }]);
        assert_eq!(FoldMeta::try_from(wire).unwrap_err().code, "rtdb.census/register-mismatch");
        Ok(())
    }

    #[test]
    fn lineage_mask_positions_advance_monotonically_and_require_encoding_fields() {
        let ancestor = [7u8; 16];
        let meta = FoldMeta::new([1; 16])
            .record_lineage_masks(&[(ancestor, 5)], &[(ancestor, 8)])
            .record_lineage_masks(&[(ancestor, 3)], &[(ancestor, 10)]);
        assert_eq!(meta.applied_erase_mask(ancestor), Some(5));
        assert_eq!(meta.applied_revocation_mask(ancestor), Some(10));

        let mut bytes = Vec::new();
        ciborium::into_writer(&meta, &mut bytes).unwrap();
        let decoded: FoldMeta = ciborium::from_reader(bytes.as_slice()).unwrap();
        assert_eq!(decoded.applied_erase_mask(ancestor), Some(5));
        assert_eq!(decoded.applied_revocation_mask(ancestor), Some(10));

        for missing in ["applied_lineage_erases", "applied_lineage_revocations"] {
            let mut wire: ciborium::Value = ciborium::from_reader(bytes.as_slice()).unwrap();
            let ciborium::Value::Map(fields) = &mut wire else { panic!("fold metadata encodes a map") };
            fields.retain(|(key, _)| key.as_text() != Some(missing));
            let mut truncated = Vec::new();
            ciborium::into_writer(&wire, &mut truncated).unwrap();
            assert!(ciborium::from_reader::<FoldMeta, _>(truncated.as_slice()).is_err(), "missing {missing} must be refused");
        }
    }

    #[test]
    fn advance_at_weights_due_transitions_by_commit_ts_and_refuses_moment_regression() -> Result<()> {
        use rtdb_value::{id::Iid, time::Interval};

        let mut meta = FoldMeta::new([1; 16]).advance_at(
            Cut { basis: Basis::new([1; 16], 1), system_time: Timestamp(10) },
            Timestamp(10),
        )?;
        let size = crate::census::RowSize { key_bytes: 3, value_bytes: 5, index_bytes: 0 };
        meta.census_fold_mut().put((Iid::MIN, Iid([1; 16])), b"row", Timestamp(10), Interval::new(Timestamp(10), Timestamp(15))?, size)?;

        // Bitemporal cut advances past valid_to while keeper commit_ts stays at 10 (e.g., same keeper microsecond).
        let next = meta.advance_at(
            Cut { basis: Basis::new([1; 16], 2), system_time: Timestamp(20) },
            Timestamp(10),
        )?;
        assert_eq!(next.census_fold().time(), Timestamp(20));
        assert_eq!(next.census_fold().moment_time(), Timestamp(10));
        let moments = next.census_aggregate().ungrouped_moments();
        assert_eq!(moments.totals.live_keys, 0);
        // Put at moment_time = 10 (+10) and expiry at moment_time = 10 (-10) cancel cleanly.
        assert_eq!(moments.moments[0].value(), 0);

        let regressed = next.advance_at(
            Cut { basis: Basis::new([1; 16], 3), system_time: Timestamp(21) },
            Timestamp(9),
        ).unwrap_err();
        assert_eq!(regressed.code, "rtdb.census/moment-regressed");
        Ok(())
    }

    /// SHARD-v1 V6: home's global record at `vg` folds on another shard stamped at home's cut, above the shard's own
    /// head, which stays. A basis home issued compares with it as on home; a lookup at the shard's head sees it, and one
    /// at a version below `vg` does not.
    #[test]
    fn a_global_record_is_stamped_at_home_s_version_and_seen_at_the_shard_s_head() -> Result<()> {
        let table = TableRef::new("public", "t");
        let group = [3; 16];
        let shard = FoldMeta::new([1; 16]).advance(cut(2))?;
        let define = FoldMetaEffect::Define { table: table.clone(), definition: BranchTable::default() };
        let defined = shard.apply_global(define, 7, Timestamp(70))?;
        assert_eq!(defined.head(), cut(2), "the shard's own cut stays");
        assert_eq!(defined.definitions().defined_at(&table), Some(cut(7).basis));
        assert_eq!(defined.definitions().changed_catalog(), Some(cut(7).basis));
        assert!(defined.table(&table).is_some(), "the head sees every global record folded");
        assert!(FoldMetaView::definition(&defined, &table, cut(2).basis).is_some());
        assert_eq!(FoldMetaView::tables(&defined, cut(2).basis).count(), 1);
        assert!(FoldMetaView::definition(&defined, &table, cut(6).basis).is_none(), "a version below home's does not");
        assert!(FoldMetaView::definition(&defined, &table, cut(7).basis).is_some());

        let created = defined.apply_global(FoldMetaEffect::CreateCustodyGroup { group }, 8, Timestamp(80))?;
        let revoked = created.apply_global(FoldMetaEffect::RevokeCustodyGroup { group }, 9, Timestamp(90))?;
        assert_eq!(revoked.head(), cut(2));
        assert_eq!(FoldMetaView::custody_revocations(&revoked).collect::<Vec<_>>(), [(group, cut(9).basis)]);
        assert_eq!(FoldMetaView::latest_custody_revocation(&revoked), Some(cut(9).basis));
        assert_eq!(revoked.custody_inventory(group).and_then(|inventory| inventory.revoked_at), Some(cut(9).basis),
            "the head's inventory holds the revocation above the shard's own cut");
        Ok(())
    }

    /// At N = 1 nothing folds a global record (V6). Folded at the head's own version and time, `apply_global` is home's
    /// `apply`, byte for byte, and a lookup at home's head reads what it read before.
    #[test]
    fn a_global_record_at_the_head_s_cut_folds_as_home_folds_it() -> Result<()> {
        let table = TableRef::new("public", "t");
        let group = [3; 16];
        let bytes = |meta: &FoldMeta| {
            let mut bytes = Vec::new();
            ciborium::into_writer(meta, &mut bytes).unwrap();
            bytes
        };
        let mut home = FoldMeta::new([1; 16]).advance(cut(4))?;
        let mut position = 4;
        for effect in [
            FoldMetaEffect::Define { table: table.clone(), definition: BranchTable::default() },
            FoldMetaEffect::CreateCustodyGroup { group },
            FoldMetaEffect::RevokeCustodyGroup { group },
        ] {
            position += 1;
            let at = home.advance(cut(position))?;
            let applied = at.apply(effect.clone())?;
            let global = at.apply_global(effect, position, cut(position).system_time)?;
            assert_eq!(bytes(&global), bytes(&applied));
            assert_eq!(global.definitions().tables, applied.definitions().tables);
            assert_eq!(FoldMetaView::definition(&applied, &table, applied.head().basis),
                applied.definitions().definition(&table, applied.head().basis), "home's lookups read as before");
            let inventory = |inventory: Option<CustodyInventory>| inventory.map(|inventory| (inventory.sha256, inventory.revoked_at));
            assert_eq!(inventory(applied.custody_inventory(group)),
                inventory(applied.custody.groups.get(&group).and_then(|record| record.inventory(group, applied.head().basis))));
            home = applied;
        }
        Ok(())
    }

    /// SHARD-v1 V6, §8: a shard idle since before a restore's cap takes its global replica back to home's cut, its
    /// records stamped at home's versions: a custody group home created at or below the restored batch stays, one
    /// created above it goes, and the catalog the restore changes is changed at the restore's own version.
    #[test]
    fn an_idle_shard_restores_its_global_replica_to_home_s_cut() -> Result<()> {
        let table = TableRef::new("public", "t");
        let shard = FoldMeta::new([1; 16]).advance(cut(2))?;
        let kept = shard.apply_global(FoldMetaEffect::CreateCustodyGroup { group: [3; 16] }, 3, Timestamp(3))?;
        let gone = kept.apply_global(FoldMetaEffect::CreateCustodyGroup { group: [4; 16] }, 5, Timestamp(5))?;
        let define = FoldMetaEffect::Define { table: table.clone(), definition: BranchTable::default() };
        let defined = gone.apply_global(define, 6, Timestamp(6))?;
        let restored = defined.restored_global_replica(RestoreRecord {
            position: 4, cap: Timestamp(4), at: 9, through: 9, root: [9; 32], kept: None, scope_change: None, previous_marker: None,
        });
        assert_eq!(restored.head(), cut(2), "the shard's own cut stays");
        assert!(FoldMetaView::custody_group_live(&restored, [3; 16])?, "created at home's 3, at or below the restored batch");
        assert!(FoldMetaView::custody_group_live(&restored, [4; 16]).is_err(), "created at home's 5, above it");
        assert_eq!(restored.definitions().defined_at(&table), None);
        assert_eq!(restored.definitions().changed_catalog(), Some(cut(9).basis));
        Ok(())
    }

    /// SHARD-v1 V6, §8: every shard records home's restore among its lineage's restores, one idle since before the cap
    /// too, at home's positions: a version in the undone interval `(position, at)` reads as undone there as on home, and
    /// the next restore must name it as its predecessor.
    #[test]
    fn an_idle_shard_records_home_s_restore_in_its_lineage() -> Result<()> {
        let restore = |at, previous_marker| RestoreRecord {
            position: 4, cap: Timestamp(4), at, through: at, root: [9; 32], kept: None, scope_change: None, previous_marker,
        };
        let shard = FoldMeta::new([1; 16]).advance(cut(2))?;
        assert!(shard.check_not_undone(6).is_ok(), "nothing is undone before the restore");
        let restored = shard.restored_global_replica(restore(9, None));
        assert_eq!(restored.head(), cut(2), "the shard's own cut stays");
        assert_eq!(restored.last_restore_marker(), Some(9));
        for position in [1, 2, 4, 9, 10] {
            assert!(restored.check_not_undone(position).is_ok(), "{position} is not undone");
        }
        for position in [5, 6, 8] {
            assert_eq!(restored.check_not_undone(position).unwrap_err().code, rtdb_value::error::CUT_UNDONE, "{position} is undone");
        }
        // The shard's next restore, in place once it wrote after the cap, chains to home's as home's does.
        let wrote = restored.advance(cut(10))?;
        assert_eq!(wrote.restored(restore(12, None)).unwrap_err().code, "rtdb/restore-chain");
        assert_eq!(wrote.restored(restore(12, Some(9)))?.last_restore_marker(), Some(12));
        Ok(())
    }
}
