use std::{collections::BTreeMap, sync::Arc, time::Duration};

/// Persistent ordered map: cloning is O(1) and an insert through a shared clone copies only the path to the changed
/// leaf. Internal to this module; no signature exposes it.
type Map<K, V> = imbl::OrdMap<K, V>;

use rtdb_types::{
    Anomaly, AnomalyCategory, AnomalyKind, EntityId, Iid, LogicalType, Result, StructFields, TableRef, Timestamp, Value,
    kernel::{Cut as KernelCut, Incarnation, Lineage, Pos},
    rtdb_v1::{Basis, NativeCheckpointCustody, NativeDependentCustodyOrder},
};
use prost::Message;
use rtdb_format::database::proto::DatabaseConfig;
use serde::{Deserialize, Serialize};

mod addresses;
mod custody;
mod custody_placement;
mod custody_release;
mod custody_transfer;
mod erasure;
mod fork_child;
mod fork_pins;
mod missing_key;
mod pins;
mod restore;
mod grants;
mod group_counts;
mod schema;
mod scoped_hold;
mod store_floor;
mod store_holds;
pub use addresses::Addresses;
pub use store_holds::StoreHeld;
pub use erasure::{ERASURE_DESTROY_LEAD, ERASURE_DESTROY_MARGIN, EraseBy, LEGAL_ERASURE_BOUND, destroy_by};
pub use fork_child::fork_too_deep;
pub use fork_pins::PinnedRoot;
pub use missing_key::{Absence, UNIT_UNREADABLE, unit_unreadable};
pub use pins::HeldPin;
pub use restore::{FeedBound, FeedRestore, KeptFork, MAX_RESTORES, Restore, RestoreMark, RestoreRecord};
pub use grants::GrantedKey;
pub use group_counts::{CountedGroup, GROUP_COUNT_COLUMNS, GroupCount, MAX_GROUP_COUNT_STEPS, group_counts_table, keeps_group_counts};
pub use custody::{CustodyGroupAt, CustodyGroupId, CustodyInventory, CustodyPayload};
pub use custody_placement::{
    CustodyAddress, CustodyOccurrence, CustodyPlacementEntry, CustodyPlacementId, CustodyReservation, CustodyTarget, DerivedCustodyReservation,
    PlacedOccurrence, ReservationRequest,
};
pub use custody_release::{CustodyCarrierAuthority, CustodyRelease, CustodyReleasePhase, CustodyReleaseRegistration, CustodyResponseAdmission, CustodyResponsePart};
pub use schema::{DeclaredSchema, TEMPORAL_COLUMNS, TableSchema};
pub use scoped_hold::{HoldRequest, PublicationAddress, PublicationRow, ScopedHold, ScopedHoldCommand};
use scoped_hold::HeldScope;
pub use crate::head::Cut;
pub use crate::store::{StoreWriterClaim, StoreWriterFence, StoreWriterHandoff};
use crate::store::StoreWriterState;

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
    Spatial { geometry_encoding: String },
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
    /// Declared erasable: the adapter's erase action may name the table. Not written while false, so a table that
    /// never declared it keeps its encoding.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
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

/// The predecessor this database was forked from, in a form the catalog top page can carry.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ForkLineage {
    pub predecessor: [u8; 32],
    pub through: u64,
    pub evidence: [u8; 32],
}

impl From<Lineage> for ForkLineage {
    fn from(lineage: Lineage) -> Self {
        Self { predecessor: lineage.predecessor.incarnation.0, through: lineage.predecessor.through.0, evidence: lineage.evidence }
    }
}

impl From<ForkLineage> for Lineage {
    fn from(lineage: ForkLineage) -> Self {
        Self {
            predecessor: KernelCut { incarnation: Incarnation(lineage.predecessor), through: Pos(lineage.through) },
            evidence: lineage.evidence,
        }
    }
}

/// One cap per FoldMeta map (G20). Anything that would grow with rows or batches is not held here at all.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FoldMetaLimits {
    pub tables: usize,
    pub definitions_per_table: usize,
    pub custody_groups: usize,
    pub custody_placements: usize,
    pub custody_releases_per_group: usize,
    pub custody_transfers: usize,
    pub scoped_holds: usize,
    pub store_holds: usize,
    pub store_writer_transitions: usize,
    pub attached_databases: usize,
    pub issued_grants: usize,
    pub fork_pins: usize,
    pub pins: usize,
}

impl Default for FoldMetaLimits {
    fn default() -> Self {
        Self {
            tables: 16_384, definitions_per_table: 256, custody_groups: 512, custody_placements: 65_536,
            custody_releases_per_group: 4096, custody_transfers: 64, scoped_holds: 256, store_holds: 256, store_writer_transitions: 1024,
            attached_databases: 1024, issued_grants: 1024, fork_pins: 1024, pins: 64,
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
    NativeCustodyTransfer { custody: NativeCheckpointCustody, destination: Option<Basis> },
    /// `floor` is the history floor when the hold was decided, which bounds from below the system time its basis reads.
    ScopedHold { command: ScopedHoldCommand, observed_at: Timestamp, floor: Timestamp },
    /// A Store hold admitted at the history floor `held.floor`, then every hold past `lower` expired.
    RetainStoreHold { held: StoreHeld, lower: i64 },
    /// A Store hold released or its watch turn drained, then every hold past `lower` expired.
    ReleaseStoreHold { id: [u8; 16], lower: i64 },
    /// Every Store hold past `lower` expired, as a Store purge observes.
    ExpireStoreHolds { lower: i64 },
    NativeDependentCustody(NativeDependentCustodyOrder),
    StoreWriterFence { incarnation: [u8; 16], fence: StoreWriterFence },
    StoreWriterHandoff { incarnation: [u8; 16], handoff: StoreWriterHandoff },
    ClaimStoreWriter { incarnation: [u8; 16], fence: StoreWriterFence, attempt: [u8; 16] },
    /// Raises the floor below which store history is no longer served; journalled as a `StorePurgeReclaim`, never in a
    /// transaction.
    ReclaimStoreHistory { keep_from: u64 },
    /// Attaches a secondary database under `name`; journalled as the default database's attach record, never in a
    /// transaction.
    AttachDatabase { name: String, config: AttachedConfig },
    /// Detaches the secondary database attached under `name`.
    DetachDatabase { name: String },
    /// A holder issued the destruction grant whose digest is `digest`, for `key` in the key ledger `ledger`.
    GrantIssued { ledger: String, key: GrantedKey, digest: [u8; 32] },
    /// The destruction the grant `digest` allowed is confirmed, so nothing checks it any more.
    GrantSettled { digest: [u8; 32] },
    /// Sets the database's history window; journalled as a `HistoryWindow` record, never in a transaction.
    SetHistoryWindow { micros: u64 },
    /// No current file is a fork ancestor's under a cap at or below `at` any more: each such cap is dropped.
    ForkMaterialized { at: u64 },
    /// Records that the erasure notice `ancestor` wrote at `position` is applied, and lowers the deadline of the erase
    /// that applied it to the notice's `erase_by`; journalled as a `NoticeApplied` record after that erase, never in a
    /// transaction.
    NoticeApplied { ancestor: [u8; 16], position: u64, erase_by: Timestamp },
    /// A `Fork` pinned `pin`, this database's root, for the fork child `child`.
    ForkPinned { child: [u8; 16], pin: PinnedRoot },
    /// A `ForkReleased` dropped `child`'s pin: the child has a registered root of its own, or has been disposed.
    ForkReleased { child: [u8; 16] },
    /// A `HistoryPin` holds the database's history from `time` on under `name` until `expires`, at most
    /// [`MAX_HISTORY_WINDOW`] after `time`; journalled, never in a transaction.
    /// `at` is the position of that record, absent for an effect checked before it is journalled.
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
    /// An entry's header folded a keeper witness whose lower bound on now is `lo`; the pins it passes expire.
    Witnessed { lo: Timestamp },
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

/// A secondary database's configuration, serialized as its protobuf encoding.
#[derive(Clone, Debug, PartialEq)]
pub struct AttachedConfig(pub DatabaseConfig);

impl Serialize for AttachedConfig {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        serializer.serialize_bytes(&self.0.encode_to_vec())
    }
}

impl<'de> Deserialize<'de> for AttachedConfig {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        struct Bytes;
        impl<'de> serde::de::Visitor<'de> for Bytes {
            type Value = Vec<u8>;
            fn expecting(&self, formatter: &mut std::fmt::Formatter) -> std::fmt::Result { formatter.write_str("an encoded database configuration") }
            fn visit_bytes<E: serde::de::Error>(self, bytes: &[u8]) -> std::result::Result<Self::Value, E> { Ok(bytes.to_vec()) }
            fn visit_byte_buf<E: serde::de::Error>(self, bytes: Vec<u8>) -> std::result::Result<Self::Value, E> { Ok(bytes) }
            fn visit_seq<A: serde::de::SeqAccess<'de>>(self, mut seq: A) -> std::result::Result<Self::Value, A::Error> {
                let mut bytes = Vec::new();
                while let Some(byte) = seq.next_element()? { bytes.push(byte); }
                Ok(bytes)
            }
        }
        let bytes = deserializer.deserialize_byte_buf(Bytes)?;
        DatabaseConfig::decode(bytes.as_slice()).map(Self).map_err(serde::de::Error::custom)
    }
}

fn is_first_format(floor: &u32) -> bool { *floor == 0 }

fn is_zero(micros: &u64) -> bool { *micros == 0 }

fn is_first_depth(depth: &u32) -> bool { *depth == 0 }

/// The deepest fork chain a database may sit at the end of (SPEC r4 §8 limit 18): a fork past it is refused.
pub const MAX_FORK_DEPTH: u32 = 8;

/// A fork ancestor, the position through which this incarnation's history is the ancestor's, and the position of the
/// last of its erasure notices this incarnation's fold has applied.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Ancestor {
    pub incarnation: [u8; 16],
    pub forked_at: u64,
    pub applied: u64,
    /// Where the cursor started, at the fork from this ancestor's line: a fork at a cut below its root rewinds every
    /// inherited cursor here, since the erases its holder wrote for notices after it may be above the cut.
    #[serde(default)]
    pub start: u64,
}

/// The successor of a lost ancestor, and the position of the last of its erasure notices this incarnation's fold has
/// applied.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SuccessorCursor {
    pub incarnation: [u8; 16],
    pub applied: u64,
}

/// A fork at a cut below its basis root: the events of every file the catalog admitted at or before `at`, the root's
/// position, are visible only at or below `system_time`, the cut's, which `position` names in the parent's log.
/// A file the incarnation admitted later is its own and uncapped; its compaction applies the cap while reading the
/// capped inputs, so an output is never capped.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ForkCap {
    pub at: u64,
    pub position: u64,
    pub system_time: Timestamp,
}

/// The most history a database may keep versions for in its current files.
pub const MAX_HISTORY_WINDOW: Duration = Duration::from_secs(35 * 24 * 60 * 60);

/// The history window of a database whose log sets none (O7).
pub const DEFAULT_HISTORY_WINDOW: Duration = Duration::from_secs(7 * 24 * 60 * 60);

/// The name-bearing part of [`FoldMeta`]: table definitions, attached databases and their configurations, and pin names.
/// A catalog keeps it in its schema page, the one page that holds names; FoldMeta's own encoding skips it.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct NamedMeta {
    #[serde(default, with = "entries", skip_serializing_if = "Map::is_empty")]
    definitions: Map<TableRef, Arc<Vec<Defined>>>,
    #[serde(default, with = "entries", skip_serializing_if = "Map::is_empty")]
    attached: Map<String, AttachedConfig>,
    #[serde(default, with = "entries", skip_serializing_if = "Map::is_empty")]
    pins: Map<String, HeldPin>,
    #[serde(default, with = "entries", skip_serializing_if = "Map::is_empty")]
    kept_names: Map<[u8; 16], String>,
}

impl NamedMeta {
    pub fn is_empty(&self) -> bool {
        self.definitions.is_empty() && self.attached.is_empty() && self.pins.is_empty() && self.kept_names.is_empty()
    }
}

/// The bounded non-row state a holder folds alongside its rows: table definitions, custody, store-writer tenure,
/// scoped holds and lineage.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct FoldMeta {
    head: Cut,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    lineage: Option<ForkLineage>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    store_history_floor: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    last_store_reading: Option<Timestamp>,
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub(crate) store_writer_fences: Map<u64, StoreWriterState>,
    #[serde(skip)]
    definitions: Map<TableRef, Arc<Vec<Defined>>>,
    #[serde(default, with = "entries", skip_serializing_if = "Map::is_empty")]
    custody: Map<CustodyGroupId, Arc<custody::CustodyGroup>>,
    #[serde(default, with = "entries", skip_serializing_if = "Map::is_empty")]
    custody_transfers: Map<[u8; 16], custody_transfer::Forward>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    inherited_custody: Option<NativeCheckpointCustody>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    latest_custody_revocation: Option<Basis>,
    #[serde(default, skip_serializing_if = "imbl::OrdSet::is_empty")]
    used_custody_placements: imbl::OrdSet<CustodyPlacementId>,
    #[serde(default, with = "entries", skip_serializing_if = "Map::is_empty")]
    scoped_holds: Map<([u8; 32], [u8; 16]), HeldScope>,
    #[serde(default, with = "entries", skip_serializing_if = "Map::is_empty")]
    store_holds: Map<[u8; 16], StoreHeld>,
    /// The secondary databases attached to this one, restored with the root that records them.
    #[serde(skip)]
    attached: Map<String, AttachedConfig>,
    /// The highest writer format floor the log has raised; a reader that supports less refuses the root.
    /// Zero, the first format, is the floor of a log that never raised one, and is not written, so it has one encoding.
    #[serde(default, skip_serializing_if = "is_first_format")]
    format_floor: u32,
    #[serde(default, with = "entries", skip_serializing_if = "Map::is_empty")]
    grants: Map<[u8; 32], grants::IssuedGrant>,
    /// How far back in system time compaction keeps superseded versions in the current files. Zero, the default, is
    /// not written, so it has one encoding.
    #[serde(default, skip_serializing_if = "is_zero")]
    history_window_micros: u64,
    /// How many forks deep this database is: zero for one created empty, its parent's plus one for a fork child.
    /// Zero is not written, so it has one encoding.
    #[serde(default, skip_serializing_if = "is_first_depth")]
    fork_depth: u32,
    /// This database is the successor its parent was declared lost to: it serves only once `lost/<parent>` names it.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    succeeds_loss: bool,
    /// This incarnation's fork ancestors, parent first, each with the last of its erasure notices applied here.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    ancestors: Vec<Ancestor>,
    /// The successors of lost ancestors, each with the last of its erasure notices applied here: an ancestor declared
    /// lost is succeeded by a fork of it, whose erases reach this incarnation as the ancestor's own would.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    successors: Vec<SuccessorCursor>,
    #[serde(default, with = "entries", skip_serializing_if = "Map::is_empty")]
    fork_pins: Map<[u8; 16], PinnedRoot>,
    /// The named holds on this database's own history, each at the system time it holds from, until it expires.
    #[serde(skip)]
    pins: Map<String, HeldPin>,
    /// The caps of the forks this incarnation descends from at a cut below their basis root, until every file they
    /// cap has been rewritten.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    fork_caps: Vec<ForkCap>,
    /// The newest in-place restores of this incarnation, oldest first, at most [`MAX_RESTORES`].
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    restores: Vec<Restore>,
    /// The name each kept restore's fork is bound to, by the fork.
    #[serde(skip)]
    kept_names: Map<[u8; 16], String>,
    /// The legal deadline of each erase whose deadline the head has not passed, by position.
    #[serde(default, with = "entries", skip_serializing_if = "Map::is_empty")]
    erase_by: Map<u64, Timestamp>,
    /// The newest erase dropped from `erase_by` once the head passed its deadline.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    erasures_closed_through: Option<u64>,
    /// The newest keeper-witnessed lower bound on now the log has folded: what a pin's expiry is judged against,
    /// rather than any node's clock. Absent until a witness folds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    witnessed_lo: Option<Timestamp>,
    changed_catalog: Option<Basis>,
    #[serde(skip)]
    limits: FoldMetaLimits,
}

impl FoldMeta {
    pub fn new(incarnation: [u8; 16]) -> Self {
        Self {
            head: Cut { basis: Basis::new(incarnation, 0), system_time: Timestamp::MIN },
            lineage: None, store_history_floor: None, last_store_reading: None, store_writer_fences: Map::new(),
            definitions: Map::new(), custody: Map::new(), custody_transfers: Map::new(), inherited_custody: None,
            latest_custody_revocation: None, used_custody_placements: imbl::OrdSet::new(), scoped_holds: Map::new(), store_holds: Map::new(),
            attached: Map::new(), format_floor: 0, grants: Map::new(), history_window_micros: 0, fork_depth: 0, succeeds_loss: false, ancestors: Vec::new(), successors: Vec::new(), fork_pins: Map::new(), pins: Map::new(), fork_caps: Vec::new(), restores: Vec::new(), kept_names: Map::new(), erase_by: Map::new(), erasures_closed_through: None, witnessed_lo: None, changed_catalog: None,
            limits: FoldMetaLimits::default(),
        }
    }

    pub fn with_limits(mut self, limits: FoldMetaLimits) -> Self {
        self.limits = limits;
        self
    }

    pub fn with_lineage(mut self, lineage: Lineage) -> Self {
        self.lineage = Some(lineage.into());
        self
    }

    pub fn limits(&self) -> FoldMetaLimits { self.limits }
    pub fn named(&self) -> NamedMeta {
        NamedMeta {
            definitions: self.definitions.clone(), attached: self.attached.clone(), pins: self.pins.clone(),
            kept_names: self.kept_names.clone(),
        }
    }
    pub fn with_named(mut self, named: NamedMeta) -> Self {
        let NamedMeta { definitions, attached, pins, kept_names } = named;
        self.definitions = definitions;
        self.attached = attached;
        self.pins = pins;
        self.kept_names = kept_names;
        self
    }
    pub fn head(&self) -> Cut { self.head }

    /// The newest keeper-witnessed lower bound on now this fold holds.
    pub fn witnessed_lo(&self) -> Option<Timestamp> { self.witnessed_lo }
    pub fn lineage(&self) -> Option<Lineage> { self.lineage.map(Into::into) }
    pub fn changed_catalog(&self) -> Option<Basis> { self.changed_catalog }

    pub fn format_floor(&self) -> u32 { self.format_floor }

    pub fn history_window(&self) -> Duration { Duration::from_micros(self.history_window_micros) }

    /// How many forks deep this database is; a fork of it is one deeper.
    pub fn fork_depth(&self) -> u32 { self.fork_depth }

    /// The parent this database succeeds as a declared loss, if it is a loss successor.
    pub fn succeeds_loss(&self) -> Option<[u8; 16]> {
        self.succeeds_loss.then(|| self.ancestors.first().map(|parent| parent.incarnation)).flatten()
    }

    /// This fork child's fold, marked as the successor of its parent's declared loss.
    pub fn succeeding_loss(mut self) -> Self {
        self.succeeds_loss = true;
        self
    }

    /// The window the history floor trails each announced root by: the folded one, or [`DEFAULT_HISTORY_WINDOW`] while
    /// none is set.
    pub fn readable_window(&self) -> Duration {
        match self.history_window_micros { 0 => DEFAULT_HISTORY_WINDOW, _ => self.history_window() }
    }

    /// A fork child's ancestors: `parent`, whose erasure notices after `from` it has yet to apply, then the parent's own.
    /// A fork at its root, `from == at`, keeps the parent's cursors: the child's copy holds every erase the parent had
    /// applied by `at`. A fork at a cut below it rewinds each to where it started, since the cap may hide the erase the
    /// parent wrote for a notice; applying a notice again is idempotent.
    pub fn with_ancestors(mut self, parent: [u8; 16], at: u64, from: u64, parent_meta: &FoldMeta) -> Self {
        let rewind = from < at;
        self.ancestors = std::iter::once(Ancestor { incarnation: parent, forked_at: at, applied: from, start: from })
            .chain(parent_meta.ancestors.iter().map(|ancestor| match rewind {
                true => Ancestor { applied: ancestor.start, ..*ancestor },
                false => *ancestor,
            }))
            .collect();
        self.successors = parent_meta.successors.iter()
            .map(|cursor| SuccessorCursor { applied: if rewind { 0 } else { cursor.applied }, ..*cursor })
            .collect();
        self
    }

    pub fn ancestors(&self) -> &[Ancestor] { &self.ancestors }

    pub fn successors(&self) -> &[SuccessorCursor] { &self.successors }

    /// The last of `successor`'s erasure notices this fold applied; zero for one it has applied none of.
    pub fn successor_applied(&self, successor: [u8; 16]) -> u64 {
        self.successors.iter().find(|cursor| cursor.incarnation == successor).map_or(0, |cursor| cursor.applied)
    }

    pub fn fork_caps(&self) -> &[ForkCap] { &self.fork_caps }

    /// The system time above which the events of a file the catalog admitted at `admitted` are invisible here: the
    /// lowest cap of a fork whose basis root holds the file. `None` for a file of this incarnation's own.
    pub fn inherited_cap(&self, admitted: Pos) -> Option<Timestamp> {
        self.fork_caps.iter().filter(|cap| admitted.0 <= cap.at).map(|cap| cap.system_time).min()
    }

    /// This fold once no file a cap at or below `at` names remains: each such cap is dropped.
    pub fn materialized_through(&self, at: u64) -> Self {
        let mut next = self.clone();
        next.fork_caps.retain(|cap| cap.at > at);
        next
    }

    /// Raises the format floor to `version`; a floor never falls, so a lower `version` leaves it where it is.
    pub fn raise_format_floor(&self, version: u32) -> Self {
        let mut next = self.clone();
        next.format_floor = self.format_floor.max(version);
        next
    }

    /// The secondary databases attached to this one, by name.
    pub fn attached_databases(&self) -> impl Iterator<Item = (&str, &DatabaseConfig)> {
        self.attached.iter().map(|(name, config)| (name.as_str(), &config.0))
    }

    pub fn advance(&self, cut: Cut) -> Result<Self> {
        self.require_incarnation(cut.basis)?;
        if cut.basis <= self.head.basis || cut.system_time < self.head.system_time {
            return Err(Anomaly::fault("rtdb/transaction-order", "The applied transaction cut must advance position and system time"));
        }
        let mut next = self.clone();
        next.head = cut;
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

    /// Applies one resolved effect at the head above the image's history floor `floor`
    /// ([`crate::catalog::FoldImage::read_floor`]), which a full definition history may evict below.
    /// The leader's resolve and every replica's apply pass the floor of the head they apply over, so they evict alike.
    /// `addresses` keys the rows the effect names, over the catalog of the write that carries it.
    pub fn apply_above(&self, effect: FoldMetaEffect, floor: Timestamp, addresses: &Addresses<'_>) -> Result<Self> {
        let mut next = self.clone();
        next.apply_effect(effect, floor, Some(addresses))?;
        next.require_limits()?;
        Ok(next)
    }

    fn apply_effect(&mut self, effect: FoldMetaEffect, floor: Timestamp, addresses: Option<&Addresses<'_>>) -> Result<()> {
        let addressed = || addresses.ok_or_else(|| Anomaly::fault("rtdb.fold/unaddressed-effect", "A control record names a row"));
        match effect {
            FoldMetaEffect::Define { table, definition } => {
                let limit = self.limits.definitions_per_table;
                let history = Arc::make_mut(self.definitions.entry(table.clone()).or_default());
                if history.len() >= limit {
                    evict_superseded(history, floor);
                }
                if history.len() >= limit {
                    return Err(Anomaly::new(AnomalyCategory::Busy, "rtdb/definition-history-full",
                        "Every definition the table's history holds can still be read at or after its history floor")
                        .with_context("table", table.to_string().into()));
                }
                history.push(Defined {
                    basis: self.head.basis, system_time: Some(self.head.system_time), definition, carried: Carried::default(),
                });
                self.changed_catalog = Some(self.head.basis);
            }
            FoldMetaEffect::CreateCustodyGroup { group } => self.create_custody_group(group)?,
            FoldMetaEffect::RevokeCustodyGroup { group } => self.revoke_custody_group(group)?,
            FoldMetaEffect::ReserveCustodyPlacement { group, reservation } => {
                self.reserve_custody_placement(group, reservation.address(addressed()?)?)?;
            }
            FoldMetaEffect::ActivateCustodyOccurrence { group, occurrence } => {
                self.activate_custody_occurrence(group, occurrence.address(addressed()?)?, None)?;
            }
            FoldMetaEffect::ActivateDerivedCustodyOccurrence { group, occurrence, reservation } => {
                self.activate_custody_occurrence(group, occurrence.address(addressed()?)?, Some(reservation))?;
            }
            FoldMetaEffect::CustodyRelease(release) => self.apply_custody_release(release)?,
            FoldMetaEffect::NativeCustodyTransfer { custody, destination } => self.apply_native_custody_transfer(custody, destination)?,
            FoldMetaEffect::ScopedHold { command, observed_at, floor } => self.apply_scoped_hold(command, observed_at, floor, addressed()?)?,
            FoldMetaEffect::NativeDependentCustody(order) => self.apply_native_dependent_custody(order)?,
            FoldMetaEffect::StoreWriterFence { incarnation, fence } => self.apply_store_writer_fence(incarnation, fence)?,
            FoldMetaEffect::StoreWriterHandoff { incarnation, handoff } => self.apply_store_writer_handoff(incarnation, handoff)?,
            FoldMetaEffect::ClaimStoreWriter { incarnation, fence, attempt } => self.apply_store_writer_claim(incarnation, fence, attempt)?,
            FoldMetaEffect::ReclaimStoreHistory { keep_from } => self.raise_store_history_floor(keep_from),
            FoldMetaEffect::AttachDatabase { name, config } => {
                if self.attached.contains_key(&name) {
                    return Err(Anomaly::new(AnomalyCategory::Conflict, "xtdb/db-exists", "Database already exists")
                        .with_context("db-name", name.into()));
                }
                self.attached.insert(name, config);
            }
            FoldMetaEffect::DetachDatabase { name } => {
                if self.attached.remove(&name).is_none() {
                    return Err(Anomaly::new(AnomalyCategory::NotFound, "xtdb/no-such-db", "Database does not exist")
                        .with_context("db-name", name.into()));
                }
            }
            FoldMetaEffect::GrantIssued { ledger, key, digest } => self.issue_grant(ledger, key, digest)?,
            FoldMetaEffect::GrantSettled { digest } => self.settle_grant(&digest),
            FoldMetaEffect::SetHistoryWindow { micros } => {
                if Duration::from_micros(micros) > MAX_HISTORY_WINDOW {
                    return Err(Anomaly::incorrect("rtdb.multi/history-window", "A database's history window is at most 35 days"));
                }
                self.history_window_micros = micros;
            }
            FoldMetaEffect::NoticeApplied { ancestor, position, erase_by } => {
                if let Some(entry) = self.ancestors.iter_mut().find(|entry| entry.incarnation == ancestor) {
                    entry.applied = entry.applied.max(position);
                } else if let Some(cursor) = self.successors.iter_mut().find(|cursor| cursor.incarnation == ancestor) {
                    cursor.applied = cursor.applied.max(position);
                } else if self.ancestors.is_empty() {
                    return Err(Anomaly::incorrect("rtdb.multi/notice-ancestor", "An erasure notice names no ancestor of this incarnation"));
                } else {
                    // The holder applies a non-ancestor's notice only for the successor of a lost ancestor.
                    self.successors.push(SuccessorCursor { incarnation: ancestor, applied: position });
                }
                self.adopt_erase_by(erase_by);
            }
            FoldMetaEffect::ForkPinned { child, pin } => self.pin_fork(child, pin)?,
            FoldMetaEffect::ForkReleased { child } => self.release_fork(&child),
            FoldMetaEffect::RetainStoreHold { held, lower } => self.retain_store_hold(held, lower),
            FoldMetaEffect::ReleaseStoreHold { id, lower } => self.release_store_hold(&id, lower),
            FoldMetaEffect::ExpireStoreHolds { lower } => self.expire_store_holds(lower),
            FoldMetaEffect::ForkMaterialized { at } => self.fork_caps.retain(|cap| cap.at > at),
            FoldMetaEffect::Pin { name, time, expires, at, after } => self.apply_pin(name, HeldPin { time, expires, at, after })?,
            FoldMetaEffect::ReleasePin { name } => self.release_pin(&name),
            FoldMetaEffect::Witnessed { lo } => {
                self.witnessed_lo = Some(self.witnessed_lo.map_or(lo, |folded| folded.max(lo)));
                self.expire_pins();
            }
        }
        Ok(())
    }

    fn require_limits(&self) -> Result<()> {
        let limits = &self.limits;
        let full = [
            ("tables", self.definitions.len() > limits.tables),
            ("custody-groups", self.custody.len() > limits.custody_groups),
            ("custody-placements", self.used_custody_placements.len() > limits.custody_placements),
            ("custody-releases", self.custody.values().any(|group| group.releases.len() > limits.custody_releases_per_group)),
            ("custody-transfers", self.custody_transfers.len() > limits.custody_transfers),
            ("scoped-holds", self.scoped_holds.len() > limits.scoped_holds),
            ("store-holds", self.store_holds.len() > limits.store_holds),
            ("store-writer-transitions", self.store_writer_fences.len() > limits.store_writer_transitions),
            ("attached-databases", self.attached.len() > limits.attached_databases),
            ("issued-grants", self.grants.len() > limits.issued_grants),
            ("fork-pins", self.fork_pins.len() > limits.fork_pins),
            ("pins", self.pins.len() > limits.pins),
        ];
        match full.into_iter().find(|(_, full)| *full) {
            Some((map, _)) => Err(Anomaly::new(AnomalyCategory::Busy, "rtdb/fold-meta-full", format!("The database's {map} budget is full"))
                .with_context("map", map.into())),
            None => Ok(()),
        }
    }

    pub(crate) fn require_incarnation(&self, basis: Basis) -> Result<()> {
        if basis.incarnation() != self.head.basis.incarnation() {
            return Err(Anomaly::incorrect("rtdb/foreign-basis", "The basis belongs to another database incarnation"));
        }
        Ok(())
    }

    /// Checks that `basis` names an applied position of this incarnation; batch times live in `rtdb$batches`.
    pub fn require_applied(&self, basis: Basis) -> Result<()> {
        self.require_incarnation(basis)?;
        if basis > self.head.basis {
            return Err(Anomaly::new(AnomalyCategory::NotFound, "rtdb/unknown-basis", "The database has no transaction at this basis")
                .with_kind(AnomalyKind::UnknownBasis));
        }
        Ok(())
    }

    pub fn last_store_reading(&self) -> Option<Timestamp> { self.last_store_reading }

    pub fn record_store_reading(&self, reading: Timestamp) -> Result<Self> {
        if self.last_store_reading.is_some_and(|last| reading < last) {
            return Err(Anomaly::fault("rtdb.tx/system-time", "An ordered Store reading regressed"));
        }
        let mut next = self.clone();
        next.last_store_reading = Some(reading);
        Ok(next)
    }

    pub fn has_store_writer_fence(&self) -> bool { !self.store_writer_fences.is_empty() }

    pub fn has_store_writer_generations(&self) -> bool {
        self.store_writer_fences.values().any(|state| state.claim.is_some())
    }

    pub fn definition(&self, table: &TableRef, basis: Basis) -> Option<&BranchTable> {
        self.definitions.get(table)?.iter().rev().find(|defined| defined.basis <= basis).map(|defined| &defined.definition)
    }

    /// The definition of `table` current at system time `time`: the newest set by a transaction at or before it.
    /// An as-of read resolves its tables' definitions here at its cut's system time.
    pub fn definition_at(&self, table: &TableRef, time: Timestamp) -> Option<&BranchTable> {
        self.definitions.get(table)?.iter().rev().find(|defined| defined.set_by(time)).map(|defined| &defined.definition)
    }

    /// The tables live at system time `time`, with their definitions then.
    pub fn tables_at(&self, time: Timestamp) -> impl Iterator<Item = (&TableRef, &BranchTable)> {
        self.definitions.keys().filter_map(move |table| {
            let definition = self.definition_at(table, time)?;
            (!definition.dropped).then_some((table, definition))
        })
    }

    /// The live definition of `table` at the head.
    pub fn table(&self, table: &TableRef) -> Option<&BranchTable> {
        self.definition(table, self.head.basis).filter(|definition| !definition.dropped)
    }

    /// Whether the live definition of `table` at the head declares an index an accelerator answers from: an ordered
    /// index, or a ranked one (search, spatial or vector).
    pub fn declares_accelerators(&self, table: &TableRef) -> bool {
        self.table(table).is_some_and(|definition| !definition.indexes.is_empty() || !definition.ranked_indexes.is_empty())
    }

    /// The basis since which `index` has been declared unchanged on `table`, as of `at`.
    pub fn index_version(&self, table: &TableRef, index: &IndexDefinition, at: Basis) -> Option<Basis> {
        let mut since = None;
        for (offset, defined) in self.definitions.get(table)?.iter().enumerate().rev().skip_while(|(_, defined)| defined.basis > at) {
            if defined.definition.dropped || defined.definition.indexes.get(&index.name) != Some(index) { break; }
            since = Some(match offset {
                0 => defined.carried.index_since.get(&index.name).copied().unwrap_or(defined.basis),
                _ => defined.basis,
            });
        }
        since
    }

    /// The basis of the newest definition of `table`, if any.
    pub fn defined_at(&self, table: &TableRef) -> Option<Basis> {
        self.definitions.get(table)?.last().map(|defined| defined.basis)
    }

    /// Admits the column types a Classic write puts into a table at the head.
    pub fn require_declared_columns(&self, table: &TableRef, types: &StructFields<LogicalType>) -> Result<()> {
        match self.table(table) {
            Some(definition) => definition.schema.admit_types(types),
            None => Ok(()),
        }
    }

    pub fn tables(&self, basis: Basis) -> impl Iterator<Item = (&TableRef, &BranchTable)> {
        self.definitions.keys().filter_map(move |table| {
            let definition = self.definition(table, basis)?;
            (!definition.dropped).then_some((table, definition))
        })
    }

    pub fn count_constraints(&self, basis: Basis) -> impl Iterator<Item = (&TableRef, &str, &CountRange)> {
        self.tables(basis).flat_map(|(table, definition)| {
            definition.constraints.iter().map(move |(name, range)| (table, name.as_str(), range))
        })
    }

    pub fn grouped_constraints(&self, basis: Basis) -> impl Iterator<Item = (&TableRef, &str, &GroupedCount)> {
        self.tables(basis).flat_map(|(table, definition)| {
            definition.grouped_constraints.iter().map(move |(name, rule)| (table, name.as_str(), rule))
        })
    }

    /// Retained definitions also carry visibility rules for historical reads.
    pub fn has_visibility_history(&self) -> bool {
        self.definitions.values().any(|history| history.iter().any(|defined| defined.definition.visibility.is_some()))
    }
}

/// Evicts the oldest definitions of `history` that no read at or after `floor` resolves to: those whose successor was
/// set at or before it. The newest at or before the floor stays, as the one in force there.
fn evict_superseded(history: &mut Vec<Defined>, floor: Timestamp) {
    let evicted = history.windows(2).take_while(|pair| Defined::superseded_by(&pair[1], floor)).count();
    if evicted == 0 { return; }
    for offset in 0..evicted {
        let (older, newer) = history.split_at_mut(offset + 1);
        older[offset].carry_into(&mut newer[0]);
    }
    history.drain(..evicted);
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

#[cfg(test)]
mod tests {
    use super::*;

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
        assert_eq!(meta.tables(meta.head().basis).count(), 1);
        assert!(meta.apply(define("a")).is_ok(), "a further definition of a known table takes no table slot");
        Ok(())
    }

    #[test]
    fn a_secondary_database_is_attached_once_and_detached_by_name() -> Result<()> {
        let config = AttachedConfig(DatabaseConfig::default());
        let attach = |name: &str| FoldMetaEffect::AttachDatabase { name: name.into(), config: config.clone() };
        let detach = |name: &str| FoldMetaEffect::DetachDatabase { name: name.into() };
        let meta = FoldMeta::new([1; 16]).advance(cut(1))?.apply(attach("secondary"))?;
        assert_eq!(meta.attached_databases().map(|(name, _)| name).collect::<Vec<_>>(), ["secondary"]);
        let duplicate = meta.apply(attach("secondary")).unwrap_err();
        assert_eq!(duplicate.code, "xtdb/db-exists");
        assert_eq!(duplicate.context["db-name"], "secondary");
        let detached = meta.apply(detach("secondary"))?;
        assert_eq!(detached.attached_databases().count(), 0);
        let missing = detached.apply(detach("secondary")).unwrap_err();
        assert_eq!(missing.code, "xtdb/no-such-db");
        assert_eq!(missing.context["db-name"], "secondary");
        assert!(detached.apply(attach("secondary")).is_ok(), "a detached name can be attached again");
        Ok(())
    }

    #[test]
    fn the_history_window_is_set_up_to_35_days() -> Result<()> {
        let meta = FoldMeta::new([1; 16]);
        assert_eq!(meta.history_window(), Duration::ZERO);
        let most = u64::try_from(MAX_HISTORY_WINDOW.as_micros()).unwrap();
        let set = meta.apply(FoldMetaEffect::SetHistoryWindow { micros: most })?;
        assert_eq!(set.history_window(), MAX_HISTORY_WINDOW);
        assert_eq!(set.apply(FoldMetaEffect::SetHistoryWindow { micros: 0 })?.history_window(), Duration::ZERO, "a window can shrink");
        assert_eq!(set.apply(FoldMetaEffect::SetHistoryWindow { micros: most + 1 }).unwrap_err().code, "rtdb.multi/history-window");
        Ok(())
    }

    #[test]
    fn the_format_floor_only_rises() {
        let meta = FoldMeta::new([1; 16]);
        assert_eq!(meta.format_floor(), 0);
        let raised = meta.raise_format_floor(3);
        assert_eq!(raised.raise_format_floor(2).format_floor(), 3);
        assert_eq!(raised.raise_format_floor(4).format_floor(), 4);
        assert_eq!(meta.raise_format_floor(0).format_floor(), 0);
    }

    #[test]
    fn definitions_are_read_as_of_their_basis() -> Result<()> {
        let table = TableRef::new("public", "docs");
        let meta = FoldMeta::new([1; 16]).advance(cut(1))?
            .apply(FoldMetaEffect::Define { table: table.clone(), definition: BranchTable::default() })?
            .advance(cut(2))?
            .apply(FoldMetaEffect::Define { table: table.clone(), definition: BranchTable { dropped: true, ..BranchTable::default() } })?;
        assert!(meta.definition(&table, cut(1).basis).is_some_and(|definition| !definition.dropped));
        assert!(meta.table(&table).is_none());
        assert_eq!(meta.tables(cut(1).basis).count(), 1);
        assert!(meta.require_applied(cut(3).basis).is_err());
        Ok(())
    }

    fn declared(columns: &[(&str, rtdb_types::ScalarType)]) -> BranchTable {
        let fields = columns.iter().map(|(name, ty)| ((*name).to_owned(), LogicalType::Scalar(ty.clone()))).collect();
        BranchTable { schema: TableSchema::default().declare(&fields).unwrap(), ..BranchTable::default() }
    }

    fn timed(position: u64, time: i64) -> Cut {
        Cut { basis: Basis::new([1; 16], position), system_time: Timestamp(time) }
    }

    #[test]
    fn an_as_of_read_before_an_alter_resolves_the_old_definition() -> Result<()> {
        use rtdb_types::ScalarType::{I64, Utf8};
        let table = TableRef::new("public", "docs");
        let old = declared(&[("_id", I64)]);
        let altered = declared(&[("_id", I64), ("name", Utf8)]);
        let meta = FoldMeta::new([1; 16]).advance(timed(1, 100))?
            .apply(FoldMetaEffect::Define { table: table.clone(), definition: old.clone() })?
            .advance(timed(2, 300))?
            .apply(FoldMetaEffect::Define { table: table.clone(), definition: altered.clone() })?;
        assert_eq!(meta.definition_at(&table, Timestamp(99)), None);
        assert_eq!(meta.definition_at(&table, Timestamp(100)), Some(&old));
        assert_eq!(meta.definition_at(&table, Timestamp(299)), Some(&old));
        assert_eq!(meta.definition_at(&table, Timestamp(300)), Some(&altered));
        assert_eq!(meta.tables_at(Timestamp(200)).map(|(_, definition)| definition.schema.columns()).collect::<Vec<_>>(), [old.schema.columns()]);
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
        assert_eq!(meta.definition_at(&table, Timestamp(150)).map(|definition| definition.generation), Some(1));
        assert_eq!(meta.table(&table).map(|definition| definition.generation), Some(2));
        Ok(())
    }

    fn define_at(meta: &FoldMeta, table: &TableRef, position: u64, definition: BranchTable, floor: Timestamp) -> Result<FoldMeta> {
        let (catalog, key) = (crate::TableCatalog::default(), rtdb_types::LineageKeys::for_tests());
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
        assert_eq!(meta.definition_at(&table, Timestamp(2990)).map(|definition| definition.generation), Some(299));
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
        assert_eq!(meta.definition_at(&table, floor).map(|definition| definition.generation), Some(1));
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
        assert_eq!(meta.definition_at(&table, Timestamp(25)).and_then(|definition| definition.ttl_micros), Some(2));
        assert_eq!(meta.definition_at(&table, Timestamp(40)).and_then(|definition| definition.ttl_micros), Some(4));
        assert_eq!(meta.index_version(&table, &index, meta.head().basis), Some(timed(1, 10).basis),
            "the index's version reaches back through the evicted definition");
        let mut bytes = Vec::new();
        ciborium::into_writer(&meta.definitions[&table][0], &mut bytes).unwrap();
        assert_eq!(ciborium::from_reader::<Defined, _>(bytes.as_slice()).unwrap(), meta.definitions[&table][0], "the carried run survives a root");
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
        assert_eq!(meta.custody_group_at(early, Timestamp(200)), Some(CustodyGroupAt::Live));
        assert_eq!(meta.custody_group_at(early, Timestamp(300)), Some(CustodyGroupAt::Revoked(timed(2, 300).basis)));
        assert_eq!(meta.custody_group_at(late, Timestamp(200)), None);
        assert!(meta.has_custody_groups_at_time(Timestamp(200)));
        assert!(!meta.has_custody_groups_at_time(Timestamp(99)));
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
        let (catalog, key) = (crate::TableCatalog::default().with_entries_for([docs.clone()])?, rtdb_types::LineageKeys::for_tests());
        let addresses = Addresses::new(&catalog, &key);
        let hold = hold_request(docs.clone(), EntityId::Integer(1));
        let retain = FoldMetaEffect::ScopedHold { command: ScopedHoldCommand::Retain(hold), observed_at: Timestamp(10), floor: Timestamp(5) };
        let meta = FoldMeta::new([1; 16]).advance(cut(1))?.apply_above(retain, Timestamp::MIN, &addresses)?;
        assert_eq!(meta.oldest_scoped_hold_floor(), Some(Timestamp(5)), "the horizon stays at or below the hold's floor");
        assert_eq!(meta.scoped_hold([1; 16], [2; 32]).map(|hold| hold.publication), Some(PublicationAddress {
            table: catalog.entry(&docs).unwrap().oid, iid: key.table(&docs).of(&EntityId::Integer(1)),
        }), "the hold names its publication by oid and keyed iid");
        let release = FoldMetaEffect::ScopedHold {
            command: ScopedHoldCommand::Release { id: [1; 16], owner: [2; 32] }, observed_at: Timestamp(20), floor: Timestamp(50),
        };
        assert_eq!(meta.apply(release)?.oldest_scoped_hold_floor(), None);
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
        let catalog = crate::TableCatalog::default().with_entries_for([secrets.clone(), publications.clone()])?;
        let key = rtdb_types::LineageKeys::for_tests();
        let addresses = Addresses::new(&catalog, &key);
        let group = [5; 16];
        let meta = FoldMeta::new([1; 16]).advance(cut(1))?
            .apply(FoldMetaEffect::CreateCustodyGroup { group })?
            .apply_above(FoldMetaEffect::ActivateCustodyOccurrence { group, occurrence: PlacedOccurrence {
                placement_id: [4; 16], target: CustodyTarget { table: secrets.clone(), id: secret.clone(), valid: rtdb_types::Interval::ALL },
                written: Basis::new([1; 16], 1), receipt_key: Vec::new(), ordinal: 0, carrier_sha256: [1; 32], envelope_sha256: [2; 32],
                reservation: None, link_sha256: None,
            } }, Timestamp::MIN, &addresses)?
            .apply_above(FoldMetaEffect::ScopedHold {
                command: ScopedHoldCommand::Retain(hold_request(publications.clone(), publication.clone())),
                observed_at: Timestamp(1), floor: Timestamp::MIN,
            }, Timestamp::MIN, &addresses)?;
        assert!(meta.has_custody_address(&secrets, &secret, &addresses), "the folded target still matches the row it names");
        assert!(meta.has_custody_relation(&secrets, &addresses));
        assert!(!meta.has_custody_relation(&publications, &addresses));
        let mut encoded = Vec::new();
        ciborium::into_writer(&meta, &mut encoded).unwrap();
        let holds = |needle: &str| encoded.windows(needle.len()).any(|window| window == needle.as_bytes());
        for needle in ["patient-4711-record", "release-2026-ward-b", "patient_secrets", "press_releases"] {
            assert!(!holds(needle), "the encoded fold metadata holds {needle}");
        }
        Ok(())
    }
}
