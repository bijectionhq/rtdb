use rtdb_value::scope::ScopeTagColumn;

use std::{collections::{BTreeMap, BTreeSet}, sync::Arc, time::Duration};

/// Persistent ordered map: cloning is O(1) and an insert through a shared clone copies only the path to the changed
/// leaf. Internal to this module; no signature exposes it.
pub(crate) type Map<K, V> = imbl::OrdMap<K, V>;

use {
    rtdb_value::{error::{Anomaly, AnomalyCategory, Result}, id::{Iid, TableRef}, ordered::StructFields, order_time::OrderTime, timestamp::Timestamp, value::Value, coord::Version, coord::Cut as Basis},
    rtdb_catalog::publish::ForkEdge, rtdb_value::coord::EraseBy, rtdb_keys::names::LineageId,
};
use rtdb_fold_core::ancestry::Ancestor;
use serde::{Deserialize, Serialize};
use rtdb_catalog::ForkCap;
use rtdb_history::lineage::fork_pins::PinnedRoot;

use super::{fold_meta_step, key_bounds};
use crate::side_index_stage::SideIndexStage;
use crate::history::{
    Absence, Addresses, DbHead, DefinitionLine, Definitions, Erasure, Head, HostRegisters, IndexHead, Lineage, Restore,
    RestoreCoverage, Retention, TableSchema, goes_on, keeps_group_counts,
};
use crate::census::LiveRows;
use rtdb_history::admission::{AdmittedSchemas, SchemaAdmitted, SchemaInventory};
use crate::scoped_hold::{HoldFloor, ScopedHold, ScopedHoldCommand};
#[cfg(test)]
use crate::scoped_hold::{ExpiresAt, HoldRequest, PublicationAddress, PublicationRow, WrittenAt};
use rtdb_value::coord::TimedCut as Cut;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct IndexDefinition {
    pub name: String,
    pub column: String,
    pub additional_columns: Vec<String>,
}

impl IndexDefinition {
    pub fn columns(&self) -> impl Iterator<Item = &str> {
        std::iter::once(self.column.as_str()).chain(self.additional_columns.iter().map(String::as_str))
    }

    pub fn is_compound(&self) -> bool { !self.additional_columns.is_empty() }

    /// Native byte ranges cannot delimit tuples or a declared non-byte ordered family.
    pub fn uses_byte_keys(&self, schema: &TableSchema) -> bool {
        use rtdb_format::ordered_index_key::{Family, family};

        if self.is_compound() { return false; }
        let TableSchema::Declared(declared) = schema else { return true; };
        matches!(declared.parts().1.get(&self.column).and_then(family), None | Some(Family::Binary | Family::Text))
    }

    pub fn declaration(&self, table: &TableRef, generation: u64) -> rtdb_format::derived::IndexDeclaration {
        rtdb_format::derived::IndexDeclaration {
            table: table.clone(),
            name: self.name.clone(),
            kind: rtdb_format::ordered_index_key::ORDERED_KIND,
            columns: self.columns().map(str::to_owned).collect(),
            partition_columns: Vec::new(),
            generation,
            spec: vec![1],
        }
    }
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
    pub fn unbounded(&self) -> bool {
        fold_meta_step::count_range_unbounded(self.lower.is_some(), self.upper.is_some())
    }

    pub fn check(&self, index: &IndexDefinition, schema: &TableSchema) -> Result<()> {
        let lower_gt_upper = self.lower.as_ref().zip(self.upper.as_ref()).is_some_and(|(lower, upper)| lower > upper);
        let unbounded = self.unbounded();
        let uses_bytes = !unbounded && !index.is_compound() && index.uses_byte_keys(schema);
        match fold_meta_step::count_range_check_verdict(lower_gt_upper, unbounded, index.is_compound(), uses_bytes) {
            fold_meta_step::CountRangeVerdict::Ok => Ok(()),
            fold_meta_step::CountRangeVerdict::InvalidBounds => {
                Err(Anomaly::from_code(crate::errors::INVALID_RANGE, "Index lower bound exceeds its upper bound"))
            }
            fold_meta_step::CountRangeVerdict::CompoundRange => {
                Err(Anomaly::from_code(crate::errors::COMPOUND_INDEX_RANGE, "A compound index count needs an unbounded range"))
            }
            fold_meta_step::CountRangeVerdict::NonByteIndex => {
                Err(Anomaly::from_code(crate::errors::INVALID_RANGE, "Byte bounds require a binary or text index"))
            }
        }
    }

    /// Whether a visible row's cells count towards this range of `index`.
    pub fn counts(&self, index: &IndexDefinition, cells: &StructFields<Value>) -> bool {
        if self.unbounded() {
            return index.columns().all(|column| {
                key_bounds::present(cells.get(column).map(|value| matches!(value, Value::Null | Value::Undefined)))
            });
        }
        key_bounds::lies_between(cells.get(&index.column).and_then(index_key), self.lower.as_deref(), self.upper.as_deref())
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

/// Where a row counts, as far as its cells can be read.
#[derive(Debug, PartialEq, Eq)]
pub enum Sighting<'a> {
    /// The row does not qualify, whatever the cells hold that cannot be read.
    Outside,
    In(&'a [u8]),
    /// It may count towards some group, and no cell says of which.
    Unread,
}

impl GroupedCount {
    /// As [`Self::group`] for a row whose cells in `lacks` no reader decodes. No group is guessed from what is missing.
    pub fn sighted<'a>(&self, cells: &'a StructFields<Value>, lacks: &BTreeSet<String>) -> Result<Sighting<'a>> {
        let needed = lacks.contains(rtdb_format::SystemColumn::WrittenBasis.name())
            || self.equals.keys().chain([&self.column]).any(|column| lacks.contains(column));
        let outside = needed && self.equals.iter().any(|(column, expected)|
            !lacks.contains(column) && !key_bounds::equals(binary_cell(cells.get(column)), expected));
        match fold_meta_step::sighting_decision(needed, outside) {
            fold_meta_step::SightingMode::ReadGroup => Ok(self.group(cells)?.map_or(Sighting::Outside, Sighting::In)),
            fold_meta_step::SightingMode::Outside => Ok(Sighting::Outside),
            fold_meta_step::SightingMode::Unread => Ok(Sighting::Unread),
        }
    }

    /// The group a visible row counts towards, or `None` when the row does not qualify.
    pub fn group<'a>(&self, cells: &'a StructFields<Value>) -> Result<Option<&'a [u8]>> {
        if !self.equals.iter().all(|(column, expected)| key_bounds::equals(binary_cell(cells.get(column)), expected)) {
            return Ok(None);
        }
        let invalid = || Anomaly::from_code(crate::errors::CONSTRAINT_KEY, "A qualifying row needs a binary group key of the declared width");
        key_bounds::group_part(binary_cell(cells.get(&self.column)), self.prefix_bytes).map(Some).ok_or_else(invalid)
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct BranchTable {
    pub schema: TableSchema,
    pub indexes: BTreeMap<String, IndexDefinition>,
    pub side_indexes: BTreeMap<String, rtdb_format::derived::IndexDeclaration>,
    pub staged_side_indexes: BTreeMap<String, SideIndexStage>,
    pub ttl_micros: Option<u64>,
    pub constraints: BTreeMap<String, CountRange>,
    pub grouped_constraints: BTreeMap<String, GroupedCount>,
    pub generation: u64,
    pub dropped: bool,
    pub visibility: Option<ScopeTagColumn>,
    pub single_scope_per_tx: bool,
    /// Declared erasable: the adapter's erase action may name the table.
    pub erasable: bool,
    /// Declared history readability of the table; defaults to [`HistoryAccess::Current`].
    pub history: HistoryAccess,
    /// The dependency domain each committed write of the table's rows advances (spec/writer.allium `StructuralEpochs`),
    /// fixed by the typed definition that declared the table and kept across a drop; `None` advances no domain.
    pub domain: Option<rtdb_value::domain::DomainDecl>,
    /// The rows outlive an in-place restore, and a fork is born without them. Fixed like `domain`, and said of the index
    /// tables of the table too.
    pub rewind_exempt: bool,
}

impl BranchTable {
    /// SQL declarations the writer and backfill maintain, including those hidden from query binding.
    pub fn maintained_sql_indexes(&self, time: i64) -> impl Iterator<Item = &rtdb_format::derived::IndexDeclaration> {
        self.side_indexes.values().chain(self.staged_side_indexes.values()
            .filter(move |stage| stage.lease.valid_at(time)).map(|stage| &stage.declaration))
    }
}

/// The declared history readability of a table (Pass A §2).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub enum HistoryAccess {
    #[default]
    Current,
    Archive,
}

/// The bytes of a binary cell, or `None` for an absent or non-binary cell. The one owner: read sets and fold
/// counts decide by it alike.
pub(crate) fn binary_cell(value: Option<&Value>) -> Option<&[u8]> {
    match value {
        Some(Value::Binary(bytes) | Value::FixedSizeBinary(bytes)) => Some(bytes),
        _ => None,
    }
}

/// The key bytes a binary or text cell names an entry by (`_id`, a keyed column), or `None` for any other cell.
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
    fn is_empty(&self) -> bool {
        fold_meta_step::carried_is_empty(self.index_since.is_empty(), self.count_epochs.is_empty())
    }
}

impl Defined {
    /// Where this definition stands on its table's line of definitions.
    pub(crate) fn line(&self) -> DefinitionLine {
        DefinitionLine {
            position: self.basis.position(), set: self.system_time.map(|set| set.0),
            generation: self.definition.generation, dropped: self.definition.dropped,
        }
    }

    /// Whether a read at `basis` has this definition or a later one behind it.
    pub(crate) fn reached_by(&self, basis: Basis) -> bool {
        fold_meta_step::defined_reached_by(
            self.basis.database_id() == basis.database_id(),
            self.line().reached_by(basis.position()),
        )
    }

    fn carry_indexes(&self, current: &BranchTable, carried: &mut Carried) {
        let previous = &self.definition;
        for (name, index) in &current.indexes {
            if fold_meta_step::defined_carry_index(previous.dropped, current.dropped, previous.indexes.get(name) == Some(index)) {
                let since = match self.carried.index_since.get(name) {
                    Some(&basis) => basis,
                    None => self.basis,
                };
                carried.index_since.insert(name.clone(), since);
            }
        }
    }

    fn carry_count_epochs(&self, current: &BranchTable, carried: &mut Carried) {
        let previous = &self.definition;
        for constraint in current.grouped_constraints.keys() {
            if keeps_group_counts(Some(previous), current, constraint) {
                let epoch = match self.carried.count_epochs.get(constraint) {
                    Some(&pos) => pos,
                    None => self.basis.position(),
                };
                carried.count_epochs.insert(constraint.clone(), epoch);
            }
        }
    }

    /// The runs `next` continues from this definition, which is being evicted.
    pub(crate) fn carry_into(&self, next: &mut Self) {
        let mut carried = Carried::default();
        self.carry_indexes(&next.definition, &mut carried);
        self.carry_count_epochs(&next.definition, &mut carried);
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
        match (fold_meta_step::defined_wire_kind(defined.system_time.is_some(), defined.carried.is_empty()), defined.system_time) {
            (fold_meta_step::DefinedWireKind::Carrying, Some(time)) => Self::Carrying(defined.basis, defined.definition, time, defined.carried),
            (fold_meta_step::DefinedWireKind::Timed, Some(time)) => Self::Timed(defined.basis, defined.definition, time),
            _ => Self::Untimed(defined.basis, defined.definition),
        }
    }
}

/// One cap per DbHead map (G20). Anything else that would grow with rows or batches is not held here at all.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct HeadLimits {
    pub tables: usize,
    pub definitions_per_table: usize,
    pub scoped_holds: usize,
    /// The pin register's budget per class (R45).
    pub pins: rtdb_history::history_pin::PinLimits,
    /// The most bytes of a root that the instant series may take when a decision puts samples. A fold never refuses by it.
    pub instant_series_bytes: usize,
}

impl Default for HeadLimits {
    fn default() -> Self {
        Self {
            tables: 16_384, definitions_per_table: 256, scoped_holds: 256,
            pins: rtdb_history::history_pin::DEFAULT_PIN_LIMITS,
            instant_series_bytes: rtdb_typed::instant::MAX_INSTANT_SERIES_BYTES,
        }
    }
}



/// The history window of a database whose log sets none (O7).
pub const DEFAULT_HISTORY_WINDOW: Duration = Duration::from_secs(7 * 24 * 60 * 60);

impl DbHead {
    /// The head of the database `database_id` before its first entry: every register at genesis.
    pub fn genesis(database_id: [u8; 16]) -> Self {
        Self::genesis_with_limits(database_id, HeadLimits::default())
    }

    pub(crate) fn genesis_with_limits(database_id: [u8; 16], limits: HeadLimits) -> Self {
        let cut = Cut { basis: Basis::new(database_id, 0), system_time: Timestamp::MIN };
        let mut index = IndexHead::genesis(cut);
        index.limits = limits;
        Head { index: Arc::new(index), rest: HostRegisters::default() }
    }

    /// The index registers, to fold into; a generation shared with another fold is copied first.
    pub(crate) fn index_mut(&mut self) -> &mut IndexHead { Arc::make_mut(&mut self.index) }

    pub fn with_edge(mut self, edge: ForkEdge) -> Self {
        self.index_mut().lineage.edge = Some(edge);
        self
    }

    pub fn limits(&self) -> HeadLimits { self.index.limits }
    pub fn head(&self) -> Cut { self.index.cut }

    /// The newest already-widened true-time-safe keeper lower bound on now this fold holds.
    ///
    /// Every producer (`WitnessedTime::witnessed`, `frame_idle_beacon`, `FoldedWitness`) widens
    /// raw keeper readings ONCE under its X-7 `ClockBounds` before folding here, so callers
    /// consume this value directly and MUST NOT subtract `max_ahead_us` a second time.
    pub fn witnessed_lo(&self) -> Option<Timestamp> { self.index.witness.0 }

    /// The least census moment that a writer grants to the next batch: the one of the last batch, and the time that the log
    /// has witnessed since.
    pub fn census_floor(&self) -> Timestamp {
        Timestamp(fold_meta_step::census_floor_timestamp(
            self.witnessed_lo().map(|lo| lo.0),
            self.census_fold().moment_time().0,
        ))
    }

    /// Typed already-widened true-time lower bound (`WitnessedLower`) carried by this fold.
    pub fn witnessed_lower(&self) -> Option<rtdb_value::lapse::WitnessedLower> {
        self.index.witnessed_lower()
    }

    /// Canonical true-time-safe retry floor for receipt admission, status, and reclamation.
    ///
    /// Because `DbHead.index.witness` already stores the widened-once true-time lower bound,
    /// admission (`admit_key`), status (`anchored_tx_status`), and reclamation share this one
    /// floor without double-subtracting `max_ahead_us` (Phase 8 Lane 05, F15-P8-2 / F15-P8-4).
    pub fn effective_retry_floor(&self) -> Option<Timestamp> {
        self.witnessed_lo()
    }
    pub(crate) fn lineage(&self) -> &Lineage { &self.index.lineage }
    pub(crate) fn erasure(&self) -> &Erasure { &self.index.erasure }
    pub(crate) fn definitions(&self) -> &Definitions { &self.index.definitions }
    pub(crate) fn retention(&self) -> &Retention { &self.index.retention }

    pub fn admitted_schemas(&self) -> &AdmittedSchemas { &self.index.admitted }

    pub fn census_register(&self) -> &rtdb_value::census::CensusRegister { self.census_fold().aggregate().register() }

    pub fn census_register_at(&self, position: u64) -> &rtdb_value::census::CensusRegister {
        self.census().register_at(position)
    }

    /// Every census declaration this head stores: its history and the one its filtered birth was counted under.
    pub fn census_declarations(&self) -> impl Iterator<Item = &rtdb_value::census::CensusRegister> {
        self.census().declarations()
            .chain(self.filtered_birth_census().map(|birth| birth.aggregate.register()))
    }

    pub fn census_aggregate(&self) -> &crate::census::Aggregate { self.census_fold().aggregate() }

    pub fn census_fold(&self) -> &crate::census::CensusFold { self.index.live.census() }

    /// Strict predecessor of a grant that also reads under erases inherited through `erased`.
    pub fn grant_predecessor(&self, decision: Option<Timestamp>, erased: Option<Timestamp>) -> Option<Timestamp> {
        super::clock::grant_predecessor(decision, erased, self.witnessed_lo(), self.last_restore_commit())
    }

    /// Time known from the accepted prefix, including its timed metadata, restore and idle records.
    pub fn publication_order_time(&self) -> Timestamp {
        self.read_order_time(None).map_or(Timestamp::MIN, OrderTime::timestamp)
    }

    /// The order time of a read that this head answers, whose data has the time `recorded`. A client judges expiry at it.
    /// `None` where no clock has been recorded yet.
    pub fn read_order_time(&self, recorded: Option<Timestamp>) -> Option<OrderTime> {
        let known = |time: Timestamp| (time != Timestamp::MIN).then_some(time);
        super::clock::order_time(
            recorded, known(self.head().system_time), self.witnessed_lo(), self.last_restore_commit(),
            known(self.census_fold().moment_time()),
        ).map(OrderTime::of_head)
    }

    pub fn census_fold_mut(&mut self) -> &mut crate::census::CensusFold { self.index_mut().live.census_mut() }

    pub fn with_census_fold(mut self, census: crate::census::CensusFold) -> Self {
        self.index_mut().live = LiveRows::new(census);
        self
    }

    /// This head without what no read at or above `floor` needs: carries of folded expiries, replaced census declarations, the
    /// events that kept totals settled, and the edits and erase marks of the instant series.
    pub(crate) fn compact_below(&self, floor: Timestamp) -> Result<Self> {
        let mut next = self.compact_expiry_carries(floor);
        next.census_mut().forget_below(floor);
        next.index_mut().erasure.compact_settlements(floor);
        if let Some(series) = next.instant_series().compact_below(floor)? { next.index_mut().instant_series = series; }
        Ok(next)
    }

    pub fn with_edited_census(mut self, at: u64, census: crate::census::CensusFold) -> Result<Self> {
        let register = census.aggregate().register().clone();
        let time = self.index.cut.system_time;
        let index = self.index_mut();
        index.live = LiveRows::new(census);
        index.decided_through.decide(rtdb_value::coord::Version(at));
        self.census_mut().declare(at, time, register)?;
        Ok(self)
    }

    pub fn with_census_register(mut self, census: rtdb_value::census::CensusRegister) -> Self {
        self.index_mut().live = LiveRows::new(crate::census::CensusFold::empty(census.clone()));
        self.census_mut().history = crate::census::CensusHostRegister::from_birth(census);
        self
    }

    pub fn filtered_birth_census(&self) -> Option<&crate::census::FilteredBirthCensus> {
        self.census().filtered_birth()
    }

    /// Marks this fold a filtered birth. It carries none of its parent's receipts, so it inherits no undone interval, and its
    /// writer signs every version after that of the root it is born on, where its head stands.
    pub fn with_filtered_birth_census(mut self, census: crate::census::FilteredBirthCensus) -> Self {
        let index = self.index_mut();
        index.lineage.inherited_undone.clear();
        // A line with no version left to sign keeps no start, which the opening of its root refuses.
        index.row_addresses = index.row_addresses.born(index.cut.basis.version()).unwrap_or_default();
        self.census_mut().filtered_birth = Some(Arc::new(census));
        self
    }

    /// This fold, marked as the successor of `lost`'s declared loss.
    pub fn succeeding_loss(mut self, lost: [u8; 16]) -> Self {
        self.index_mut().lineage.succeeds_loss = Some(lost);
        self
    }

    /// This fork birth with `lost`, the databases it succeeds that never flushed, nearest first, ahead of the parent
    /// whose root they left it. Each inherited through the same cut, so it shares this line exactly as far as that
    /// parent does: an erase it issued reaches the versions it inherited, and none this line writes at its positions.
    pub fn inheriting_losses(mut self, lost: &[[u8; 16]]) -> Self {
        let lineage = &mut self.index_mut().lineage;
        if let Some(forked_at) = lineage.ancestors.first().map(|parent| parent.forked_at) {
            lineage.ancestors = lost.iter().map(|&database_id| Ancestor { database_id, forked_at })
                .chain(lineage.ancestors.iter().copied())
                .collect();
        }
        self
    }

    /// This birth on the imported catalog of a regional replacement with `lost`, the databases it succeeds down to that
    /// replacement, nearest first. None of them flushed, so each held the certified image through `at` and wrote its own
    /// line above it. The catalog names none of them, and the source's line lies in another Cell.
    pub fn sharing_imported(mut self, lost: &[[u8; 16]], at: Version) -> Self {
        self.index_mut().lineage.ancestors = lost.iter().map(|&database_id| Ancestor { database_id, forked_at: at.0 }).collect();
        self
    }

    /// A fork child's ancestors: `parent`, forked from at `at`, then the parent's own.
    pub fn with_ancestors(mut self, parent: [u8; 16], at: u64, parent_meta: &DbHead) -> Self {
        let index = self.index_mut();
        index.lineage.ancestors = std::iter::once(Ancestor { database_id: parent, forked_at: at })
            .chain(parent_meta.index.lineage.ancestors.iter().copied())
            .collect();
        index.erasure.applied_lineage_erases = parent_meta.index.erasure.applied_lineage_erases.clone();
        self
    }

    /// This fold once no file a cap at or below `at` names remains: each such cap is dropped and, once no cap remains
    /// and the birth edge lies at or below `at`, the fork depth resets to zero.
    pub fn materialized_through(&self, at: u64) -> Self {
        let mut next = self.clone();
        next.index_mut().lineage.materialize(at);
        next
    }

    /// Folds a per-family [`SchemaAdmitted`] into the admitted-schema register, refusing any schema id
    /// unreadable by `inventory` with [`rtdb_value::errors::BEHIND_SCHEMA`].
    pub fn admit_schemas(&self, admission: SchemaAdmitted, inventory: &SchemaInventory) -> Result<Self> {
        let mut next = self.clone();
        next.index_mut().admit_schemas(admission, inventory, self.index.cut.basis.version())?;
        Ok(next)
    }

    pub fn advance(&self, cut: Cut) -> Result<Self> {
        let census_moment = self.census_fold().moment_time().max(cut.system_time);
        self.advance_at(cut, census_moment)
    }

    /// Advances the head and the census visibility timeline to `cut`.
    /// The census weights its deltas at the batch's recorded `census_moment`.
    pub fn advance_at(&self, cut: Cut, census_moment: Timestamp) -> Result<Self> {
        self.require_database_id(cut.basis)?;
        if !goes_on(self.index.cut, cut) {
            return Err(Anomaly::from_code(crate::errors::TRANSACTION_ORDER, "The applied transaction cut must advance position and system time"));
        }
        let mut next = self.clone();
        next.census_fold_mut().advance_at(cut.system_time, census_moment)?;
        let index = next.index_mut();
        index.cut = cut;
        index.decided_through.decide(cut.basis.version());
        Ok(next)
    }

    /// [`Self::advance_at`] by a transaction that is RTDB's own expiry sweep: it removes only rows that no read at its time
    /// or later answers, so the database is still decided through the version it was.
    pub fn advance_sweep_at(&self, cut: Cut, census_moment: Timestamp) -> Result<Self> {
        let mut next = self.advance_at(cut, census_moment)?;
        next.index_mut().decided_through = self.index.decided_through;
        Ok(next)
    }

    /// Folds a definition of `table` that a transaction sets, at the head above the image's history floor `floor` (the
    /// catalog root's read floor), which a full definition history may evict below. The leader's resolve and every
    /// replica's apply pass the floor of the head they apply over, so they evict alike; a test passes
    /// [`Timestamp::MIN`], so a full definition history evicts nothing.
    /// A refusal leaves `self` as it was, including a full map's `Busy`.
    pub fn define(&self, table: TableRef, definition: BranchTable, floor: Timestamp) -> Result<Self> {
        let mut next = self.clone();
        next.index_mut().fold_table_definition(table, definition, floor)?;
        next.require_limits()?;
        Ok(next)
    }

    /// Folds one entry's table definitions.
    pub fn with_table_definitions(
        &self, defines: &[(TableRef, BranchTable)], floor: Timestamp,
    ) -> Result<Self> {
        let mut next = self.clone();
        for (table, definition) in defines {
            next.index_mut().fold_table_definition(table.clone(), definition.clone(), floor)?;
            next.require_limits()?;
        }
        Ok(next)
    }

    /// Folds the scoped hold a transaction takes or releases at the head; `floor` is the history floor when the hold was
    /// decided, which bounds from below the system time its basis reads. `addresses` keys the publication row a
    /// retain names, over the catalog of the write that carries it; a retain without them faults.
    /// A refusal leaves `self` as it was.
    pub fn hold(
        &self, command: ScopedHoldCommand, observed_at: Timestamp, floor: HoldFloor, addresses: Option<&Addresses<'_>>,
    ) -> Result<Self> {
        let mut next = self.clone();
        next.index_mut().retention.apply_scoped(command, observed_at, floor, addresses)?;
        next.require_limits()?;
        Ok(next)
    }

    fn require_limits(&self) -> Result<()> {
        require_limits(&self.index.limits, &self.index.definitions, &self.index.retention)
    }

    /// [`IndexHead::require_database_id`].
    pub fn require_database_id(&self, basis: Basis) -> Result<()> {
        self.index.require_database_id(basis)
    }

    /// [`IndexHead::require_applied`].
    pub fn require_applied(&self, basis: Basis) -> Result<()> { self.index.require_applied(basis) }

    /// The live definition of `table` at the head.
    pub fn table(&self, table: &TableRef) -> Option<&BranchTable> { self.index.table(table) }

    /// [`IndexHead::lookup_basis`].
    pub(crate) fn lookup_basis(&self, basis: Basis) -> Basis { self.index.lookup_basis(basis) }

    /// [`IndexHead::declares_accelerators`].
    pub fn declares_accelerators(&self, table: &TableRef) -> bool { self.index.declares_accelerators(table) }

    /// Whether the files of `table` that a cap still covers are rewritten before ordinary compaction. A partition's
    /// accelerators stand aside until its last capped file is gone. And after a restore in place every erase by unit reads
    /// each capped file of unit index entries whole, since such a file carries no unit filter: behind compaction, which a busy
    /// database never finishes, that would have no end.
    pub fn uncaps_first(&self, table: &TableRef) -> bool {
        self.declares_accelerators(table) || self.undid_versions() && rtdb_typed::seek::is_units(table)
    }

    pub fn ancestors(&self) -> &[Ancestor] { self.index.lineage.ancestors() }

    /// What this fold says of the descent of its own database: what [`rtdb_lineage::lineage::chain_of`] asks for.
    pub fn descent(&self) -> rtdb_lineage::lineage::Descent {
        rtdb_lineage::lineage::Descent::folded(
            self.ancestors().iter().map(|ancestor| uuid::Uuid::from_bytes(ancestor.database_id)).collect(),
            self.succeeds_loss().map(uuid::Uuid::from_bytes),
        )
    }

    /// An inherited receipt or erase keeps its issuer. Only their common
    /// prefix belongs to both histories, even after the replacement grows.
    pub fn contains_origin(&self, origin: Basis) -> bool {
        Ancestor::contains_origin(self.ancestors(), self.head().basis.database_id(), origin.database_id(), origin.position())
    }

    /// The version at which the issuer's erase is ordered on this history.
    /// An erase beyond the shared prefix takes the version of its first local reflection.
    pub fn erase_on_history(&self, issuer: [u8; 16], position: u64) -> Option<Version> {
        if self.contains_origin(Basis::new(issuer, position)) {
            return Some(Version(position));
        }
        self.index.erasure.reflected_erase_at(issuer, position)
    }

    /// Whether the erase that masks left in the ledger can take effect on this history at `from` or later. One that this
    /// history has not reflected yet can.
    pub fn left_erase_since(&self, left: rtdb_fold_core::erasure::LeftInLedger, from: Version) -> bool {
        fold_meta_step::left_erase_effective(
            self.erase_on_history(left.issuer, left.position).map(|at| at.0),
            from.0,
        )
    }

    fn closing_names_table(
        &self,
        masks: &rtdb_fold_core::erasure::LineageErasures,
        table: &TableRef,
        at: u64,
        last: u64,
    ) -> bool {
        let of_it = |issuer, position| {
            fold_meta_step::closing_in_resolved_window(
                self.erase_on_history(issuer, position).map(|named| named.0),
                at,
                last,
            )
        };
        match masks.named_rows(table, |left| of_it(left.issuer, left.position)) {
            Ok(rows) => rows.into_iter().flat_map(|entries| entries.values()).flat_map(|boundaries| boundaries.iter())
                .any(|boundary| of_it(boundary.issuer, boundary.version.0)),
            Err(_) => true,
        }
    }

    /// The version of each erase that `asked` takes, if it closed its units there and left its rows to later records, and can
    /// have taken a row of `table`. Once every row is named, the names say whether it did. Names that the masks left in the
    /// ledger may be of the table.
    pub fn closings_reaching(
        &self, masks: &rtdb_fold_core::erasure::LineageErasures, table: &TableRef, asked: impl Fn(u64) -> bool,
    ) -> impl Iterator<Item = u64> {
        masks.closings().filter_map(move |(issuer, at, resolved)| {
            // On another line the rows are named by the record that reflects the erase, and it has no version before that.
            if !self.contains_origin(Basis::new(issuer, at)) || !asked(at) { return None; }
            let names = resolved.is_some_and(|last| self.closing_names_table(masks, table, at, last.0));
            rtdb_typed::changes::reaches_table(resolved.is_some(), names).then_some(at)
        })
    }

    /// The last version of this history at which an erase of `issuer` at or below `through` can have taken effect, or none
    /// if no such erase reached it yet. For a version that a restore undid, it is the version of the restore.
    pub fn last_erase_through(&self, issuer: [u8; 16], through: u64) -> Option<Version> {
        let head = self.head().basis;
        let undone = |at| self.index.lineage.undone_restore(at).map(|mark| mark.at);
        self.index.erasure.last_erase_through(
            issuer, through, head.database_id() == issuer, head.position(), self.shared_ancestor_through(issuer), undone,
        )
    }

    /// The replacement this ledger entry names for a source version on the receiving history.
    pub fn ledger_erase_slot(
        &self, boundary: &rtdb_fold_core::erasure::LedgerBoundary, source: rtdb_fold_core::erasure::EraseMark,
    ) -> Option<rtdb_fold_core::erasure::Slot> {
        use rtdb_fold_core::erasure::{EraseMark, LedgerTarget, Slot};

        let (issuer, position) = (boundary.issuer, boundary.version.0);
        match &boundary.target {
            LedgerTarget::Exact(versions) => {
                let shares_source = self.contains_origin(Basis::new(issuer, source.version));
                (shares_source && versions.binary_search(&source).is_ok()).then_some(Slot::Tombstone)
            }
            LedgerTarget::Whole { ordinal } => {
                let here = self.contains_origin(Basis::new(issuer, position));
                let reflected = self.erase_on_history(issuer, position).map(|at| at.0);
                EraseMark::of_row(boundary.time, position, *ordinal, here, reflected)
                    .is_some_and(|mark| mark.covers(source.time, source.version, source.ordinal)).then_some(Slot::Erased)
            }
        }
    }

    /// Binds captured row and posting masks to this receiving history.
    pub fn source_erasures<'a>(
        &self, masks: &'a rtdb_fold_core::erasure::LineageErasures,
    ) -> std::borrow::Cow<'a, rtdb_fold_core::erasure::LineageErasures> {
        masks.on_history(
            self.head().basis.database_id(),
            |issuer| self.shared_ancestor_through(issuer),
            |issuer, position| self.erase_on_history(issuer, position),
        )
    }

    pub(crate) fn same_erase_history(&self, other: &Self) -> bool {
        fold_meta_step::same_erase_history_check(
            self.head().basis.database_id() == other.head().basis.database_id(),
            self.ancestors() == other.ancestors(),
            self.index.erasure.applied_lineage_erases == other.index.erasure.applied_lineage_erases,
        )
    }

    /// The common version prefix with the named ancestor, bounded by every intervening fork.
    pub fn shared_ancestor_through(&self, issuer: [u8; 16]) -> Option<u64> {
        Ancestor::shared_through(self.ancestors(), issuer)
    }

    pub fn birth_edge(&self) -> Option<ForkEdge> { self.index.lineage.birth_edge() }

    pub fn check_feed_resume(&self, after: u64) -> Result<()> { self.index.lineage.check_feed_resume(after) }

    pub fn fork_edge(&self) -> Option<ForkEdge> { self.index.lineage.edge() }

    pub fn feed_bound(&self, after: u64, upper: u64) -> Result<crate::history::restore::FeedBound> {
        self.index.lineage.feed_bound(after, upper)
    }

    pub fn feed_restore(&self, after: u64) -> Option<rtdb_history::lineage::RestoreMark> { self.index.lineage.feed_restore(after) }

    pub fn fork_caps(&self) -> &[ForkCap] { self.index.lineage.fork_caps() }

    pub fn fork_depth(&self) -> u32 { self.index.lineage.fork_depth() }

    pub fn lineage_id(&self) -> LineageId { self.index.lineage.id() }

    /// Compact per-table hierarchical cold manifest summaries carried by this head.
    pub fn cold_index(&self) -> &crate::history::ColdArchiveIndex { &self.index.cold_index }

    /// The cold archive root for `table`, if it holds any offloaded cold manifests.
    pub fn cold_archive(&self, table: &TableRef) -> Option<&rtdb_catalog::ColdArchiveRoot> {
        self.index.cold_index.get(table)
    }

    /// Every cold manifest this head opens, over all tables.
    pub fn archived_manifests(&self) -> impl Iterator<Item = &rtdb_catalog::ColdManifestSummary> {
        self.index.cold_index.tables().values().flat_map(|archive| &archive.manifests)
    }

    /// Every live immutable cold manifest object key referenced by this head across all tables.
    pub fn cold_manifest_keys(&self) -> BTreeSet<rtdb_blob::key::ObjectKey> {
        self.index.cold_index.manifest_keys()
    }

    /// Replaces the entire cold archive index on this head.
    pub fn with_cold_index(&self, cold_index: crate::history::ColdArchiveIndex) -> Self {
        let mut next = self.clone();
        next.index_mut().cold_index = cold_index;
        next
    }

    /// Replaces `table`'s [`rtdb_catalog::ColdArchiveRoot`] on this head.
    pub fn with_cold_archive(
        &self,
        table: TableRef,
        archive: rtdb_catalog::ColdArchiveRoot,
    ) -> Result<Self> {
        let cold_index = self.index.cold_index.with_table_archive(table, archive)?;
        Ok(self.with_cold_index(cold_index))
    }

    /// Atomically replaces one [`rtdb_catalog::ColdManifestSummary`] in `table`'s cold archive.
    pub fn replace_cold_manifest(
        &self,
        table: &TableRef,
        old_manifest_key: &rtdb_blob::key::ObjectKey,
        new_summary: rtdb_catalog::ColdManifestSummary,
    ) -> Result<Self> {
        let cold_index = self.index.cold_index.replace_manifest(table, old_manifest_key, new_summary)?;
        Ok(self.with_cold_index(cold_index))
    }

    /// Durable MVCC manifest of native `RTDBTS04` instant-series blocks and cut-stamped retraction deltas.
    pub fn instant_series(&self) -> &crate::history::InstantSeriesManifest { &self.index.instant_series }

    /// Replaces the durable instant-series manifest carried on this head.
    pub fn with_instant_series(&self, manifest: crate::history::InstantSeriesManifest) -> Self {
        let mut next = self.clone();
        next.index_mut().instant_series = manifest;
        next
    }

    /// Applies one durable [`crate::history::InstantSeriesDelta`] onto this head's manifest.
    pub fn apply_instant_series_delta(&self, delta: &crate::history::InstantSeriesDelta) -> Result<Self> {
        let mut next = self.clone();
        let cut = next.head();
        next.index_mut().instant_series.fold_commit(delta, cut)?;
        Ok(next)
    }

    pub fn inherited_cap(&self, capped_at: Version) -> Option<ForkCap> { self.index.lineage.inherited_cap(capped_at) }

    /// Whether an in-place restore leaves the rows of `table` as they are: those of a table that the database keeps for itself
    /// ([`rtdb_value::id::survives_restore`]), and those of a table declared exempt.
    pub fn outlives_restore(&self, table: &TableRef) -> bool {
        rtdb_value::id::survives_restore(table) || self.rewind_exempt(table)
    }

    /// Whether `table` was declared exempt from restores, or indexes such a table.
    pub fn rewind_exempt(&self, table: &TableRef) -> bool { self.index.definitions.rewind_exempt(table) }

    /// The typed registry describes the schema at the system cut. Its rows start at the
    /// defining commit, even for tables whose data describes an earlier valid period.
    /// A restore caps no file of a table that survives it ([`Self::outlives_restore`]): a receipt it undid stays
    /// as the evidence that its key was used ([`Self::receipt_undone`]), and a copy under a retention hold stays readable until
    /// the hold is released. A fork's cap keeps each of these rows at or below its cut whole, whatever its valid time
    /// ([`ForkCap::surviving`]). Reads and merges both take a file's cap from here, so a rewrite keeps the row too.
    pub fn inherited_file_cap(&self, table: &TableRef, capped_at: Version) -> Option<ForkCap> {
        let mut cap = self.index.lineage.file_cap(self.outlives_restore(table), capped_at)?;
        if cap.valid_time.is_some() && table == &crate::typed_definition::definitions() {
            cap.valid_time = None;
        }
        Some(cap)
    }

    #[cfg(test)]
    pub fn kept_name(&self, child: &[u8; 16]) -> Option<&str> { self.index.lineage.kept_name(child) }

    pub fn restore_coverage(&self, floor: u64) -> RestoreCoverage { self.index.lineage.restore_coverage(floor) }

    /// Whether an in-place restore, of this database or of the history it was born from, undid the `rtdb$receipts` row
    /// recorded at `position`.
    pub fn receipt_undone(&self, position: u64) -> bool { self.index.lineage.receipt_undone(position) }

    /// Whether a restore in place, of this database or of the history it was born from, undid any version.
    pub fn undid_versions(&self) -> bool { self.index.lineage.undid_versions() }

    /// The marker of the newest such restore.
    pub fn last_undo(&self) -> Option<Version> { self.index.lineage.last_undo().map(Version) }

    /// Whether a file whose rows lie between `first` and `through` can hold a version that such a restore undid.
    pub fn may_hold_undone(&self, first: Version, through: Version) -> bool {
        self.index.lineage.may_hold_undone(first.0, through.0)
    }

    /// The latest restore marker at the cut, or birth for the first incarnation.
    pub fn incarnation_at(&self, position: u64) -> u64 {
        match self.restore_coverage(position) {
            RestoreCoverage::Last(mark) => mark.at,
            RestoreCoverage::None => 0,
        }
    }

    pub fn restores(&self) -> &[Restore] { self.index.lineage.restores() }

    /// The newest restore of a database whose history this one continues, by the time of its birth and in the positions of
    /// that database. `None` says that no ancestor was restored before the cut that this history was taken at.
    pub fn inherited_restore(&self) -> Option<rtdb_history::basis::UndoneSpan> { self.index.lineage.inherited_restore }

    /// The first surviving version at or above a position bound from a retention hold.
    pub fn first_surviving_version(&self, version: Version) -> Version {
        let restores: Vec<_> = self.lineage().restore_links().collect();
        rtdb_history::basis::History::first_surviving_version(version, &restores)
    }

    pub fn succeeds_loss(&self) -> Option<[u8; 16]> { self.index.lineage.succeeds_loss() }

    pub fn changed_catalog(&self) -> Option<Basis> { self.index.changed_catalog() }

    pub fn defined_at(&self, table: &TableRef) -> Option<Basis> { self.index.defined_at(table) }

    /// The version of the first definition of `table` after `after`, a drop included.
    pub fn defined_after(&self, table: &TableRef, after: rtdb_value::coord::Version) -> Option<rtdb_value::coord::Version> {
        let own = self.head().basis.database_id();
        self.index.definitions.tables.get(table)?.iter()
            .find(|defined| fold_meta_step::definition_strictly_after(defined.basis.database_id() == own, defined.basis.position(), after.0))
            .map(|defined| defined.basis.version())
    }

    /// An ordered definition edit can interrupt a retained projection without changing the table generation.
    pub fn definition_changed_between(&self, table: &TableRef, after: rtdb_value::coord::Version, through: Basis) -> bool {
        self.index.definitions.tables.get(table).is_some_and(|history| history.iter().rev().any(|defined| {
            fold_meta_step::definition_in_window(
                defined.basis.database_id() == through.database_id(),
                after.0,
                defined.basis.position(),
                through.position(),
            )
        }))
    }

    pub fn definition(&self, table: &TableRef, basis: Basis) -> Option<&BranchTable> {
        self.index.definition(table, basis)
    }

    pub fn definition_at(&self, table: &TableRef, time: Timestamp) -> Option<&BranchTable> {
        self.index.definition_at(table, time)
    }

    /// Definition at an explicit version, including at a shard's own head when it has folded later global metadata.
    pub fn definition_at_version(&self, table: &TableRef, version: rtdb_value::coord::Version) -> Option<&BranchTable> {
        self.index.definitions.definition(table, Basis::new(self.head().basis.database_id(), version.0))
    }

    /// The first version whose rows a read of `table` at `version` shows: that of its newest drop, 0 without one, and no version
    /// while the name is dropped. A restore or a fork takes the definitions of its cut, so a drop after that cut hides nothing.
    pub fn shown_from(&self, table: &TableRef, version: rtdb_value::coord::Version) -> u64 {
        self.index.definitions.shown_from(table, Basis::new(self.head().basis.database_id(), version.0))
    }

    /// [`DbHead::shown_from`] at the head: every stored row of `table` below it belongs to an earlier table of the name.
    pub fn shown_now(&self, table: &TableRef) -> u64 { self.shown_from(table, self.head().basis.version()) }

    pub fn tables_at_version(&self, version: rtdb_value::coord::Version) -> impl Iterator<Item = (&TableRef, &BranchTable)> {
        self.index.definitions.tables(Basis::new(self.head().basis.database_id(), version.0))
    }

    pub fn group_count_epoch(&self, table: &TableRef, constraint: &str) -> Option<u64> {
        self.index.group_count_epoch(table, constraint)
    }

    pub fn visibility(&self, table: &TableRef) -> Option<&ScopeTagColumn> {
        ScopeTagColumn::builtin(table).or_else(|| self.table(table)?.visibility.as_ref())
    }

    pub fn scope_column_at(&self, table: &TableRef, time: Timestamp) -> Option<&ScopeTagColumn> {
        ScopeTagColumn::builtin(table).or_else(|| self.definition_at(table, time)?.visibility.as_ref())
    }

    /// A predecessor or repair may be read under any retained definition, including an inherited one.
    pub fn visibility_columns(&self, table: &TableRef) -> impl Iterator<Item = &str> {
        ScopeTagColumn::builtin(table).into_iter().chain(
            self.index.definitions.tables.get(table).into_iter().flat_map(|history| history.iter())
                .filter_map(|defined| defined.definition.visibility.as_ref()),
        ).map(|visibility| visibility.column.as_str())
    }

    pub fn has_visibility_history(&self) -> bool { self.index.has_visibility_history() }

    pub fn tables(&self, basis: Basis) -> impl Iterator<Item = (&TableRef, &BranchTable)> {
        self.index.tables(basis)
    }

    /// The tables a drop ended whose stored rows no live definition leads to any more.
    pub fn dropped_tables(&self) -> impl Iterator<Item = &TableRef> { self.index.definitions.dropped_tables() }

    /// The version below which no read at or after `horizon` shows a row of `table`, because a drop hides them all.
    pub fn dead_below(&self, table: &TableRef, horizon: Timestamp) -> Option<rtdb_value::coord::Version> {
        self.index.definitions.dead_below(table, horizon)
    }

    pub fn explain_missing_key(&self, erased: bool) -> Result<Absence> {
        crate::history::explain_missing_key(erased)
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn fork_pin(&self, child: &[u8; 16]) -> Option<PinnedRoot> { self.index.lineage.fork_pins.fork_pin(child) }

    pub fn fork_pins(&self) -> impl Iterator<Item = ([u8; 16], PinnedRoot)> + '_ { self.index.lineage.fork_pins.fork_pins() }

    pub fn history_window(&self) -> Duration { self.index.retention.history_window() }

    pub fn live_scoped_hold_floor(&self, witnessed: Option<rtdb_value::lapse::WitnessedLower>) -> Option<Timestamp> {
        self.index.retention.live_scoped_hold_floor(witnessed)
    }

    pub fn oldest_scoped_hold_basis(&self) -> Option<u64> { self.index.retention.oldest_scoped_hold_basis() }

    pub fn oldest_scoped_hold_floor(&self) -> Option<Timestamp> { self.index.retention.oldest_scoped_hold_floor() }

    pub fn readable_window(&self) -> Duration { self.index.retention.readable_window() }

    /// The history floor the last `HistoryFloorRaised` this head folded raised it to, if any; the head catalog's read
    /// floor never lies below its time ([`crate::catalog::FoldImage::fold_raise`]).
    pub fn raised_floor(&self) -> Option<crate::history::RaisedFloor> { self.index.retention.raised }

    /// The version below which this head keeps no history, zero before the first raise.
    pub fn floor_version(&self) -> rtdb_value::coord::Version { self.index.retention.floor_version() }

    /// How far this database's answers were decided by anything but its own expiry sweeps
    /// ([`crate::history::IndexHead::decided_through`]).
    pub fn decided_through(&self) -> Option<Version> { self.index.decided_through() }

    pub fn scoped_hold(&self, id: [u8; 16], owner: [u8; 32]) -> Option<&ScopedHold> {
        self.index.retention.scoped_hold(id, owner)
    }

    /// The earliest legal deadline of the erases before `position` that are still open in this head. A closed one may be owed
    /// still ([`Self::closed_own_erase`]).
    pub fn earliest_erase_by(&self, position: u64) -> Option<Timestamp> { self.index.erasure.earliest_erase_by(position) }

    pub fn erase_by(&self, position: u64) -> EraseBy { self.index.erasure.erase_by(position) }

    /// This database's own erases through `through` whose positions the head still has, open or closed, oldest first. A fork
    /// inherits the names of its parent's, which stand in the parent's ledger.
    ///
    /// Every own erase below one of them came before it in the ledger, so a ledger that has them all, numbered without a gap,
    /// lost none of the older ones either (`decision::in_order` of `rtdb_erase_ledger`).
    pub fn own_erases(&self, through: u64) -> Vec<u64> { self.index.erasure.named_erases(self.born(), through) }

    /// The newest own erase, open or closed.
    pub fn newest_own_erase(&self) -> Option<Version> {
        Some(self.index.erasure.last_erase()).filter(|&at| fold_meta_step::erase_after_birth(at, self.born())).map(Version)
    }

    /// The last own erase that closed. Its legal deadline and those of the ones before it have passed, whether they settled or not.
    pub fn closed_own_erase(&self) -> Option<Version> {
        self.index.erasure.closed_erase().filter(|at| fold_meta_step::erase_after_birth(at.0, self.born()))
    }

    fn born(&self) -> u64 { self.index.lineage.ancestors.first().map_or(0, |parent| parent.forked_at) }

    pub fn applied_erase_mask(&self, ancestor: [u8; 16]) -> Option<u64> { self.index.erasure.applied_erase_mask(ancestor) }

}

/// Refuses once a register holds more than its cap allows (G20): every fold of a control record checks it
/// after the record's effect, so a refusal leaves the previous head standing.
pub(crate) fn require_limits(limits: &HeadLimits, definitions: &Definitions, retention: &Retention) -> Result<()> {
    let full = [
        ("tables", fold_meta_step::register_limit_exceeded(definitions.tables.len(), limits.tables)),
        ("scoped-holds", fold_meta_step::register_limit_exceeded(retention.scoped.len(), limits.scoped_holds)),
    ];
    match full.into_iter().find(|(_, full)| *full) {
        Some((map, _)) => Err(Anomaly::from_code(crate::errors::FOLD_META_FULL, format!("The database's {map} budget is full"))
            .with_context("map", map.into())),
        None => {
            use rtdb_history::history_pin::{PinClass, PinOccupancy};
            // Every record's own class was judged on admission; this is the register's backstop per class.
            let held = PinOccupancy::after_settlement(retention.pins.values());
            match [PinClass::Read, PinClass::Durable, PinClass::System].into_iter().find(|class| !rtdb_value::budget::count_admits(0, held.of_class(*class), limits.pins.of(*class))) {
                Some(class) => Err(rtdb_history::history_pin::class_refusal(class)),
                None => Ok(()),
            }
        },
    }
}

/// A hold that names a row reached a fold with no catalog to key it by: no transaction's write carried it.
pub(crate) fn unaddressed() -> Anomaly {
    Anomaly::from_code(crate::errors::UNADDRESSED_EFFECT, "A hold names a row no write keyed")
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_value::{id::EntityId, logical::LogicalType};

    fn cut(position: u64) -> Cut {
        Cut { basis: Basis::new([1; 16], position), system_time: Timestamp(position as i64) }
    }

    #[test]
    fn a_full_map_refuses_busy_and_leaves_the_state_unchanged() -> Result<()> {
        let limits = HeadLimits { tables: 1, ..HeadLimits::default() };
        let meta = DbHead::genesis_with_limits([1; 16], limits).advance(cut(1))?;
        let define = |meta: &DbHead, table: &str| meta.define(TableRef::new("public", table), BranchTable::default(), Timestamp::MIN);
        let meta = define(&meta, "a")?;
        let refused = define(&meta, "b").unwrap_err();
        assert_eq!((refused.category(), refused.code.name), (AnomalyCategory::Busy, "rtdb/fold-meta-full"));
        assert_eq!(meta.definitions().tables(meta.head().basis).count(), 1);
        assert!(define(&meta, "a").is_ok(), "a further definition of a known table takes no table slot");
        Ok(())
    }

    #[test]
    fn the_history_window_is_set_up_to_35_days() -> Result<()> {
        let meta = DbHead::genesis([1; 16]);
        assert_eq!(meta.retention().history_window(), Duration::ZERO);
        let most = u64::try_from(rtdb_history::history_pin::MAX_HISTORY_WINDOW.as_micros()).unwrap();
        let window = |micros| crate::history::control_section(&crate::sections::HistoryWindow { micros });
        let set = meta.fold_control(&window(most), 1)?;
        assert_eq!(set.retention().history_window(), rtdb_history::history_pin::MAX_HISTORY_WINDOW);
        assert_eq!(set.fold_control(&window(0), 2)?.retention().history_window(), Duration::ZERO, "a window can shrink");
        assert_eq!(set.fold_control(&window(most + 1), 2).unwrap_err().code.name, "rtdb.multi/history-window");
        assert_eq!(set.head(), meta.head(), "a control record folds at the head's cut");
        Ok(())
    }

    #[test]
    fn admitted_schemas_fold_forward_and_refuse_unreadable_ids() {
        let inventory = crate::catalog::roots::base_inventory();
        let meta = DbHead::genesis([1; 16]);
        assert!(meta.admitted_schemas().is_empty());
        let admission = meta.admitted_schemas().admissions(&inventory).unwrap().unwrap();
        let admitted = meta.admit_schemas(admission, &inventory).unwrap();
        assert!(admitted.admitted_schemas().admissions(&inventory).unwrap().is_none());
        let unknown = SchemaAdmitted::from_single("rtdb.test.Unknown", rtdb_value::schema::SchemaId([9; 32]));
        assert!(admitted.admit_schemas(unknown, &inventory).unwrap_err().is(&rtdb_value::error::Kind::Unsupported(rtdb_value::error::UnsupportedKind::BehindSchema)));
    }

    #[test]
    fn definitions_are_read_as_of_their_basis() -> Result<()> {
        let table = TableRef::new("public", "docs");
        let meta = DbHead::genesis([1; 16]).advance(cut(1))?
            .define(table.clone(), BranchTable::default(), Timestamp::MIN)?
            .advance(cut(2))?
            .define(table.clone(), BranchTable { dropped: true, ..BranchTable::default() }, Timestamp::MIN)?;
        assert!(meta.definitions().definition(&table, cut(1).basis).is_some_and(|definition| !definition.dropped));
        assert!(meta.table(&table).is_none());
        assert_eq!(meta.definitions().tables(cut(1).basis).count(), 1);
        assert!(meta.require_applied(cut(3).basis).is_err());
        Ok(())
    }

    #[test]
    fn a_dropped_name_shows_no_version_and_a_table_defined_again_shows_the_versions_from_its_drop() -> Result<()> {
        let table = TableRef::new("public", "docs");
        let dropped = BranchTable { generation: 2, dropped: true, ..BranchTable::default() };
        let meta = DbHead::genesis([1; 16]).advance(cut(1))?.define(table.clone(), BranchTable::default(), Timestamp::MIN)?
            .advance(cut(2))?.define(table.clone(), dropped.clone(), Timestamp::MIN)?
            .advance(cut(3))?.define(table.clone(), BranchTable { dropped: false, ..dropped }, Timestamp::MIN)?;
        let shown = [0, 1, 2, 3].map(|at| meta.shown_from(&table, rtdb_value::coord::Version(at)));
        assert_eq!(shown, [0, 0, u64::MAX, 2]);
        assert_eq!(meta.shown_now(&table), 2);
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
        let meta = DbHead::genesis([1; 16]).advance(timed(1, 100))?
            .define(table.clone(), old.clone(), Timestamp::MIN)?
            .advance(timed(2, 300))?
            .define(table.clone(), altered.clone(), Timestamp::MIN)?;
        assert_eq!(meta.definitions().definition_at(&table, Timestamp(99)), None);
        assert_eq!(meta.definitions().definition_at(&table, Timestamp(100)), Some(&old));
        assert_eq!(meta.definitions().definition_at(&table, Timestamp(299)), Some(&old));
        assert_eq!(meta.definitions().definition_at(&table, Timestamp(300)), Some(&altered));
        Ok(())
    }

    #[test]
    fn a_definition_keeps_its_time_through_the_root_encoding_and_an_untimed_one_still_decodes() {
        let defined = Defined {
            basis: Basis::new([1; 16], 2), system_time: Some(Timestamp(300)), definition: BranchTable::default(),
            carried: Carried::default(),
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
        let limits = HeadLimits { definitions_per_table: 2, ..HeadLimits::default() };
        let table = TableRef::new("public", "docs");
        let define = |meta: &DbHead, generation| meta.define(table.clone(), BranchTable { generation, ..BranchTable::default() }, Timestamp::MIN);
        let meta = define(&define(&DbHead::genesis_with_limits([1; 16], limits).advance(timed(1, 100))?, 1)?.advance(timed(2, 200))?, 2)?
            .advance(timed(3, 300))?;
        let refused = define(&meta, 3).unwrap_err();
        assert_eq!((refused.category(), refused.code.name), (AnomalyCategory::Busy, "rtdb/definition-history-full"));
        assert_eq!(meta.definitions().definition_at(&table, Timestamp(150)).map(|definition| definition.generation), Some(1));
        assert_eq!(meta.table(&table).map(|definition| definition.generation), Some(2));
        Ok(())
    }

    fn define_at(meta: &DbHead, table: &TableRef, position: u64, definition: BranchTable, floor: Timestamp) -> Result<DbHead> {
        meta.advance(timed(position, position as i64 * 10))?.define(table.clone(), definition, floor)
    }

    fn generation(generation: u64) -> BranchTable { BranchTable { generation, ..BranchTable::default() } }

    #[test]
    fn three_hundred_definitions_under_an_advancing_floor_all_succeed() -> Result<()> {
        let table = TableRef::new("public", "docs");
        let mut meta = DbHead::genesis([1; 16]);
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
        let mut meta = DbHead::genesis([1; 16]);
        for position in 1..=256 {
            meta = define_at(&meta, &table, position, generation(position), floor)?;
        }
        let refused = define_at(&meta, &table, 257, generation(257), floor).unwrap_err();
        assert_eq!((refused.category(), refused.code.name), (AnomalyCategory::Busy, "rtdb/definition-history-full"));
        assert_eq!(meta.definitions().definition_at(&table, floor).map(|definition| definition.generation), Some(1));
        Ok(())
    }

    #[test]
    fn eviction_keeps_the_definition_in_force_at_the_floor_and_every_run_start() -> Result<()> {
        let limits = HeadLimits { definitions_per_table: 3, ..HeadLimits::default() };
        let table = TableRef::new("public", "docs");
        let index = IndexDefinition { name: "by_name".into(), column: "name".into(), additional_columns: Vec::new() };
        let indexed = |ttl| BranchTable {
            indexes: BTreeMap::from([(index.name.clone(), index.clone())]), ttl_micros: Some(ttl), ..BranchTable::default()
        };
        let mut meta = DbHead::genesis_with_limits([1; 16], limits);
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
        ciborium::into_writer(&meta.definitions().tables[&table][0], &mut bytes).unwrap();
        assert_eq!(ciborium::from_reader::<Defined, _>(bytes.as_slice()).unwrap(), meta.definitions().tables[&table][0], "the carried run survives a root");
        Ok(())
    }

    #[test]
    fn a_tied_cut_at_the_time_floor_keeps_its_earlier_definition() -> Result<()> {
        let limits = HeadLimits { definitions_per_table: 2, ..HeadLimits::default() };
        let table = TableRef::new("public", "docs");
        let meta = DbHead::genesis_with_limits([1; 16], limits)
            .advance(timed(1, 20))?.define(table.clone(), generation(1), Timestamp::MIN)?
            .advance(timed(2, 20))?.define(table.clone(), generation(2), Timestamp::MIN)?
            .advance(timed(3, 30))?;

        assert_eq!(meta.define(table.clone(), generation(3), Timestamp(20)).unwrap_err().code,
            crate::errors::DEFINITION_HISTORY_FULL);
        assert_eq!(meta.definition(&table, timed(1, 20).basis).map(|row| row.generation), Some(1));
        let advanced = meta.define(table.clone(), generation(3), Timestamp(21))?;
        assert!(advanced.definition(&table, timed(1, 20).basis).is_none());
        assert_eq!(advanced.definition(&table, timed(2, 20).basis).map(|row| row.generation), Some(2));
        Ok(())
    }

    #[test]
    fn a_replacement_does_not_inherit_the_lost_suffix_on_regrowth() -> Result<()> {
        let parent = DbHead::genesis([2; 16]).with_ancestors([3; 16], 9, &DbHead::genesis([3; 16]));
        let child = DbHead::genesis([1; 16]).with_ancestors([2; 16], 4, &parent);
        for head in [child.advance(cut(5))?, child.advance(cut(12))?] {
            assert!(head.contains_origin(Basis::new([1; 16], 5)));
            assert!(head.contains_origin(Basis::new([3; 16], 4)));
            assert!(!head.contains_origin(Basis::new([2; 16], 5)));
            assert!(!head.contains_origin(Basis::new([3; 16], 5)));
            assert!(!head.contains_origin(Basis::new([4; 16], 4)));
        }
        Ok(())
    }

    #[test]
    fn the_head_only_advances() -> Result<()> {
        let meta = DbHead::genesis([1; 16]).advance(cut(2))?;
        assert!(meta.advance(cut(2)).is_err());
        assert!(meta.advance(Cut { basis: Basis::new([2; 16], 3), system_time: Timestamp(3) }).is_err());
        Ok(())
    }

    fn hold_request(table: TableRef, id: EntityId) -> HoldRequest {
        ScopedHold {
            id: [1; 16], owner: [2; 32], basis: Basis::new([1; 16], 1), valid_at: Timestamp(1), expires_at: ExpiresAt(Timestamp(1_000)),
            publication: PublicationRow { table, id }, publication_written: WrittenAt(Basis::new([1; 16], 1)),
        }
    }

    #[test]
    fn a_scoped_hold_keeps_the_floor_it_was_decided_under_until_it_is_released() -> Result<()> {
        let docs = TableRef::new("public", "docs");
        let (catalog, key) = (rtdb_catalog::TableCatalog::default().with_entries_for([docs.clone()])?, rtdb_keys::memory::lineage_keys());
        let addresses = Addresses::new(&catalog, &key);
        let hold = hold_request(docs.clone(), EntityId::Integer(1));
        let meta = DbHead::genesis([1; 16]).advance(cut(1))?
            .hold(ScopedHoldCommand::Retain(hold), Timestamp(10), HoldFloor(Timestamp(5)), Some(&addresses))?;
        assert_eq!(meta.retention().oldest_scoped_hold_floor(), Some(Timestamp(5)), "the horizon stays at or below the hold's floor");
        assert_eq!(meta.retention().scoped_hold([1; 16], [2; 32]).map(|hold| hold.publication), Some(PublicationAddress {
            table: catalog.entry(&docs).unwrap().oid, iid: key.table(&docs).of(&EntityId::Integer(1)),
        }), "the hold names its publication by oid and keyed iid");
        let release = ScopedHoldCommand::Release { id: [1; 16], owner: [2; 32] };
        assert_eq!(meta.hold(release, Timestamp(20), HoldFloor(Timestamp(50)), None)?.retention().oldest_scoped_hold_floor(), None);
        Ok(())
    }

    #[test]
    fn a_hold_without_the_addresses_of_its_write_cannot_fold_a_retain_that_names_a_row() -> Result<()> {
        let hold = hold_request(TableRef::new("public", "docs"), EntityId::Integer(1));
        let refused = DbHead::genesis([1; 16]).advance(cut(1))?
            .hold(ScopedHoldCommand::Retain(hold), Timestamp(10), HoldFloor(Timestamp(5)), None).unwrap_err();
        assert_eq!((refused.category(), refused.code.name), (AnomalyCategory::Fault, "rtdb.fold/unaddressed-effect"));
        Ok(())
    }

    /// The snapshot sections a root image keeps on its top page: every one but those that carry names.
    fn valueless_snapshots(meta: &DbHead) -> Vec<u8> {
        use rtdb_value::schema::Schema as _;
        let sections = meta.snapshots().unwrap().sections().iter()
            .filter(|section| !IndexHead::is_named_snapshot(section.family())).cloned().collect();
        rtdb_history::Entry::new(sections).unwrap().encode().unwrap()
    }

    fn restored(meta: &DbHead) -> Result<DbHead> {
        DbHead::restore(&meta.snapshots()?, &crate::catalog::roots::base_inventory())
    }

    #[test]
    fn the_top_page_snapshots_hold_no_natural_id_and_no_table_name() -> Result<()> {
        let publications = TableRef::new("public", "press_releases");
        let publication = EntityId::String("release-2026-ward-b".into());
        let catalog = rtdb_catalog::TableCatalog::default().with_entries_for([publications.clone()])?;
        let key = rtdb_keys::memory::lineage_keys();
        let addresses = Addresses::new(&catalog, &key);
        let meta = DbHead::genesis([1; 16]).advance(cut(1))?
            .hold(ScopedHoldCommand::Retain(hold_request(publications.clone(), publication.clone())), Timestamp(1), HoldFloor(Timestamp::MIN), Some(&addresses))?;
        let encoded = valueless_snapshots(&meta);
        let holds = |needle: &str| encoded.windows(needle.len()).any(|window| window == needle.as_bytes());
        for needle in ["release-2026-ward-b", "press_releases"] {
            assert!(!holds(needle), "the top page's register snapshots hold {needle}");
        }
        Ok(())
    }

    #[test]
    fn census_register_history_tracks_edits_evicts_below_floor_and_validates_decode() -> Result<()> {
        use rtdb_value::census::{CensusGroup, CensusRegister};

        let r1 = CensusRegister::new(1, vec![CensusGroup { name: "a".into(), table: rtdb_value::id::TableRef::new("app", "rows"), selector: rtdb_value::place::Selector::Family(b"a".to_vec()) }])?;
        let r2 = CensusRegister::new(2, vec![CensusGroup { name: "b".into(), table: rtdb_value::id::TableRef::new("app", "rows"), selector: rtdb_value::place::Selector::Family(b"b".to_vec()) }])?;
        let r3 = CensusRegister::new(3, vec![CensusGroup { name: "c".into(), table: rtdb_value::id::TableRef::new("app", "rows"), selector: rtdb_value::place::Selector::Family(b"c".to_vec()) }])?;

        let meta = DbHead::genesis([1; 16]).with_census_register(r1.clone())
            .advance(timed(2, 100))?
            .with_edited_census(3, crate::census::CensusFold::empty(r2.clone()))?
            .advance(timed(5, 200))?;
        assert_eq!(meta.census_register(), &r2);
        assert_eq!(meta.census_register_at(0), &r1);
        assert_eq!(meta.census_register_at(2), &r1);
        assert_eq!(meta.census_register_at(3), &r2);
        assert_eq!(meta.census_register_at(5), &r2);

        let decoded = restored(&meta)?;
        assert_eq!(decoded.census_register_at(2), &r1);
        assert_eq!(decoded.census_register_at(3), &r2);

        assert_eq!(meta.compact_below(Timestamp(100))?.census().history, meta.census().history);
        let evicted = meta.compact_below(Timestamp(150))?;
        assert_eq!((evicted.census().history.replacing().len(), evicted.census_register_at(3)), (0, &r2));
        let evicted = evicted.with_edited_census(6, crate::census::CensusFold::empty(r3.clone()))?;
        assert_eq!(evicted.census().history.replacing().len(), 1);
        assert_eq!(evicted.census_register_at(3), &r2);
        assert_eq!(evicted.census_register_at(5), &r2);
        assert_eq!(evicted.census_register_at(6), &r3);

        // A census register snapshot whose newest declaration is not the one the live rows are counted under is refused.
        let stale = DbHead::genesis([1; 16]).with_census_register(r1).advance(timed(7, 300))?;
        let census = <crate::census::CensusHostRegister as rtdb_value::schema::Schema>::NAME;
        let spliced = rtdb_history::Entry::new(evicted.snapshots()?.sections().iter()
            .filter(|section| section.family() != census).cloned()
            .chain(stale.snapshots()?.section(census).cloned()).collect())?;
        assert_eq!(DbHead::restore(&spliced, &crate::catalog::roots::base_inventory()).unwrap_err().code.name, "rtdb.census/register-mismatch");
        Ok(())
    }

    #[test]
    fn tied_ancestor_masks_distinguish_source_versions_and_receiving_deadline_arms() {
        use rtdb_fold_core::erasure::{EraseMark, LedgerBoundary, LedgerTarget, Slot};
        use std::sync::Arc;

        let (issuer, child) = ([1; 16], [2; 16]);
        let head = DbHead::genesis(child).with_ancestors(issuer, 4, &DbHead::genesis(issuer))
            .record_lineage_masks(Version(6), &[(issuer, 9)]);
        let time = Timestamp(100);
        let source = |version| EraseMark { time, version, ordinal: 0 };
        let exact = LedgerBoundary {
            issuer, version: Version(9), time,
            target: LedgerTarget::Exact(Arc::new([source(4), source(5)])),
        };
        assert_eq!(head.ledger_erase_slot(&exact, source(4)), Some(Slot::Tombstone));
        assert_eq!(head.ledger_erase_slot(&exact, source(5)), None);

        let whole = LedgerBoundary { target: LedgerTarget::Whole { ordinal: 0 }, ..exact };
        assert_eq!(head.ledger_erase_slot(&whole, source(4)), Some(Slot::Erased));
        assert_eq!(head.ledger_erase_slot(&whole, source(5)), Some(Slot::Erased));
        assert_eq!(head.ledger_erase_slot(&whole, source(6)), None);
        assert_eq!(head.ledger_erase_slot(&whole, source(7)), None);
    }

    #[test]
    fn an_ancestor_version_beyond_an_intervening_fork_uses_its_reflection() {
        let (root, parent, child) = ([1; 16], [2; 16], [3; 16]);
        let parent_head = DbHead::genesis(parent).with_ancestors(root, 5, &DbHead::genesis(root));
        let head = DbHead::genesis(child).with_ancestors(parent, 10, &parent_head)
            .record_lineage_masks(Version(12), &[(root, 9)]);
        assert_eq!(head.erase_on_history(root, 5), Some(Version(5)));
        assert_eq!(head.erase_on_history(root, 7), Some(Version(12)));
        assert_eq!(head.erase_on_history(parent, 7), Some(Version(7)));
        assert_eq!(head.erase_on_history(child, 7), Some(Version(7)));
    }

    #[test]
    fn the_last_erase_of_a_ledger_prefix_is_on_the_shared_history_or_at_a_reflection() {
        let (root, child) = ([1; 16], [2; 16]);
        let head = DbHead::genesis(child).with_ancestors(root, 5, &DbHead::genesis(root));
        assert_eq!(head.last_erase_through(root, 3), Some(Version(3)));
        assert_eq!(head.last_erase_through(root, 9), Some(Version(5)), "nothing reflected the later ones yet");
        assert_eq!(head.last_erase_through([7; 16], 9), None);
        let head = head.record_lineage_masks(Version(12), &[(root, 9)]).record_lineage_masks(Version(14), &[(root, 20)]);
        for (through, at) in [(5, 5), (7, 12), (9, 12), (10, 14), (30, 14)] {
            assert_eq!(head.last_erase_through(root, through), Some(Version(at)), "through {through}");
        }
    }

    #[test]
    fn lineage_mask_positions_advance_monotonically_and_require_encoding_fields() {
        let ancestor = [7u8; 16];
        let meta = DbHead::genesis([1; 16])
            .record_lineage_masks(Version(10), &[(ancestor, 5)])
            .record_lineage_masks(Version(11), &[(ancestor, 3)])
            .record_lineage_masks(Version(12), &[(ancestor, 7)]);
        assert_eq!(meta.applied_erase_mask(ancestor), Some(7));
        assert_eq!(meta.erase_on_history(ancestor, 3), Some(Version(10)));
        assert_eq!(meta.erase_on_history(ancestor, 6), Some(Version(12)));
        assert_eq!(meta.erase_on_history(ancestor, 8), None);

        let decoded = restored(&meta).unwrap();
        assert_eq!(decoded.applied_erase_mask(ancestor), Some(7));
        assert_eq!(decoded.erase_on_history(ancestor, 3), Some(Version(10)));

        let erasure = <Erasure as rtdb_value::schema::Schema>::NAME;
        let snapshots = meta.snapshots().unwrap();
        let without = rtdb_history::Entry::new(snapshots.sections().iter().filter(|section| section.family() != erasure).cloned().collect()).unwrap();
        assert!(DbHead::restore(&without, &crate::catalog::roots::base_inventory()).is_err(), "a missing erasure snapshot must be refused");
    }

    #[test]
    fn advance_at_ends_due_rows_at_a_standing_commit_time_and_refuses_moment_regression() -> Result<()> {
        use rtdb_value::{id::Iid, time::Interval};

        let mut meta = DbHead::genesis([1; 16]).advance_at(
            Cut { basis: Basis::new([1; 16], 1), system_time: Timestamp(10) },
            Timestamp(10),
        )?;
        let size = crate::census::RowSize { key_bytes: 3, value_bytes: 5, index_bytes: 0 };
        meta.census_fold_mut().put((Iid::MIN, Iid([1; 16])), &rtdb_value::id::TableRef::new("app", "rows"), b"row", Timestamp(10), Interval::new(Timestamp(10), Timestamp(15))?, size)?;

        // Bitemporal cut advances past valid_to while keeper census_moment stays at 10 (e.g., same keeper microsecond).
        let next = meta.advance_at(
            Cut { basis: Basis::new([1; 16], 2), system_time: Timestamp(20) },
            Timestamp(10),
        )?;
        assert_eq!(next.census_fold().time(), Timestamp(20));
        assert_eq!(next.census_fold().moment_time(), Timestamp(10));
        assert_eq!(next.census_aggregate().ungrouped(), crate::census::Totals::default());

        let regressed = next.advance_at(
            Cut { basis: Basis::new([1; 16], 3), system_time: Timestamp(21) },
            Timestamp(9),
        ).unwrap_err();
        assert_eq!(regressed.code.name, "rtdb.census/moment-regressed");
        Ok(())
    }
}
