//! One arm of a decision: its operations as effects, read back through its own writes.

use rtdb_fold_persisted::history::{AnchorAttempt, AnchorChange};
use rtdb_format::log_record::shard::FreezeAttempt;
use rtdb_value::{coord::TimedCut as Cut, labels::DecisionVisibility};
use super::db_writer::{Effect, DbHead, PlacedWrite, Reads, Version, visible};
use super::state::{Rows, View, current_generation};
use super::*;
use crate::erased_units;

mod tally;

/// The entity's versions this arm wrote, newest first; an erase hides everything before it.
#[derive(Default)]
struct Own {
    erased: bool,
    versions: Vec<Version>,
}

pub(super) struct Candidate<'a> {
    view: &'a View<'a>,
    meta: DbHead,
    cut: Cut,
    /// The metadata this arm takes, which its record carries beside its effects.
    metadata: Metadata,
    effects: Vec<Effect>,
    own: BTreeMap<(TableRef, EntityId), Own>,
    touched: BTreeSet<TableRef>,
    declared: BTreeSet<TableRef>,
    scope: Option<&'a LabelScope>,
    affected_labels: BTreeSet<Vec<u8>>,
    single_label: bool,
    /// The history each tallied row had before its first write since the last fold of the tallies.
    before: BTreeMap<(TableRef, EntityId), Vec<Version>>,
    /// The grouped counts this arm moved or recounted, as they stand after its writes.
    counts: BTreeMap<rtdb_fold_persisted::history::CountedGroup, rtdb_fold_persisted::history::GroupCount>,
    /// Recomputed census secondary-index bytes for surviving pre-existing rows of reindexed tables.
    census_indexes: BTreeMap<TableRef, Vec<(rtdb_value::id::Iid, Vec<(Interval, u64)>)>>,
    /// The placement class each table this arm declared placed holds (SHARD-v1 §7).
    placements: BTreeMap<TableRef, rtdb_value::id::PlacementClass>,
    /// Checked addresses this arm has already written, including its tombstones.
    checked: BTreeMap<(TableRef, rtdb_value::id::Iid), [u8; rtdb_format::event::KEY_CHECK_WIDTH]>,
    /// The places this arm registered a unit at its anchor (SHARD-v2 §5.1 K3): one registration per `(unit, place)`.
    registered: BTreeSet<([u8; 32], rtdb_value::id::Place)>,
    /// The writing cells this arm checked or marked a unit at (K3): one marker read and one marker per `(unit, cell)`.
    marked: BTreeSet<([u8; 32], RowCell)>,
    /// The units this arm closes in a database that scopes its erases (SHARD-v2 §5.1 K1): the scoped `Xact` carries their
    /// closure to every participant, so no marker row is written, and every later put of this arm carrying one is refused.
    closing: BTreeSet<[u8; 32]>,
    /// Binding units whose selected verdict established vacancy or liveness at this predecessor.
    judged_bindings: BTreeSet<[u8; 32]>,
    /// The erase run whose own writes this arm is (§2.10-H.19 U10): its plan and freeze attempt, whose freeze admits this arm's
    /// attaches as the run's own. `None` for every other arm, which any freeze refuses.
    own_freeze: Option<([u8; 32], FreezeAttempt)>,
}

/// The longest anchor path an attach reads (SHARD-v2 §5.1 K2): a deeper one is refused as no decision of this engine made it.
const MAX_ANCHOR_PATH: usize = 64;

/// What one arm decided: its metadata, and its effects in the order its record carries them.
#[derive(Default)]
pub(super) struct Decided {
    pub(super) metadata: Metadata,
    pub(super) effects: Vec<Effect>,
}

impl Rows for Candidate<'_> {
    fn meta(&self) -> &DbHead { &self.meta }
    fn reads(&self) -> &Reads<'_> { self.view.reads }
    fn head(&self) -> Cut { self.cut }

    fn history(&self, table: &TableRef, id: &EntityId) -> Result<Vec<Version>> {
        let own = self.own.get(&(table.clone(), id.clone()));
        let mut history = own.map(|own| own.versions.clone()).unwrap_or_default();
        if !own.is_some_and(|own| own.erased) {
            history.extend(self.view.reads.history(table, id)?);
        }
        Ok(current_generation(&self.meta, table, history))
    }

    fn entities(&self, table: &TableRef) -> Result<Vec<(EntityId, Vec<Version>)>> {
        let mut entities: BTreeMap<EntityId, Vec<Version>> = self.view.reads.table(table)?.into_iter().collect();
        for ((written, id), own) in &self.own {
            if written != table { continue; }
            let prior = entities.remove(id).filter(|_| !own.erased).unwrap_or_default();
            entities.insert(id.clone(), own.versions.iter().cloned().chain(prior).collect());
        }
        Ok(entities.into_iter()
            .map(|(id, history)| (id, current_generation(&self.meta, table, history)))
            .filter(|(_, history)| !history.is_empty())
            .collect())
    }

    fn count(&self, range: &CountRange, index: &IndexDefinition, at: Timestamp) -> Result<u64> {
        let in_range = |history: &[Version]| visible(history, at)
            .and_then(|version| version.cells.as_ref())
            .is_some_and(|cells| range.counts(index, cells));
        if self.declared.contains(&range.table) {
            return Ok(self.entities(&range.table)?.iter().filter(|(_, history)| in_range(history)).count() as u64);
        }
        let mut count = self.view.count(range, index, at)?;
        for (table, id) in self.own.keys() {
            if *table != range.table { continue; }
            // A row this decision moved to another place was counted at the place it left.
            let vacated = match self.view.reads.vacated_iid(table, id) {
                Some(iid) => in_range(&current_generation(&self.meta, table, self.view.reads.history_iid(table, iid)?)),
                None => false,
            };
            let before = vacated || in_range(&self.view.history(table, id)?);
            let after = in_range(&self.history(table, id)?);
            count = match (before, after) {
                (false, true) => count + 1,
                (true, false) => count.saturating_sub(1),
                _ => count,
            };
        }
        Ok(count)
    }
}

/// The erases ordered at or before this decision, its own included: a unit is closed once its marker row holds a
/// version at the speculative head this decision reads, or in this decision's own writes; once a shard's ledger holds
/// it; or once an erase ledger of the database's fork family, as the decision's head read them, names it.
impl rtdb_typed::erase::ErasedUnits for Candidate<'_> {
    fn is_erased(&self, unit: &[u8]) -> Result<bool> {
        let digest = rtdb_value::unit_digest::UnitDigest::of(unit).0;
        // An erase by unit is issued at the family root and closes the unit for the whole family: a database forked
        // before it, or a restore-chain incarnation that rewound past its marker, holds no marker row and learns the
        // closure from the root's ledger entry, which every family member reads before it decides a write.
        if self.view.head.snapshot().lineage_erasures().closes(&digest) {
            return Ok(true);
        }
        // A shard other than home holds no marker row (the table is home's): it learns an erase from the global record
        // at its stamped version, which its ledger holds before any later decision (SHARD-v2 A13).
        if self.meta.shard_placement().is_unit_erased(&digest) {
            return Ok(true);
        }
        // An erase by unit this arm decides in a database that scopes its erases closes the unit here (SHARD-v2 §5.1 K13).
        if self.closing.contains(&digest) {
            return Ok(true);
        }
        if self.judged_bindings.contains(&digest) {
            return Ok(false);
        }
        Ok(self.history(&erased_units::marker_table(), &erased_units::marker_id(unit))?.iter().any(|version| version.cells.is_some()))
    }
}

impl<'a> Candidate<'a> {
    /// `cut` is the decision's: the arm's definitions take effect there.
    pub(super) fn new(view: &'a View<'a>, cut: Cut, scope: Option<&'a LabelScope>) -> Result<Self> {
        Ok(Self {
            view, meta: if cut == view.meta().head() { view.meta().clone() } else { view.meta().advance(cut)? },
            cut, metadata: Metadata::default(), effects: Vec::new(), own: BTreeMap::new(),
            touched: BTreeSet::new(), declared: BTreeSet::new(), scope,
            affected_labels: BTreeSet::new(), single_label: false, before: BTreeMap::new(), counts: BTreeMap::new(),
            census_indexes: BTreeMap::new(), placements: BTreeMap::new(), registered: BTreeSet::new(), marked: BTreeSet::new(),
            closing: BTreeSet::new(), judged_bindings: BTreeSet::new(), checked: BTreeMap::new(), own_freeze: None,
        })
    }

    /// §2.10-H.19 U10: this arm is a write of the erase run frozen under `plan` by `attempt` (a pre-copy of its legal hold), so an
    /// anchor that run froze admits its attaches; a freeze of any other plan or attempt still refuses them.
    pub(super) fn admit_own_freeze(&mut self, plan: [u8; 32], attempt: FreezeAttempt) {
        self.own_freeze = Some((plan, attempt));
    }

    pub(super) fn use_binding_verdicts(&mut self, verdicts: &[rtdb_typed::erase::binding::CarrierBinding]) {
        if self.meta.shard_placement().registers_units() {
            self.judged_bindings.extend(verdicts.iter().map(|verdict| verdict.verdict.unit().anchor().digest().0));
        }
    }

    /// Registers each of `units` a put of this arm lands at `cell` (SHARD-v2 §5.1 K3), in a database that registers units: a
    /// unit the owner of `cell` holds no marker of at `cell`'s place, read at this decision's predecessor, attaches here, in
    /// this decision: its anchor registers the place where it does not hold it yet ([`AnchorChange::Register`], at the owner of
    /// the anchor's cell), and the owner of `cell` takes the marker ([`Effect::Marker`]), both in this one record, so a marker
    /// never exists without its registration. An attach reads the unit's anchor path at the predecessor and is refused where
    /// any anchor of it is frozen by an erase ([`rtdb_fold_persisted::errors::UNIT_ERASING`], retryable) or closed (`Erased`).
    /// Inert where the database registers nothing: a database never placed, which no first split has prepared (N = 1).
    ///
    /// [`AnchorChange::Register`]: rtdb_fold_persisted::history::AnchorChange::Register
    fn register_units(&mut self, cell: RowCell, units: &[Vec<u8>]) -> Result<()> {
        if units.is_empty() || !self.meta.shard_placement().registers_units() {
            return Ok(());
        }
        let place = rtdb_fold_persisted::history::registered_place(cell);
        for unit in units {
            let key = rtdb_value::unit_digest::UnitAnchorKey::of(unit)?;
            let digest = key.digest().0;
            if !self.marked.insert((digest, cell)) || self.view.reads.marked(&digest, cell)? {
                continue;
            }
            let anchor = self.attachable(&key, unit)?;
            if !anchor.is_some_and(|anchor| anchor.places.contains(&place)) && self.registered.insert((digest, place)) {
                self.effects.push(Effect::Anchor {
                    unit: key, change: rtdb_fold_persisted::history::AnchorChange::Register { place },
                });
            }
            self.effects.push(Effect::Marker { unit: digest, cell });
        }
        Ok(())
    }

    /// The cell a put of `table`'s row `id` registers its units at (SHARD-v2 §5.1 K3): the cell of the row, except a held copy's,
    /// which lies at its source row's cell (R33, R57 §6), where its index entries and its owner's decision lie. A copy registers its
    /// stored attachments (its hold's unit and the exact generation units the decision left open) at the place of its source row, so the family of its hold spans the owners of
    /// the places its copies lie at, and a split, merge or seat transfer of a place carries the copies' markers with the place
    /// (K13). A copy naming no source row lies at the row's own cell, a home table's.
    fn registered_cell(&self, table: &TableRef, id: &EntityId, cells: &StructFields<Value>) -> Result<RowCell> {
        if table.is_legal_hold()
            && let Some((source, key)) = crate::typed::hold_places::hold_source_cells(cells)
        {
            return Ok(crate::typed::placer::declared_cell(self.view.head, &source, &key));
        }
        if let Some(namespace) = self.tenancy_namespace(table) {
            return Ok(RowCell::At(self.view.reads.entity_iid(table, id)?.cell()));
        }
        row_cell(self.view.head.snapshot().lineage_keys(), table, &self.placement(table), id, Some(cells))
    }

    /// The anchor of the unit with `digest` (whose plaintext is `unit`) at this decision's predecessor, once its whole anchor
    /// path, the unit and each ancestor its parent links name, admits an attach (SHARD-v2 §5.1 K2): refused `Erased` where an
    /// anchor of the path is closed, [`rtdb_fold_persisted::errors::UNIT_ERASING`] where one is frozen by an erase.
    /// A bound unit under either verdict re-enters the binding judge at a new predecessor.
    fn attachable(&self, key: &rtdb_value::unit_digest::UnitAnchorKey, unit: &[u8]) -> Result<Option<rtdb_fold_persisted::history::UnitAnchor>> {
        use rtdb_fold_persisted::history::{AnchorRefusal, path_refusal};
        let own = self.view.reads.anchor(key)?;
        let mut path = vec![own.clone()];
        let mut next = own.as_ref().and_then(|anchor| anchor.parent);
        while let Some(ancestor) = next {
            if path.len() >= MAX_ANCHOR_PATH {
                return Err(Anomaly::from_code(rtdb_fold_persisted::errors::ANCHOR_INVALID, "A unit's anchor path is longer than any attach reads"));
            }
            let anchor = self.view.reads.anchor(&ancestor)?;
            next = anchor.as_ref().and_then(|anchor| anchor.parent);
            path.push(anchor);
        }
        // §2.10-H.19 U10: the run's own freeze admits the run's own write; a closed anchor, or another freeze, still refuses it.
        let frozen_by_this_run = |anchor: &rtdb_fold_persisted::history::UnitAnchor| {
            self.own_freeze.is_some_and(|(plan, attempt)| anchor.frozen_under(&plan, attempt))
        };
        match path_refusal(path.iter().map(Option::as_ref).filter(|anchor| !anchor.is_some_and(frozen_by_this_run))) {
            Some(AnchorRefusal::Erasing) if self.judged_bindings.contains(&key.digest().0) =>
                Err(crate::errors::binding_replan()),
            Some(AnchorRefusal::Closed) => Err(Anomaly::erased(unit.to_vec())),
            Some(AnchorRefusal::Erasing) => Err(Anomaly::from_code(rtdb_fold_persisted::errors::UNIT_ERASING,
                "A unit an erase froze attaches to no new place until the erase closes it or its freeze is cleared")),
            None => Ok(own),
        }
    }

    /// `table`'s placement class: the one this arm declared, else the head's.
    fn placement(&self, table: &TableRef) -> rtdb_value::id::PlacementClass {
        self.placements.get(table).cloned().unwrap_or_else(|| self.view.head.snapshot().placement(table).clone())
    }

    fn tenancy_namespace(&self, table: &TableRef) -> Option<rtdb_typed::fence::FenceNamespace> {
        self.meta.index().tenancy_namespace(table, self.cut.basis)
    }

    fn check_sliced_address(
        &mut self, table: &TableRef, id: &EntityId, class: &rtdb_value::id::PlacementClass,
        namespace: rtdb_typed::fence::FenceNamespace,
    ) -> Result<rtdb_value::id::Iid> {
        use rtdb_fold_persisted::persisted::RetainedKeyCheck;

        let EntityId::Binary(key) = id else {
            return Err(Anomaly::from_code(crate::errors::SLICE_COORDINATE_MALFORMED, "A sliced row requires a binary key"));
        };
        let (iid, check) = crate::typed::placer::sliced_address(self.view.head.snapshot().lineage_keys(), class, namespace, table, key)?;
        let address = (table.clone(), iid);
        let retained = match self.checked.get(&address) {
            Some(held) => RetainedKeyCheck::Checked(*held),
            None => self.view.reads.retained_key_check(table, iid)?,
        };
        retained.require(check)?;
        self.checked.insert(address, check);
        Ok(iid)
    }

    /// Keys `id`'s row of a placed `table` at the place of its locality value, which `cells` holds for a put, so that
    /// every read and write of the row in this decision names that iid; a put after a delete at another place moves the
    /// row there ([`Reads::note_keyed`]). A row of a home table needs nothing.
    /// Refuses [`rtdb_value::id::PLACEMENT_LOCALITY`] for a delete or erase by id alone of a table placed by another
    /// column: its effect names the row by `_id`, from which staging cannot take the row's place.
    fn key_placed(&mut self, table: &TableRef, id: &EntityId, cells: Option<&StructFields<Value>>) -> Result<()> {
        let class = self.placement(table);
        if class.is_home() { return Ok(()); }
        if cells.is_none() && !class.placed_by_id() {
            return Err(Anomaly::from_code(rtdb_fold_persisted::errors::PLACEMENT_LOCALITY,
                format!("A delete or erase of {table} by _id alone names no locality value")));
        }
        let iid = if let Some(namespace) = self.tenancy_namespace(table) {
            self.check_sliced_address(table, id, &class, namespace)?
        } else {
            rtdb_fold_persisted::live::row_iid(self.view.head.snapshot().lineage_keys(), table, &class, id, cells)?
        };
        let write = if cells.is_some() { PlacedWrite::Put } else { PlacedWrite::Other };
        self.view.reads.note_keyed(table, id, iid, write)
    }

    /// Keys the delete of `id`'s row of `table` (SHARD-v1 §7), and returns the iid its effect deletes a row of a table
    /// placed by another column at: the place of `locality`, the locality value its [`RowEffect::DeletePlaced`] names; without
    /// one, the iid an earlier write of this decision keyed the row at, and otherwise refused
    /// [`rtdb_value::id::PLACEMENT_LOCALITY`]. A home table's row, and one of a table placed by id, are keyed as
    /// [`Self::key_placed`] keys them, and deleted by `_id`.
    fn key_placed_delete(&mut self, table: &TableRef, id: &EntityId, locality: Option<&EntityId>) -> Result<Option<rtdb_value::id::Iid>> {
        let class = self.placement(table);
        if let Some(namespace) = self.tenancy_namespace(table) {
            let iid = self.check_sliced_address(table, id, &class, namespace)?;
            self.view.reads.note_keyed(table, id, iid, PlacedWrite::Delete)?;
            return Ok(Some(iid));
        }
        if class.column().is_none_or(|column| column == "_id") {
            return self.key_placed(table, id, None).map(|()| None);
        }
        let keys = self.view.head.snapshot().lineage_keys();
        let iid = match locality.and_then(|locality| rtdb_value::id::RowIids::new(keys.table(table), class).of(id, Some(locality))) {
            Some(iid) => iid,
            None => self.view.reads.placed_iid(table, id).ok_or_else(|| Anomaly::from_code(rtdb_fold_persisted::errors::PLACEMENT_LOCALITY,
                format!("A delete or erase of {table} by _id alone names no locality value")))?,
        };
        self.view.reads.note_keyed(table, id, iid, PlacedWrite::Delete)?;
        Ok(Some(iid))
    }

    /// Keys the erase of `id`'s row of `table` (SHARD-v1 §7). A row of a table placed by another column is keyed at the
    /// place of `locality`, the locality value its [`RowEffect::ErasePlaced`] names; without one it is keyed only where an
    /// earlier write of this decision keyed it, and otherwise refused [`rtdb_value::id::PLACEMENT_LOCALITY`]. A home
    /// table's row, and one of a table placed by id, are keyed as [`Self::key_placed`] keys them.
    fn key_placed_erase(&mut self, table: &TableRef, id: &EntityId, locality: Option<&EntityId>) -> Result<()> {
        let class = self.placement(table);
        if let Some(namespace) = self.tenancy_namespace(table) {
            let iid = self.check_sliced_address(table, id, &class, namespace)?;
            return self.view.reads.note_placed(table, id, iid);
        }
        if class.column().is_none_or(|column| column == "_id") { return self.key_placed(table, id, None); }
        let keys = self.view.head.snapshot().lineage_keys();
        match locality.and_then(|locality| rtdb_value::id::RowIids::new(keys.table(table), class).of(id, Some(locality))) {
            Some(iid) => self.view.reads.note_placed(table, id, iid),
            None if self.view.reads.placed_iid(table, id).is_some() => Ok(()),
            None => Err(Anomaly::from_code(rtdb_fold_persisted::errors::PLACEMENT_LOCALITY,
                format!("An erase of {table} by _id alone names no locality value"))),
        }
    }

    /// Fixes `table`'s placement class. The class it holds already changes nothing; any other change is refused
    /// [`rtdb_value::id::PLACEMENT_IMMUTABLE`], as is placing a table that holds a definition or a row from before this
    /// transaction, or one this transaction wrote first.
    fn place(&mut self, table: &TableRef, class: &rtdb_value::id::PlacementClass) -> Result<()> {
        let held = self.placement(table);
        if held == *class { return Ok(()); }
        let immutable = |message: String| Anomaly::from_code(rtdb_fold_persisted::errors::PLACEMENT_IMMUTABLE, message);
        if !held.is_home() || class.is_home() {
            return Err(immutable(format!("Table {table} keeps the placement class it was declared with")));
        }
        if self.view.meta().definition(table, self.view.meta().head().basis).is_some()
            || self.touched.contains(table) || !self.entities(table)?.is_empty()
        {
            return Err(immutable(format!("Table {table} already holds rows or a definition at home, and its class is immutable")));
        }
        self.placements.insert(table.clone(), class.clone());
        self.effects.push(Effect::Place { table: table.clone(), placement: class.clone() });
        Ok(())
    }

    /// The decision: its metadata, which the head folds ahead of its rows (Pass B §3.4), then its row effects in
    /// decision order, then the tallies they moved. A definition takes effect at the transaction's start: a typed batch
    /// whose definition adds a column to a table it already put to is refused `IncompatibleDefinition`, and a visibility
    /// declared after rows is refused here, so a put is staged under the definition decision order gave it.
    pub(super) fn into_decided(mut self) -> Decided {
        self.effects.extend(std::mem::take(&mut self.counts).into_iter().map(|(group, count)| Effect::CountGroup { group, count }));
        self.effects.extend(std::mem::take(&mut self.census_indexes).into_iter()
            .filter(|(_, rows)| !rows.is_empty())
            .map(|(table, rows)| Effect::CensusIndex { table, rows }));
        Decided { metadata: self.metadata, effects: self.effects }
    }

    fn terms(&self) -> Cut {
        self.cut
    }

    /// Sets `definition` of `table` at the arm's cut, above the head's history floor, as staging the record folds it.
    fn define(&mut self, table: &TableRef, definition: &BranchTable) -> Result<()> {
        let namespace = self.tenancy_namespace(table).filter(|_| !definition.dropped);
        self.define_qualified(table, definition, namespace)
    }

    fn define_qualified(
        &mut self, table: &TableRef, definition: &BranchTable, namespace: Option<rtdb_typed::fence::FenceNamespace>,
    ) -> Result<()> {
        let floor = self.view.head.catalog().fold().read_floor();
        if let Some(namespace) = namespace {
            let qualifiers = rtdb_fold_persisted::history::SlicedDefinitions::new([(0, namespace)].into());
            self.meta = self.meta.with_table_definitions(&[(table.clone(), definition.clone())], qualifiers.as_ref(), floor)?;
            self.metadata.define_sliced(table.clone(), definition.clone(), namespace)?;
        } else {
            self.meta = self.meta.define(table.clone(), definition.clone(), floor)?;
            self.metadata.define(table.clone(), definition.clone());
        }
        Ok(())
    }

    fn own(&mut self, table: &TableRef, id: &EntityId) -> &mut Own {
        self.own.entry((table.clone(), id.clone())).or_default()
    }

    /// Applies a branch's catalog effects, then its row effects (Pass E §3.2): a definition takes effect at the
    /// transaction's start.
    pub(super) fn execute(&mut self, effects: &Effects, visibility: &DecisionVisibility) -> Result<()> {
        if effects.tables().any(crate::typed::hold_places::is_legal_hold_storage) {
            return Err(Anomaly::from_code(crate::errors::SYSTEM_TABLE, "Legal hold storage requires the typed hold judge"));
        }
        if effects.tables().any(|table| rtdb_typed::model::TableName::new(&table.schema, &table.table)
            .is_some_and(|table| rtdb_typed::erase::binding::is_system_table(&table)))
        {
            return Err(write_scope_error());
        }
        let cut = self.terms();
        for effect in &effects.catalog {
            self.execute_catalog(effect, false)?;
        }
        for effect in &effects.rows {
            if let RowEffect::Put { rows, .. } = effect
                && rows.iter().any(|row| match row.cells.get(rtdb_typed::model::UNITS) {
                    Some(Cell::Value(units)) => erased_units::row_units(Some(units))
                        .iter().any(|unit| rtdb_typed::erase::binding::BoundUnit::from_bytes(unit).is_some()),
                    _ => false,
                })
            {
                return Err(write_scope_error());
            }
            self.execute_row(effect, cut, visibility)?;
        }
        self.fold_tallies()
    }

    pub(super) fn execute_adapter(&mut self, ops: &[super::adapter_resolve::LoweredOp], request_key: &[u8], attempt: Option<FreezeAttempt>) -> Result<()> {
        let cut = self.terms();
        for op in ops {
            match op {
                super::adapter_resolve::LoweredOp::Catalog(effect) => self.execute_catalog(effect, true)?,
                super::adapter_resolve::LoweredOp::TypedStorage { table, columns, namespace } => self.define_typed_storage(table, columns, *namespace)?,
                super::adapter_resolve::LoweredOp::Row(effect) => {
                    if let RowEffect::Put { table, rows, .. } = effect
                        && let Some(name) = rtdb_typed::model::TableName::new(&table.schema, &table.table)
                        && let Some(def) = rtdb_typed::erase::binding::system_definition(&name)
                    {
                        let def = rtdb_typed::model::Defined::fresh(def);
                        for row in rows {
                            super::adapter_resolve::require_vacant_unit_binding(self.view, &def, &row.id, cut.system_time)?;
                        }
                    }
                    self.execute_row(effect, cut, &DecisionVisibility::unrestricted())?;
                }
                super::adapter_resolve::LoweredOp::EraseVersions { table, id, versions, ends_visible, .. } => {
                    self.erase_definition(table)?;
                    self.remember(table, id)?;
                    let iid = self.view.reads.entity_iid(table, id)?;
                    let kept_counts = if *ends_visible { self.kept_counts(table, id, iid, versions)? } else { BTreeSet::new() };
                    self.effects.push(Effect::EraseVersions {
                        table: table.clone(),
                        id: id.clone(),
                        iid,
                        versions: versions.clone(),
                        ends_visible: *ends_visible,
                        kept_counts,
                    });
                    self.touched.insert(table.clone());
                }
                super::adapter_resolve::LoweredOp::CloseUnits(units) => {
                    for unit in units {
                        self.close_unit(unit, request_key, attempt)?;
                    }
                }
                super::adapter_resolve::LoweredOp::FoldExpired { table, place, projection, events } => {
                    if !super::adapter_resolve::verify_expiry_transfers(self.view, table, *projection, events, cut.system_time)? {
                        return Err(super::db_writer::kept_event_forged("An expiry fold names a different event than its ordered predecessor"));
                    }
                    self.effects.push(Effect::FoldExpired {
                        table: table.clone(), place: place.clone(), projection: *projection, events: events.clone(),
                    });
                }
            }
        }
        self.fold_tallies()
    }

    pub(super) fn record_binding_premises(
        &mut self, verdicts: &[rtdb_typed::erase::binding::CarrierBinding],
        local: Option<rtdb_format::log_record::shard::ShardId>,
    ) -> Result<()> {
        use rtdb_typed::erase::binding::CarrierBindingVerdict;

        let mut lineage = Vec::new();
        let placement = self.meta.shard_placement();
        let placed = placement.registers_units();
        let verdicts: Vec<_> = verdicts.iter().filter_map(|verdict| match &verdict.verdict {
            CarrierBindingVerdict::LineageAttach(attach) => {
                if !lineage.contains(&attach) { lineage.push(attach); }
                None
            }
            CarrierBindingVerdict::Binding { decision, adopted_from } if placed || adopted_from.is_some() =>
                Some((verdict, *decision, *adopted_from)),
            CarrierBindingVerdict::Binding { .. } => None,
        }).collect();
        self.effects.extend(lineage.into_iter().map(|attach| Effect::LineageAttach(attach.clone())));
        if verdicts.is_empty() { return Ok(()); }
        let carriers: BTreeSet<_> = verdicts.iter().map(|(verdict, _, _)| &verdict.carrier).collect();
        let mut cells_by_key = BTreeMap::new();
        for effect in &self.effects {
            let Effect::Put { table, cells, .. } = effect else { continue; };
            let Some(Value::Binary(bytes)) = cells.get("_id") else { continue; };
            let key = rtdb_typed::submit::Key { table: table.clone(), bytes: bytes.clone().into() };
            if carriers.contains(&key) {
                let cell = self.registered_cell(table, &EntityId::Binary(bytes.clone()), cells)?;
                cells_by_key.insert(key, cell);
            }
        }
        let mut recorded = BTreeSet::new();
        for (verdict, decision, adopted_from) in verdicts {
            let carrier = *cells_by_key.get(&verdict.carrier).ok_or_else(super::invalid_record)?;
            let point = verdict.point;
            let premise = if !placed || adopted_from.is_some() {
                None
            } else if local.is_some_and(|local| placement.owner(carrier).shard == local) {
                placement.unit_scopes().binding_at(&point, carrier.place())
            } else {
                self.view.reads.binding_premise(point, carrier)?
            };
            if premise != Some(decision.unit()) && recorded.insert((carrier, point, adopted_from)) {
                self.effects.push(Effect::BindingPremise { carrier, point, decision, adopted_from });
            }
        }
        Ok(())
    }

    /// Derive the carry from the exact version the erase ends, using the table generation's committed coverage.
    fn kept_counts(
        &self, table: &TableRef, row_id: &EntityId, iid: rtdb_value::id::Iid, versions: &[rtdb_fold_core::erasure::EraseMark],
    ) -> Result<BTreeSet<super::db_writer::KeptCount>> {
        use crate::typed::cells;
        use rtdb_typed::{index_projection, model::TableName};
        use rtdb_index::{derive::ProjectableImage, kept_total::KeptEvent};

        let Some(name) = TableName::new(&table.schema, &table.table) else { return Ok(BTreeSet::new()); };
        let id = EntityId::Binary(cells::definition_id(&name));
        let Some(stored) = self.row(&cells::definitions(), &id, self.cut.system_time)?.and_then(|row| row.cells)
            else { return Ok(BTreeSet::new()); };
        let defined = cells::decode_definition(&stored)?;
        let kept: Vec<_> = index_projection::maintained_keys(&defined, 0, self.cut.system_time.0)
            .filter(|(_, projection, _, _)| index_projection::keeps_on_erase(projection)).collect();
        if kept.is_empty() { return Ok(BTreeSet::new()); }
        let Some(visible) = self.row(table, row_id, self.cut.system_time)? else { return Ok(BTreeSet::new()); };
        let Some(stored) = visible.cells.as_ref() else { return Ok(BTreeSet::new()); };
        let deadline = if defined.def.expires { cells::expiry(stored)? } else { None };
        if deadline.is_some_and(|expiry| expiry <= self.cut.system_time.0) { return Ok(BTreeSet::new()); }
        let forged = || super::db_writer::kept_event_forged("A kept transfer could not identify its erased predecessor");
        let EntityId::Binary(key) = row_id else { return Err(forged()); };
        let (place, _) = rtdb_value::place::split_key(key).ok_or_else(forged)?;
        let placement = self.meta.shard_placement();
        let events = self.view.reads.point(table, iid)?;
        let source = events.iter().find(|source| source.system_from == visible.system_from && source.valid_time == visible.valid
            && super::db_writer::event_version(source) == visible.position
            && matches!(&source.operation, rtdb_format::event::StoredOperation::Put(cells) if cells == stored)).ok_or_else(forged)?;
        let version = rtdb_fold_persisted::index::derive::version_of(source);
        if !versions.iter().any(|mark| mark.time == visible.system_from && mark.version == version.version && mark.ordinal == version.ordinal) {
            return Err(forged());
        }
        let image = index_projection::Image { row: cells::row(&defined, key, visible.valid, stored)?, version };
        let generation = self.meta.table(table).ok_or_else(forged)?.generation;
        kept.into_iter().map(|(name, projection, added, section)| {
            let group = index_projection::kept_group(&defined, &projection, &image.project(added))?;
            let event = Some(KeptEvent {
                database: self.cut.basis.database_id(), ended_at: self.cut.basis.position(),
                owner: placement.owner(super::db_writer::kept_event_cell(self.view.head, table, iid)).shard.0,
                table: table.clone(), generation, projection: section.identity, place: place.to_vec(), row: iid.0,
                version: (version.system_from, version.version, version.ordinal), deadline,
            });
            Ok(super::db_writer::KeptCount { index: name.to_owned(), projection: section.identity, event, group })
        }).collect()
    }

    /// Records that this decision is a fork family member's resolution of `erase`: the record owes the member's own
    /// ledger entry naming the erase it resolves, with the versions its `EraseVersions` name.
    ///
    /// In a member that scopes its erases the resolution is its derived erase (SHARD-v2 §5.1 K12): a write-free scoped `Xact`
    /// whose units' anchors stand frozen under its plan at the predecessor and close in it, as an erase by unit's do.
    pub(super) fn resolve_family(&mut self, erase: &rtdb_fold_core::erasure::FamilyErase, request_key: &[u8],
        attempt: Option<FreezeAttempt>,
    ) -> Result<()> {
        if self.meta.shard_placement().scopes_erasure() {
            for unit in erase.anchor_keys()? {
                self.close_scoped_anchor(unit, request_key, attempt)?;
            }
        }
        self.effects.push(Effect::FamilyErase { issuer: erase.issuer, position: erase.position, units: erase.units.iter().copied().collect() });
        Ok(())
    }

    fn close_scoped_anchor(&mut self, unit: rtdb_value::unit_digest::UnitAnchorKey, request_key: &[u8],
        attempt: Option<FreezeAttempt>,
    ) -> Result<()> {
        let digest = unit.digest().0;
        let anchor = self.view.reads.anchor(&unit)?.unwrap_or_default();
        if anchor.closed.is_none() && !self.view.head.snapshot().lineage_erasures().closes_on_member(&digest)
            && !self.meta.shard_placement().is_unit_erased(&digest)
        {
            let plan = crate::anchors::scoped_plan(request_key);
            let attempt = attempt.filter(|attempt| anchor.frozen_under(&plan, *attempt)).ok_or_else(||
                Anomaly::from_code(rtdb_fold_persisted::errors::UNIT_ERASING,
                    "An erase's freeze no longer stands under its attempt; the erase must freeze again"))?;
            self.effects.push(Effect::Anchor {
                unit, change: AnchorChange::Close { plan, at: self.cut.basis.position(), attempt: AnchorAttempt::Known(attempt) },
            });
        }
        self.closing.insert(digest);
        Ok(())
    }

    /// Closes a unit at this decision, at its anchor for a placed member or in the one writer's marker table.
    fn close_unit(&mut self, unit: &[u8], request_key: &[u8], attempt: Option<FreezeAttempt>) -> Result<()> {
        if self.meta.shard_placement().scopes_erasure() {
            return self.close_scoped_anchor(rtdb_value::unit_digest::UnitAnchorKey::of(unit)?, request_key, attempt);
        }
        let id = erased_units::marker_id(unit);
        let cells = StructFields::from([("_id".to_owned(), id.as_value())]);
        self.write(&erased_units::marker_table(), id, Interval::ALL, Some((cells, None)))
    }

    fn execute_row(&mut self, effect: &RowEffect, cut: Cut, visibility: &DecisionVisibility) -> Result<()> {
        match effect {
            RowEffect::Put { table, rows, if_absent } => {
                let definition = self.write_definition(table)?;
                for row in rows {
                    let (valid, cells, expires_at) = self.put_cells(table, &definition, row)?;
                    self.key_placed(table, &row.id, Some(&cells))?;
                    // No write lands a row carrying a unit an erase ordered at or before this decision closed.
                    let units = erased_units::row_units(cells.get(rtdb_typed::model::UNITS));
                    rtdb_typed::erase::check_units(&*self, units.iter().map(Vec::as_slice))?;
                    // The first write of a unit into a place at the owner of the row's cell attaches it (SHARD-v2 §5.1 K3).
                    let cell = self.registered_cell(table, &row.id, &cells)?;
                    self.register_units(cell, &units)?;
                    if *if_absent && self.present(table, &row.id, valid, visibility)? {
                        return Err(Anomaly::from_code(crate::errors::ALREADY_PRESENT, "The put overlaps an existing row"));
                    }
                    self.write(table, row.id.clone(), valid, Some((cells, expires_at)))?;
                }
            }
            RowEffect::Delete { table, ids, valid } => {
                let definition = self.write_definition(table)?;
                if definition.visibility.is_some() && !valid.is_some_and(ValidTime::is_literal) {
                    return Err(labelled_time_error());
                }
                let valid = effective_valid(*valid, cut.system_time)?;
                for id in ids {
                    let placed = self.key_placed_delete(table, id, None)?;
                    self.authorize_write(table, id, valid, &definition, None)?;
                    if let Some(iid) = placed {
                        self.delete_at(table, id.clone(), iid, valid)?;
                        continue;
                    }
                    self.write(table, id.clone(), valid, None)?;
                }
            }
            RowEffect::DeletePlaced { table, rows, valid } => {
                let definition = self.write_definition(table)?;
                if definition.visibility.is_some() && !valid.is_some_and(ValidTime::is_literal) {
                    return Err(labelled_time_error());
                }
                let valid = effective_valid(*valid, cut.system_time)?;
                for row in rows {
                    let placed = self.key_placed_delete(table, &row.id, Some(&row.locality))?;
                    self.authorize_write(table, &row.id, valid, &definition, None)?;
                    match placed {
                        Some(iid) => self.delete_at(table, row.id.clone(), iid, valid)?,
                        None => self.write(table, row.id.clone(), valid, None)?,
                    }
                }
            }
            RowEffect::Erase { table, ids, .. } => {
                let definition = self.erase_definition(table)?;
                for id in ids {
                    self.key_placed_erase(table, id, None)?;
                    self.erase_entity(table, id, &definition)?;
                }
            }
            RowEffect::ErasePlaced { table, rows, .. } => {
                let definition = self.erase_definition(table)?;
                for row in rows {
                    self.key_placed_erase(table, &row.id, Some(&row.locality))?;
                    self.erase_entity(table, &row.id, &definition)?;
                }
            }
        }
        Ok(())
    }

    fn execute_catalog(&mut self, effect: &CatalogEffect, typed: bool) -> Result<()> {
        match effect {
            CatalogEffect::Declare { table, change: Declaration::Place(class) } => {
                self.require_unrestricted()?;
                validate_table(table)?;
                if typed { class.validate_catalog()?; } else { class.validate()?; }
                self.place(table, class)
            }
            CatalogEffect::Declare { table, change } => {
                self.require_unrestricted()?;
                self.fold_tallies()?;
                self.declare(table, change)
            }
        }
    }

    /// A put's valid interval, its stored cells (with `_id` and the written basis), and when the table's TTL expires it.
    fn put_cells(&mut self, table: &TableRef, definition: &BranchTable, row: &Row)
        -> Result<(Interval, StructFields<Value>, Option<Timestamp>)>
    {
        let cut = self.terms();
        if let Some(visibility) = &definition.visibility
            && !matches!(row.cells.get(&visibility.column), Some(Cell::Value(_)))
        {
            return Err(invalid_label());
        }
        if definition.visibility.is_some() && (!row.valid.is_some_and(ValidTime::is_literal)
            || row.cells.values().any(|cell| !matches!(cell, Cell::Value(_))))
        {
            return Err(labelled_time_error());
        }
        let valid = effective_valid(row.valid, cut.system_time)?;
        let resolve = |(name, value): (&String, &Cell)| (name.clone(), value.resolve(cut));
        let mut cells = if row.cells.keys().is_sorted() {
            row.cells.iter().map(resolve).collect::<StructFields<_>>()
        } else {
            row.cells.sorted().into_iter().map(resolve).collect()
        };
        if cells.contains_key("_id") {
            return Err(Anomaly::from_code(rtdb_fold_persisted::errors::RESERVED_FIELD, "The put supplies its ID separately"));
        }
        definition.schema.admit_key(&row.id)?;
        validate_cells(definition, &cells)?;
        cells.insert("_id".into(), row.id.as_value());
        let expires_at = definition.ttl_micros.map(|ttl| expiry(cut.system_time, ttl)).transpose()?;
        self.authorize_write(table, &row.id, valid, definition, Some(&cells))?;
        Ok((valid, cells, expires_at))
    }

    /// A put that expires inside its valid interval is a put up to the expiry and a delete after it.
    fn write(&mut self, table: &TableRef, id: EntityId, valid: Interval, put: Option<(StructFields<Value>, Option<Timestamp>)>) -> Result<()> {
        self.remember(table, &id)?;
        let system_from = self.cut.system_time;
        let position = Some(self.cut.basis.position());
        let mut writes = Vec::new();
        match put {
            Some((mut cells, expires_at)) => {
                cells.insert(SystemColumn::WrittenBasis.name().into(), Value::Binary(self.cut.basis.to_bytes().to_vec()));
                let until = expires_at.map_or(valid.upper(), |at| at.clamp(valid.lower(), valid.upper()));
                if until > valid.lower() {
                    writes.push((Interval::new(valid.lower(), until)?, Some(cells)));
                }
                if until < valid.upper() {
                    writes.push((Interval::new(until, valid.upper())?, None));
                }
            }
            None => writes.push((valid, None)),
        }
        let by_column = self.placement(table).column().is_some_and(|column| column != "_id");
        for (valid, cells) in writes {
            self.own(table, &id).versions.insert(0, Version { system_from, position, valid, cells: cells.clone() });
            self.effects.push(match cells {
                Some(cells) => Effect::Put { table: table.clone(), valid, cells },
                // A row of a table placed by another column is deleted at the iid the decision keyed it at (the TTL's
                // trailing delete follows its put), as `delete_at` deletes it: staging cannot take its place from `_id`.
                None if by_column => Effect::DeletePlaced { table: table.clone(), id: id.clone(), iid: self.view.reads.entity_iid(table, &id)?, valid },
                None => Effect::Delete { table: table.clone(), id: id.clone(), valid },
            });
        }
        self.touched.insert(table.clone());
        Ok(())
    }

    /// Deletes `id`'s row of a table placed by another column over `valid` at `iid`, where this decision keyed it:
    /// [`Self::write`]'s delete, named by the iid staging cannot take from `_id` alone.
    fn delete_at(&mut self, table: &TableRef, id: EntityId, iid: rtdb_value::id::Iid, valid: Interval) -> Result<()> {
        self.remember(table, &id)?;
        let system_from = self.cut.system_time;
        let position = Some(self.cut.basis.position());
        self.own(table, &id).versions.insert(0, Version { system_from, position, valid, cells: None });
        self.effects.push(Effect::DeletePlaced { table: table.clone(), id, iid, valid });
        self.touched.insert(table.clone());
        Ok(())
    }

    /// Erases `id`'s row of `table`, keyed already, once its visibility labels authorize it.
    fn erase_entity(&mut self, table: &TableRef, id: &EntityId, definition: &BranchTable) -> Result<()> {
        if let Some(visibility) = &definition.visibility {
            let labels = self.history(table, id)?.iter()
                .filter_map(|version| visibility.label(version.cells.as_ref()?))
                .map(<[u8]>::to_vec).collect();
            self.authorize_labels(definition, labels)?;
        }
        self.erase(table, id)
    }

    /// Erases `id`'s row of `table`. A row of a table placed by another column is erased by the iid the decision keyed
    /// it at, since staging cannot take its place from `_id` alone; every other row by its `_id`.
    fn erase(&mut self, table: &TableRef, id: &EntityId) -> Result<()> {
        self.remember(table, id)?;
        let own = self.own(table, id);
        own.erased = true;
        own.versions.clear();
        let effect = match self.placement(table).column() {
            Some(column) if column != "_id" => Effect::EraseIid { table: table.clone(), id: id.clone(), iid: self.view.reads.entity_iid(table, id)? },
            _ => Effect::Erase { table: table.clone(), id: id.clone() },
        };
        self.effects.push(effect);
        self.touched.insert(table.clone());
        Ok(())
    }

    fn present(&self, table: &TableRef, id: &EntityId, valid: Interval, visibility: &DecisionVisibility) -> Result<bool> {
        let history = self.history(table, id)?;
        let mut present = false;
        for at in endpoints(&history, valid).into_iter().filter(|at| *at < valid.upper()) {
            if let Some(version) = visible(&history, at) {
                super::decide::require_version(visibility, &self.meta, table, version)?;
                present = true;
            }
        }
        Ok(present)
    }

    fn require_unrestricted(&self) -> Result<()> {
        if self.scope.is_some() { return Err(write_scope_error()); }
        Ok(())
    }

    fn authorize_write(&mut self, table: &TableRef, id: &EntityId, valid: Interval,
                       definition: &BranchTable, cells: Option<&StructFields<Value>>) -> Result<()> {
        let Some(visibility) = &definition.visibility else { return Ok(()); };
        let history = self.history(table, id)?;
        let mut labels = endpoints(&history, valid).into_iter().filter(|at| *at < valid.upper())
            .filter_map(|at| visible(&history, at))
            .filter_map(|version| visibility.label(version.cells.as_ref()?))
            .map(<[u8]>::to_vec).collect::<BTreeSet<_>>();
        if let Some(cells) = cells {
            labels.insert(visibility.label(cells).ok_or_else(invalid_label)?.to_vec());
        }
        self.authorize_labels(definition, labels)
    }

    fn authorize_labels(&mut self, definition: &BranchTable, labels: BTreeSet<Vec<u8>>) -> Result<()> {
        if self.scope.is_some_and(|scope| labels.is_empty() || !labels.is_subset(&scope.write)) {
            return Err(write_scope_error());
        }
        self.affected_labels.extend(labels);
        self.single_label |= definition.single_label_per_tx;
        if self.single_label && self.affected_labels.len() > 1 {
            return Err(Anomaly::from_code(crate::errors::MIXED_VISIBILITY_LABELS, "The transaction must use a single visibility label"));
        }
        Ok(())
    }

    fn definition(&self, table: &TableRef) -> Result<BranchTable> {
        validate_table(table)?;
        let definition = self.meta.definition(table, self.cut.basis).cloned().unwrap_or_default();
        if definition.dropped {
            return Err(Anomaly::from_code(crate::errors::UNKNOWN_TABLE, "The table has been dropped"));
        }
        Ok(definition)
    }

    /// A table's first schema declaration must admit every row version it already holds.
    fn require_history_conforms(&self, table: &TableRef, declared: &BranchTable) -> Result<()> {
        for (id, history) in self.entities(table)? {
            for version in history {
                let Some(cells) = version.clear_cells() else { continue; };
                declared.schema.admit_key(&id)
                    .and_then(|()| validate_cells(declared, &cells))
                    .map_err(|error| Anomaly::from_code(crate::errors::SCHEMA_HISTORY, format!("Existing rows do not conform to the declared schema: {}", error.message.unwrap_or_default())))?;
            }
        }
        Ok(())
    }

    /// The definition an erase of `table` runs under: a dropped table's too, whose history still reads as of a cut
    /// before the drop.
    fn erase_definition(&self, table: &TableRef) -> Result<BranchTable> {
        validate_table(table)?;
        let definition = self.meta.definition(table, self.cut.basis).cloned().unwrap_or_default();
        if self.scope.is_some() && definition.visibility.is_none() {
            return Err(write_scope_error());
        }
        Ok(definition)
    }

    fn write_definition(&self, table: &TableRef) -> Result<BranchTable> {
        let definition = self.definition(table);
        if self.scope.is_some() && !definition.as_ref().is_ok_and(|def| def.visibility.is_some()) {
            return Err(write_scope_error());
        }
        definition
    }

    /// Installs the backing storage of a typed table or index without applying the document-schema key contract.
    /// Typed keys and user columns are admitted against their registry row.
    fn define_typed_storage(
        &mut self, table: &TableRef, columns: &StructFields<LogicalType>, namespace: Option<rtdb_typed::fence::FenceNamespace>,
    ) -> Result<()> {
        self.require_unrestricted()?;
        validate_table(table)?;
        self.fold_tallies()?;
        let mut definition = self.meta.definition(table, self.cut.basis).cloned().unwrap_or_default();
        definition.schema.widen(columns)?;
        if std::mem::take(&mut definition.dropped) {
            definition.history = rtdb_fold_persisted::meta::HistoryAccess::Current;
        }
        definition.erasable = true;
        self.define_qualified(table, &definition, namespace)?;
        self.declared.insert(table.clone());
        Ok(())
    }

    fn declare(&mut self, table: &TableRef, change: &Declaration) -> Result<()> {
        validate_table(table)?;
        let cut = self.terms();
        let previous = self.meta.table(table).cloned();
        let mut definition = self.meta.definition(table, self.cut.basis).cloned().unwrap_or_default();
        if definition.dropped && !matches!(change, Declaration::Schema(_)) {
            return Err(Anomaly::from_code(crate::errors::UNKNOWN_TABLE, "Redeclaring a dropped table requires its schema"));
        }
        match change {
            Declaration::Schema(columns) => {
                for name in columns.keys().filter(|name| *name != "_id") {
                    validate_column(name)?;
                }
                let schema = definition.schema.declare(columns)?;
                if let Some(visibility) = &definition.visibility {
                    validate_label_column(&schema, visibility)?;
                }
                if std::mem::take(&mut definition.dropped) {
                    // The dropped table's erasability and history access were its history's; the table declared anew declares its own.
                    definition.erasable = false;
                    definition.history = rtdb_fold_persisted::meta::HistoryAccess::Current;
                } else if !definition.schema.is_declared() {
                    self.require_history_conforms(table, &BranchTable { schema: schema.clone(), ..definition.clone() })?;
                }
                definition.schema = schema;
            }
            Declaration::Index(index) => {
                if index.name.is_empty() {
                    return Err(Anomaly::from_code(crate::errors::INVALID_INDEX, "An index needs a name"));
                }
                let columns = index.columns().collect::<BTreeSet<_>>();
                if columns.len() != 1 + index.additional_columns.len() {
                    return Err(Anomaly::from_code(crate::errors::INVALID_INDEX, "Index columns must be distinct"));
                }
                for name in columns.into_iter().filter(|name| *name != "_id") {
                    validate_column(name)?;
                }
                if self.meta.tables(self.cut.basis).any(|(other, definition)| {
                    (other != table && definition.indexes.contains_key(&index.name))
                        || definition.side_indexes.contains_key(&index.name)
                        || definition.staged_side_indexes.contains_key(&index.name)
                }) {
                    return Err(Anomaly::from_code(crate::errors::INDEX_EXISTS, "An index with that name already covers another table"));
                }
                if definition.indexes.get(&index.name).is_some_and(|old| old != index) {
                    return Err(Anomaly::from_code(crate::errors::INDEX_EXISTS, "An index with that name already has a different definition"));
                }
                if !index.is_compound() {
                    for (_, history) in self.entities(table)? {
                        for cells in history.iter().filter_map(|version| version.cells.as_ref()) {
                            if let Some(cell) = cells.get(&index.column) {
                                validate_index_key(&index.column, cell)?;
                            }
                        }
                    }
                }
                definition.indexes.insert(index.name.clone(), index.clone());
            }
            Declaration::SideIndex(side) => {
                rtdb_format::derived::IndexDeclaration::validate_name(&side.name)?;
                if !(1..=16).contains(&side.columns.len())
                    || side.columns.iter().collect::<BTreeSet<_>>().len() != side.columns.len()
                {
                    return Err(Anomaly::from_code(crate::errors::INVALID_INDEX, "A side index requires 1 to 16 distinct stored columns"));
                }
                for column in side.columns.iter().chain(&side.partition_columns) {
                    validate_column(column)?;
                }
                if self.meta.tables(self.cut.basis).any(|(other, definition)| {
                    definition.indexes.contains_key(&side.name)
                        || (other != table && (definition.side_indexes.contains_key(&side.name)
                            || definition.staged_side_indexes.contains_key(&side.name)))
                }) {
                    return Err(Anomaly::from_code(crate::errors::INDEX_EXISTS, "An index with that name already has a different definition"));
                }
                let next = rtdb_format::derived::IndexDeclaration {
                    table: table.clone(),
                    name: side.name.clone(),
                    kind: side.kind.clone(),
                    columns: side.columns.clone(),
                    partition_columns: side.partition_columns.clone(),
                    generation: cut.basis.position(),
                    spec: side.spec.clone(),
                };
                if let Some(prior) = definition.side_indexes.get(&side.name) {
                    if side.prepare.is_some() || !prior.same_definition(&next) {
                        return Err(Anomaly::from_code(crate::errors::INDEX_EXISTS, "An active index already uses this name"));
                    }
                    return Ok(());
                }
                let held = definition.staged_side_indexes.get(&side.name)
                    .filter(|stage| stage.lease.valid_at(cut.system_time.0));
                if let Some(lease) = &side.prepare {
                    if !lease.valid_at(cut.system_time.0) || !rtdb_fold_persisted::index::sql::maintained_kind(&next.kind) {
                        return Err(Anomaly::from_code(crate::errors::INVALID_INDEX, "Index preparation requires a maintained projection and a live lease"));
                    }
                    if held.is_some_and(|prior| prior.lease.owner != lease.owner) {
                        return Err(Anomaly::from_code(crate::errors::SQL_INDEX_BUILDING, "Another owner holds this index stage"));
                    }
                    rtdb_fold_persisted::index::sql::targets(&next, definition.generation)?;
                    definition.staged_side_indexes.insert(side.name.clone(), rtdb_fold_persisted::meta::SideIndexStage {
                        declaration: next, lease: lease.clone(),
                    });
                } else {
                    if held.is_some_and(|prior| !prior.declaration.same_definition(&next)) {
                        return Err(Anomaly::from_code(crate::errors::INDEX_EXISTS, "An index with that name already has a different staged definition"));
                    }
                    definition.staged_side_indexes.remove(&side.name);
                    definition.side_indexes.insert(side.name.clone(), next);
                }
            }
            Declaration::Ttl(ttl) => {
                if definition.visibility.is_some() && ttl.is_some() { return Err(labelled_time_error()); }
                if let Some(ttl) = ttl { expiry(cut.system_time, *ttl)?; }
                definition.ttl_micros = *ttl;
            }
            Declaration::Constraint { name, range } => {
                if name.is_empty() {
                    return Err(Anomaly::from_code(crate::errors::INVALID_CONSTRAINT, "A constraint needs a name"));
                }
                if let Some(range) = range {
                    if &range.table != table || !definition.indexes.contains_key(&range.index) {
                        return Err(Anomaly::from_code(crate::errors::INVALID_CONSTRAINT, "Declare the constraint's range index on the same table"));
                    }
                    if definition.grouped_constraints.contains_key(name) {
                        return Err(Anomaly::from_code(crate::errors::CONSTRAINT_EXISTS, "The name belongs to a grouped constraint"));
                    }
                    definition.constraints.insert(name.clone(), range.clone());
                } else {
                    definition.constraints.remove(name);
                    definition.grouped_constraints.remove(name);
                }
            }
            Declaration::GroupedConstraint { name, rule } => {
                if name.is_empty() || rule.prefix_bytes == Some(0) {
                    return Err(Anomaly::from_code(crate::errors::INVALID_CONSTRAINT, "A grouped constraint needs a name and a positive prefix width"));
                }
                validate_column(&rule.column)?;
                for column in rule.equals.keys() { validate_column(column)?; }
                if definition.constraints.contains_key(name) {
                    return Err(Anomaly::from_code(crate::errors::CONSTRAINT_EXISTS, "The name belongs to a range constraint"));
                }
                definition.grouped_constraints.insert(name.clone(), rule.clone());
            }
            Declaration::Drop => definition = BranchTable {
                generation: cut.basis.position(), dropped: true, erasable: definition.erasable,
                visibility: definition.visibility, single_label_per_tx: definition.single_label_per_tx,
                history: definition.history,
                ..BranchTable::default()
            },
            Declaration::Visibility(visibility) => {
                if let Some(builtin) = Visibility::builtin(table) {
                    if builtin == visibility { return Ok(()); }
                    return Err(Anomaly::from_code(crate::errors::VISIBILITY_DECLARATION, "The kernel table keeps its visibility column"));
                }
                validate_label_column(&definition.schema, visibility)?;
                if definition.ttl_micros.is_some() { return Err(labelled_time_error()); }
                if definition.visibility.as_ref() != Some(visibility) {
                    if definition.visibility.is_some() || !self.entities(table)?.is_empty() {
                        return Err(Anomaly::from_code(crate::errors::VISIBILITY_DECLARATION, "Declare a stable visibility column before writing the table"));
                    }
                    definition.visibility = Some(visibility.clone());
                }
            }
            Declaration::Erasable => definition.erasable = true,
            Declaration::History(access) => definition.history = *access,
            Declaration::DropIndex(name) => {
                if definition.constraints.values().any(|range| range.index == *name) {
                    return Err(Anomaly::from_code(crate::errors::INDEX_IN_USE, "A constraint of the table ranges over the index"));
                }
                if definition.indexes.remove(name).is_none() && definition.side_indexes.remove(name).is_none()
                    && definition.staged_side_indexes.remove(name).is_none()
                {
                    return Err(Anomaly::from_code(crate::errors::UNKNOWN_INDEX, "The table has no index of that name"));
                }
            }
            Declaration::Place(_) => return Err(Anomaly::from_code(crate::errors::PLACEMENT_DECLARATION, "A placement is fixed apart from the table's definition")),
            Declaration::SingleLabelPerTx => {
                if definition.visibility.is_none() {
                    return Err(Anomaly::from_code(crate::errors::VISIBILITY_COLUMN_REQUIRED, "The table requires a visibility column"));
                }
                definition.single_label_per_tx = true;
                if self.affected_labels.len() > 1 {
                    return Err(Anomaly::from_code(crate::errors::MIXED_VISIBILITY_LABELS, "The transaction must use a single visibility label"));
                }
                self.single_label = true;
            }
        }
        self.define(table, &definition)?;
        self.count_declared_groups(table, previous.as_ref(), &definition)?;
        self.recount_declared_indexes(table, &definition)?;
        self.declared.insert(table.clone());
        Ok(())
    }

    pub(super) fn check_constraints(&self, visibility: &DecisionVisibility) -> Result<()> {
        let cut = self.terms();
        let constrained = self.meta.tables(self.cut.basis)
            .filter(|(table, definition)| {
                !definition.constraints.is_empty() && (self.declared.contains(*table) || self.touched.contains(*table))
            })
            .map(|(table, definition)| (table.clone(), definition.clone()))
            .collect::<Vec<_>>();
        for (table, _) in &constrained {
            require_constraint_clearance(visibility, self.meta.visibility(table).is_some(), None)?;
        }
        self.check_grouped_clearance(visibility)?;
        for (_, definition) in constrained {
            for range in definition.constraints.values() {
                if !self.count_at_most(range, cut.system_time)? {
                    return Err(Anomaly::capacity_exceeded());
                }
            }
        }
        self.check_grouped_counts()
    }
}

fn require_constraint_clearance(visibility: &DecisionVisibility, governed: bool, fixed_label: Option<&[u8]>) -> Result<()> {
    visibility.require(governed, fixed_label).map_err(|_| constraint_above_writer())
}

/// The R45 refusal of a writer whose clearance does not dominate a SQL constraint's domain, identity-free. A typed bound's writer is
/// never refused so: one the bound is above owes its spend as debt (SHARD-v2 R59).
fn constraint_above_writer() -> Anomaly {
    use rtdb_value::error::{ForbiddenKind, Kind};
    Anomaly::from_code(Kind::Forbidden(ForbiddenKind::ConstraintAboveWriter).code(), "The constraint is above the writer")
}

/// In-database branches are retired (OD-ST2): a fork is a sharing fork of the whole database.
fn endpoints(history: &[Version], within: Interval) -> Vec<Timestamp> {
    let mut boundaries = BTreeSet::from([within.lower(), within.upper()]);
    for version in history {
        if let Some(valid) = version.valid.intersection(within) {
            boundaries.extend([valid.lower(), valid.upper()]);
        }
    }
    boundaries.into_iter().collect()
}

fn effective_valid(valid: Option<ValidTime>, time: Timestamp) -> Result<Interval> {
    let valid = valid.map_or_else(|| Interval::new(time, Timestamp::MAX), |valid| valid.resolve(time))?;
    if valid.is_empty() {
        return Err(Anomaly::from_code(crate::errors::EMPTY_VALID_TIME, "A row write needs a nonempty valid interval"));
    }
    Ok(valid)
}

fn validate_table(table: &TableRef) -> Result<()> {
    if crate::transaction_api::submission::is_reserved_write_schema(&table.schema) {
        return Err(Anomaly::from_code(crate::errors::SYSTEM_TABLE, "System tables cannot be written by Transact"));
    }
    if table.schema.is_empty() || table.table.is_empty() {
        return Err(Anomaly::from_code(crate::errors::INVALID_TABLE, "A table needs a schema and name"));
    }
    Ok(())
}

fn validate_column(name: &str) -> Result<()> {
    if name.is_empty() || SystemColumn::is_reserved_name(name) {
        return Err(Anomaly::from_code(rtdb_fold_persisted::errors::RESERVED_FIELD, format!("Invalid document column {name}")));
    }
    Ok(())
}

fn validate_label_column(schema: &rtdb_fold_persisted::history::TableSchema, visibility: &Visibility) -> Result<()> {
    use rtdb_value::logical::ScalarType;

    validate_column(&visibility.column)?;
    let columns = schema.columns();
    match columns.get(&visibility.column) {
        Some(LogicalType::Scalar(ScalarType::Binary | ScalarType::FixedSizeBinary(_))) => Ok(()),
        None if !schema.is_declared() => Ok(()),
        _ => Err(invalid_label()),
    }
}

fn validate_cells(definition: &BranchTable, cells: &StructFields<Value>) -> Result<()> {
    for (name, cell) in cells {
        if name == "_id" { continue; }
        validate_column(name)?;
        definition.schema.admit_value(name, cell)?;
        if definition.indexes.values().any(|index| !index.is_compound() && index.column == *name) {
            validate_index_key(name, cell)?;
        }
    }
    Ok(())
}

fn validate_index_key(name: &str, cell: &Value) -> Result<()> {
    if !matches!(cell, Value::Null | Value::Undefined) && db_writer::index_key(cell).is_none() {
        return Err(Anomaly::from_code(crate::errors::INDEX_KEY, format!("Index column {name} requires a binary or text value")));
    }
    Ok(())
}

fn expiry(time: Timestamp, ttl: u64) -> Result<Timestamp> {
    let duration = i64::try_from(ttl).ok().filter(|ttl| *ttl > 0);
    duration.and_then(|ttl| time.0.checked_add(ttl)).map(Timestamp).ok_or_else(|| {
        Anomaly::from_code(crate::errors::INVALID_TTL, "TTL must be a positive interval in the timestamp range")
    })
}


fn invalid_label() -> Anomaly {
    Anomaly::from_code(crate::errors::VISIBILITY_LABEL, "The declared visibility column requires a nonempty binary label")
}

fn write_scope_error() -> Anomaly {
    Anomaly::from_code(crate::errors::WRITE_SCOPE, "The row operation is outside the write scope")
}

fn labelled_time_error() -> Anomaly {
    Anomaly::from_code(crate::errors::LABELLED_TIME, "Labelled rows require explicit valid time and literal cells")
}

/// SHARD-v2 §5.1 K2, K3 (R56): a put's registration of the units it lands, over the anchor and marker reads at the decision's
/// predecessor.
#[cfg(test)]
mod registration_tests {
    use std::sync::Arc;

    use rtdb_fold_persisted::{history::AnchorChange, persisted::{ReadKey, prefetch}};
    use rtdb_format::log_record::shard::{ShardId, ShardRecord};
    use rtdb_unit_store::unit_store::UnitStore;
    use rtdb_fold_persisted::head::HeadState;
    use rtdb_value::{cell::Cell, unit_digest::UnitDigest};

    use super::*;

    const CELL: Cell = Cell::At(0x0102_0304_0000_0005);

    fn key() -> rtdb_value::unit_digest::UnitAnchorKey { rtdb_value::unit_digest::UnitAnchorKey::of(b"subject-1").unwrap() }

    fn digest() -> [u8; 32] { UnitDigest::of(b"subject-1").0 }

    fn head(registering: bool, anchor: &[AnchorChange], marked: bool) -> HeadState {
        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
        let budget = rtdb_budget::memory::MemoryBudget::new(1 << 20);
        let mut meta = DbHead::genesis([1; 16]);
        if registering {
            // The first split's `Prepare` turns registration on, for good (SHARD-v2 §5.1 K3).
            meta = meta.fold_shard_record(&ShardRecord::Prepare { shard: ShardId(1), database: uuid::Uuid::from_u128(7), capacity: 16 }, 1).unwrap();
        }
        for change in anchor {
            meta = meta.fold_anchor(&key(), change).unwrap();
        }
        if marked {
            meta = meta.fold_marker(&digest(), CELL.place());
        }
        HeadState::empty(
            rtdb_value::coord::SpaceId([3; 32]), meta, &store,
            rtdb_fold_persisted::catalog::PageCache::new(Arc::clone(&budget)), rtdb_format::trie::TrieConfig::default(),
            rtdb_keys::memory::lineage_keys(),
        )
    }

    #[test]
    fn a_native_arm_cannot_write_or_redeclare_legal_hold_storage() {
        let head = head(false, &[], false);
        let set = rtdb_fold_persisted::persisted::ReadSet::empty(head.cut());
        let reads = Reads::new(&set, &head);
        let view = View { head: &head, cut: head.cut(), reads: &reads };
        let held = rtdb_typed::model::legal_hold_definition().table;
        for table in [held.table_ref(), rtdb_typed::seek::Index::Units.of(&held)] {
            let write = Effects::rows(vec![RowEffect::Put { table: table.clone(), rows: vec![Row {
                id: EntityId::Binary(vec![1]), valid: None, cells: StructFields::default(),
            }], if_absent: false }]);
            let drop = Effects::catalog(vec![CatalogEffect::Declare { table, change: Declaration::Drop }]);
            for effects in [write, drop] {
                let mut candidate = Candidate::new(&view, head.cut(), None).unwrap();
                let error = candidate.execute(&effects, &DecisionVisibility::unrestricted()).unwrap_err();
                assert_eq!(error.code, crate::errors::SYSTEM_TABLE);
                assert!(candidate.effects.is_empty());
                assert!(reads.misses().is_empty());
            }
        }
    }

    #[test]
    fn only_a_selected_placed_binding_verdict_replaces_the_home_marker_read() {
        use rtdb_typed::erase::{ErasedUnits, binding::{BindingDecision, BindingPoint, BoundUnit, CarrierBinding, CarrierBindingVerdict}};

        let unit = BoundUnit::new_dated(0x0102_0304_0000_0005, 0, [8; 10]).unwrap();
        let verdict = CarrierBinding {
            carrier: rtdb_typed::submit::Key { table: TableRef::new("app", "carrier"), bytes: vec![1].into() },
            point: BindingPoint { cell: unit.anchor().cell_number(), subject: [2; 32] },
            verdict: CarrierBindingVerdict::Binding { decision: BindingDecision::Existing(unit), adopted_from: None },
        };
        for placed in [false, true] {
            let head = head(placed, &[], false);
            let set = rtdb_fold_persisted::persisted::ReadSet::empty(head.cut());
            let reads = Reads::new(&set, &head);
            let view = View { head: &head, cut: head.cut(), reads: &reads };
            let mut candidate = Candidate::new(&view, head.cut(), None).unwrap();
            assert!(candidate.is_erased(&unit.bytes()).is_err());
            candidate.use_binding_verdicts(std::slice::from_ref(&verdict));
            if placed {
                assert!(!candidate.is_erased(&unit.bytes()).unwrap());
            } else {
                assert!(candidate.is_erased(&unit.bytes()).is_err());
            }
            candidate.closing.insert(unit.anchor().digest().0);
            assert!(candidate.is_erased(&unit.bytes()).unwrap());
        }
    }

    #[test]
    fn sliced_lowering_folds_the_qualifier_for_the_table_and_each_index() -> Result<()> {
        use rtdb_fold_persisted::{catalog::roots::host_inventory, history::SLICED_DEFINITION_FAMILIES, persisted::ReadSet};
        use rtdb_typed::{fence::FenceNamespace, model::{PlaceBy, TableDef, TableName}, seek::Index, submit::{Lineage, Write}};
        use super::super::adapter_resolve::{LoweredOp, lower};

        let head = head(false, &[], false);
        let inventory = host_inventory();
        let admissions = head.meta.admitted_schemas().lazy_admissions_for(&inventory, |family| {
            SLICED_DEFINITION_FAMILIES.contains(&family)
        })?.unwrap();
        let meta = Arc::new(head.meta.admit_schemas(admissions, &inventory)?);
        let head = head.with_meta(meta);
        let set = ReadSet::empty(head.cut());
        let reads = Reads::new(&set, &head);
        let view = View { head: &head, cut: head.cut(), reads: &reads };
        let decided = Cut { basis: rtdb_value::coord::Cut::new([1; 16], 1), system_time: Timestamp(10) };
        let table = TableName::new("app", "custody").unwrap();
        let namespace = FenceNamespace([5; 32]);
        let def = TableDef {
            table: table.clone(), columns: vec![], indexes: vec![], valid_time: false, expires: false,
            place_by: Some(PlaceBy::sliced(namespace)),
        };
        let ops = lower(&[Write::Define { def, lineage: Lineage::Fresh, visibility: None, uncovered_fields: Default::default() }],
            &BTreeSet::new(), 1, decided.system_time, &|_| false)?;
        let mut candidate = Candidate::new(&view, decided, None)?;
        let storage: Vec<_> = ops.into_iter().filter(|op| matches!(op, LoweredOp::TypedStorage { .. })).collect();
        candidate.execute_adapter(&storage, b"define", None)?;
        let folded = candidate.into_decided().metadata.fold_global(&head.meta, 1, decided.system_time)?;
        for storage in std::iter::once(table.table_ref()).chain(Index::ALL.map(|kind| kind.of(&table))) {
            assert_eq!(folded.index().tenancy_namespace(&storage, decided.basis), Some(namespace));
        }
        Ok(())
    }

    #[tokio::test]
    async fn a_sliced_candidate_refuses_an_iid_already_held_by_a_different_tombstone() -> Result<()> {
        use rtdb_fold_persisted::{catalog::roots::host_inventory, history::SlicedDefinitions, live::TransactionBuffer};
        use rtdb_format::event::{StoredEvent, StoredOperation};
        use rtdb_typed::fence::FenceNamespace;
        use rtdb_value::id::{KEY_PLACE_COLUMN, PlacementClass};

        let head = head(false, &[], false);
        let table = TableRef::new("app", "custody");
        let class = PlacementClass::PlaceBy { column: KEY_PLACE_COLUMN.into() };
        let key = rtdb_value::place::row_key(b"custody\0deadbeef", b"row");
        let id = EntityId::Binary(key.clone());
        let basis = rtdb_value::coord::Cut::new([1; 16], 1);
        let cut = Cut { basis, system_time: Timestamp(10) };
        let inventory = host_inventory();
        let admissions = head.meta.admitted_schemas().lazy_admissions(&inventory)?.unwrap();
        let sliced = SlicedDefinitions::new([(0, FenceNamespace([5; 32]))].into()).unwrap();
        let meta = head.meta.admit_schemas(admissions, &inventory)?.advance(cut)?
            .with_table_definitions(&[(table.clone(), BranchTable::default())], Some(&sliced), Timestamp::MIN)?;
        let head = head.with_meta(Arc::new(meta)).with_declared_placements(&[(table.clone(), class.clone())].into())?;
        let (iid, mut check) = crate::typed::placer::sliced_address(head.snapshot().lineage_keys(), &class, FenceNamespace([5; 32]), &table, &key)?;
        check[0] ^= 1;
        let budget = rtdb_budget::memory::MemoryBudget::new(1 << 20);
        let mut buffer = TransactionBuffer::new(head.snapshot().clone(), super::super::db_writer::tx_key(cut)?, Arc::clone(&budget))?;
        buffer.append_to(&table, StoredEvent {
            position: None, origin: None, commit_position: 0, key_check: Some(check), entity_key: None,
            iid, system_from: cut.system_time, valid_time: Interval::ALL, operation: StoredOperation::Delete, recency: None,
        })?;
        let head = head.with_snapshot(buffer.snapshot()?);
        let storage = Arc::new(rtdb_unit_store::cache::BufferPool::new(
            rtdb_unit_store::memory::writer(), 1 << 20, rtdb_effects::system::monotonic(),
        ));
        let mut admission = rtdb_fold_persisted::catalog::Admission::read(&budget).unwrap();
        let read = ReadKey::PointKeyCheck { table: table.clone(), iid };
        let set = prefetch(&head, &storage, &[read].into(), cut, &mut admission).await?;
        let reads = Reads::new(&set, &head);
        let view = View { head: &head, cut, reads: &reads };
        let mut candidate = Candidate::new(&view, cut, None)?;
        let error = candidate.check_sliced_address(&table, &id, &class, FenceNamespace([5; 32])).unwrap_err();
        assert_eq!(error.code, rtdb_fold_persisted::errors::IID_COLLISION);
        assert!(candidate.effects.is_empty());
        Ok(())
    }

    /// The effects `head`'s registration of the unit at [`CELL`] decides, its reads fetched at the head first.
    async fn register(head: &HeadState) -> Result<Vec<Effect>> {
        let budget = rtdb_budget::memory::MemoryBudget::new(1 << 20);
        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
        let storage = Arc::new(rtdb_unit_store::cache::BufferPool::new(store, 1 << 20, rtdb_effects::system::monotonic()));
        let keys = BTreeSet::from([ReadKey::Anchor { unit: key() }, ReadKey::Marker { unit: digest(), cell: CELL }]);
        let mut admission = rtdb_fold_persisted::catalog::Admission::read(&budget).unwrap();
        let set = prefetch(head, &storage, &keys, head.cut(), &mut admission).await?;
        let reads = Reads::new(&set, head);
        let view = View { head, cut: head.cut(), reads: &reads };
        let mut candidate = Candidate::new(&view, head.cut(), None)?;
        candidate.register_units(CELL, &[b"subject-1".to_vec()])?;
        Ok(candidate.effects)
    }

    #[tokio::test]
    async fn k3_a_gated_database_registers_nothing() {
        assert!(register(&head(false, &[], false)).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn k3_a_first_write_of_a_unit_into_a_place_registers_it_at_its_anchor_and_marks_it_at_the_writing_owner() {
        let effects = register(&head(true, &[], false)).await.unwrap();
        assert_eq!(effects, vec![
            Effect::Anchor { unit: key(), change: AnchorChange::Register { place: CELL.place() } },
            Effect::Marker { unit: digest(), cell: CELL },
        ]);
    }

    #[tokio::test]
    async fn k3_a_unit_this_owner_marked_at_the_place_attaches_nothing() {
        assert!(register(&head(true, &[AnchorChange::Register { place: CELL.place() }], true)).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn k3_a_place_another_owner_registered_takes_only_this_owner_s_marker() {
        let effects = register(&head(true, &[AnchorChange::Register { place: CELL.place() }], false)).await.unwrap();
        assert_eq!(effects, vec![Effect::Marker { unit: digest(), cell: CELL }]);
    }

    #[tokio::test]
    async fn k2_an_attach_under_a_freeze_is_refused_retryably_and_after_a_closure_as_erased() {
        let frozen = [AnchorChange::Erasing { plan: [7; 32], since_micros: 1, attempt: rtdb_fold_persisted::history::AnchorAttempt::Unqualified }];
        let refused = register(&head(true, &frozen, false)).await.unwrap_err();
        assert_eq!(refused.code, rtdb_fold_persisted::errors::UNIT_ERASING);
        let closed = [frozen[0].clone(), AnchorChange::Close { plan: [7; 32], at: 3, attempt: rtdb_fold_persisted::history::AnchorAttempt::Unqualified }];
        let refused = register(&head(true, &closed, false)).await.unwrap_err();
        assert_eq!(refused.erased_unit(), Some(&b"subject-1"[..]));
    }

    #[tokio::test]
    async fn k3_registration_reads_the_marker_and_the_anchor_or_asks_for_them() {
        let head = head(true, &[], false);
        let set = rtdb_fold_persisted::persisted::ReadSet::empty(head.cut());
        let reads = Reads::new(&set, &head);
        let view = View { head: &head, cut: head.cut(), reads: &reads };
        let mut candidate = Candidate::new(&view, head.cut(), None).unwrap();
        assert!(candidate.register_units(CELL, &[b"subject-1".to_vec()]).is_err());
        assert_eq!(reads.misses(), BTreeSet::from([ReadKey::Marker { unit: digest(), cell: CELL }]));
    }
}
