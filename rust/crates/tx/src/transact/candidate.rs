//! One arm of a decision: its operations as effects, read back through its own writes.

use rtdb_value::{coord::TimedCut as Cut, scope::DecisionScope};
use rtdb_value::walks;
use super::candidate_step::{self, LabelledPutGate, PlacementTransition, SideIndexAction, SingleScopeAction, VisibilityDeclareAction};
use super::db_writer::{DbHead, Reads, Version, visible};
use super::keyed_row::PlacedWrite;
use rtdb_value::id::{Addressed, Keyed, PlacedBy};
use crate::record_effect::{Effect, KeptCount};
use super::decide::author::{Author, ClearedArm};
use super::state::{Rows, View, current_generation};
use super::*;
use crate::erased_units;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod counted_row;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod segment_steps;
mod tally;

/// The entity's versions this arm wrote, in write order; an erase hides everything before it.
#[derive(Default)]
struct Own {
    erased: bool,
    versions: Vec<LocalVersion>,
}

/// The append-only effect log owns put cells. A decision needs only their
/// ordinal to read its own writes, and no payload for a delete.
struct LocalVersion {
    valid: Interval,
    put: Option<usize>,
}

impl LocalVersion {
    /// A local put that names no put effect fails the decision: read as a delete, it would hide a row.
    fn materialize(&self, candidate: &Candidate<'_>) -> Result<Version> {
        let cells = self.put.map(|ordinal| match candidate.effects.get(ordinal) {
            Some(Effect::Put { cells, .. }) => Ok(cells.clone()),
            _ => Err(crate::errors::invalid_record()),
        }).transpose()?;
        Ok(Version {
            system_from: candidate.cut.system_time, position: Some(candidate.cut.basis.position()),
            valid: self.valid, cells,
        })
    }
}

/// What a write leaves over its valid time: a put's cells with their expiry, or a removal and the units it depends on.
enum Written<'w> {
    Put(StructFields<Value>, Option<Timestamp>),
    Delete(&'w BTreeSet<Vec<u8>>),
}

/// Why the operations of a typed submission were not applied.
pub(super) enum NotApplied {
    /// The catalog keeps another declaration of `table` than its submitted definition makes.
    Definition { table: TableRef, error: Anomaly },
    Failed(Anomaly),
}

impl NotApplied {
    /// The cause of a declaration of `table`. A first visibility over rows, another visibility or placement than the
    /// declared one, another word about restores and a domain that the head cannot hold are refusals of the definition, and
    /// every other error is a failure.
    fn declaring(table: &TableRef, error: Anomaly) -> Self {
        let codes = [crate::errors::VISIBILITY_DECLARATION, rtdb_catalog::errors::PLACEMENT_IMMUTABLE, rtdb_value::errors::DOMAIN_INVALID,
            crate::errors::REWIND_EXEMPT_IMMUTABLE];
        if codes.contains(&error.code) {
            Self::Definition { table: table.clone(), error }
        } else {
            Self::Failed(error)
        }
    }
}

impl From<Anomaly> for NotApplied {
    fn from(error: Anomaly) -> Self { Self::Failed(error) }
}

impl From<NotApplied> for Anomaly {
    fn from(cause: NotApplied) -> Self {
        match cause { NotApplied::Definition { error, .. } | NotApplied::Failed(error) => error }
    }
}

pub(super) struct Candidate<'a> {
    view: &'a View<'a>,
    meta: DbHead,
    cut: Cut,
    /// The metadata this arm takes, which its record carries beside its effects.
    metadata: Metadata,
    effects: Vec<Effect>,
    author: Author,
    own: BTreeMap<TableRef, BTreeMap<EntityId, Own>>,
    touched: BTreeSet<TableRef>,
    declared: BTreeSet<TableRef>,
    scope: Option<&'a ScopeGrant>,
    affected_labels: BTreeSet<Vec<u8>>,
    single_scope: bool,
    /// The history each tallied row had before its first write since the last fold of the tallies.
    before: BTreeMap<(TableRef, EntityId), tally::Before>,
    /// The grouped counts this arm moved or recounted, as they stand after its writes.
    counts: BTreeMap<rtdb_fold_persisted::history::CountedGroup, rtdb_fold_persisted::history::GroupCount>,
    /// The groups to which this arm added a row at some instant. Their constraints judge it.
    raised: BTreeSet<rtdb_fold_persisted::history::CountedGroup>,
    /// Recomputed census secondary-index bytes for surviving pre-existing rows of reindexed tables.
    census_indexes: BTreeMap<TableRef, Vec<(rtdb_value::id::Iid, Vec<(Interval, u64)>)>>,
    /// The placement class each table this arm declared placed holds (SHARD-v1 §7).
    placements: BTreeMap<TableRef, rtdb_value::id::PlacementClass>,
    /// The units this arm closes in a database that scopes its erases (SHARD-v2 §5.1 K1): the scoped `Xact` carries their
    /// closure to every participant, so no marker row is written, and every later put of this arm carrying one is refused.
    closing: BTreeSet<[u8; 32]>,
}


/// What one arm decided: its metadata, its effects in the order its record carries them, and who wrote them.
#[derive(Default)]
pub(super) struct Decided {
    pub(super) metadata: Metadata,
    pub(super) effects: Vec<Effect>,
    pub(super) author: Author,
}

impl Rows for Candidate<'_> {
    fn meta(&self) -> &DbHead { &self.meta }
    fn reads(&self) -> &Reads<'_> { self.view.reads }
    fn head(&self) -> Cut { self.cut }

    fn standing(&self, table: &TableRef, id: &EntityId, from: Timestamp) -> Result<Vec<Version>> {
        Ok(current_generation(&self.meta, table, self.over(table, id, |reads, table, id| reads.standing(table, id, from))?))
    }

    fn row(&self, table: &TableRef, id: &EntityId, at: Timestamp) -> Result<Option<Version>> {
        let own = self.own.get(table).and_then(|rows| rows.get(id));
        // Even a covering local write needs the same predecessor read-set check as standing().
        let prior = if own.is_some_and(|own| own.erased) { &[][..] } else { self.view.reads.standing_events(table, id, at)? };
        let generation = self.meta.table(table).map_or(0, |definition| definition.generation);
        if let Some(version) = own.into_iter().flat_map(|own| own.versions.iter().rev())
            .find(|version| candidate_step::local_version_visible(
                version.valid.contains(at), version.put.is_some(), self.cut.basis.position(), generation,
            ))
        {
            return version.put.map(|_| version.materialize(self)).transpose();
        }
        Ok(Version::visible_event(prior, generation, at))
    }

    fn entities(&self, table: &TableRef) -> Result<Vec<(EntityId, Vec<Version>)>> {
        let mut entities: BTreeMap<EntityId, Vec<Version>> = self.view.reads.table(table)?.into_iter().collect();
        for (id, own) in self.own.get(table).into_iter().flatten() {
            let prior = entities.remove(id).filter(|_| !own.erased).unwrap_or_default();
            let history = own.versions.iter().rev().map(|version| version.materialize(self)).chain(prior.into_iter().map(Ok))
                .collect::<Result<Vec<_>>>()?;
            entities.insert(id.clone(), history);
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
        let table = &range.table;
        for (id, _) in self.own.get(table).into_iter().flatten() {
            // A row this decision moved to another place was counted at the place it left.
            let vacated = match self.view.reads.vacated_iid(table, id) {
                Some(iid) => in_range(&current_generation(&self.meta, table, self.view.reads.standing_iid(table, iid, at)?)),
                None => false,
            };
            let head = !vacated && in_range(&self.view.standing(table, id, at)?);
            let after = in_range(&self.standing(table, id, at)?);
            count = counted_row::recount(count, vacated, head, after);
        }
        Ok(count)
    }
}

/// The erases ordered at or before this decision, its own included: a unit is closed once its marker row holds a
/// version at the speculative head this decision reads, or in this decision's own writes; once a shard's ledger holds
/// it; or once an erase ledger of the database's fork family, as the decision's head read them, names it.
impl rtdb_typed::erase::ErasedUnits for Candidate<'_> {
    fn is_erased(&self, unit: &[u8]) -> Result<bool> {
        let digest = rtdb_value::key_id::KeyId::of(unit).0;
        // An erase by unit is issued at the family root and closes the unit for the whole family: a database forked
        // before it, or a restore-chain incarnation that rewound past its marker, holds no marker row and learns the
        // closure from the root's ledger entry, which every family member reads before it decides a write.
        let in_family = self.view.head.snapshot().closes_one([digest]);
        if matches!(in_family, Ok(true)) {
            return Ok(true);
        }
        if self.closing.contains(&digest) {
            return Ok(true);
        }
        let marked = self.stored(&erased_units::marker_table(), &erased_units::marker_id(unit))?.iter().any(|version| version.cells.is_some());
        super::adapter_resolve::is_closed(in_family, marked)
    }
}

impl<'a> Candidate<'a> {
    /// `cut` is the decision's: the arm's definitions take effect there.
    pub(super) fn new(view: &'a View<'a>, cut: Cut, scope: Option<&'a ScopeGrant>) -> Result<Self> {
        Ok(Self {
            view, meta: if cut == view.meta().head() { view.meta().clone() } else { view.meta().advance(cut)? },
            cut, metadata: Metadata::default(), effects: Vec::new(), author: Author::Nobody, own: BTreeMap::new(),
            touched: BTreeSet::new(), declared: BTreeSet::new(), scope,
            affected_labels: BTreeSet::new(), single_scope: false, before: BTreeMap::new(), counts: BTreeMap::new(), raised: BTreeSet::new(),
            census_indexes: BTreeMap::new(), placements: BTreeMap::new(),
            closing: BTreeSet::new(),
        })
    }




    /// The cell a put of `table`'s row `id` registers its units at (SHARD-v2 §5.1 K3): the cell of the row, except a held copy's,
    /// which lies at its source row's cell (R33, R57 §6), where its index entries and its owner's decision lie. A copy registers its
    /// stored attachments (its hold's unit, the exact generation units the decision left open and the held unit of every other unit) at the place of its source row, so the family of its hold spans the owners of
    /// the places its copies lie at, and a split, merge or seat transfer of a place carries the copies' markers with the place
    /// (K13). A copy naming no source row lies at the row's own cell, a home table's.
    fn registered_cell(&self, table: &TableRef, id: &EntityId, cells: &StructFields<Value>) -> Result<RowCell> {
        if table.is_retention_hold()
            && let Some((source, key)) = crate::typed::hold_places::hold_source_cells(cells)
        {
            return Ok(crate::typed::placer::declared_cell(self.view.head, &source, &key));
        }
        row_cell(self.view.head.snapshot().lineage_keys(), table, &self.placement(table), id, Some(cells))
    }


    /// `table`'s placement class: the one this arm declared, else the head's.
    fn placement(&self, table: &TableRef) -> rtdb_value::id::PlacementClass {
        self.placements.get(table).cloned().unwrap_or_else(|| self.view.head.snapshot().placement(table).clone())
    }

    /// Keys `id`'s row of a placed `table` at the place of its locality value, which `cells` holds for a put, so that
    /// every read and write of the row in this decision names that iid; a put after a delete at another place moves the
    /// row there ([`Reads::note_keyed`]). A row of a home table needs nothing.
    /// Refuses [`rtdb_value::id::PLACEMENT_LOCALITY`] for a delete or erase by id alone of a table placed by another
    /// column: its effect names the row by `_id`, from which staging cannot take the row's place.
    fn key_placed(&mut self, table: &TableRef, id: &EntityId, cells: Option<&StructFields<Value>>) -> Result<()> {
        let class = self.placement(table);
        match rtdb_value::id::keyed(class.placed_by(), cells.is_some()) {
            Keyed::Nothing => return Ok(()),
            Keyed::Refused => return Err(Anomaly::from_code(rtdb_fold_persisted::errors::PLACEMENT_LOCALITY,
                format!("A delete or erase of {table} by _id alone names no locality value"))),
            Keyed::Row => {}
        }
        let iid = rtdb_fold_persisted::live::row_iid(self.view.head.snapshot().lineage_keys(), table, &class, id, cells)?;
        let write = if cells.is_some() { PlacedWrite::Put } else { PlacedWrite::Other };
        self.view.reads.note_keyed(table, id, iid, write)
    }

    /// Where a delete or an erase of `id`'s row of `table` addresses it.
    fn addressed(&self, table: &TableRef, id: &EntityId, locality: Option<&EntityId>) -> Addressed<rtdb_value::id::Iid> {
        let class = self.placement(table);
        let by = class.placed_by();
        if by != PlacedBy::Column { return rtdb_value::id::addressed(by, None, None); }
        let iids = rtdb_value::id::RowIids::new(self.view.head.snapshot().lineage_keys().table(table), class);
        let named = locality.and_then(|locality| iids.of(id, Some(locality)));
        rtdb_value::id::addressed(by, named, self.view.reads.placed_iid(table, id))
    }

    /// Keys the delete of `id`'s row of `table` (SHARD-v1 §7), and returns the iid its effect deletes a row of a table
    /// placed by another column at: the place of `locality`, the locality value its [`RowEffect::DeletePlaced`] names; without
    /// one, the iid an earlier write of this decision keyed the row at, and otherwise refused
    /// [`rtdb_value::id::PLACEMENT_LOCALITY`]. A home table's row, and one of a table placed by id, are keyed as
    /// [`Self::key_placed`] keys them, and deleted by `_id`.
    fn key_placed_delete(&mut self, table: &TableRef, id: &EntityId, locality: Option<&EntityId>) -> Result<Option<rtdb_value::id::Iid>> {
        match self.addressed(table, id, locality) {
            Addressed::ById => self.key_placed(table, id, None).map(|()| None),
            Addressed::At(iid) => {
                self.view.reads.note_keyed(table, id, iid, PlacedWrite::Delete)?;
                Ok(Some(iid))
            }
            Addressed::Refused => Err(Anomaly::from_code(rtdb_fold_persisted::errors::PLACEMENT_LOCALITY,
                format!("A delete or erase of {table} by _id alone names no locality value"))),
        }
    }

    /// Keys the erase of `id`'s row of `table` (SHARD-v1 §7). A row of a table placed by another column is keyed at the
    /// place of `locality`, the locality value its [`RowEffect::ErasePlaced`] names; without one it is keyed only where an
    /// earlier write of this decision keyed it, and otherwise refused [`rtdb_value::id::PLACEMENT_LOCALITY`]. A home
    /// table's row, and one of a table placed by id, are keyed as [`Self::key_placed`] keys them.
    fn key_placed_erase(&mut self, table: &TableRef, id: &EntityId, locality: Option<&EntityId>) -> Result<()> {
        match self.addressed(table, id, locality) {
            Addressed::ById => self.key_placed(table, id, None),
            Addressed::At(iid) => self.view.reads.note_placed(table, id, iid),
            Addressed::Refused => Err(Anomaly::from_code(rtdb_fold_persisted::errors::PLACEMENT_LOCALITY,
                format!("An erase of {table} by _id alone names no locality value"))),
        }
    }

    /// Fixes `table`'s placement class. The class it holds already changes nothing; any other change is refused
    /// [`rtdb_value::id::PLACEMENT_IMMUTABLE`], as is placing a table that holds a definition or a row from before this
    /// transaction, or one this transaction wrote first.
    fn check_place_vacant(&self, table: &TableRef) -> Result<()> {
        let immutable = |message: String| Anomaly::from_code(rtdb_catalog::errors::PLACEMENT_IMMUTABLE, message);
        if self.view.meta().definition(table, self.view.meta().head().basis).is_some()
            || self.touched.contains(table) || !self.entities(table)?.is_empty()
        {
            return Err(immutable(format!("Table {table} already holds rows or a definition at home, and its class is immutable")));
        }
        Ok(())
    }

    fn place(&mut self, table: &TableRef, class: &rtdb_value::id::PlacementClass) -> Result<()> {
        let held = self.placement(table);
        let immutable = |message: String| Anomaly::from_code(rtdb_catalog::errors::PLACEMENT_IMMUTABLE, message);
        match candidate_step::placement_transition(held == *class, held.is_home(), class.is_home()) {
            PlacementTransition::NoOp => Ok(()),
            PlacementTransition::RefuseImmutable => Err(immutable(format!("Table {table} keeps the placement class it was declared with"))),
            PlacementTransition::Admit => {
                self.check_place_vacant(table)?;
                self.placements.insert(table.clone(), class.clone());
                self.effects.push(Effect::Place { table: table.clone(), placement: class.clone() });
                Ok(())
            }
        }
    }

    /// The decision: its metadata, which the head folds ahead of its rows (Pass B §3.4), then its row effects in
    /// decision order, then the tallies they moved. A definition takes effect at the transaction's start: a typed batch
    /// whose definition adds a column to a table it already put to is refused `IncompatibleDefinition`, as is a visibility
    /// declared after rows ([`NotApplied::Definition`]), so a put is staged under the definition decision order gave it.
    pub(super) fn into_decided(mut self) -> Decided {
        self.effects.extend(std::mem::take(&mut self.counts).into_iter().map(|(group, count)| Effect::CountGroup { group, count }));
        self.effects.extend(std::mem::take(&mut self.census_indexes).into_iter()
            .filter(|(_, rows)| !rows.is_empty())
            .map(|(table, rows)| Effect::CensusIndex { table, rows }));
        Decided { metadata: self.metadata, effects: self.effects, author: self.author }
    }

    fn terms(&self) -> Cut {
        self.cut
    }

    /// Sets `definition` of `table` at the arm's cut, above the head's history floor, as staging the record folds it.
    fn define(&mut self, table: &TableRef, definition: &BranchTable) -> Result<()> {
        let floor = self.view.head.catalog().fold().read_floor();
        self.meta = self.meta.define(table.clone(), definition.clone(), floor)?;
        self.metadata.define(table.clone(), definition.clone());
        Ok(())
    }

    fn own(&mut self, table: &TableRef, id: &EntityId) -> &mut Own {
        self.own.entry(table.clone()).or_default().entry(id.clone()).or_default()
    }

    /// Applies a branch's catalog effects, then its row effects (Pass E §3.2): a definition takes effect at the
    /// transaction's start.
    pub(super) fn execute(&mut self, arm: &ClearedArm<'_>, visibility: &DecisionScope) -> Result<()> {
        let effects = arm.effects();
        self.author = arm.author();
        let cut = self.terms();
        walks::each(self, effects.catalog.iter(), |held: &mut Self, effect| held.execute_catalog(effect, false))?;
        walks::each(self, effects.rows.iter(), |held: &mut Self, effect| held.execute_row(effect, cut, visibility))?;
        self.fold_tallies()
    }

    fn prepare_adapter_put(
        &mut self, table: &TableRef, id: &EntityId, valid: Option<ValidTime>, cells: &mut StructFields<Value>, cut: Cut,
    ) -> std::result::Result<(Interval, Option<Timestamp>), NotApplied> {
        if let Some(name) = rtdb_typed::model::TableName::new(&table.schema, &table.table)
            && let Some(def) = rtdb_typed::erase::binding::system_definition(&name)
        {
            let def = rtdb_typed::model::Defined::fresh(def);
            super::adapter_resolve::require_vacant_unit_binding(self.view, &def, id, cut.system_time)?;
        }
        // An erase by unit reaches the rows of a dropped table, and posts their changes as any erase does.
        let definition = if rtdb_typed::seek::is_changes(table) { self.erase_definition(table)? } else { self.write_definition(table)? };
        self.check_adapter_put_visibility(&definition, cells, valid)?;
        let valid = effective_valid(valid, cut.system_time)?;
        cells.sort_keys();
        let expires_at = self.admit_put_cells(table, id, valid, &definition, cells)?;
        Ok((valid, expires_at))
    }

    fn check_adapter_put_visibility(
        &self, definition: &BranchTable, cells: &StructFields<Value>, valid: Option<ValidTime>,
    ) -> Result<()> {
        let Some(visibility) = &definition.visibility else { return Ok(()); };
        match candidate_step::labelled_put_valid(true, cells.contains_key(&visibility.column), valid.is_some_and(ValidTime::is_literal), true) {
            LabelledPutGate::Admit => Ok(()),
            LabelledPutGate::InvalidLabel => Err(invalid_label()),
            LabelledPutGate::InvalidTimeOrCells => Err(labelled_time_error()),
        }
    }

    fn execute_adapter_erase_versions(
        &mut self, table: TableRef, id: EntityId, versions: Vec<rtdb_fold_core::erasure::EraseMark>, ends_visible: bool,
    ) -> Result<()> {
        self.erase_definition(&table)?;
        self.remember_erased(&table, &id)?;
        let iid = self.view.reads.entity_iid(&table, &id)?;
        let kept_counts = if ends_visible { self.kept_counts(&table, &id, iid, &versions)? } else { BTreeSet::new() };
        self.effects.push(Effect::EraseVersions {
            table: table.clone(), id, iid, versions, ends_visible, kept_counts,
        });
        self.touched.insert(table);
        Ok(())
    }

    fn execute_adapter_op(&mut self, op: super::adapter_resolve::LoweredOp, cut: Cut) -> std::result::Result<(), NotApplied> {
        use super::adapter_resolve::LoweredOp;
        match op {
            LoweredOp::Catalog(_) | LoweredOp::TypedStorage { .. } => self.execute_adapter_decl(op)?,
            LoweredOp::Delete { table, id, locality, valid, units } => {
                rtdb_typed::erase::check_units(&*self, units.iter().map(Vec::as_slice))?;
                self.execute_delete(&table, [(&id, locality.as_ref())], valid, cut, &units)?;
            }
            LoweredOp::Row(effect) => self.execute_row(&effect, cut, &DecisionScope::unrestricted())?,
            LoweredOp::EraseVersions { table, id, versions, ends_visible, .. } =>
                self.execute_adapter_erase_versions(table, id, versions, ends_visible)?,
            LoweredOp::FoldExpired { table, place, projection, events } => {
                if !super::adapter_resolve::verify_expiry_transfers(self.view, &table, projection, &events, cut.system_time)? {
                    return Err(super::db_writer::kept_event_forged("An expiry fold names a different event than its ordered predecessor").into());
                }
                self.effects.push(Effect::FoldExpired { table, place, projection, events });
            }
            LoweredOp::Put { .. } | LoweredOp::CloseUnits(_) => return Err(crate::errors::invalid_record().into()),
        }
        Ok(())
    }

    fn execute_adapter_decl(&mut self, op: super::adapter_resolve::LoweredOp) -> std::result::Result<(), NotApplied> {
        use super::adapter_resolve::LoweredOp;
        match op {
            LoweredOp::Catalog(effect) => {
                let CatalogEffect::Declare { table, .. } = &effect;
                self.execute_catalog(&effect, true).map_err(|error| NotApplied::declaring(table, error))
            }
            LoweredOp::TypedStorage { table, columns, domain, rewind_exempt } =>
                self.define_typed_storage(&table, &columns, domain, rewind_exempt).map_err(|error| NotApplied::declaring(&table, error)),
            _ => Err(crate::errors::invalid_record().into()),
        }
    }

    /// Applies the operations that a typed submission or a decision of the database's own lowers to.
    pub(super) fn execute_adapter(
        &mut self, ops: super::adapter_resolve::Lowered, author: Author,
    ) -> std::result::Result<(), NotApplied> {
        use super::adapter_resolve::LoweredOp;
        self.author = author;
        let cut = self.terms();
        for op in ops {
            match op {
                LoweredOp::Put { table, id, valid, mut cells } => {
                    let (valid, expires_at) = self.prepare_adapter_put(&table, &id, valid, &mut cells, cut)?;
                    self.key_placed(&table, &id, Some(&cells))?;
                    // No write lands a row carrying a unit an erase ordered at or before this decision closed.
                    let units = erased_units::row_units(cells.get(rtdb_typed::model::UNITS));
                    rtdb_typed::erase::check_units(&*self, units.iter().map(Vec::as_slice))?;
                    self.write(&table, id, valid, Written::Put(cells, expires_at))?;
                }
                LoweredOp::CloseUnits(units) => {
                    for unit in units {
                        self.close_unit(&unit)?;
                    }
                }
                other => self.execute_adapter_op(other, cut)?,
            }
        }
        Ok(self.fold_tallies()?)
    }

    fn collect_carrier_cells(&self, carriers: &BTreeSet<&rtdb_typed::submit::Key>) -> Result<BTreeMap<rtdb_typed::submit::Key, RowCell>> {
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
        Ok(cells_by_key)
    }

    fn partition_binding_verdicts<'v>(
        verdicts: &'v [rtdb_typed::erase::binding::CarrierBinding],
    ) -> (Vec<&'v rtdb_typed::erase::binding::LineageAttach>, Vec<(&'v rtdb_typed::erase::binding::CarrierBinding, rtdb_typed::erase::binding::BindingDecision, Option<rtdb_value::coord::DatabaseId>)>) {
        use rtdb_typed::erase::binding::CarrierBindingVerdict;
        let mut lineage = Vec::new();
        let mut attached = BTreeSet::new();
        let mut premises = Vec::new();
        for verdict in verdicts {
            match &verdict.verdict {
                CarrierBindingVerdict::LineageAttach(attach) => {
                    if attached.insert((attach.unit, attach.descendant)) { lineage.push(attach); }
                }
                CarrierBindingVerdict::Binding { decision, adopted_from } if adopted_from.is_some() =>
                    premises.push((verdict, *decision, *adopted_from)),
                CarrierBindingVerdict::Binding { .. } => {}
            }
        }
        (lineage, premises)
    }

    pub(super) fn record_binding_premises(
        &mut self, verdicts: &[rtdb_typed::erase::binding::CarrierBinding],
    ) -> Result<()> {
        let (lineage, verdicts) = Self::partition_binding_verdicts(verdicts);
        self.effects.extend(lineage.into_iter().map(|attach| Effect::LineageAttach(attach.clone())));
        if verdicts.is_empty() { return Ok(()); }
        let carriers: BTreeSet<_> = verdicts.iter().map(|(verdict, _, _)| &verdict.carrier).collect();
        let cells_by_key = self.collect_carrier_cells(&carriers)?;
        let mut recorded = BTreeSet::new();
        for (verdict, decision, adopted_from) in verdicts {
            let carrier = *cells_by_key.get(&verdict.carrier).ok_or_else(crate::errors::invalid_record)?;
            if recorded.insert((carrier, verdict.point, adopted_from)) {
                self.effects.push(Effect::BindingPremise { carrier, point: verdict.point, decision, adopted_from });
            }
        }
        Ok(())
    }

    fn load_kept_definition(&self, table: &TableRef) -> Result<Option<rtdb_typed::model::Defined>> {
        use crate::typed::cells;
        use rtdb_typed::{index_projection, model::TableName};
        let Some(name) = TableName::new(&table.schema, &table.table) else { return Ok(None); };
        let id = EntityId::Binary(cells::definition_id(&name));
        let Some(stored) = self.row(&cells::definitions(), &id, self.cut.system_time)?.and_then(|row| row.cells) else { return Ok(None); };
        let defined = cells::decode_definition(&stored)?;
        let has_kept = index_projection::maintained_keys(&defined, 0, self.cut.system_time.0)
            .any(|(_, projection, _, _)| index_projection::keeps_on_erase(&projection));
        Ok(has_kept.then_some(defined))
    }

    fn load_kept_visible_row(
        &self, table: &TableRef, row_id: &EntityId, iid: rtdb_value::id::Iid, expires: bool,
    ) -> Result<Option<(Version, Option<i64>)>> {
        let unread = self.view.reads.aside(table, iid, self.cut.system_time)?;
        if !unread.is_empty() {
            tracing::error!(table = %table, %iid, columns = ?unread,
                "An erase takes a row with a cell that no reader decodes. The totals that keep erased rows count one row too few");
            return Ok(None);
        }
        let Some(visible) = self.row(table, row_id, self.cut.system_time)? else { return Ok(None); };
        let Some(stored) = visible.cells.as_ref() else { return Ok(None); };
        let deadline = if expires { crate::typed::cells::expiry(stored)? } else { None };
        Ok(Some((visible, deadline)))
    }

    fn erased_source_version(
        &self, table: &TableRef, iid: rtdb_value::id::Iid, visible: &Version, stored: &StructFields<Value>,
    ) -> Result<rtdb_index::projection::VersionId> {
        let forged = || super::db_writer::kept_event_forged("A kept transfer could not identify its erased predecessor");
        let events = self.view.reads.believed(table, iid, self.cut.system_time)?;
        let source = events.iter().find(|source| source.system_from == visible.system_from && source.valid_time == visible.valid
            && super::db_writer::event_version(source) == visible.position
            && matches!(&source.operation, rtdb_format::event::StoredOperation::Put(cells) if crate::record_effect::same_image(cells, stored))).ok_or_else(forged)?;
        Ok(rtdb_fold_persisted::index::derive::version_of(source))
    }

    fn load_kept_target(
        &self, table: &TableRef, row_id: &EntityId, iid: rtdb_value::id::Iid,
    ) -> Result<Option<(rtdb_typed::model::Defined, Version, Option<i64>)>> {
        let Some(defined) = self.load_kept_definition(table)? else { return Ok(None); };
        let Some((visible, deadline)) = self.load_kept_visible_row(table, row_id, iid, defined.def.expires)? else { return Ok(None); };
        Ok(Some((defined, visible, deadline)))
    }

    fn kept_on_erase<'d>(
        &self, defined: &'d rtdb_typed::model::Defined,
    ) -> Vec<(&'d str, rtdb_index::projection::Projection, &'d [rtdb_typed::model::ColumnDef], rtdb_index::section::SectionKey)> {
        use rtdb_typed::index_projection;
        index_projection::maintained_keys(defined, 0, self.cut.system_time.0)
            .filter(|(_, projection, _, _)| index_projection::keeps_on_erase(projection))
            .collect()
    }

    /// Derive the carry from the exact version the erase ends, using the table generation's committed coverage.
    fn kept_counts(
        &self, table: &TableRef, row_id: &EntityId, iid: rtdb_value::id::Iid, versions: &[rtdb_fold_core::erasure::EraseMark],
    ) -> Result<BTreeSet<KeptCount>> {
        use rtdb_typed::index_projection;

        // The group and the sums of a kept event come from the row. A row that lacks a cell carries none, and no group is guessed.
        let Some((defined, visible, deadline)) = self.load_kept_target(table, row_id, iid)? else { return Ok(BTreeSet::new()); };
        let mut kept = self.kept_on_erase(&defined);
        kept.retain(|(_, projection, _, _)| index_projection::counts_erased(projection, deadline, self.cut.system_time.0));
        if kept.is_empty() { return Ok(BTreeSet::new()); }
        let forged = || super::db_writer::kept_event_forged("A kept transfer could not identify its erased predecessor");
        let stored = visible.cells.as_ref().ok_or_else(forged)?;
        let version = self.erased_source_version(table, iid, &visible, stored)?;
        if !versions.iter().any(|mark| mark.time == visible.system_from && mark.version == version.version && mark.ordinal == version.ordinal) {
            return Err(forged());
        }
        self.build_kept_counts(table, &defined, row_id, &visible, version, deadline, kept)
    }

    fn build_kept_counts(
        &self, table: &TableRef, defined: &rtdb_typed::model::Defined, row_id: &EntityId,
        visible: &Version, version: rtdb_index::projection::VersionId, deadline: Option<i64>,
        kept: Vec<(&str, rtdb_index::projection::Projection, &[rtdb_typed::model::ColumnDef], rtdb_index::section::SectionKey)>,
    ) -> Result<BTreeSet<KeptCount>> {
        use crate::typed::cells;
        use rtdb_typed::index_projection;
        use rtdb_index::{derive::ProjectableImage, kept_total::KeptEvent};
        let forged = || super::db_writer::kept_event_forged("A kept transfer could not identify its erased predecessor");
        let EntityId::Binary(key) = row_id else { return Err(forged()); };
        let (place, _) = rtdb_value::place::split_key(key).ok_or_else(forged)?;
        let stored = visible.cells.as_ref().ok_or_else(forged)?;
        let image = index_projection::Image { row: cells::row(defined, key, visible.valid, stored)?, version };
        let generation = self.meta.table(table).ok_or_else(forged)?.generation;
        kept.into_iter().map(|(index, projection, added, section)| {
            let group = index_projection::kept_group(&defined, &projection, &image.project(added))?;
            let event = Some(KeptEvent {
                database: self.cut.basis.database_id(), ended_at: self.cut.basis.position(),
                owner: rtdb_value::coord::HOME_OWNER, table: table.clone(), generation,
                projection: section.identity, place: place.to_vec(), version, deadline,
            });
            Ok(KeptCount { index: index.to_owned(), projection: section.identity, event, group })
        }).collect()
    }

    /// Records the family erase for which this member owes a ledger entry, or its `part` where `more` follow.
    pub(super) fn resolve_family(&mut self, erase: &rtdb_fold_core::erasure::FamilyErase, part: u64, more: bool) {
        self.effects.push(Effect::FamilyErase {
            issuer: erase.issuer,
            position: erase.position,
            units: erase.units.iter().copied().collect(),
            part,
            more,
        });
    }

    /// Records that later records name the versions of the units this one closes.
    pub(super) fn owe_rows(&mut self, subjects: u64) { self.effects.push(Effect::RowsOwed { subjects }); }

    /// Closes a unit at this decision in the marker table.
    fn close_unit(&mut self, unit: &[u8]) -> Result<()> {
        let id = erased_units::marker_id(unit);
        let cells = StructFields::from([("_id".to_owned(), id.as_value())]);
        self.write(&erased_units::marker_table(), id, Interval::ALL, Written::Put(cells, None))
    }

    /// Ends each of `rows` of `table` over `valid`, every removal depending on `units`.
    fn execute_delete<'r>(
        &mut self, table: &TableRef, rows: impl IntoIterator<Item = (&'r EntityId, Option<&'r EntityId>)>,
        valid: Option<ValidTime>, cut: Cut, units: &BTreeSet<Vec<u8>>,
    ) -> Result<()> {
        let definition = self.write_definition(table)?;
        if definition.visibility.is_some() && !valid.is_some_and(ValidTime::is_literal) {
            return Err(labelled_time_error());
        }
        let valid = effective_valid(valid, cut.system_time)?;
        for (id, locality) in rows {
            let placed = self.key_placed_delete(table, id, locality)?;
            self.authorize_write(table, id, valid, &definition, None)?;
            match placed {
                Some(iid) => self.delete_at(table, id.clone(), iid, valid, units)?,
                None => self.write(table, id.clone(), valid, Written::Delete(units))?,
            }
        }
        Ok(())
    }

    fn execute_put_rows(&mut self, table: &TableRef, rows: &[Row], if_absent: bool, visibility: &DecisionScope) -> Result<()> {
        let definition = self.write_definition(table)?;
        for row in rows {
            let (valid, cells, expires_at) = self.put_cells(table, &definition, row)?;
            self.key_placed(table, &row.id, Some(&cells))?;
            if if_absent && self.present(table, &row.id, valid, visibility)? {
                return Err(Anomaly::from_code(crate::errors::ALREADY_PRESENT, "The put overlaps an existing row"));
            }
            self.write(table, row.id.clone(), valid, Written::Put(cells, expires_at))?;
        }
        Ok(())
    }

    fn execute_erase_effect(&mut self, effect: &RowEffect) -> Result<()> {
        match effect {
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
            _ => {}
        }
        Ok(())
    }

    fn execute_row(&mut self, effect: &RowEffect, cut: Cut, visibility: &DecisionScope) -> Result<()> {
        match effect {
            RowEffect::Put { table, rows, if_absent } => self.execute_put_rows(table, rows, *if_absent, visibility),
            RowEffect::Delete { table, ids, valid } =>
                self.execute_delete(table, ids.iter().map(|id| (id, None)), *valid, cut, &BTreeSet::new()),
            RowEffect::DeletePlaced { table, rows, valid } =>
                self.execute_delete(table, rows.iter().map(|row| (&row.id, Some(&row.locality))), *valid, cut, &BTreeSet::new()),
            RowEffect::Erase { .. } | RowEffect::ErasePlaced { .. } => self.execute_erase_effect(effect),
        }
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

    fn check_put_row_visibility(&self, definition: &BranchTable, row: &Row) -> Result<()> {
        let Some(visibility) = &definition.visibility else { return Ok(()); };
        let has_label = matches!(row.cells.get(&visibility.column), Some(Cell::Value(_)));
        let valid_literal = row.valid.is_some_and(ValidTime::is_literal);
        let all_literal = row.cells.values().all(|cell| matches!(cell, Cell::Value(_)));
        match candidate_step::labelled_put_valid(true, has_label, valid_literal, all_literal) {
            LabelledPutGate::Admit => Ok(()),
            LabelledPutGate::InvalidLabel => Err(invalid_label()),
            LabelledPutGate::InvalidTimeOrCells => Err(labelled_time_error()),
        }
    }

    /// A put's valid interval, its stored cells (with `_id` and the written basis), and when the table's TTL expires it.
    fn put_cells(&mut self, table: &TableRef, definition: &BranchTable, row: &Row)
        -> Result<(Interval, StructFields<Value>, Option<Timestamp>)>
    {
        let cut = self.terms();
        self.check_put_row_visibility(definition, row)?;
        let valid = effective_valid(row.valid, cut.system_time)?;
        let resolve = |(name, value): (&String, &Cell)| (name.clone(), value.resolve(cut));
        let mut cells = if row.cells.keys().is_sorted() {
            row.cells.iter().map(resolve).collect::<StructFields<_>>()
        } else {
            row.cells.sorted().into_iter().map(resolve).collect()
        };
        let expires_at = self.admit_put_cells(table, &row.id, valid, definition, &mut cells)?;
        Ok((valid, cells, expires_at))
    }

    fn admit_put_cells(&mut self, table: &TableRef, id: &EntityId, valid: Interval,
        definition: &BranchTable, cells: &mut StructFields<Value>,
    ) -> Result<Option<Timestamp>> {
        if cells.contains_key("_id") {
            return Err(Anomaly::from_code(rtdb_fold_persisted::errors::RESERVED_FIELD, "The put supplies its ID separately"));
        }
        definition.schema.admit_key(id)?;
        validate_cells(definition, cells)?;
        cells.insert("_id".into(), id.as_value());
        let expires_at = definition.ttl_micros.map(|ttl| expiry(self.cut.system_time, ttl)).transpose()?;
        self.authorize_write(table, id, valid, definition, Some(cells))?;
        Ok(expires_at)
    }

    /// A put that expires inside its valid interval is a put up to the expiry and a delete after it.
    fn write(&mut self, table: &TableRef, id: EntityId, valid: Interval, written: Written<'_>) -> Result<()> {
        self.remember(table, &id)?;
        let mut writes = [None, None];
        let empty = BTreeSet::new();
        let units = match written {
            Written::Put(mut cells, expires_at) => {
                cells.insert(SystemColumn::WrittenBasis.name().into(), Value::Binary(self.cut.basis.to_bytes().to_vec()));
                let (live, expired) = put_intervals(valid, expires_at)?;
                writes[0] = live.map(|span| (span, Some(cells)));
                writes[1] = expired.map(|span| (span, None));
                &empty
            }
            Written::Delete(carried) => {
                writes[0] = Some((valid, None));
                carried
            }
        };
        let by_column = self.placement(table).column().is_some_and(|column| column != "_id");
        for (valid, cells) in writes.into_iter().flatten() {
            let put = cells.as_ref().map(|_| self.effects.len());
            self.own(table, &id).versions.push(LocalVersion { valid, put });
            self.effects.push(match cells {
                Some(cells) => Effect::Put { table: table.clone(), valid, cells },
                // A TTL delete follows the put at the iid the decision keyed it at.
                None if by_column => Effect::DeletePlaced { table: table.clone(), id: id.clone(), iid: self.view.reads.entity_iid(table, &id)?, valid, units: units.clone() },
                None => Effect::Delete { table: table.clone(), id: id.clone(), valid, units: units.clone() },
            });
        }
        self.touched.insert(table.clone());
        Ok(())
    }

    /// Deletes `id`'s row of a table placed by another column over `valid` at `iid`, where this decision keyed it:
    /// [`Self::write`]'s delete, named by the iid staging cannot take from `_id` alone.
    fn delete_at(
        &mut self, table: &TableRef, id: EntityId, iid: rtdb_value::id::Iid, valid: Interval, units: &BTreeSet<Vec<u8>>,
    ) -> Result<()> {
        self.remember(table, &id)?;
        self.own(table, &id).versions.push(LocalVersion { valid, put: None });
        self.effects.push(Effect::DeletePlaced { table: table.clone(), id, iid, valid, units: units.clone() });
        self.touched.insert(table.clone());
        Ok(())
    }

    /// Erases `id`'s row of `table`, keyed already, once its scope labels authorize it. The erase also removes what
    /// an earlier table of the name stored there, so those labels must admit it too. They do not count as mixed labels.
    fn erase_entity(&mut self, table: &TableRef, id: &EntityId, definition: &BranchTable) -> Result<()> {
        if let Some(visibility) = &definition.visibility {
            let labels = |history: Vec<Version>| history.iter()
                .filter_map(|version| Some(visibility.label(version.cells.as_ref()?).map(<[u8]>::to_vec)))
                .collect::<BTreeSet<_>>();
            let mut unread = false;
            let stored = self.over(table, id, |reads, table, id| {
                let read = super::db_writer::shown_read(&self.meta, self.view.head.snapshot(), table, reads.entity_iid(table, id)?);
                let shown = reads.shown(&read)?;
                unread = shown.lacks.contains(&visibility.column);
                Ok(super::db_writer::versions(&shown.versions))
            })?;
            // Only a writer without a scope may erase a row whose label nobody can read.
            if unread { self.admit_labels(&BTreeSet::from([None]))?; }
            self.admit_labels(&labels(stored.clone()))?;
            let current = labels(current_generation(&self.meta, table, stored));
            self.affect_labels(definition, current)?;
        }
        self.erase(table, id)
    }

    /// Erases `id`'s row of `table`. A row of a table placed by another column is erased by the iid the decision keyed
    /// it at, since staging cannot take its place from `_id` alone; every other row by its `_id`.
    fn erase(&mut self, table: &TableRef, id: &EntityId) -> Result<()> {
        self.remember_erased(table, id)?;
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

    fn present(&self, table: &TableRef, id: &EntityId, valid: Interval, visibility: &DecisionScope) -> Result<bool> {
        let history = self.standing(table, id, valid.lower())?;
        let mut present = false;
        for (_, _, version) in visible_segments(&history, valid) {
            super::decide::require_version(visibility, &self.meta, table, version)?;
            present = true;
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
        let history = self.standing(table, id, valid.lower())?;
        let mut labels = visible_segments(&history, valid)
            .filter_map(|(_, _, version)| Some(visibility.label(version.cells.as_ref()?).map(<[u8]>::to_vec)))
            .collect::<BTreeSet<_>>();
        if let Some(cells) = cells {
            labels.insert(Some(visibility.label(cells).ok_or_else(invalid_label)?.to_vec()));
        }
        self.authorize_labels(definition, labels)
    }

    fn authorize_labels(&mut self, definition: &BranchTable, labels: BTreeSet<Option<Vec<u8>>>) -> Result<()> {
        self.admit_labels(&labels)?;
        self.affect_labels(definition, labels)
    }

    /// Admits a change of rows with `labels`, `None` for a stored row that states none. A scoped writer that changes no row
    /// gets the refusal of a row that it may not change, so the answer does not tell whether the row is there.
    fn admit_labels(&self, labels: &BTreeSet<Option<Vec<u8>>>) -> Result<()> {
        use rtdb_typed::judge::write_gate;

        let every = self.scope.is_none();
        let admits = |label: &[u8]| self.scope.is_some_and(|scope| scope.write.contains(label));
        let may_change = |label: &Option<Vec<u8>>| write_gate::may_change(write_gate::Written::Row(label.as_deref()), every, admits);
        if !candidate_step::scoped_labels_admitted(every, labels.is_empty(), labels.iter().all(may_change)) {
            return Err(write_scope_error());
        }
        Ok(())
    }

    /// Counts `labels` as changed by this decision, which a table of a single label per transaction limits to one.
    fn affect_labels(&mut self, definition: &BranchTable, labels: BTreeSet<Option<Vec<u8>>>) -> Result<()> {
        self.affected_labels.extend(labels.into_iter().flatten());
        self.single_scope |= definition.single_scope_per_tx;
        if candidate_step::single_scope_exceeded(self.single_scope, self.affected_labels.len()) {
            return Err(Anomaly::from_code(crate::errors::MIXED_WRITE_SCOPES, "The transaction must use a single scope label"));
        }
        Ok(())
    }

    fn definition(&self, table: &TableRef) -> Result<BranchTable> {
        validate_table(table)?;
        let definition = self.meta.definition(table, self.cut.basis).cloned().unwrap_or_default();
        if definition.dropped {
            return Err(Anomaly::from_code(crate::errors::UNKNOWN_TABLE, "The table has been dropped").with_table(table));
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
        if !candidate_step::scoped_table_definition_admitted(self.scope.is_some(), definition.visibility.is_some()) {
            return Err(write_scope_error());
        }
        Ok(definition)
    }

    /// Every stored version of `id`'s row of `table`, newest first, those of an earlier table of the name too.
    fn stored(&self, table: &TableRef, id: &EntityId) -> Result<Vec<Version>> { self.over(table, id, Reads::history) }

    /// This decision's own writes of `id`'s row over the versions of it that `read` gives, newest first.
    fn over(
        &self, table: &TableRef, id: &EntityId, read: impl FnOnce(&Reads<'a>, &TableRef, &EntityId) -> Result<Vec<Version>>,
    ) -> Result<Vec<Version>> {
        let own = self.own.get(table).and_then(|rows| rows.get(id));
        let prior = if own.is_some_and(|own| own.erased) { Vec::new() } else { read(self.view.reads, table, id)? };
        match own {
            Some(own) => own.versions.iter().rev().map(|version| version.materialize(self)).chain(prior.into_iter().map(Ok)).collect(),
            None => Ok(prior),
        }
    }

    fn write_definition(&self, table: &TableRef) -> Result<BranchTable> {
        let definition = self.definition(table);
        let has_vis = definition.as_ref().is_ok_and(|def| def.visibility.is_some());
        if !candidate_step::scoped_table_definition_admitted(self.scope.is_some(), has_vis) {
            return Err(write_scope_error());
        }
        definition
    }

    /// Installs the backing storage of a typed table or index without applying the document-schema key contract.
    /// Typed keys and user columns are admitted against their registry row. The table keeps the dependency domain its
    /// definition declares, which the typed registry holds fixed across redefinitions.
    fn define_typed_storage(
        &mut self, table: &TableRef, columns: &StructFields<LogicalType>, domain: Option<rtdb_value::domain::DomainDecl>,
        rewind_exempt: bool,
    ) -> Result<()> {
        self.require_unrestricted()?;
        validate_table(table)?;
        if let Some(domain) = &domain {
            self.admit_domain(domain)?;
        }
        self.fold_tallies()?;
        let prior = self.meta.definition(table, self.cut.basis).cloned();
        if prior.as_ref().is_some_and(|prior| prior.rewind_exempt != rewind_exempt) {
            return Err(Anomaly::from_code(crate::errors::REWIND_EXEMPT_IMMUTABLE,
                "A table keeps what its first definition said about restores, across a drop too"));
        }
        let definition = typed_storage(prior.unwrap_or_default(), columns, domain, rewind_exempt)?;
        self.define(table, &definition)?;
        self.declared.insert(table.clone());
        Ok(())
    }

    /// Admits a definition's dependency domain: one shape per name for the life of the database, the shape its epochs
    /// already hold or another table of this head declares, and at most [`MAX_DOMAINS`] names, so the epochs the head
    /// persists stay bounded. Refused `rtdb.domain/invalid` before any effect.
    ///
    /// [`MAX_DOMAINS`]: rtdb_value::domain::MAX_DOMAINS
    fn admit_domain(&self, domain: &rtdb_value::domain::DomainDecl) -> Result<()> {
        self.meta.index().structural_epochs().admit_domain(
            self.meta.tables(self.cut.basis).filter_map(|(_, definition)| definition.domain.as_ref()), domain,
        )
    }

    fn declare_schema(&self, table: &TableRef, definition: &mut BranchTable, columns: &StructFields<LogicalType>) -> Result<()> {
        for name in columns.keys().filter(|name| *name != "_id") { validate_column(name)?; }
        let schema = definition.schema.declare(columns)?;
        if let Some(visibility) = &definition.visibility { validate_label_column(&schema, visibility)?; }
        if std::mem::take(&mut definition.dropped) {
            // The dropped table's erasability and history access were its history's; the table declared anew declares its own.
            definition.erasable = false;
            definition.history = rtdb_fold_persisted::meta::HistoryAccess::Current;
        } else if !definition.schema.is_declared() {
            self.require_history_conforms(table, &BranchTable { schema: schema.clone(), ..definition.clone() })?;
        }
        definition.schema = schema;
        Ok(())
    }

    fn index_name_conflicts_primary(&self, table: &TableRef, name: &str) -> bool {
        self.meta.tables(self.cut.basis).any(|(other, def)| {
            (other != table && def.indexes.contains_key(name))
                || def.side_indexes.contains_key(name)
                || def.staged_side_indexes.contains_key(name)
        })
    }

    fn validate_existing_index_keys(&self, table: &TableRef, index: &IndexDefinition) -> Result<()> {
        for (_, history) in self.entities(table)? {
            for cells in history.iter().filter_map(|version| version.cells.as_ref()) {
                if let Some(cell) = cells.get(&index.column) { validate_index_key(&index.column, cell)?; }
            }
        }
        Ok(())
    }

    fn declare_index(&self, table: &TableRef, definition: &mut BranchTable, index: &IndexDefinition) -> Result<()> {
        let columns = index.columns().collect::<BTreeSet<_>>();
        if !candidate_step::index_columns_valid(index.name.is_empty(), columns.len(), index.additional_columns.len()) {
            return Err(Anomaly::from_code(crate::errors::INVALID_INDEX, "An index needs a name and distinct columns"));
        }
        for name in columns.into_iter().filter(|name| *name != "_id") { validate_column(name)?; }
        if self.index_name_conflicts_primary(table, &index.name) {
            return Err(Anomaly::from_code(crate::errors::INDEX_EXISTS, "An index with that name already covers another table"));
        }
        if definition.indexes.get(&index.name).is_some_and(|old| old != index) {
            return Err(Anomaly::from_code(crate::errors::INDEX_EXISTS, "An index with that name already has a different definition"));
        }
        if index.uses_byte_keys(&definition.schema) { self.validate_existing_index_keys(table, index)?; }
        definition.indexes.insert(index.name.clone(), index.clone());
        Ok(())
    }

    fn validate_side_index_shape(&self, table: &TableRef, side: &SideIndexDeclaration) -> Result<()> {
        use rtdb_format::{spatial_index_spec::{SPATIAL_KIND, SpatialSpec}, vector_index_spec::{VECTOR_KIND, VectorSpec}};
        rtdb_format::derived::IndexDeclaration::validate_name(&side.name)?;
        let unique = side.columns.iter().collect::<BTreeSet<_>>().len();
        if !candidate_step::side_index_columns_valid(side.columns.len(), unique) {
            return Err(Anomaly::from_code(crate::errors::INVALID_INDEX, "A side index requires 1 to 16 distinct stored columns"));
        }
        if side.kind == VECTOR_KIND { VectorSpec::validate_partition_columns(&side.partition_columns)?; }
        else if side.kind == SPATIAL_KIND { SpatialSpec::validate_partition_columns(&side.partition_columns)?; }
        for column in side.columns.iter().chain(&side.partition_columns) { validate_column(column)?; }
        Ok(())
    }

    fn index_name_conflicts_side(&self, table: &TableRef, name: &str) -> bool {
        self.meta.tables(self.cut.basis).any(|(other, def)| {
            def.indexes.contains_key(name)
                || (other != table && (def.side_indexes.contains_key(name) || def.staged_side_indexes.contains_key(name)))
        })
    }

    fn declare_side_index(&self, table: &TableRef, definition: &mut BranchTable, side: &SideIndexDeclaration, cut: Cut) -> Result<bool> {
        self.validate_side_index_shape(table, side)?;
        if self.index_name_conflicts_side(table, &side.name) {
            return Err(Anomaly::from_code(crate::errors::INDEX_EXISTS, "An index with that name already has a different definition"));
        }
        let next = rtdb_format::derived::IndexDeclaration {
            table: table.clone(), name: side.name.clone(), kind: side.kind.clone(), columns: side.columns.clone(),
            partition_columns: side.partition_columns.clone(), generation: cut.basis.position(), spec: side.spec.clone(),
        };
        let prior = definition.side_indexes.get(&side.name);
        let held = definition.staged_side_indexes.get(&side.name).filter(|stage| stage.lease.valid_at(cut.system_time.0));
        let action = candidate_step::side_index_action(
            prior.is_some(), prior.is_some_and(|p| p.same_definition(&next)), side.prepare.is_some(),
            side.prepare.as_ref().is_some_and(|l| l.valid_at(cut.system_time.0)),
            rtdb_fold_persisted::index::sql::maintained_kind(&next.kind), held.is_some(),
            held.zip(side.prepare.as_ref()).is_some_and(|(h, l)| h.lease.owner == l.owner),
            held.is_some_and(|h| h.declaration.same_definition(&next)),
        );
        apply_side_index_action(definition, side, next, cut, action)
    }

    fn declare_ttl(definition: &mut BranchTable, ttl: Option<u64>, cut: Cut) -> Result<()> {
        if !candidate_step::ttl_allowed(definition.visibility.is_some(), ttl.is_some()) { return Err(labelled_time_error()); }
        if let Some(ttl) = ttl { expiry(cut.system_time, ttl)?; }
        definition.ttl_micros = ttl;
        Ok(())
    }

    fn declare_constraint(table: &TableRef, definition: &mut BranchTable, name: &str, range: Option<&CountRange>) -> Result<()> {
        if name.is_empty() { return Err(Anomaly::from_code(crate::errors::INVALID_CONSTRAINT, "A constraint needs a name")); }
        if let Some(range) = range {
            if !candidate_step::range_constraint_target_valid(&range.table == table, definition.indexes.contains_key(&range.index)) {
                return Err(Anomaly::from_code(crate::errors::INVALID_CONSTRAINT, "Declare the constraint's range index on the same table"));
            }
            if definition.grouped_constraints.contains_key(name) {
                return Err(Anomaly::from_code(crate::errors::CONSTRAINT_EXISTS, "The name belongs to a grouped constraint"));
            }
            definition.constraints.insert(name.to_owned(), range.clone());
        } else {
            definition.constraints.remove(name);
            definition.grouped_constraints.remove(name);
        }
        Ok(())
    }

    fn declare_grouped_constraint(definition: &mut BranchTable, name: &str, rule: &GroupedCount) -> Result<()> {
        if !candidate_step::grouped_constraint_valid(name.is_empty(), rule.prefix_bytes == Some(0)) {
            return Err(Anomaly::from_code(crate::errors::INVALID_CONSTRAINT, "A grouped constraint needs a name and a positive prefix width"));
        }
        validate_column(&rule.column)?;
        for column in rule.equals.keys() { validate_column(column)?; }
        if definition.constraints.contains_key(name) {
            return Err(Anomaly::from_code(crate::errors::CONSTRAINT_EXISTS, "The name belongs to a range constraint"));
        }
        definition.grouped_constraints.insert(name.to_owned(), rule.clone());
        Ok(())
    }

    fn table_holds_live_rows(&self, table: &TableRef) -> Result<bool> {
        Ok(self.entities(table)?.iter().any(|(_, history)| history.iter().any(|version| version.cells.is_some())))
    }

    fn declare_visibility(&self, table: &TableRef, definition: &mut BranchTable, visibility: &ScopeTagColumn) -> Result<bool> {
        if let Some(builtin) = ScopeTagColumn::builtin(table) {
            if builtin == visibility { return Ok(true); }
            return Err(Anomaly::from_code(crate::errors::VISIBILITY_DECLARATION, "The kernel table keeps its visibility column"));
        }
        validate_label_column(&definition.schema, visibility)?;
        let same = definition.visibility.as_ref() == Some(visibility);
        let needs_row_check = candidate_step::visibility_declare_action(definition.ttl_micros.is_some(), same, definition.visibility.is_some(), false)
            == VisibilityDeclareAction::Admit;
        let holds_rows = needs_row_check && self.table_holds_live_rows(table)?;
        match candidate_step::visibility_declare_action(definition.ttl_micros.is_some(), same, definition.visibility.is_some(), holds_rows) {
            VisibilityDeclareAction::RefuseTtlConflict => Err(labelled_time_error()),
            VisibilityDeclareAction::NoOp => Ok(false),
            VisibilityDeclareAction::RefuseImmutableOrNonEmpty => Err(Anomaly::from_code(
                crate::errors::VISIBILITY_DECLARATION, "Declare a stable visibility column before writing the table",
            )),
            VisibilityDeclareAction::Admit => { definition.visibility = Some(visibility.clone()); Ok(false) }
        }
    }

    fn declare_drop_index(definition: &mut BranchTable, name: &str) -> Result<()> {
        if definition.constraints.values().any(|range| range.index == name) {
            return Err(Anomaly::from_code(crate::errors::INDEX_IN_USE, "A constraint of the table ranges over the index"));
        }
        if !candidate_step::drop_index_removed(
            definition.indexes.remove(name).is_some(),
            definition.side_indexes.remove(name).is_some(),
            definition.staged_side_indexes.remove(name).is_some(),
        ) {
            return Err(Anomaly::from_code(crate::errors::UNKNOWN_INDEX, "The table has no index of that name"));
        }
        Ok(())
    }

    fn declare_single_scope(&mut self, definition: &mut BranchTable) -> Result<()> {
        match candidate_step::single_scope_action(definition.visibility.is_some(), self.affected_labels.len()) {
            SingleScopeAction::RefuseNoVisibility => Err(Anomaly::from_code(crate::errors::VISIBILITY_COLUMN_REQUIRED, "The table requires a visibility column")),
            SingleScopeAction::RefuseMixedScopes => Err(Anomaly::from_code(crate::errors::MIXED_WRITE_SCOPES, "The transaction must use a single scope label")),
            SingleScopeAction::Admit => {
                definition.single_scope_per_tx = true;
                self.single_scope = true;
                Ok(())
            }
        }
    }

    fn apply_policy_declaration(&mut self, table: &TableRef, definition: &mut BranchTable, change: &Declaration, cut: Cut) -> Result<bool> {
        match change {
            Declaration::Drop => { *definition = dropped_storage(std::mem::take(definition), cut.basis.position()); Ok(false) }
            Declaration::Visibility(visibility) => self.declare_visibility(table, definition, visibility),
            Declaration::Erasable => { definition.erasable = true; Ok(false) }
            Declaration::History(access) => { definition.history = *access; Ok(false) }
            Declaration::DropIndex(name) => Self::declare_drop_index(definition, name).map(|()| false),
            Declaration::SingleScopePerTx => self.declare_single_scope(definition).map(|()| false),
            _ => Err(Anomaly::from_code(crate::errors::PLACEMENT_DECLARATION, "A placement is fixed apart from the table's definition")),
        }
    }

    fn apply_declaration(&mut self, table: &TableRef, definition: &mut BranchTable, change: &Declaration, cut: Cut) -> Result<bool> {
        match change {
            Declaration::Schema(columns) => self.declare_schema(table, definition, columns).map(|()| false),
            Declaration::Index(index) => self.declare_index(table, definition, index).map(|()| false),
            Declaration::SideIndex(side) => self.declare_side_index(table, definition, side, cut),
            Declaration::Ttl(ttl) => Self::declare_ttl(definition, *ttl, cut).map(|()| false),
            Declaration::Constraint { name, range } => Self::declare_constraint(table, definition, name, range.as_ref()).map(|()| false),
            Declaration::GroupedConstraint { name, rule } => Self::declare_grouped_constraint(definition, name, rule).map(|()| false),
            other => self.apply_policy_declaration(table, definition, other, cut),
        }
    }

    fn declare(&mut self, table: &TableRef, change: &Declaration) -> Result<()> {
        validate_table(table)?;
        let cut = self.terms();
        let previous = self.meta.table(table).cloned();
        let mut definition = self.meta.definition(table, self.cut.basis).cloned().unwrap_or_default();
        if !candidate_step::dropped_redeclare_allowed(definition.dropped, matches!(change, Declaration::Schema(_))) {
            return Err(Anomaly::from_code(crate::errors::UNKNOWN_TABLE, "Redeclaring a dropped table requires its schema").with_table(table));
        }
        if self.apply_declaration(table, &mut definition, change, cut)? { return Ok(()); }
        self.define(table, &definition)?;
        self.count_declared_groups(table, previous.as_ref(), &definition)?;
        self.recount_declared_indexes(table, &definition)?;
        self.declared.insert(table.clone());
        Ok(())
    }

    pub(super) fn check_constraints(&self, visibility: &DecisionScope) -> Result<()> {
        let cut = self.terms();
        let constrained = self.meta.tables(self.cut.basis)
            .filter(|(table, definition)| {
                !definition.constraints.is_empty() && (self.declared.contains(*table) || self.touched.contains(*table))
            })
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

fn check_staged_side_definition(
    held: Option<&rtdb_fold_persisted::side_index_stage::SideIndexStage>,
    next: &rtdb_format::derived::IndexDeclaration,
) -> Result<()> {
    if held.is_some_and(|prior| !prior.declaration.same_definition(next)) {
        return Err(Anomaly::from_code(crate::errors::INDEX_EXISTS, "An index with that name already has a different staged definition"));
    }
    Ok(())
}

fn stage_side_index(
    definition: &mut BranchTable, side: &SideIndexDeclaration, next: rtdb_format::derived::IndexDeclaration, cut: Cut,
) -> Result<bool> {
    let held = definition.staged_side_indexes.get(&side.name).filter(|stage| stage.lease.valid_at(cut.system_time.0));
    if let Some(lease) = &side.prepare {
        if !lease.valid_at(cut.system_time.0) || !rtdb_fold_persisted::index::sql::maintained_kind(&next.kind) {
            return Err(Anomaly::from_code(crate::errors::INVALID_INDEX, "Index preparation requires a maintained projection and a live lease"));
        }
        if held.is_some_and(|prior| prior.lease.owner != lease.owner) {
            return Err(Anomaly::from_code(crate::errors::SQL_INDEX_BUILDING, "Another owner holds this index stage"));
        }
        check_staged_side_definition(held, &next)?;
        rtdb_fold_persisted::index::sql::targets(&next, definition.generation)?;
        definition.staged_side_indexes.insert(side.name.clone(), rtdb_fold_persisted::side_index_stage::SideIndexStage { declaration: next, lease: lease.clone() });
        return Ok(false);
    }
    Err(Anomaly::from_code(crate::errors::INDEX_EXISTS, "An index with that name already has a different staged definition"))
}

fn apply_side_index_action(
    definition: &mut BranchTable, side: &SideIndexDeclaration, next: rtdb_format::derived::IndexDeclaration, cut: Cut, action: SideIndexAction,
) -> Result<bool> {
    match action {
        SideIndexAction::IdempotentNoOp => Ok(true),
        SideIndexAction::RefuseActiveConflict => Err(Anomaly::from_code(crate::errors::INDEX_EXISTS, "An active index already uses this name")),
        SideIndexAction::RefuseInvalidPrepare
        | SideIndexAction::RefuseOtherOwnerStage
        | SideIndexAction::RefuseStagedMismatch
        | SideIndexAction::Stage => stage_side_index(definition, side, next, cut),
        SideIndexAction::Activate => {
            definition.staged_side_indexes.remove(&side.name);
            definition.side_indexes.insert(side.name.clone(), next);
            Ok(false)
        }
    }
}

fn require_constraint_clearance(visibility: &DecisionScope, governed: bool, fixed_label: Option<&[u8]>) -> Result<()> {
    visibility.require(governed, fixed_label).map_err(|_| constraint_above_writer())
}

/// The R45 refusal of a writer whose clearance does not dominate a SQL constraint's domain, identity-free. A typed bound's writer is
/// never refused so: one the bound is above owes its spend as debt (SHARD-v2 R59).
fn constraint_above_writer() -> Anomaly {
    use rtdb_value::error::{ForbiddenKind, Kind};
    Anomaly::from_code(Kind::Forbidden(ForbiddenKind::ConstraintAboveWriter).code(), "The constraint is above the writer")
}

fn collect_segment_edges(history: &[Version], within: Interval) -> Vec<(Timestamp, bool, usize)> {
    let mut edges = Vec::with_capacity(history.len() * 2);
    for (index, version) in history.iter().enumerate() {
        if let Some(valid) = version.valid.intersection(within) {
            edges.push((valid.lower(), true, index));
            edges.push((valid.upper(), false, index));
        }
    }
    edges.sort_unstable();
    edges
}

/// Sweep half-open intervals in time order. The smallest active ordinal is the newest
/// version, including a delete. Keep every boundary even if the winning version stays put.
fn visible_segments(history: &[Version], within: Interval) -> impl Iterator<Item = (Timestamp, Timestamp, &Version)> {
    let mut edges = collect_segment_edges(history, within).into_iter().peekable();
    let mut active = BTreeSet::new();
    std::iter::from_fn(move || {
        while let Some((from, starts, index)) = edges.next() {
            if starts { active.insert(index); } else { active.remove(&index); }
            let &(to, _, _) = edges.peek()?;
            if from < to && let Some(&first) = active.first()
                && let Some(version) = history.get(first) && version.cells.is_some()
            {
                return Some((from, to, version));
            }
        }
        None
    })
}

/// The valid time of a row write that commits at `time`: from then on where it names none, and never empty.
pub(super) fn effective_valid(valid: Option<ValidTime>, time: Timestamp) -> Result<Interval> {
    use crate::valid_time::{Written, written};

    match written(valid, time) {
        // The interval refuses reversed bounds.
        Written::Over(from, to) | Written::Reversed(from, to) => Interval::new(from, to),
        Written::OutOfRange => Err(Anomaly::from_code(crate::errors::INVALID_VALID_TIME, "The transaction-relative valid time is out of range")),
        Written::Empty => Err(Anomaly::from_code(crate::errors::EMPTY_VALID_TIME, "A row write needs a nonempty valid interval")),
    }
}

/// The least valid time a decision of `request` at `cut` over `meta` may inspect.
///
/// A decision defaults to complete history (`Timestamp::MIN`) whenever any guard, write, erase, visibility check, or
/// catalog declaration can inspect aged historical runs (for example: `Erase` / `ErasePlaced`, `Guard::Unchanged`,
/// `Declaration::Visibility` / `Schema` / `Index` / `Place`, or typed adapter submissions). When every guard, write
/// and constraint explicitly stays at or above a tighter bound, the run selector may soundly skip dated historical
/// runs whose recency does not pass `min(floor, cut.system_time)`.
fn tighten_floor(floor: &mut Timestamp, candidate: Timestamp) {
    *floor = Timestamp(candidate_step::tighten_valid_floor(floor.0, candidate.0));
}

fn fold_table_constraint_floor(meta: &DbHead, table: &TableRef, floor: &mut Timestamp) {
    let Some(definition) = meta.table(table) else { return; };
    for range in definition.constraints.values() {
        if let Some(at) = range.valid_at { tighten_floor(floor, at); }
    }
    for rule in definition.grouped_constraints.values() {
        if let Some(at) = rule.valid_at { tighten_floor(floor, at); }
    }
}

fn read_valid_from_guards(request: &GuardedWrite, floor: &mut Timestamp) -> bool {
    for guard in request.requires.iter().chain(&request.guards) {
        match guard {
            Guard::Unchanged(_) => return false,
            Guard::Version { valid_at, .. } => if let Some(at) = *valid_at { tighten_floor(floor, at); },
            Guard::CountAtMost { range, .. } => if let Some(at) = range.valid_at { tighten_floor(floor, at); },
        }
    }
    true
}

fn read_valid_from_catalog(meta: &DbHead, catalog: &[CatalogEffect], floor: &mut Timestamp) -> bool {
    for effect in catalog {
        let CatalogEffect::Declare { table, change } = effect;
        match change {
            Declaration::Schema(_) | Declaration::Index(_) | Declaration::Visibility(_) | Declaration::Place(_) => return false,
            Declaration::Constraint { range: Some(range), .. } => {
                fold_table_constraint_floor(meta, table, floor);
                if let Some(at) = range.valid_at { tighten_floor(floor, at); }
            }
            Declaration::GroupedConstraint { rule, .. } => {
                fold_table_constraint_floor(meta, table, floor);
                if let Some(at) = rule.valid_at { tighten_floor(floor, at); }
            }
            _ => fold_table_constraint_floor(meta, table, floor),
        }
    }
    true
}

fn read_valid_from_rows(meta: &DbHead, rows: &[RowEffect], cut: Cut, floor: &mut Timestamp) -> bool {
    for effect in rows {
        match effect {
            RowEffect::Put { table, rows, .. } => {
                fold_table_constraint_floor(meta, table, floor);
                for row in rows { tighten_floor(floor, crate::valid_time::least_start(row.valid, cut.system_time)); }
            }
            RowEffect::Delete { table, valid, .. } | RowEffect::DeletePlaced { table, valid, .. } => {
                fold_table_constraint_floor(meta, table, floor);
                tighten_floor(floor, crate::valid_time::least_start(*valid, cut.system_time));
            }
            RowEffect::Erase { .. } | RowEffect::ErasePlaced { .. } => return false,
        }
    }
    true
}

pub(super) fn read_valid_from(meta: &DbHead, request: &GuardedWrite, cut: Cut) -> Timestamp {
    if request.adapter.is_some() { return Timestamp::MIN; }
    let mut floor = cut.system_time;
    if !read_valid_from_guards(request, &mut floor) { return Timestamp::MIN; }
    for branch in [&request.then, &request.otherwise] {
        if !read_valid_from_catalog(meta, &branch.catalog, &mut floor)
            || !read_valid_from_rows(meta, &branch.rows, cut, &mut floor)
        {
            return Timestamp::MIN;
        }
    }
    floor
}

fn validate_table(table: &TableRef) -> Result<()> {
    if !candidate_step::table_name_parts_valid(table.schema.is_empty(), table.table.is_empty()) {
        return Err(Anomaly::from_code(crate::errors::INVALID_TABLE, "A table needs a schema and name"));
    }
    Ok(())
}

fn validate_column(name: &str) -> Result<()> {
    if !candidate_step::column_name_valid(name.is_empty(), SystemColumn::is_reserved_name(name)) {
        return Err(Anomaly::from_code(rtdb_fold_persisted::errors::RESERVED_FIELD, format!("Invalid document column {name}")));
    }
    Ok(())
}

fn validate_label_column(schema: &rtdb_fold_persisted::history::TableSchema, visibility: &ScopeTagColumn) -> Result<()> {
    use rtdb_value::logical::ScalarType;

    validate_column(&visibility.column)?;
    let columns = schema.columns();
    let column = columns.get(&visibility.column);
    let is_binary = matches!(column, Some(LogicalType::Scalar(ScalarType::Binary | ScalarType::FixedSizeBinary(_))));
    if !candidate_step::label_column_type_valid(column.is_some(), is_binary, schema.is_declared()) {
        return Err(invalid_label());
    }
    Ok(())
}

fn validate_cells(definition: &BranchTable, cells: &StructFields<Value>) -> Result<()> {
    for (name, cell) in cells {
        if name == "_id" { continue; }
        validate_column(name)?;
        definition.schema.admit_value(name, cell)?;
        if definition.indexes.values().any(|index| index.column == *name && index.uses_byte_keys(&definition.schema)) {
            validate_index_key(name, cell)?;
        }
    }
    // Every read judges the lifetime of a row that has one, so a value no read can judge is never stored.
    rtdb_fold_persisted::persisted::stored_expiry(cells)
        .map_err(|_| Anomaly::from_code(rtdb_fold_persisted::errors::RESERVED_FIELD, "The _expires of a row must be a timestamp"))?;
    Ok(())
}

#[test]
fn a_put_refuses_a_lifetime_no_read_can_judge() {
    let expires = |value| StructFields::from([(rtdb_typed::model::EXPIRES.into(), value)]);
    let timestamp = Value::instant(7, rtdb_value::logical::TimeUnit::Microsecond, "UTC");
    validate_cells(&BranchTable::default(), &expires(timestamp)).unwrap();
    let error = validate_cells(&BranchTable::default(), &expires(Value::I64(7))).unwrap_err();
    assert_eq!(error.code, rtdb_fold_persisted::errors::RESERVED_FIELD);
}

fn validate_index_key(name: &str, cell: &Value) -> Result<()> {
    if !candidate_step::index_key_value_valid(matches!(cell, Value::Null | Value::Undefined), db_writer::index_key(cell).is_some()) {
        return Err(Anomaly::from_code(crate::errors::INDEX_KEY, format!("Index column {name} requires a binary or text value")));
    }
    Ok(())
}

pub(super) fn typed_storage(
    mut definition: BranchTable, columns: &StructFields<LogicalType>, domain: Option<rtdb_value::domain::DomainDecl>,
    rewind_exempt: bool,
) -> Result<BranchTable> {
    definition.schema.widen(columns)?;
    if std::mem::take(&mut definition.dropped) {
        definition.history = rtdb_fold_persisted::meta::HistoryAccess::Current;
    }
    definition.erasable = true;
    definition.domain = domain;
    definition.rewind_exempt = rewind_exempt;
    Ok(definition)
}

pub(super) fn dropped_storage(definition: BranchTable, position: u64) -> BranchTable {
    BranchTable {
        generation: position, dropped: true, erasable: definition.erasable,
        visibility: definition.visibility, single_scope_per_tx: definition.single_scope_per_tx,
        history: definition.history, domain: definition.domain, rewind_exempt: definition.rewind_exempt,
        ..BranchTable::default()
    }
}

/// The stored put and trailing deletion, either of which can be absent.
pub(super) fn put_intervals(valid: Interval, expires_at: Option<Timestamp>) -> Result<(Option<Interval>, Option<Interval>)> {
    let until = Timestamp(crate::valid_time::lives_until(valid.lower().0, valid.upper().0, expires_at.map(|at| at.0)));
    let live = (until > valid.lower()).then(|| Interval::new(valid.lower(), until)).transpose()?;
    let expired = (until < valid.upper()).then(|| Interval::new(until, valid.upper())).transpose()?;
    Ok((live, expired))
}

pub(super) fn expiry(time: Timestamp, ttl: u64) -> Result<Timestamp> {
    crate::valid_time::expires_at(time.0, ttl).map(Timestamp).ok_or_else(|| {
        Anomaly::from_code(crate::errors::INVALID_TTL, "TTL must be a positive interval in the timestamp range")
    })
}


fn invalid_label() -> Anomaly {
    Anomaly::from_code(crate::errors::SCOPE_LABEL, "The declared visibility column requires a nonempty binary label")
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

    use rtdb_unit_store::unit_store::UnitStore;
    use rtdb_fold_persisted::head::HeadState;

    use super::*;




    fn head() -> HeadState {
        let store: Arc<UnitStore> = rtdb_unit_store::memory::writer();
        let budget = rtdb_budget::memory::MemoryBudget::new(1 << 20);
        let meta = DbHead::genesis([1; 16]);
        HeadState::empty(
            rtdb_value::coord::SpaceId([3; 32]), meta, &store,
            rtdb_fold_persisted::catalog::PageCache::new(Arc::clone(&budget)), rtdb_format::trie::TrieConfig::default(),
            rtdb_keys::memory::lineage_keys(),
        )
    }

    #[test]
    fn an_untyped_arm_cannot_write_or_redeclare_a_system_or_typed_table() {
        let held = rtdb_typed::model::retention_hold_definition().table;
        let typed = rtdb_typed::model::TableName::new("app", "docs").unwrap();
        for table in [
            held.table_ref(), rtdb_typed::seek::Index::Units.of(&held), rtdb_fold_core::temporal::time_map::receipts_table(),
            rtdb_fold_core::temporal::time_map::batches_table(), rtdb_fold_persisted::history::group_counts_table(),
            typed.table_ref(), rtdb_typed::seek::Index::Changes.of(&typed), TableRef::new("sys", "_tables"),
            rtdb_typed::erase::binding::table().table_ref(), TableRef::new("sys", "bounds"),
        ] {
            let write = Effects::rows(vec![RowEffect::Put { table: table.clone(), rows: vec![Row {
                id: EntityId::Binary(vec![1]), valid: None, cells: StructFields::default(),
            }], if_absent: false }]);
            let drop = Effects::catalog(vec![CatalogEffect::Declare { table, change: Declaration::Drop }]);
            for effects in [write, drop] {
                assert_eq!(ClearedArm::of(&effects).err().unwrap().code, crate::errors::SYSTEM_TABLE);
            }
        }
    }

    #[test]
    fn an_untyped_put_cannot_name_a_unit() {
        let row = |units: Value| Row {
            id: EntityId::Integer(1), valid: None,
            cells: StructFields::from([(rtdb_typed::model::UNITS.to_owned(), Cell::Value(units))]),
        };
        let put = |rows| Effects::rows(vec![RowEffect::Put { table: TableRef::new("public", "docs"), rows, if_absent: false }]);
        assert!(ClearedArm::of(&put(vec![row(Value::Null)])).is_ok(), "a SQL update copies a null");
        assert!(ClearedArm::of(&put(vec![row(Value::Utf8("unit".into()))])).is_err(), "a cell that lists no units cannot be read back");
        let named = row(Value::list(vec![Value::Binary(b"unit/subject".to_vec())]));
        let effects = put(vec![named.clone()]);
        let reserved = rtdb_value::key_id::require_application_column(rtdb_typed::model::UNITS).unwrap_err();
        let refused = ClearedArm::of(&effects).err().unwrap();
        assert_eq!(refused.code, reserved.code);
        assert!(refused.to_string().contains("delete it and put its content again through a typed submission"), "{refused}");
        let mixed = put(vec![Row { id: EntityId::Binary(vec![1]), valid: None, cells: StructFields::default() }, named]);
        assert_eq!(ClearedArm::of(&mixed).err().unwrap().code, reserved.code);
    }

    #[test]
    fn an_untyped_put_cannot_name_a_byte_id() {
        let put = |id| Effects::rows(vec![RowEffect::Put { table: TableRef::new("public", "docs"), rows: vec![Row {
            id, valid: None, cells: StructFields::default(),
        }], if_absent: false }]);
        assert!(ClearedArm::of(&put(EntityId::Integer(1))).is_ok());
        let refused = ClearedArm::of(&put(EntityId::Binary(vec![1]))).err().unwrap();
        assert_eq!(refused.code, Value::Binary(vec![1]).entity_id().unwrap_err().code);
    }

    #[test]
    fn a_scoped_writer_changes_only_rows_whose_every_label_it_may_write() {
        let head = head();
        let set = rtdb_fold_persisted::persisted::ReadSet::empty(head.cut());
        let reads = Reads::new(&set, &head);
        let view = View { head: &head, cut: head.cut(), reads: &reads };
        let scope = ScopeGrant { read: BTreeSet::new(), write: [b"low".to_vec(), Vec::new()].into() };
        let labels = |labels: &[Option<&[u8]>]| labels.iter().map(|label| label.map(<[u8]>::to_vec)).collect::<BTreeSet<_>>();
        let admitted = |scoped: bool, labels: BTreeSet<Option<Vec<u8>>>| {
            Candidate::new(&view, head.cut(), scoped.then_some(&scope)).unwrap().authorize_labels(&BranchTable::default(), labels).is_ok()
        };
        assert!(admitted(true, labels(&[Some(b"low")])));
        let beyond: [&[Option<&[u8]>]; 6] =
            [&[], &[None], &[Some(b"")], &[Some(b"high")], &[Some(b"low"), None], &[Some(b"high"), Some(b"low")]];
        for refused in beyond {
            assert!(!admitted(true, labels(refused)), "{refused:?}");
            assert!(admitted(false, labels(refused)), "{refused:?}");
        }
    }

    #[test]
    fn a_same_arm_closure_masks_a_unit_before_a_marker_is_available() {
        use rtdb_typed::erase::{ErasedUnits, binding::BoundUnit};

        let head = head();
        let unit = BoundUnit::new_dated(0x0102_0304_0000_0005, 0, [8; 10]).unwrap();
        let set = rtdb_fold_persisted::persisted::ReadSet::empty(head.cut());
        let reads = Reads::new(&set, &head);
        let view = View { head: &head, cut: head.cut(), reads: &reads };
        let mut candidate = Candidate::new(&view, head.cut(), None).unwrap();
        assert!(candidate.is_erased(&unit.bytes()).is_err());
        candidate.closing.insert(unit.anchor().digest().0);
        assert!(candidate.is_erased(&unit.bytes()).unwrap());
    }







}

#[test]
fn declared_numeric_index_counts_present_values_without_accepting_byte_bounds() {
    use rtdb_value::logical::ScalarType;
    use rtdb_fold_persisted::persisted::{CountRange as CountKey, ReadKey};

    let index = IndexDefinition { name: "by_score".into(), column: "score".into(), additional_columns: vec![] };
    let mut definition = BranchTable::default();
    definition.indexes.insert(index.name.clone(), index.clone());
    let cells = StructFields::from([("score".into(), Value::I64(42))]);
    assert!(validate_cells(&definition, &cells).is_err());
    definition.schema = definition.schema.declare(&StructFields::from([
        ("_id".into(), LogicalType::Scalar(ScalarType::I64)),
        ("score".into(), LogicalType::Scalar(ScalarType::I64)),
    ])).unwrap();
    validate_cells(&definition, &cells).unwrap();
    let mut range = CountRange {
        table: TableRef::new("public", "scores"), index: index.name.clone(),
        lower: None, upper: None, valid_at: None, n: 1,
    };
    range.check(&index, &definition.schema).unwrap();
    assert!(range.counts(&index, &cells));
    assert!(!range.counts(&index, &StructFields::from([("score".into(), Value::Null)])));
    assert!(matches!(db_writer::count_key(&range, &index, Timestamp(1)), ReadKey::Count {
        range: CountKey::Present { columns, .. }, ..
    } if columns == ["score"]));
    range.lower = Some(b"a".to_vec());
    assert!(range.check(&index, &definition.schema).is_err());
    range.check(&index, &Default::default()).unwrap();
    assert!(range.counts(&index, &StructFields::from([("score".into(), Value::Utf8("b".into()))])));
}

#[test]
fn read_valid_from_keeps_complete_history_unless_the_decision_bounds_it() {
    use crate::valid_time::ValidTimeBound;

    let table = TableRef::new("public", "docs");
    let cut = Cut { basis: rtdb_value::coord::Cut::new([1; 16], 10), system_time: Timestamp(1_000) };
    let meta = DbHead::genesis([1; 16]).advance(cut).unwrap();
    let request = |guards, then: Effects| GuardedWrite {
        key: rtdb_value::retry_identity::RetryIdentity::perpetual(vec![1; 16]).unwrap(),
        require: Vec::new(),
        window: Window::default(),
        guards,
        then,
        otherwise: Effects::default(),
        requires: Vec::new(),
        adapter: None,
        request_digest: None,
        request_memory: None,
        client_admission_tag: None,
        write_admission: None,
        anchor: Default::default(),
    };
    let put = |valid, if_absent| Effects::rows(vec![RowEffect::Put {
        table: table.clone(),
        rows: vec![Row { id: EntityId::Integer(1), valid, cells: StructFields::default() }],
        if_absent,
    }]);

    // Present-time put and present-time guard can soundly skip aged runs before cut.system_time.
    assert_eq!(read_valid_from(&meta, &request(vec![], put(None, false)), cut), Timestamp(1_000));
    assert_eq!(
        read_valid_from(
            &meta,
            &request(vec![Guard::Version { table: table.clone(), id: EntityId::Integer(1), valid_at: None, expect: crate::transact::Version::Absent }], Effects::default()),
            cut,
        ),
        Timestamp(1_000),
    );

    // Past valid-time guard lowers the bound to that instant.
    assert_eq!(
        read_valid_from(
            &meta,
            &request(vec![Guard::Version { table: table.clone(), id: EntityId::Integer(1), valid_at: Some(Timestamp(50)), expect: crate::transact::Version::Absent }], Effects::default()),
            cut,
        ),
        Timestamp(50),
    );

    // Insert-if-absent (or labelled write) over a past literal interval lowers the bound to interval.lower().
    let past = Some(ValidTime::new(ValidTimeBound::Instant(Timestamp(20)), ValidTimeBound::Instant(Timestamp(40))).unwrap());
    assert_eq!(read_valid_from(&meta, &request(vec![], put(past, true)), cut), Timestamp(20));

    // Negative transaction-relative valid time lowers the bound conservatively against cut.system_time.
    let relative = Some(ValidTime::Relative {
        from: ValidTimeBound::TransactionMicros(-300),
        to: ValidTimeBound::TransactionMicros(0),
    });
    assert_eq!(read_valid_from(&meta, &request(vec![], put(relative, false)), cut), Timestamp(700));

    // Erase and visibility declarations require complete history (Timestamp::MIN).
    let erase = Effects::rows(vec![RowEffect::Erase { table: table.clone(), ids: vec![EntityId::Integer(1)], permit_digest: None }]);
    assert_eq!(read_valid_from(&meta, &request(vec![], erase), cut), Timestamp::MIN);
    let declare_vis = Effects::catalog(vec![CatalogEffect::Declare {
        table: table.clone(),
        change: Declaration::Visibility(ScopeTagColumn { column: "label".into() }),
    }]);
    assert_eq!(read_valid_from(&meta, &request(vec![], declare_vis), cut), Timestamp::MIN);
}
