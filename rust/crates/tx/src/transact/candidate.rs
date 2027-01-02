//! One arm of a decision: its operations as effects, read back through its own writes.

use std::borrow::Cow;

use rtdb_value::error::public;
use {rtdb_storage_encoding::coord::TimedCut as Cut, rtdb_domain::scope::DecisionScope};
use rtdb_storage_encoding::walks;
use super::candidate_step::{self, LabelledPutGate, OwnedPut, PlacementTransition, SingleScopeAction, VisibilityDeclareAction};
use super::db_writer::{DbHead, Reads, Version, visible};
use super::keyed_row::PlacedWrite;
use rtdb_storage_encoding::id::{Addressed, Keyed, PlacedBy};
use crate::record_effect::{Effect, KeptCount};
use super::decide::author::{Author, ClearedArm};
use super::state::{Rows, View, current_generation};
use super::*;
use crate::erased_units;
use super::adapter_resolve::LoweredOp;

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

/// Labels changed by the arm, including changes made before a single-scope declaration.
#[derive(Default)]
struct WriteScope {
    labels: BTreeSet<Vec<u8>>,
    single: bool,
}

impl WriteScope {
    fn write<'l>(
        &mut self, definition: &BranchTable, history: &'l [Version], valid: Interval, cells: Option<&'l StructFields<Value>>,
    ) -> Result<()> {
        let Some(visibility) = &definition.visibility else { return Ok(()); };
        let incoming = cells.map(|cells| visibility.label(cells).ok_or_else(invalid_label)).transpose()?;
        let replaced = visible_segments(history, valid)
            .filter_map(|(_, _, version)| visibility.label(version.cells.as_ref()?));
        self.affect(definition, replaced.chain(incoming))
    }

    fn affect<'l>(&mut self, definition: &BranchTable, labels: impl Iterator<Item = &'l [u8]>) -> Result<()> {
        for label in labels {
            if !self.labels.contains(label) { self.labels.insert(label.to_vec()); }
        }
        self.single |= definition.single_scope_per_tx;
        if candidate_step::single_scope_exceeded(self.single, self.labels.len()) {
            return Err(Anomaly::from_code(crate::errors::MIXED_WRITE_SCOPES, "The transaction must use a single scope label"));
        }
        Ok(())
    }
}

/// Why the operations of a typed submission were not applied.
pub(super) enum NotApplied {
    /// The catalog keeps another declaration of `table` than its submitted definition makes.
    Definition { table: TableRef, error: Anomaly },
    Failed(Anomaly),
}

impl NotApplied {
    /// The cause of a declaration of `table`. A first visibility over rows, and another visibility or placement than the
    /// declared one, are refusals of the definition, and every other error is a failure.
    fn declaring(table: &TableRef, error: Anomaly) -> Self {
        let codes = [crate::errors::VISIBILITY_DECLARATION, rtdb_catalog::errors::PLACEMENT_IMMUTABLE];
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
    meta: Cow<'a, DbHead>,
    cut: Cut,
    /// The metadata this arm takes, which its record carries beside its effects.
    metadata: Metadata,
    effects: Vec<Effect>,
    author: Author,
    own: BTreeMap<TableRef, BTreeMap<EntityId, Own>>,
    touched: BTreeSet<TableRef>,
    declared: BTreeSet<TableRef>,
    scope: WriteScope,
    /// The history each tallied row had before its first write since the last fold of the tallies.
    before: BTreeMap<(TableRef, EntityId), tally::Before>,
    /// The grouped counts this arm moved or recounted, as they stand after its writes.
    counts: BTreeMap<rtdb_fold_persisted::history::CountedGroup, rtdb_fold_persisted::history::GroupCount>,
    /// The groups to which this arm added a row at some instant. Their constraints judge it.
    raised: BTreeSet<rtdb_fold_persisted::history::CountedGroup>,
    /// Recomputed census secondary-index bytes for surviving pre-existing rows of reindexed tables.
    census_indexes: BTreeMap<TableRef, Vec<(rtdb_storage_encoding::id::Iid, Vec<(Interval, u64)>)>>,
    /// The placement class each table this arm declared placed holds (SHARD-v1 §7).
    placements: BTreeMap<TableRef, rtdb_storage_encoding::id::PlacementClass>,
    /// The units this arm closes in a database that scopes its erases (SHARD-v2 §5.1 K1): the scoped `Xact` carries their
    /// closure to every participant, so no marker row is written, and every later put of this arm carrying one is refused.
    closing: BTreeSet<[u8; 32]>,
    /// Only an arm of unconditional puts with no observer can dispense with its local history and touched tables.
    track_own: bool,
}

/// What one arm decided: its metadata, its effects in the order its record carries them, and who wrote them.
#[derive(Default)]
pub(super) struct Decided {
    pub(super) metadata: Metadata,
    pub(super) effects: Vec<Effect>,
    pub(super) author: Author,
}

mod candidate_reads {
    use super::*;

    fn read_generation(meta: &DbHead, table: &TableRef) -> u64 {
        meta.table(table).map_or(0, |definition| definition.generation)
    }

    fn local_at(own: Option<&Own>, at: Timestamp, position: u64, generation: u64) -> Option<&LocalVersion> {
        own?.versions.iter().rev().find(|version| candidate_step::local_version_visible(
            version.valid.contains(at), version.put.is_some(), position, generation,
        ))
    }

    fn retained_history(prior: Option<Vec<Version>>, erased: bool) -> Vec<Version> {
        match prior {
            Some(history) if !erased => history,
            Some(_) | None => Vec::new(),
        }
    }

    pub(super) fn counted(history: &[Version], range: &CountRange, index: &IndexDefinition, at: Timestamp) -> bool {
        visible(history, at).and_then(|version| version.cells.as_ref()).is_some_and(|cells| range.counts(index, cells))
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
            let generation = read_generation(&self.meta, table);
            if let Some(version) = local_at(own, at, self.cut.basis.position(), generation)
            {
                return version.put.map(|_| version.materialize(self)).transpose();
            }
            Ok(Version::visible_event(prior, generation, at))
        }

        fn entities(&self, table: &TableRef) -> Result<Vec<(EntityId, Vec<Version>)>> {
            let mut entities: BTreeMap<EntityId, Vec<Version>> = self.view.reads.table(table)?.into_iter().collect();
            for (id, own) in self.own.get(table).into_iter().flatten() {
                let prior = retained_history(entities.remove(id), own.erased);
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
            let in_range = |history: &[Version]| counted(history, range, index, at);
            if self.declared.contains(&range.table) {
                return self.declared_count_at(range, index, at);
            }
            let mut count = self.view.count(range, index, at)?;
            let table = &range.table;
            for (id, _) in self.own.get(table).into_iter().flatten() {
                // A row this decision moved to another place was counted at the place it left.
                let vacated = self.vacated_counted(range, id, index, at)?;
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
    impl rtdb_query::erase::ErasedUnits for Candidate<'_> {
        fn is_erased(&self, unit: &[u8]) -> Result<bool> {
            let digest = rtdb_storage_encoding::key_id::KeyId::of(unit).0;
            // An erase by unit is issued at the family root and closes the unit for the whole family: a database forked
            // before it, or a restore-chain incarnation that rewound past its marker, holds no marker row and learns the
            // closure from the root's ledger entry, which every family member reads before it decides a write.
            let in_family = self.view.head.snapshot().closes_one([digest]);
            if candidate_step::already_closed(matches!(in_family, Ok(true)), self.closing.contains(&digest)) {
                return Ok(true);
            }
            let marked = self.is_marked(unit, &digest)?;
            super::super::adapter_resolve::is_closed(in_family, marked)
        }
    }
}

impl<'a> Candidate<'a> {
    /// `cut` is the decision's: the arm's definitions take effect there.
    pub(super) fn new(view: &'a View<'a>, cut: Cut) -> Result<Self> {
        if candidate_step::needs_meta_advance(cut == view.meta().head()) {
            view.meta().check_advance(cut)?;
        }
        Ok(Self {
            view, meta: Cow::Borrowed(view.meta()),
            cut, metadata: Metadata::default(), effects: Vec::new(), author: Author::Nobody, own: BTreeMap::new(),
            touched: BTreeSet::new(), declared: BTreeSet::new(),
            scope: WriteScope::default(), before: BTreeMap::new(), counts: BTreeMap::new(), raised: BTreeSet::new(),
            census_indexes: BTreeMap::new(), placements: BTreeMap::new(),
            closing: BTreeSet::new(),
            track_own: true,
        })
    }

    /// Whether the marker row of `unit` stands, in this decision's own writes or else in what the head holds.
    fn is_marked(&self, unit: &[u8], digest: &[u8; 32]) -> Result<bool> {
        let table = erased_units::marker_table_ref();
        if self.own.get(table).is_some() {
            return Ok(self.stored(table, &erased_units::marker_id(unit))?.iter().any(|version| version.cells.is_some()));
        }
        let iid = self.view.head.snapshot().lineage_keys().binary_iid(table, digest);
        Ok(holds_put(self.view.reads.point(table, iid)?))
    }

    fn registered_cell(&self, table: &TableRef, id: &EntityId, cells: &StructFields<Value>) -> Result<RowCell> {
        row_cell(self.view.head.snapshot().lineage_keys(), table, self.placement_ref(table), id, Some(cells))
    }

    /// `table`'s placement class: the one this arm declared, else the head's.
    fn placement_ref(&self, table: &TableRef) -> &rtdb_storage_encoding::id::PlacementClass {
        self.placements.get(table).unwrap_or_else(|| self.view.head.snapshot().placement(table))
    }

    /// Keys `id`'s row of a placed `table` at the place of its locality value, which `cells` holds for a put, so that
    /// every read and write of the row in this decision names that iid; a put after a delete at another place moves the
    /// row there ([`Reads::note_keyed`]). A row of a home table needs nothing.
    /// Refuses [`rtdb_storage_encoding::id::PLACEMENT_LOCALITY`] for a delete or erase by id alone of a table placed by another
    /// column: its effect names the row by `_id`, from which staging cannot take the row's place.
    fn key_placed(&mut self, table: &TableRef, id: &EntityId, cells: Option<&StructFields<Value>>) -> Result<()> {
        let class = self.placement_ref(table);
        match rtdb_storage_encoding::id::keyed(class.placed_by(), cells.is_some()) {
            Keyed::Nothing => return Ok(()),
            Keyed::Refused => return Err(Anomaly::from_code(rtdb_fold_persisted::errors::PLACEMENT_LOCALITY,
                format!("A delete or erase of {table} by _id alone names no locality value"))),
            Keyed::Row => {}
        }
        let iid = rtdb_fold_persisted::live::row_iid(self.view.head.snapshot().lineage_keys(), table, class, id, cells)?;
        let write = if cells.is_some() { PlacedWrite::Put } else { PlacedWrite::Other };
        self.view.reads.note_keyed(table, id, iid, write)
    }

    /// Where a delete or an erase of `id`'s row of `table` addresses it.
    fn addressed(&self, table: &TableRef, id: &EntityId, locality: Option<&EntityId>) -> Addressed<rtdb_storage_encoding::id::Iid> {
        let class = self.placement_ref(table);
        let by = class.placed_by();
        if by != PlacedBy::Column { return rtdb_storage_encoding::id::addressed(by, None, None); }
        let iids = rtdb_storage_encoding::id::RowIids::new(self.view.head.snapshot().lineage_keys().table(table), class.clone());
        let named = locality.and_then(|locality| iids.of(id, Some(locality)));
        rtdb_storage_encoding::id::addressed(by, named, self.view.reads.placed_iid(table, id))
    }

    /// Keys the delete of `id`'s row of `table` (SHARD-v1 §7), and returns the iid its effect deletes a row of a table
    /// placed by another column at: the place of `locality`, the locality value its [`RowEffect::DeletePlaced`] names; without
    /// one, the iid an earlier write of this decision keyed the row at, and otherwise refused
    /// [`rtdb_storage_encoding::id::PLACEMENT_LOCALITY`]. A home table's row, and one of a table placed by id, are keyed as
    /// [`Self::key_placed`] keys them, and deleted by `_id`.
    fn key_placed_delete(&mut self, table: &TableRef, id: &EntityId, locality: Option<&EntityId>) -> Result<Option<rtdb_storage_encoding::id::Iid>> {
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
    /// earlier write of this decision keyed it, and otherwise refused [`rtdb_storage_encoding::id::PLACEMENT_LOCALITY`]. A home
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
    /// [`rtdb_storage_encoding::id::PLACEMENT_IMMUTABLE`], as is placing a table that holds a definition or a row from before this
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

    fn place(&mut self, table: &TableRef, class: &rtdb_storage_encoding::id::PlacementClass) -> Result<()> {
        let held = self.placement_ref(table);
        let immutable = |message: String| Anomaly::from_code(rtdb_catalog::errors::PLACEMENT_IMMUTABLE, message);
        match candidate_step::placement_transition(held == class, held.is_home(), class.is_home()) {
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
    /// The caller can still consult the predecessor while counting newly declared groups.
    fn fold_definition(&mut self, table: &TableRef, definition: &BranchTable) -> Result<Cow<'a, DbHead>> {
        let advanced;
        let base = if candidate_step::needs_meta_advance(self.meta.head() == self.cut) {
            advanced = self.meta.advance(self.cut)?;
            &advanced
        } else {
            self.meta.as_ref()
        };
        let floor = self.view.head.catalog().fold().read_floor();
        let next = base.define(table.clone(), definition.clone(), floor)?;
        Ok(std::mem::replace(&mut self.meta, Cow::Owned(next)))
    }

    fn record_definition(&mut self, table: &TableRef, definition: BranchTable) {
        self.metadata.define(table.clone(), definition);
        if !self.declared.contains(table) { self.declared.insert(table.clone()); }
    }

    fn with_own(&mut self, table: &TableRef, id: &EntityId, f: impl FnOnce(&mut Own)) {
        if let Some(by_id) = self.own.get_mut(table) {
            if let Some(own) = by_id.get_mut(id) {
                f(own);
            } else {
                let mut own = Own::default();
                f(&mut own);
                by_id.insert(id.clone(), own);
            }
        } else {
            let mut own = Own::default();
            f(&mut own);
            let mut by_id = BTreeMap::new();
            by_id.insert(id.clone(), own);
            self.own.insert(table.clone(), by_id);
        }
    }

    fn touch(&mut self, table: &TableRef) {
        if self.track_own && !self.touched.contains(table) {
            self.touched.insert(table.clone());
        }
    }

    /// An after guard reads the whole speculative arm. A conditional put can read an earlier put in the same arm.
    pub(super) fn apply_arm(
        view: &'a View<'a>, cut: Cut, arm: &ClearedArm<'_>, visibility: &DecisionScope, after_guard: bool,
    ) -> Result<Self> {
        let mut candidate = Self::new(view, cut)?;
        let effects = arm.effects();
        candidate.track_own = candidate_step::track_arm(after_guard, effects.catalog.is_empty(), || {
            effects.rows.iter().any(|effect| match effect {
                RowEffect::Put { table, if_absent: false, .. } => candidate.observes_put(table),
                RowEffect::Put { if_absent: true, .. } | RowEffect::Delete { .. } | RowEffect::DeletePlaced { .. }
                | RowEffect::Erase { .. } | RowEffect::ErasePlaced { .. } => true,
            })
        });
        candidate.execute(arm, visibility)?;
        Ok(candidate)
    }

    fn observes_put(&self, table: &TableRef) -> bool {
        let definition = self.meta.definition(table, self.cut.basis);
        candidate_step::track_versions(
            definition.is_some_and(|d| d.visibility.is_some()),
            !self.before.is_empty(),
            definition.is_some_and(|d| !d.constraints.is_empty()) || self.tallied(table),
        )
    }

    /// Applies a branch's catalog effects, then its row effects (Pass E §3.2): a definition takes effect at the
    /// transaction's start.
    pub(super) fn execute(&mut self, arm: &ClearedArm<'_>, visibility: &DecisionScope) -> Result<()> {
        let effects = arm.effects();
        self.author = arm.author();
        let puts = effects.rows.iter().map(|effect| match effect {
            RowEffect::Put { rows, .. } => rows.len(),
            _ => 0,
        }).sum();
        self.effects.reserve_exact(puts);
        let cut = self.terms();
        walks::each(self, effects.catalog.iter(), |held: &mut Self, effect| held.execute_catalog(effect, false))?;
        walks::each(self, effects.rows.iter(), |held: &mut Self, effect| held.execute_row(effect, cut, visibility))?;
        self.fold_tallies()
    }

    /// Leave the identity separate until its last use for placement or history.
    fn prepare_adapter_put(
        &mut self, table: &TableRef, id: EntityId, valid: Option<ValidTime>, cells: &mut StructFields<Value>, cut: Cut,
    ) -> std::result::Result<(Interval, Option<Timestamp>, Option<EntityId>, bool), NotApplied> {
        let definition = Self::adapter_table(&self.meta, self.cut.basis, table)?;
        self.check_adapter_put_visibility(definition, cells, valid)?;
        let valid = effective_valid(valid, cut.system_time)?;
        admit_adapter_cells(definition, cells, &id)?;
        let expires_at = definition.ttl_micros.map(|ttl| expiry(self.cut.system_time, ttl)).transpose()?;
        let track = self.track_own || candidate_step::track_versions(
            definition.visibility.is_some(),
            !self.before.is_empty(),
            !definition.constraints.is_empty() || self.tallied(table),
        );
        if !candidate_step::retain_identity(
            expires_at.is_some(), track, definition.visibility.is_some(), self.column_placed(table),
        ) {
            store_identity(cells, id);
            return Ok((valid, None, None, false));
        }
        if definition.visibility.is_some() {
            let history = self.standing(table, &id, valid.lower())?;
            self.scope.write(definition, &history, valid, Some(cells))?;
        }
        Ok((valid, expires_at, Some(id), track))
    }

    fn adapter_table<'m>(meta: &'m DbHead, basis: Basis, table: &TableRef) -> Result<&'m BranchTable> {
        validate_table(table)?;
        let definition = meta.definition(table, basis).unwrap_or_else(|| empty_table());
        if !candidate_step::adapter_target(definition.dropped, rtdb_query::sections::seek::is_changes(table)) {
            return Err(Anomaly::from_code(crate::errors::UNKNOWN_TABLE, "The table has been dropped").with_table(table));
        }
        Ok(definition)
    }

    fn column_placed(&self, table: &TableRef) -> bool {
        self.placement_ref(table).column().is_some_and(|column| column != "_id")
    }

    fn check_adapter_put_visibility(
        &self, definition: &BranchTable, cells: &StructFields<Value>, valid: Option<ValidTime>,
    ) -> Result<()> {
        let Some(visibility) = &definition.visibility else { return Ok(()); };
        Self::check_label_gate(candidate_step::labelled_put_valid(
            true, cells.contains_key(&visibility.column), valid.is_some_and(ValidTime::is_literal), true,
        ))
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

    fn execute_adapter_op(&mut self, op: LoweredOp, cut: Cut) -> Result<()> {
        match op {
            LoweredOp::Delete { table, id, locality, valid, units } =>
                self.execute_adapter_delete(&table, &id, locality.as_ref(), valid, cut, &units),
            LoweredOp::EraseVersions { table, id, versions, ends_visible } =>
                self.execute_adapter_erase_versions(table, id, versions, ends_visible),
            LoweredOp::FoldExpired { table, place, projection, events } =>
                self.execute_expiry_fold(table, place, projection, events, cut),
            LoweredOp::Row(_) | LoweredOp::Put { .. } | LoweredOp::CloseUnits(_) | LoweredOp::Catalog(_) | LoweredOp::TypedStorage { .. } =>
                Err(crate::errors::invalid_record()),
        }
    }

    fn execute_adapter_delete(
        &mut self, table: &TableRef, id: &EntityId, locality: Option<&EntityId>, valid: Option<ValidTime>, cut: Cut,
        units: &BTreeSet<Vec<u8>>,
    ) -> Result<()> {
        rtdb_query::erase::check_units(&*self, units.iter().map(Vec::as_slice))?;
        self.execute_delete(table, [(id, locality)], valid, cut, units)
    }

    fn execute_expiry_fold(
        &mut self, table: rtdb_schema::model::TableName, place: Vec<u8>, projection: [u8; 32],
        events: BTreeSet<rtdb_submit::submit::ExpiredEvent>, cut: Cut,
    ) -> Result<()> {
        if !super::adapter_resolve::verify_expiry_transfers(self.view, &table, projection, &events, cut.system_time)? {
            return Err(super::db_writer::kept_event_forged("An expiry fold names a different event than its ordered predecessor"));
        }
        self.effects.push(Effect::FoldExpired { table, place, projection, events });
        Ok(())
    }

    fn execute_adapter_decl(&mut self, op: super::adapter_resolve::LoweredOp) -> std::result::Result<(), NotApplied> {
        match op {
            LoweredOp::Catalog(effect) => {
                let CatalogEffect::Declare { table, .. } = &effect;
                self.execute_catalog(&effect, true).map_err(|error| NotApplied::declaring(table, error))
            }
            LoweredOp::TypedStorage { table, columns } =>
                self.define_typed_storage(&table, &columns).map_err(|error| NotApplied::declaring(&table, error)),
            _ => Err(crate::errors::invalid_record().into()),
        }
    }

    /// Applies the operations that a typed submission or a decision of the database's own lowers to.
    pub(super) fn execute_adapter(
        &mut self, ops: super::adapter_resolve::Lowered, author: Author,
    ) -> std::result::Result<(), NotApplied> {
        self.author = author;
        self.track_own = ops.iter().any(|op| match op {
            LoweredOp::Put { table, .. } => self.observes_put(table),
            LoweredOp::CloseUnits(_) | LoweredOp::Catalog(_) | LoweredOp::TypedStorage { .. }
            | LoweredOp::Delete { .. } | LoweredOp::Row(_) | LoweredOp::EraseVersions { .. } | LoweredOp::FoldExpired { .. } => true,
        });
        self.effects.reserve_exact(ops.len());
        let cut = self.terms();
        for op in ops { self.execute_lowered(op, cut)?; }
        Ok(self.fold_tallies()?)
    }

    /// Streams lowered batch steps directly into `execute_lowered` without materializing an
    /// intermediate `Vec<LoweredOp>`.
    pub(super) fn execute_adapter_batch(
        &mut self,
        batch: super::adapter_resolve::TypedBatch,
        closed: &BTreeSet<Vec<u8>>,
        author: Author,
    ) -> std::result::Result<(), NotApplied> {
        self.author = author;
        let steps = batch.into_steps();
        self.track_own = !self.before.is_empty()
            || super::adapter_resolve::steps_require_batch_own_tracking(&steps, closed);
        self.effects.reserve_exact(steps.len());
        let cut = self.terms();
        for step in steps {
            self.execute_lowered(super::adapter_resolve::step_into_op(step), cut)?;
        }
        Ok(self.fold_tallies()?)
    }

    fn execute_lowered(&mut self, op: LoweredOp, cut: Cut) -> std::result::Result<(), NotApplied> {
        match op {
            LoweredOp::Put { table, id, valid, cells } => self.execute_adapter_put(table, id, valid, cells, cut),
            LoweredOp::CloseUnits(units) => self.close_units(units).map_err(NotApplied::from),
            LoweredOp::Catalog(_) | LoweredOp::TypedStorage { .. } => self.execute_adapter_decl(op),
            LoweredOp::Row(effect) => self.execute_row(&effect, cut, &DecisionScope::unrestricted()).map_err(NotApplied::from),
            other => self.execute_adapter_op(other, cut).map_err(NotApplied::from),
        }
    }

    fn vacated_counted(&self, range: &CountRange, id: &EntityId, index: &IndexDefinition, at: Timestamp) -> Result<bool> {
        let table = &range.table;
        let Some(iid) = self.view.reads.vacated_iid(table, id) else { return Ok(false); };
        let prior = self.view.reads.standing_iid(table, iid, at)?;
        Ok(candidate_reads::counted(&current_generation(&self.meta, table, prior), range, index, at))
    }

    fn declared_count_at(&self, range: &CountRange, index: &IndexDefinition, at: Timestamp) -> Result<u64> {
        Ok(self.entities(&range.table)?.iter().filter(|(_, history)| candidate_reads::counted(history, range, index, at)).count() as u64)
    }

    fn close_units(&mut self, units: BTreeSet<Vec<u8>>) -> Result<()> {
        for unit in units { self.close_unit(&unit)?; }
        Ok(())
    }

    fn execute_adapter_put(
        &mut self, table: TableRef, id: EntityId, valid: Option<ValidTime>, mut cells: StructFields<Value>, cut: Cut,
    ) -> std::result::Result<(), NotApplied> {
        let (valid, expires_at, kept_id, track) = self.prepare_adapter_put(&table, id, valid, &mut cells, cut)?;
        if let Some(id) = &kept_id { self.key_placed(&table, id, Some(&cells))?; }
        if let Some(cell) = cells.get(rtdb_schema::model::UNITS) { self.check_put_units(cell)?; }
        match kept_id {
            Some(id) => self.write_owned_put(table, id, valid, cells, expires_at, track)?,
            None => self.write_plain_put_owned(table, valid, cells)?,
        }
        Ok(())
    }

    fn check_put_units(&self, cell: &Value) -> Result<()> {
        if let Value::List(list) = cell {
            let view = list.view();
            if (0..list.len()).all(|i| view.binary(i).is_some()) {
                return rtdb_query::erase::check_units(self, (0..list.len()).filter_map(|i| view.binary(i)));
            }
        }
        let units = erased_units::row_units(Some(cell));
        rtdb_query::erase::check_units(self, units.iter().map(Vec::as_slice))
    }

    fn collect_carrier_cells(&self, carriers: &BTreeSet<&rtdb_submit::submit::Key>) -> Result<BTreeMap<rtdb_submit::submit::Key, RowCell>> {
        let mut cells_by_key = BTreeMap::new();
        for (table, cells, bytes) in self.effects.iter().filter_map(carrier_put) {
            let key = rtdb_submit::submit::Key { table: table.clone(), bytes: bytes.to_vec().into() };
            if carriers.contains(&key) {
                let cell = self.registered_cell(table, &EntityId::Binary(bytes.to_vec()), cells)?;
                cells_by_key.insert(key, cell);
            }
        }
        Ok(cells_by_key)
    }

    fn load_kept_definition(&self, table: &TableRef) -> Result<Option<rtdb_schema::model::Defined>> {
        use crate::typed::cells;
        use rtdb_schema::model::TableName;
        let Some(name) = TableName::new(&table.schema, &table.table) else { return Ok(None); };
        let id = EntityId::Binary(cells::definition_id(&name));
        let Some(stored) = self.row(cells::definitions_table_ref(), &id, self.cut.system_time)?.and_then(|row| row.cells) else { return Ok(None); };
        let defined = cells::decode_definition(&stored)?;
        Ok(self.has_kept_projection(&defined).then_some(defined))
    }

    fn has_kept_projection(&self, defined: &rtdb_schema::model::Defined) -> bool {
        use rtdb_typed_index::index_projection;
        index_projection::maintained_keys(defined, 0, self.cut.system_time.0)
            .any(|(_, projection, _, _)| index_projection::keeps_on_erase(&projection))
    }

    fn load_kept_visible_row(
        &self, table: &TableRef, row_id: &EntityId, iid: rtdb_storage_encoding::id::Iid, expires: bool,
    ) -> Result<Option<(Version, Option<i64>)>> {
        let unread = self.view.reads.aside(table, iid, self.cut.system_time)?;
        if !unread.is_empty() {
            tracing::error!(table = %table, %iid, columns = ?unread,
                "An erase takes a row with a cell that no reader decodes. The totals that keep erased rows count one row too few");
            return Ok(None);
        }
        let Some(visible) = self.row(table, row_id, self.cut.system_time)? else { return Ok(None); };
        let Some(stored) = visible.cells.as_ref() else { return Ok(None); };
        let deadline = kept_deadline(stored, expires)?;
        Ok(Some((visible, deadline)))
    }

    fn erased_source_version(
        &self, table: &TableRef, iid: rtdb_storage_encoding::id::Iid, visible: &Version, stored: &StructFields<Value>,
    ) -> Result<rtdb_index::projection::VersionId> {
        let forged = || super::db_writer::kept_event_forged("A kept transfer could not identify its erased predecessor");
        let events = self.view.reads.believed(table, iid, self.cut.system_time)?;
        let source = events.iter().find(|source| {
            candidate_step::source_coords(
                source.system_from == visible.system_from, source.valid_time == visible.valid,
                super::db_writer::event_version(source) == visible.position,
            ) && matches!(&source.operation, rtdb_format::event::StoredOperation::Put(cells) if crate::record_effect::same_image(cells, stored))
        }).ok_or_else(forged)?;
        Ok(rtdb_fold_persisted::index::derive::version_of(source))
    }

    fn load_kept_target(
        &self, table: &TableRef, row_id: &EntityId, iid: rtdb_storage_encoding::id::Iid,
    ) -> Result<Option<(rtdb_schema::model::Defined, Version, Option<i64>)>> {
        let Some(defined) = self.load_kept_definition(table)? else { return Ok(None); };
        let Some((visible, deadline)) = self.load_kept_visible_row(table, row_id, iid, defined.def.expires)? else { return Ok(None); };
        Ok(Some((defined, visible, deadline)))
    }

    fn kept_on_erase<'d>(
        &self, defined: &'d rtdb_schema::model::Defined,
    ) -> Vec<(&'d str, rtdb_index::projection::Projection, &'d [rtdb_schema::model::ColumnDef], rtdb_index::section::SectionKey)> {
        use rtdb_typed_index::index_projection;
        index_projection::maintained_keys(defined, 0, self.cut.system_time.0)
            .filter(|(_, projection, _, _)| index_projection::keeps_on_erase(projection))
            .collect()
    }

    /// Derive the carry from the exact version the erase ends, using the table generation's committed coverage.
    fn kept_counts(
        &self, table: &TableRef, row_id: &EntityId, iid: rtdb_storage_encoding::id::Iid, versions: &[rtdb_fold_core::erasure::EraseMark],
    ) -> Result<BTreeSet<KeptCount>> {
        use rtdb_typed_index::index_projection;

        // The group and the sums of a kept event come from the row. A row that lacks a cell carries none, and no group is guessed.
        let Some((defined, visible, deadline)) = self.load_kept_target(table, row_id, iid)? else { return Ok(BTreeSet::new()); };
        let mut kept = self.kept_on_erase(&defined);
        kept.retain(|(_, projection, _, _)| index_projection::counts_erased(projection, deadline, self.cut.system_time.0));
        if kept.is_empty() { return Ok(BTreeSet::new()); }
        let forged = || super::db_writer::kept_event_forged("A kept transfer could not identify its erased predecessor");
        let stored = visible.cells.as_ref().ok_or_else(forged)?;
        let version = self.erased_source_version(table, iid, &visible, stored)?;
        require_mark(versions, visible.system_from, &version)?;
        self.build_kept_counts(table, &defined, row_id, &visible, version, deadline, kept)
    }

    fn build_kept_counts(
        &self, table: &TableRef, defined: &rtdb_schema::model::Defined, row_id: &EntityId,
        visible: &Version, version: rtdb_index::projection::VersionId, deadline: Option<i64>,
        kept: Vec<(&str, rtdb_index::projection::Projection, &[rtdb_schema::model::ColumnDef], rtdb_index::section::SectionKey)>,
    ) -> Result<BTreeSet<KeptCount>> {
        use crate::typed::cells;
        use rtdb_typed_index::index_projection;
        use rtdb_index::{derive::ProjectableImage, kept_total::KeptEvent};
        let forged = || super::db_writer::kept_event_forged("A kept transfer could not identify its erased predecessor");
        let EntityId::Binary(key) = row_id else { return Err(forged()); };
        let (place, _) = rtdb_storage_encoding::row_key::split_key(key).ok_or_else(forged)?;
        let stored = visible.cells.as_ref().ok_or_else(forged)?;
        let image = index_projection::Image { row: cells::row(defined, key, visible.valid, stored)?, version };
        let generation = self.meta.table(table).ok_or_else(forged)?.generation;
        kept.into_iter().map(|(index, projection, added, section)| {
            let group = index_projection::kept_group(&defined, &projection, &image.project(added))?;
            let event = Some(KeptEvent {
                database: self.cut.basis.database_id(), ended_at: self.cut.basis.position(),
                owner: rtdb_storage_encoding::coord::HOME_OWNER, table: table.clone(), generation,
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
        let valid = deletion_interval(&definition, valid, cut)?;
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
            if !self.track_own && expires_at.is_none() {
                self.write_plain_put_owned(table.clone(), valid, cells)?;
            } else {
                self.write(table, row.id.clone(), valid, Written::Put(cells, expires_at))?;
            }
        }
        Ok(())
    }

    fn erase_rows<'r>(
        &mut self, table: &TableRef, rows: impl Iterator<Item = (&'r EntityId, Option<&'r EntityId>)>,
    ) -> Result<()> {
        let definition = self.erase_definition(table)?;
        for (id, locality) in rows {
            self.key_placed_erase(table, id, locality)?;
            self.erase_entity(table, id, &definition)?;
        }
        Ok(())
    }

    fn execute_erase_effect(&mut self, effect: &RowEffect) -> Result<()> {
        match effect {
            RowEffect::Erase { table, ids } => self.erase_rows(table, ids.iter().map(|id| (id, None))),
            RowEffect::ErasePlaced { table, rows } =>
                self.erase_rows(table, rows.iter().map(|row| (&row.id, Some(&row.locality)))),
            RowEffect::Put { .. } | RowEffect::Delete { .. } | RowEffect::DeletePlaced { .. } => Ok(()),
        }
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
                validate_table(table)?;
                if typed { class.validate_catalog()?; } else { class.validate()?; }
                self.place(table, class)
            }
            CatalogEffect::Declare { table, change } => {
                self.fold_tallies()?;
                self.declare(table, change)
            }
        }
    }

    fn check_put_row_visibility(&self, definition: &BranchTable, row: &Row) -> Result<()> {
        let Some(visibility) = &definition.visibility else { return Ok(()); };
        let has_label = matches!(row.cells.get(&visibility.column), Some(Cell::Value(_)));
        let valid_literal = row.valid.is_some_and(ValidTime::is_literal);
        let all_literal = row.cells.values().all(literal_cell);
        Self::check_label_gate(candidate_step::labelled_put_valid(true, has_label, valid_literal, all_literal))
    }

    fn check_label_gate(gate: LabelledPutGate) -> Result<()> {
        match gate {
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
        let mut cells = StructFields::with_capacity(row.cells.len() + 2);
        cells.extend(row.cells.iter().map(|(name, value)| (name.clone(), value.resolve(cut))));
        order_cells(&mut cells);
        let expires_at = self.admit_put_cells(table, &row.id, valid, definition, &mut cells)?;
        Ok((valid, cells, expires_at))
    }

    fn admit_put_cells(&mut self, table: &TableRef, id: &EntityId, valid: Interval,
        definition: &BranchTable, cells: &mut StructFields<Value>,
    ) -> Result<Option<Timestamp>> {
        if cells.contains_key("_id") {
            return Err(Anomaly::from_code(rtdb_fold_persisted::errors::RESERVED_FIELD, "The put supplies its ID separately"));
        }
        validate_primary_key(definition, cells, id)?;
        definition.schema.admit_key(id)?;
        validate_cells(definition, cells)?;
        cells.insert("_id".into(), id.as_value());
        let expires_at = definition.ttl_micros.map(|ttl| expiry(self.cut.system_time, ttl)).transpose()?;
        self.authorize_write(table, id, valid, definition, Some(cells))?;
        Ok(expires_at)
    }

    /// Move the identity into the document after the last lookup. Only a split needs it for a trailing delete too.
    fn write_owned_put(
        &mut self, table: TableRef, id: EntityId, valid: Interval, mut cells: StructFields<Value>, expires_at: Option<Timestamp>,
        track: bool,
    ) -> Result<()> {
        let (live, expired) = put_intervals(valid, expires_at)?;
        let own = match candidate_step::owned_put(live.is_some(), expired.is_some(), track, self.effects.len()) {
            OwnedPut::Split => {
                if live.is_some() { cells.insert("_id".into(), id.as_value()); }
                let prev = self.track_own;
                self.track_own |= track;
                let written = self.write(&table, id, valid, Written::Put(cells, expires_at));
                self.track_own = prev;
                return written;
            }
            OwnedPut::Empty => {
                self.remember(&table, &id)?;
                if track && !self.touched.contains(&table) { self.touched.insert(table.clone()); }
                return Ok(());
            }
            OwnedPut::Whole { own } => own,
        };
        self.remember(&table, &id)?;
        if own.is_some() {
            self.with_own(&table, &id, |versions| versions.versions.push(LocalVersion { valid, put: own }));
        }
        store_identity(&mut cells, id);
        cells.insert(SystemColumn::WrittenBasis.name().into(), Value::Binary(self.cut.basis.to_bytes().to_vec()));
        if track && !self.touched.contains(&table) { self.touched.insert(table.clone()); }
        self.effects.push(Effect::Put { table, valid, cells });
        Ok(())
    }

    /// An admitted non-TTL put with no need for a local history.
    fn write_plain_put_owned(&mut self, table: TableRef, valid: Interval, mut cells: StructFields<Value>) -> Result<()> {
        cells.insert(SystemColumn::WrittenBasis.name().into(), Value::Binary(self.cut.basis.to_bytes().to_vec()));
        let (live, _expired) = put_intervals(valid, None)?;
        self.touch(&table);
        if let Some(span) = live {
            self.effects.push(Effect::Put { table, valid: span, cells });
        }
        Ok(())
    }

    fn append_put(&mut self, table: &TableRef, id: &EntityId, valid: Interval, cells: StructFields<Value>) {
        if self.track_own {
            let put = Some(self.effects.len());
            self.with_own(table, id, |own| own.versions.push(LocalVersion { valid, put }));
        }
        self.effects.push(Effect::Put { table: table.clone(), valid, cells });
    }

    fn append_delete(&mut self, table: &TableRef, id: &EntityId, valid: Interval, units: &BTreeSet<Vec<u8>>) -> Result<()> {
        if self.track_own {
            self.with_own(table, id, |own| own.versions.push(LocalVersion { valid, put: None }));
        }
        let effect = if self.column_placed(table) {
            let iid = self.view.reads.entity_iid(table, id)?;
            Effect::DeletePlaced { table: table.clone(), id: id.clone(), iid, valid, units: units.clone() }
        } else {
            Effect::Delete { table: table.clone(), id: id.clone(), valid, units: units.clone() }
        };
        self.effects.push(effect);
        Ok(())
    }

    /// A put that expires inside its valid interval is a put up to the expiry and a delete after it.
    fn write(&mut self, table: &TableRef, id: EntityId, valid: Interval, written: Written<'_>) -> Result<()> {
        self.remember(table, &id)?;
        match written {
            Written::Put(mut cells, expires_at) => {
                cells.insert(SystemColumn::WrittenBasis.name().into(), Value::Binary(self.cut.basis.to_bytes().to_vec()));
                let (live, expired) = put_intervals(valid, expires_at)?;
                if let Some(span) = live { self.append_put(table, &id, span, cells); }
                if let Some(span) = expired { self.append_delete(table, &id, span, &BTreeSet::new())?; }
            }
            Written::Delete(units) => self.append_delete(table, &id, valid, units)?,
        }
        self.touch(table);
        Ok(())
    }

    /// Deletes `id`'s row of a table placed by another column over `valid` at `iid`, where this decision keyed it:
    /// [`Self::write`]'s delete, named by the iid staging cannot take from `_id` alone.
    fn delete_at(
        &mut self, table: &TableRef, id: EntityId, iid: rtdb_storage_encoding::id::Iid, valid: Interval, units: &BTreeSet<Vec<u8>>,
    ) -> Result<()> {
        self.remember(table, &id)?;
        self.with_own(table, &id, |own| own.versions.push(LocalVersion { valid, put: None }));
        self.effects.push(Effect::DeletePlaced { table: table.clone(), id, iid, valid, units: units.clone() });
        self.touch(table);
        Ok(())
    }

    fn erase_entity(&mut self, table: &TableRef, id: &EntityId, definition: &BranchTable) -> Result<()> {
        if let Some(visibility) = &definition.visibility {
            let stored = self.over(table, id, |reads, table, id| {
                let read = super::db_writer::shown_read(&self.meta, self.view.head.snapshot(), table, reads.entity_iid(table, id)?);
                let shown = reads.shown(&read)?;
                Ok(super::db_writer::versions(&shown.versions))
            })?;
            let current = current_generation(&self.meta, table, stored);
            self.scope.affect(definition, current.iter().filter_map(|version| visibility.label(version.cells.as_ref()?)))?;
        }
        self.erase(table, id)
    }

    /// Erases `id`'s row of `table`. A row of a table placed by another column is erased by the iid the decision keyed
    /// it at, since staging cannot take its place from `_id` alone; every other row by its `_id`.
    fn erase(&mut self, table: &TableRef, id: &EntityId) -> Result<()> {
        self.remember_erased(table, id)?;
        self.with_own(table, id, |own| {
            own.erased = true;
            own.versions.clear();
        });
        let effect = match self.placement_ref(table).column() {
            Some(column) if column != "_id" => Effect::EraseIid { table: table.clone(), id: id.clone(), iid: self.view.reads.entity_iid(table, id)? },
            _ => Effect::Erase { table: table.clone(), id: id.clone() },
        };
        self.effects.push(effect);
        self.touch(table);
        Ok(())
    }

    fn present(&self, table: &TableRef, id: &EntityId, valid: Interval, visibility: &DecisionScope) -> Result<bool> {
        let history = self.standing(table, id, valid.lower())?;
        let mut present = false;
        for (_, _, version) in visible_segments(&history, valid) {
            super::decide::require_version(visibility, version)?;
            present = true;
        }
        Ok(present)
    }

    fn authorize_write(&mut self, table: &TableRef, id: &EntityId, valid: Interval,
                       definition: &BranchTable, cells: Option<&StructFields<Value>>) -> Result<()> {
        if definition.visibility.is_none() { return Ok(()); }
        let history = self.standing(table, id, valid.lower())?;
        self.scope.write(definition, &history, valid, cells)
    }

    fn write_definition(&self, table: &TableRef) -> Result<Cow<'a, BranchTable>> {
        let definition = self.erase_definition(table)?;
        if definition.dropped {
            return Err(Anomaly::from_code(crate::errors::UNKNOWN_TABLE, "The table has been dropped").with_table(table));
        }
        Ok(definition)
    }

    /// A table's first schema declaration must admit every row version it already holds.
    fn require_history_conforms(&self, table: &TableRef, declared: &BranchTable) -> Result<()> {
        for (id, history) in self.entities(table)? {
            for version in history {
                let Some(cells) = version.into_application_cells() else { continue; };
                validate_primary_key(declared, &cells, &id)?;
                declared.schema.admit_key(&id)
                    .and_then(|()| validate_cells(declared, &cells))
                    .map_err(history_schema_error)?;
            }
        }
        Ok(())
    }

    /// The definition an erase of `table` runs under: a dropped table's too, whose history still reads as of a cut
    /// before the drop.
    fn erase_definition(&self, table: &TableRef) -> Result<Cow<'a, BranchTable>> {
        validate_table(table)?;
        // Rows may mutate the arm while retaining this definition. Only an arm that advanced
        // the catalog has definitions whose lifetime is shorter than the predecessor's.
        let basis = self.cut.basis;
        Ok(match &self.meta {
            Cow::Borrowed(head) => Cow::Borrowed((*head).definition(table, basis).unwrap_or_else(|| empty_table())),
            Cow::Owned(head) => match head.definition(table, basis) {
                Some(definition) => Cow::Owned(definition.clone()),
                None => Cow::Borrowed(empty_table()),
            },
        })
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

    /// Installs the backing storage of a typed table or index without applying the document-schema key contract.
    /// Typed keys and user columns are admitted against their registry row.
    fn define_typed_storage(&mut self, table: &TableRef, columns: &StructFields<LogicalType>) -> Result<()> {
        validate_table(table)?;
        self.fold_tallies()?;
        let prior = self.meta.definition(table, self.cut.basis).cloned().unwrap_or_default();
        let definition = typed_storage(prior, columns)?;
        self.fold_definition(table, &definition)?;
        self.record_definition(table, definition);
        Ok(())
    }

    fn declare_schema(&self, table: &TableRef, definition: &mut BranchTable, columns: &StructFields<LogicalType>) -> Result<()> {
        validate_stored_names(columns.keys().map(|name| name.as_str()))?;
        let schema = definition.schema.declare(columns)?;
        if let Some(visibility) = &definition.visibility { validate_label_column(&schema, visibility)?; }
        let first = !definition.schema.is_declared();
        definition.schema = schema;
        if std::mem::take(&mut definition.dropped) {
            // The dropped table's erasability and history access were its history's; the table declared anew declares its own.
            definition.erasable = false;
            definition.history = rtdb_fold_persisted::meta::HistoryAccess::Current;
        } else if first {
            self.require_history_conforms(table, definition)?;
        }
        Ok(())
    }

    fn index_name_conflicts_primary(&self, table: &TableRef, name: &str) -> bool {
        self.meta.tables(self.cut.basis).any(|(other, def)| {
            (other != table && def.indexes.contains_key(name))
                || def.side_indexes.contains_key(name)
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

    fn check_index_name(&self, table: &TableRef, definition: &BranchTable, index: &IndexDefinition) -> Result<()> {
        if self.index_name_conflicts_primary(table, &index.name) {
            return Err(Anomaly::from_code(crate::errors::INDEX_EXISTS, "An index with that name already covers another table"));
        }
        if definition.indexes.get(&index.name).is_some_and(|old| old != index) {
            return Err(Anomaly::from_code(crate::errors::INDEX_EXISTS, "An index with that name already has a different definition"));
        }
        Ok(())
    }

    fn declare_index(&self, table: &TableRef, definition: &mut BranchTable, index: &IndexDefinition) -> Result<()> {
        let columns = index.columns().collect::<BTreeSet<_>>();
        if !candidate_step::index_columns_valid(index.name.is_empty(), columns.len(), index.additional_columns.len()) {
            return Err(Anomaly::from_code(crate::errors::INVALID_INDEX, "An index needs a name and distinct columns"));
        }
        validate_stored_names(columns.into_iter())?;
        self.check_index_name(table, definition, index)?;
        if index.uses_byte_keys(&definition.schema) { self.validate_existing_index_keys(table, index)?; }
        definition.indexes.insert(index.name.clone(), index.clone());
        Ok(())
    }

    fn validate_side_index_shape(&self, table: &TableRef, side: &SideIndexDeclaration) -> Result<()> {
        rtdb_schema_vocab::index_declaration::IndexDeclaration::validate_name(&side.name)?;
        let unique = side.columns.iter().collect::<BTreeSet<_>>().len();
        if !candidate_step::side_index_columns_valid(side.columns.len(), unique) {
            return Err(Anomaly::from_code(crate::errors::INVALID_INDEX, "A side index requires 1 to 16 distinct stored columns"));
        }
        Self::validate_side_columns(side)
    }

    fn validate_side_columns(side: &SideIndexDeclaration) -> Result<()> {
        use rtdb_format_keys::{spatial_index_spec::{SPATIAL_KIND, SpatialSpec}, vector_index_spec::{VECTOR_KIND, VectorSpec}};
        if side.kind == VECTOR_KIND { VectorSpec::validate_partition_columns(&side.partition_columns)?; }
        else if side.kind == SPATIAL_KIND { SpatialSpec::validate_partition_columns(&side.partition_columns)?; }
        for column in side.columns.iter().chain(&side.partition_columns) { validate_column(column)?; }
        Ok(())
    }

    fn index_name_conflicts_side(&self, table: &TableRef, name: &str) -> bool {
        self.meta.tables(self.cut.basis).any(|(other, def)| {
            def.indexes.contains_key(name)
                || (other != table && def.side_indexes.contains_key(name))
        })
    }

    fn declare_side_index(&self, table: &TableRef, definition: &mut BranchTable, side: &SideIndexDeclaration, cut: Cut) -> Result<bool> {
        self.validate_side_index_shape(table, side)?;
        if self.index_name_conflicts_side(table, &side.name) {
            return Err(Anomaly::from_code(crate::errors::INDEX_EXISTS, "An index with that name already has a different definition"));
        }
        Self::install_side_index(table, definition, side, cut)
    }

    fn install_side_index(table: &TableRef, definition: &mut BranchTable, side: &SideIndexDeclaration, cut: Cut) -> Result<bool> {
        let next = rtdb_schema_vocab::index_declaration::IndexDeclaration {
            table: table.clone(), name: side.name.clone(), kind: side.kind.clone(), columns: side.columns.clone(),
            partition_columns: side.partition_columns.clone(), generation: cut.basis.position(), spec: side.spec.clone(),
        };
        let prior = definition.side_indexes.get(&side.name);
        if let Some(prior) = prior {
            if prior.same_definition(&next) { return Ok(true); }
            return Err(Anomaly::from_code(crate::errors::INDEX_EXISTS, "An active index already uses this name"));
        }
        Self::check_side_targets(&next, definition)?;
        definition.side_indexes.insert(side.name.clone(), next);
        Ok(false)
    }

    fn check_side_targets(next: &rtdb_schema_vocab::index_declaration::IndexDeclaration, definition: &BranchTable) -> Result<()> {
        if rtdb_fold_persisted::index::sql::maintained_kind(&next.kind) {
            rtdb_fold_persisted::index::sql::targets(next, definition.generation)?;
        }
        Ok(())
    }

    fn declare_ttl(definition: &mut BranchTable, ttl: Option<u64>, cut: Cut) -> Result<()> {
        if !candidate_step::ttl_allowed(definition.visibility.is_some(), ttl.is_some()) { return Err(labelled_time_error()); }
        if let Some(ttl) = ttl { expiry(cut.system_time, ttl)?; }
        definition.ttl_micros = ttl;
        Ok(())
    }

    fn check_ranges_at(&self, definition: &BranchTable, at: Timestamp) -> Result<()> {
        for range in definition.constraints.values() {
            if !self.count_at_most(range, at)? { return Err(Anomaly::capacity_exceeded()); }
        }
        Ok(())
    }

    fn declare_constraint(table: &TableRef, definition: &mut BranchTable, name: &str, range: Option<&CountRange>) -> Result<()> {
        validate_constraint_name(name)?;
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
        validate_label_column(&definition.schema, visibility)?;
        let same = definition.visibility.as_ref() == Some(visibility);
        let needs_row_check = candidate_step::visibility_declare_action(definition.ttl_micros.is_some(), same, definition.visibility.is_some(), false)
            == VisibilityDeclareAction::Admit;
        let holds_rows = needs_row_check && self.table_holds_live_rows(table)?;
        Self::finish_visibility(definition, visibility, same, holds_rows)
    }

    fn finish_visibility(definition: &mut BranchTable, visibility: &ScopeTagColumn, same: bool, holds_rows: bool) -> Result<bool> {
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
        ) {
            return Err(Anomaly::from_code(crate::errors::UNKNOWN_INDEX, "The table has no index of that name"));
        }
        Ok(())
    }

    fn declare_single_scope(&mut self, definition: &mut BranchTable) -> Result<()> {
        match candidate_step::single_scope_action(definition.visibility.is_some(), self.scope.labels.len()) {
            SingleScopeAction::RefuseNoVisibility => Err(Anomaly::from_code(crate::errors::VISIBILITY_COLUMN_REQUIRED, "The table requires a visibility column")),
            SingleScopeAction::RefuseMixedScopes => Err(Anomaly::from_code(crate::errors::MIXED_WRITE_SCOPES, "The transaction must use a single scope label")),
            SingleScopeAction::Admit => {
                definition.single_scope_per_tx = true;
                self.scope.single = true;
                Ok(())
            }
        }
    }

    fn apply_policy_declaration(&mut self, table: &TableRef, definition: &mut BranchTable, change: &Declaration, cut: Cut) -> Result<bool> {
        match change {
            Declaration::Drop => reset_storage(definition, cut),
            Declaration::Visibility(visibility) => return self.declare_visibility(table, definition, visibility),
            Declaration::Erasable => definition.erasable = true,
            Declaration::History(access) => definition.history = *access,
            _ => return Err(placement_declaration_error()),
        }
        Ok(false)
    }

    fn apply_declaration(&mut self, table: &TableRef, definition: &mut BranchTable, change: &Declaration, cut: Cut) -> Result<bool> {
        match change {
            Declaration::Schema(columns, key) => self.apply_schema(table, definition, columns, key),
            Declaration::Index(index) => self.declare_index(table, definition, index).map(|()| false),
            Declaration::SideIndex(side) => self.declare_side_index(table, definition, side, cut),
            Declaration::DropIndex(name) => Self::declare_drop_index(definition, name).map(|()| false),
            other => self.apply_limit(table, definition, other, cut),
        }
    }

    fn apply_schema(&self, table: &TableRef, definition: &mut BranchTable, columns: &StructFields<LogicalType>, key: &[String]) -> Result<bool> {
        check_declared_key(definition, columns, key)?;
        definition.primary_key = key.to_vec();
        self.declare_schema(table, definition, columns).map(|()| false)
    }

    fn apply_limit(&mut self, table: &TableRef, definition: &mut BranchTable, change: &Declaration, cut: Cut) -> Result<bool> {
        match change {
            Declaration::Ttl(ttl) => Self::declare_ttl(definition, *ttl, cut).map(|()| false),
            Declaration::Constraint { name, range } => Self::declare_constraint(table, definition, name, range.as_ref()).map(|()| false),
            Declaration::GroupedConstraint { name, rule } => Self::declare_grouped_constraint(definition, name, rule).map(|()| false),
            Declaration::SingleScopePerTx => self.declare_single_scope(definition).map(|()| false),
            other => self.apply_policy_declaration(table, definition, other, cut),
        }
    }

    fn declare(&mut self, table: &TableRef, change: &Declaration) -> Result<()> {
        validate_table(table)?;
        let cut = self.terms();
        let mut definition = match self.meta.definition(table, self.cut.basis) {
            Some(definition) => definition.clone(),
            None => BranchTable::default(),
        };
        if !can_declare(&definition, change) {
            return Err(Anomaly::from_code(crate::errors::UNKNOWN_TABLE, "Redeclaring a dropped table requires its schema").with_table(table));
        }
        if self.apply_declaration(table, &mut definition, change, cut)? { return Ok(()); }
        let previous = self.fold_definition(table, &definition)?;
        self.count_declared_groups(table, previous.table(table), &definition)?;
        self.recount_declared_indexes(table, &definition)?;
        self.record_definition(table, definition);
        Ok(())
    }

    pub(super) fn check_constraints(&self, visibility: &DecisionScope) -> Result<()> {
        let cut = self.terms();
        let constrained = self.declared.union(&self.touched)
            .filter_map(|table| self.meta.definition(table, self.cut.basis).filter(|d| !d.dropped).map(|d| (table, d)))
            .filter(|(table, definition)| {
                candidate_step::check_ranges(!definition.constraints.is_empty(), self.declared.contains(*table), self.touched.contains(*table))
            })
            .collect::<Vec<_>>();
        if !constrained.is_empty() { require_constraint_clearance(visibility)?; }
        self.check_grouped_clearance(visibility)?;
        for (_, definition) in constrained {
            self.check_ranges_at(definition, cut.system_time)?;
        }
        self.check_grouped_counts()
    }
}

fn require_constraint_clearance(visibility: &DecisionScope) -> Result<()> {
    visibility.require_read().map_err(|_| constraint_above_writer())
}

/// The R45 refusal of a writer whose clearance does not dominate a SQL constraint's domain, identity-free. A typed bound's writer is
/// never refused so: one the bound is above owes its spend as debt (SHARD-v2 R59).
fn constraint_above_writer() -> Anomaly {
    Anomaly::from_code(public::CONSTRAINT_ABOVE_WRITER.code(), "The constraint is above the writer")
}

enum VisibleSegments<'a> {
    Single(Option<(Timestamp, Timestamp, &'a Version)>),
    Sweep {
        history: &'a [Version],
        edges: std::iter::Peekable<std::vec::IntoIter<(Timestamp, bool, usize)>>,
        active: BTreeSet<usize>,
    },
}

impl<'a> Iterator for VisibleSegments<'a> {
    type Item = (Timestamp, Timestamp, &'a Version);

    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Self::Single(segment) => segment.take(),
            Self::Sweep { history, edges, active } => {
                while let Some((from, starts, index)) = edges.next() {
                    if starts { active.insert(index); } else { active.remove(&index); }
                    let &(to, _, _) = edges.peek()?;
                    if let Some(version) = segment_version(*history, active, from, to) {
                        return Some((from, to, version));
                    }
                }
                None
            }
        }
    }
}

fn segment_version<'a>(history: &'a [Version], active: &BTreeSet<usize>, from: Timestamp, to: Timestamp) -> Option<&'a Version> {
    let version = history.get(*active.first()?)?;
    candidate_step::visible_slice(from.0, to.0, version.cells.is_some()).then_some(version)
}

/// Whether the events of a marker row, newest first, hold a put above the newest erase of the row.
fn holds_put(events: &[rtdb_format::event::StoredEvent]) -> bool {
    events.iter().take_while(|event| !matches!(event.operation, rtdb_format::event::StoredOperation::Erase))
        .any(|event| matches!(event.operation, rtdb_format::event::StoredOperation::Put(_)))
}

/// Sweep half-open intervals in time order. The smallest active ordinal is the newest
/// version, including a delete. Keep every boundary even if the winning version stays put.
fn visible_segments(history: &[Version], within: Interval) -> VisibleSegments<'_> {
    let mut spans = history.iter().enumerate()
        .filter_map(|(index, version)| Some((index, version.valid.intersection(within)?)));
    let Some((first, span)) = spans.next() else { return VisibleSegments::Single(None) };
    // An older version with exactly the same clipped span can neither win nor add a boundary.
    let mut others = spans.filter(|(_, valid)| *valid != span).peekable();
    if others.peek().is_none() {
        let (from, to) = (span.lower(), span.upper());
        let shown = history.get(first).filter(|version| candidate_step::visible_slice(from.0, to.0, version.cells.is_some()));
        return VisibleSegments::Single(shown.map(|version| (from, to, version)));
    }
    let mut edges = Vec::with_capacity((history.len() - first) * 2);
    for (index, valid) in std::iter::once((first, span)).chain(others) {
        edges.push((valid.lower(), true, index));
        edges.push((valid.upper(), false, index));
    }
    edges.sort_unstable();
    VisibleSegments::Sweep { history, edges: edges.into_iter().peekable(), active: BTreeSet::new() }
}

/// The valid time of a row write that commits at `time`: from then on where it names none, and never empty.
pub(super) fn effective_valid(valid: Option<ValidTime>, time: Timestamp) -> Result<Interval> {
    use rtdb_tx_contract::valid_time::{Written, written};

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
    let ranges = definition.constraints.values().map(|range| range.valid_at);
    let groups = definition.grouped_constraints.values().map(|rule| rule.valid_at);
    for at in ranges.chain(groups).flatten() { tighten_floor(floor, at); }
}

fn read_valid_from_guards(request: &GuardedWrite, floor: &mut Timestamp) -> bool {
    for guard in request.requires.iter().chain(&request.guards) {
        let at = match guard {
            Guard::Unchanged(_) => return false,
            Guard::Version { valid_at, .. } => *valid_at,
            Guard::CountAtMost { range, .. } => range.valid_at,
        };
        if let Some(at) = at { tighten_floor(floor, at); }
    }
    true
}

fn catalog_floor(change: &Declaration) -> Option<Option<Timestamp>> {
    match change {
        Declaration::Schema(..) | Declaration::Index(_) | Declaration::Visibility(_) | Declaration::Place(_) => None,
        Declaration::Constraint { range, .. } => Some(range.as_ref().and_then(|range| range.valid_at)),
        Declaration::GroupedConstraint { rule, .. } => Some(rule.valid_at),
        Declaration::SideIndex(_) | Declaration::Ttl(_) | Declaration::Drop | Declaration::SingleScopePerTx
        | Declaration::Erasable | Declaration::History(_) | Declaration::DropIndex(_) => Some(None),
    }
}

fn read_valid_from_catalog(meta: &DbHead, catalog: &[CatalogEffect], floor: &mut Timestamp) -> bool {
    for CatalogEffect::Declare { table, change } in catalog {
        let Some(at) = catalog_floor(change) else { return false; };
        fold_table_constraint_floor(meta, table, floor);
        if let Some(at) = at { tighten_floor(floor, at); }
    }
    true
}

fn branch_floor(meta: &DbHead, catalog: &[CatalogEffect], rows: &[RowEffect], cut: Cut, floor: &mut Timestamp) -> bool {
    read_valid_from_catalog(meta, catalog, floor) && read_valid_from_rows(meta, rows, cut, floor)
}

fn tighten_rows(floor: &mut Timestamp, rows: &[Row], time: Timestamp) {
    for row in rows { tighten_floor(floor, rtdb_tx_contract::valid_time::least_start(row.valid, time)); }
}

fn read_valid_from_rows(meta: &DbHead, rows: &[RowEffect], cut: Cut, floor: &mut Timestamp) -> bool {
    for effect in rows {
        match effect {
            RowEffect::Put { table, rows, .. } => {
                fold_table_constraint_floor(meta, table, floor);
                tighten_rows(floor, rows, cut.system_time);
            }
            RowEffect::Delete { table, valid, .. } | RowEffect::DeletePlaced { table, valid, .. } => {
                fold_table_constraint_floor(meta, table, floor);
                tighten_floor(floor, rtdb_tx_contract::valid_time::least_start(*valid, cut.system_time));
            }
            RowEffect::Erase { .. } | RowEffect::ErasePlaced { .. } => return false,
        }
    }
    true
}

pub(super) fn read_valid_from(meta: &DbHead, request: &GuardedWrite, cut: Cut) -> Timestamp {
    let mut floor = cut.system_time;
    if request.adapter.is_some() || !read_valid_from_guards(request, &mut floor) { return Timestamp::MIN; }
    for branch in [&request.then, &request.otherwise] {
        if !branch_floor(meta, &branch.catalog, &branch.rows, cut, &mut floor) { return Timestamp::MIN; }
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
    use rtdb_storage_encoding::logical::ScalarType;

    validate_column(&visibility.column)?;
    let columns = schema.columns();
    let column = columns.get(&visibility.column);
    let is_binary = matches!(column, Some(LogicalType::Scalar(ScalarType::Binary | ScalarType::FixedSizeBinary(_))));
    if !candidate_step::label_column_type_valid(column.is_some(), is_binary, schema.is_declared()) {
        return Err(invalid_label());
    }
    Ok(())
}

fn history_schema_error(error: Anomaly) -> Anomaly {
    Anomaly::from_code(crate::errors::SCHEMA_HISTORY, format!("Existing rows do not conform to the declared schema: {}", error.message.unwrap_or_default()))
}

fn validate_stored_names<'a>(names: impl Iterator<Item = &'a str>) -> Result<()> {
    for name in names {
        if name != "_id" { validate_column(name)?; }
    }
    Ok(())
}

fn validate_constraint_name(name: &str) -> Result<()> {
    if name.is_empty() { return Err(Anomaly::from_code(crate::errors::INVALID_CONSTRAINT, "A constraint needs a name")); }
    Ok(())
}

fn can_declare(definition: &BranchTable, change: &Declaration) -> bool {
    candidate_step::dropped_redeclare_allowed(definition.dropped, matches!(change, Declaration::Schema(..)))
}

fn ordered_key_column(columns: &StructFields<LogicalType>, name: &str) -> bool {
    candidate_step::ordered_column(name == "_id", columns.get(name).is_some_and(|ty| rtdb_format_keys::ordered_index_key::family(ty).is_some()))
}

fn check_declared_key(definition: &BranchTable, columns: &StructFields<LogicalType>, key: &[String]) -> Result<()> {
    use candidate_step::KeyDeclaration;
    match candidate_step::key_declaration(definition.schema.is_declared(), definition.primary_key.as_slice() == key, key.is_empty()) {
        KeyDeclaration::Immutable => Err(Anomaly::from_code(rtdb_fold_persisted::errors::SCHEMA_KEY_CHANGE, "A primary key is immutable")),
        KeyDeclaration::Implicit => Ok(()),
        KeyDeclaration::CheckColumns => {
            if rtdb_schema_vocab::primary_key::valid(key, |name| {
                ordered_key_column(columns, name)
            }) {
                Ok(())
            } else {
                Err(Anomaly::invalid_entity_id("A primary key requires distinct ordered columns"))
            }
        }
    }
}

fn validate_primary_key(definition: &BranchTable, cells: &StructFields<Value>, id: &EntityId) -> Result<()> {
    if !definition.primary_key.is_empty() && *id != rtdb_format_keys::ordered_index_key::primary_key(&definition.primary_key, cells)? {
        return Err(Anomaly::invalid_entity_id("The row identity differs from its declared primary key"));
    }
    Ok(())
}

fn kept_deadline(stored: &StructFields<Value>, expires: bool) -> Result<Option<i64>> {
    if expires { crate::typed::cells::expiry(stored) } else { Ok(None) }
}

fn require_mark(
    marks: &[rtdb_fold_core::erasure::EraseMark], time: Timestamp, version: &rtdb_index::projection::VersionId,
) -> Result<()> {
    if marks.iter().any(|mark| candidate_step::marked_version(
        mark.time.0, mark.version, mark.ordinal, time.0, version.version, version.ordinal,
    )) { return Ok(()); }
    Err(super::db_writer::kept_event_forged("A kept transfer could not identify its erased predecessor"))
}

fn literal_cell(cell: &Cell) -> bool {
    matches!(cell, Cell::Value(_))
}

fn carrier_put(effect: &Effect) -> Option<(&TableRef, &StructFields<Value>, &[u8])> {
    let Effect::Put { table, cells, .. } = effect else { return None; };
    let Value::Binary(bytes) = cells.get("_id")? else { return None; };
    Some((table, cells, bytes.as_slice()))
}

fn reset_storage(definition: &mut BranchTable, cut: Cut) {
    *definition = dropped_storage(std::mem::take(definition), cut.basis.position());
}

fn placement_declaration_error() -> Anomaly {
    Anomaly::from_code(crate::errors::PLACEMENT_DECLARATION, "A placement is fixed apart from the table's definition")
}

fn deletion_interval(definition: &BranchTable, valid: Option<ValidTime>, cut: Cut) -> Result<Interval> {
    if !candidate_step::delete_time(definition.visibility.is_some(), valid.is_some_and(ValidTime::is_literal)) {
        return Err(labelled_time_error());
    }
    effective_valid(valid, cut.system_time)
}

fn empty_table() -> &'static BranchTable {
    static EMPTY: std::sync::OnceLock<BranchTable> = std::sync::OnceLock::new();
    EMPTY.get_or_init(BranchTable::default)
}

fn order_cells(cells: &mut StructFields<Value>) {
    if !cells.keys().is_sorted() { cells.sort_unstable_keys(); }
}

fn admit_adapter_cells(definition: &BranchTable, cells: &mut StructFields<Value>, id: &EntityId) -> Result<()> {
    order_cells(cells);
    if cells.contains_key("_id") {
        return Err(Anomaly::from_code(rtdb_fold_persisted::errors::RESERVED_FIELD, "The put supplies its ID separately"));
    }
    validate_primary_key(definition, cells, id)?;
    definition.schema.admit_key(id)?;
    validate_cells(definition, cells)
}

fn store_identity(cells: &mut StructFields<Value>, id: EntityId) {
    let value = match id {
        EntityId::Binary(bytes) => Value::Binary(bytes),
        EntityId::String(text) => Value::Utf8(text),
        EntityId::Keyword(keyword) => Value::Keyword(keyword),
        EntityId::Integer(number) => Value::I64(number),
        EntityId::Uuid(uuid) => Value::Uuid(uuid),
    };
    cells.insert("_id".into(), value);
}

fn needs_index_key(definition: &BranchTable, name: &str) -> bool {
    definition.indexes.values().any(|index| index.column == name && index.uses_byte_keys(&definition.schema))
}

fn validate_cells(definition: &BranchTable, cells: &StructFields<Value>) -> Result<()> {
    for (name, cell) in cells {
        if name == "_id" { continue; }
        validate_column(name)?;
        definition.schema.admit_value(name, cell)?;
        if needs_index_key(definition, name) {
            validate_index_key(name, cell)?;
        }
    }
    // Every read judges the lifetime of a row that has one, so a value no read can judge is never stored.
    rtdb_fold_persisted::persisted::stored_expiry(cells)
        .map_err(|_| Anomaly::from_code(rtdb_fold_persisted::errors::RESERVED_FIELD, "The _expires of a row must be a timestamp"))?;
    Ok(())
}

fn validate_index_key(name: &str, cell: &Value) -> Result<()> {
    if !candidate_step::index_key_value_valid(matches!(cell, Value::Null | Value::Undefined), db_writer::index_key(cell).is_some()) {
        return Err(Anomaly::from_code(crate::errors::INDEX_KEY, format!("Index column {name} requires a binary or text value")));
    }
    Ok(())
}

pub(super) fn typed_storage(mut definition: BranchTable, columns: &StructFields<LogicalType>) -> Result<BranchTable> {
    definition.schema.widen(columns)?;
    if std::mem::take(&mut definition.dropped) {
        definition.history = rtdb_fold_persisted::meta::HistoryAccess::Current;
    }
    definition.erasable = true;
    Ok(definition)
}

pub(super) fn dropped_storage(definition: BranchTable, position: u64) -> BranchTable {
    BranchTable {
        generation: position, dropped: true, erasable: definition.erasable,
        visibility: definition.visibility, single_scope_per_tx: definition.single_scope_per_tx,
        history: definition.history,
        ..BranchTable::default()
    }
}

/// The stored put and trailing deletion, either of which can be absent.
pub(super) fn put_intervals(valid: Interval, expires_at: Option<Timestamp>) -> Result<(Option<Interval>, Option<Interval>)> {
    let until = Timestamp(rtdb_tx_contract::valid_time::lives_until(valid.lower().0, valid.upper().0, expires_at.map(|at| at.0)));
    let live = (until > valid.lower()).then(|| Interval::new(valid.lower(), until)).transpose()?;
    let expired = (until < valid.upper()).then(|| Interval::new(until, valid.upper())).transpose()?;
    Ok((live, expired))
}

pub(super) fn expiry(time: Timestamp, ttl: u64) -> Result<Timestamp> {
    rtdb_tx_contract::valid_time::expires_at(time.0, ttl).map(Timestamp).ok_or_else(|| {
        Anomaly::from_code(crate::errors::INVALID_TTL, "TTL must be a positive interval in the timestamp range")
    })
}

fn invalid_label() -> Anomaly {
    Anomaly::from_code(crate::errors::SCOPE_LABEL, "The declared visibility column requires a nonempty binary label")
}

fn labelled_time_error() -> Anomaly {
    Anomaly::from_code(crate::errors::LABELLED_TIME, "Labelled rows require explicit valid time and literal cells")
}

#[cfg(test)]
mod registration_tests;

#[cfg(test)]
mod tests;
