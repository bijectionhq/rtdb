//! One arm of a decision: its operations as effects, read back through its own writes.

use crate::transaction_api::branches_retired;
use rtdb_format::{CUSTODY_GROUP_COLUMN, protected_row::{CUSTODY_BINDING_COLUMN, CUSTODY_PAYLOAD_COLUMN}};
use rtdb_value::coord::TimedCut as Cut;
use super::db_writer::{Effect, FoldMeta, FoldMetaEffect, PlacedWrite, Reads, Version, visible};
use super::state::{Rows, View, current_generation};
use rtdb_fold_persisted::meta::{FoldMetaView, store_rows::store_keys_table, store_rows::store_table};
use super::*;

mod tally;

/// The entity's versions this arm wrote, newest first; an erase hides everything before it.
#[derive(Default)]
struct Own {
    erased: bool,
    versions: Vec<Version>,
}

pub(super) struct Candidate<'a> {
    view: &'a View<'a>,
    meta: FoldMeta,
    cut: Cut,
    effects: Vec<Effect>,
    own: BTreeMap<(TableRef, EntityId), Own>,
    touched: BTreeSet<TableRef>,
    declared: BTreeSet<TableRef>,
    scope: Option<&'a LabelScope>,
    pub(super) terms_time: Option<Timestamp>,
    affected_labels: BTreeSet<Vec<u8>>,
    single_label: bool,
    /// The history each tallied row had before its first write since the last fold of the tallies.
    before: BTreeMap<(TableRef, EntityId), Vec<Version>>,
    /// The store balances this arm moved, as they stand after its writes; written as rows by [`Self::into_effects`].
    sizes: BTreeMap<rtdb_fold_persisted::store::sizes::SizeBucket, rtdb_fold_persisted::store::sizes::SizeBalance>,
    /// The grouped counts this arm moved or recounted, as they stand after its writes.
    counts: BTreeMap<rtdb_fold_persisted::meta::CountedGroup, rtdb_fold_persisted::meta::GroupCount>,
    /// Recomputed census secondary-index bytes for surviving pre-existing rows of reindexed tables.
    census_indexes: BTreeMap<TableRef, Vec<(rtdb_value::id::Iid, Vec<(Interval, u64)>)>>,
    /// The placement class each table this arm declared placed holds (SHARD-v1 §7).
    placements: BTreeMap<TableRef, rtdb_value::id::PlacementClass>,
    /// The head's table catalog with an oid for each table a custody or hold effect of this arm names that the head
    /// does not hold yet, assigned as the arm first names it.
    /// Staging the record assigns the oids it folds; these only keep the arm's own checks consistent.
    provisional: Option<rtdb_fold_persisted::table_catalog::TableCatalog>,
}

impl Rows for Candidate<'_> {
    fn meta(&self) -> &FoldMeta { &self.meta }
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

impl<'a> Candidate<'a> {
    /// `cut` is the decision's: the arm's definitions take effect there.
    pub(super) fn new(view: &'a View<'a>, cut: Cut, scope: Option<&'a LabelScope>) -> Result<Self> {
        Ok(Self {
            view, meta: if cut == view.meta().head() { view.meta().clone() } else { view.meta().advance(cut)? },
            cut, effects: Vec::new(), own: BTreeMap::new(),
            touched: BTreeSet::new(), declared: BTreeSet::new(), scope, terms_time: None,
            affected_labels: BTreeSet::new(), single_label: false, before: BTreeMap::new(), sizes: BTreeMap::new(), counts: BTreeMap::new(),
            census_indexes: BTreeMap::new(), placements: BTreeMap::new(), provisional: None,
        })
    }

    /// `table`'s placement class: the one this arm declared, else the head's.
    fn placement(&self, table: &TableRef) -> rtdb_value::id::PlacementClass {
        self.placements.get(table).cloned().unwrap_or_else(|| self.view.head.snapshot.placement(table).clone())
    }

    /// Keys `id`'s row of a placed `table` at the place of its locality value, which `cells` holds for a put, so that
    /// every read and write of the row in this decision names that iid; a put after a delete at another place moves the
    /// row there ([`Reads::note_keyed`]). A row of a home table needs nothing.
    /// Refuses [`rtdb_value::id::PLACEMENT_LOCALITY`] for a delete or erase by id alone of a table placed by another
    /// column: its effect names the row by `_id`, from which staging cannot take the row's place.
    fn key_placed(&self, table: &TableRef, id: &EntityId, cells: Option<&StructFields<Value>>) -> Result<()> {
        let class = self.placement(table);
        if class.is_home() { return Ok(()); }
        if cells.is_none() && !class.placed_by_id() {
            return Err(Anomaly::incorrect(rtdb_value::id::PLACEMENT_LOCALITY,
                format!("A delete or erase of {table} by _id alone names no locality value")));
        }
        let iid = rtdb_fold_persisted::live::row_iid(self.view.head.snapshot.lineage_keys(), table, &class, id, cells)?;
        let write = if cells.is_some() { PlacedWrite::Put } else { PlacedWrite::Other };
        self.view.reads.note_keyed(table, id, iid, write)
    }

    /// Keys the delete of `id`'s row of `table` (SHARD-v1 §7), and returns the iid its effect deletes a row of a table
    /// placed by another column at: the place of `locality`, the locality value its [`Op::DeletePlaced`] names; without
    /// one, the iid an earlier write of this decision keyed the row at, and otherwise refused
    /// [`rtdb_value::id::PLACEMENT_LOCALITY`]. A home table's row, and one of a table placed by id, are keyed as
    /// [`Self::key_placed`] keys them, and deleted by `_id`.
    fn key_placed_delete(&self, table: &TableRef, id: &EntityId, locality: Option<&EntityId>) -> Result<Option<rtdb_value::id::Iid>> {
        let class = self.placement(table);
        if class.column().is_none_or(|column| column == "_id") {
            return self.key_placed(table, id, None).map(|()| None);
        }
        let keys = self.view.head.snapshot.lineage_keys();
        let iid = match locality.and_then(|locality| rtdb_keys::lineage::RowIids::new(keys.table(table), class).of(id, Some(locality))) {
            Some(iid) => iid,
            None => self.view.reads.placed_iid(table, id).ok_or_else(|| Anomaly::incorrect(rtdb_value::id::PLACEMENT_LOCALITY,
                format!("A delete or erase of {table} by _id alone names no locality value")))?,
        };
        self.view.reads.note_keyed(table, id, iid, PlacedWrite::Delete)?;
        Ok(Some(iid))
    }

    /// Keys the erase of `id`'s row of `table` (SHARD-v1 §7). A row of a table placed by another column is keyed at the
    /// place of `locality`, the locality value its [`Op::ErasePlaced`] names; without one it is keyed only where an
    /// earlier write of this decision keyed it, and otherwise refused [`rtdb_value::id::PLACEMENT_LOCALITY`]. A home
    /// table's row, and one of a table placed by id, are keyed as [`Self::key_placed`] keys them.
    fn key_placed_erase(&self, table: &TableRef, id: &EntityId, locality: Option<&EntityId>) -> Result<()> {
        let class = self.placement(table);
        if class.column().is_none_or(|column| column == "_id") { return self.key_placed(table, id, None); }
        let keys = self.view.head.snapshot.lineage_keys();
        match locality.and_then(|locality| rtdb_keys::lineage::RowIids::new(keys.table(table), class).of(id, Some(locality))) {
            Some(iid) => self.view.reads.note_placed(table, id, iid),
            None if self.view.reads.placed_iid(table, id).is_some() => Ok(()),
            None => Err(Anomaly::incorrect(rtdb_value::id::PLACEMENT_LOCALITY,
                format!("An erase of {table} by _id alone names no locality value"))),
        }
    }

    /// Fixes `table`'s placement class. The class it holds already changes nothing; any other change is refused
    /// [`rtdb_value::id::PLACEMENT_IMMUTABLE`], as is placing a table that holds a definition or a row from before this
    /// transaction, or one this transaction wrote first.
    fn place(&mut self, table: &TableRef, class: &rtdb_value::id::PlacementClass) -> Result<()> {
        class.validate()?;
        let held = self.placement(table);
        if held == *class { return Ok(()); }
        let immutable = |message: String| Anomaly::incorrect(rtdb_value::id::PLACEMENT_IMMUTABLE, message);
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

    pub(super) fn into_effects(mut self) -> Vec<Effect> {
        self.effects.extend(std::mem::take(&mut self.sizes).into_iter().map(|(bucket, balance)| Effect::StoreSize { bucket, balance }));
        self.effects.extend(std::mem::take(&mut self.counts).into_iter().map(|(group, count)| Effect::CountGroup { group, count }));
        self.effects.extend(std::mem::take(&mut self.census_indexes).into_iter()
            .filter(|(_, rows)| !rows.is_empty())
            .map(|(table, rows)| Effect::CensusIndex { table, rows }));
        self.effects
    }

    fn terms(&self) -> Cut {
        Cut { system_time: self.terms_time.unwrap_or(self.cut.system_time), ..self.cut }
    }

    fn push_meta(&mut self, effect: FoldMetaEffect) -> Result<()> {
        if let Some(table) = effect.addressed_table() { self.provision(table)?; }
        let snapshot = &self.view.head.snapshot;
        let catalog = self.provisional.as_ref().unwrap_or_else(|| snapshot.table_catalog());
        let addresses = rtdb_fold_persisted::meta::Addresses::new(catalog, snapshot.lineage_keys());
        self.meta = self.meta.apply_above(effect.clone(), self.view.head.catalog.fold().read_floor(), &addresses)?;
        self.effects.push(Effect::Meta(effect));
        Ok(())
    }

    fn provision(&mut self, table: &TableRef) -> Result<()> {
        let snapshot = &self.view.head.snapshot;
        let catalog = self.provisional.as_ref().unwrap_or_else(|| snapshot.table_catalog());
        if catalog.entry(table).is_none() {
            self.provisional = Some(catalog.with_entries_for([table.clone()])?);
        }
        Ok(())
    }

    fn addresses(&self) -> rtdb_fold_persisted::meta::Addresses<'_> {
        let snapshot = &self.view.head.snapshot;
        rtdb_fold_persisted::meta::Addresses::new(self.provisional.as_ref().unwrap_or_else(|| snapshot.table_catalog()), snapshot.lineage_keys())
    }

    fn own(&mut self, table: &TableRef, id: &EntityId) -> &mut Own {
        self.own.entry((table.clone(), id.clone())).or_default()
    }

    pub(super) fn execute(&mut self, ops: &[Op], request_key: &[u8]) -> Result<()> {
        let cut = self.terms();
        for op in ops {
            match op {
                Op::Put { table, rows, if_absent } => {
                    let definition = self.write_definition(table)?;
                    for row in rows {
                        let (valid, cells, expires_at) = self.put_cells(table, &definition, row)?;
                        self.key_placed(table, &row.id, Some(&cells))?;
                        if *if_absent && self.present(table, &row.id, valid)? {
                            return Err(conflict("rtdb/already-present", "The put overlaps an existing row"));
                        }
                        self.write(table, row.id.clone(), valid, Some((cells, expires_at)))?;
                    }
                }
                Op::PlaceCustodyRow { table, row, placement } => {
                    self.place_custody_row(table, row, placement, request_key)?;
                }
                Op::Delete { table, ids, valid } => {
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
                Op::DeletePlaced { table, rows, valid } => {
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
                Op::Erase { table, ids, .. } => {
                    let definition = self.erase_definition(table)?;
                    for id in ids {
                        self.key_placed_erase(table, id, None)?;
                        self.erase_entity(table, id, &definition)?;
                    }
                }
                Op::ErasePlaced { table, rows, .. } => {
                    let definition = self.erase_definition(table)?;
                    for row in rows {
                        self.key_placed_erase(table, &row.id, Some(&row.locality))?;
                        self.erase_entity(table, &row.id, &definition)?;
                    }
                }
                Op::EraseIids { table, iids } => {
                    self.require_unrestricted()?;
                    self.erase_definition(table)?;
                    self.erase_iids(table, iids)?;
                }
                Op::EraseScope { table, .. } => {
                    self.erase_definition(table)?;
                    self.effects.push(Effect::EraseScope { table: table.clone() });
                }
                Op::Declare { table, change: Declaration::Place(class) } => {
                    self.require_unrestricted()?;
                    validate_table(table)?;
                    self.place(table, class)?;
                }
                Op::Declare { table, change } => {
                    self.require_unrestricted()?;
                    self.fold_tallies()?;
                    self.declare(table, change)?;
                }
                Op::Fork { .. } | Op::Renew { .. } | Op::Merge { .. } | Op::DropBranch { .. }
                | Op::ReserveReviewedCustodyPlacement { .. } | Op::LandCustodyBranch { .. } => return Err(branches_retired()),
                Op::CreateCustodyGroup { group } => {
                    self.require_unrestricted()?;
                    if *group == [0; 16] {
                        return Err(Anomaly::incorrect("rtdb/invalid-custody-group", "A custody group needs a nonzero identity"));
                    }
                    match self.meta.custody_group_live(*group) {
                        Ok(true) => (),
                        Ok(false) => return Err(erased_custody_group()),
                        Err(error) if error.category == AnomalyCategory::NotFound => {
                            self.push_meta(FoldMetaEffect::CreateCustodyGroup { group: *group })?;
                        }
                        Err(error) => return Err(error),
                    }
                }
                Op::RevokeCustodyGroup { group, inventory_sha256 } => {
                    self.require_unrestricted()?;
                    let live = self.meta.custody_group_live(*group)?;
                    let inventory = self.meta.custody_inventory(*group).expect("known group has an inventory");
                    if inventory.sha256 != *inventory_sha256 {
                        return Err(conflict("rtdb/custody-inventory-changed", "The custody inventory changed after erasure was planned"));
                    }
                    if live { self.push_meta(FoldMetaEffect::RevokeCustodyGroup { group: *group })?; }
                }
                Op::ReserveCustodyPlacement { group, reservation } => {
                    self.require_unrestricted()?;
                    self.provision(&reservation.target.table)?;
                    let addressed = reservation.clone().address(&self.addresses())?;
                    if self.meta.check_custody_reservation(*group, &addressed)? {
                        self.write_definition(&reservation.target.table)?;
                        self.push_meta(FoldMetaEffect::ReserveCustodyPlacement { group: *group, reservation: reservation.clone() })?;
                    }
                }
                Op::CustodyRelease(release) => {
                    self.require_unrestricted()?;
                    if self.meta.check_custody_release(*release, cut.system_time)? {
                        self.push_meta(FoldMetaEffect::CustodyRelease(*release))?;
                    }
                }
                Op::AdmitCustodyResponse(admission) => {
                    self.require_unrestricted()?;
                    // The part receipt records admission while the existing promoted holds keep the drain charged.
                    self.meta.check_custody_response_admission(admission)?;
                }
                Op::ScopedHold(_) => return Err(invalid_scoped_hold()),
                Op::Store(_) | Op::StoreAddressCloses { .. } | Op::StoreCloses { .. }
                | Op::StoreReadmissionEpochs { .. } => return Err(store_append_shape()),
                Op::Adapter { .. } => return Err(super::adapter_resolve::adapter_shape()),
                Op::BindSource { binding, cursor } => {
                    self.require_unrestricted()?;
                    self.push_meta(FoldMetaEffect::BindSource { binding: binding.clone(), cursor: cursor.clone() })?;
                }
                Op::AdvanceSource { bound_at, end, reinstated } => {
                    self.require_unrestricted()?;
                    self.push_meta(FoldMetaEffect::AdvanceSource {
                        bound_at: *bound_at, end: end.clone(), reinstated: reinstated.clone(),
                    })?;
                }
                Op::UnbindSource => {
                    self.require_unrestricted()?;
                    self.push_meta(FoldMetaEffect::UnbindSource)?;
                }
            }
        }
        self.fold_tallies()
    }

    fn place_custody_row(&mut self, table: &TableRef, row: &Row, placement: &CustodyPlacement, request_key: &[u8]) -> Result<()> {
        self.require_unrestricted()?;
        let definition = self.write_definition(table)?;
        let (valid, cells, expires_at) = self.put_cells(table, &definition, row)?;
        self.key_placed(table, &row.id, Some(&cells))?;
        let (Some(group), Some(payload), Some(commitments)) = (row.custody_group, &row.custody_payload, placement.commitments) else {
            return Err(Anomaly::incorrect("rtdb/custody-placement", "Custody placement requires a sealed carrier and its commitments"));
        };
        let occurrence = PlacedOccurrence {
            placement_id: placement.placement_id,
            target: CustodyTarget { table: table.clone(), id: row.id.clone(), valid },
            written: self.cut.basis,
            written_at: self.cut.system_time,
            receipt_key: request_key.to_vec(),
            // FoldMeta keeps no ordinal counter; the position orders occurrences across transactions.
            ordinal: self.cut.basis.position(),
            carrier_sha256: commitments.carrier_sha256,
            envelope_sha256: Sha256::digest(&payload.envelope).into(),
            reservation: placement.reservation,
            link_sha256: commitments.link_sha256,
        };
        self.write(table, row.id.clone(), valid, Some((cells, expires_at)))?;
        self.push_meta(match &placement.derived {
            Some(reservation) => FoldMetaEffect::ActivateDerivedCustodyOccurrence { group, occurrence, reservation: reservation.clone() },
            None => FoldMetaEffect::ActivateCustodyOccurrence { group, occurrence },
        })
    }

    /// A put's valid interval, its stored cells (with `_id`, the written basis and any sealed
    /// custody payload), and when the table's TTL expires it.
    fn put_cells(&mut self, table: &TableRef, definition: &BranchTable, row: &Row)
        -> Result<(Interval, StructFields<Value>, Option<Timestamp>)>
    {
        let cut = self.terms();
        if let Some(group) = row.custody_group {
            self.require_unrestricted()?;
            if !self.meta.custody_group_live(group)? {
                return Err(erased_custody_group());
            }
        }
        if row.protected_columns.is_empty() != row.custody_payload.is_none()
            || row.custody_payload.is_some() && row.custody_group.is_none()
            || row.protected_columns.iter().any(|column| {
                row.cells.contains_key(column)
                    || definition.visibility.as_ref().is_some_and(|visibility| &visibility.column == column)
            })
        {
            return Err(Anomaly::incorrect("rtdb/custody-payload", "Protected columns must be sealed and distinct from clear columns and the visibility label"));
        }
        for column in &row.protected_columns { validate_column(column)?; }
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
            return Err(Anomaly::incorrect("rtdb/reserved-field", "The put supplies its ID separately"));
        }
        definition.schema.admit_key(&row.id)?;
        validate_cells(definition, &cells)?;
        cells.insert("_id".into(), row.id.as_value());
        let expires_at = definition.ttl_micros.map(|ttl| expiry(cut.system_time, ttl)).transpose()?;
        self.authorize_write(table, &row.id, valid, definition, Some(&cells))?;
        if let (Some(group), Some(payload)) = (row.custody_group, &row.custody_payload) {
            cells.insert(CUSTODY_GROUP_COLUMN.into(), Value::Binary(group.to_vec()));
            cells.insert(CUSTODY_BINDING_COLUMN.into(), Value::Binary(payload.binding.to_vec()));
            cells.insert(CUSTODY_PAYLOAD_COLUMN.into(), Value::Binary(payload.envelope.clone()));
        }
        Ok((valid, cells, expires_at))
    }

    /// A put that expires inside its valid interval is a put up to the expiry and a delete after it.
    fn write(&mut self, table: &TableRef, id: EntityId, valid: Interval, put: Option<(StructFields<Value>, Option<Timestamp>)>) -> Result<()> {
        self.remember(table, &id)?;
        let system_from = self.cut.system_time;
        let mut writes = Vec::new();
        match put {
            Some((mut cells, expires_at)) => {
                cells.insert(WRITTEN_BASIS_COLUMN.into(), Value::Binary(self.cut.basis.to_bytes().to_vec()));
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
        for (valid, cells) in writes {
            self.own(table, &id).versions.insert(0, Version { system_from, valid, cells: cells.clone() });
            self.effects.push(match cells {
                Some(cells) => Effect::Put { table: table.clone(), valid, cells },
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
        self.own(table, &id).versions.insert(0, Version { system_from, valid, cells: None });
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
            Some(column) if column != "_id" => Effect::EraseIid { table: table.clone(), iid: self.view.reads.entity_iid(table, id)? },
            _ => Effect::Erase { table: table.clone(), id: id.clone() },
        };
        self.effects.push(effect);
        self.touched.insert(table.clone());
        if *table == store_table() { self.erase_store_key(self.view.head.snapshot.iids(table).of(id)); }
        Ok(())
    }

    /// A store row's erase erases its key's nomination too, which the key index holds under the row's own iid.
    fn erase_store_key(&mut self, iid: rtdb_value::id::Iid) {
        let keys = store_keys_table();
        self.effects.push(Effect::EraseIid { table: keys.clone(), iid });
        self.touched.insert(keys);
    }

    /// A tallied table's erased row is erased by its id, so that its tallies drop it; an iid no row of the table holds
    /// is still erased, which its notice may name.
    fn erase_iids(&mut self, table: &TableRef, iids: &[rtdb_value::id::Iid]) -> Result<()> {
        for iid in iids {
            let id = if self.tallied(table) {
                self.view.reads.history_iid(table, *iid)?.iter()
                    .find_map(|version| version.cells.as_ref()?.get("_id")?.owned_entity_id().ok())
            } else {
                None
            };
            match id {
                Some(id) => {
                    if self.placement(table).column().is_some_and(|column| column != "_id") {
                        self.view.reads.note_placed(table, &id, *iid)?;
                    }
                    self.erase(table, &id)?
                }
                None => {
                    self.effects.push(Effect::EraseIid { table: table.clone(), iid: *iid });
                    self.touched.insert(table.clone());
                    if *table == store_table() { self.erase_store_key(*iid); }
                }
            }
        }
        Ok(())
    }

    fn present(&self, table: &TableRef, id: &EntityId, valid: Interval) -> Result<bool> {
        let history = self.history(table, id)?;
        Ok(endpoints(&history, valid).into_iter().any(|at| at < valid.upper() && visible(&history, at).is_some()))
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
            return Err(Anomaly::incorrect("rtdb/mixed-visibility-labels", "The transaction must use a single visibility label"));
        }
        Ok(())
    }

    fn definition(&self, table: &TableRef) -> Result<BranchTable> {
        validate_table(table)?;
        let definition = self.meta.definition(table, self.cut.basis).cloned().unwrap_or_default();
        if definition.dropped {
            return Err(Anomaly::new(AnomalyCategory::NotFound, "rtdb/unknown-table", "The table has been dropped"));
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
                    .map_err(|error| conflict("rtdb/schema-history", format!("Existing rows do not conform to the declared schema: {}", error.message.unwrap_or_default())))?;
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

    fn declare(&mut self, table: &TableRef, change: &Declaration) -> Result<()> {
        validate_table(table)?;
        let cut = self.terms();
        let previous = self.meta.table(table).cloned();
        let mut definition = self.meta.definition(table, self.cut.basis).cloned().unwrap_or_default();
        if definition.dropped && !matches!(change, Declaration::Schema(_)) {
            return Err(Anomaly::new(AnomalyCategory::NotFound, "rtdb/unknown-table", "Redeclaring a dropped table requires its schema"));
        }
        match change {
            Declaration::Schema(columns) => {
                for name in columns.keys().filter(|name| *name != "_id") {
                    validate_column(name)?;
                }
                let schema = definition.schema.declare(columns)?;
                if std::mem::take(&mut definition.dropped) {
                    // The dropped table's erasability was its history's; the table declared anew declares its own.
                    definition.erasable = false;
                } else if !definition.schema.is_declared() {
                    self.require_history_conforms(table, &BranchTable { schema: schema.clone(), ..definition.clone() })?;
                }
                definition.schema = schema;
            }
            Declaration::Index(index) => {
                if index.name.is_empty() {
                    return Err(Anomaly::incorrect("rtdb/invalid-index", "An index needs a name"));
                }
                let columns = index.columns().collect::<BTreeSet<_>>();
                if columns.len() != 1 + index.additional_columns.len() {
                    return Err(Anomaly::incorrect("rtdb/invalid-index", "Index columns must be distinct"));
                }
                for name in columns.into_iter().filter(|name| *name != "_id") {
                    validate_column(name)?;
                }
                if self.meta.tables(self.cut.basis).any(|(other, definition)| {
                    (other != table && definition.indexes.contains_key(&index.name))
                        || definition.ranked_indexes.contains_key(&index.name)
                }) {
                    return Err(conflict("rtdb/index-exists", "An index with that name already covers another table"));
                }
                if definition.indexes.get(&index.name).is_some_and(|old| old != index) {
                    return Err(conflict("rtdb/index-exists", "An index with that name already has a different definition"));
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
            Declaration::RankedIndex { name, definition: ranked } => {
                check_search_index_name(name)?;
                let mut ranked = ranked.clone();
                if !(1..=16).contains(&ranked.columns.len())
                    || ranked.columns.iter().collect::<BTreeSet<_>>().len() != ranked.columns.len()
                {
                    return Err(Anomaly::incorrect("rtdb/invalid-index", "A ranked index requires 1 to 16 distinct stored columns"));
                }
                for column in &ranked.columns {
                    validate_column(column)?;
                }
                match &mut ranked.kind {
                    RankedIndexKind::Search { analyzer, .. } => {
                        *analyzer = rtdb_text::Analyzer::require(analyzer)?.name().into();
                    }
                    RankedIndexKind::Spatial { geometry_encoding } => {
                        *geometry_encoding = rtdb_value::spatial_geometry::SpatialGeometryEncoding::parse(geometry_encoding)?.name().into();
                    }
                    RankedIndexKind::Ivf { dimensions, recall_bits } => {
                        let recall = f64::from_bits(*recall_bits);
                        if !(1..=4096).contains(dimensions) || !(recall > 0.0 && recall <= 1.0) {
                            return Err(Anomaly::incorrect("rtdb.vector/definition", "IVF needs dimensions from 1 to 4096 and a recall target in (0, 1]"));
                        }
                    }
                }
                if self.meta.tables(self.cut.basis).any(|(other, definition)| {
                    definition.indexes.contains_key(name) || (other != table && definition.ranked_indexes.contains_key(name))
                }) {
                    return Err(conflict("rtdb/index-exists", "An index with that name already has a different definition"));
                }
                if let Some(prior) = definition.ranked_indexes.get(name) {
                    if prior.definition != ranked {
                        return Err(conflict("rtdb/index-exists", "An index with that name already has a different definition"));
                    }
                    return Ok(());
                }
                definition.ranked_indexes.insert(name.clone(), RankedIndexDeclaration { definition: ranked, position: cut.basis.position() });
            }
            Declaration::Ttl(ttl) => {
                if definition.visibility.is_some() && ttl.is_some() { return Err(labelled_time_error()); }
                if let Some(ttl) = ttl { expiry(cut.system_time, *ttl)?; }
                definition.ttl_micros = *ttl;
            }
            Declaration::Constraint { name, range } => {
                if name.is_empty() {
                    return Err(Anomaly::incorrect("rtdb/invalid-constraint", "A constraint needs a name"));
                }
                if let Some(range) = range {
                    if &range.table != table || !definition.indexes.contains_key(&range.index) {
                        return Err(Anomaly::incorrect("rtdb/invalid-constraint", "Declare the constraint's range index on the same table"));
                    }
                    if definition.grouped_constraints.contains_key(name) {
                        return Err(conflict("rtdb/constraint-exists", "The name belongs to a grouped constraint"));
                    }
                    definition.constraints.insert(name.clone(), range.clone());
                } else {
                    definition.constraints.remove(name);
                    definition.grouped_constraints.remove(name);
                }
            }
            Declaration::GroupedConstraint { name, rule } => {
                if name.is_empty() || rule.prefix_bytes == Some(0) {
                    return Err(Anomaly::incorrect("rtdb/invalid-constraint", "A grouped constraint needs a name and a positive prefix width"));
                }
                validate_column(&rule.column)?;
                for column in rule.equals.keys() { validate_column(column)?; }
                if definition.constraints.contains_key(name) {
                    return Err(conflict("rtdb/constraint-exists", "The name belongs to a range constraint"));
                }
                definition.grouped_constraints.insert(name.clone(), rule.clone());
            }
            Declaration::Drop => definition = BranchTable {
                generation: cut.basis.position(), dropped: true, erasable: definition.erasable,
                visibility: definition.visibility, single_label_per_tx: definition.single_label_per_tx,
                ..BranchTable::default()
            },
            Declaration::Visibility(visibility) => {
                validate_column(&visibility.column)?;
                if definition.ttl_micros.is_some() { return Err(labelled_time_error()); }
                if definition.visibility.as_ref() != Some(visibility) {
                    if definition.visibility.is_some() || !self.entities(table)?.is_empty() {
                        return Err(conflict("rtdb/visibility-declaration", "Declare a stable visibility column before writing the table"));
                    }
                    definition.visibility = Some(visibility.clone());
                }
            }
            Declaration::Erasable => definition.erasable = true,
            Declaration::DropIndex(name) => {
                if definition.constraints.values().any(|range| range.index == *name) {
                    return Err(conflict("rtdb/index-in-use", "A constraint of the table ranges over the index"));
                }
                if definition.indexes.remove(name).is_none() && definition.ranked_indexes.remove(name).is_none() {
                    return Err(Anomaly::new(AnomalyCategory::NotFound, "rtdb/unknown-index", "The table has no index of that name"));
                }
            }
            Declaration::Place(_) => return Err(Anomaly::fault("rtdb/placement-declaration", "A placement is fixed apart from the table's definition")),
            Declaration::SingleLabelPerTx => {
                if definition.visibility.is_none() {
                    return Err(Anomaly::incorrect("rtdb/visibility-declaration", "The table requires a visibility column"));
                }
                definition.single_label_per_tx = true;
                if self.affected_labels.len() > 1 {
                    return Err(Anomaly::incorrect("rtdb/mixed-visibility-labels", "The transaction must use a single visibility label"));
                }
                self.single_label = true;
            }
        }
        self.push_meta(FoldMetaEffect::Define { table: table.clone(), definition: definition.clone() })?;
        self.count_declared_groups(table, previous.as_ref(), &definition)?;
        self.recount_declared_indexes(table, &definition)?;
        self.declared.insert(table.clone());
        Ok(())
    }

    pub(super) fn check_constraints(&self) -> Result<()> {
        let cut = self.terms();
        let constrained = self.meta.tables(self.cut.basis)
            .filter(|(table, definition)| {
                !definition.constraints.is_empty() && (self.declared.contains(*table) || self.touched.contains(*table))
            })
            .map(|(table, definition)| (table.clone(), definition.clone()))
            .collect::<Vec<_>>();
        for (_, definition) in constrained {
            for (name, range) in &definition.constraints {
                if !self.count_at_most(range, cut.system_time)? {
                    return Err(conflict("rtdb/count-constraint", format!("Count constraint {name} failed")));
                }
            }
        }
        self.check_grouped_counts()
    }
}

pub(super) fn erased_custody_group() -> Anomaly {
    Anomaly::new(AnomalyCategory::NotFound, "rtdb/erased-under-view", "The custody group was revoked")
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
        return Err(Anomaly::incorrect("rtdb/empty-valid-time", "A row write needs a nonempty valid interval"));
    }
    Ok(valid)
}

fn validate_table(table: &TableRef) -> Result<()> {
    if crate::transaction_api::submission::is_reserved_write_schema(&table.schema) {
        return Err(Anomaly::new(AnomalyCategory::Forbidden, "rtdb/system-table", "System tables cannot be written by Transact"));
    }
    if table.schema.is_empty() || table.table.is_empty() {
        return Err(Anomaly::incorrect("rtdb/invalid-table", "A table needs a schema and name"));
    }
    Ok(())
}

fn validate_column(name: &str) -> Result<()> {
    if name.is_empty() || matches!(name, "_id" | "_iid" | "_valid_from" | "_valid_to" | "_system_from" | "_system_to"
        | WRITTEN_BASIS_COLUMN | CUSTODY_GROUP_COLUMN | CUSTODY_BINDING_COLUMN | CUSTODY_PAYLOAD_COLUMN)
    {
        return Err(Anomaly::incorrect("rtdb/reserved-field", format!("Invalid document column {name}")));
    }
    Ok(())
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
        return Err(Anomaly::incorrect("rtdb/index-key", format!("Index column {name} requires a binary or text value")));
    }
    Ok(())
}

fn expiry(time: Timestamp, ttl: u64) -> Result<Timestamp> {
    let duration = i64::try_from(ttl).ok().filter(|ttl| *ttl > 0);
    duration.and_then(|ttl| time.0.checked_add(ttl)).map(Timestamp).ok_or_else(|| {
        Anomaly::incorrect("rtdb/invalid-ttl", "TTL must be a positive interval in the timestamp range")
    })
}

fn conflict(code: &str, message: impl Into<String>) -> Anomaly {
    Anomaly::new(AnomalyCategory::Conflict, code, message)
}

fn invalid_label() -> Anomaly {
    Anomaly::incorrect("rtdb/visibility-label", "The declared visibility column requires a nonempty binary label")
}

fn write_scope_error() -> Anomaly {
    Anomaly::new(AnomalyCategory::Forbidden, "rtdb/write-scope", "The row operation is outside the write scope")
}

fn labelled_time_error() -> Anomaly {
    Anomaly::unsupported("rtdb/labelled-time", "Labelled rows require explicit valid time and literal cells")
}

/// A search index's name keys the object paths of its search files.
pub fn check_search_index_name(name: &str) -> Result<()> {
    if name.is_empty() || matches!(name, "." | "..") || name.contains(['/', '\\', '\0', '~']) {
        return Err(Anomaly::incorrect("xtdb/invalid-search-index-name", format!("Invalid search index name: {name}")));
    }
    Ok(())
}
