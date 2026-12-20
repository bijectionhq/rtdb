//! Lower a typed batch to the ordered writer operations that carry its effects.

use super::*;

/// Writer-internal lowered operation produced by [`lower`] for an adapter submission, in the submission's order.
/// Keeps `EraseVersions` strictly writer-internal: no [`Effects`] branch can carry it.
pub(in crate::transact) enum LoweredOp {
    Catalog(CatalogEffect),
    /// A typed table's row or index storage uses binary keys and its own definition registry.
    TypedStorage {
        table: TableRef, columns: StructFields<LogicalType>,
        /// The dependency domain the typed definition declares, for its row table; its index tables declare none.
        domain: Option<rtdb_value::domain::DomainDecl>,
    },
    Put {
        table: TableRef, id: EntityId, valid: Option<ValidTime>, cells: StructFields<Value>,
        /// The typed write that supplied these cells. Derived postings and registry entries have no typed row.
        source: Option<usize>,
    },
    Row(RowEffect),
    /// Ends one row, named with the locality value that places it, over `valid`. The removal depends on `units`.
    Delete {
        table: TableRef, id: EntityId, locality: Option<EntityId>, valid: Option<ValidTime>, units: BTreeSet<Vec<u8>>,
    },
    EraseVersions {
        table: TableRef,
        id: EntityId,
        versions: Vec<EraseMark>,
        permit_digest: Option<[u8; 32]>,
        /// Whether the row's visible version is among them, so the erase removes the row.
        ends_visible: bool,
    },
    /// The units the selected arm's erases close, each marked in [`erased_units::marker_table`].
    CloseUnits(BTreeSet<Vec<u8>>),
    FoldExpired { table: TableName, place: Vec<u8>, projection: [u8; 32], events: BTreeSet<ExpiredEvent> },
}

/// The units the operations of the selected arm erase, which its batch closes.
pub(in crate::transact) fn closed_units(submit: &adapter::Submit, branch: adapter::Branch) -> Result<BTreeSet<Vec<u8>>> {
    let ops = match branch {
        adapter::Branch::Primary => submit.ops.as_slice(),
        adapter::Branch::Alternative => &submit.alternative.as_ref().ok_or_else(invalid_record)?.on_false,
    };
    Ok(ops.iter().filter_map(|op| match op {
        adapter::Mutation::Erase(erase) => Some(erase.units.iter().cloned()),
        _ => None,
    }).flatten().collect())
}

/// The batch's writes, at `position`, as table operations, in order. A row is stored at its storage key, its place and
/// id together. An erase by unit masks exactly the versions it names ([`LoweredOp::EraseVersions`]), never the whole row. A definition is a registry row, and every definition declares the table and its indexes erasable, its
/// schema redeclaring a dropped table; an evolving definition keeps the table's rows, and only a drop empties it and
/// its indexes. Each put, delete and erase writes its index entries ([`index`]) beside the row. The units `closed` the
/// batch's erases close are marked first ([`LoweredOp::CloseUnits`]), so no put of the batch carries one.
///
/// A table placed by its key's place (SHARD-v2) declares that placement, the one SQL `PLACE BY` declares, for itself and
/// each of its index tables ahead of its storage, and every row and index entry of it is keyed at its place: a put
/// carries the `_place` cell its locality is read from, and a delete or erase names the place as its row's locality value
/// ([`LoweredOp::Delete`], [`RowEffect::ErasePlaced`]). `placed` says which tables the head already places; a table
/// the batch defines placed is placed from its define on. A table that is not placed lowers exactly as before.
pub(in crate::transact) fn lower(
    writes: &[adapter::Write], closed: &BTreeSet<Vec<u8>>, position: u64, commit_time: Timestamp,
    placed: &dyn Fn(&TableRef) -> bool,
) -> Result<Vec<LoweredOp>> {
    use rtdb_value::time::Interval;
    let from_commit = || Interval::new(commit_time, Timestamp::MAX).map(ValidTime::Literal);
    let registry = cells::definitions();
    let mut ops = Vec::with_capacity(writes.len() + 1);
    if !closed.is_empty() {
        ops.push(LoweredOp::CloseUnits(closed.clone()));
    }
    let mut defined_placed: BTreeSet<TableRef> = BTreeSet::new();
    let put = |table: TableRef, id: &[u8], cells: StructFields<Value>, valid, source| LoweredOp::Put {
        table, id: entity_id(id), valid, cells, source,
    };
    // The row `id` of a placed table, named with the locality value that places it: its key's place.
    let located = |id: &[u8], place: &[u8]| PlacedEntity { id: entity_id(id), locality: entity_id(place) };
    let lower_entry = |entry: index::Entry, permit: Option<[u8; 32]>, placed: bool, held: Option<&typed::Row>| {
        Ok::<_, Anomaly>(match entry {
            index::Entry::Put { index, key, row, place } => {
                let mut cells = StructFields::from([(index::ROW_CELL.to_owned(), Value::Binary(row))]);
                if placed { cells.insert(typed::PLACE.to_owned(), Value::Binary(place)); }
                if let Some(held) = held.filter(|_| index::is_held_units(&index)) {
                    for column in ["source_table", "source_place", "source_id"] {
                        if let Some(value) = held.columns.get(column) {
                            cells.insert(column.to_owned(), cells::stored(value)?);
                        }
                    }
                    cells.insert(rtdb_typed::erase::HELD_POSTING_UNITS.to_owned(),
                        Value::list(held.units.iter().map(|unit| Value::Binary(rtdb_value::unit_digest::UnitDigest::of(unit).0.to_vec())).collect()));
                }
                put(index, &key, cells, None, None)
            }
            index::Entry::Erase { index, key, place } if placed => {
                LoweredOp::Row(RowEffect::ErasePlaced { table: index, rows: vec![located(&key, &place)], permit_digest: permit })
            }
            index::Entry::Erase { index, key, .. } =>
                LoweredOp::Row(RowEffect::Erase { table: index, ids: vec![entity_id(&key)], permit_digest: permit }),
            index::Entry::End { index, key, place } if placed => LoweredOp::Row(RowEffect::DeletePlaced {
                table: index, rows: vec![located(&key, &place)], valid: Some(ValidTime::Literal(rtdb_value::time::Interval::ALL)),
            }),
            index::Entry::End { index, key, .. } => LoweredOp::Row(RowEffect::Delete {
                table: index, ids: vec![entity_id(&key)], valid: Some(ValidTime::Literal(rtdb_value::time::Interval::ALL)),
            }),
        })
    };
    for (source, write) in writes.iter().enumerate() {
        match write {
            adapter::Write::Define { def, lineage, visibility, uncovered_fields } => {
                let table = def.table.table_ref();
                // A table is placed by what it declares and never changes it: a define of a table the head places that
                // does not repeat the declaration is refused `rtdb.place/immutable`, as the catalog keeps the class the
                // table was declared with, even across a drop.
                if def.place_by.is_some() || placed(&table) {
                    let class = def.place_by.as_ref().map_or(rtdb_value::id::PlacementClass::Home, |_|
                        rtdb_value::id::PlacementClass::PlaceBy { column: rtdb_value::id::KEY_PLACE_COLUMN.into() });
                    for placed_table in std::iter::once(table.clone()).chain(Index::ALL.map(|kind| kind.of(&def.table))) {
                        ops.push(LoweredOp::Catalog(CatalogEffect::Declare { table: placed_table, change: Declaration::Place(class.clone()) }));
                    }
                }
                if def.place_by.is_some() { defined_placed.insert(table.clone()); }
                let places_entries = def.place_by.is_some() || placed(&table);
                ops.push(LoweredOp::TypedStorage { table: table.clone(), columns: system_schema(), domain: def.domain.clone() });
                if let Some(visibility) = visibility {
                    ops.push(LoweredOp::Catalog(CatalogEffect::Declare {
                        table, change: Declaration::Visibility(visibility.clone()),
                    }));
                }
                for kind in Index::ALL {
                    ops.push(LoweredOp::TypedStorage { table: kind.of(&def.table), columns: index_schema(places_entries), domain: None });
                }
                let id = cells::definition_id(&def.table);
                let stored = cells::encode_definition(&lineage.defined(def.clone(), position, uncovered_fields.clone()))?;
                ops.push(put(registry.clone(), &id, StructFields::from([(cells::DEFINITION_CELL.to_owned(), stored)]), None, None));
            }
            adapter::Write::Drop(table) => {
                ops.push(LoweredOp::Catalog(CatalogEffect::Declare { table: table.table_ref(), change: Declaration::Drop }));
                ops.extend(Index::ALL.map(|kind| LoweredOp::Catalog(CatalogEffect::Declare { table: kind.of(table), change: Declaration::Drop })));
                ops.push(LoweredOp::Row(RowEffect::Delete { table: registry.clone(), ids: vec![entity_id(&cells::definition_id(table))], valid: None }));
            }
            adapter::Write::Put { table, row } => {
                let is_placed = placed(&table.table_ref()) || defined_placed.contains(&table.table_ref());
                let stored = cells::cells(row)?;
                let is_bound = rtdb_typed::bound::is_bound_table(table);
                let valid = if is_bound {
                    // Escrow state starts at the cut ordered by its fence.
                    from_commit()?
                } else {
                    ValidTime::Literal(Interval::from_micros(row.valid.from, row.valid.to.unwrap_or(i64::MAX))?)
                };
                ops.push(put(table.table_ref(), &row.key(), stored, Some(valid), Some(source)));
                // An escrowed bound's rows are read by key alone and declare no index (SHARD-v2 R59): a block lies at its own
                // shard, and no index entry of it lies anywhere else.
                if !is_bound {
                    let held = table.is_legal_hold().then_some(row);
                    index::put_entries(table, row, position)
                        .try_lower(&mut ops, |entry| lower_entry(entry, None, is_placed, held))?;
                }
            }
            adapter::Write::Delete { table, key, valid, units } => {
                let is_placed = placed(&table.table_ref()) || defined_placed.contains(&table.table_ref());
                let valid = match valid {
                    adapter::DeleteValidTime::FromCommit => Some(from_commit()?),
                    adapter::DeleteValidTime::All => Some(ValidTime::Literal(Interval::ALL)),
                    adapter::DeleteValidTime::Interval(valid) =>
                        Some(ValidTime::Literal(Interval::from_micros(valid.from, valid.to.unwrap_or(i64::MAX))?)),
                };
                ops.push(LoweredOp::Delete {
                    table: table.table_ref(), id: entity_id(key),
                    locality: rtdb_value::place::split_key(key).filter(|_| is_placed).map(|(place, _)| entity_id(place)),
                    valid, units: units.clone(),
                });
                // A bound row has no index entry to end (SHARD-v2 R59), as its put writes none.
                if !rtdb_typed::bound::is_bound_table(table)
                    && let Some(entries) = index::removal_entries(table, key, position, false, units)
                {
                    entries.try_lower(&mut ops, |entry| lower_entry(entry, None, is_placed, None))?;
                }
            }
            adapter::Write::Erase { table, key, permit, units, versions, ends_visible } => {
                let is_placed = placed(&table.table_ref()) || defined_placed.contains(&table.table_ref());
                ops.push(LoweredOp::EraseVersions {
                    table: table.table_ref(), id: entity_id(key),
                    versions: versions.iter().map(|version| EraseMark { time: version.system_from, version: version.version, ordinal: version.ordinal }).collect(),
                    permit_digest: Some(*permit),
                    ends_visible: *ends_visible,
                });
                if let Some(entries) = index::removal_entries(table, key, position, true, units) {
                    entries.try_lower(&mut ops, |entry| lower_entry(entry, Some(*permit), is_placed, None))?;
                }
            }
            adapter::Write::SetGlobal { .. } | adapter::Write::InstantSeries(_) => {}
            adapter::Write::EndExpiries { table, key, expiries } => {
                let is_placed = placed(&table.table_ref()) || defined_placed.contains(&table.table_ref());
                for entry in index::expiry_ends(table, key, expiries) {
                    ops.push(lower_entry(entry, None, is_placed, None)?);
                }
            }
            adapter::Write::FoldExpired { table, place, projection, events } => {
                ops.push(LoweredOp::FoldExpired { table: table.clone(), place: place.clone(), projection: *projection, events: events.clone() });
            }
        }
    }
    Ok(ops)
}

/// Lower the escrow maintenance of a refused arm, whose complete effect set is bound by the frame.
pub(super) fn reclaim_effects(writes: &[adapter::Write], cut: Cut) -> Result<Vec<Effect>> {
    if writes.is_empty() {
        return Ok(Vec::new());
    }
    use rtdb_typed::bound::ledger::Mode;
    use rtdb_typed::bound;
    let parents = bound::bounds_table().table;
    let blocks = bound::bound_blocks_table().table;
    let valid = rtdb_value::time::Interval::new(cut.system_time, Timestamp::MAX)?;
    let mut keys = BTreeSet::new();
    let mut accounts = BTreeMap::new();
    for write in writes {
        if let adapter::Write::Put { table, row } = write && *table == parents {
            let key = bound::read_parent_key(row).ok_or_else(invalid_record)?;
            let parent = bound::read_parent(row).ok_or_else(invalid_record)?;
            if row.key() != key.parent_key() || bound::block_bound(row) != Some(key.id())
                || parent.mode != Mode::Exact || !parent.accounts().is_some_and(|accounts| accounts.conserved())
                || accounts.insert(key.id(), parent).is_some()
            {
                return Err(invalid_record());
            }
        }
    }
    let account = |key: &[u8]| {
        let (place, id) = rtdb_value::place::split_key(key)?;
        let owner = u64::from_be_bytes(place.try_into().ok()?);
        u32::try_from(owner).ok()?;
        let id = <[u8; 32]>::try_from(id).ok()?;
        Some((id, owner, accounts.get(&id)?.granted(owner)))
    };
    writes.iter().map(|write| match write {
        adapter::Write::Put { table, row } => {
            let id = row.key();
            if *table != parents {
                let (bound_id, owner, granted) = account(&id).ok_or_else(invalid_record)?;
                let block = bound::read_block(row).ok_or_else(invalid_record)?;
                if *table != blocks || bound::block_bound(row) != Some(bound_id) || bound::block_owner(row) != Some(owner)
                    || block.headroom != 0 || block.lease_until != i64::MIN || block.spent != granted || granted == 0
                {
                    return Err(invalid_record());
                }
            }
            if row.valid != typed::ValidTime::ALWAYS || row.expires.is_some() || !row.units.is_empty()
                || !keys.insert((table.clone(), id.clone()))
            {
                return Err(invalid_record());
            }
            let mut cells = cells::cells(row)?;
            cells.insert("_id".to_owned(), entity_id(&id).as_value());
            cells.insert(SystemColumn::WrittenBasis.name().into(), Value::Binary(cut.basis.to_bytes().to_vec()));
            Ok(Effect::Put { table: table.table_ref(), valid, cells })
        }
        adapter::Write::Delete { table, key, valid: adapter::DeleteValidTime::FromCommit, units } if *table == blocks && units.is_empty()
            && account(key).is_some_and(|(_, _, granted)| granted == 0)
            && keys.insert((table.clone(), key.clone())) =>
        {
            Ok(Effect::Delete { table: table.table_ref(), id: entity_id(key), valid, units: BTreeSet::new() })
        }
        _ => Err(invalid_record()),
    }).collect()
}

/// The system columns every typed table declares, which redeclare a dropped table.
fn system_schema() -> StructFields<LogicalType> {
    StructFields::from([(typed::PLACE.to_owned(), LogicalType::Scalar(rtdb_value::logical::ScalarType::Binary))])
}

/// The columns of an index table's entries: the storage key of the row each names, and, where the table is placed, the
/// place cell the entry's own place is read from, as its rows' are.
fn index_schema(placed: bool) -> StructFields<LogicalType> {
    let mut schema = StructFields::from([(index::ROW_CELL.to_owned(), LogicalType::Scalar(rtdb_value::logical::ScalarType::Binary))]);
    if placed {
        schema.insert(typed::PLACE.to_owned(), LogicalType::Scalar(rtdb_value::logical::ScalarType::Binary));
    }
    schema
}
