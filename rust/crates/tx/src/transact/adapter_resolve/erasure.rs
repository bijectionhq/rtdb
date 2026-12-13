//! Reads the versions selected by an issuer or a member resolving a family erase.

use super::*;

/// Every stored version, in every typed table, that carries one of `units` and that no erase already hides, over the
/// rows each table's unit index names for them: the exact versions an erase by unit masks.
pub(super) fn unit_versions(view: &View<'_>, definitions: &BTreeMap<TableName, Defined>, units: &BTreeSet<Vec<u8>>) -> Result<Vec<UnitVersion>> {
    let ranges: Vec<KeyRange> = units.iter().map(|unit| index::unit_entries(unit)).collect();
    carrying_versions(view, definitions, &ranges, |row| !row.units.is_disjoint(units))
}

/// Reads the protected cut's primary history using retained definitions from the typed registry.
/// A retired unit index cannot establish that its table generation held no matching version.
pub async fn retained_hold_versions(
    head: &super::super::HeadState,
    buffers: &std::sync::Arc<rtdb_unit_store::cache::BufferPool>,
    admission: &mut rtdb_fold_persisted::catalog::Admission,
    units: &BTreeSet<Vec<u8>>,
) -> Result<Vec<adapter::FamilyHoldVersion>> {
    use rtdb_fold_persisted::persisted::retained_table_history;
    use rtdb_unit_store::crypt::lineage::hold_fence::fenced;
    use rtdb_value::coord::DatabaseId;

    let registry = cells::definitions();
    let mut definitions = BTreeMap::<_, BTreeMap<_, _>>::new();
    for (_, events) in retained_table_history(head, buffers, &registry, admission, |_| Ok(true)).await? {
        for event in unerased_puts(events) {
            let StoredOperation::Put(stored) = &event.operation else { continue };
            let defined = cells::decode_definition(stored)?;
            let table = defined.def.table.table_ref();
            let branch = head.meta.definition_at_version(&table, event.header().version().transaction_version())
                .filter(|branch| !branch.dropped);
            if let Some(branch) = branch {
                definitions.entry(table).or_default().entry(branch.generation)
                    .or_insert_with(|| (defined, branch.visibility.as_ref().map(|rule| rule.column.clone())));
            }
        }
    }

    let tables: BTreeSet<_> = head.catalog().tables().chain(head.snapshot().table_names()).chain(definitions.keys()).cloned().collect();
    let mut versions = Vec::new();
    for table in tables {
        let Some(name) = TableName::new(&table.schema, &table.table) else { continue };
        if name.is_legal_hold() || rtdb_typed::erase::binding::is_system_table(&name)
            || rtdb_typed::bound::is_bound_table(&name) || rtdb_typed::bound::is_fence_blocks_table(&name)
        {
            continue;
        }
        if head.catalog().retirement(&table).is_some() && definitions.contains_key(&table) {
            return Err(fenced());
        }
        let history = retained_table_history(head, buffers, &table, admission, |stored| {
            Ok(!cells::attached_units(stored, &name)?.is_disjoint(units))
        }).await?;
        for (key, events) in history {
            for event in unerased_puts(events) {
                let StoredOperation::Put(stored) = &event.operation else { continue };
                let version = event.header().version().transaction_version();
                let branch = head.meta.definition_at_version(&table, version)
                    .filter(|branch| !branch.dropped).ok_or_else(fenced)?;
                let (defined, label_column) = definitions.get(&table)
                    .and_then(|generations| generations.get(&branch.generation)).ok_or_else(fenced)?;
                let basis = rtdb_format::event::written_basis(&event).ok_or_else(fenced)?;
                let source = UnitVersion {
                    table: name.clone(),
                    version: VersionAt { system_from: event.system_from, version: version.0, ordinal: event.header().ordinal() },
                    row: cells::row(defined, &key, event.valid_time, stored)?,
                    origin: basis.position(),
                };
                versions.push(adapter::FamilyHoldVersion {
                    database: DatabaseId(basis.database_id()),
                    source,
                    label_column: label_column.clone(),
                    presence: Default::default(),
                });
            }
        }
    }
    Ok(versions)
}

/// Every stored version, in every typed table, that carries a unit whose digest is one of `units` and that no erase
/// already hides: what a fork family member's resolution of a family erase names, holding the units' digests alone.
/// The versions its ancestors' histories hold are hidden already, by the entries of the erases that named them, so
/// only those of its own history are found.
fn digest_versions(view: &View<'_>, definitions: &BTreeMap<TableName, Defined>, units: &BTreeSet<[u8; 32]>) -> Result<Vec<UnitVersion>> {
    let ranges: Vec<KeyRange> = units.iter().map(index::digest_entries).collect();
    carrying_versions(view, definitions, &ranges, |row| row.units.iter().any(|unit| units.contains(&rtdb_value::unit_digest::UnitDigest::of(unit).0)))
}

/// Every stored version, in every typed table, of the rows the `units` index entries in `ranges` name, that `carries`
/// and that no erase already hides.
fn carrying_versions(
    view: &View<'_>, definitions: &BTreeMap<TableName, Defined>, ranges: &[KeyRange], carries: impl Fn(&typed::Row) -> bool,
) -> Result<Vec<UnitVersion>> {
    let carrying = all_read(definitions.values().map(|defined| {
        let def = &defined.def;
        let entries = seeks(view, &Index::Units.of(&def.table), ranges.iter().cloned())?;
        let keys: BTreeSet<Vec<u8>> = entries.into_iter().flatten().filter_map(|(entry, _)| index::unit_row(entry)).collect();
        Ok((defined, keys))
    }))?;
    let read = all_read(carrying.into_iter().map(|(defined, keys)| Ok((defined, points(view, &defined.def.table.table_ref(), keys)?))))?;
    let mut found = Vec::new();
    for (defined, rows) in read {
        let table = defined.def.table.table_ref();
        for (key, events) in rows {
            let id = &key;
            // A version an erase already hides is dropped, and one an erase by unit named reads as its tombstone, so
            // neither is found again; nothing below an erase of the whole entity is found either, whether or not its
            // masks are loaded yet.
            for event in unerased_puts(unmasked(view, &table, events)) {
                let StoredOperation::Put(stored) = &event.operation else { continue };
                let row = cells::row(defined, id, event.valid_time, stored)?;
                if carries(&row) {
                    let version = VersionAt { system_from: event.system_from, version: event.header().version().transaction_version().0, ordinal: event.header().ordinal() };
                    let origin = rtdb_format::event::written_basis(&event).map_or(0, |basis| basis.position());
                    found.push(UnitVersion { table: defined.def.table.clone(), version, row, origin });
                }
            }
        }
    }
    Ok(found)
}

/// A fork family member's resolution of the family erase closing `units`, as lowered operations: an erase of exactly
/// the versions of its own history that carry one of them, row by row, each as a tombstone over its own valid-time
/// slice, and the end of each such row's `units` entries of those units. It closes no unit by marker: the issuer's
/// ledger entry closed them for the whole family, and the member's own entry names them again.
/// A legal hold's pre-copy as the operations of a typed batch (§2.10-H.15.7): each of its `sys.held` copies put with its index
/// entries, at its source row's cell, exactly as the erase's own decision lowers its copies. It closes no unit.
pub(in crate::transact) fn hold_copy_ops(
    view: &View<'_>, commit: &crate::hold_copies::HoldCopyCommit, position: u64, at: Timestamp,
) -> Result<Vec<LoweredOp>> {
    let held = typed::legal_hold_definition().table;
    let writes: Vec<adapter::Write> = commit.copy_rows().into_iter().map(|row| adapter::Write::Put { table: held.clone(), row }).collect();
    let placed = |table: &TableRef| view.head.snapshot().placement(table).placed_by_key_place();
    super::lower(&writes, &BTreeSet::new(), position, at, &placed)
}

pub(in crate::transact) fn resolution_ops(view: &View<'_>, units: &BTreeSet<[u8; 32]>, at: Timestamp) -> Result<Vec<LoweredOp>> {
    let definitions = definitions(view)?;
    let mut rows: BTreeMap<(TableName, Vec<u8>), (BTreeSet<VersionAt>, BTreeSet<Vec<u8>>)> = BTreeMap::new();
    for found in digest_versions(view, &definitions, units)? {
        let (versions, carried) = rows.entry((found.table.clone(), found.row.key())).or_default();
        versions.insert(found.version);
        carried.extend(found.row.units.iter().filter(|unit| units.contains(&rtdb_value::unit_digest::UnitDigest::of(unit).0)).cloned());
    }
    let rows = all_read(rows.into_iter().map(|((table, key), (versions, carried))| {
        let table_ref = table.table_ref();
        let iid = view.reads.entity_iid(&table_ref, &entity_id(&key))?;
        let events = unmasked(view, &table_ref, view.reads.point(&table_ref, iid)?);
        let ended = events.iter()
            .find(|event| matches!(event.operation, StoredOperation::Erase) || event.valid_time.contains(at))
            .filter(|event| versions.contains(&VersionAt { system_from: event.system_from, version: event.header().version().transaction_version().0, ordinal: event.header().ordinal() }))
            .filter(|event| matches!(&event.operation, StoredOperation::Put(_)));
        let mut expired = Vec::new();
        let defined = &definitions[&table];
        if defined.def.expires && let Some(ended) = ended && let Some(event) = expired_put(&key, ended, at)? {
            for projection in rtdb_typed::index_projection::expiry_fold_projections(defined, at.0) {
                let group = expiry_group(defined, projection, at, ended, &event)?;
                expired.push((projection, ExpiredEvent { group, ..event.clone() }));
            }
        }
        Ok((table, key, versions, carried, ended.is_some(), expired))
    }))?;
    let mut ops = Vec::with_capacity(rows.len() * 2);
    let mut folded = BTreeMap::<_, BTreeSet<_>>::new();
    for (table, key, versions, carried, ends_visible, expired) in rows {
        ops.push(LoweredOp::EraseVersions {
            table: table.table_ref(), id: entity_id(&key),
            versions: versions.into_iter().map(|version| EraseMark { time: version.system_from, version: version.version, ordinal: version.ordinal }).collect(),
            permit_digest: None,
            ends_visible,
        });
        let logical_place = rtdb_value::place::split_key(&key).map(|(place, _)| place);
        for (projection, event) in expired {
            let place = logical_place.ok_or_else(invalid_record)?;
            folded.entry((table.clone(), place.to_vec(), projection)).or_default().insert(event);
        }
        let place = logical_place.filter(|_| view.head.snapshot().placement(&table.table_ref()).placed_by_key_place());
        for unit in carried {
            let entry = entity_id(&index::units_key(&unit, &key));
            ops.push(LoweredOp::Row(match &place {
                Some(place) => RowEffect::ErasePlaced {
                    table: Index::Units.of(&table), rows: vec![PlacedEntity { id: entry, locality: entity_id(place) }], permit_digest: None,
                },
                None => RowEffect::Erase { table: Index::Units.of(&table), ids: vec![entry], permit_digest: None },
            }));
        }
    }
    ops.extend(folded.into_iter().map(|((table, place, projection), events)| LoweredOp::FoldExpired { table, place, projection, events }));
    Ok(ops)
}

/// The put versions of one entity's `events`, newest first, above its newest erase marker: an erase of the whole entity
/// erased every version below it, so none of them may be found, re-erased or held again.
pub(super) fn unerased_puts(events: Vec<StoredEvent>) -> impl Iterator<Item = StoredEvent> {
    events.into_iter().take_while(|event| !matches!(event.operation, StoredOperation::Erase))
        .filter(|event| matches!(event.operation, StoredOperation::Put(_)))
}
