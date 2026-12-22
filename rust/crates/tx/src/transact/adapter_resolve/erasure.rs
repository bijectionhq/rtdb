//! Reads the versions selected by an issuer or a member resolving a family erase.

use super::*;

/// Every stored version, in every typed table, that carries one of `units` and that no erase already hides, over the
/// rows each table's unit index names for them: the exact versions an erase by unit masks.
pub(super) fn unit_versions(view: &View<'_>, definitions: &BTreeMap<TableName, Defined>, units: &BTreeSet<Vec<u8>>) -> Result<Vec<UnitVersion>> {
    let ranges: Vec<KeyRange> = units.iter().map(|unit| index::unit_entries(unit)).collect();
    carrying_versions(view, definitions, &ranges, |carried| !carried.is_disjoint(units))
}

/// Reads the protected cut's primary history using retained definitions from the typed registry.
/// A retired unit index cannot establish that its table generation held no matching version.
pub async fn retained_hold_versions(
    head: &super::super::HeadState,
    buffers: &std::sync::Arc<rtdb_unit_store::cache::BufferPool>,
    admission: &mut rtdb_catalog::Admission,
    units: &BTreeSet<Vec<u8>>,
) -> Result<Vec<adapter::FamilyHoldVersion>> {
    use rtdb_fold_persisted::persisted::retained_table_history;
    use rtdb_lineage::lineage::hold_fence::fenced;
    use rtdb_value::coord::DatabaseId;

    let registry = cells::definitions();
    let mut definitions = BTreeMap::<_, BTreeMap<_, _>>::new();
    let registered = retained_table_history(head, buffers, &registry, admission, |event| {
        let version = event.header().version().transaction_version();
        let definition = cells::decode_definition_bytes(cells::event_binary(event, cells::DEFINITION_CELL));
        Ok(Some((version, definition)))
    }).await?;
    for (version, defined) in registered {
        let defined = defined?;
        let table = defined.def.table.table_ref();
        let branch = head.meta.definition_at_version(&table, version).filter(|branch| !branch.dropped);
        if let Some(branch) = branch {
            definitions.entry(table).or_default().entry(branch.generation)
                .or_insert_with(|| (defined, branch.visibility.as_ref().map(|rule| rule.column.clone())));
        }
    }

    let tables: BTreeSet<_> = head.catalog().tables().chain(head.snapshot().table_names()).chain(definitions.keys()).cloned().collect();
    let mut versions = Vec::new();
    for table in tables {
        let Some(name) = TableName::new(&table.schema, &table.table) else { continue };
        if name.is_legal_hold() || rtdb_typed::erase::binding::is_system_table(&name)
            || rtdb_typed::bound::is_bound_table(&name)
        {
            continue;
        }
        if head.catalog().retirement(&table).is_some() && definitions.contains_key(&table) {
            return Err(fenced());
        }
        let found = retained_table_history(head, buffers, &table, admission, |event| {
            let mut attached = false;
            for unit in cells::event_units(event, &name)? {
                attached |= units.contains(unit?);
            }
            if !attached { return Ok(None); }
            let project = || {
                let header = event.header();
                let version = header.version().transaction_version();
                let branch = head.meta.definition_at_version(&table, version)
                    .filter(|branch| !branch.dropped).ok_or_else(fenced)?;
                let (defined, label_column) = definitions.get(&table)
                    .and_then(|generations| generations.get(&branch.generation)).ok_or_else(fenced)?;
                let basis = cells::event_written_basis(event).ok_or_else(fenced)?;
                let key = cells::event_binary(event, typed::ID).ok_or_else(fenced)?;
                let row = cells::event_row(defined, event, key)?;
                let source = UnitVersion {
                    table: name.clone(),
                    key: key.to_vec(),
                    units: row.units.clone(),
                    version: VersionAt { system_from: header.system_from, version: version.0, ordinal: header.ordinal() },
                    row: Some(row),
                    origin: basis.position(),
                };
                Ok(adapter::FamilyHoldVersion {
                    database: DatabaseId(basis.database_id()),
                    source,
                    label_column: label_column.clone(),
                    presence: Default::default(),
                })
            };
            Ok(Some(project()))
        }).await?;
        versions.extend(found.into_iter().collect::<Result<Vec<_>>>()?);
    }
    // The fence visits the issuer too. A native sample has no primary
    // history or unit posting and must never lower to Write::Erase.
    let masks = head.snapshot().lineage_erasures();
    for (version, key, ordinal, sample) in head.meta.instant_series()
        .retained_samples(units, |unit| masks.closes(&unit.0), admission)?
    {
        let table = TableName::new(&key.table.schema, &key.table.table).ok_or_else(fenced)?;
        let branch = head.meta.definition_at_version(&key.table, version)
            .filter(|branch| !branch.dropped).ok_or_else(fenced)?;
        let label = branch.visibility.as_ref().map(|rule| rule.column.clone());
        // Ancestors are nearest first. Stop at the first fork that
        // excludes this version, including a rewind below an older fork.
        let writer = head.meta.ancestors().iter().take_while(|ancestor| version.0 <= ancestor.forked_at)
            .last().map_or_else(|| head.meta.head().basis.database_id(), |ancestor| ancestor.database_id);
        let held = sample.hold_version(&table, &key.place, &key.series_id, version.0, ordinal, DatabaseId(writer), label)
            .ok_or_else(fenced)?;
        versions.push(held);
    }
    Ok(versions)
}

/// Every stored version, in every typed table, that carries a unit whose digest is one of `units` and that no erase
/// already hides: what a fork family member's resolution of a family erase names, holding the units' digests alone.
/// The versions its ancestors' histories hold are hidden already, by the entries of the erases that named them, so
/// only those of its own history are found. An ancestor's erase of the same row and unit hides no posting of the member's
/// own here ([`rtdb_fold_core::erasure::LineageErasures::for_family_resolution_reads`]).
fn digest_versions(view: &View<'_>, definitions: &BTreeMap<TableName, Defined>, units: &BTreeSet<[u8; 32]>) -> Result<Vec<UnitVersion>> {
    let ranges: Vec<KeyRange> = units.iter().map(index::digest_entries).collect();
    carrying_versions(view, definitions, &ranges, |carried| carried.iter().any(|unit| units.contains(&rtdb_value::unit_digest::UnitDigest::of(unit).0)))
}

/// Every stored version, in every typed table, of the rows the `units` index entries in `ranges` name, that `carries`
/// and that no erase already hides.
fn carrying_versions(
    view: &View<'_>, definitions: &BTreeMap<TableName, Defined>, ranges: &[KeyRange], carries: impl Fn(&BTreeSet<Vec<u8>>) -> bool,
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
            for event in unerased_carriers(unmasked(view, &table, events)) {
                let (units, row) = match &event.operation {
                    StoredOperation::Put(stored) => {
                        let row = cells::row(defined, id, event.valid_time, stored)?;
                        (row.units.clone(), Some(row))
                    }
                    StoredOperation::Delete(units) => (units.iter().map(<[u8]>::to_vec).collect(), None),
                    StoredOperation::Erase | StoredOperation::Redacted => continue,
                };
                if carries(&units) {
                    let version = VersionAt { system_from: event.system_from, version: event.header().version().transaction_version().0, ordinal: event.header().ordinal() };
                    let origin = match &row {
                        Some(_) => rtdb_format::event::written_basis(&event).map_or(0, |basis| basis.position()),
                        None => version.version,
                    };
                    found.push(UnitVersion { table: defined.def.table.clone(), key: key.clone(), version, units, row, origin });
                }
            }
        }
    }
    Ok(found)
}

/// The bound rows a resolution has read, at its erase time.
struct BoundRows {
    rows: BTreeMap<(TableName, Vec<u8>), Vec<typed::Row>>,
    at: Timestamp,
}

impl rtdb_typed::judge::StoredRows for BoundRows {
    fn versions(&self, table: &TableName, key: &[u8]) -> std::result::Result<Cow<'_, [typed::Row]>, Refusal> {
        self.rows.get(&(table.clone(), key.to_vec())).map(|rows| Cow::Borrowed(rows.as_slice())).ok_or(Refusal::EvidenceUnavailable)
    }

    fn time(&self) -> i64 { self.at.0 }
}

/// Settles the bounds of the rows a resolution ends, as the commit judge settles an erase by unit.
fn settle_ended(
    view: &View<'_>, definitions: &BTreeMap<TableName, Defined>, ended: &[(TableName, typed::Row)], at: Timestamp,
) -> Result<Vec<adapter::Write>> {
    let mut stored = BoundRows { rows: BTreeMap::new(), at };
    loop {
        match rtdb_typed::judge::settle_erased(&stored, ended.iter().map(|(table, row)| (&definitions[table], row))) {
            Ok(writes) => return Ok(writes),
            Err(Refusal::BoundUnread { keys }) => super::predecessor::read_bound_rows(view, definitions, keys, &mut stored.rows)?,
            Err(_) => return Err(invalid_record()),
        }
    }
}

/// The operations of a member's resolution at `cut`: the erase of each version of its own history carrying one of `units`, the
/// expiry carries of the rows that ends, and the ledger rows of the bounds that charged them.
pub(in crate::transact) fn resolution_ops(view: &View<'_>, units: &BTreeSet<[u8; 32]>, cut: Cut) -> Result<Vec<LoweredOp>> {
    let at = cut.system_time;
    let definitions = definitions(view)?;
    let mut rows: BTreeMap<(TableName, Vec<u8>), (BTreeSet<VersionAt>, BTreeSet<Vec<u8>>)> = BTreeMap::new();
    for found in digest_versions(view, &definitions, units)? {
        let (versions, carried) = rows.entry((found.table.clone(), found.key.clone())).or_default();
        versions.insert(found.version);
        carried.extend(found.units.iter().filter(|unit| units.contains(&rtdb_value::unit_digest::UnitDigest::of(unit).0)).cloned());
    }
    let rows = all_read(rows.into_iter().map(|((table, key), (versions, carried))| {
        let table_ref = table.table_ref();
        let iid = view.reads.entity_iid(&table_ref, &entity_id(&key))?;
        let events = unmasked(view, &table_ref, view.reads.point(&table_ref, iid)?);
        let ended = rtdb_fold_persisted::persisted::selected_event(&events, at, None)
            .filter(|event| versions.contains(&VersionAt { system_from: event.system_from, version: event.header().version().transaction_version().0, ordinal: event.header().ordinal() }))
            .filter(|event| matches!(&event.operation, StoredOperation::Put(_)));
        let mut expired = Vec::new();
        let defined = &definitions[&table];
        // A timeline is charged for every slice of the erased versions that is still visible, whatever instant it holds at.
        let slices: Option<Vec<typed::Row>> = if defined.def.valid_time()
            && (rtdb_typed::bound::bounded(&defined.def).next().is_some() || defined.staged.iter().any(|stage| stage.seed.is_some()))
        {
            Some(cells::visible_versions(defined, &key, events.iter().map(Cow::as_ref), |_| true)?.into_iter()
                .filter(|(event, _)| versions.contains(&VersionAt { system_from: event.system_from, version: event.header().version().transaction_version().0, ordinal: event.header().ordinal() }))
                .map(|(_, row)| row).collect())
        } else {
            None
        };
        let row = match ended.map(|event| (event, &event.operation)) {
            Some((event, StoredOperation::Put(stored))) => Some(cells::row(defined, &key, event.valid_time, stored)?),
            _ => None,
        };
        if defined.def.expires && let Some(ended) = ended && let Some(event) = expired_put(&key, ended, at)? {
            for projection in rtdb_typed::index_projection::expiry_fold_projections(defined, at.0) {
                let group = expiry_group(defined, projection, at, ended, &event)?;
                expired.push((projection, ExpiredEvent { group, ..event.clone() }));
            }
        }
        let ends_visible = row.is_some();
        let erased = slices.unwrap_or_else(|| row.into_iter().collect());
        Ok((table, key, versions, carried, ends_visible, erased, expired))
    }))?;
    let mut ops = Vec::with_capacity(rows.len() * 2);
    let mut folded = BTreeMap::<_, BTreeSet<_>>::new();
    let mut ended = Vec::new();
    for (table, key, versions, carried, ends_visible, erased, expired) in rows {
        ops.push(LoweredOp::EraseVersions {
            table: table.table_ref(), id: entity_id(&key),
            versions: versions.into_iter().map(|version| EraseMark { time: version.system_from, version: version.version, ordinal: version.ordinal }).collect(),
            permit_digest: None,
            ends_visible,
        });
        ended.extend(erased.into_iter().map(|row| (table.clone(), row)));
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
    let settled = settle_ended(view, &definitions, &ended, at)?;
    let placed = |table: &TableRef| view.head.snapshot().placement(table).placed_by_key_place();
    ops.extend(super::lowering::lower(&settled, &BTreeSet::new(), cut.basis.position(), at, &placed)?);
    Ok(ops)
}

/// The versions of one entity's `events` that can carry a unit, newest first, above its newest erase marker: an erase of
/// the whole entity erased every version below it, so none of them may be found, re-erased or held again.
pub(super) fn unerased_carriers<E: std::borrow::Borrow<StoredEvent>>(events: Vec<E>) -> impl Iterator<Item = E> {
    events.into_iter().take_while(|event| !matches!(event.borrow().operation, StoredOperation::Erase))
        .filter(|event| matches!(event.borrow().operation, StoredOperation::Put(_) | StoredOperation::Delete(_)))
}
