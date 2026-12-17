use super::*;

pub async fn rebuild_census(
    head: &crate::HeadState, storage: &Arc<BufferPool>, memory: &Arc<MemoryBudget>,
    cut: Cut, register: rtdb_format::census::CensusRegister,
) -> Result<crate::census::CensusFold> {
    use crate::{census};

    let masks = crate::read::masks(head);
    let head = head.with_lineage_erasures(masks);
    let mut census = census::CensusFold::empty(register);
    census.advance(cut.system_time)?;
    let tables = head.catalog().tables().chain(head.snapshot().table_names()).collect::<BTreeSet<_>>();
    for table in tables {
        if !census::includes(table) || head.catalog().retirement(table).is_some() { continue; }
        let definition = head.meta.definition_at_version(table, cut.basis.version());
        if definition.is_some_and(|definition| definition.dropped) { continue; }
        let generation = definition.map_or(0, |definition| definition.generation);
        let resident = head.make_resident(std::slice::from_ref(table)).await?;
        let reader = Reader::history(&resident, storage, Arc::clone(memory))?;
        let table_id = census::table_id(head.snapshot().lineage_keys(), table);
        let mut spans = vec![(0u128, u128::MAX)];
        while let Some((lower, upper)) = spans.pop() {
            let mut events = Vec::new();
            let mut held = 4096_usize;
            let mut scratch = memory.reserve(held)?;
            let range = (Iid(lower.to_be_bytes()), Iid(upper.to_be_bytes()));
            let visited = reader.visit(table, range, &mut |event| {
                if !matches!(event.operation, StoredOperation::Erase) && (event.system_from > cut.system_time
                    || event.position.is_some_and(|position| u64::try_from(position.transaction.0).is_ok_and(|at| at > cut.basis.position())))
                {
                    return Ok(());
                }
                if matches!(event.operation, StoredOperation::Put(_)) && generation > 0
                    && rtdb_format::event::written_basis(&event).is_none_or(|basis| basis.position() < generation)
                {
                    return Ok(());
                }
                held = held.saturating_add(event_bytes(&event)?);
                grow(&mut scratch, held)?;
                events.push(event);
                Ok(())
            }).await;
            if visited.as_ref().is_err_and(|error| error.is(&Kind::Busy(BusyKind::ResourceExhausted))) && lower < upper {
                let middle = lower + (upper - lower) / 2;
                spans.extend([(middle + 1, upper), (lower, middle)]);
                continue;
            }
            visited?;
            events.sort_unstable_by_key(|event| (event.iid, event.header().precedence()));
            for event in events {
                census.apply_event(table, definition, table_id, cut.system_time, event)?;
            }
        }
    }
    Ok(census)
}

/// Reads the folded row-deadline slots live at `cut`, applying every restore cap and lineage erasure.
pub async fn folded_row_deadlines(
    head: &crate::HeadState, storage: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, cut: Cut,
) -> Result<Armings> {
    let table = row_deadlines_table();
    if !head.catalog().tables().any(|existing| *existing == table) && !head.snapshot().contains_table(&table) {
        return Ok(BTreeMap::new());
    }
    let masks = crate::read::masks(head);
    let head = head.with_lineage_erasures(Arc::clone(&masks));
    let resident = head.make_resident(std::slice::from_ref(&table)).await?;
    let reader = Reader::history(&resident, storage, Arc::clone(memory))?;
    let mut entries = Vec::new();
    let mut spans = vec![(0u128, u128::MAX)];
    while let Some((lower, upper)) = spans.pop() {
        let mut events = Vec::new();
        let mut held = 4096_usize;
        let mut scratch = memory.reserve(held)?;
        let range = (Iid(lower.to_be_bytes()), Iid(upper.to_be_bytes()));
        let visited = reader.visit(&table, range, &mut |event| {
            if !matches!(event.operation, StoredOperation::Erase) && (event.system_from > cut.system_time
                || event.position.is_some_and(|position| u64::try_from(position.transaction.0).is_ok_and(|at| at > cut.basis.position())))
            {
                return Ok(());
            }
            held = held.saturating_add(event_bytes(&event)?);
            grow(&mut scratch, held)?;
            events.push(event);
            Ok(())
        }).await;
        if visited.as_ref().is_err_and(|error| error.is(&Kind::Busy(BusyKind::ResourceExhausted))) && lower < upper {
            let middle = lower + (upper - lower) / 2;
            spans.extend([(middle + 1, upper), (lower, middle)]);
            continue;
        }
        visited?;
        events.sort_unstable_by_key(|event| (event.iid, event.header().precedence()));
        let mut latest_by_iid: BTreeMap<Iid, StoredEvent> = BTreeMap::new();
        for event in events {
            latest_by_iid.insert(event.iid, event);
        }
        for event in latest_by_iid.into_values() {
            if !event.valid_time.contains(cut.system_time) { continue; }
            let StoredOperation::Put(cells) = &event.operation else { continue; };
            let Some(Value::Binary(bytes)) = cells.get(ROW_DEADLINE_VALUE_COLUMN) else { continue; };
            entries.push((SlotWrite::from(event.header()), decode_folded_row_deadline(bytes)?));
        }
    }
    let armed_at: BTreeMap<_, _> = entries.iter().filter_map(|(at, entry)| match entry {
        FoldedRowDeadline::Armed { row, role, .. } => Some(((row.clone(), role.clone()), *at)),
        _ => None,
    }).collect();
    let mut rows = BTreeMap::new();
    let census = head.meta.census_fold();
    for (row, mut slots) in live_folded_slots(entries) {
        if head.catalog().retirement(&row.table).is_some()
            || head.meta.definition_at_version(&row.table, cut.basis.version()).is_some_and(|def| def.dropped)
        {
            continue;
        }
        let id = head.deadline_row_ids(&row)?;
        if cut.basis == head.cut().basis && census.time() == cut.system_time && !census.visible_row(id) { continue; }
        let ledger = masks.boundaries(&row.table).and_then(|rows| rows.get(&id.1));
        slots.retain(|role, _| {
            let Some(at) = armed_at.get(&(row.clone(), role.clone())) else { return true; };
            let (time, version) = at.coordinate();
            let source = rtdb_fold_core::erasure::EraseMark { time, version, ordinal: 0 };
            let erased = match ledger {
                Some(boundaries) => boundaries.iter().any(|boundary| {
                    head.meta.ledger_erase_slot(boundary, source) == Some(rtdb_fold_core::erasure::Slot::Erased)
                }),
                None => masks.table(&row.table).and_then(|erased| erased.mark(id.1))
                    .is_some_and(|erase| erase.covers(time, version, 0)),
            };
            !erased
        });
        if !slots.is_empty() { rows.insert(row, slots); }
    }
    Ok(rows)
}

/// The `rtdb$receipts` rows an in-place restore to `cap` undoes at `head`, ascending and distinct by iid: those with an event
/// above the cap and no put or redaction at or below it, each with the transaction position and system time of its earliest
/// event above the cap, which is its recording and what a redacted row of it would answer (`ReceiptRead::visible`). A receipt
/// recorded in the undone interval is undone whether it was later redacted or erased, since only its identity, position and
/// time are kept, which name no key or body; one recorded at or below the cap survives even when an erase above the cap
/// covered it. A row an earlier restore already undid is capped out of `head` and absent here; the lineage keeps it under
/// that restore's marker. A receipt whose surviving put was physically reclaimed while an event above the cap remains is
/// reported undone: occupied, never fresh.
pub async fn undone_receipts(
    head: &crate::HeadState, storage: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, cap: Cut,
) -> Result<Vec<rtdb_history::lineage::UndoneReceipt>> {
    let table = receipts_table();
    if !head.catalog().tables().any(|existing| *existing == table) && !head.snapshot().contains_table(&table) {
        return Ok(Vec::new());
    }
    let masks = crate::read::masks(head);
    let head = head.with_lineage_erasures(masks);
    let resident = head.make_resident(std::slice::from_ref(&table)).await?;
    let reader = Reader::history(&resident, storage, Arc::clone(memory))?;
    let mut undone = BTreeMap::new();
    let mut held = 4096_usize;
    let mut kept = memory.reserve(held)?;
    let mut spans = vec![(0u128, u128::MAX)];
    while let Some((lower, upper)) = spans.pop() {
        let mut above = BTreeMap::<Iid, (u64, Timestamp)>::new();
        let mut surviving = BTreeSet::new();
        let mut scratch = memory.reserve(4096)?;
        let mut span_bytes = 4096_usize;
        let range = (Iid(lower.to_be_bytes()), Iid(upper.to_be_bytes()));
        let visited = reader.visit(&table, range, &mut |event| {
            let after = event.system_from > cap.system_time
                || event.position.is_some_and(|position| u64::try_from(position.transaction.0).is_ok_and(|at| at > cap.basis.position()));
            let fresh = if after {
                let recorded = (event.header().version().transaction_version().0, event.system_from);
                match above.entry(event.iid) {
                    std::collections::btree_map::Entry::Vacant(slot) => { slot.insert(recorded); true }
                    std::collections::btree_map::Entry::Occupied(mut slot) => {
                        if recorded < *slot.get() { slot.insert(recorded); }
                        false
                    }
                }
            } else if matches!(event.operation, StoredOperation::Put(_) | StoredOperation::Redacted) {
                surviving.insert(event.iid)
            } else {
                false
            };
            if fresh {
                span_bytes = span_bytes.saturating_add(std::mem::size_of::<Iid>() * 2);
                grow(&mut scratch, span_bytes)?;
            }
            Ok(())
        }).await;
        if visited.as_ref().is_err_and(|error| error.is(&Kind::Busy(BusyKind::ResourceExhausted))) && lower < upper {
            let middle = lower + (upper - lower) / 2;
            spans.extend([(middle + 1, upper), (lower, middle)]);
            continue;
        }
        visited?;
        for (iid, (position, system_time)) in above.into_iter().filter(|(iid, _)| !surviving.contains(iid)) {
            held = held.saturating_add(std::mem::size_of::<rtdb_history::lineage::UndoneReceipt>() * 2);
            grow(&mut kept, held)?;
            undone.insert(iid, rtdb_history::lineage::UndoneReceipt { iid, position, system_time: system_time.0 });
        }
    }
    Ok(undone.into_values().collect())
}

/// Rebuilds one table's inherited events at the exact cut.
pub async fn filtered_fork_rows(
    head: &impl ReadBasis, storage: &Arc<BufferPool>, memory: &Arc<MemoryBudget>,
    table: &TableRef, filter: &ForkFilter, position: u64, time: Timestamp,
) -> Result<crate::live::LiveTable> {
    filter.check()?;
    rows_at_cut(head, storage, memory, table, Some(filter), position, time).await
}

/// Rebuilds every event of one table at the exact cut, as [`filtered_fork_rows`] rebuilds a filter's selection: a
/// regional replacement's imported birth image holds its source's whole history at the certified cut.
pub async fn whole_rows_at_cut(
    head: &impl ReadBasis, storage: &Arc<BufferPool>, memory: &Arc<MemoryBudget>,
    table: &TableRef, position: u64, time: Timestamp,
) -> Result<crate::live::LiveTable> {
    rows_at_cut(head, storage, memory, table, None, position, time).await
}

async fn rows_at_cut(
    head: &impl ReadBasis, storage: &Arc<BufferPool>, memory: &Arc<MemoryBudget>,
    table: &TableRef, filter: Option<&ForkFilter>, position: u64, time: Timestamp,
) -> Result<crate::live::LiveTable> {
    use crate::live::{IndexBatch, LiveTable, TableWrite};
    use rtdb_format::trie::TrieConfig;

    let resident = head.make_resident(std::slice::from_ref(table)).await?;
    let reader = Reader::history(&resident, storage, Arc::clone(memory))?;
    let span = EventSelection::Span(Iid::MIN, Iid::MAX);
    let at_cut = |event: &StoredEvent| {
        event.system_from <= time && event.position.is_none_or(|event| u64::try_from(event.transaction.0).is_ok_and(|at| at <= position))
    };
    let mut scratch = memory.reserve(4096)?;
    let mut held = 4096_usize;
    let mut iids = BTreeSet::new();
    let batch_times = *table == batches_table();
    if !batch_times && let Some(filter) = filter {
        use crate::typed_definition::{DEFINITION_CELL, decode_definition, definitions};

        let registry = *table == definitions();
        let columns = [if registry { DEFINITION_CELL } else { "_id" }.to_owned()];
        reader.visit_selected(table, span, Some(&columns), &mut |event| {
            if !at_cut(&event) || iids.contains(&event.iid) { return Ok(()); }
            let StoredOperation::Put(cells) = &event.operation else { return Ok(()) };
            let selected = if registry {
                // A selected typed table needs its own definition to serve and accept rows.
                let defined = decode_definition(cells)?.def.table.table_ref();
                filter.entries().iter().any(|entry| entry.table == defined)
            } else {
                binary_cell(cells.get("_id")).is_some_and(|key| filter.contains(table, key))
            };
            if selected {
                held = held.saturating_add(64);
                grow(&mut scratch, held)?;
                iids.insert(event.iid);
            }
            Ok(())
        }).await?;
        if iids.is_empty() {
            return Ok(LiveTable::new(table.clone(), TrieConfig::default()));
        }
    }

    grow(&mut scratch, held.saturating_add(iids.len().saturating_mul(size_of::<Iid>())))?;
    let iids = iids.into_iter().collect::<Vec<_>>();
    let selected = if batch_times || filter.is_none() { span } else { EventSelection::Selected(&iids) };
    let mut events = Vec::new();
    reader.visit_selected(table, selected, None, &mut |mut event| {
        if at_cut(&event) {
            held = held.saturating_add(event_bytes(&event)?);
            grow(&mut scratch, held)?;
            event.recency = None;
            events.push(event);
        }
        Ok(())
    }).await?;
    newest_first(&mut events);
    events.reverse();
    let mut rows = LiveTable::new(table.clone(), TrieConfig::default());
    for batch in events.chunk_by(|left, right| left.system_from == right.system_from) {
        let columns = IndexBatch::inferred_event_put_types(batch).unwrap_or_default();
        let copied = IndexBatch::copy_events(batch, &columns, memory)?;
        rows = rows.append(&TableWrite::new(columns, Some(copied)), batch[0].system_from)?;
    }
    Ok(rows)
}

/// What one segment's index sections are derived again from (round-27 E1 repair, `dev/architecture/index.md`): every event
/// the file or live segment holds, as every read takes it (under its fork cap and the lineage's erase masks), and each of their rows'
/// whole retained history in the snapshot, newest first, which holds the versions the file's events retract.
pub struct SectionRows {
    pub events: Vec<StoredEvent>,
    pub histories: BTreeMap<Iid, Vec<StoredEvent>>,
    pub(super) _charge: Arc<MemoryReservation>,
}

/// Streams disjoint IID groups of a file and their complete retained histories.
/// A group that cannot be admitted is split without carrying its allocations into the next attempt.
pub fn file_row_groups<'a>(
    snapshot: &'a Snapshot, storage: &'a Arc<BufferPool>, memory: &Arc<MemoryBudget>,
    table: &'a TableRef, trie: &'a CatalogTrie, cancellation: &CancellationToken,
) -> impl futures::Stream<Item = Result<SectionRows>> + use<'a> {
    let mut reader = Reader::whole(snapshot.clone(), storage, Arc::clone(memory));
    reader.cancellation = cancellation.clone();
    let (lo, hi) = trie.iids.map_or((Iid::MIN, Iid::MAX), rtdb_format::IidPrefixRange::bounds);
    let bounds = (u128::from_be_bytes(lo.0), u128::from_be_bytes(hi.0));
    futures::stream::try_unfold((reader, vec![bounds]), move |(reader, mut pending)| async move {
        while let Some((lo, hi)) = pending.pop() {
            if reader.cancellation.is_cancelled() {
                return Err(Anomaly::from_code(crate::errors::QUERY_CANCELLED, "Index section derivation was cancelled"));
            }
            let span = EventSelection::Span(Iid(lo.to_be_bytes()), Iid(hi.to_be_bytes()));
            let rows_budget = if lo == hi {
                Arc::clone(&reader.memory)
            } else {
                reader.memory.scope_with_limit(8 << 20)
            };
            match file_rows(&reader, table, trie, span, &rows_budget).await {
                Ok(rows) if rows.events.is_empty() => {}
                Ok(rows) => return Ok(Some((rows, (reader, pending)))),
                Err(error) if error.is(&Kind::Busy(BusyKind::ResourceExhausted)) && lo < hi => {
                    let mid = lo + (hi - lo) / 2;
                    pending.push((mid + 1, hi));
                    pending.push((lo, mid));
                }
                Err(error) if error.is(&Kind::Busy(BusyKind::ResourceExhausted)) => {
                    return Err(Anomaly::from_code(crate::errors::SECTION_ROW_BUDGET,
                        format!("Index section cannot admit retained history for row {:?} of {table}", Iid(lo.to_be_bytes()))));
                }
                Err(error) => return Err(error),
            }
        }
        Ok(None)
    })
}

pub(super) async fn file_rows(
    reader: &Reader<'_>, table: &TableRef, trie: &CatalogTrie, selection: EventSelection<'_>,
    rows_budget: &Arc<MemoryBudget>,
) -> Result<SectionRows> {
    let mut charge = rows_budget.reserve(4096)?;
    let mut held = 4096_usize;
    let Some(entry) = reader.snapshot.table_entry(table) else {
        return Ok(SectionRows { events: Vec::new(), histories: BTreeMap::new(), _charge: charge });
    };
    let erased = reader.snapshot.lineage_erasures();
    let mut events = Vec::new();
    let mut visible = |event: StoredEvent| {
        let Some(event) = trie.clip_event(event) else { return Ok(()); };
        let Some(event) = masked_stored_event(erased, table, event) else { return Ok(()) };
        held = held.saturating_add(event_bytes(&event)?);
        grow(&mut charge, held)?;
        events.push(event);
        Ok(())
    };
    crate::persisted::page_reader::trie_events_in(
        reader.storage, &reader.memory, &reader.cancellation, &entry.slug, trie, selection, None, &mut visible,
    ).await?;
    section_histories(reader, table, events, charge, held).await
}

/// Reads the events that still reside in memory with the same retained history as a file repair.
pub(crate) async fn live_section_rows(
    snapshot: &Snapshot, storage: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, table: &LiveTable,
) -> Result<SectionRows> {
    let reader = Reader::whole(snapshot.clone(), storage, Arc::clone(memory));
    let mut charge = memory.reserve(4096)?;
    let mut held = 4096_usize;
    let erased = reader.snapshot.lineage_erasures();
    let mut events = Vec::new();
    for row in table.ordered_events()? {
        let Some(event) = masked_stored_event(erased, table.table(), row.source.event()?) else { continue; };
        held = held.saturating_add(event_bytes(&event)?);
        grow(&mut charge, held)?;
        events.push(event);
    }
    section_histories(&reader, table.table(), events, charge, held).await
}

pub(super) async fn section_histories(
    reader: &Reader<'_>, table: &TableRef, events: Vec<StoredEvent>, mut charge: Arc<MemoryReservation>, mut held: usize,
) -> Result<SectionRows> {
    let iids: Vec<Iid> = events.iter().map(|event| event.iid).collect::<BTreeSet<_>>().into_iter().collect();
    let mut histories: BTreeMap<Iid, Vec<StoredEvent>> = BTreeMap::new();
    if !iids.is_empty() {
        let selection = match iids.as_slice() {
            [iid] => EventSelection::Span(*iid, *iid),
            _ => EventSelection::Selected(&iids),
        };
        reader.visit_selected(table, selection, None, &mut |event| {
            held = held.saturating_add(event_bytes(&event)?);
            grow(&mut charge, held)?;
            histories.entry(event.iid).or_default().push(event);
            Ok(())
        }).await?;
    }
    for history in histories.values_mut() { newest_first(history); }
    Ok(SectionRows { events, histories, _charge: charge })
}

/// An inclusive IID span or a sorted list of the identities nominated for a key range.
#[derive(Clone, Copy)]
#[doc(hidden)]
pub enum EventSelection<'a> {
    Span(Iid, Iid),
    Selected(&'a [Iid]),
}

impl EventSelection<'_> {
    pub(crate) fn meets(self, first: Iid, last: Iid) -> bool {
        match self {
            Self::Span(lower, upper) => first <= upper && lower <= last,
            Self::Selected(iids) => iids.get(iids.partition_point(|iid| *iid < first))
                .is_some_and(|iid| *iid <= last),
        }
    }

    pub(super) fn point(self) -> Option<Iid> {
        match self {
            Self::Span(lower, upper) if lower == upper => Some(lower),
            _ => None,
        }
    }
}
