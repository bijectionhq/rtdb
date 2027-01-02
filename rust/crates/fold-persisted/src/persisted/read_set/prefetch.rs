use super::*;

#[path = "prefetch_w50_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod prefetch_w50_step;


/// Fetches `keys` at a fresh cut or into an earlier round at its own
/// cut. Charge the receipt slots and every retained event to `admission`.
/// A read set the admission cannot grow to hold refuses before any effect: `Overloaded{UnpublishedBytes}` under a batch's admission, and as its budget does under a read's.
/// Without an explicit valid-time bound, `Point`, `Range` and `Seek` keys read complete history (including aged
/// historical runs), as do `Carriers`, `Shown` and `Keys` without holding it, a `Believed` or `Since` key reads back to the version that settles its row, while `Count` and `Receipt` keys use their own valid time; use [`prefetch_from`] when the caller
/// knows a tighter valid-time lower bound that soundly excludes aged runs.
/// A table the keys name whose files `head`'s view does not read yet is made resident for this read alone, so a head
/// installed from a root reads only the tables its reads name.
pub async fn prefetch(
    head: &impl ReadBasis, storage: &Arc<BufferPool>, keys: &BTreeSet<ReadKey>, basis: impl Into<ReadSet>, admission: &mut Admission,
) -> Result<ReadSet> {
    let set: ReadSet = basis.into();
    let history = keys.iter().any(|key| match key {
        ReadKey::Point { .. } | ReadKey::Believed { .. } | ReadKey::Since { .. } | ReadKey::Carriers(_)
        | ReadKey::Shown(_) | ReadKey::Keys { .. } | ReadKey::Range { .. } | ReadKey::Seek { .. } => true,
        ReadKey::Count { .. } | ReadKey::Receipt { .. } | ReadKey::BatchTime { .. } | ReadKey::Coverage { .. } => false,
    });
    let valid_from = Timestamp(prefetch_step::history_from(history, set.cut.system_time.0));
    prefetch_from(head, storage, keys, set, valid_from, admission).await
}

/// Synchronous live-only fast path of [`prefetch`] for embedded / unflushed databases.
/// Returns `Ok(Ok(read_set))` when every requested key can be answered directly from
/// live segments and the definitions range cache without constructing an async future,
/// or `Ok(Err(basis))` leaving `basis` untouched so the caller falls back to [`prefetch`].
pub fn try_prefetch_live(
    head: &impl ReadBasis, storage: &Arc<BufferPool>, keys: &BTreeSet<ReadKey>, basis: ReadSet, admission: &mut Admission,
) -> Result<std::result::Result<ReadSet, ReadSet>> {
    let history = keys.iter().any(|key| match key {
        ReadKey::Point { .. } | ReadKey::Believed { .. } | ReadKey::Since { .. } | ReadKey::Carriers(_)
        | ReadKey::Shown(_) | ReadKey::Keys { .. } | ReadKey::Range { .. } | ReadKey::Seek { .. } => true,
        ReadKey::Count { .. } | ReadKey::Receipt { .. } | ReadKey::BatchTime { .. } | ReadKey::Coverage { .. } => false,
    });
    let valid_from = Timestamp(prefetch_step::history_from(history, basis.cut.system_time.0));
    try_prefetch_live_from(head, storage, keys, basis, valid_from, admission)
}

/// Synchronous live-only fast path of [`prefetch_from`].
pub fn try_prefetch_live_from(
    head: &impl ReadBasis, storage: &Arc<BufferPool>, keys: &BTreeSet<ReadKey>, basis: ReadSet, valid_from: Timestamp, admission: &mut Admission,
) -> Result<std::result::Result<ReadSet, ReadSet>> {
    let at = basis.cut;
    if prefetch_step::checks_undone(at == head.cut(), at.basis.position()).is_some() {
        return Ok(Err(basis));
    }
    if !head.unresident(keys.iter().map(ReadKey::table_ref)).is_empty() {
        return Ok(Err(basis));
    }
    let valid_from = count_horizon(keys, valid_from);
    let memory = Arc::clone(admission.reservation_mut().budget());
    let reader = Reader::new(head, storage, at, memory)?.from_valid(valid_from);
    let defs_table = crate::typed_definition::definitions();
    let receipts_table = time_map::receipts_table_ref();
    let batches_table = time_map::batches_table_ref();
    let has_persisted = |table: &TableRef| -> Result<bool> {
        Ok(!reader.snapshot.trie_entries(table)?.is_empty() || reader.snapshot.cold_archive(table).is_some())
    };
    let mut cached_defs: Option<(Arc<RangeEntries>, usize)> = None;
    let mut live_whole_defs = false;
    for key in keys {
        match key {
            ReadKey::Point { table, .. } | ReadKey::Believed { table, .. } | ReadKey::Since { table, .. } => {
                if has_persisted(table)? {
                    return Ok(Err(basis));
                }
            }
            ReadKey::Keys { table, lo, hi } => {
                if has_persisted(table)? {
                    return Ok(Err(basis));
                }
                for segment in reader.snapshot.iter_segments(table) {
                    if !segment.has_binary_keys() || segment.binary_ids(lo, hi).next().is_some() {
                        return Ok(Err(basis));
                    }
                }
            }
            ReadKey::BatchTime { pos } => {
                if has_persisted(batches_table)? {
                    let through = prefetch_step::within_cut(*pos, at.basis.position());
                    let in_memory = reader.snapshot.staged_batch(through).is_some()
                        || head.snapshot().live().flushed().is_none();
                    if !in_memory {
                        return Ok(Err(basis));
                    }
                }
            }
            ReadKey::Receipt { .. } => {
                if has_persisted(receipts_table)? {
                    return Ok(Err(basis));
                }
            }
            ReadKey::Coverage { .. } => {}
            ReadKey::Range { table, lo, hi }
                if lo.is_empty()
                    && hi.is_empty()
                    && *table == defs_table
                    && reader.at_head
                    && reader.cold_window.is_none()
                    && reader.shown_from == 0
                    && valid_from == Timestamp::MIN
                    && reader.snapshot.cold_archive(table).is_none() =>
            {
                if cached_defs.is_none() && !live_whole_defs {
                    if let Some(hit) = lookup_cached_definitions_range(reader.storage, &reader.snapshot, reader.cut, table) {
                        cached_defs = Some(hit);
                    } else if !has_persisted(table)? && reader.snapshot.lineage_erasures().is_empty() {
                        live_whole_defs = true;
                    } else {
                        return Ok(Err(basis));
                    }
                }
            }
            _ => return Ok(Err(basis)),
        }
    }
    let has_keys = !keys.is_empty();
    let charge = Charge { admission, bytes: 0 };
    let mut round = Prefetch { head, reader, valid_from, set: basis, charge };
    let mut iter = keys.iter().peekable();
    while let Some(key) = iter.next() {
        match key {
            ReadKey::Point { table, iid } => {
                let (reader, set, charge) = (&round.reader, &mut round.set, &mut round.charge);
                let single = [*iid];
                let mut many = Vec::new();
                while let Some(ReadKey::Point { table: next, iid: next_iid }) = iter.peek().copied() {
                    if next != table { break; }
                    if many.is_empty() { many.push(*iid); }
                    many.push(*next_iid);
                    iter.next();
                }
                let iids: &[Iid] = if many.is_empty() { &single } else { &many };
                let histories = reader.point_histories_live(table, iids, &mut set.aside, &mut |event| charge.event(event))?;
                let slot = match set.points.get_mut(table) {
                    Some(rows) => rows,
                    None => set.points.entry(table.clone()).or_default(),
                };
                for (&iid, events) in iids.iter().zip(histories) {
                    slot.insert(iid, events);
                }
            }
            ReadKey::Believed { table, iid, from } => {
                let (reader, set, charge) = (&round.reader, &mut round.set, &mut round.charge);
                let single = [(*iid, *from)];
                let mut many = Vec::new();
                while let Some(ReadKey::Believed { table: next, iid: next_iid, from: next_from }) = iter.peek().copied() {
                    if next != table { break; }
                    let last_iid = many.last().map_or(*iid, |(last, _)| *last);
                    if prefetch_step::asked(Some(last_iid == *next_iid)) {
                        if many.is_empty() { many.push((*iid, *from)); }
                        many.push((*next_iid, *next_from));
                    }
                    iter.next();
                }
                let rows: &[(Iid, Timestamp)] = if many.is_empty() { &single } else { &many };
                let histories = reader.standing_histories_live(table, rows, &mut |event| charge.event(event))?;
                let slot = match set.believed.get_mut(table) {
                    Some(existing) => existing,
                    None => set.believed.entry(table.clone()).or_default(),
                };
                for (&(iid, from), (events, aside)) in rows.iter().zip(histories) {
                    for (header, columns) in aside { set.aside.note(table, iid, &header, columns); }
                    let read = Standing { from, events };
                    if read_set_step::replaces(slot.get(&iid).map(|held| held.from.0), read.from.0) {
                        slot.insert(iid, read);
                    }
                }
            }
            ReadKey::Receipt { anchor, namespace, key } => {
                let (reader, set, charge) = (&round.reader, &mut round.set, &mut round.charge);
                let at = reader.cut;
                charge.hold(slot::retained_bytes::<rtdb_storage_encoding::id::Place, ReceiptRead>(key))?;
                let table = receipts_table;
                let iid = reader.snapshot.lineage_keys().row_iid_at(table, *anchor, &anchored_receipt_id(*anchor, *namespace, key));
                let prepaid = reader.memory.is_prepaid().then_some(&reader.memory);
                let mut any = false;
                for segment in reader.snapshot.iter_segments(table) {
                    let (rows, range) = segment.iid_rows(iid, prepaid)?;
                    if rows.is_some() && !range.is_empty() {
                        any = true;
                        break;
                    }
                }
                let events = if !any {
                    Vec::new()
                } else {
                    reader.events_live(table, (iid, iid), &mut |event| charge.event(event))?
                };
                slot::store(&mut set.receipts, *anchor, *namespace, key, ReceiptRead { iid, events, at: at.system_time });
            }
            ReadKey::Range { table, .. } => {
                let entries = if let Some((entries, charged_bytes)) = cached_defs.as_ref() {
                    round.charge.hold(*charged_bytes)?;
                    Arc::clone(entries)
                } else {
                    let (reader, charge) = (&round.reader, &mut round.charge);
                    let before = charge.bytes;
                    let entries = Arc::new(reader.whole_range_live(table, &mut |event| charge.event(event))?);
                    let charged_bytes = charge.bytes.saturating_sub(before);
                    store_cached_definitions_range(
                        reader.storage, &reader.snapshot, reader.cut, table, Arc::clone(&entries), charged_bytes,
                    );
                    cached_defs = Some((Arc::clone(&entries), charged_bytes));
                    entries
                };
                let slot = match round.set.ranges.get_mut(table) {
                    Some(existing) => existing,
                    None => round.set.ranges.entry(table.clone()).or_default(),
                };
                slot.insert(SpanKey(Vec::new(), Vec::new()), entries);
            }
            ReadKey::Since { table, iid, since } => {
                let (reader, set, charge) = (&round.reader, &mut round.set, &mut round.charge);
                let single = [(*iid, *since)];
                let mut rows_many = Vec::new();
                let mut later = Vec::new();
                while let Some(ReadKey::Since { table: next, iid: next_iid, since: next_since }) = iter.peek().copied() {
                    if next != table { break; }
                    let last_iid = rows_many.last().map_or(*iid, |(last, _)| *last);
                    let fresh = prefetch_step::asked(Some(last_iid == *next_iid));
                    let len = if rows_many.is_empty() { 1 } else { rows_many.len() };
                    match prefetch_w50_step::reuse_row(fresh, len) {
                        Some(row) => later.push((row, *next_since)),
                        None => {
                            if rows_many.is_empty() { rows_many.push((*iid, *since)); }
                            rows_many.push((*next_iid, *next_since));
                        }
                    }
                    iter.next();
                }
                let asked: &[(Iid, u64)] = if rows_many.is_empty() { &single } else { &rows_many };
                let histories = reader.histories_since_live(table, asked, &mut |event| charge.event(event))?;
                let slot = match set.since.get_mut(table) {
                    Some(existing) => existing,
                    None => set.since.entry(table.clone()).or_default(),
                };
                for (row, later_since) in later {
                    let ((row_iid, _), events) = (numbered(asked, row, miss)?, numbered(&histories, row, miss)?);
                    let events = visible::changed_since(events, later_since);
                    for event in events { charge.event(event)?; }
                    slot.insert((*row_iid, later_since), events.to_vec());
                }
                for (&(row_iid, row_since), events) in asked.iter().zip(histories) {
                    slot.insert((row_iid, row_since), events);
                }
            }
            ReadKey::Keys { table, lo, hi } => {
                let slot = match round.set.keys.get_mut(table) {
                    Some(existing) => existing,
                    None => round.set.keys.entry(table.clone()).or_default(),
                };
                slot.insert(SpanKey(lo.to_vec(), hi.to_vec()), Vec::new());
                while let Some(ReadKey::Keys { table: next, lo: next_lo, hi: next_hi }) = iter.peek().copied() {
                    if next != table { break; }
                    slot.insert(SpanKey(next_lo.to_vec(), next_hi.to_vec()), Vec::new());
                    iter.next();
                }
            }
            ReadKey::BatchTime { pos } => {
                let (reader, set, charge) = (&round.reader, &mut round.set, &mut round.charge);
                let Some(time) = reader.batch_time_live(head, *pos, &mut |event| charge.event(event))? else {
                    return Ok(Err(round.set));
                };
                set.batch_times.insert(*pos, time);
            }
            ReadKey::Coverage { table, identity, generation } => {
                round.fetch_coverage(table, *identity, *generation)?;
            }
            _ => unreachable!("pre-checked live-only ReadKey"),
        }
    }
    let Prefetch { mut set, charge, .. } = round;
    set.account.absorb(Account::fetched(has_keys, valid_from, at.system_time, charge.bytes));
    Ok(Ok(set))
}

fn count_horizon(keys: &BTreeSet<ReadKey>, valid_from: Timestamp) -> Timestamp {
    keys.iter().filter_map(|key| match key {
        ReadKey::Count { range, .. } => range.valid_at(),
        _ => None,
    }).fold(valid_from, |held, asked| Timestamp(prefetch_step::earlier(held.0, asked.0)))
}

/// A repair owns its previous rounds, so only a completed round can
/// return the combined reads. Read the live index, L0, current files and
/// every run whose recency passes the earliest of the cut's system time,
/// `valid_from` and any `valid_at` named by a `Count` key.
pub async fn prefetch_from(
    head: &impl ReadBasis, storage: &Arc<BufferPool>, keys: &BTreeSet<ReadKey>, basis: impl Into<ReadSet>, valid_from: Timestamp, admission: &mut Admission,
) -> Result<ReadSet> {
    let set: ReadSet = basis.into();
    let at = set.cut;
    if let Some(position) = prefetch_step::checks_undone(at == head.cut(), at.basis.position()) {
        head.check_not_undone(position)?;
    }
    let missing = head.unresident(keys.iter().map(ReadKey::table_ref));
    let resident;
    let head = if prefetch_step::is_resident(missing.len()) { head } else {
        let named: BTreeSet<TableRef> = keys.iter().map(ReadKey::table).collect();
        let needed: Vec<_> = named.into_iter().collect();
        resident = Box::pin(head.make_resident(&needed)).await?;
        &resident
    };
    let memory = Arc::clone(admission.reservation_mut().budget());
    let valid_from = count_horizon(keys, valid_from);
    // This reader hides no row of an earlier table of a name, so it takes no `showing_from`. An erase by unit finds its rows
    // through `Keys` and `Carriers`: the postings and the versions from before a drop stay stored, and an earlier instant
    // still shows them. If either read began at the table's generation, the erase would leave them and still commit.
    let reader = Reader::new(head, storage, at, memory)?.from_valid(valid_from);
    let has_keys = !keys.is_empty();
    let charge = Charge { admission, bytes: 0 };
    let mut round = Prefetch { head, reader, valid_from, set, charge };
    let mut keys = keys.iter().peekable();
    while let Some(key) = keys.next() {
        round.fetch(key, &mut keys).await?;
    }
    let Prefetch { mut set, charge, .. } = round;
    set.account.absorb(Account::fetched(has_keys, valid_from, at.system_time, charge.bytes));
    Ok(set)
}

type Pending<'a> = std::iter::Peekable<std::collections::btree_set::Iter<'a, ReadKey>>;

/// One round owns the partial answers and their admission until all keys have succeeded.
struct Prefetch<'a, 'b, B> {
    head: &'a B,
    reader: Reader<'a>,
    valid_from: Timestamp,
    set: ReadSet,
    charge: Charge<'b>,
}

impl<B: ReadBasis> Prefetch<'_, '_, B> {
    async fn fetch<'k>(&mut self, key: &'k ReadKey, keys: &mut Pending<'k>) -> Result<()> {
        match key {
            ReadKey::Point { table, iid } | ReadKey::Believed { table, iid, .. } | ReadKey::Since { table, iid, .. } =>
                self.fetch_row(key, keys, table, *iid).await,
            ReadKey::Keys { table, lo, hi } | ReadKey::Range { table, lo, hi } | ReadKey::Seek { table, lo, hi } =>
                self.fetch_bounds(key, keys, table, lo, hi).await,
            ReadKey::Carriers(read) => Box::pin(self.fetch_carriers(read)).await,
            ReadKey::Shown(read) => Box::pin(self.fetch_shown(read)).await,
            ReadKey::Count { table, range } => Box::pin(self.fetch_count(table, range)).await,
            ReadKey::Receipt { anchor, namespace, key } => self.fetch_receipt(*anchor, *namespace, key).await,
            ReadKey::BatchTime { pos } => Box::pin(self.fetch_batch_time(*pos)).await,
            ReadKey::Coverage { table, identity, generation } => self.fetch_coverage(table, *identity, *generation),
        }
    }

    async fn fetch_row(&mut self, key: &ReadKey, keys: &mut Pending<'_>, table: &TableRef, iid: Iid) -> Result<()> {
        if let ReadKey::Believed { from, .. } = key {
            self.fetch_believed(keys, table, iid, *from).await
        } else if let ReadKey::Since { since, .. } = key {
            Box::pin(self.fetch_since(keys, table, iid, *since)).await
        } else {
            self.fetch_points(keys, table, iid).await
        }
    }

    async fn fetch_bounds<'k>(
        &mut self, key: &ReadKey, keys: &mut Pending<'k>, table: &TableRef, lo: &'k [u8], hi: &'k [u8],
    ) -> Result<()> {
        if let ReadKey::Range { .. } = key {
            self.fetch_ranges(keys, table, lo, hi).await
        } else if let ReadKey::Seek { .. } = key {
            Box::pin(self.fetch_seeks(keys, table, lo, hi)).await
        } else {
            Box::pin(self.fetch_keys(keys, table, lo, hi)).await
        }
    }

    async fn fetch_points(&mut self, keys: &mut Pending<'_>, table: &TableRef, iid: Iid) -> Result<()> {
        let (reader, set, charge) = (&self.reader, &mut self.set, &mut self.charge);
        let single = [iid];
        let mut many = Vec::new();
        while let Some(ReadKey::Point { table: next, iid: next_iid }) = keys.peek().copied() {
            if next != table { break; }
            if many.is_empty() { many.push(iid); }
            many.push(*next_iid);
            keys.next();
        }
        let iids: &[Iid] = if many.is_empty() { &single } else { &many };
        let histories = reader.point_histories(table, iids, &mut set.aside, &mut |event| charge.event(event)).await?;
        let slot = match set.points.get_mut(table) {
            Some(rows) => rows,
            None => set.points.entry(table.clone()).or_default(),
        };
        for (&iid, events) in iids.iter().zip(histories) {
            slot.insert(iid, events);
        }
        Ok(())
    }

    async fn fetch_believed(&mut self, keys: &mut Pending<'_>, table: &TableRef, iid: Iid, from: Timestamp) -> Result<()> {
        let (reader, set, charge) = (&self.reader, &mut self.set, &mut self.charge);
        // The keys of one row lie together, and the first of them reaches furthest back.
        let single = [(iid, from)];
        let mut many = Vec::new();
        while let Some(ReadKey::Believed { table: next, iid: next_iid, from: next_from }) = keys.peek().copied() {
            if next != table { break; }
            let last_iid = many.last().map_or(iid, |(last, _)| *last);
            if prefetch_step::asked(Some(last_iid == *next_iid)) {
                if many.is_empty() { many.push((iid, from)); }
                many.push((*next_iid, *next_from));
            }
            keys.next();
        }
        let rows: &[(Iid, Timestamp)] = if many.is_empty() { &single } else { &many };
        let histories = reader.standing_histories(table, rows, &mut |event| charge.event(event)).await?;
        let slot = match set.believed.get_mut(table) {
            Some(existing) => existing,
            None => set.believed.entry(table.clone()).or_default(),
        };
        for (&(iid, from), (events, aside)) in rows.iter().zip(histories) {
            for (header, columns) in aside { set.aside.note(table, iid, &header, columns); }
            let read = Standing { from, events };
            if read_set_step::replaces(slot.get(&iid).map(|held| held.from.0), read.from.0) {
                slot.insert(iid, read);
            }
        }
        Ok(())
    }

    async fn fetch_since(&mut self, keys: &mut Pending<'_>, table: &TableRef, iid: Iid, since: u64) -> Result<()> {
        let (reader, set, charge) = (&self.reader, &mut self.set, &mut self.charge);
        // The keys of one row lie together, and what the first of them reads holds what the later ones ask for.
        let mut rows = vec![(iid, since)];
        let later = collect_since(keys, table, &mut rows);
        let histories = reader.histories_since(table, &rows, &mut |event| charge.event(event)).await?;
        let slot = match set.since.get_mut(table) {
            Some(existing) => existing,
            None => set.since.entry(table.clone()).or_default(),
        };
        for (row, since) in later {
            let ((iid, _), events) = (numbered(&rows, row, miss)?, numbered(&histories, row, miss)?);
            let events = visible::changed_since(events, since);
            for event in events { charge.event(event)?; }
            slot.insert((*iid, since), events.to_vec());
        }
        for ((iid, since), events) in rows.into_iter().zip(histories) {
            slot.insert((iid, since), events);
        }
        Ok(())
    }

    async fn fetch_carriers(&mut self, read: &CarrierRead) -> Result<()> {
        let (reader, set, charge) = (&self.reader, &mut self.set, &mut self.charge);
        set.carriers.insert(read.clone(), reader.carriers(read, charge).await?);
        Ok(())
    }

    async fn fetch_shown(&mut self, read: &ShownRead) -> Result<()> {
        let (reader, set, charge) = (&self.reader, &mut self.set, &mut self.charge);
        set.shown.insert(read.clone(), reader.shown(read, charge).await?);
        Ok(())
    }

    async fn fetch_keys<'k>(
        &mut self, keys: &mut Pending<'k>, table: &TableRef, lo: &'k [u8], hi: &'k [u8],
    ) -> Result<()> {
        let (reader, set, charge) = (&self.reader, &mut self.set, &mut self.charge);
        let single = [(lo, hi)];
        let mut many = Vec::new();
        while let Some(ReadKey::Keys { table: next, lo: next_lo, hi: next_hi }) = keys.peek().copied() {
            if next != table { break; }
            if many.is_empty() { many.push((lo, hi)); }
            many.push((next_lo.as_slice(), next_hi.as_slice()));
            keys.next();
        }
        let bounds: &[(&[u8], &[u8])] = if many.is_empty() { &single } else { &many };
        let found = reader.keys(table, bounds, charge).await?;
        let slot = match set.keys.get_mut(table) {
            Some(existing) => existing,
            None => set.keys.entry(table.clone()).or_default(),
        };
        for (&(lo, hi), found) in bounds.iter().zip(found) {
            slot.insert(SpanKey(lo.to_vec(), hi.to_vec()), found);
        }
        Ok(())
    }

    async fn fetch_ranges<'k>(
        &mut self, keys: &mut Pending<'k>, table: &TableRef, lo: &'k [u8], hi: &'k [u8],
    ) -> Result<()> {
        // Range keys are ordered by table, so one identity scan can
        // nominate each range at this cut.
        let single = [(lo, hi)];
        let mut many = Vec::new();
        while let Some(ReadKey::Range { table: next, lo: next_lo, hi: next_hi }) = keys.peek().copied() {
            if next != table { break; }
            if many.is_empty() { many.push((lo, hi)); }
            many.push((next_lo.as_slice(), next_hi.as_slice()));
            keys.next();
        }
        let bounds: &[(&[u8], &[u8])] = if many.is_empty() { &single } else { &many };
        let cacheable_defs = bounds.len() == 1
            && bounds[0].0.is_empty()
            && bounds[0].1.is_empty()
            && *table == crate::typed_definition::definitions()
            && self.reader.at_head
            && self.reader.cold_window.is_none()
            && self.reader.shown_from == 0
            && self.valid_from == Timestamp::MIN
            && self.head.unresident([table]).is_empty()
            && self.reader.snapshot.cold_archive(table).is_none();
        if cacheable_defs
            && let Some((entries, charged_bytes)) = lookup_cached_definitions_range(self.reader.storage, &self.reader.snapshot, self.reader.cut, table)
        {
            self.charge.hold(charged_bytes)?;
            let slot = match self.set.ranges.get_mut(table) {
                Some(existing) => existing,
                None => self.set.ranges.entry(table.clone()).or_default(),
            };
            slot.insert(SpanKey(Vec::new(), Vec::new()), entries);
            return Ok(());
        }
        let (reader, set, charge) = (&self.reader, &mut self.set, &mut self.charge);
        let before = charge.bytes;
        let results = Box::pin(reader.ranges(table, bounds, &mut |event| charge.event(event))).await?;
        let charged_bytes = charge.bytes.saturating_sub(before);
        let slot = match set.ranges.get_mut(table) {
            Some(existing) => existing,
            None => set.ranges.entry(table.clone()).or_default(),
        };
        for (&(lo, hi), entries) in bounds.iter().zip(results) {
            let entries = Arc::new(entries);
            if cacheable_defs {
                store_cached_definitions_range(reader.storage, &reader.snapshot, reader.cut, table, Arc::clone(&entries), charged_bytes);
            }
            slot.insert(SpanKey(lo.to_vec(), hi.to_vec()), entries);
        }
        Ok(())
    }

    async fn fetch_seeks<'k>(
        &mut self, keys: &mut Pending<'k>, table: &TableRef, lo: &'k [u8], hi: &'k [u8],
    ) -> Result<()> {
        let (reader, set, charge) = (&self.reader, &mut self.set, &mut self.charge);
        let mut bounds = vec![(lo, hi)];
        while let Some(ReadKey::Seek { table: next, lo, hi }) = keys.peek().copied() {
            if next != table { break; }
            bounds.push((lo.as_slice(), hi.as_slice()));
            keys.next();
        }
        let ranges = bounds.iter().map(|(lo, hi)| byte_range(lo, hi)).collect::<Result<Vec<_>>>()?;
        let seeks: Vec<_> = ranges.iter().map(|range| KeySeek { range, reverse: false, wanted: None }).collect();
        let versions = SeekVersions::decided_on(table, reader.cut.system_time);
        let sought = reader.seek(table, &seeks, &|_: &[StoredEvent]| true, versions, None, &mut |event| charge.event(event)).await?;
        let slot = match set.seeks.get_mut(table) {
            Some(existing) => existing,
            None => set.seeks.entry(table.clone()).or_default(),
        };
        for ((lo, hi), entries) in bounds.into_iter().zip(sought.entries) {
            let entries = entries.into_iter().map(|(id, events)| (id_bytes(id), events)).collect();
            slot.insert(SpanKey(lo.to_vec(), hi.to_vec()), Arc::new(entries));
        }
        Ok(())
    }

    async fn fetch_count(&mut self, table: &TableRef, range: &CountRange) -> Result<()> {
        let (reader, set) = (&self.reader, &mut self.set);
        let (head, storage, at, valid_from) = (self.head, reader.storage, reader.cut, self.valid_from);
        // A count gives no history that a caller could judge, so it is of the table that the cut defines alone.
        let shown = Reader::new(head, storage, at, Arc::clone(&reader.memory))?
            .from_valid(valid_from).showing_from(head.shown_from(table, at));
        let mut counted = Counted::default();
        set.counts.insert((table.clone(), range.clone()), shown.count(table, range, &mut counted).await?);
        set.counted.insert((table.clone(), range.clone()), counted);
        Ok(())
    }

    async fn fetch_receipt(&mut self, anchor: rtdb_storage_encoding::id::Place, namespace: Option<[u8; 32]>, key: &[u8]) -> Result<()> {
        let (reader, set, charge) = (&self.reader, &mut self.set, &mut self.charge);
        let at = reader.cut;
        charge.hold(slot::retained_bytes::<rtdb_storage_encoding::id::Place, ReceiptRead>(key))?;
        let table = time_map::receipts_table_ref();
        let iid = reader.snapshot.lineage_keys().row_iid_at(table, anchor, &anchored_receipt_id(anchor, namespace, key));
        let live_only_absent = reader.snapshot.cold_archive(table).is_none()
            && reader.snapshot.trie_entries(table)?.is_empty()
            && {
                let prepaid = reader.memory.is_prepaid().then_some(&reader.memory);
                let mut any = false;
                for segment in reader.snapshot.iter_segments(table) {
                    let (rows, range) = segment.iid_rows(iid, prepaid)?;
                    if rows.is_some() && !range.is_empty() {
                        any = true;
                        break;
                    }
                }
                !any
            };
        let events = if live_only_absent {
            Vec::new()
        } else {
            Box::pin(reader.events(table, (iid, iid), &mut |event| charge.event(event))).await?
        };
        slot::store(&mut set.receipts, anchor, namespace, key, ReceiptRead { iid, events, at: at.system_time });
        Ok(())
    }

    async fn fetch_batch_time(&mut self, pos: u64) -> Result<()> {
        let (reader, set, charge) = (&self.reader, &mut self.set, &mut self.charge);
        let time = reader.batch_time(self.head, pos, &mut |event| charge.event(event)).await?;
        set.batch_times.insert(pos, time);
        Ok(())
    }

    fn fetch_coverage(&mut self, table: &TableRef, identity: [u8; 32], generation: u64) -> Result<()> {
        let (reader, set, charge) = (&self.reader, &mut self.set, &mut self.charge);
        let (head, at) = (self.head, reader.cut);
        // Read from the signed sections alone, files and live segments, at the cut: no row is read.
        let section = SectionKey { table: table.clone(), identity, generation };
        let entry = std::mem::size_of::<((TableRef, [u8; 32], u64), crate::persisted::section_read::SectionCoverage)>();
        let bytes = prefetch_step::coverage_bytes(entry, table.schema.len(), table.table.len());
        charge.hold(bytes)?;
        if !head.unresident([table]).is_empty() {
            return Err(Anomaly::from_code(crate::errors::READ_SET_CUT, "Coverage requires the resident table catalog at the decision basis"));
        }
        let coverage = crate::persisted::section_read::section_coverage(&reader.snapshot, &section, at.basis.position());
        set.coverages.insert(TableCovKey(table.clone(), identity, generation), coverage);
        Ok(())
    }
}

struct CachedDefinitionsRange {
    database_id: [u8; 16],
    storage: std::sync::Weak<BufferPool>,
    min_position: u64,
    min_system_time: Timestamp,
    identity: crate::snapshot::TableIdentity,
    trie_keys: Vec<(rtdb_unit_contract::key::ObjectKey, rtdb_unit_contract::key::ObjectKey)>,
    entries: Arc<RangeEntries>,
    charged_bytes: usize,
}

/// How many ranges of definitions stay in memory for the whole process.
const CACHED_DEFINITION_RANGES: usize = 16;

fn definitions_range_cache() -> &'static parking_lot::Mutex<Vec<CachedDefinitionsRange>> {
    static CACHE: std::sync::OnceLock<parking_lot::Mutex<Vec<CachedDefinitionsRange>>> = std::sync::OnceLock::new();
    CACHE.get_or_init(|| parking_lot::Mutex::new(Vec::new()))
}

fn lookup_cached_definitions_range(
    storage: &Arc<BufferPool>,
    snap: &Snapshot,
    cut: Cut,
    table: &TableRef,
) -> Option<(Arc<RangeEntries>, usize)> {
    let database_id = cut.basis.database_id();
    let position = cut.basis.position();
    let storage_ptr = Arc::as_ptr(storage);
    let tries = snap.trie_entries(table).ok()?;
    let cache = definitions_range_cache().lock();
    let entry = cache.iter().find(|entry| {
        entry.database_id == database_id
            && entry.storage.strong_count() > 0
            && entry.storage.as_ptr() == storage_ptr
            && prefetch_step::answers_cut(entry.min_position, entry.min_system_time.0, position, cut.system_time.0)
            && entry.identity.matches(snap, table)
            && entry.trie_keys.len() == tries.len()
            && entry.trie_keys.iter().zip(tries.iter()).all(|((m, d), trie)| {
                *m == trie.metadata_key() && *d == trie.data_key()
            })
    })?;
    Some((Arc::clone(&entry.entries), entry.charged_bytes))
}

fn store_cached_definitions_range(
    storage: &Arc<BufferPool>,
    snap: &Snapshot,
    cut: Cut,
    table: &TableRef,
    entries: Arc<RangeEntries>,
    charged_bytes: usize,
) {
    let Some(identity) = snap.table_identity(table) else { return };
    let Ok(tries) = snap.trie_entries(table) else { return };
    let trie_keys = tries.iter().map(|trie| (trie.metadata_key(), trie.data_key())).collect();
    let database_id = cut.basis.database_id();
    let storage_ptr = Arc::as_ptr(storage);
    let mut cache = definitions_range_cache().lock();
    cache.retain(|entry| {
        prefetch_step::stays_kept(
            entry.storage.strong_count() > 0, entry.database_id == database_id, entry.storage.as_ptr() == storage_ptr,
        )
    });
    if prefetch_step::makes_room(cache.len(), CACHED_DEFINITION_RANGES) {
        cache.remove(0);
    }
    cache.push(CachedDefinitionsRange {
        database_id,
        storage: Arc::downgrade(storage),
        min_position: cut.basis.position(),
        min_system_time: cut.system_time,
        identity,
        trie_keys,
        entries,
        charged_bytes,
    });
}

fn collect_since(keys: &mut Pending<'_>, table: &TableRef, rows: &mut Vec<(Iid, u64)>) -> Vec<(usize, u64)> {
    let mut later = Vec::new();
    while let Some(ReadKey::Since { table: next, iid, since }) = keys.peek().copied() {
        if next != table { break; }
        let fresh = prefetch_step::asked(rows.last().map(|(last, _)| last == iid));
        match prefetch_w50_step::reuse_row(fresh, rows.len()) {
            Some(row) => later.push((row, *since)),
            None => rows.push((*iid, *since)),
        }
        keys.next();
    }
    later
}

/// Read the batch's own position together with its time without changing the existing time-only read sets.
pub(in crate::persisted) async fn batch_coordinate(
    head: &impl ReadBasis, storage: &Arc<BufferPool>, pos: u64, admission: &mut Admission,
) -> Result<Option<(u64, Timestamp)>> {
    let memory = Arc::clone(admission.reservation_mut().budget());
    let cut = head.cut();
    let reader = Reader::new(head, storage, cut, memory)?;
    let mut charge = Charge { admission, bytes: 0 };
    let target = prefetch_step::within_cut(pos, cut.basis.position());
    reader.batch(head, target, &mut |event| charge.event(event)).await?
        .map(|(iid, time)| {
            let position = batch_pos(iid).ok_or_else(|| Anomaly::from_code(
                crate::errors::QUERY_BASIS, "The retained batch row lacks a version coordinate",
            ))?;
            Ok((position, time))
        }).transpose()
}

#[cfg(test)]
mod tests {
    use super::{Arc, BufferPool, Cut, MemoryBudget, Reader, Timestamp, prefetch_step};
    use crate::{HeadState, catalog::PageCache, history::DbHead, persisted::ColdReadWindow};
    use rtdb_storage_encoding::coord::{Cut as Basis, SpaceId};

    #[test]
    fn a_reused_round_checks_its_own_basis_and_only_reuses_the_same_row() {
        assert_eq!(prefetch_step::checks_undone(false, 7), Some(7));
        assert_eq!(prefetch_step::checks_undone(true, 7), None);
        assert!(prefetch_step::is_resident(0));
        assert!(!prefetch_step::is_resident(1));
        assert!(prefetch_step::asked(None));
        assert!(prefetch_step::asked(Some(false)));
        assert!(!prefetch_step::asked(Some(true)));
        assert_eq!(prefetch_step::with_more(3, 5), 8);
        assert_eq!(prefetch_step::with_more(usize::MAX - 2, 3), usize::MAX);
    }

    #[test]
    fn a_count_can_only_widen_the_prefetch_window_and_never_advance_the_probe() {
        let from = |history| [71, -9, 15].into_iter().fold(prefetch_step::history_from(history, 50), prefetch_step::earlier);
        assert_eq!(from(false), -9);
        assert_eq!(from(true), i64::MIN);
        assert_eq!(prefetch_step::earlier(5, 6), 5);
        assert_eq!(prefetch_step::within_cut(8, 9), 8);
        assert_eq!(prefetch_step::within_cut(u64::MAX, 9), 9);
        assert_eq!(prefetch_step::coverage_bytes(10, 4, 5), 29);
        assert_eq!(prefetch_step::coverage_bytes(usize::MAX, 0, 0), usize::MAX);
        assert_eq!(prefetch_step::coverage_bytes(10, usize::MAX - 21, 2), usize::MAX);
    }

    #[test]
    fn feed_reads_include_closed_files_and_cold_predecessors_at_head() {
        let memory = MemoryBudget::new(1 << 20);
        let pool = Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic()));
        let cut = Cut { basis: Basis::new([1; 16], 12), system_time: Timestamp(120) };
        let head = HeadState::empty(
            SpaceId([1; 32]), DbHead::genesis([1; 16]).advance(cut).unwrap(),
            &rtdb_unit_store::memory::writer(), PageCache::new(memory.clone()), Default::default(), rtdb_keys::memory::lineage_keys(),
        );
        let current = Reader::new(&head, &pool, cut, memory.clone()).unwrap();
        assert!(current.at_head);
        assert_eq!(current.cold_window, None);
        let feed = Reader::history(&head, &pool, memory).unwrap();
        assert!(!feed.at_head);
        assert_eq!(feed.cut, cut);
        assert_eq!(feed.cold_window, Some(ColdReadWindow { from: Timestamp::MIN, to: cut.system_time }));
    }
}
