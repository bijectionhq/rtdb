use super::*;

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

/// A repair owns its previous rounds, so only a completed round can
/// return the combined reads. Read the live index, L0, current files and
/// every run whose recency passes the earliest of the cut's system time,
/// `valid_from` and any `valid_at` named by a `Count` key.
pub async fn prefetch_from(
    head: &impl ReadBasis, storage: &Arc<BufferPool>, keys: &BTreeSet<ReadKey>, basis: impl Into<ReadSet>, valid_from: Timestamp, admission: &mut Admission,
) -> Result<ReadSet> {
    let mut set: ReadSet = basis.into();
    let at = set.cut;
    if let Some(position) = prefetch_step::checks_undone(at == head.cut(), at.basis.position()) {
        head.check_not_undone(position)?;
    }
    let named: BTreeSet<TableRef> = keys.iter().map(ReadKey::table).collect();
    let missing = head.unresident(&named);
    let resident;
    let head = if prefetch_step::is_resident(missing.len()) { head } else {
        let needed: Vec<_> = named.iter().cloned().collect();
        resident = head.make_resident(&needed).await?;
        &resident
    };
    let memory = Arc::clone(admission.reservation_mut().budget());
    let valid_from = keys.iter().filter_map(|key| match key {
        ReadKey::Count { range, .. } => range.valid_at(),
        _ => None,
    }).fold(valid_from, |held, asked| Timestamp(prefetch_step::earlier(held.0, asked.0)));
    // This reader hides no row of an earlier table of a name, so it takes no `showing_from`. An erase by unit finds its rows
    // through `Keys` and `Carriers`: the postings and the versions from before a drop stay stored, and an earlier instant
    // still shows them. If either read began at the table's generation, the erase would leave them and still commit.
    let reader = Reader::new(head, storage, at, memory)?.from_valid(valid_from);
    let has_keys = !keys.is_empty();
    let mut charge = Charge { admission, bytes: 0 };
    let mut keys = keys.iter().peekable();
    while let Some(key) = keys.next() {
        match key {
            ReadKey::Point { table, iid } => {
                let mut iids = vec![*iid];
                while let Some(ReadKey::Point { table: next, iid }) = keys.peek().copied() {
                    if next != table { break; }
                    iids.push(*iid);
                    keys.next();
                }
                let histories = reader.point_histories(table, &iids, &mut set.aside, &mut |event| charge.event(event)).await?;
                for (iid, events) in iids.into_iter().zip(histories) {
                    set.points.insert((table.clone(), iid), events);
                }
            }
            ReadKey::Believed { table, iid, from } => {
                // The keys of one row lie together, and the first of them reaches furthest back.
                let mut rows = vec![(*iid, *from)];
                while let Some(ReadKey::Believed { table: next, iid, from }) = keys.peek().copied() {
                    if next != table { break; }
                    if prefetch_step::asked(rows.last().map(|(last, _)| last == iid)) { rows.push((*iid, *from)); }
                    keys.next();
                }
                let histories = reader.standing_histories(table, &rows, &mut |event| charge.event(event)).await?;
                for ((iid, from), (events, aside)) in rows.into_iter().zip(histories) {
                    for (header, columns) in aside { set.aside.note(table, iid, &header, columns); }
                    set.hold_standing((table.clone(), iid), Standing { from, events });
                }
            }
            ReadKey::Since { table, iid, since } => {
                // The keys of one row lie together, and what the first of them reads holds what the later ones ask for.
                let mut rows = vec![(*iid, *since)];
                let mut later = Vec::new();
                while let Some(ReadKey::Since { table: next, iid, since }) = keys.peek().copied() {
                    if next != table { break; }
                    if prefetch_step::asked(rows.last().map(|(last, _)| last == iid)) { rows.push((*iid, *since)); } else { later.push((rows.len() - 1, *since)); }
                    keys.next();
                }
                let histories = reader.histories_since(table, &rows, &mut |event| charge.event(event)).await?;
                for (row, since) in later {
                    let ((iid, _), events) = (numbered(&rows, row, miss)?, numbered(&histories, row, miss)?);
                    let events = visible::changed_since(events, since);
                    for event in events { charge.event(event)?; }
                    set.since.insert((table.clone(), *iid, since), events.to_vec());
                }
                for ((iid, since), events) in rows.into_iter().zip(histories) {
                    set.since.insert((table.clone(), iid, since), events);
                }
            }
            ReadKey::Carriers(read) => {
                set.carriers.insert(read.clone(), reader.carriers(read, &mut charge).await?);
            }
            ReadKey::Shown(read) => {
                set.shown.insert(read.clone(), reader.shown(read, &mut charge).await?);
            }
            ReadKey::Keys { table, lo, hi } => {
                let mut bounds = vec![(lo.as_slice(), hi.as_slice())];
                while let Some(ReadKey::Keys { table: next, lo, hi }) = keys.peek().copied() {
                    if next != table { break; }
                    bounds.push((lo.as_slice(), hi.as_slice()));
                    keys.next();
                }
                let found = reader.keys(table, &bounds, &mut charge).await?;
                for ((lo, hi), found) in bounds.into_iter().zip(found) {
                    set.keys.insert((table.clone(), lo.to_vec(), hi.to_vec()), found);
                }
            }
            ReadKey::Range { table, lo, hi } => {
                // Range keys are ordered by table, so one identity scan can
                // nominate each range at this cut.
                let mut bounds = vec![(lo.as_slice(), hi.as_slice())];
                while let Some(ReadKey::Range { table: next, lo, hi }) = keys.peek().copied() {
                    if next != table { break; }
                    bounds.push((lo.as_slice(), hi.as_slice()));
                    keys.next();
                }
                let results = reader.ranges(table, &bounds, &mut |event| charge.event(event)).await?;
                for ((lo, hi), entries) in bounds.into_iter().zip(results) {
                    set.ranges.insert((table.clone(), lo.to_vec(), hi.to_vec()), entries);
                }
            }
            ReadKey::Seek { table, lo, hi } => {
                let mut bounds = vec![(lo.as_slice(), hi.as_slice())];
                while let Some(ReadKey::Seek { table: next, lo, hi }) = keys.peek().copied() {
                    if next != table { break; }
                    bounds.push((lo.as_slice(), hi.as_slice()));
                    keys.next();
                }
                let ranges = bounds.iter().map(|(lo, hi)| byte_range(lo, hi)).collect::<Result<Vec<_>>>()?;
                let seeks: Vec<_> = ranges.iter().map(|range| KeySeek { range, reverse: false, wanted: None }).collect();
                let versions = SeekVersions::decided_on(table, at.system_time);
                let sought = reader.seek(table, &seeks, &|_: &[StoredEvent]| true, versions, None, &mut |event| charge.event(event)).await?;
                for ((lo, hi), entries) in bounds.into_iter().zip(sought.entries) {
                    let entries = entries.into_iter().map(|(id, events)| (id_bytes(id), events)).collect();
                    set.seeks.insert((table.clone(), lo.to_vec(), hi.to_vec()), entries);
                }
            }
            ReadKey::Count { table, range } => {
                // A count gives no history that a caller could judge, so it is of the table that the cut defines alone.
                let shown = Reader::new(head, storage, at, Arc::clone(&reader.memory))?
                    .from_valid(valid_from).showing_from(head.shown_from(table, at));
                let mut counted = Counted::default();
                set.counts.insert((table.clone(), range.clone()), shown.count(table, range, &mut counted).await?);
                set.counted.insert((table.clone(), range.clone()), counted);
            }
            ReadKey::Receipt { anchor, namespace, key } => {
                charge.hold(slot::retained_bytes::<rtdb_value::id::Place, ReceiptRead>(key))?;
                let table = receipts_table();
                let iid = reader.snapshot.iids(&table).at(*anchor, &anchored_receipt_id(*anchor, *namespace, key));
                let events = reader.events(&table, (iid, iid), &mut |event| charge.event(event)).await?;
                slot::store(&mut set.receipts, *anchor, *namespace, key, ReceiptRead { iid, events, at: at.system_time });
            }
            ReadKey::BatchTime { pos } => {
                let time = reader.batch_time(head, *pos, &mut |event| charge.event(event)).await?;
                set.batch_times.insert(*pos, time);
            }
            ReadKey::Coverage { table, identity, generation } => {
                // Read from the signed sections alone, files and live segments, at the cut: no row is read.
                let section = SectionKey { table: table.clone(), identity: *identity, generation: *generation };
                let entry = std::mem::size_of::<((TableRef, [u8; 32], u64), crate::index::SectionCoverage)>();
                let bytes = prefetch_step::coverage_bytes(entry, table.schema.len(), table.table.len());
                charge.hold(bytes)?;
                if !head.unresident([table]).is_empty() {
                    return Err(Anomaly::from_code(crate::errors::READ_SET_CUT, "Coverage requires the resident table catalog at the decision basis"));
                }
                let coverage = crate::index::section_coverage(&reader.snapshot, &section, at.basis.position());
                set.coverages.insert((table.clone(), *identity, *generation), coverage);
            }
        }
    }
    set.account.absorb(Account::fetched(has_keys, valid_from, at.system_time, charge.bytes));
    Ok(set)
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
    use rtdb_value::coord::{Cut as Basis, SpaceId};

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
