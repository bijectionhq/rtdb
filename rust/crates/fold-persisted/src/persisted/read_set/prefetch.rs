use super::*;

/// Fetches `keys` at `at`, charging every retained event to `admission`.
/// A read set the admission cannot grow to hold refuses before any effect: `Overloaded{UnpublishedBytes}` under a batch's admission, and as its budget does under a read's.
/// Head reads use class Live ∪ L0 ∪ Current; an older exact cut reads every live file under the system-time cap.
/// A table the keys name whose files `head`'s view does not read yet is made resident for this read alone, so a head
/// installed from a root reads only the tables its reads name.
pub async fn prefetch(
    head: &impl ReadBasis, storage: &Arc<BufferPool>, keys: &BTreeSet<ReadKey>, at: Cut, admission: &mut Admission,
) -> Result<ReadSet> {
    prefetch_versions(head, storage, keys, Versions::At(at), admission).await
}

/// A feed resolves edits at many positions including their predecessors. Even at head,
/// a replaced put may survive only in a historical file or a cold run.
pub async fn prefetch_history(
    head: &impl ReadBasis, storage: &Arc<BufferPool>, keys: &BTreeSet<ReadKey>, admission: &mut Admission,
) -> Result<ReadSet> {
    prefetch_versions(head, storage, keys, Versions::History, admission).await
}

enum Versions {
    At(Cut),
    History,
}

impl Versions {
    fn open<'a>(self, head: &impl ReadBasis, storage: &'a Arc<BufferPool>, memory: Arc<MemoryBudget>) -> Result<Reader<'a>> {
        match self {
            Self::At(at) => Reader::new(head, storage, at, memory),
            Self::History => Reader::history(head, storage, memory),
        }
    }
}

async fn prefetch_versions(
    head: &impl ReadBasis, storage: &Arc<BufferPool>, keys: &BTreeSet<ReadKey>, versions: Versions, admission: &mut Admission,
) -> Result<ReadSet> {
    let at = match versions { Versions::At(at) => at, Versions::History => head.cut() };
    if at != head.cut() {
        head.check_not_undone(at.basis.position())?;
    }
    let owner_cut = head.cut();
    let summary_at_cut = at.basis.position() >= owner_cut.basis.position() && at.system_time >= owner_cut.system_time;
    let materialized = |table: &TableRef, identity, generation| {
        summary_at_cut
            && head.snapshot().holds_total_clearance(&SectionKey { table: table.clone(), identity, generation })
    };
    let named: BTreeSet<TableRef> = keys.iter().filter_map(|key| match key {
        ReadKey::Count { range: CountRange::TotalClearance { .. }, .. } => None,
        ReadKey::Coverage { table, identity, generation } if materialized(table, *identity, *generation) => None,
        _ => key.table(),
    }).collect();
    let missing = head.unresident(&named);
    let resident;
    let head = if missing.is_empty() { head } else {
        resident = head.make_resident(&missing).await?;
        &resident
    };
    let memory = Arc::clone(admission.reservation_mut().budget());
    let reader = versions.open(head, storage, memory)?;
    let mut set = ReadSet::new(at);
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
                let histories = reader.point_histories(table, &iids, &mut |event| charge.event(event)).await?;
                for (iid, events) in iids.into_iter().zip(histories) {
                    set.points.insert((table.clone(), iid), events);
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
                let sought = reader.seek(table, &seeks, &|_: &[StoredEvent]| true, SeekVersions::Retained, None, &mut |event| charge.event(event)).await?;
                for ((lo, hi), entries) in bounds.into_iter().zip(sought.entries) {
                    let entries = entries.into_iter().map(|(id, events)| (id_bytes(id), events)).collect();
                    set.seeks.insert((table.clone(), lo.to_vec(), hi.to_vec()), entries);
                }
            }
            ReadKey::Count { table, range: range @ CountRange::TotalClearance { identity, generation, scope, token, at } } => {
                let index = reader.snapshot.total_clearance()?;
                let section = SectionKey { table: table.clone(), identity: *identity, generation: *generation };
                let entry = if summary_at_cut && reader.at_head { index.section(&section) } else { None }
                    .ok_or_else(|| crate::index::section_missing(table))?;
                let support = entry.support(scope, rtdb_value::labels::ReaderScopeToken(*token), *at);
                charge.hold(std::mem::size_of::<GroupSupport>().saturating_add(scope.len()))?;
                set.clearance.insert((table.clone(), range.clone()), support);
            }
            ReadKey::Count { table, range: range @ CountRange::TotalClearanceSeed { identity, generation } } => {
                let key = SectionKey { table: table.clone(), identity: *identity, generation: *generation };
                let section = crate::index::materialize_total_clearance(&reader.snapshot, storage, &key, at.basis.position(), &reader.memory).await?;
                set.clearance_seeds.insert((table.clone(), range.clone()), section);
            }
            ReadKey::Count { table, range } => {
                let mut counted = Counted::default();
                set.counts.insert((table.clone(), range.clone()), reader.count(table, range, &mut counted).await?);
                set.counted.insert((table.clone(), range.clone()), counted);
            }
            ReadKey::Receipt { anchor, namespace, key } => {
                let table = receipts_table();
                let iid = reader.snapshot.iids(&table).at(*anchor, &anchored_receipt_id(*anchor, *namespace, key));
                let events = reader.events(&table, (iid, iid), &mut |event| charge.event(event)).await?;
                set.receipts.insert((*anchor, *namespace, key.clone()), ReceiptRead { iid, events, at: at.system_time });
            }
            ReadKey::BatchTime { pos } => {
                let time = reader.batch_time(head, *pos, &mut |event| charge.event(event)).await?;
                set.batch_times.insert(*pos, time);
            }
            ReadKey::CutTime { pos } => {
                let time = reader.batch_time(head, *pos, &mut |event| charge.event(event)).await?;
                set.cut_times.insert(*pos, time);
            }
            ReadKey::Coverage { table, identity, generation } => {
                // Read from the signed sections alone, files and live segments, at the cut: no row is read.
                let section = SectionKey { table: table.clone(), identity: *identity, generation: *generation };
                let bytes = (std::mem::size_of::<((TableRef, [u8; 32], u64), crate::index::SectionCoverage)>() * 2)
                    .saturating_add(table.schema.len()).saturating_add(table.table.len());
                charge.hold(bytes)?;
                let coverage = if summary_at_cut && reader.at_head && reader.snapshot.holds_total_clearance(&section) {
                    crate::index::SectionCoverage { held: 1, missing: 0, owners: 1, stalled: None }
                } else {
                    if !head.unresident([table]).is_empty() {
                        return Err(Anomaly::from_code(crate::errors::READ_SET_CUT, "Coverage requires the resident table catalog at the decision basis"));
                    }
                    crate::index::section_coverage(&reader.snapshot, &section, at.basis.position())
                };
                set.coverages.insert((table.clone(), *identity, *generation), coverage);
            }
            // The captured owner supplies scope reads at the decision's predecessor (SHARD-v2 §5.1).
            // A participant held at `v` folds nothing above `v − 1` before it answers.
            ReadKey::Anchor { unit } => {
                charge.hold(std::mem::size_of::<(rtdb_value::unit_digest::UnitAnchorKey, Option<crate::history::UnitAnchor>)>() * 2)?;
                set.anchors.insert(*unit, head.unit_anchor(unit).cloned());
            }
            ReadKey::Marker { unit, cell } => {
                charge.hold(std::mem::size_of::<(([u8; 32], rtdb_value::cell::Cell), bool)>() * 2)?;
                let marked = head.unit_marked(unit, *cell);
                set.markers.insert((*unit, *cell), marked);
            }
            ReadKey::BindingPremise { point, carrier } => {
                charge.hold(std::mem::size_of::<((BindingPoint, Cell), Option<BoundUnit>)>() * 2)?;
                let premise = head.binding_premise(point, *carrier);
                set.binding_premises.insert((*point, *carrier), premise);
            }
        }
    }
    set.bytes = charge.bytes;
    Ok(set)
}

/// Read the batch's own position together with its time without changing the existing time-only read sets.
pub(in crate::persisted) async fn batch_coordinate(
    head: &impl ReadBasis, storage: &Arc<BufferPool>, pos: u64, admission: &mut Admission,
) -> Result<Option<(u64, Timestamp)>> {
    let memory = Arc::clone(admission.reservation_mut().budget());
    let reader = Reader::new(head, storage, head.cut(), memory)?;
    let mut charge = Charge { admission, bytes: 0 };
    reader.batch(head, pos.min(head.cut().basis.position()), &mut |event| charge.event(event)).await?
        .map(|(iid, time)| {
            let position = batch_pos(iid).ok_or_else(|| Anomaly::from_code(
                crate::errors::QUERY_BASIS, "The retained batch row lacks a version coordinate",
            ))?;
            Ok((position, time))
        }).transpose()
}

#[cfg(test)]
mod tests {
    use super::{Arc, BufferPool, Cut, MemoryBudget, Timestamp, Versions};
    use crate::{HeadState, catalog::PageCache, history::DbHead, persisted::ColdReadWindow};
    use rtdb_value::coord::{Cut as Basis, SpaceId};

    #[test]
    fn feed_reads_include_closed_files_and_cold_predecessors_at_head() {
        let memory = MemoryBudget::new(1 << 20);
        let pool = Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic()));
        let cut = Cut { basis: Basis::new([1; 16], 12), system_time: Timestamp(120) };
        let head = HeadState::empty(
            SpaceId([1; 32]), DbHead::genesis([1; 16]).advance(cut).unwrap(),
            &rtdb_unit_store::memory::writer(), PageCache::new(memory.clone()), Default::default(), rtdb_keys::memory::lineage_keys(),
        );
        let current = Versions::At(cut).open(&head, &pool, memory.clone()).unwrap();
        assert!(current.at_head);
        assert_eq!(current.cold_window, None);
        let feed = Versions::History.open(&head, &pool, memory).unwrap();
        assert!(!feed.at_head);
        assert_eq!(feed.cut, cut);
        assert_eq!(feed.cold_window, Some(ColdReadWindow::Range { from: Timestamp::MIN, to: cut.system_time }));
    }
}
