//! A spatial predicate nominates row versions. Only the resolved images decide the answer.
//! A count, group or independently ordered page depends on the entire cover, including empty ranges.

use rtdb_typed_model::{
    index_projection::section_key, model::{Defined, Row},
    planning::{PhysicalStrategy, PlanDomain, PlanReceipt, SelectionBasis}, query::{Answer, Query, ReadFootprint, Shape},
    read::{invalid_predicate, AccessPath, AdapterOrigin, AdapterRow}, recorded_answer::{AnswerErasure, RowEvidence},
};
use super::{
    held_range_bytes, index, range_footprint, require_point_groups, row_answer_bounded, row_key, Admission, BTreeSet,
    KeyRanges, QueryWork, RankedAccess, Result, SectionSource, Sought, SpatialProbe, Timestamp, VersionId,
};
use std::collections::{BTreeMap, btree_map::Entry};

const BATCH: usize = 128;

type Candidates = Vec<Vec<(VersionId, AdapterRow)>>;

/// Transfer a resolved batch from temporary point reads to the retained answer inputs.
/// A version may own several surviving slices, but costs one unit of candidate work.
fn retain_batch(
    probe: &mut SpatialProbe<'_>, nominated: BTreeMap<Vec<u8>, BTreeSet<VersionId>>,
    batch: Candidates, admits: impl Fn(&Row) -> bool, budget: &mut impl Admission, before: u64,
) -> Result<Candidates> {
    let retained: Result<Candidates> = (|| {
        require_point_groups(nominated.keys().map(Vec::as_slice), &batch)?;
        let mut kept = Vec::new();
        for (mut group, mut versions) in batch.into_iter().zip(nominated.into_values()) {
            group.retain(|(version, (row, _))| versions.contains(version) && admits(row));
            for (version, _) in &group {
                if versions.remove(version) { probe.charge_candidate()?; }
            }
            if !group.is_empty() { kept.push(group); }
        }
        Ok(kept)
    })();
    budget.release(budget.charged() - before);
    let kept = retained?;
    for (_, (row, _)) in kept.iter().flatten() {
        budget.charge(row.held_bytes() as u64)?;
    }
    Ok(kept)
}

#[allow(clippy::too_many_arguments)]
async fn candidates<S: SectionSource>(
    source: &S, defined: &Defined, query: &Query, places: &BTreeSet<Vec<u8>>,
    (access, visibility): (RankedAccess<'_>, Option<&str>), now: Timestamp,
    budget: &mut S::Budget, work: Option<&mut QueryWork>,
) -> Result<(Candidates, Option<ReadFootprint>)> {
    let predicate = &query.predicate;
    let admits = |row: &Row| {
        access.rows().admits(visibility.and_then(|column| row.scope_label(column)))
            && predicate.valid.admits(&row.valid)
    };
    // Opening a mixed-label section itself charges every posting before any point
    // can be resolved. Read those places through the source's label gate instead.
    let index = index::spatial_filter(&defined.def, predicate)
        .filter(|_| matches!(access, RankedAccess::Unrestricted | RankedAccess::AdmittedPlaces));
    let Some((index, area)) = index else {
        if let Some(work) = work {
            work.path(AccessPath::PlaceSeek, None);
            work.set_plan(PlanReceipt::new(PlanDomain::Scan, PhysicalStrategy::PlaceScan, SelectionBasis::OnlyLegalCandidate));
        }
        let ranges = places.iter().map(|place| index::place_rows(place)).collect();
        let mut groups = source.rows(defined, ranges, crate::read::RowTime::Cut, budget).await?;
        for group in &mut groups {
            group.retain(|(_, (row, _))| admits(row) && (query.staged.is_empty() || !query.staged.edits(&row.key())));
        }
        return Ok((groups, None));
    };
    let mut probe = SpatialProbe::for_filter(&defined.def, query, index, area).map_err(invalid_predicate)?;
    if let Some(work) = work {
        work.path(AccessPath::Spatial, Some(index));
        let strategy = if probe.is_region() { PhysicalStrategy::RankSpatialRegion } else { PhysicalStrategy::RankSpatialDistance };
        work.set_plan(PlanReceipt::new(PlanDomain::Rank, strategy, SelectionBasis::DeclarativePreference));
    }
    let generation = source.generation(&predicate.table.table_ref());
    let key = section_key(&defined.def, index, generation).ok_or_else(|| invalid_predicate("No spatial projection"))?;
    let mut ranges = Vec::new();
    for range in places.iter().flat_map(|place| probe.ranges(place)) {
        budget.charge(held_range_bytes(&range))?;
        ranges.push(range);
    }
    ranges.sort_unstable();
    let mut groups = Vec::new();
    if !ranges.is_empty() {
        let sought = KeyRanges::of(&ranges);
        let sections = source.sections(&key, &sought, &[], budget).await?;
        let held = Sought::new(sought, sections)?;
        let reads = held.reads();
        for range in &ranges {
            let mut entries = probe.entries(reads.at(range)?, range, now.0).peekable();
            while entries.peek().is_some() {
                // scan_valid nets slices per version and meets_ring chooses one posting.
                // Multiple versions in the same batch share one point lookup.
                let before = budget.charged();
                let mut nominated = BTreeMap::<Vec<u8>, BTreeSet<VersionId>>::new();
                for entry in entries.by_ref().take(BATCH) {
                    let (leaf, id, place) = probe.leaf_order(entry, 0)?;
                    if !probe.meets_ring(entry, &id, leaf)? { continue; }
                    let key = row_key(&place, &id);
                    if query.staged.edits(&key) { continue; }
                    let versions = match nominated.entry(key) {
                        Entry::Vacant(slot) => {
                            budget.charge((slot.key().len() + size_of::<(Vec<u8>, BTreeSet<VersionId>)>()) as u64)?;
                            slot.insert(BTreeSet::new())
                        }
                        Entry::Occupied(slot) => slot.into_mut(),
                    };
                    budget.charge(size_of::<VersionId>() as u64)?;
                    versions.insert(entry.version);
                }
                if nominated.is_empty() { continue; }
                let points = nominated.keys().map(|key| rtdb_typed_model::seek::row_point(key)).collect();
                let batch = source.rows(defined, points, crate::read::RowTime::Cut, budget).await?;
                groups.extend(retain_batch(&mut probe, nominated, batch, admits, budget, before)?);
            }
        }
    }
    Ok((groups, Some(range_footprint(predicate, key, ranges))))
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn answer<S: SectionSource>(
    source: &S, defined: &Defined, query: &Query, places: &BTreeSet<Vec<u8>>,
    (access, visibility): (RankedAccess<'_>, Option<&str>), now: Timestamp, additions: &[&Row],
    budget: &mut S::Budget, mut work: Option<&mut QueryWork>, max_page_bytes: Option<u64>,
) -> Result<(Answer<AdapterRow>, Option<ReadFootprint>, Option<RowEvidence>, Option<Timestamp>)> {
    let (groups, footprint) = candidates(
        source, defined, query, places, (access, visibility), now, budget, work.as_deref_mut(),
    ).await?;
    let predicate = &query.predicate;
    let table = predicate.table.table_ref();
    let capture = matches!(query.shape, Shape::Rows { .. })
        || (matches!(query.shape, Shape::Count) && query.staged.is_empty() && predicate.closed_places().is_some());
    let mut erasure = capture.then(AnswerErasure::default);
    let committed = groups.iter().flatten();
    let additions = additions.iter().copied().filter(|row| {
        access.rows().admits(visibility.and_then(|column| row.scope_label(column)))
            && predicate.valid.admits(&row.valid) && predicate.admits_place(&row.place)
            && (!predicate.has_membership() || places.contains(&row.place))
    });
    if let Some(erasure) = &mut erasure {
        for (version, (row, _)) in committed.clone() {
            erasure.add_version(&table, *version, &row.units, budget)?;
        }
        for row in additions.clone() { erasure.add_units(row, budget)?; }
    }
    if let Some(work) = work {
        work.examined(groups.iter().map(|group| group.len() as u64).sum(), footprint.is_some());
        work.examined(additions.clone().count() as u64, false);
        work.section(work.index_entries > 0);
    }
    let expiry = if predicate.has_membership() && footprint.is_none() {
        let live_at = predicate.expiry_instant(now);
        committed.clone().filter_map(|(_, (row, _))| row.expires.map(Timestamp)).filter(|expiry| *expiry > live_at).min()
    } else { None };
    let rows = committed.map(|(_, (row, origin))| (row, origin))
        .chain(additions.map(|row| (row, &AdapterOrigin::Staged)));
    let answer = row_answer_bounded(query, &defined.def, predicate.spans_places(), rows, budget, max_page_bytes)?;
    Ok((answer, footprint, erasure.map(Into::into), expiry))
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_typed_model::{
        filter::{Filter, Predicate, ValidSelect},
        model::{ColumnDef, ColumnType, F64, IndexDef, IndexKind, TableDef, TableName, ValidTime}, query::SpatialArea,
        workspace::Workspace,
    };

    #[test]
    fn only_visible_nominated_versions_spend_work_and_only_kept_slices_hold_bytes() {
        let def = TableDef {
            table: TableName::new("app", "shops").unwrap(),
            columns: vec![ColumnDef { name: "loc".into(), ty: ColumnType::Point, nullable: true, backfill: None }],
            indexes: vec![IndexDef { name: "geo".into(), kind: IndexKind::Spatial { column: "loc".into(), filter_fields: vec![] } }],
            valid_mode: true.into(), expires: false, primary_key: vec!["_id".into()], place_by: None,
        };
        let area = SpatialArea::Near { lon: F64(0.0), lat: F64(0.0), radius_m: F64(1.0) };
        let query = Query {
            predicate: Predicate {
                table: def.table.clone(), places: [vec![2]].into(), families: BTreeSet::new(), valid: ValidSelect::All,
                filter: Some(Filter::Spatial { column: "loc".into(), area: area.clone() }),
            },
            shape: Shape::Count, staged: Default::default(), section_after: None,
        };
        let mut probe = SpatialProbe::for_filter(&def, &query, "geo", &area).unwrap();
        for _ in 1..MAX_SPATIAL_CANDIDATES { probe.charge_candidate().unwrap(); }
        let version = VersionId { iid: [1; 16], system_from: 1, version: 1, ordinal: 0 };
        let hidden = VersionId { version: 2, ..version };
        let other = VersionId { version: 3, ..version };
        let slice = |from| Row {
            id: vec![1], place: vec![2], valid: ValidTime { from, to: Some(from + 1) },
            expires: None, units: Default::default(), columns: Default::default(),
        };
        let mut budget = Workspace::default();
        budget.charge(17).unwrap();
        let run = |probe: &mut SpatialProbe<'_>, budget: &mut Workspace| {
            let before = budget.charged();
            let nominated = [(slice(1).key(), [version, hidden].into())].into();
            let batch = vec![vec![
                (version, (slice(1), AdapterOrigin::Staged)), (hidden, (slice(2), AdapterOrigin::Staged)),
                (version, (slice(3), AdapterOrigin::Staged)), (other, (slice(4), AdapterOrigin::Staged)),
            ]];
            budget.charge(1024 + 4 * slice(1).held_bytes() as u64).unwrap();
            retain_batch(probe, nominated, batch, |row| row.valid.from != 2, budget, before)
        };
        let kept = run(&mut probe, &mut budget).unwrap();
        assert_eq!(kept[0].len(), 2);
        let held = 17 + 2 * slice(1).held_bytes() as u64;
        assert_eq!(budget.charged(), held);
        assert!(run(&mut probe, &mut budget).is_err());
        assert_eq!(budget.charged(), held);
    }
}
