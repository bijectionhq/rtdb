//! A spatial predicate nominates row versions. Only the resolved images decide the answer.
//! A count, group or independently ordered page depends on the entire cover, including empty ranges.

use super::{
    AccessPath, AdapterOrigin, AdapterRow, Admission, Answer, AnswerErasure, BTreeSet, Defined, KeyRanges,
    PhysicalStrategy, PlanDomain, PlanReceipt, Query, QueryWork, ReadFootprint, Result, Row, RowEvidence,
    SectionSource, SelectionBasis, Shape, Sought, SpatialProbe, Timestamp, VersionId, held_range_bytes,
    index, invalid_predicate, range_footprint, require_point_groups, row_answer_bounded,
    row_key, section_key,
};
use std::collections::{BTreeMap, btree_map::Entry};

type Candidates = Vec<Vec<(VersionId, AdapterRow)>>;

async fn candidates<S: SectionSource>(
    source: &S, defined: &Defined, query: &Query, places: &BTreeSet<Vec<u8>>, now: Timestamp,
    budget: &mut S::Budget, work: Option<&mut QueryWork>,
) -> Result<(Candidates, Option<ReadFootprint>)> {
    let predicate = &query.predicate;
    let Some((index, area)) = index::spatial_filter(&defined.def, predicate) else {
        if let Some(work) = work {
            work.path(AccessPath::PlaceSeek, None);
            work.set_plan(PlanReceipt::new(PlanDomain::Scan, PhysicalStrategy::PlaceScan, SelectionBasis::OnlyLegalCandidate));
        }
        let ranges = places.iter().map(|place| index::place_rows(place)).collect();
        return Ok((source.rows(defined, ranges, None, budget).await?, None));
    };
    let probe = SpatialProbe::for_filter(&defined.def, query, index, area).map_err(invalid_predicate)?;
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
    let mut nominated = BTreeMap::<Vec<u8>, BTreeSet<VersionId>>::new();
    if !ranges.is_empty() {
        let sought = KeyRanges::of(&ranges);
        let sections = source.sections(&key, &sought, &[], budget).await?;
        let held = Sought::new(sought, sections)?;
        let reads = held.reads();
        for range in &ranges {
            for entry in probe.entries(reads.at(range)?, range, now.0) {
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
                if !versions.contains(&entry.version) {
                    budget.charge(size_of::<VersionId>() as u64)?;
                    versions.insert(entry.version);
                }
            }
        }
    }
    let points = nominated.keys().map(|key| index::row_point(key)).collect();
    let mut groups = source.rows(defined, points, None, budget).await?;
    require_point_groups(nominated.keys().map(Vec::as_slice), &groups)?;
    for (group, versions) in groups.iter_mut().zip(nominated.into_values()) {
        group.retain(|(version, _)| versions.contains(version));
    }
    Ok((groups, Some(range_footprint(predicate, key, ranges))))
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn answer<S: SectionSource>(
    source: &S, defined: &Defined, query: &Query, places: &BTreeSet<Vec<u8>>, now: Timestamp, additions: &[&Row],
    budget: &mut S::Budget, mut work: Option<&mut QueryWork>, max_page_bytes: Option<u64>,
) -> Result<(Answer<AdapterRow>, Option<ReadFootprint>, Option<RowEvidence>, Option<Timestamp>)> {
    let (mut groups, footprint) = candidates(source, defined, query, places, now, budget, work.as_deref_mut()).await?;
    let predicate = &query.predicate;
    let table = predicate.table.table_ref();
    let capture = matches!(query.shape, Shape::Rows { .. })
        || (matches!(query.shape, Shape::Count) && query.staged.is_empty() && predicate.closed_places().is_some());
    let mut erasure = capture.then(AnswerErasure::default);
    // A cover already excluded edited keys before lookup. A place scan still holds them.
    let check_edits = footprint.is_none() && !query.staged.is_empty();
    for group in &mut groups {
        group.retain(|(_, (row, _))| predicate.valid.admits(&row.valid) && (!check_edits || !query.staged.edits(&row.key())));
    }
    let committed = groups.iter().flatten();
    let additions = additions.iter().copied().filter(|row| {
        predicate.valid.admits(&row.valid) && predicate.admits_place(&row.place)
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
