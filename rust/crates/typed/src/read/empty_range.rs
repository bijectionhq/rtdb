use std::collections::{BTreeMap, btree_map::Entry};

use rtdb_index::section::IndexRead;
use rtdb_index_witness::witness::DerivedFootprint;
use rtdb_value::{
    coord::{TimedCut, Version},
    error::{Anomaly, ForbiddenKind, Kind, Result},
    index_key::{KeyRange, KeyRanges},
    labels::ReaderScope,
};

use crate::{
    index_projection::section_key,
    model::{Defined, Value},
    query::{Answer, Query, ReadFootprint, Shape},
    seek::ordered_prefix,
    summary_witness::SummaryWitness,
};

use super::{AdapterRow, Admission, ReadSections, SectionSource, invalid_predicate};

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod occupied;

use occupied::Counted;

#[allow(clippy::too_many_arguments)]
pub(super) async fn answer<S: SectionSource>(
    source: &S, defined: &Defined, query: &Query, index: &str, after: Version, lower: &[u8], upper: &[u8],
    cut: TimedCut, budget: &mut S::Budget,
) -> Result<(Answer<AdapterRow>, Option<ReadFootprint>)> {
    let first = occupied::first_version(after.0, cut.basis.position())
        .ok_or_else(|| invalid_predicate("The empty-range interval must start below the answering version"))?;
    let place = query.predicate.places.first().ok_or_else(|| invalid_predicate("An empty range names one place"))?;
    let table = query.predicate.table.table_ref();
    let key = section_key(&defined.def, index, source.generation(&table))
        .ok_or_else(|| invalid_predicate("The hash index has no ordered section"))?;
    let bound = |hash: &[u8]| ordered_prefix(place, &[Value::Binary(hash.to_vec())]).map(|(lower, _)| lower)
        .ok_or_else(|| invalid_predicate("An empty-range bound is not orderable"));
    let range = (bound(lower)?, bound(upper)?);
    source.admit_empty_range_history(&key, &range, after).await?;
    let sections = source.sections(&key, &KeyRanges::from(&range), &[], budget).await?;
    let first_occupied = first_occupied(&sections.read(), &range, first, budget)?;
    let witness = occupied::witness_after(after.0, first_occupied.map(|at| at.0));
    let footprint = witness.map(|lower| ReadFootprint {
        derived: Some(DerivedFootprint::summary(key, vec![range], SummaryWitness::EmptyRange { after: Version(lower) })),
        ..(&query.predicate).into()
    });
    Ok((Answer::EmptyRange { first_occupied }, footprint))
}

pub(super) fn check_scope(shape: &Shape, scope: &ReaderScope) -> Result<()> {
    if occupied::scope_permits(matches!(shape, Shape::EmptyRange { .. }), scope == &ReaderScope::Unrestricted) {
        return Ok(());
    }
    let kind = Kind::Forbidden(ForbiddenKind::PermissionDenied);
    Err(Anomaly::from_code(kind.code(), "An empty-range witness requires complete row authority"))
}

fn first_occupied(
    read: &IndexRead<'_>, range: &KeyRange, first: u64, budget: &mut impl Admission,
) -> Result<Option<Version>> {
    let invalid_count = || Anomaly::from_code(crate::errors::ORDERED_SUMMARY, "The hash index has an invalid historical count");
    let rows = read.through(first).summary(range, 0).rows;
    let initial = Counted { at: first, rows };
    if let Some(at) = occupied::first_occupied(&[initial]).map_err(|_| invalid_count())? {
        return Ok(Some(Version(at)));
    }
    let mut commits = BTreeMap::<u64, i128>::new();
    for entry in read.signed_writes(range, first) {
        let rows = entry.signed_summary().rows;
        match commits.entry(entry.at) {
            Entry::Occupied(mut held) => *held.get_mut() += rows,
            Entry::Vacant(slot) => {
                budget.charge(2 * std::mem::size_of::<(u64, i128)>() as u64)?;
                slot.insert(rows);
            }
        }
    }
    let commits: Vec<_> = commits.into_iter().map(|(at, rows)| Counted { at, rows }).collect();
    occupied::first_occupied(&commits).map(|first| first.map(Version)).map_err(|_| invalid_count())
}
