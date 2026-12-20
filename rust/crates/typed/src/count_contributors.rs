//! Redeems the admitted occurrences of a held Count under the ordinary typed read capture.

use std::{collections::{BTreeMap, BTreeSet}, mem::size_of};

use rtdb_index::{projection::VersionId, read_token::{AnswerReadToken, TokenPayload}};
use rtdb_value::{coord::{Cut, TimedCut}, error::Result, labels::{ReaderScope, RowAccess}};
use serde::{Deserialize, Serialize};

use crate::{
    filter::WitnessSelection,
    model::{Defined, Row, Value},
    query::{AggregateFragment, Answer, Query, SectionCursor, SectionPosition, Shape},
    read::{AdapterOrigin, Admission, SectionSource, TypedAnswer, admitted_staged_rows},
    recorded_answer::RecordedAnswer,
    seek,
};

/// A held count is redeemed alone at the exact cut of the observation.
pub fn redemption(queries: &[Query], exact: bool) -> Result<Option<(&Query, &Request)>> {
    match queries {
        [query @ Query { shape: Shape::CountContributors(request), .. }] if exact => Ok(Some((query, request))),
        _ if queries.iter().any(|q| matches!(q.shape, Shape::CountContributors(_))) => Err(AnswerReadToken::invalid()),
        _ => Ok(None),
    }
}

pub const PAGE_OCCURRENCES: usize = 128;
pub const PAGE_BYTES: usize = 1 << 20;

/// The existing authenticated held-answer pair, with a metadata projection and an occurrence offset.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Request {
    pub handle: Vec<u8>,
    pub answer_recipe: Vec<u8>,
    pub columns: BTreeSet<String>,
    pub offset: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Occurrence {
    pub version: VersionId,
    pub database: Option<[u8; 16]>,
    pub position: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Contributor {
    pub id: Vec<u8>,
    pub place: Vec<u8>,
    pub label: Option<Vec<u8>>,
    pub units: BTreeSet<Vec<u8>>,
    pub valid: crate::model::ValidTime,
    pub columns: BTreeMap<String, Value>,
    /// Only a retained committed input can authorize strict occurrence reuse.
    pub occurrence: Option<Occurrence>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Page {
    pub contributors: Vec<Contributor>,
    pub next_offset: Option<u64>,
}

type Selected = (Row, Option<Occurrence>);

fn primary((row, occurrence): &Selected) -> (usize, &[u8], &[u8], i64, Option<i64>, &Option<Occurrence>) {
    (row.place.len(), &row.place, &row.id, row.valid.from, row.valid.to, occurrence)
}

/// Retain the shorter enclosing prefix or suffix. Every discarded half
/// has enough better candidates to stay outside the page forever.
struct PageWindow {
    rows: Vec<Selected>,
    remaining: usize,
    keep: usize,
    reverse: bool,
    width: usize,
}

impl PageWindow {
    fn new(count: u64, offset: u64, budget: &mut impl Admission) -> Result<Self> {
        let count = usize::try_from(count).map_err(|_| AnswerReadToken::invalid())?;
        let offset = usize::try_from(offset).map_err(|_| AnswerReadToken::invalid())?;
        let suffix = count.checked_sub(offset).ok_or_else(AnswerReadToken::invalid)?;
        let width = suffix.min(PAGE_OCCURRENCES);
        let prefix = offset + width;
        let keep = prefix.min(suffix);
        let capacity = keep.saturating_mul(2).min(count);
        let bytes = capacity.checked_mul(size_of::<Selected>()).ok_or_else(AnswerReadToken::invalid)?;
        if bytes > isize::MAX as usize { return Err(AnswerReadToken::invalid()); }
        if bytes != 0 { budget.charge(bytes as u64)?; }
        Ok(Self { rows: Vec::with_capacity(capacity), remaining: count, keep, reverse: suffix < prefix, width })
    }

    fn push(&mut self, row: Selected) -> Result<()> {
        self.remaining = self.remaining.checked_sub(1).ok_or_else(AnswerReadToken::invalid)?;
        if self.keep == 0 { return Ok(()); }
        if self.rows.len() == self.rows.capacity() { self.trim(); }
        self.rows.push(row);
        Ok(())
    }

    fn trim(&mut self) {
        if self.rows.len() <= self.keep { return; }
        let reverse = self.reverse;
        self.rows.select_nth_unstable_by(self.keep, |a, b| {
            let order = primary(a).cmp(&primary(b));
            if reverse { order.reverse() } else { order }
        });
        self.rows.truncate(self.keep);
    }

    fn finish(mut self) -> Result<impl Iterator<Item = Selected>> {
        if self.remaining != 0 { return Err(AnswerReadToken::invalid()); }
        self.trim();
        let start = if self.reverse { 0 } else { self.keep - self.width };
        if start > 0 {
            self.rows.select_nth_unstable_by(start, |a, b| primary(a).cmp(&primary(b)));
        } else if self.width < self.keep {
            self.rows.select_nth_unstable_by(self.width, |a, b| primary(a).cmp(&primary(b)));
        }
        self.rows[start..start + self.width].sort_unstable_by(|a, b| primary(a).cmp(&primary(b)));
        Ok(self.rows.into_iter().skip(start).take(self.width))
    }
}

/// Prepare the original operation from its authenticated recipe.
/// The caller echoes the predicate so membership routing uses the original selectors.
pub fn query_at(observation: &RecordedAnswer, request: &Query, cut: Cut, incarnation: u64, scope: &ReaderScope) -> Result<Query> {
    let witness = observation.witness();
    witness.check_context(cut.database_id(), incarnation, scope).map_err(|_| AnswerReadToken::invalid())?;
    let recipe = observation.query();
    if witness.cut().basis != cut
        || !matches!(recipe.shape, Shape::Count | Shape::CompleteCount)
        || WitnessSelection::from(&request.predicate) != *witness.selection()
        || request.predicate.row_filter() != recipe.predicate.row_filter()
        || request.staged != recipe.staged || request.section_after != recipe.section_after
    {
        return Err(AnswerReadToken::invalid());
    }
    Ok(Query { shape: recipe.shape.clone(), ..request.clone() })
}

/// An admitted held cursor carries its original position into the current erasure context.
pub fn rebind_cursor<S: SectionSource>(
    source: &S, def: &Defined, scope: &ReaderScope, erasures: [u8; 32], incarnation: u64, query: &mut Query,
) -> Result<()> {
    if query.section_after.is_none() { return Ok(()); }
    let table = query.predicate.table.table_ref();
    let visibility = source.visibility_column(&table);
    let labels = match scope.for_table(visibility.is_some()) {
        RowAccess::All => None,
        RowAccess::Labels(labels) => Some((visibility.ok_or_else(AnswerReadToken::invalid)?, labels)),
        RowAccess::Hidden => return Err(AnswerReadToken::invalid()),
    };
    let plan = seek::aggregate_index(&def.def, query, labels).ok_or_else(AnswerReadToken::invalid)?;
    let section = crate::index_projection::section_key(&def.def, plan.name, source.generation(&table))
        .ok_or_else(AnswerReadToken::invalid)?;
    let context = SectionCursor::context(query, &section, scope.read_fingerprint(), erasures, incarnation);
    query.section_after.as_mut().expect("authenticated section cursor").context = context;
    Ok(())
}

/// A projection rebuilt on the pinned cut completes under the same scoped, masked row source.
pub async fn page<S: SectionSource>(
    source: &S, defined: &Defined, budget: &mut S::Budget, scope: &ReaderScope, query: &Query,
    cut: TimedCut, answer: &TypedAnswer, observation: &RecordedAnswer, request: &Request,
) -> Result<Page> {
    let witness = observation.witness();
    if witness.cut() != cut { return Err(AnswerReadToken::invalid()); }
    let original = Query { section_after: observation.query().section_after.clone(), ..query.clone() };
    let replay = RecordedAnswer::capture(cut, witness.incarnation(), scope, &original, answer)?
        .ok_or_else(AnswerReadToken::invalid)?;
    if !observation.same_count_selection(&replay) { return Err(AnswerReadToken::invalid()); }
    if request.columns.iter().any(|name| defined.def.column(name).is_none()) {
        return Err(AnswerReadToken::invalid());
    }
    let (count, resume) = match &answer.answer {
        Answer::Count(count) => (*count, None),
        Answer::SectionAggregate { fragment: AggregateFragment::Count(count), resume } => (*count, resume.as_ref()),
        _ => return Err(AnswerReadToken::invalid()),
    };
    let table = &query.predicate.table;
    let table_ref = table.table_ref();
    let visibility = source.visibility_column(&table_ref);
    let access = scope.for_table(visibility.is_some());
    let lower = frontier(query.section_after.as_ref());
    let upper = frontier(resume);
    let order = if lower.is_some() || upper.is_some() {
        let labels = match access {
            RowAccess::All => None,
            RowAccess::Labels(labels) => Some((visibility.ok_or_else(AnswerReadToken::invalid)?, labels)),
            RowAccess::Hidden => return Err(AnswerReadToken::invalid()),
        };
        let plan = seek::aggregate_index(&defined.def, query, labels).ok_or_else(AnswerReadToken::invalid)?;
        Some(seek::ordered_indexes(&defined.def).find(|(name, _)| *name == plan.name)
            .ok_or_else(AnswerReadToken::invalid)?.1)
    } else {
        None
    };
    let mut selected = PageWindow::new(count, request.offset, budget)?;
    let scratch = (selected.rows.capacity() * size_of::<Selected>()) as u64;
    if access != RowAccess::Hidden {
        for (version, (row, origin)) in observation.admitted_data_rows(source, defined, budget).await? {
            if row.live_at(cut.system_time.0) && access.admits(visibility.and_then(|column| row.visibility_label(column)))
                && query.predicate.matches(&row) && (query.staged.is_empty() || !query.staged.edits(&row.key()))
                && in_fragment(&row, order, lower, upper)?
            {
                let AdapterOrigin::Committed { database, position } = origin else { return Err(AnswerReadToken::invalid()); };
                if !observation.erasure().contains_version(&table_ref, &version) {
                    return Err(AnswerReadToken::invalid());
                }
                selected.push((row, Some(Occurrence { version, database, position })))?;
            }
        }
        for row in admitted_staged_rows(&query.staged, witness.cut().system_time, access, visibility).filter(|row| query.predicate.matches(row)) {
            if !in_fragment(row, order, lower, upper)? { continue; }
            budget.charge(row.held_bytes() as u64)?;
            selected.push((row.clone(), None))?;
        }
    }
    let mut contributors = Vec::new();
    let mut bytes = 0usize;
    for (row, occurrence) in selected.finish()? {
        let mut size = size_of::<Contributor>().saturating_add(row.id.len()).saturating_add(row.place.len());
        let label = visibility.and_then(|column| row.visibility_label(column)).map(<[u8]>::to_vec);
        size = size.saturating_add(label.as_ref().map_or(0, Vec::len));
        let units = row.units;
        size = units.iter().fold(size, |size, unit| size.saturating_add(size_of::<Vec<u8>>()).saturating_add(unit.len()));
        let mut columns = BTreeMap::new();
        for (name, value) in row.columns.into_iter().filter(|(name, _)| request.columns.contains(name)) {
            let encoded = bincode::serialized_size(&value).map_err(|_| AnswerReadToken::invalid())?;
            let encoded = usize::try_from(encoded).map_err(|_| AnswerReadToken::invalid())?;
            size = size.saturating_add(size_of::<(String, Value)>()).saturating_add(name.len().saturating_mul(2)).saturating_add(encoded.saturating_mul(4));
            columns.insert(name, value);
        }
        if size > PAGE_BYTES && contributors.is_empty() { return Err(AnswerReadToken::invalid()); }
        if bytes.saturating_add(size) > PAGE_BYTES { break; }
        budget.charge(size as u64)?;
        bytes += size;
        contributors.push(Contributor { id: row.id, place: row.place, label, units, valid: row.valid, columns, occurrence });
    }
    budget.release(scratch);
    let next = request.offset.checked_add(contributors.len() as u64).ok_or_else(AnswerReadToken::invalid)?;
    Ok(Page { contributors, next_offset: (next < count).then_some(next) })
}

fn frontier(cursor: Option<&SectionCursor>) -> Option<&[u8]> {
    match cursor {
        Some(SectionCursor { position: SectionPosition::Aggregate { next }, .. }) => Some(next),
        _ => None,
    }
}

fn in_fragment(row: &Row, order: Option<&[String]>, lower: Option<&[u8]>, upper: Option<&[u8]>) -> Result<bool> {
    let Some(order) = order else { return Ok(true); };
    let key = seek::ordered_row_key(order, row).ok_or_else(AnswerReadToken::invalid)?;
    Ok(lower.is_none_or(|lower| key.as_slice() >= lower) && upper.is_none_or(|upper| key.as_slice() < upper))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{model::ValidTime, workspace::Workspace};

    fn selected(n: u64) -> Selected {
        let row = Row {
            id: vec![(n % 17) as u8], place: vec![1; (n % 3 + 1) as usize],
            units: BTreeSet::new(), valid: ValidTime::ALWAYS, expires: None, columns: BTreeMap::new(),
        };
        let version = VersionId { iid: [1; 16], system_from: 2, version: 3, ordinal: n };
        (row, Some(Occurrence { version, database: None, position: 3 }))
    }

    #[test]
    fn retained_windows_match_full_order_at_both_ends_and_across_ties() {
        let mut ordered: Vec<_> = (0..1001).map(selected).collect();
        ordered.sort_by(|a, b| primary(a).cmp(&primary(b)));
        for offset in [0, 1, 128, 436, 437, 512, 872, 873, 999, 1000, 1001] {
            let mut budget = Workspace::default();
            let mut window = PageWindow::new(1001, offset, &mut budget).unwrap();
            for n in (0..1001).rev() { window.push(selected(n)).unwrap(); }
            let page: Vec<_> = window.finish().unwrap().collect();
            let start = offset as usize;
            assert_eq!(page, ordered[start..(start + PAGE_OCCURRENCES).min(1001)]);
        }
    }

    #[test]
    fn cardinality_and_scratch_fail_before_any_page_is_returned() {
        let mut budget = Workspace::default();
        assert!(PageWindow::new(1, 2, &mut budget).is_err());
        assert!(PageWindow::new(1, 0, &mut Workspace::new(0)).is_err());
        let mut short = PageWindow::new(2, 2, &mut budget).unwrap();
        short.push(selected(0)).unwrap();
        assert!(short.finish().is_err());
        let mut long = PageWindow::new(1, 0, &mut budget).unwrap();
        long.push(selected(0)).unwrap();
        assert!(long.push(selected(1)).is_err());
    }
}
