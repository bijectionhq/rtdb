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

#[derive(Clone, Debug, PartialEq, Eq)]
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
    if request.offset > count { return Err(AnswerReadToken::invalid()); }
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
    let mut selected = Vec::new();
    if access != RowAccess::Hidden {
        for (version, (row, origin)) in observation.admitted_data_rows(source, defined, budget).await? {
            if query.predicate.matches(&row) && (query.staged.is_empty() || !query.staged.edits(&row.key()))
                && in_fragment(&row, order, lower, upper)?
            {
                let AdapterOrigin::Committed { database, position } = origin else { return Err(AnswerReadToken::invalid()); };
                if !observation.erasure().contains_version(&table_ref, &version) {
                    return Err(AnswerReadToken::invalid());
                }
                selected.push((row, Some(Occurrence { version, database, position })));
            }
        }
        for row in admitted_staged_rows(query, witness.cut().system_time, access, visibility).filter(|row| query.predicate.matches(row)) {
            budget.charge(row.held_bytes() as u64)?;
            selected.push((row.clone(), None));
        }
    }
    if selected.len() as u64 != count { return Err(AnswerReadToken::invalid()); }
    selected.sort_unstable_by(|(left, _), (right, _)| {
        (left.place.len(), &left.place, &left.id, left.valid.from)
            .cmp(&(right.place.len(), &right.place, &right.id, right.valid.from))
    });
    let mut contributors = Vec::new();
    let mut bytes = 0usize;
    for (row, occurrence) in selected.into_iter().skip(request.offset as usize).take(PAGE_OCCURRENCES) {
        let mut size = size_of::<Contributor>() + row.id.len() + row.place.len();
        let label = visibility.and_then(|column| row.visibility_label(column)).map(<[u8]>::to_vec);
        size += label.as_ref().map_or(0, Vec::len);
        let units = row.units;
        size = units.iter().fold(size, |size, unit| size.saturating_add(size_of::<Vec<u8>>() + unit.len()));
        let mut columns = BTreeMap::new();
        for (name, value) in row.columns.into_iter().filter(|(name, _)| request.columns.contains(name)) {
            let encoded = bincode::serialized_size(&value).map_err(|_| AnswerReadToken::invalid())? as usize;
            size = size.saturating_add(size_of::<(String, Value)>() + name.len().saturating_mul(2)).saturating_add(encoded.saturating_mul(4));
            columns.insert(name, value);
        }
        if size > PAGE_BYTES && contributors.is_empty() { return Err(AnswerReadToken::invalid()); }
        if bytes.saturating_add(size) > PAGE_BYTES { break; }
        budget.charge(size as u64)?;
        bytes += size;
        contributors.push(Contributor { id: row.id, place: row.place, label, units, valid: row.valid, columns, occurrence });
    }
    let next = request.offset + contributors.len() as u64;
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
