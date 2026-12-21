//! Redeems the admitted occurrences of a held Count under the ordinary typed read capture.

use std::{collections::{BTreeMap, BTreeSet}, mem::size_of, num::NonZeroUsize};

use rtdb_index::{projection::VersionId, read_token::{AnswerReadToken, TokenPayload}};
use rtdb_value::{coord::{Cut, TimedCut}, error::Result, id::TableRef, labels::{ReaderScope, RowAccess}};
use serde::{Deserialize, Serialize};

use crate::{
    filter::WitnessSelection,
    model::{Defined, Row, Value},
    query::{AggregateFragment, Answer, Query, SectionCursor, SectionPosition, Shape},
    read::{AdapterOrigin, Admission, PrimaryWalk, RowRange, SectionSource, TypedAnswer, admitted_staged_rows, primary_cmp},
    recorded_answer::RecordedAnswer,
    seek,
};

mod cursor;

/// A held count is redeemed alone at the exact cut of the observation.
pub fn redemption(queries: &[Query], exact: bool) -> Result<Option<(&Query, &Request)>> {
    match queries {
        [query @ Query { shape: Shape::CountContributors(request), .. }] if exact => Ok(Some((query, request))),
        _ if queries.iter().any(|q| matches!(q.shape, Shape::CountContributors(_))) => Err(AnswerReadToken::invalid()),
        _ => Ok(None),
    }
}

/// Redemption resumes after a delivered [`Position`]. The name changed with the cursor, so a
/// client of the earlier offset form, whose fields a peer would ignore, refuses instead of
/// reading a first page as the whole count.
pub const FEATURE: &str = "typed.count-contributor-cursor";
pub use cursor::{PAGE_OCCURRENCES, Position, admits_page};
pub const PAGE_BYTES: usize = 1 << 20;
/// Live storage keys one window of the redemption walk visits.
const WALK_KEYS: NonZeroUsize = match NonZeroUsize::new(PAGE_OCCURRENCES + 1) { Some(keys) => keys, None => unreachable!() };

/// The existing authenticated held-answer pair, with a metadata projection and the position after which to resume.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Request {
    pub handle: Vec<u8>,
    pub answer_recipe: Vec<u8>,
    pub columns: BTreeSet<String>,
    /// Absent for the first page. Echo [`Page::next`] thereafter.
    pub after: Option<Position>,
}

impl Position {
    /// Whether a row sorts strictly after this position.
    fn precedes(&self, row: &Row) -> bool {
        cursor::precedes(&self.key, self.valid_from, &row.key(), row.valid.from)
    }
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
    /// Present while contributors remain after this page.
    pub next: Option<Position>,
}

type Selected = (Row, Option<Occurrence>);

fn primary((row, _): &Selected) -> (usize, &[u8], &[u8], i64) {
    (row.place.len(), &row.place, &row.id, row.valid.from)
}

/// The occurrence of an admitted committed row, which the held observation's erasure custody must name.
fn committed(observation: &RecordedAnswer, table: &TableRef, version: VersionId, origin: AdapterOrigin) -> Result<Occurrence> {
    let AdapterOrigin::Committed { database, position } = origin else { return Err(AnswerReadToken::invalid()); };
    if !observation.erasure().contains_version(table, &version) {
        return Err(AnswerReadToken::invalid());
    }
    Ok(Occurrence { version, database, position })
}

/// Storage ranges of the selected places from `start` on, in the order the walk must seek them.
fn place_ranges(places: &BTreeSet<Vec<u8>>, start: Option<&[u8]>) -> Vec<RowRange> {
    let mut ranges: Vec<_> = places.iter().map(|place| {
        let (mut lower, upper) = seek::place_rows(place);
        if let Some(start) = start && lower.as_slice() < start { start.clone_into(&mut lower); }
        RowRange { place: Some(place.clone()), keys: (lower, upper), reverse: false }
    }).filter(|range| range.keys.1.is_empty() || range.keys.0 < range.keys.1).collect();
    ranges.sort_unstable_by(|left, right| left.keys.0.cmp(&right.keys.0));
    ranges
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
/// A page walks the selected places in storage order from its cursor, window by window, until it
/// holds one contributor past the page or the selection ends. Unit selections replay the whole unit.
/// Only a chain starting at the first page and echoing every next position establishes coverage.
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
    let after = request.after.as_ref();
    if let Some(after) = after {
        let row_key = rtdb_value::place::split_key(&after.key).is_some_and(|(place, id)| !place.is_empty() && !id.is_empty());
        if !row_key { return Err(AnswerReadToken::invalid()); }
    }
    let delivered = cursor::initial(count, after.map(|at| at.delivered)).ok_or_else(AnswerReadToken::invalid)?;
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
    let past = |row: &Row| after.is_none_or(|after| after.precedes(row));
    let mut selected: Vec<Selected> = Vec::new();
    // Whether every selected row after the cursor has been seen.
    let mut exhausted = true;
    if access != RowAccess::Hidden {
        let collect = |selected: &mut Vec<Selected>, version, row: Row, origin| {
            let readable = row.live_at(cut.system_time.0) && access.admits(visibility.and_then(|column| row.visibility_label(column)));
            cursor::collect(selected, row, readable,
                |row| query.predicate.matches(row) && (query.staged.is_empty() || !query.staged.edits(&row.key())) && past(row),
                |row| in_fragment(row, order, lower, upper),
                || committed(observation, &table_ref, version, origin),
            )
        };
        let mut staged = Vec::new();
        for row in admitted_staged_rows(&query.staged, witness.cut().system_time, access, visibility).filter(|row| query.predicate.matches(row)) {
            if !past(row) || !in_fragment(row, order, lower, upper)? { continue; }
            budget.charge(row.held_bytes() as u64)?;
            staged.push(row.clone());
        }
        staged.sort_unstable_by(|left, right| primary_cmp(false, &left.key(), left.valid.from, (&right.key(), Some(right.valid.from))));
        if crate::read::query_unit(query).is_some() {
            // A unit's rows can lie at any place: replay them all and keep those after the cursor.
            for (version, (row, origin)) in observation.admitted_data_rows(source, defined, budget).await? {
                collect(&mut selected, version, row, origin)?;
            }
        } else {
            let places = observation.selected_places(source, budget).await?;
            let mut ranges = place_ranges(&places, after.map(|after| after.key.as_slice()));
            while !ranges.is_empty() {
                let (rows, settled) = {
                    let mut walk = PrimaryWalk::new(&ranges, WALK_KEYS)?;
                    let window = source.primary_rows(defined, &mut walk, query.predicate.valid, Some(cut.system_time), budget).await?;
                    let settled = if walk.unresolved()? {
                        Some(walk.frontier().ok_or_else(AnswerReadToken::invalid)?.to_vec())
                    } else {
                        None
                    };
                    (window.into_rows(), settled)
                };
                for (version, (row, origin)) in rows {
                    collect(&mut selected, version, row, origin)?;
                }
                let Some(settled) = settled else { break };
                // Every candidate through the settled key is known: the walk's and the staged overlay's.
                let overlay = staged.partition_point(|row| row.key().as_slice() <= settled.as_slice());
                if selected.len().saturating_add(overlay) > PAGE_OCCURRENCES {
                    staged.truncate(overlay);
                    exhausted = false;
                    break;
                }
                let resume = seek::after_row(&settled);
                for range in &mut ranges {
                    if range.keys.0 < resume { range.keys.0.clone_from(&resume); }
                }
                ranges.retain(|range| range.keys.1.is_empty() || range.keys.0 < range.keys.1);
            }
        }
        selected.extend(staged.into_iter().map(|row| (row, None)));
    }
    selected.sort_unstable_by(|left, right| primary(left).cmp(&primary(right)));
    let (taken, bytes) = cursor::fill(&selected, PAGE_BYTES as u64, |(row, _)| {
        projected_bytes(row, visibility, &request.columns)
    })?.ok_or_else(AnswerReadToken::invalid)?;
    let more = !exhausted || taken < selected.len();
    if bytes != 0 { budget.charge(bytes)?; }
    let mut contributors = Vec::with_capacity(taken);
    for (row, occurrence) in selected.into_iter().take(taken) {
        let label = visibility.and_then(|column| row.visibility_label(column)).map(<[u8]>::to_vec);
        let columns = row.columns.into_iter().filter(|(name, _)| request.columns.contains(name)).collect();
        contributors.push(Contributor { id: row.id, place: row.place, label, units: row.units, valid: row.valid, columns, occurrence });
    }
    let prior = after.map(|at| (at.key.as_slice(), at.valid_from));
    let next = match cursor::finish(count, delivered, prior, &contributors, more, |item| {
        (rtdb_value::place::row_key(&item.place, &item.id), item.valid.from)
    }) {
        cursor::End::Invalid => return Err(AnswerReadToken::invalid()),
        cursor::End::Complete => None,
        cursor::End::More(key, valid_from, delivered) => Some(Position { key, valid_from, delivered }),
    };
    Ok(Page { contributors, next })
}

/// Projected working bytes, including names and encoding allowance. The
/// probe borrows even the first row that cannot be admitted to this page.
fn projected_bytes(row: &Row, visibility: Option<&str>, columns: &BTreeSet<String>) -> Result<u64> {
    let mut size = size_of::<Contributor>().saturating_add(row.id.len()).saturating_add(row.place.len());
    let label = visibility.and_then(|column| row.visibility_label(column));
    size = size.saturating_add(label.map_or(0, <[u8]>::len));
    for unit in &row.units {
        size = size.saturating_add(size_of::<Vec<u8>>()).saturating_add(unit.len());
    }
    for (name, value) in &row.columns {
        if !columns.contains(name) { continue; }
        let encoded = bincode::serialized_size(value).map_err(|_| AnswerReadToken::invalid())?;
        let encoded = usize::try_from(encoded).map_err(|_| AnswerReadToken::invalid())?;
        size = size.saturating_add(size_of::<(String, Value)>()).saturating_add(name.len().saturating_mul(2)).saturating_add(encoded.saturating_mul(4));
    }
    Ok(size as u64)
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
    Ok(cursor::in_fragment(&key, lower, upper))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::ValidTime;
    use rtdb_value::place::row_key;

    fn row(place: &[u8], id: &[u8], from: i64) -> Row {
        Row {
            id: id.to_vec(), place: place.to_vec(), units: BTreeSet::new(),
            valid: ValidTime::new(from, None).unwrap(), expires: None, columns: BTreeMap::new(),
        }
    }

    fn at(row: &Row, delivered: u64) -> Position {
        Position { key: row.key(), valid_from: row.valid.from, delivered }
    }

    #[test]
    fn a_terminal_count_cannot_hide_a_duplicate_or_a_cursor_regression() {
        let earlier = row(&[3], &[4], -2);
        let later = row(&[3], &[4], -1);
        let project = |r: &&Row| (r.key(), r.valid.from);
        for pair in [[&earlier, &earlier], [&later, &earlier]] {
            assert!(matches!(cursor::finish(2, 0, None, &pair, false, project), cursor::End::Invalid));
        }
        let cursor::End::More(key, from, delivered) = cursor::finish(2, 0, None, &[&earlier], true, project) else {
            panic!("the earlier valid start must leave a successor");
        };
        assert_eq!((&key, from, delivered), (&earlier.key(), -2, 1));
        let prior = Some((key.as_slice(), from));
        assert!(matches!(cursor::finish(2, delivered, prior, &[&earlier], false, project), cursor::End::Invalid));
        assert!(matches!(cursor::finish(2, delivered, prior, &[&later], false, project), cursor::End::Complete));
    }

    #[test]
    fn projected_pages_echo_the_entire_sender_position() {
        let first = row(&[3], &[4], -2);
        let last = row(&[3], &[4], -1);
        let other = row(&[3], &[5], -2);
        let project = |r: &&Row| (r.key(), r.valid.from);
        let after = at(&first, 1);
        assert!(admits_page(2, None, &[&first], Some(&after), project));
        assert!(admits_page(2, Some(&after), &[&last], None, project));
        assert!(!admits_page(2, Some(&after), &[&first], None, project));
        assert!(!admits_page(2, None, &[&first], None, project));
        for wrong in [at(&last, 1), at(&other, 1), at(&first, 2)] {
            assert!(!admits_page(2, None, &[&first], Some(&wrong), project));
        }
    }

    #[test]
    fn contributors_share_one_page_budget_and_can_spend_the_last_byte() {
        let remaining = cursor::spend(PAGE_BYTES as u64, PAGE_BYTES as u64 - 1).unwrap();
        assert_eq!(cursor::spend(remaining, 2), None);
        assert_eq!(cursor::spend(remaining, 1), Some(0));
        assert_eq!(cursor::spend(0, 1), None);
        assert_eq!(cursor::spend(u64::MAX, u64::MAX), Some(0));
    }

    #[test]
    fn measurement_stops_at_the_first_unaffordable_occurrence_or_the_row_cap() {
        let cost = |size: &u64| if *size == u64::MAX { Err("measurement") } else { Ok(*size) };
        assert_eq!(cursor::fill(&[], 3, cost), Ok(Some((0, 0))));
        assert_eq!(cursor::fill(&[4, u64::MAX], 3, cost), Ok(None));
        assert_eq!(cursor::fill(&[1, 2, 0, 1, u64::MAX], 3, cost), Ok(Some((3, 3))));
        assert_eq!(cursor::fill(&[1, u64::MAX], 3, cost), Err("measurement"));
        let mut capped = vec![0; PAGE_OCCURRENCES];
        capped.push(u64::MAX);
        assert_eq!(cursor::fill(&capped, 0, cost), Ok(Some((PAGE_OCCURRENCES, 0))));
    }

    #[test]
    fn count_progress_cannot_wrap_or_continue_after_completion() {
        assert_eq!(cursor::through(0, 0, 0, false), Some(0));
        assert_eq!(cursor::through(2, 0, 0, true), None);
        assert_eq!(cursor::through(2, 0, 1, false), None);
        assert_eq!(cursor::through(u64::MAX, u64::MAX - 1, 2, false), None);
        assert_eq!(cursor::through(u64::MAX, u64::MAX - 1, 1, true), None);
        assert_eq!(cursor::through(u64::MAX, u64::MAX - 1, 1, false), Some(u64::MAX));
    }

    #[test]
    fn a_position_resumes_in_primary_order_across_place_lengths_id_prefixes_and_valid_starts() {
        let mut rows: Vec<Selected> = [
            row(&[2], &[1], 0), row(&[1, 1], &[0], 0), row(&[1], &[1, 0], 0), row(&[1], &[1], 5),
            row(&[1], &[1], -5), row(&[0xff], &[0], 0), row(&[1], &[2], 0),
        ].into_iter().map(|row| (row, None)).collect();
        rows.sort_by(|left, right| primary(left).cmp(&primary(right)));
        for (number, (earlier, _)) in rows.iter().enumerate() {
            let position = at(earlier, number as u64 + 1);
            assert!(!position.precedes(earlier));
            for (later, _) in &rows[number + 1..] {
                assert!(position.precedes(later));
                assert!(!at(later, 1).precedes(earlier));
            }
        }
    }

    #[test]
    fn place_ranges_follow_storage_order_and_begin_at_the_cursor_key() {
        let places = BTreeSet::from([vec![1, 1], vec![2], vec![3]]);
        let whole: Vec<_> = place_ranges(&places, None).into_iter().map(|range| range.place.unwrap()).collect();
        assert_eq!(whole, [vec![2], vec![3], vec![1, 1]]);

        let start = row_key(&[3], &[5]);
        let resumed = place_ranges(&places, Some(&start));
        assert_eq!(resumed.iter().map(|range| range.place.clone().unwrap()).collect::<Vec<_>>(), [vec![3], vec![1, 1]]);
        assert_eq!(resumed[0].keys, (start, seek::place_rows(&[3]).1));
        assert_eq!(resumed[1].keys, seek::place_rows(&[1, 1]));
        assert!(PrimaryWalk::new(&resumed, WALK_KEYS).is_ok());
    }
}
