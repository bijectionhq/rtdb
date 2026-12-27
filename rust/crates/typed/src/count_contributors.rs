//! Redeems the admitted occurrences of a held Count under the ordinary typed read capture.

#[path = "count_contributors_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod count_contributors_step;
use count_contributors_step as step;

use std::{collections::{BTreeMap, BTreeSet}, convert::Infallible, num::NonZeroUsize};

use rtdb_index::{projection::VersionId, read_token::{AnswerReadToken, TokenPayload}};
use {rtdb_value::{coord::{Cut, TimedCut}, error::Result, id::TableRef}, rtdb_domain::scope::{ScopeFilter, RowAccess}};
use serde::{Deserialize, Serialize};

use crate::{
    filter::WitnessSelection, model::{Defined, Row, Value},
    query::{AggregateFragment, Answer, Query, SectionCursor, SectionPosition, Shape},
    read::{AdapterOrigin, PrimaryWalk, RowRange, SectionSource, TypedAnswer, admitted_staged_rows, owed_ranges, primary_cmp},
    recorded_answer::RecordedAnswer, seek,
};
use rtdb_budget::admission::Admission;

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod cursor;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod ascent;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod frame;
mod row;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
mod value_bytes;

use row::Projected;
pub(crate) use value_bytes::{shown_columns, shown_value};

/// A held count is redeemed alone at the exact cut of the observation.
pub fn redemption(queries: &[Query], exact: bool) -> Result<Option<(&Query, &Request)>> {
    let request = queries.iter().find_map(|query| match &query.shape {
        Shape::CountContributors(request) => Some((query, request)),
        _ => None,
    });
    step::redemption(queries.len(), exact, request).map_err(|()| AnswerReadToken::invalid())
}

/// Redemption resumes after a delivered [`Position`]. The name changed with the cursor, so a
/// client of the earlier offset form, whose fields a peer would ignore, refuses instead of
/// reading a first page as the whole count.
pub const FEATURE: &str = "typed.count-contributor-cursor";
pub use cursor::{PAGE_OCCURRENCES, Position, admits_page};
/// The most frame bytes one page carries. The transport's framing and [`Page::next`] are outside it.
pub const PAGE_BYTES: usize = 1 << 20;
/// Live storage keys one window of the redemption walk visits.
const WALK_KEYS: NonZeroUsize = NonZeroUsize::MIN.saturating_add(PAGE_OCCURRENCES);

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
    /// The exact bytes of this page's [`frames`], as its budget was charged.
    pub charge: u64,
}

type Selected = (Row, Option<Occurrence>);

fn primary((row, _): &Selected) -> (usize, &[u8], &[u8], i64) {
    step::primary_key(&row.place, &row.id, row.valid.from)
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
    let mut ranges: Vec<_> = places.iter()
        .map(|place| RowRange { place: Some(place.clone()), keys: seek::place_rows(place), reverse: false }).collect();
    // The key of the cursor stays, for its later valid slices.
    if let Some(start) = start { ranges = owed_ranges(&ranges, start, true); }
    ranges.sort_unstable_by(|left, right| left.keys.0.cmp(&right.keys.0));
    ranges
}

/// Prepare the original operation from its authenticated recipe.
/// The caller echoes the predicate so membership routing uses the original selectors.
pub fn query_at(observation: &RecordedAnswer, request: &Query, cut: Cut, incarnation: u64, scope: &ScopeFilter) -> Result<Query> {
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
    source: &S, def: &Defined, scope: &ScopeFilter, erasures: [u8; 32], incarnation: u64, query: &mut Query,
) -> Result<()> {
    if query.section_after.is_none() { return Ok(()); }
    let table = query.predicate.table.table_ref();
    let visibility = source.visibility_column(&table);
    let access = match scope.for_table(visibility.is_some()) {
        RowAccess::All => step::Scope::All,
        RowAccess::Labels(labels) => step::Scope::Labels(labels),
        RowAccess::Hidden => step::Scope::Hidden,
    };
    let labels = step::cursor_labels(visibility, access).map_err(|()| AnswerReadToken::invalid())?;
    let plan = seek::aggregate_index(&def.def, query, labels).ok_or_else(AnswerReadToken::invalid)?;
    let section = crate::index_projection::section_key(&def.def, plan.name, source.generation(&table))
        .ok_or_else(AnswerReadToken::invalid)?;
    let context = SectionCursor::context(query, &section, scope.read_fingerprint(), erasures, incarnation);
    if let Some(cursor) = &mut query.section_after { cursor.context = context; }
    Ok(())
}

/// A projection rebuilt on the pinned cut completes under the same scoped, masked row source.
/// A page walks the selected places in storage order from its cursor, window by window, until it
/// holds one contributor past the page or the selection ends. Unit selections replay the whole unit.
/// Only a chain starting at the first page and echoing every next position establishes coverage.
pub async fn page<S: SectionSource>(
    source: &S, defined: &Defined, budget: &mut S::Budget, scope: &ScopeFilter, query: &Query,
    cut: TimedCut, answer: &TypedAnswer, observation: &RecordedAnswer, request: &Request,
) -> Result<Page> {
    let (count, delivered, resume) = admit_replay(defined, scope, query, cut, answer, observation, request)?;
    let table_ref = query.predicate.table.table_ref();
    let visibility = source.visibility_column(&table_ref);
    let access = scope.for_table(visibility.is_some());
    let lower = frontier(query.section_after.as_ref());
    let upper = frontier(resume);
    let order = if lower.is_some() || upper.is_some() {
        let labels = step::cursor_labels(visibility, match access {
            RowAccess::All => step::Scope::All,
            RowAccess::Labels(labels) => step::Scope::Labels(labels),
            RowAccess::Hidden => step::Scope::Hidden,
        }).map_err(|()| AnswerReadToken::invalid())?;
        let plan = seek::aggregate_index(&defined.def, query, labels).ok_or_else(AnswerReadToken::invalid)?;
        Some(seek::ordered_indexes(&defined.def).find(|(name, _)| *name == plan.name)
            .ok_or_else(AnswerReadToken::invalid)?.1)
    } else {
        None
    };
    let tests = crate::filter::SpatialTests::new(&query.predicate).map_err(crate::read::invalid_predicate)?;
    let selection = Selection {
        query, observation, table: table_ref, visibility, access, after: request.after.as_ref(), order, lower, upper, tests,
    };
    let (selected, exhausted) = selection.read(source, defined, budget).await?;
    finish_page(selected, exhausted, count, delivered, visibility, request, budget)
}

fn admit_replay<'a>(
    defined: &Defined, scope: &ScopeFilter, query: &Query, cut: TimedCut,
    answer: &'a TypedAnswer, observation: &RecordedAnswer, request: &Request,
) -> Result<(u64, u64, Option<&'a SectionCursor>)> {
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
    let delivered = start_count(count, request.after.as_ref())?;
    Ok((count, delivered, resume))
}

fn start_count(count: u64, after: Option<&Position>) -> Result<u64> {
    if let Some(after) = after {
        let row_key = rtdb_value::place::split_key(&after.key).is_some_and(|(place, id)| step::cursor_address(place.len(), id.len()));
        if !row_key { return Err(AnswerReadToken::invalid()); }
    }
    cursor::initial(count, after.map(|at| at.delivered)).ok_or_else(AnswerReadToken::invalid)
}

/// One scoped fragment of the held count. Both row sources use its bounds and cursor.
struct Selection<'a> {
    query: &'a Query,
    observation: &'a RecordedAnswer,
    table: TableRef,
    visibility: Option<&'a str>,
    access: RowAccess<'a>,
    after: Option<&'a Position>,
    order: Option<&'a [String]>,
    lower: Option<&'a [u8]>,
    upper: Option<&'a [u8]>,
    tests: crate::filter::SpatialTests<'a>,
}

impl Selection<'_> {
    fn past(&self, row: &Row) -> bool {
        self.after.is_none_or(|after| after.precedes(row))
    }

    fn collect(&self, selected: &mut Vec<Selected>, (version, (row, origin)): (VersionId, crate::read::AdapterRow)) -> Result<()> {
        let readable = row.live_at(self.observation.witness().cut().system_time.0)
            && self.access.admits(self.visibility.and_then(|column| row.scope_label(column)));
        cursor::collect(selected, row, readable,
            |row| {
                let edited = !self.query.staged.is_empty() && self.query.staged.edits(&row.key());
                let past = self.past(row);
                step::selected_commit(!edited && past && self.tests.matches(row), edited, past)
            },
            |row| in_fragment(row, self.order, self.lower, self.upper),
            || committed(self.observation, &self.table, version, origin),
        )?;
        self.tests.finish()
    }

    fn staged(&self, budget: &mut impl Admission) -> Result<Vec<Row>> {
        let mut staged = Vec::new();
        let time = self.observation.witness().cut().system_time;
        for row in admitted_staged_rows(&self.query.staged, time, self.access, self.visibility) {
            if !self.past(row) || !self.tests.check(row)? { continue; }
            if !in_fragment(row, self.order, self.lower, self.upper)? { continue; }
            budget.charge(row.held_bytes() as u64)?;
            staged.push(row.clone());
        }
        staged.sort_unstable_by(|left, right| primary_cmp(false, &left.key(), left.valid.from, (&right.key(), Some(right.valid.from))));
        Ok(staged)
    }

    async fn read<S: SectionSource>(
        &self, source: &S, defined: &Defined, budget: &mut S::Budget,
    ) -> Result<(Vec<Selected>, bool)> {
        let mut selected = Vec::new();
        if self.access == RowAccess::Hidden { return Ok((selected, true)); }
        let mut staged = self.staged(budget)?;
        let exhausted = if crate::read::query_posting(self.query).is_some() {
            // A unit's rows can lie at any place, so replay the entire unit.
            for row in self.observation.admitted_data_rows(source, defined, budget).await? {
                self.collect(&mut selected, row)?;
            }
            true
        } else {
            self.walk(source, defined, budget, &mut selected, &mut staged).await?
        };
        selected.extend(staged.into_iter().map(|row| (row, None)));
        Ok((selected, exhausted))
    }

    async fn walk<S: SectionSource>(
        &self, source: &S, defined: &Defined, budget: &mut S::Budget, selected: &mut Vec<Selected>, staged: &mut Vec<Row>,
    ) -> Result<bool> {
        let places = self.observation.selected_places(source, budget).await?;
        let mut ranges = place_ranges(&places, self.after.map(|after| after.key.as_slice()));
        while !ranges.is_empty() {
            let Some(settled) = self.window(source, defined, budget, &ranges, selected).await? else { break };
            let overlay = staged.partition_point(|row| row.key().as_slice() <= settled.as_slice());
            if step::settled_lookahead(selected.len(), overlay, PAGE_OCCURRENCES) {
                staged.truncate(overlay);
                return Ok(false);
            }
            ranges = owed_ranges(&ranges, &settled, false);
        }
        Ok(true)
    }

    async fn window<S: SectionSource>(
        &self, source: &S, defined: &Defined, budget: &mut S::Budget, ranges: &[RowRange], selected: &mut Vec<Selected>,
    ) -> Result<Option<Vec<u8>>> {
        let mut walk = PrimaryWalk::new(ranges, WALK_KEYS)?;
        let time = self.observation.witness().cut().system_time;
        let window = source.primary_rows(defined, &mut walk, self.query.predicate.valid, Some(time), budget).await?;
        let settled = if walk.unresolved()? {
            Some(walk.frontier().ok_or_else(AnswerReadToken::invalid)?.to_vec())
        } else {
            None
        };
        for row in window.into_rows() { self.collect(selected, row)?; }
        Ok(settled)
    }
}

fn finish_page(
    mut selected: Vec<Selected>, exhausted: bool, count: u64, delivered: u64, visibility: Option<&str>,
    request: &Request, budget: &mut impl Admission,
) -> Result<Page> {
    selected.sort_unstable_by(|left, right| primary(left).cmp(&primary(right)));
    let (taken, bytes) = cursor::fill(&selected, PAGE_BYTES as u64, |selected| {
        measure(selected, visibility, &request.columns)
    })?.ok_or_else(AnswerReadToken::invalid)?;
    let more = step::needs_continuation(exhausted, selected.len(), taken);
    if bytes != 0 { budget.charge(bytes)?; }
    let mut contributors = Vec::with_capacity(taken);
    for (row, occurrence) in selected.into_iter().take(taken) {
        let label = visibility.and_then(|column| row.scope_label(column)).map(<[u8]>::to_vec);
        let columns = row.columns.into_iter().filter(|(name, _)| request.columns.contains(name)).collect();
        contributors.push(Contributor { id: row.id, place: row.place, label, units: row.units, valid: row.valid, columns, occurrence });
    }
    let prior = request.after.as_ref().map(|at| (at.key.as_slice(), at.valid_from));
    let next = match cursor::finish(count, delivered, prior, &contributors, more, |item| {
        (rtdb_value::place::row_key(&item.place, &item.id), item.valid.from)
    }) {
        cursor::End::Invalid => return Err(AnswerReadToken::invalid()),
        cursor::End::Complete => None,
        cursor::End::More(key, valid_from, delivered) => Some(Position { key, valid_from, delivered }),
    };
    Ok(Page { contributors, next, charge: bytes })
}

/// The exact length of the frame a selected row will leave as, measured before any of it is built.
fn measure(
    (row, occurrence): &Selected, visibility: Option<&str>, columns: &BTreeSet<String>,
) -> Result<u64> {
    Projected {
        id: &row.id,
        place: &row.place,
        label: visibility.and_then(|column| row.scope_label(column)),
        units: &row.units,
        valid: row.valid,
        columns: &row.columns,
        names: Some(columns),
        occurrence: occurrence.as_ref(),
    }.charge().ok_or_else(AnswerReadToken::invalid)
}

/// The bytes of a page's frames, when both page limits admit all of them.
fn framed<B: AsRef<[u8]>>(frames: &[B]) -> Option<u64> {
    cursor::whole(frames, PAGE_BYTES as u64, |frame| Ok::<_, Infallible>(step::frame_bytes(frame.as_ref())))
}

/// The page as it leaves the process, one frame for each contributor. A page whose frames are not
/// exactly the bytes it was charged refuses.
pub fn frames(page: &Page) -> Result<Vec<Vec<u8>>> {
    let frames = page.contributors.iter().map(|contributor| Projected::from(contributor).encode())
        .collect::<Option<Vec<_>>>().ok_or_else(AnswerReadToken::invalid)?;
    if framed(&frames) != Some(page.charge) { return Err(AnswerReadToken::invalid()); }
    Ok(frames)
}

/// Open the frames of a received page under the limits its sender filled. Nothing is decoded from
/// a page over either limit.
pub fn open<B: AsRef<[u8]>>(frames: &[B], next: Option<Position>) -> Result<Page> {
    let charge = framed(frames).ok_or_else(AnswerReadToken::invalid)?;
    let contributors = step::decode_frames(frames, |frame| row::open(frame.as_ref())).ok_or_else(AnswerReadToken::invalid)?;
    Ok(Page { contributors, next, charge })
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
    fn a_full_prefix_needs_one_more_occurrence_before_the_walk_stops() {
        assert!(!step::settled_lookahead(PAGE_OCCURRENCES - 1, 1, PAGE_OCCURRENCES));
        assert!(step::settled_lookahead(PAGE_OCCURRENCES - 1, 2, PAGE_OCCURRENCES));
        assert!(step::settled_lookahead(usize::MAX, 1, usize::MAX));
        assert!(!step::selected_commit(true, true, true));
        assert!(step::needs_continuation(false, 1, 1));
        assert!(!step::cursor_address(1, 0));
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

    fn every_value() -> BTreeMap<String, Value> {
        use crate::model::{F32, F64};
        let nested = BTreeMap::from([("text".into(), Value::Utf8("inner".into())), ("flag".into(), Value::Bool(true))]);
        [
            Value::Null, Value::Bool(false), Value::Int64(i64::MIN), Value::Float64(F64(-0.0)), Value::Timestamp(-1),
            Value::Decimal { scale: 2, unscaled: -12_345 }, Value::Point { lon: F64(2.5), lat: F64(-0.0) },
            Value::Utf8("caf\u{e9}".into()), Value::Binary(vec![0, 255]), Value::Id(vec![7]), Value::Geometry(vec![1, 2, 3]),
            Value::Vector(vec![F32(1.5), F32(-0.0)]), Value::List(vec![Value::Int64(1), Value::Int64(2)]), Value::Struct(nested),
        ].into_iter().enumerate().map(|(number, value)| (format!("c{number:02}"), value)).collect()
    }

    fn contributor(columns: BTreeMap<String, Value>, occurrence: Option<Occurrence>) -> Contributor {
        Contributor {
            id: vec![4], place: vec![3], label: Some(vec![9, 9]), units: BTreeSet::from([vec![1], vec![1, 2]]),
            valid: ValidTime::new(-2, Some(5)).unwrap(), columns, occurrence,
        }
    }

    fn occurrence() -> Occurrence {
        Occurrence { version: VersionId { iid: [1; 16], system_from: 4, version: 5, ordinal: 3 }, database: Some([2; 16]), position: 5 }
    }

    #[test]
    fn a_measured_row_charges_exactly_the_frame_its_contributor_leaves_as() {
        let columns = every_value();
        let mut stored = row(&[3], &[4], -2);
        stored.columns = columns.clone();
        stored.columns.insert("unrequested".into(), Value::Binary(vec![0; 1 << 12]));
        for names in [BTreeSet::new(), columns.keys().cloned().collect::<BTreeSet<_>>()] {
            for occurrence in [None, Some(occurrence()), Some(Occurrence { database: None, ..occurrence() })] {
                let selected = (stored.clone(), occurrence.clone());
                let charge = measure(&selected, None, &names).unwrap();
                let built = Contributor {
                    id: vec![4], place: vec![3], label: None, units: BTreeSet::new(), valid: stored.valid,
                    columns: columns.iter().filter(|(name, _)| names.contains(*name)).map(|(name, value)| (name.clone(), value.clone())).collect(),
                    occurrence,
                };
                let page = Page { contributors: vec![built], next: None, charge };
                let frames = frames(&page).unwrap();
                assert_eq!(frames[0].len() as u64, charge);
                assert_eq!(open(&frames, None).unwrap(), page);
            }
        }
    }

    #[test]
    fn a_page_one_byte_from_its_charge_never_leaves() {
        let built = contributor(every_value(), Some(occurrence()));
        let charge = Projected::from(&built).charge().unwrap();
        let page = |charge| Page { contributors: vec![built.clone(), built.clone()], next: None, charge };
        assert!(frames(&page(2 * charge)).is_ok());
        assert!(frames(&page(2 * charge - 1)).is_err());
        assert!(frames(&page(2 * charge + 1)).is_err());
    }

    #[test]
    fn a_row_fills_the_page_exactly_and_one_more_byte_refuses_it() {
        let names = BTreeSet::from(["body".into()]);
        let filled = |bytes: usize| {
            let mut stored = row(&[3], &[4], 0);
            stored.columns.insert("body".into(), Value::Binary(vec![0; bytes]));
            (stored, None)
        };
        let fixed = measure(&filled(0), None, &names).unwrap() as usize;
        let fill = |rows: &[Selected]| cursor::fill(rows, PAGE_BYTES as u64, |row| measure(row, None, &names)).unwrap();
        assert_eq!(fill(&[filled(PAGE_BYTES - fixed)]), Some((1, PAGE_BYTES as u64)));
        assert_eq!(fill(&[filled(PAGE_BYTES - fixed + 1)]), None);
        assert_eq!(fill(&[filled(PAGE_BYTES - 2 * fixed), filled(0)]), Some((2, PAGE_BYTES as u64)));
        assert_eq!(fill(&[filled(PAGE_BYTES - 2 * fixed + 1), filled(0)]), Some((1, (PAGE_BYTES - fixed) as u64 + 1)));
    }

    #[test]
    fn a_row_without_an_encoding_matters_only_when_the_page_reaches_it() {
        let names = BTreeSet::from(["body".into()]);
        let nested = |depth: usize| {
            let mut stored = row(&[3], &[4], 0);
            let value = (0..depth).fold(Value::Int64(1), |value, _| Value::List(vec![value]));
            stored.columns.insert("body".into(), value);
            (stored, None)
        };
        let plain = (row(&[3], &[3], 0), None);
        let fits = measure(&plain, None, &names).unwrap();
        assert!(measure(&nested(100), None, &names).is_ok());
        assert!(measure(&nested(101), None, &names).is_err());
        let rows = [plain.clone(), plain, nested(101)];
        let fill = |limit| cursor::fill(&rows, limit, |row| measure(row, None, &names));
        assert_eq!(fill(2 * fits - 1).unwrap(), Some((1, fits)));
        assert!(fill(2 * fits).is_err());
    }

    #[test]
    fn a_received_page_opens_only_whole_canonical_frames_within_both_limits() {
        let built = contributor(every_value(), Some(occurrence()));
        let frame = Projected::from(&built).encode().unwrap();
        assert_eq!(row::open(&frame), Some(built));
        for end in 0..frame.len() { assert_eq!(row::open(&frame[..end]), None); }
        let mut trailing = frame.clone();
        trailing.push(0);
        assert_eq!(row::open(&trailing), None);

        let unit = |unit: &[u8]| [&(unit.len() as u64).to_be_bytes()[..], unit].concat();
        let exchanged = |frame: &[u8], first: &[u8], second: &[u8]| {
            let (written, other) = ([first, second].concat(), [second, first].concat());
            let at = frame.windows(written.len()).position(|part| part == written).unwrap();
            [&frame[..at], &other, &frame[at + other.len()..]].concat()
        };
        let mut two = contributor(BTreeMap::from([("a".into(), Value::Null), ("b".into(), Value::Null)]), None);
        two.units = BTreeSet::from([vec![1], vec![2]]);
        let frame = Projected::from(&two).encode().unwrap();
        assert_eq!(row::open(&frame), Some(two));
        assert_eq!(row::open(&exchanged(&frame, &unit(&[1]), &unit(&[2]))), None);
        let field = |name: &[u8]| [&unit(name)[..], &[0]].concat();
        assert_eq!(row::open(&exchanged(&frame, &field(b"a"), &field(b"b"))), None);
        let fields = Value::Struct(BTreeMap::from([("a".into(), Value::Bool(false)), ("b".into(), Value::Bool(false))]));
        let frame = Projected::from(&contributor(BTreeMap::from([("body".into(), fields)]), None)).encode().unwrap();
        let field = |name: &[u8]| [&unit(name)[..], &[1, 0]].concat();
        assert_eq!(row::open(&exchanged(&frame, &field(b"a"), &field(b"b"))), None);

        let least = Projected::from(&contributor(BTreeMap::new(), None)).encode().unwrap();
        assert!(open(&vec![least.clone(); PAGE_OCCURRENCES], None).is_ok());
        assert!(open(&vec![least; PAGE_OCCURRENCES + 1], None).is_err());
        assert!(open(&[vec![0; PAGE_BYTES + 1]], None).is_err());
        let null = |value| Projected::from(&contributor(BTreeMap::from([("body".into(), value)]), None)).encode().unwrap();
        assert!(row::open(&null(Value::Null)).is_some());
        assert_eq!(row::open(&null(Value::List(vec![Value::Null]))), None);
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
