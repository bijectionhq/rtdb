//! Redeems the admitted occurrences of a held Count under the ordinary typed read capture.

use rtdb_typed_model::{
    operators::seek,
    count_contributors::{
        count_contributors_step as step, cursor, row::Projected, Contributor, Occurrence, PAGE_BYTES, PAGE_OCCURRENCES,
        Page, Position, Request,
    },
    filter::WitnessSelection, model::{Defined, Row, Value},
    query::{AggregateFragment, Answer, Query, SectionCursor, SectionPosition, Shape},
    read::{primary_cmp, AdapterOrigin, TypedAnswer},
};

use std::{collections::{BTreeMap, BTreeSet}, num::NonZeroUsize};

use rtdb_index::{projection::VersionId, read_token::{AnswerReadToken, TokenPayload}};
use {rtdb_storage_encoding::coord::{Cut, TimedCut}, rtdb_value::{error::Result, id::TableRef}, rtdb_domain::scope::{ScopeFilter, RowAccess}};

use crate::{
    read::{admitted_staged_rows, owed_ranges, PrimaryWalk, RowRange, SectionSource}, recorded_answer::RecordedAnswer,
};
use rtdb_budget::admission::Admission;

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
/// Live storage keys one window of the redemption walk visits.
const WALK_KEYS: NonZeroUsize = NonZeroUsize::MIN.saturating_add(PAGE_OCCURRENCES);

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
    let section = rtdb_typed_model::index_projection::section_key(&def.def, plan.name, source.generation(&table))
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
    let tests = rtdb_typed_model::filter::SpatialTests::new(&query.predicate).map_err(rtdb_typed_model::read::invalid_predicate)?;
    let selection = Selection {
        live_at: query.predicate.expiry_instant(source.expiry_at()),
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
        let row_key = rtdb_storage_encoding::row_key::split_key(&after.key).is_some_and(|(place, id)| step::cursor_address(place.len(), id.len()));
        if !row_key { return Err(AnswerReadToken::invalid()); }
    }
    cursor::initial(count, after.map(|at| at.delivered)).ok_or_else(AnswerReadToken::invalid)
}

/// One scoped fragment of the held count. Both row sources use its bounds and cursor.
struct Selection<'a> {
    live_at: rtdb_value::timestamp::Timestamp,
    query: &'a Query,
    observation: &'a RecordedAnswer,
    table: TableRef,
    visibility: Option<&'a str>,
    access: RowAccess<'a>,
    after: Option<&'a Position>,
    order: Option<&'a [String]>,
    lower: Option<&'a [u8]>,
    upper: Option<&'a [u8]>,
    tests: rtdb_typed_model::filter::SpatialTests<'a>,
}

impl Selection<'_> {
    fn past(&self, row: &Row) -> bool {
        self.after.is_none_or(|after| after.precedes(row))
    }

    fn collect(&self, selected: &mut Vec<Selected>, (version, (row, origin)): (VersionId, rtdb_typed_model::read::AdapterRow)) -> Result<()> {
        let readable = row.live_at(self.live_at.0)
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
        let time = self.live_at;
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
        let exhausted = if rtdb_typed_model::read::query_posting(self.query).is_some() {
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
        let time = self.live_at;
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
        (rtdb_storage_encoding::row_key::row_key(&item.place, &item.id), item.valid.from)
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
    use rtdb_typed_model::{count_contributors::{Contributor, Occurrence, PAGE_BYTES, Page}, model::ValidTime};
    use rtdb_storage_encoding::row_key::row_key;

    fn row(place: &[u8], id: &[u8], from: i64) -> Row {
        Row {
            id: id.to_vec(), place: place.to_vec(), units: BTreeSet::new(),
            valid: ValidTime::new(from, None).unwrap(), expires: None, columns: BTreeMap::new(),
        }
    }

    fn at(row: &Row, delivered: u64) -> Position {
        Position { key: row.key(), valid_from: row.valid.from, delivered }
    }

    fn every_value() -> BTreeMap<String, Value> {
        use rtdb_typed_model::model::{F32, F64};
        let nested = BTreeMap::from([("text".into(), Value::Utf8("inner".into())), ("flag".into(), Value::Bool(true))]);
        [
            Value::Null, Value::Bool(false), Value::Int64(i64::MIN), Value::Float64(F64(-0.0)), Value::Timestamp(-1),
            Value::Decimal { scale: 2, unscaled: -12_345 }, Value::Point { lon: F64(2.5), lat: F64(-0.0) },
            Value::Utf8("caf\u{e9}".into()), Value::Binary(vec![0, 255]), Value::Id(vec![7]), Value::Geometry(vec![1, 2, 3]),
            Value::Vector(vec![F32(1.5), F32(-0.0)]), Value::List(vec![Value::Int64(1), Value::Int64(2)]), Value::Struct(nested),
        ].into_iter().enumerate().map(|(number, value)| (format!("c{number:02}"), value)).collect()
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
    fn a_row_fills_the_page_exactly_and_one_more_byte_refuses_it() {
        let names = BTreeSet::from(["body".into()]);
        let filled = |bytes: usize| {
            let mut stored = row(&[3], &[4], 0);
            stored.columns.insert("body".into(), Value::Binary(vec![0; bytes]));
            (stored, None)
        };
        let fixed = measure(&filled(0), None, &names).unwrap() as usize;
        let fill = |rows: &[Selected]| rtdb_typed_model::count_contributors::cursor::fill(rows, PAGE_BYTES as u64, |row| measure(row, None, &names)).unwrap();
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
        let fill = |limit| rtdb_typed_model::count_contributors::cursor::fill(&rows, limit, |row| measure(row, None, &names));
        assert_eq!(fill(2 * fits - 1).unwrap(), Some((1, fits)));
        assert!(fill(2 * fits).is_err());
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
