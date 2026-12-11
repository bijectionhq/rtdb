use std::{borrow::Cow, collections::BTreeSet, num::NonZeroUsize};

use rtdb_index::projection::VersionId;
use rtdb_value::{
    error::{Anomaly, Result},
    index_key::{KeyRange, successor},
    place::row_key,
    timestamp::Timestamp,
};

use crate::{
    filter::{Column, Compare, Filter, Keyset, OrderKey, Predicate},
    model::{Defined, Row, Value},
    query::{Answer, Query, Shape, effective_limit},
    recorded_answer::AnswerErasure,
    seek,
};

use super::{AccessPath, AdapterRow, QueryWork, SectionSource};

/// One disjoint storage range, in the order in which the source must seek it.
pub struct RowRange {
    pub place: Option<Vec<u8>>,
    pub keys: KeyRange,
    pub reverse: bool,
}

/// The bounded storage prefix, with the captured cut's visibility and lifetime applied.
pub struct RowWindow {
    pub keys_examined: usize,
    rows: Vec<(VersionId, AdapterRow)>,
    frontier: Option<Vec<u8>>,
    remaining_slices: usize,
    remaining_edits: usize,
}

impl RowWindow {
    /// Allow a single trie block of valid-time slices beyond the requested page.
    pub fn new(limit: NonZeroUsize) -> Self {
        let allowance = limit.get().saturating_add(1024);
        Self { keys_examined: 0, rows: Vec::new(), frontier: None, remaining_slices: allowance, remaining_edits: allowance }
    }

    pub fn set_frontier(&mut self, key: Vec<u8>) { self.frontier = Some(key); }

    pub fn push(&mut self, version: VersionId, row: AdapterRow) -> Result<()> {
        self.remaining_slices = self.remaining_slices.checked_sub(1)
            .ok_or_else(|| unbounded("The row window has too many surviving valid-time slices"))?;
        self.rows.push((version, row));
        Ok(())
    }

    /// An embedded edit can introduce at most two surviving slice boundaries.
    pub fn admit_history(&mut self, edits: usize, temporal: bool) -> Result<()> {
        let work = if temporal { edits.saturating_mul(2).saturating_sub(1) } else { edits };
        self.remaining_edits = self.remaining_edits.checked_sub(work)
            .ok_or_else(|| unbounded("The row history exceeds the primary page's slice allowance"))?;
        Ok(())
    }
}

pub(super) fn unbounded(message: &'static str) -> Anomaly {
    Anomaly::from_code(rtdb_value::errors::ROW_PAGE_UNBOUNDED, message)
}

pub fn require_primary_ranges(query: &Query) -> Result<()> {
    if matches!(query.shape, Shape::PrimaryRows { .. })
        && (query.predicate.has_membership() || !query.predicate.families.is_empty())
    {
        return Err(unbounded("A primary row page requires explicit places or the table's full storage-key range"));
    }
    Ok(())
}

pub(crate) fn primary_cursor(cursor: &Keyset, temporal: bool) -> Option<(&[u8], Option<i64>)> {
    match (cursor.0.as_slice(), temporal) {
        ([Value::Binary(key)], false) => Some((key, None)),
        ([Value::Binary(key), Value::Timestamp(start)], true) => Some((key, Some(*start))),
        _ => None,
    }
}

fn cursor(row: &Row, temporal: bool) -> Keyset {
    let mut values = vec![Value::Binary(row.key())];
    if temporal { values.push(Value::Timestamp(row.valid.from)); }
    Keyset(values)
}

/// Intersect the explicit place's bounds with conjuncts on its id.
fn place_range(predicate: &Predicate, place: &[u8]) -> KeyRange {
    let (mut lo, mut hi) = seek::place_rows(place);
    let terms = match predicate.row_filter() {
        Some(Filter::And(terms)) => terms.as_slice(),
        Some(term) => std::slice::from_ref(term),
        None => &[],
    };
    for term in terms {
        let (lower, upper) = match term {
            Filter::Compare { column: Column::Id, op, value: Value::Id(id) } => {
                let key = row_key(place, id);
                let after = seek::row_point(&key).1;
                match op {
                    Compare::Eq => (Some(key), Some(after)),
                    Compare::Gt => (Some(after), None),
                    Compare::Ge => (Some(key), None),
                    Compare::Lt => (None, Some(key)),
                    Compare::Le => (None, Some(after)),
                    Compare::Ne => continue,
                }
            }
            Filter::Prefix { column: Column::Id, prefix: Value::Binary(prefix) } => {
                let key = row_key(place, prefix);
                let upper = successor(&key);
                (Some(key), (!upper.is_empty()).then_some(upper))
            }
            _ => continue,
        };
        if let Some(lower) = lower { lo = lo.max(lower); }
        if let Some(upper) = upper { hi = if hi.is_empty() { upper } else { hi.min(upper) }; }
    }
    (lo, hi)
}

fn ranges(predicate: &Predicate, destinations: Option<&BTreeSet<Vec<u8>>>, after: Option<(&[u8], Option<i64>)>, reverse: bool) -> Vec<RowRange> {
    let mut ranges: Vec<_> = if predicate.every_place() && destinations.is_none() {
        vec![RowRange { place: None, keys: seek::whole_range(), reverse }]
    } else {
        destinations.unwrap_or(&predicate.places).iter().map(|place| RowRange {
            place: Some(place.clone()), keys: place_range(predicate, place), reverse,
        }).collect()
    };
    if let Some((key, valid_start)) = after {
        if reverse {
            let upper = if valid_start.is_some() { seek::row_point(key).1 } else { key.to_vec() };
            for range in &mut ranges {
                if range.keys.1.is_empty() || range.keys.1 > upper { range.keys.1.clone_from(&upper); }
            }
        } else {
            let lower = if valid_start.is_some() { key.to_vec() } else { seek::row_point(key).1 };
            for range in &mut ranges {
                if range.keys.0 < lower { range.keys.0.clone_from(&lower); }
            }
        }
    }
    ranges.retain(|range| range.keys.1.is_empty() || range.keys.0 < range.keys.1);
    ranges.sort_unstable_by(|left, right| left.keys.0.cmp(&right.keys.0));
    if reverse { ranges.reverse(); }
    ranges
}

fn legacy_position(query: &Query, order: &[OrderKey], after: Option<&Keyset>) -> Result<Option<(Vec<u8>, Option<i64>)>> {
    let predicate = &query.predicate;
    let Some(after) = after else { return Ok(None); };
    let Some(Value::Id(id)) = after.0.get(order.len()) else { return Err(unbounded("A primary id cursor must hold the row id")); };
    let id_value = &after.0[order.len()];
    if after.0[..order.len()].iter().any(|value| value != id_value) {
        return Err(unbounded("The cursor's id order values disagree with its id"));
    }
    let place = predicate.places.first().expect("a single selected place");
    Ok(Some((row_key(place, id), after.valid_start(order))))
}

pub(super) async fn answer<S: SectionSource>(
    source: &S, defined: &Defined, query: &Query, destinations: Option<&BTreeSet<Vec<u8>>>, additions: &[&Row],
    erasure: &mut AnswerErasure, budget: &mut S::Budget, mut work: Option<&mut QueryWork>,
) -> Result<(Answer<AdapterRow>, Option<Timestamp>)> {
    let temporal = defined.def.valid_time;
    let spans_places = query.predicate.spans_places();
    let (project, limit, after, legacy, complete_order) = match &query.shape {
        Shape::PrimaryRows { project, limit, after } => {
            let after = after.as_ref().and_then(|after| primary_cursor(after, temporal)).map(|(key, start)| (key.to_vec(), start));
            (project, *limit, after, None, false)
        }
        Shape::Rows { project, order, limit, after } => {
            if order.iter().any(|key| key.column != Column::Id) {
                return Err(unbounded("Rows needs a compatible ordered index for this order"));
            }
            if destinations.is_none() && !query.predicate.families.is_empty() {
                return Err(unbounded("An unindexed place family has no bounded row-key selector"));
            }
            if super::query_unit(query).is_some() {
                return Err(unbounded("A bounded unit lookup requires UnitRows"));
            }
            let complete_order = spans_places || destinations.is_some();
            let position = if complete_order { None } else { legacy_position(query, order, after.as_ref())? };
            (project, *limit, position, Some((order.as_slice(), after.as_ref())), complete_order)
        }
        _ => unreachable!("a primary row plan answers row pages"),
    };
    let reverse = legacy.and_then(|(order, _)| order.first()).is_some_and(|key| key.descending);
    let after = after.as_ref().map(|(key, start)| (key.as_slice(), *start));
    let limit = effective_limit(limit);
    let rows = NonZeroUsize::new(limit).expect("a row page has a positive limit");
    if destinations.is_some_and(|places| places.len() > limit.saturating_add(1024)) {
        return Err(unbounded("The primary row window cannot open every selected destination"));
    }
    let takes = ranges(&query.predicate, destinations, after, reverse);
    let window = source.primary_rows(defined, &takes, rows, budget).await?;
    let path = if legacy.is_none() { AccessPath::PrimaryKeySeek }
        else if query.predicate.every_place() { AccessPath::WholeTable }
        else { AccessPath::PlaceSeek };
    if let Some(work) = &mut work { work.path(path, None); }
    let more_keys = window.keys_examined > limit;
    if complete_order && more_keys {
        return Err(unbounded("The cross-place id order does not fit one primary window; use PrimaryRows"));
    }
    let compare = |a: &[u8], b: &[u8]| if reverse { b.cmp(a) } else { a.cmp(b) };
    let mut candidates: Vec<_> = window.rows.into_iter().filter_map(|(version, (row, origin))| {
        let key = row.key();
        (!query.staged.edits(&key)).then_some((key, Some(version), (Cow::Owned(row), origin)))
    }).collect();
    for &row in additions {
        let key = row.key();
        if more_keys && window.frontier.as_ref().is_some_and(|end| compare(&key, end).is_gt()) { continue; }
        candidates.push((key, None, (Cow::Borrowed(row), super::AdapterOrigin::Staged)));
    }
    let keyset = |row: &Row| legacy.map_or_else(|| cursor(row, temporal), |(order, _)| Keyset::of_page(order, row, spans_places, temporal));
    if complete_order {
        let (order, _) = legacy.expect("the legacy order can require a complete key window");
        candidates.sort_by_cached_key(|(_, _, (row, _))| ReorderedRow { key: keyset(row), order });
    } else {
        candidates.sort_unstable_by(|(left, _, (a, _)), (right, _, (b, _))| {
            compare(left, right).then_with(|| a.valid.from.cmp(&b.valid.from))
        });
    }
    let mut page = Vec::new();
    let mut last = None;
    let expiry = destinations.and_then(|_| candidates.iter()
        .filter(|(_, _, (row, _))| query.predicate.valid.admits(&row.valid))
        .filter_map(|(_, _, (row, _))| row.expires.map(Timestamp)).min());
    let table = defined.def.table.table_ref();
    for (key, version, (row, origin)) in candidates {
        if after.is_some_and(|(key_at, start)| {
            !compare(&key, key_at).then_with(|| Some(row.valid.from).cmp(&start)).is_gt()
                || key.as_slice() == key_at && start.is_none()
        }) || legacy.is_some_and(|(order, after)| after.is_some_and(|after| !after.precedes_row(order, &row)))
            || !query.predicate.valid.admits(&row.valid)
        {
            continue;
        }
        if let Some(work) = &mut work { work.examined(1, false); }
        if legacy.is_some() {
            match version {
                Some(version) => erasure.add_version(&table, version, &row, budget)?,
                None => erasure.add_units(&row, budget)?,
            }
        }
        if !query.predicate.matches(&row) { continue; }
        if page.len() == limit { return Ok((Answer::Rows { rows: page, resume: last }, expiry)); }
        last = Some(keyset(&row));
        page.push((project.apply(row.into_owned()), origin));
    }
    let resume = if more_keys {
        if legacy.is_some() { return Err(unbounded("Rows cannot certify its next matching row within the primary window")); }
        Some(last.ok_or_else(|| unbounded("A primary row page cannot certify an empty matching prefix within its work allowance"))?)
    } else {
        None
    };
    Ok((Answer::Rows { rows: page, resume }, expiry))
}

struct ReorderedRow<'a> {
    key: Keyset,
    order: &'a [OrderKey],
}

impl PartialEq for ReorderedRow<'_> {
    fn eq(&self, other: &Self) -> bool { self.cmp(other).is_eq() }
}

impl Eq for ReorderedRow<'_> {}

impl PartialOrd for ReorderedRow<'_> {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> { Some(self.cmp(other)) }
}

impl Ord for ReorderedRow<'_> {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering { Keyset::compare(self.order, &self.key, &other.key) }
}
