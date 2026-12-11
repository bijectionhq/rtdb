use std::num::NonZeroUsize;

use rtdb_value::{
    error::{Anomaly, Result},
    index_key::{KeyRange, successor},
    place::row_key,
};

use crate::{
    filter::{Column, Compare, Filter, Keyset, Predicate},
    model::{Defined, Row, Value},
    query::{Answer, Query, Shape, effective_limit},
    seek,
};

use super::{AccessPath, AdapterRow, QueryWork, SectionSource};

/// One disjoint storage range, in the order in which the source must seek it.
pub struct RowRange {
    pub place: Option<Vec<u8>>,
    pub keys: KeyRange,
}

/// The bounded storage prefix, with the captured cut's visibility and lifetime applied.
pub struct RowWindow {
    pub keys_examined: usize,
    rows: Vec<AdapterRow>,
    remaining_slices: usize,
    remaining_edits: usize,
}

impl RowWindow {
    /// Allow a single trie block of valid-time slices beyond the requested page.
    pub fn new(limit: NonZeroUsize) -> Self {
        let allowance = limit.get().saturating_add(1024);
        Self { keys_examined: 0, rows: Vec::new(), remaining_slices: allowance, remaining_edits: allowance }
    }

    pub fn push(&mut self, row: AdapterRow) -> Result<()> {
        self.remaining_slices = self.remaining_slices.checked_sub(1)
            .ok_or_else(|| unbounded("The row window has too many surviving valid-time slices"))?;
        self.rows.push(row);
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

fn ranges(predicate: &Predicate, after: Option<(&[u8], Option<i64>)>) -> Vec<RowRange> {
    let mut ranges: Vec<_> = if predicate.every_place() {
        vec![RowRange { place: None, keys: seek::whole_range() }]
    } else {
        predicate.places.iter().map(|place| RowRange {
            place: Some(place.clone()), keys: place_range(predicate, place),
        }).collect()
    };
    if let Some((key, valid_start)) = after {
        let lower = if valid_start.is_some() { key.to_vec() } else { seek::row_point(key).1 };
        for range in &mut ranges {
            if range.keys.0 < lower { range.keys.0.clone_from(&lower); }
        }
    }
    ranges.retain(|range| range.keys.1.is_empty() || range.keys.0 < range.keys.1);
    ranges.sort_unstable_by(|left, right| left.keys.0.cmp(&right.keys.0));
    ranges
}

pub(super) async fn answer<S: SectionSource>(
    source: &S, defined: &Defined, query: &Query, budget: &mut S::Budget, mut work: Option<&mut QueryWork>,
) -> Result<Answer<AdapterRow>> {
    let Shape::PrimaryRows { project, limit, after } = &query.shape else { unreachable!() };
    let temporal = defined.def.valid_time;
    let after = after.as_ref().and_then(|after| primary_cursor(after, temporal));
    let limit = effective_limit(*limit);
    let rows = NonZeroUsize::new(limit).expect("a row page has a positive limit");
    let window = source.primary_rows(defined, &ranges(&query.predicate, after), rows, budget).await?;
    if let Some(work) = &mut work { work.path(AccessPath::PrimaryKeySeek, None); }
    let mut candidates: Vec<_> = window.rows.into_iter().map(|row| (row.0.key(), row)).collect();
    candidates.sort_unstable_by(|(left, (a, _)), (right, (b, _))| (left, a.valid.from).cmp(&(right, b.valid.from)));
    let mut page = Vec::new();
    let mut last = None;
    for (key, (row, origin)) in candidates {
        if after.is_some_and(|(after, start)| (key.as_slice(), Some(row.valid.from)) <= (after, start))
            || !query.predicate.valid.admits(&row.valid)
        {
            continue;
        }
        if let Some(work) = &mut work { work.examined(1, false); }
        if !query.predicate.matches(&row) { continue; }
        if page.len() == limit { return Ok(Answer::Rows { rows: page, resume: last }); }
        last = Some(cursor(&row, temporal));
        page.push((project.apply(row), origin));
    }
    let resume = if window.keys_examined > limit {
        Some(last.ok_or_else(|| unbounded("A primary row page cannot certify an empty matching prefix within its work allowance"))?)
    } else {
        None
    };
    Ok(Answer::Rows { rows: page, resume })
}
