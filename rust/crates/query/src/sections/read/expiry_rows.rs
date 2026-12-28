//! Ascending row pages over the built-in (place, expiry, id) index.
//! A renewal can leave an earlier posting until the sweep. Only the row at the cut decides.

use rtdb_typed_model::{
    filter::{Keyset, OrderKey, Predicate},
    query::{effective_limit, Answer, Query, Shape},
    read::AdapterRow,
    query_witness::AnswerErasure,
};
use rtdb_typed_index::seek;
use rtdb_schema::model::{Defined, Row, Value};
use std::{collections::{BTreeMap, BTreeSet}, num::NonZeroUsize};

use rtdb_storage_encoding::{index_key::{KeyRange, KeySpan}, row_key::row_key};
use {rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp}, rtdb_storage_encoding::id::TableRef};

use super::{answer_step, primary, require_point_groups, row_page, QueryWork, RowTime, SECTION_PAGE_WORK, SectionSource};

/// A bounded window in storage order, including work spent resolving retired keys.
pub struct ExpiryWindow {
    pub entries: Vec<Vec<u8>>,
    pub last: Option<Vec<u8>>,
    pub examined: usize,
    pub exhausted: bool,
}

fn corrupt() -> Anomaly {
    Anomaly::from_code(rtdb_index::errors::CORRUPT_SECTION, "Invalid expiry index window")
}

type Points = BTreeMap<Vec<u8>, BTreeSet<i64>>;

impl ExpiryWindow {
    fn points(&self, place: &[u8], range: &KeyRange) -> Result<Points> {
        let mut points = Points::new();
        for entry in &self.entries {
            let (at_place, instant, id) = seek::split_expires_key(entry).ok_or_else(corrupt)?;
            if !answer_step::posting_belongs(at_place == place, KeySpan::of(range).holds(entry)) { return Err(corrupt()); }
            points.entry(row_key(place, id)).or_default().insert(instant);
        }
        Ok(points)
    }

    fn advance(self, range: &mut KeyRange) -> Result<bool> {
        if self.exhausted { return Ok(false); }
        let mut last = self.last.ok_or_else(corrupt)?;
        if !answer_step::can_resume(self.examined, KeySpan::of(range).holds(&last)) { return Err(corrupt()); }
        last.push(0);
        range.0 = last;
        Ok(true)
    }
}

struct Scan<'a> {
    predicate: &'a Predicate,
    order: &'a [OrderKey],
    after: Option<&'a Keyset>,
    table: TableRef,
    time: RowTime,
    limit: usize,
    remaining: usize,
    rows: Vec<AdapterRow>,
    erasure: AnswerErasure,
}

impl Scan<'_> {
    fn range(&self, place: &[u8], bounds: (Option<i64>, Option<i64>), clock: Timestamp) -> Option<KeyRange> {
        let mut range = seek::expiring_at(place, bounds.0, bounds.1);
        if let Some(at) = self.time.live_at(clock) {
            let first = answer_step::first_live(at.0)?;
            range.0 = range.0.max(seek::expires_key(place, first, &[]));
        }
        // Keep the cursor's own posting for valid-time pieces or a later place tied on id.
        if let Some(cursor) = self.after && let [Value::Timestamp(at), Value::Id(id), ..] = cursor.0.as_slice() {
            range.0 = range.0.max(seek::expires_key(place, *at, id));
        }
        Some(range)
    }

    fn selects(&self, row: &Row, instants: &BTreeSet<i64>) -> bool {
        let current = row.expires.is_some_and(|at| instants.contains(&at));
        let selected = current && self.predicate.matches(row);
        let beyond = selected && self.after.is_none_or(|cursor| cursor.precedes_row(self.order, row));
        answer_step::visible(current, selected, beyond)
    }

    async fn resolve_points<S: SectionSource>(
        &mut self, source: &S, defined: &Defined, points: Points, budget: &mut S::Budget,
    ) -> Result<()> {
        if points.is_empty() { return Ok(()); }
        let ranges = points.keys().map(|key| seek::row_point(key)).collect();
        let histories = source.rows(defined, ranges, self.time, budget).await?;
        require_point_groups(points.keys().map(Vec::as_slice), &histories)?;
        for (instants, history) in points.into_values().zip(histories) {
            for (version, (row, origin)) in history {
                if !self.selects(&row, &instants) { continue; }
                self.erasure.add_version(&self.table, version, &row.units, budget)?;
                self.rows.push((row, origin));
            }
        }
        Ok(())
    }

    async fn scan_place<S: SectionSource>(
        &mut self, source: &S, defined: &Defined, place: &[u8], mut range: KeyRange,
        budget: &mut S::Budget, mut work: Option<&mut QueryWork>,
    ) -> Result<()> {
        let start = self.rows.len();
        while answer_step::needs_batch(KeySpan::of(&range).is_open(), self.rows.len(), start, self.limit) {
            let wanted = NonZeroUsize::new(answer_step::batch_rows(self.limit, self.rows.len() - start, self.remaining))
                .ok_or_else(|| primary::unbounded("The expiry index exceeds one ordered page window"))?;
            let window = source.expiries(&self.predicate.table, &range, wanted, budget).await?;
            self.remaining = answer_step::charge(self.remaining, window.examined).ok_or_else(corrupt)?;
            if let Some(report) = work.as_deref_mut() { report.examined(window.examined as u64, true); }
            self.resolve_points(source, defined, window.points(place, &range)?, budget).await?;
            if !window.advance(&mut range)? { break; }
        }
        Ok(())
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn page<S: SectionSource>(
    source: &S, defined: &Defined, query: &Query, places: &BTreeSet<Vec<u8>>, bounds: (Option<i64>, Option<i64>),
    clock: Timestamp, budget: &mut S::Budget, mut work: Option<&mut QueryWork>, max_page_bytes: Option<u64>,
) -> Result<(Answer<AdapterRow>, AnswerErasure)> {
    let Shape::Rows { project, order, limit, after } = &query.shape else { return Err(rtdb_typed_model::query::other_shape()); };
    let predicate = &query.predicate;
    let table = predicate.table.table_ref();
    let limit = effective_limit(*limit);
    let time = if project.admits_expired() { RowTime::Stored } else { RowTime::At(predicate.expiry_instant(clock)) };
    let mut scan = Scan {
        predicate, order, after: after.as_ref(), table, time, limit,
        remaining: SECTION_PAGE_WORK.saturating_add(limit), rows: Vec::new(), erasure: AnswerErasure::default(),
    };
    for place in places {
        let Some(range) = scan.range(place, bounds, clock) else { break };
        scan.scan_place(source, defined, place, range, budget, work.as_deref_mut()).await?;
    }
    let answer = row_page(scan.rows.iter().map(|(row, origin)| (row, origin)), order, false, predicate.spans_places(),
        defined.def.valid_time(), project, limit, after.as_ref(), budget, max_page_bytes)?;
    Ok((answer, scan.erasure))
}
