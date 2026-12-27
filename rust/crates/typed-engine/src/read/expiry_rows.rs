//! Ascending row pages over the built-in (place, expiry, id) index.
//! A renewal can leave an earlier posting until the sweep. Only the row at the cut decides.

use rtdb_typed_model::{
    model::{Defined, Value}, query::{effective_limit, Answer, Query, Shape}, read::AdapterRow,
    recorded_answer::AnswerErasure, seek,
};
use std::{collections::{BTreeMap, BTreeSet}, num::NonZeroUsize};

use rtdb_value::{error::{Anomaly, Result}, index_key::KeySpan, place::row_key, timestamp::Timestamp};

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
    let mut rows = Vec::new();
    let mut erasure = AnswerErasure::default();
    let mut remaining = SECTION_PAGE_WORK.saturating_add(limit);
    for place in places {
        let mut range = seek::expiring_at(place, bounds.0, bounds.1);
        if let Some(at) = time.live_at(clock) {
            let Some(first) = answer_step::first_live(at.0) else { break };
            range.0 = range.0.max(seek::expires_key(place, first, &[]));
        }
        // Keep the cursor's own posting for valid-time pieces or a later place tied on id.
        if let Some(cursor) = after && let [Value::Timestamp(at), Value::Id(id), ..] = cursor.0.as_slice() {
            range.0 = range.0.max(seek::expires_key(place, *at, id));
        }
        let start = rows.len();
        // Each run contributes at most one page and its lookahead to the ordinary keyset merge.
        while answer_step::needs_batch(KeySpan::of(&range).is_open(), rows.len(), start, limit) {
            let wanted = NonZeroUsize::new(answer_step::batch_rows(limit, rows.len() - start, remaining))
                .ok_or_else(|| primary::unbounded("The expiry index exceeds one ordered page window"))?;
            let window = source.expiries(&predicate.table, &range, wanted, budget).await?;
            remaining = answer_step::charge(remaining, window.examined).ok_or_else(corrupt)?;
            if let Some(report) = work.as_deref_mut() { report.examined(window.examined as u64, true); }
            let mut points = BTreeMap::<Vec<u8>, BTreeSet<i64>>::new();
            for entry in &window.entries {
                let (at_place, instant, id) = seek::split_expires_key(entry).ok_or_else(corrupt)?;
                if at_place != *place || !KeySpan::of(&range).holds(entry) { return Err(corrupt()); }
                points.entry(row_key(place, id)).or_default().insert(instant);
            }
            if !points.is_empty() {
                let ranges = points.keys().map(|key| seek::row_point(key)).collect();
                let histories = source.rows(defined, ranges, time, budget).await?;
                require_point_groups(points.keys().map(Vec::as_slice), &histories)?;
                for (instants, history) in points.into_values().zip(histories) {
                    for (version, (row, origin)) in history {
                        if !row.expires.is_some_and(|at| instants.contains(&at)) || !predicate.matches(&row)
                            || after.as_ref().is_some_and(|cursor| !cursor.precedes_row(order, &row))
                        { continue; }
                        erasure.add_version(&table, version, &row.units, budget)?;
                        rows.push((row, origin));
                    }
                }
            }
            if window.exhausted { break; }
            let mut last = window.last.ok_or_else(corrupt)?;
            if !answer_step::can_resume(window.examined, KeySpan::of(&range).holds(&last)) { return Err(corrupt()); }
            last.push(0);
            range.0 = last;
        }
    }
    let answer = row_page(rows.iter().map(|(row, origin)| (row, origin)), order, false, predicate.spans_places(),
        defined.def.valid_time(), project, limit, after.as_ref(), budget, max_page_bytes)?;
    Ok((answer, erasure))
}
