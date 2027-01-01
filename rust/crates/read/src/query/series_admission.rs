//! Request and answer checks for instant samples. Only the serving engine can
//! recompute a cursor digest from its cut, incarnation and scope admission.
#[path = "series_admission_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod series_admission_step;

use rtdb_storage_encoding::MAX_ANSWER_ROWS;
use series_admission_step as series;
use std::collections::BTreeSet;
use crate::filter::{Filter, Keyset, Predicate, ValidSelect};
use rtdb_series::instant::Edit;
use rtdb_schema::{instant::sample_end, model::{MAX_KEY_BYTES, Value}};
use super::{effective_limit, query_step, row_admission_step as step, series_step};

pub(crate) fn selects_address(
    predicate: &Predicate, ids: &BTreeSet<Vec<u8>>, prefix: Option<&[u8]>,
    place: &[u8], id: &[u8],
) -> bool {
    let admitted = predicate.admits_place(place);
    let listed = series_step::asks_ids(admitted, prefix.is_some()) && ids.contains(id);
    series_step::selected_id(admitted, prefix.map(|p| id.starts_with(p)), listed)
}

type Address<'a> = (&'a [u8], &'a [u8], i64);

pub(crate) fn position(key: &Keyset) -> Option<(&[u8], Address<'_>)> {
    match key.0.as_slice() {
        [Value::Binary(context), Value::Binary(place), Value::Binary(id), Value::Timestamp(at)]
            if series::context_width(context.len()) => Some((context, (place, id, *at))),
        _ => None,
    }
}

pub(super) fn valid_request(
    predicate: &Predicate, ids: &BTreeSet<Vec<u8>>, prefix: Option<&[u8]>, limit: u32, staged_changes: bool,
) -> bool {
    let filter_ok = series::live_filter(
        predicate.filter.is_some(), predicate.live_instant().map(|at| predicate.filter.as_ref() == Some(&Filter::live_at(at))),
    );
    let window_ok = series::request_window(match predicate.valid {
        ValidSelect::Overlaps(window) => Some((window.from, window.to)),
        ValidSelect::At(_) | ValidSelect::Present(_) | ValidSelect::All => None,
    });
    query_step::instant_series_shape_valid(
        ids.is_empty(), prefix.is_some(), limit, MAX_ANSWER_ROWS,
        ids.iter().all(|id| series::key_width(id.len(), MAX_KEY_BYTES)),
        series::prefix_width(prefix.map(<[u8]>::len), MAX_KEY_BYTES), filter_ok, staged_changes, window_ok,
    )
}

pub struct SeriesPage<'a> {
    pub direction: &'a super::SeriesDirection,
    pub predicate: &'a Predicate,
    pub ids: &'a BTreeSet<Vec<u8>>,
    pub prefix: Option<&'a [u8]>,
    pub limit: u32,
    pub after: Option<&'a Keyset>,
    pub edits: &'a [Edit],
}

#[derive(Clone, Copy)]
pub struct Sample<'a> {
    pub place: &'a [u8],
    pub id: &'a [u8],
    pub from: i64,
    pub to: Option<i64>,
    pub expires: Option<i64>,
}

impl SeriesPage<'_> {
    fn selects(&self, (place, id, at): Address<'_>) -> bool {
        series::address_widths(place.len(), id.len(), MAX_KEY_BYTES)
            && selects_address(self.predicate, self.ids, self.prefix, place, id)
            && match self.predicate.valid {
                ValidSelect::At(t) => series::at_or_before(at, t),
                ValidSelect::Overlaps(window) => series::in_window(at, window.from, window.to),
                ValidSelect::Present(_) | ValidSelect::All => true,
            }
    }

    fn advances(&self, previous: Address<'_>, next: Address<'_>) -> bool {
        let order = match self.predicate.valid {
            ValidSelect::At(_) => series::SeriesOrder::Single,
            ValidSelect::Present(t) => series::SeriesOrder::Around(t),
            ValidSelect::All | ValidSelect::Overlaps(_) => series::SeriesOrder::Increasing,
        };
        let increasing = if series::reverse_samples(order, matches!(self.direction, super::SeriesDirection::Descending)) {
            (previous.0, previous.1, !previous.2) < (next.0, next.1, !next.2)
        } else { previous < next };
        series::follows_sample(order, increasing, (previous.0, previous.1) == (next.0, next.1), previous.2, next.2)
    }

    fn request_admitted(&self, count: usize, limit: usize) -> bool {
        step::instant_series_selector_valid(self.ids.is_empty(), self.prefix.is_some(), count, limit)
            && valid_request(self.predicate, self.ids, self.prefix, self.limit, false)
            && self.edits.iter().all(|edit| series::edit_allowed(
                edit.table == self.predicate.table, self.predicate.admits_place(&edit.place),
            ))
    }

    fn sample_admitted(&self, last: Option<Address<'_>>, row: Sample<'_>, live: Option<i64>) -> bool {
        let key = (row.place, row.id, row.from);
        series::sample_step(
            self.selects(key), last.map(|prior| self.advances(prior, key)),
            row.to == sample_end(row.from), series::unexpired(live, row.expires),
        )
    }

    fn aligned(&self, resume: Option<&Keyset>, lower: Option<&[u8]>, upper: Option<&[u8]>) -> bool {
        step::instant_series_cursors_aligned(
            self.after.is_some(), lower.is_some(), resume.is_some(), upper.is_some(),
            lower.zip(upper).is_none_or(|(a, b)| a == b),
        )
    }

    pub fn admits<'a>(&self, rows: impl ExactSizeIterator<Item = Sample<'a>>, resume: Option<&Keyset>) -> bool {
        let limit = effective_limit(self.limit);
        let count = rows.len();
        if !self.request_admitted(count, limit) { return false; }
        let lower = self.after.and_then(position);
        let upper = resume.and_then(position);
        let aligned = self.aligned(resume, lower.map(|p| p.0), upper.map(|p| p.0));
        let last = lower.map(|(_, key)| key);
        if !series::cursor_ready(aligned, last.is_some(), last.is_some_and(|key| self.selects(key))) {
            return false;
        }
        self.rows_admitted(rows, last, upper.map(|p| p.1), count, limit)
    }

    fn rows_admitted<'a>(
        &self, mut rows: impl Iterator<Item = Sample<'a>>, last: Option<Address<'_>>,
        upper: Option<Address<'_>>, count: usize, limit: usize,
    ) -> bool {
        let live = self.predicate.live_instant();
        let mut last = last;
        rows.all(|row| {
            let admitted = self.sample_admitted(last, row, live);
            last = Some((row.place, row.id, row.from));
            admitted
        }) && upper.is_none_or(|key| series::resume_at_last(count, limit, last == Some(key)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_schema::model::TableName;

    #[test]
    fn only_a_new_series_can_restart_a_present_pair() {
        let mut predicate = Predicate {
            table: TableName::new("app", "ticks").unwrap(), partition_in: [vec![1]].into(),
            partition_prefixes: Default::default(), valid: ValidSelect::Present(0), filter: None,
        };
        let ids = [vec![1], vec![2]].into();
        let sample = |id: &'static [u8], from| Sample { place: &[1], id, from, to: sample_end(from), expires: None };
        let before = sample(&[1], i64::MIN);
        let at = sample(&[1], 0);
        let next = sample(&[1], 1);
        let later = sample(&[1], i64::MAX);
        let other = sample(&[2], i64::MIN);
        let page = SeriesPage { direction: &super::super::SeriesDirection::Ascending, predicate: &predicate, ids: &ids, prefix: None, limit: 3, after: None, edits: &[] };
        assert!(page.admits([at, next, other].into_iter(), None));
        assert!(!page.admits([before, at].into_iter(), None));
        assert!(!page.admits([at, next, later].into_iter(), None));
        assert!(!page.admits([other, at].into_iter(), None));
        predicate.valid = ValidSelect::At(0);
        let point = SeriesPage { direction: &super::super::SeriesDirection::Ascending, predicate: &predicate, ids: &ids, prefix: None, limit: 3, after: None, edits: &[] };
        assert!(point.admits([before, other].into_iter(), None));
        assert!(!point.admits([before, at].into_iter(), None));
        assert!(!point.admits([next].into_iter(), None));
    }

    #[test]
    fn continuation_binds_context_scope_horizon_and_last_instant() {
        let predicate = Predicate {
            table: TableName::new("app", "ticks").unwrap(), partition_in: [vec![1]].into(),
            partition_prefixes: Default::default(), valid: ValidSelect::Present(10), filter: None,
        };
        let cursor = |digest, place, at| Keyset(vec![
            Value::Binary(vec![digest; 32]), Value::Binary(vec![place]), Value::Binary(vec![2]), Value::Timestamp(at),
        ]);
        let ids = [vec![2]].into();
        let lower = cursor(1, 1, 9);
        let page = SeriesPage { direction: &super::super::SeriesDirection::Ascending, predicate: &predicate, ids: &ids, prefix: None, limit: 1, after: Some(&lower), edits: &[] };
        let row = Sample { place: &[1], id: &[2], from: i64::MAX, to: None, expires: None };
        assert!(page.admits([row].into_iter(), Some(&cursor(1, 1, i64::MAX))));
        assert!(!page.admits([row].into_iter(), Some(&cursor(2, 1, i64::MAX))));
        assert!(!page.admits([row].into_iter(), Some(&cursor(1, 1, 11))));
        assert!(!page.admits([Sample { from: 10, to: Some(11), ..row }].into_iter(), None));
        assert!(!page.admits([Sample { from: 11, to: Some(13), ..row }].into_iter(), None));
        let foreign = cursor(1, 3, 9);
        let wrong = SeriesPage { after: Some(&foreign), ..page };
        assert!(!wrong.admits(std::iter::empty(), None));
    }
}
