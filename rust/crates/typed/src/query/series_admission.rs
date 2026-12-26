//! Request and answer checks for instant samples. Only the serving engine can
//! recompute a cursor digest from its cut, incarnation and disclosure scope.
use std::collections::BTreeSet;
use crate::{
    filter::{Filter, Keyset, Predicate, ValidSelect},
    instant::{Edit, sample_end},
    model::{MAX_ANSWER_ROWS, MAX_KEY_BYTES, Value},
    read::series::selects_address,
};
use super::{effective_limit, query_step, row_admission_step as step};

type Address<'a> = (&'a [u8], &'a [u8], i64);

pub(crate) fn position(key: &Keyset) -> Option<(&[u8], Address<'_>)> {
    match key.0.as_slice() {
        [Value::Binary(context), Value::Binary(place), Value::Binary(id), Value::Timestamp(at)]
            if context.len() == 32 => Some((context, (place, id, *at))),
        _ => None,
    }
}

pub(super) fn valid_request(
    predicate: &Predicate, ids: &BTreeSet<Vec<u8>>, prefix: Option<&[u8]>, limit: u32, staged_changes: bool,
) -> bool {
    let filter_ok = predicate.filter.as_ref().is_none_or(|filter| {
        predicate.live_instant().is_some_and(|at| *filter == Filter::live_at(at))
    });
    let window_ok = !matches!(predicate.valid, ValidSelect::Overlaps(window) if window.to.is_some_and(|to| to <= window.from));
    query_step::instant_series_shape_valid(
        ids.is_empty(), prefix.is_some(), limit, MAX_ANSWER_ROWS,
        ids.iter().all(|id| (1..=MAX_KEY_BYTES).contains(&id.len())),
        prefix.is_none_or(|p| p.len() <= MAX_KEY_BYTES), filter_ok, staged_changes, window_ok,
    )
}

pub struct SeriesPage<'a> {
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
        (1..=MAX_KEY_BYTES).contains(&place.len()) && (1..=MAX_KEY_BYTES).contains(&id.len())
            && selects_address(self.predicate, self.ids, self.prefix, place, id)
            && match self.predicate.valid {
                ValidSelect::At(t) => at <= t,
                ValidSelect::Overlaps(window) => window.from <= at && window.to.is_none_or(|end| at < end),
                ValidSelect::Present(_) | ValidSelect::All => true,
            }
    }

    fn advances(&self, previous: Address<'_>, next: Address<'_>) -> bool {
        if previous >= next { return false; }
        if (previous.0, previous.1) != (next.0, next.1) { return true; }
        match self.predicate.valid {
            ValidSelect::At(_) => false,
            ValidSelect::Present(t) => previous.2 <= t && t < next.2,
            ValidSelect::All | ValidSelect::Overlaps(_) => true,
        }
    }

    pub fn admits<'a>(&self, rows: impl ExactSizeIterator<Item = Sample<'a>>, resume: Option<&Keyset>) -> bool {
        let limit = effective_limit(self.limit);
        let count = rows.len();
        if !step::instant_series_selector_valid(self.ids.is_empty(), self.prefix.is_some(), count, limit)
            || !valid_request(self.predicate, self.ids, self.prefix, self.limit, false)
            || !self.edits.iter().all(|e| e.table == self.predicate.table && self.predicate.admits_place(&e.place))
        {
            return false;
        }
        let lower = self.after.and_then(position);
        let upper = resume.and_then(position);
        if !step::instant_series_cursors_aligned(
            self.after.is_some(), lower.is_some(), resume.is_some(), upper.is_some(),
            lower.zip(upper).is_none_or(|(a, b)| a.0 == b.0),
        ) { return false; }
        let mut last = lower.map(|(_, key)| key);
        if last.is_some_and(|key| !self.selects(key)) { return false; }
        let live = self.predicate.live_instant();
        for row in rows {
            let key = (row.place, row.id, row.from);
            if !self.selects(key) || last.is_some_and(|prior| !self.advances(prior, key))
                || row.to != sample_end(row.from)
                || live.zip(row.expires).is_some_and(|(now, deadline)| deadline <= now)
            {
                return false;
            }
            last = Some(key);
        }
        upper.is_none_or(|(_, key)| count == limit && last == Some(key))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::TableName;

    #[test]
    fn continuation_binds_context_scope_horizon_and_last_instant() {
        let predicate = Predicate {
            table: TableName::new("app", "ticks").unwrap(), places: [vec![1]].into(),
            families: Default::default(), valid: ValidSelect::Present(10), filter: None,
        };
        let cursor = |digest, place, at| Keyset(vec![
            Value::Binary(vec![digest; 32]), Value::Binary(vec![place]), Value::Binary(vec![2]), Value::Timestamp(at),
        ]);
        let ids = [vec![2]].into();
        let lower = cursor(1, 1, 9);
        let page = SeriesPage { predicate: &predicate, ids: &ids, prefix: None, limit: 1, after: Some(&lower), edits: &[] };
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
