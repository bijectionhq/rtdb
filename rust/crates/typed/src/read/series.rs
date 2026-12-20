//! One passive selection for delivery and validation. Every page witnesses the
//! entire answer, including an unseen successor and currently vacant ids.
use std::{collections::BTreeMap, ops::Bound::{Excluded, Unbounded}};
use rtdb_value::{coord::Version, error::Result, labels::RowAccess, timestamp::Timestamp, unit_digest::UnitDigest};
use sha2::{Digest, Sha256};
use crate::{
    filter::{Keyset, ValidSelect},
    instant::{Reduction, Sample},
    model::{Row, Value, PLACE},
    query::{Answer, Query, Shape, effective_limit},
    recorded_answer::AnswerErasure,
};
use super::{AdapterOrigin, AdapterRow, Admission, SectionPageCut, invalid_predicate};

pub type Timeline = BTreeMap<i64, (Version, Sample)>;
pub type Series = BTreeMap<(Vec<u8>, Vec<u8>), Timeline>;

pub fn selects(query: &Query, place: &[u8], id: &[u8]) -> bool {
    let Shape::InstantSeries { ids, prefix, .. } = &query.shape else { return false };
    query.predicate.admits_place(place) && prefix.as_ref().map_or_else(|| ids.contains(id), |p| id.starts_with(p))
}

pub struct Selection {
    rows: Vec<AdapterRow>,
    pub digest: [u8; 32],
    pub erasure: AnswerErasure,
}

fn selected_times(live: &Timeline, valid: ValidSelect) -> Vec<i64> {
    match valid {
        ValidSelect::All => live.keys().copied().collect(),
        ValidSelect::Overlaps(window) => live.range(window.from..)
            .take_while(|(at, _)| window.to.is_none_or(|to| **at < to)).map(|(&at, _)| at).collect(),
        ValidSelect::At(t) | ValidSelect::Present(t) => {
            let previous = live.range(..=t).next_back().map(|(&at, _)| at);
            let next = live.range((Excluded(t), Unbounded)).next().map(|(&at, _)| at);
            previous.into_iter().chain(next.filter(|_| matches!(valid, ValidSelect::Present(_)))).collect()
        }
    }
}

pub fn select(
    query: &Query, mut series: Series, time: Timestamp, access: RowAccess<'_>, visibility: Option<&str>,
    closed: impl Fn(&UnitDigest) -> bool, budget: &mut impl Admission,
) -> Result<Selection> {
    let mut overlays = BTreeMap::<_, Reduction>::new();
    let mut erasure = AnswerErasure::default();
    for edit in &query.staged.instant_series {
        if edit.table != query.predicate.table || !query.predicate.admits_place(&edit.place) {
            return Err(invalid_predicate("Series edits must belong to the selected table and places"));
        }
        budget.charge((crate::changes::series_event_bytes(edit) as u64).saturating_mul(2))?;
        if let crate::instant::Op::Put(sample) = &edit.op {
            if sample.is_erased(&closed) { return Err(invalid_predicate("A staged series unit is closed")); }
            erasure.add_unit_refs(&sample.units, budget)?;
        }
        if selects(query, &edit.place, &edit.series_id) {
            overlays.entry((edit.place.clone(), edit.series_id.clone())).or_default().push(&edit.op);
        }
    }
    for (key, overlay) in overlays {
        overlay.overlay(series.entry(key).or_default(), |sample| (Version(0), sample.clone()));
    }
    let mut rows = Vec::new();
    let mut digest = Sha256::new_with_prefix(b"rtdb.instant.selection/v1\0");
    for ((place, id), mut live) in series {
        live.retain(|_, (_, sample)| {
            let label = visibility.map(|column| if column == PLACE { place.as_slice() } else { sample.label.as_slice() });
            access.admits(label) && !sample.is_erased(&closed) && sample.expires_micros.is_none_or(|end| time.0 < end)
                && sample.expires_after_micros.is_none_or(|offset| offset > 0)
        });
        for at in selected_times(&live, query.predicate.valid) {
            let (version, sample) = live.remove(&at).expect("selected sample");
            budget.charge((256 + place.len() + id.len() + sample.label.len() + sample.value.len()) as u64)?;
            let row = sample.into_row(place.clone(), id.clone());
            erasure.add_units(&row, budget)?;
            digest.update(bincode::serialize(&(version.0, &row)).map_err(|_| invalid_predicate("Invalid series row"))?);
            let origin = if version.0 == 0 { AdapterOrigin::Staged }
                else { AdapterOrigin::Committed { database: None, position: version.0 } };
            rows.push((row, origin));
        }
    }
    Ok(Selection { rows, digest: digest.finalize().into(), erasure })
}

impl Selection {
    pub fn holds_at(&self, valid: ValidSelect, commit: Timestamp) -> bool {
        let ValidSelect::Present(t) = valid else { return true; };
        !valid.before_present(commit.0)
            && !self.rows.iter().any(|(row, _)| t < row.valid.from && row.valid.from <= commit.0)
    }

    /// Residual replay after origin-sensitive equality. A span cannot insert,
    /// and removing a selected committed version cannot restore that version.
    /// A retained point, however, may have been a put before body closure.
    pub fn intersects(&self, query: &Query, edit: &crate::instant::Edit) -> bool {
        use crate::instant::{Edit, Op};
        if edit.table != query.predicate.table || !selects(query, &edit.place, &edit.series_id) { return false; }
        let at = match &edit.op {
            Op::Put(sample) => sample.at_micros,
            Op::Point(t) => *t,
            Op::Span { .. } => return false,
        };
        let relevant = match query.predicate.valid {
            ValidSelect::All => true,
            ValidSelect::Overlaps(window) => window.from <= at && window.to.is_none_or(|end| at < end),
            ValidSelect::At(t) | ValidSelect::Present(t) => {
                let key = (&edit.place, &edit.series_id);
                let start = self.rows.partition_point(|(row, _)| (&row.place, &row.id) < key);
                let mut times = self.rows[start..].iter().take_while(|(row, _)| (&row.place, &row.id) == key)
                    .map(|(row, _)| row.valid.from);
                if at <= t {
                    !times.any(|other| at < other && other <= t)
                } else {
                    matches!(query.predicate.valid, ValidSelect::Present(_))
                        && !times.any(|other| t < other && other < at)
                }
            }
        };
        relevant && Edit::deciding(&query.staged.instant_series, &edit.table, &edit.place, &edit.series_id, at).is_none()
    }

    pub(super) fn page(self, query: &Query, cut: &SectionPageCut) -> Result<(Answer<AdapterRow>, AnswerErasure)> {
        let Shape::InstantSeries { ids, prefix, limit, after } = &query.shape else { unreachable!() };
        let binding = (&query.predicate, ids, prefix, &query.staged, cut.cut.basis.database_id(),
            cut.cut.basis.position(), cut.scope, cut.erasures, cut.incarnation, self.digest);
        let context = Sha256::digest(bincode::serialize(&binding).map_err(|_| invalid_predicate("Invalid series cursor"))?).to_vec();
        let cursor = |row: &Row| Keyset(vec![Value::Binary(context.clone()), Value::Binary(row.place.clone()),
            Value::Binary(row.id.clone()), Value::Timestamp(row.valid.from)]);
        let start = match after {
            None => 0,
            Some(key) => self.rows.iter().position(|(row, _)| cursor(row) == *key)
                .ok_or_else(|| invalid_predicate("The series cursor must continue the same visible selection and cut"))? + 1,
        };
        let limit = effective_limit(*limit);
        let more = self.rows.len() > start + limit;
        let rows: Vec<_> = self.rows.into_iter().skip(start).take(limit).collect();
        let resume = rows.last().filter(|_| more).map(|(row, _)| cursor(row));
        Ok((Answer::Rows { rows, resume }, self.erasure))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{filter::Predicate, instant::{Edit, Op}, model::{TableName, ValidTime}, workspace::Workspace};
    use rtdb_value::coord::{Cut, TimedCut};

    fn sample(at: i64) -> Sample {
        Sample { at_micros: at, value: vec![1], label: vec![1], units: Default::default(),
            expires_micros: None, accepted_micros: None, expires_after_micros: None }
    }

    fn query(valid: ValidSelect) -> Query {
        Query {
            predicate: Predicate { table: TableName::new("app", "ticks").unwrap(), places: [vec![1], vec![2]].into(),
                families: Default::default(), valid, filter: None },
            shape: Shape::InstantSeries { ids: Default::default(), prefix: Some(vec![3]), limit: 1, after: None },
            staged: Default::default(), section_after: None,
        }
    }

    fn select_at(query: &Query, times: &[i64]) -> Selection {
        let live = times.iter().map(|&at| (at, (Version(1), sample(at)))).collect();
        select(query, Series::from([((vec![1], vec![3]), live)]), Timestamp(0),
            RowAccess::All, None, |_| false, &mut Workspace::default()).unwrap()
    }

    #[test]
    fn horizon_and_negative_space_are_witnessed_before_paging() {
        let mut query = query(ValidSelect::Present(10));
        let cut = SectionPageCut { cut: TimedCut { basis: Cut::new([2; 16], 7), system_time: Timestamp(0) },
            scope: [0; 32], erasures: [0; 32], incarnation: 1 };
        let observed = select_at(&query, &[5, 20]);
        assert!(!observed.holds_at(query.predicate.valid, Timestamp(9)));
        assert!(observed.holds_at(query.predicate.valid, Timestamp(19)));
        assert!(!observed.holds_at(query.predicate.valid, Timestamp(20)));
        assert_ne!(observed.digest, select_at(&query, &[5, 15, 20]).digest);
        assert_ne!(observed.digest, select_at(&query, &[5]).digest);
        assert_ne!(observed.digest, select_at(&query, &[20]).digest);
        assert_ne!(select_at(&query, &[]).digest, select_at(&query, &[20]).digest);
        assert_eq!(observed.digest, select_at(&query, &[4, 5, 20, 21]).digest);
        let (Answer::Rows { rows, resume: Some(key) }, _) = observed.page(&query, &cut).unwrap() else { panic!() };
        assert_eq!(rows[0].0.valid.from, 5);
        let Shape::InstantSeries { after, .. } = &mut query.shape else { panic!() };
        *after = Some(key);
        let (Answer::Rows { rows, resume: None }, _) = select_at(&query, &[5, 20]).page(&query, &cut).unwrap() else { panic!() };
        assert_eq!(rows[0].0.valid.from, 20);
        let later = SectionPageCut { cut: TimedCut { basis: Cut::new([2; 16], 8), system_time: Timestamp(0) }, ..cut };
        assert!(select_at(&query, &[5, 20]).page(&query, &later).is_err());
    }

    #[test]
    fn closing_a_replacement_preserves_its_point_and_the_unseen_dependency() {
        let query = query(ValidSelect::Present(10));
        let answer = select_at(&query, &[5, 20]);
        let mut replacement = sample(20);
        replacement.units.insert(b"unit/closed".to_vec());
        let mut edit = Edit { table: query.predicate.table.clone(), place: vec![1], series_id: vec![3],
            op: Op::Put(replacement), key_payload: vec![1], label: vec![1] };
        crate::changes::purge_series_event(&mut edit, |unit| *unit == UnitDigest::of(b"unit/closed"));
        assert_eq!(edit.op, Op::Point(20));
        assert!(answer.intersects(&query, &edit));
        edit.op = Op::Span { from: -10, to: Some(5) };
        assert!(!answer.intersects(&query, &edit));
        edit.op = Op::Point(21);
        assert!(!answer.intersects(&query, &edit));
        edit.place = vec![2];
        assert!(answer.intersects(&query, &edit));
        edit.series_id = vec![4];
        assert!(!answer.intersects(&query, &edit));
    }

    #[test]
    fn only_unmasked_insertions_can_disturb_an_equal_answer() {
        let mut query = query(ValidSelect::Present(10));
        let edit = |op| Edit { table: TableName::new("app", "ticks").unwrap(), place: vec![1],
            series_id: vec![3], op, key_payload: vec![1], label: vec![1] };
        query.staged.instant_series = vec![edit(Op::Put(sample(8))),
            edit(Op::Span { from: 6, to: Some(9) }), edit(Op::Put(sample(7)))];
        let answer = select_at(&query, &[5, 20]);
        for (at, hit) in [(5, false), (7, false), (8, false), (9, true), (10, true),
                          (11, true), (20, true), (21, false)] {
            assert_eq!(answer.intersects(&query, &edit(Op::Put(sample(at)))), hit);
        }
        assert!(!answer.intersects(&query, &edit(Op::Span { from: 9, to: Some(20) })));
        assert!(answer.intersects(&query, &edit(Op::Point(15))));
        query.predicate.valid = ValidSelect::At(10);
        assert!(!select_at(&query, &[]).intersects(&query, &edit(Op::Put(sample(11)))));
        query.predicate.valid = ValidSelect::Overlaps(ValidTime { from: 10, to: Some(12) });
        let empty = select_at(&query, &[]);
        assert!(empty.intersects(&query, &edit(Op::Put(sample(10)))));
        assert!(!empty.intersects(&query, &edit(Op::Put(sample(12)))));
    }

    #[test]
    fn replacing_an_identical_predecessor_changes_its_origin_and_witness() {
        let query = query(ValidSelect::At(10));
        let first = select_at(&query, &[5, 20]);
        let live = Timeline::from([(5, (Version(2), sample(5)))]);
        let second = select(&query, Series::from([((vec![1], vec![3]), live)]), Timestamp(0),
            RowAccess::All, None, |_| false, &mut Workspace::default()).unwrap();
        assert_eq!(first.rows[0].0, second.rows[0].0);
        assert_ne!(first.digest, second.digest);
    }

    #[test]
    fn immediately_expired_staged_replacement_still_retracts_the_previous_value() {
        let mut query = query(ValidSelect::At(10));
        let mut replacement = sample(10);
        replacement.expires_after_micros = Some(0);
        query.staged.instant_series.push(Edit {
            table: query.predicate.table.clone(), place: vec![1], series_id: vec![3],
            op: Op::Put(replacement), key_payload: vec![], label: vec![1],
        });
        assert_eq!(select_at(&query, &[5, 10]).rows[0].0.valid.from, 5);
    }

    #[test]
    fn visibility_and_ordered_overlay_precede_predecessor_selection() {
        let mut query = query(ValidSelect::At(10));
        let mut hidden = sample(10);
        hidden.label = vec![2];
        let live = Timeline::from([(5, (Version(1), sample(5))), (10, (Version(2), hidden))]);
        let labels = [vec![1]].into();
        let scoped = select(&query, Series::from([((vec![1], vec![3]), live)]), Timestamp(0),
            RowAccess::Labels(&labels), Some("label"), |_| false, &mut Workspace::default()).unwrap();
        assert_eq!(scoped.rows[0].0.valid.from, 5);
        for op in [Op::Put(sample(9)), Op::Span { from: 6, to: Some(11) }, Op::Put(sample(8))] {
            query.staged.instant_series.push(Edit { table: query.predicate.table.clone(), place: vec![1],
                series_id: vec![3], op, key_payload: vec![], label: vec![1] });
        }
        let answer = select_at(&query, &[5, 10]);
        assert_eq!(answer.rows[0].0.valid.from, 8);
        assert_eq!(answer.rows[0].1, AdapterOrigin::Staged);
        query.predicate.valid = ValidSelect::Overlaps(ValidTime { from: 5, to: Some(8) });
        assert_eq!(select_at(&query, &[5, 10]).rows.len(), 1);
    }
}
