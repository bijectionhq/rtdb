//! Streaming page validation for clients with native or columnar answers.
//! Feed one page in delivery order, across all batches. Stop at the first
//! rejected row and call `finish` even for an empty page. The caller still
//! checks projection, staged origins and the definition at the served cut
//! (see [`super::Query::check_row_page`] for table-dependent tie rules).
use rtdb_storage_encoding::primary_order::primary_cmp;
use super::{binding, effective_limit, row_admission_step as step, unit_page_key};
use crate::filter::{Keyset, OrderKey, Predicate};
use super::primary::primary_position;
use rtdb_schema::model::{MAX_KEY_BYTES, Value};

fn selected(predicate: &Predicate, place: &[u8], id: &[u8]) -> bool {
    step::row_address(id.len(), Some(place.len()), MAX_KEY_BYTES) && predicate.admits_place(place)
}

fn selected_key(predicate: &Predicate, key: &[u8]) -> bool {
    binding::row_named(key, MAX_KEY_BYTES).is_some_and(|(place, _)| predicate.admits_place(&place))
}

fn selected_position(predicate: &Predicate, order: &[OrderKey], cursor: &Keyset) -> bool {
    let Some(Value::Id(id)) = cursor.0.get(order.len()) else { return false };
    let place = cursor.place(order);
    step::ordered_cursor(
        cursor.ties(order).is_some(), id.len(), place.map(<[u8]>::len), MAX_KEY_BYTES,
        place.is_some_and(|p| predicate.admits_place(p)),
    )
}

/// A row page sorted by column values, then id and the retained ties.
pub struct OrderedPage<'a> {
    predicate: &'a Predicate,
    order: &'a [OrderKey],
    after: Option<&'a Keyset>,
    last: Option<Keyset>,
}

impl<'a> OrderedPage<'a> {
    pub fn new(predicate: &'a Predicate, order: &'a [OrderKey], after: Option<&'a Keyset>) -> Option<Self> {
        if after.is_some_and(|key| !selected_position(predicate, order, key)) { return None; }
        Some(Self { predicate, order, after, last: None })
    }

    /// The input key carries exactly the order values and id before ties.
    #[must_use]
    pub fn push(&mut self, key: Keyset, place: &[u8], start: i64) -> bool {
        let Some(Value::Id(id)) = key.0.get(self.order.len()) else { return false };
        if !step::ordered_width(key.0.len(), self.order.len(), selected(self.predicate, place, id)) {
            return false;
        }
        let position = key.with_ties(place, start, true, true);
        let advanced = match &self.last {
            Some(prev) => Some(Keyset::compare(self.order, prev, &position).is_lt()),
            None => self.after.map(|bound| bound.precedes_position(self.order, &position)),
        };
        self.last = Some(position);
        step::admits_row_boundary(true, advanced, None)
    }

    #[must_use]
    pub fn finish(self, boundary: Option<&Keyset>) -> bool {
        boundary.is_none_or(|resume| {
            step::ordered_end(
                selected_position(self.predicate, self.order, resume),
                resume.is_page_position(self.order, self.predicate.spans_places(), resume.valid_start(self.order).is_some()),
                self.after.map(|bound| bound.precedes_position(self.order, resume)),
                self.last.map(|last| last.0.starts_with(&resume.0)),
            )
        })
    }
}

type Position<'a> = (&'a [u8], Option<i64>);

enum Mode<'a> {
    Primary { reverse: bool, boundary: Option<Position<'a>> },
    Unit { limit: usize, identities: step::UnitCount, boundary: Option<&'a [u8]> },
}

/// A primary or unit page. Both walk physical identities, with valid starts
/// ascending within an identity even when the primary key order is reversed.
pub struct StoragePage<'a> {
    predicate: &'a Predicate,
    lower: Option<Position<'a>>,
    last: Option<(Vec<u8>, i64)>,
    mode: Mode<'a>,
}

impl<'a> StoragePage<'a> {
    pub fn primary(
        predicate: &'a Predicate, reverse: bool, after: Option<&'a Keyset>, resume: Option<&'a Keyset>,
    ) -> Option<Self> {
        let lower = after.and_then(primary_position);
        let boundary = resume.and_then(primary_position);
        if !step::primary_bounds(
            after.is_some(), lower.map(|(_, start)| start.is_some()),
            resume.is_some(), boundary.map(|(_, end)| end.is_some()),
            lower.is_some_and(|(key, _)| selected_key(predicate, key)),
        ) {
            return None;
        }
        Some(Self { predicate, lower, last: None, mode: Mode::Primary { reverse, boundary } })
    }

    pub fn unit(
        predicate: &'a Predicate, limit: u32, after: Option<&'a Keyset>, resume: Option<&'a Keyset>,
    ) -> Option<Self> {
        let lower = match after {
            Some(cursor) => Some((unit_page_key(cursor).filter(|key| selected_key(predicate, key))?, None)),
            None => None,
        };
        let boundary = match resume {
            Some(cursor) => Some(unit_page_key(cursor)?),
            None => None,
        };
        let mode = Mode::Unit { limit: effective_limit(limit), identities: step::UnitCount::Within(0), boundary };
        Some(Self { predicate, lower, last: None, mode })
    }

    fn next_key(&self, place: &[u8], id: &[u8], from: i64) -> Option<Vec<u8>> {
        if !selected(self.predicate, place, id) { return None; }
        let key = rtdb_storage_encoding::row_key::row_key(place, id);
        let bound = self.last.as_ref().map(|(key, start)| (key.as_slice(), Some(*start))).or(self.lower);
        let reverse = matches!(self.mode, Mode::Primary { reverse: true, .. });
        let advanced = bound.map(|bound| primary_cmp(reverse, &key, from, bound).is_gt());
        step::admits_row_boundary(true, advanced, None).then_some(key)
    }

    #[must_use]
    pub fn push(&mut self, place: &[u8], id: &[u8], from: i64) -> bool {
        let Some(key) = self.next_key(place, id, from) else { return false; };
        if let Mode::Unit { identities, limit, .. } = &mut self.mode {
            let repeated = self.last.as_ref().is_some_and(|(previous, _)| previous == &key);
            *identities = step::unit_next(*identities, *limit, repeated);
        }
        self.last = Some((key, from));
        true
    }

    #[must_use]
    pub fn finish(self) -> bool {
        match self.mode {
            Mode::Primary { reverse, boundary } => boundary.is_none_or(|end| {
                step::admits_row_boundary(
                    selected_key(self.predicate, end.0),
                    self.lower.map(|start| primary_cmp(reverse, end.0, step::boundary_start(end.1), start).is_gt()),
                    self.last.map(|(key, from)| primary_cmp(reverse, &key, from, end).is_le()),
                )
            }),
            Mode::Unit { limit, identities, boundary } => step::unit_end(
                identities, limit, boundary.map(|end| self.last.map(|(key, _)| key.as_slice() == end)),
            ),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::filter::{Column, ValidSelect};
    use rtdb_schema::model::TableName;

    fn predicate() -> Predicate {
        Predicate {
            table: TableName::new("app", "docs").unwrap(),
            partition_in: [b"public".to_vec()].into(),
            partition_prefixes: Default::default(), valid: ValidSelect::All, filter: None,
        }
    }

    fn key(place: &[u8], id: &[u8], from: Option<i64>) -> Keyset {
        let mut key = Keyset(vec![Value::Binary(rtdb_storage_encoding::row_key::row_key(place, id))]);
        if let Some(from) = from { key.0.push(Value::Timestamp(from)); }
        key
    }

    #[test]
    fn ordered_bounds_distinguish_omitted_empty_and_foreign_places() {
        let p = predicate();
        let row = Keyset(vec![Value::Id(vec![1])]);
        assert!(OrderedPage::new(&p, &[], Some(&row)).is_some());
        for place in [b"".as_slice(), b"private".as_slice()] {
            let bound = row.clone().with_ties(place, 0, true, false);
            assert!(OrderedPage::new(&p, &[], Some(&bound)).is_none());
        }
        let full = row.with_ties(b"public", 0, true, false);
        assert!(OrderedPage::new(&p, &[], Some(&full)).is_some());
        assert!(!OrderedPage::new(&p, &[], None).unwrap().finish(Some(&full)));
        for id in [vec![], vec![0; MAX_KEY_BYTES + 1]] {
            let bound = Keyset(vec![Value::Id(id)]);
            assert!(OrderedPage::new(&p, &[], Some(&bound)).is_none());
        }
    }

    #[test]
    fn primary_bounds_preserve_precision_and_unit_resumes_name_the_last_identity() {
        let p = predicate();
        let a = key(b"public", b"a", None);
        let b = key(b"public", b"b", None);
        let timed = key(b"public", b"b", Some(i64::MIN));
        let malformed = Keyset(vec![]);
        assert!(StoragePage::primary(&p, false, Some(&a), Some(&timed)).is_none());
        assert!(StoragePage::primary(&p, true, Some(&timed), Some(&a)).is_none());
        assert!(StoragePage::primary(&p, false, None, Some(&timed)).is_some());
        assert!(StoragePage::primary(&p, false, Some(&malformed), None).is_none());
        assert!(StoragePage::primary(&p, false, None, Some(&malformed)).is_none());
        let mut unit = StoragePage::unit(&p, 2, None, Some(&b)).unwrap();
        assert!(unit.push(b"public", b"a", 1));
        assert!(!unit.finish());
        assert!(StoragePage::unit(&p, 1, None, None).unwrap().finish());
    }

    #[test]
    fn unit_pages_require_a_selected_start_and_count_identities_across_slices() {
        let p = predicate();
        for bad in [
            Keyset(vec![]), Keyset(vec![Value::Binary(vec![1])]),
            key(b"public", b"", None), key(b"private", b"a", None), key(b"public", b"a", Some(0)),
        ] {
            assert!(StoragePage::unit(&p, 1, Some(&bad), None).is_none());
        }
        let a = key(b"public", b"a", None);
        let b = key(b"public", b"b", None);
        let mut one = StoragePage::unit(&p, 1, Some(&a), Some(&b)).unwrap();
        assert!(one.push(b"public", b"b", 1));
        assert!(one.push(b"public", b"b", 2));
        assert!(one.finish());
        let mut two = StoragePage::unit(&p, 1, None, None).unwrap();
        assert!(two.push(b"public", b"a", 0));
        assert!(two.push(b"public", b"b", 0));
        assert!(!two.finish());
        let mut repeated = StoragePage::unit(&p, 1, Some(&a), None).unwrap();
        assert!(!repeated.push(b"public", b"a", 1));
        assert!(!StoragePage::unit(&p, 1, None, Some(&b)).unwrap().finish());
    }

    #[test]
    fn extra_order_ties_and_over_budget_units_cannot_pass_as_whole_pages() {
        let p = predicate();
        let mut ordered = OrderedPage::new(&p, &[], None).unwrap();
        let extra = Keyset(vec![Value::Id(vec![1]), Value::Timestamp(1)]);
        assert!(!ordered.push(extra, b"public", 1));
        assert!(!step::ordered_width(0, usize::MAX, true));

        let mut page = StoragePage::unit(&p, 1, None, None).unwrap();
        assert!(page.push(b"public", b"a", 1));
        assert!(page.push(b"public", b"b", 1));
        assert!(page.push(b"public", b"b", 2));
        assert!(!page.finish());

        let full = step::UnitCount::Within(usize::MAX);
        assert!(matches!(step::unit_next(full, usize::MAX, false), step::UnitCount::Exceeded));
        assert!(matches!(step::unit_next(full, usize::MAX, true), step::UnitCount::Within(usize::MAX)));
    }

    #[test]
    fn reverse_primary_keys_keep_starts_ascending_and_cover_the_last_row() {
        let p = predicate();
        let lower = key(b"public", b"b", Some(1));
        let end = key(b"public", b"a", Some(3));
        let mut page = StoragePage::primary(&p, true, Some(&lower), Some(&end)).unwrap();
        assert!(page.push(b"public", b"b", 2));
        assert!(page.push(b"public", b"a", 0));
        assert!(page.finish());
        let mut short = StoragePage::primary(&p, true, Some(&lower), Some(&end)).unwrap();
        assert!(short.push(b"public", b"a", 4));
        assert!(!short.finish());
        assert!(!StoragePage::primary(&p, true, Some(&end), Some(&lower)).unwrap().finish());
        let malformed = Keyset(vec![Value::Id(vec![1])]);
        assert!(StoragePage::primary(&p, true, None, Some(&malformed)).is_none());
        assert!(StoragePage::primary(&p, true, Some(&lower), Some(&key(b"public", b"a", None))).is_none());
    }

    #[test]
    fn descending_order_keeps_id_ties_ascending_and_matches_resume_precision() {
        let p = predicate();
        let order = [OrderKey { column: Column::Field("rank".into()), descending: true }];
        let at = |rank, id| Keyset(vec![Value::Timestamp(rank), Value::Id(vec![id])]);
        let start = at(4, 1);
        let mut page = OrderedPage::new(&p, &order, Some(&start)).unwrap();
        assert!(page.push(at(4, 2), b"public", 0));
        assert!(page.push(at(3, 1), b"public", 0));
        assert!(page.finish(Some(&at(3, 1))));
        assert!(!OrderedPage::new(&p, &order, Some(&start)).unwrap().finish(Some(&start)));
        let mut page = OrderedPage::new(&p, &order, None).unwrap();
        assert!(page.push(at(3, 2), b"public", 0));
        assert!(!page.finish(Some(&at(3, 1))));
    }
}
