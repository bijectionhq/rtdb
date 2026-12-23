use std::{collections::{BTreeMap, BTreeSet, HashMap}, mem::{Discriminant, discriminant}, sync::Arc};

use rtdb_typed::{
    filter::{Column, Compare, Filter, Keyset, KeysetSide, OrderKey},
    model::{Row, Value},
    query::tuple_expr::number_form,
};

use super::{InterestId, intervals::{Bounds, Intervals}};

pub(super) enum Shape {
    Ids(Vec<Arc<[u8]>>),
    /// Each value is the one form of its number, as the probe makes it from a row.
    Equality { columns: Arc<[String]>, values: Arc<[Value]> },
    Keyset { order: Arc<[OrderKey]>, bounds: Bounds },
    Residual,
}

impl Shape {
    pub(super) fn of(filter: Option<&Filter>, destinations: usize) -> Self {
        let mut terms: Vec<_> = filter.into_iter().collect();
        let mut equality = BTreeMap::new();
        let mut ranges = BTreeMap::<&[OrderKey], (Option<&Keyset>, Option<&Keyset>)>::new();
        while let Some(term) = terms.pop() {
            match term {
                Filter::And(and) => terms.extend(and),
                Filter::Compare { column: Column::Id, op: Compare::Eq, value: Value::Id(id) } =>
                    return Self::Ids(vec![Arc::from(id.as_slice())]),
                // Bound extra postings per registration, including the place fanout.
                // Larger lists still use the remaining conjuncts or the residual bucket.
                Filter::In { column: Column::Id, values }
                    if !values.is_empty() && values.len() <= 4 / destinations.max(1) =>
                {
                    if let Some(ids) = term.pinned_ids() {
                        return Self::Ids(ids.into_iter().map(Arc::from).collect());
                    }
                }
                Filter::Compare { column: Column::Field(column), op: Compare::Eq, value } if !value.is_null() => {
                    equality.insert(column, value);
                }
                Filter::Keyset { order, key, side } => {
                    let (after, through) = ranges.entry(order).or_default();
                    match side {
                        KeysetSide::After if after.is_none_or(|bound| Keyset::compare(order, bound, key).is_lt()) =>
                            *after = Some(key),
                        KeysetSide::Through if through.is_none_or(|bound| Keyset::compare(order, bound, key).is_gt()) =>
                            *through = Some(key),
                        _ => {}
                    }
                }
                _ => {}
            }
        }
        if !equality.is_empty() {
            let (columns, values): (Vec<_>, Vec<_>) = equality.into_iter()
                .map(|(column, value)| (column.clone(), number_form(value.clone()))).unzip();
            return Self::Equality { columns: columns.into(), values: values.into() };
        }
        if let Some((order, (after, through))) = ranges.into_iter().next() {
            return Self::Keyset {
                order: order.into(),
                bounds: Bounds { after: after.cloned().map(Arc::new), through: through.cloned().map(Arc::new) },
            };
        }
        Self::Residual
    }
}

type Ids = BTreeSet<InterestId>;
type EqualityValues = HashMap<Arc<[Value]>, Ids>;

/// The kinds of the values of a range's two bounds. A number of one type has no order with one of another beside a value
/// of a third, so an interval index holds only bounds of the same kinds.
type Kinds = [Vec<Discriminant<Value>>; 2];

fn kinds(bounds: &Bounds) -> Kinds {
    [&bounds.after, &bounds.through].map(|bound| bound.iter().flat_map(|key| &key.0).map(discriminant).collect())
}

#[derive(Default)]
pub(super) struct PlaceInterests {
    pub(super) all: Ids,
    by_id: HashMap<Arc<[u8]>, Ids>,
    by_equality: HashMap<Arc<[String]>, EqualityValues>,
    ranges: BTreeMap<Arc<[OrderKey]>, HashMap<Kinds, Intervals>>,
    residual: Ids,
}

impl PlaceInterests {
    pub(super) fn is_empty(&self) -> bool { self.all.is_empty() }

    /// The row ids these interests pin, or `None` when one of them can select another row of the place.
    pub(super) fn pinned(&self) -> Option<impl Iterator<Item = &[u8]>> {
        (self.by_equality.is_empty() && self.ranges.is_empty() && self.residual.is_empty())
            .then(|| self.by_id.keys().map(Arc::as_ref))
    }

    pub(super) fn insert(&mut self, id: InterestId, shape: &Shape) {
        self.all.insert(id);
        match shape {
            Shape::Ids(keys) => {
                for key in keys { self.by_id.entry(Arc::clone(key)).or_default().insert(id); }
            }
            Shape::Equality { columns, values } => {
                self.by_equality.entry(Arc::clone(columns)).or_default().entry(Arc::clone(values)).or_default().insert(id);
            }
            Shape::Keyset { order, bounds } => {
                self.ranges.entry(Arc::clone(order)).or_default().entry(kinds(bounds)).or_default().insert(order, bounds, id);
            }
            Shape::Residual => { self.residual.insert(id); }
        }
    }

    /// Withdraws `id`; a posting that is already absent is what this asks for.
    pub(super) fn remove(&mut self, id: InterestId, shape: &Shape) {
        self.all.remove(&id);
        match shape {
            Shape::Ids(keys) => {
                for key in keys {
                    let Some(ids) = self.by_id.get_mut(key) else { continue };
                    ids.remove(&id);
                    if ids.is_empty() { self.by_id.remove(key); }
                }
            }
            Shape::Equality { columns, values } => {
                let Some(prefixes) = self.by_equality.get_mut(columns) else { return };
                if let Some(ids) = prefixes.get_mut(values) {
                    ids.remove(&id);
                    if ids.is_empty() { prefixes.remove(values); }
                }
                if prefixes.is_empty() { self.by_equality.remove(columns); }
            }
            Shape::Keyset { order, bounds } => {
                let Some(ranges) = self.ranges.get_mut(order) else { return };
                let kinds = kinds(bounds);
                if let Some(intervals) = ranges.get_mut(&kinds) {
                    intervals.remove(order, bounds, id);
                    if intervals.is_empty() { ranges.remove(&kinds); }
                }
                if ranges.is_empty() { self.ranges.remove(order); }
            }
            Shape::Residual => { self.residual.remove(&id); }
        }
    }

    pub(super) fn probe<'a>(&self, id: &[u8], images: impl Iterator<Item = &'a Row>, found: &mut Ids) {
        if let Some(ids) = self.by_id.get(id) { found.extend(ids); }
        found.extend(&self.residual);
        for row in images {
            for (columns, matches) in &self.by_equality {
                let values = columns.iter().map(|column| row.columns.get(column).cloned().map_or(Value::Null, number_form)).collect::<Vec<_>>();
                if let Some(ids) = matches.get(values.as_slice()) { found.extend(ids); }
            }
            for (order, ranges) in &self.ranges {
                let key = Keyset::of(order, row);
                for intervals in ranges.values() { intervals.probe(order, &key, found); }
            }
        }
    }
}
