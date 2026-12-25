//! The keys under which the interests of a table are listed, and the images by which a changed row asks for them.
//!
//! `posting_step` lists and finds; this file reads a filter into one shape, which every row that passes the filter meets.

use std::{cmp::Ordering, collections::BTreeMap, sync::Arc};

use rtdb_typed::{
    filter::{Column, Compare, Filter, Keyset, KeysetSide, OrderKey},
    interest::Selection,
    model::{Row, Value},
    query::tuple_expr::number_form,
};

use super::{interval_tree::Order, posting_step::{self, Destinations, Image, Key, Postings}};

type RowId = Arc<[u8]>;
type Columns = Arc<[String]>;
/// Each value is the one form of its number, in a filter as in a row.
type Values = Arc<[Value]>;
type By = Arc<[OrderKey]>;

pub(super) type Shape = posting_step::Shape<RowId, Columns, Values, By, Keyset>;
pub(super) type TablePostings = posting_step::Table<Vec<u8>, RowId, Columns, Values, By, Keyset>;

impl<T: Clone + Eq> Key for T {
    fn copy(&self) -> Self { self.clone() }

    fn same(&self, other: &Self) -> bool { self == other }
}

/// The law `positions_serve_as_bounds` of `verification/verus/interval_tree` gives the premise of the tree for positions.
impl Order<Keyset> for By {
    fn compare(&self, a: &Keyset, b: &Keyset) -> Ordering { Keyset::compare(self, a, b) }
}

impl Image<Columns, Values, By, Keyset> for &Row {
    fn values(&self, columns: &Columns) -> Values {
        columns.iter().map(|column| self.columns.get(column).cloned().map_or(Value::Null, number_form)).collect()
    }

    fn position(&self, order: &By) -> Keyset { Keyset::of(order, self) }
}

/// Where a selection is listed.
pub(super) fn destinations(selection: &Selection) -> Destinations<Vec<u8>> {
    Destinations {
        every: selection.every_place(),
        places: selection.places.iter().cloned().collect(),
        families: selection.families.iter().cloned().collect(),
    }
}

/// The row ids that the interests of a place pin, or `None` when one of them can select another row of the place.
pub(super) fn pinned(
    postings: &Postings<RowId, Columns, Values, By, Keyset>,
) -> Option<impl Iterator<Item = &[u8]>> {
    (postings.by_values.is_empty() && postings.ranges.is_empty() && postings.residual.is_empty())
        .then(|| postings.by_id.keys().map(Arc::as_ref))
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
            return Self::Values { columns: columns.into(), values: values.into() };
        }
        if let Some((order, (after, through))) = ranges.into_iter().next() {
            return Self::Range { order: order.into(), after: after.cloned().map(Arc::new), through: through.cloned().map(Arc::new) };
        }
        Self::Residual
    }
}
