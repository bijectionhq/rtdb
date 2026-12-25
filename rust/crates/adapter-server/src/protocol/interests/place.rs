//! The keys under which the interests of a table are listed, and the images by which a changed row asks for them.
//!
//! `posting_step` lists and finds; this file reads a filter into one shape, which every row that passes the filter meets.

use std::{cmp::Ordering, collections::BTreeMap, sync::Arc};

use rtdb_typed::{
    filter::{Asked, Column, Filter, Keyset, OrderKey, index_shape},
    interest::Selection,
    model::{Row, Value},
    query::tuple_expr::number_form,
};

use super::{interval_tree::Order, posting_step::{self, Destinations, Image, Key, Postings, only_ids}};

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
    only_ids(postings)
        .then(|| postings.by_id.keys().map(Arc::as_ref))
}

impl Shape {
    pub(super) fn of(filter: Option<&Filter>, destinations: usize) -> Self {
        let Some(filter) = filter else { return Self::Residual };
        // Bound extra postings per registration, including the place fanout. A longer list of ids is filed under the
        // remaining conjuncts or the residual bucket.
        match index_shape(filter, 4 / destinations.max(1)) {
            Asked::Ids(ids) => Self::Ids(ids.into_iter().map(|id| Arc::from(id.as_slice())).collect()),
            Asked::Equal(terms) => {
                let fields: BTreeMap<_, _> = terms.into_iter()
                    .filter_map(|(column, value)| if let Column::Field(name) = column { Some((name, value)) } else { None }).collect();
                let (columns, values): (Vec<_>, Vec<_>) = fields.into_iter()
                    .map(|(name, value)| (name.clone(), number_form(value.clone()))).unzip();
                Self::Values { columns: columns.into(), values: values.into() }
            }
            Asked::Between { order, after, through } =>
                Self::Range { order: order.as_slice().into(), after: after.cloned().map(Arc::new), through: through.cloned().map(Arc::new) },
            Asked::Anything => Self::Residual,
        }
    }
}
