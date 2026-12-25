//! The keys under which the interests of a table are listed, and the images by which a changed row asks for them.
//!
//! `posting_step` lists and finds; this file reads a filter into one shape, which every row that passes the filter meets.

use std::{collections::BTreeMap, sync::Arc};

use rtdb_typed::{
    filter::{Asked, Column, Filter, Keyset, index_shape},
    interest::Selection,
    query::equijoin::JoinKey,
};

use super::{held_keys::{By, Columns, RowId, Values}, posting_step::{self, Destinations, Postings, only_ids}};

pub(super) type Shape = posting_step::Shape<RowId, Columns, Values, By, JoinKey>;
pub(super) type TablePostings = posting_step::Table<Vec<u8>, RowId, Columns, Values, By, JoinKey>;

/// A value of a filter has a kind without an order, so that no key can hold it.
struct Unordered;

fn bound(end: Option<&Keyset>) -> Result<Option<Arc<JoinKey>>, Unordered> {
    end.map(|end| JoinKey::ordered(end.0.clone()).map(Arc::new).ok_or(Unordered)).transpose()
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
    postings: &Postings<RowId, Columns, Values, By, JoinKey>,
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
                let (columns, values): (Vec<_>, Vec<_>) = fields.into_iter().map(|(name, value)| (name.clone(), value.clone())).unzip();
                JoinKey::ordered(values).map_or(Self::Residual, |values| {
                    Self::Values { columns: Arc::new(columns), values: Arc::new(values) }
                })
            }
            Asked::Between { order, after, through } => match (bound(after), bound(through)) {
                (Ok(after), Ok(through)) => Self::Range { order: Arc::new(order.clone()), after, through },
                _ => Self::Residual,
            },
            Asked::Anything => Self::Residual,
        }
    }
}
