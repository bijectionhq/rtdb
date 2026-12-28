//! The keys under which the interests of a table are listed, and the images by which a changed row asks for them.
//!
//! `posting_step` lists and finds; this file reads a filter into one shape, which every row that passes the filter meets.

use std::{collections::BTreeMap, sync::Arc};

use rtdb_typed_model::filter::{index_shape, Asked, Column, Filter, Keyset, OrderKey};
use rtdb_changes::{interest::Selection, interest::ordered_key::OrderedKey};
use rtdb_schema::model::Value;

#[path = "place_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod place_step;

use super::{held_keys::{By, Columns, RowId, Values}, posting_step::{self, Destinations, Postings, only_ids}};

pub(super) type Shape = posting_step::Shape<RowId, Columns, Values, By, OrderedKey>;
pub(super) type TablePostings = posting_step::Table<Vec<u8>, RowId, Columns, Values, By, OrderedKey>;

/// The key at one end of a range, or `None` where a value there has a kind without an order, so that no key can hold it.
fn bound(end: Option<&Keyset>) -> Option<Option<Arc<OrderedKey>>> {
    place_step::range_end(end.is_some(), end.and_then(|end| OrderedKey::ordered(end.0.clone())).map(Arc::new))
}

fn field_name(column: &Column) -> Option<&String> {
    if let Column::Field(name) = column { Some(name) } else { None }
}

/// Where a selection is listed.
pub(super) fn destinations(selection: &Selection) -> Destinations<Vec<u8>> {
    Destinations {
        every: selection.every_place(),
        places: selection.partition_in.iter().cloned().collect(),
        families: selection.partition_prefixes.iter().cloned().collect(),
    }
}

/// The row ids that the interests of a place pin, or `None` when one of them can select another row of the place.
pub(super) fn pinned(
    postings: &Postings<RowId, Columns, Values, By, OrderedKey>,
) -> Option<impl Iterator<Item = &[u8]>> {
    place_step::pinned(only_ids(postings), postings.by_id.keys().map(Arc::as_ref))
}

impl Shape {
    pub(super) fn of(filter: Option<&Filter>, destinations: usize) -> Self {
        place_step::filed(filter.and_then(|filter| Self::indexed(filter, destinations)), Self::Residual)
    }

    /// The shape under which the index finds the filter, where it has one.
    fn indexed(filter: &Filter, destinations: usize) -> Option<Self> {
        // Bound extra postings per registration, including the place fanout. A longer list of ids is filed under the
        // remaining conjuncts or the residual bucket.
        match index_shape(filter, place_step::id_limit(destinations)) {
            Asked::Ids(ids) => Some(Self::Ids(ids.into_iter().map(|id| Arc::from(id.as_slice())).collect())),
            Asked::Equal(terms) => Self::of_terms(terms),
            Asked::Between { order, after, through } => Self::of_range(order, after, through),
            Asked::Anything => None,
        }
    }

    fn of_terms(terms: Vec<(&Column, &Value)>) -> Option<Self> {
        let fields: BTreeMap<_, _> = terms.into_iter()
            .filter_map(|(column, value)| place_step::field_term(field_name(column), value)).collect();
        let (columns, values): (Vec<_>, Vec<_>) = fields.into_iter().map(|(name, value)| (name.clone(), value.clone())).unzip();
        OrderedKey::ordered(values).map(|values| Self::Values { columns: Arc::new(columns), values: Arc::new(values) })
    }

    fn of_range(order: &[OrderKey], after: Option<&Keyset>, through: Option<&Keyset>) -> Option<Self> {
        let (after, through) = place_step::range_ends(bound(after), bound(through))?;
        Some(Self::Range { order: Arc::new(order.to_vec()), after, through })
    }
}
