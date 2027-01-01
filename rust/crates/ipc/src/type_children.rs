//! The types below a type, in the order of Arrow's field nodes.

use std::slice::from_ref;

use arrow_schema::{DataType, FieldRef, UnionFields};

/// The fields of a struct, the legs of a union, the item of a list or a map, or the ends and the values of runs. Every other type has none.
pub(crate) fn child_fields(data_type: &DataType) -> impl Iterator<Item = &FieldRef> {
    let (first, second, legs): (&[FieldRef], &[FieldRef], Option<&UnionFields>) = match data_type {
        DataType::Struct(fields) => (fields, &[], None),
        DataType::Union(legs, _) => (&[], &[], Some(legs)),
        DataType::List(item) | DataType::LargeList(item) | DataType::ListView(item) | DataType::LargeListView(item)
        | DataType::FixedSizeList(item, _) | DataType::Map(item, _) => (from_ref(item), &[], None),
        DataType::RunEndEncoded(ends, values) => (from_ref(ends), from_ref(values), None),
        _ => (&[], &[], None),
    };
    first.iter().chain(second).chain(legs.into_iter().flat_map(|legs| legs.iter().map(|(_, leg)| leg)))
}

/// The types of [`child_fields`], and the values of a dictionary, which are a type and no field.
pub(crate) fn child_types(data_type: &DataType) -> impl Iterator<Item = &DataType> {
    let values = match data_type { DataType::Dictionary(_, values) => Some(values.as_ref()), _ => None };
    child_fields(data_type).map(|field| field.data_type()).chain(values)
}
