//! The columns that the key of an ordered index entry holds, as a covered aggregate reads them.

use rtdb_schema::model::{F64, Value};
use rtdb_storage_encoding::index_key::{OrderedField, consumed, skip_ordered_component, split_ordered_component, split_ordered_field};
use serde::{Deserialize, Serialize};

use crate::filter::{Column, Filter};

pub struct AggregatePrefix<'a> {
    pub key: &'a [u8],
    pub fields: std::collections::BTreeMap<String, Value>,
    pub id: Option<Vec<u8>>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct AggregateFields {
    pub columns: Vec<String>,
    pub id: bool,
}

impl AggregateFields {
    pub fn width(&self) -> usize { self.columns.len() }

    pub fn prefix<'a>(&self, entry: &'a [u8]) -> Option<AggregatePrefix<'a>> {
        aggregate_prefix(entry, &self.columns, self.id)
    }
}

pub fn aggregate_prefix<'a>(entry: &'a [u8], columns: &[String], includes_id: bool) -> Option<AggregatePrefix<'a>> {
    let mut rest = skip_ordered_component(entry)?;
    let mut fields = std::collections::BTreeMap::new();
    for column in columns {
        let (value, end) = ordered_value(rest)?;
        fields.insert(column.clone(), value);
        rest = end;
    }
    let id = if includes_id {
        let (id, end) = split_ordered_component(rest)?;
        rest = end;
        Some(id)
    } else { None };
    Some(AggregatePrefix { key: consumed(entry, rest)?, fields, id })
}

impl AggregatePrefix<'_> {
    pub fn matches(&self, filter: &Filter) -> bool {
        use std::borrow::Cow;
        filter.matches_columns(&|column| match column {
            Column::Id => Cow::Owned(self.id.as_ref().map_or(Value::Null, |id| Value::Id(id.clone()))),
            Column::Field(name) => Cow::Borrowed(self.fields.get(name).unwrap_or(&Value::Null)),
            #[allow(clippy::unreachable, reason = "`aggregate_index` admits a filter only when these fields and the id cover it.")]
            _ => unreachable!("a covered aggregate observes only indexed fields and id"),
        })
    }
}

/// The first value of an ordered key, and what follows it.
fn ordered_value(key: &[u8]) -> Option<(Value, &[u8])> {
    split_ordered_field(key).map(|(field, rest)| (typed_value(field), rest))
}

/// The value that an index key or a covered field holds.
pub fn typed_value(field: OrderedField) -> Value {
    match field {
        OrderedField::Null => Value::Null,
        OrderedField::Bool(value) => Value::Bool(value),
        OrderedField::Int64(value) => Value::Int64(value),
        OrderedField::Float64(value) => Value::Float64(F64(value)),
        OrderedField::Utf8(value) => Value::Utf8(value),
        OrderedField::Binary(value) => Value::Binary(value),
        OrderedField::Timestamp(value) => Value::Timestamp(value),
        OrderedField::Id(value) => Value::Id(value),
    }
}
