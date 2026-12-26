use bytes::Bytes;
use prost::Message;
use rtdb_wire::requirement::{SERVED_REVISION_FEATURE, ServedRevisions};

use crate::{
    TypedColumn, TypedFilter, TypedKeyset, TypedPrimaryRows, TypedProjection, TypedReadRequest,
    TypedValidSelect, TypedValue, data::v1 as wire,
};

impl TypedPrimaryRows {
    /// Require exactly the selected build and the features used by this page, including probes and retries.
    pub fn requirements(&self, revision: &str) -> Option<String> {
        let served = ServedRevisions::new([revision.to_owned()])?;
        let mut names = format!("{SERVED_REVISION_FEATURE},{served},typed.primary-rows");
        if self.include_system_from {
            names.push_str(",typed.primary-rows-system-from");
        }
        Some(names)
    }
}

impl TypedReadRequest {
    /// The unframed Data.Read message. An explicit zero selects genesis.
    pub fn encode_to_vec(&self) -> Vec<u8> {
        let predicate = &self.predicate;
        let rows = &self.primary_rows;
        let table = &predicate.table;
        let query = wire::Query {
            predicate: Some(wire::Predicate {
                table: Some(wire::Table { schema: table.schema.clone(), name: table.name.clone() }),
                places: predicate.places.iter().map(|place| Bytes::copy_from_slice(place)).collect(),
                families: Vec::new(),
                valid: Some(predicate.valid.into()),
                filter: predicate.filter.as_ref().map(Into::into),
            }),
            shape: Some(wire::query::Shape::PrimaryRows(wire::query::PrimaryRows {
                project: Some((&rows.project).into()),
                limit: rows.limit,
                after: rows.after.as_ref().map(Into::into),
                include_system_from: rows.include_system_from,
            })),
            ..Default::default()
        };
        wire::ReadRequest {
            identity: Some(wire::read_request::Identity::DatabaseId(Bytes::copy_from_slice(&self.database_id))),
            selector: Some(wire::read_request::Selector::At(self.at)),
            database: self.database.clone(),
            queries: vec![query],
            max_page_bytes: self.max_page_bytes,
            ..Default::default()
        }.encode_to_vec()
    }
}

impl From<TypedValidSelect> for wire::ValidSelect {
    fn from(value: TypedValidSelect) -> Self {
        use wire::valid_select::{Range, Select};
        let select = match value {
            TypedValidSelect::All => Select::All(wire::Empty {}),
            TypedValidSelect::AtMicros(time) => Select::AtMicros(time),
            TypedValidSelect::Overlaps { from_micros, to_micros } =>
                Select::Overlaps(Range { from_micros: Some(from_micros), to_micros }),
        };
        Self { select: Some(select) }
    }
}

impl From<&TypedProjection> for wire::Projection {
    fn from(value: &TypedProjection) -> Self {
        use wire::projection::{Columns, Projection};
        let projection = match value {
            TypedProjection::All => Projection::All(wire::Empty {}),
            TypedProjection::Columns(names) => Projection::Columns(Columns { names: names.clone() }),
        };
        Self { projection: Some(projection) }
    }
}

impl From<&TypedColumn> for wire::Column {
    fn from(value: &TypedColumn) -> Self {
        use wire::column::Column;
        let empty = wire::Empty {};
        let column = match value {
            TypedColumn::Id => Column::Id(empty),
            TypedColumn::Units => Column::Units(empty),
            TypedColumn::ValidFrom => Column::ValidFrom(empty),
            TypedColumn::ValidTo => Column::ValidTo(empty),
            TypedColumn::Expires => Column::Expires(empty),
            TypedColumn::Field(name) => Column::Field(name.clone()),
        };
        Self { column: Some(column) }
    }
}

impl From<&TypedValue> for wire::TypedValue {
    fn from(value: &TypedValue) -> Self {
        use wire::typed_value::Value;
        let value = match value {
            TypedValue::Null => Value::Null(wire::Empty {}),
            TypedValue::Bool(v) => Value::Bool(*v),
            TypedValue::Int64(v) => Value::Int64(*v),
            TypedValue::Float64(v) => Value::Float64(*v),
            TypedValue::Utf8(v) => Value::Utf8(v.clone()),
            TypedValue::Binary(v) => Value::Binary(Bytes::copy_from_slice(v)),
            TypedValue::TimestampMicros(v) => Value::TimestampMicros(*v),
            TypedValue::Id(v) => Value::Id(Bytes::copy_from_slice(v)),
        };
        Self { value: Some(value) }
    }
}

impl From<&TypedKeyset> for wire::Keyset {
    fn from(keyset: &TypedKeyset) -> Self {
        Self { values: keyset.values.iter().map(Into::into).collect() }
    }
}

impl From<&TypedFilter> for wire::Filter {
    fn from(value: &TypedFilter) -> Self {
        use wire::filter::{Compare, Filter, Filters, In};
        let filters = |terms: &[TypedFilter]| Filters { filters: terms.iter().map(Into::into).collect() };
        let filter = match value {
            TypedFilter::Compare { column, op, value } => Filter::Compare(Compare {
                column: Some(column.into()), op: Some(*op as i32), value: Some(value.into()),
            }),
            TypedFilter::In { column, values } => Filter::In(In {
                column: Some(column.into()), values: values.iter().map(Into::into).collect(),
            }),
            TypedFilter::IsNull(column) => Filter::IsNull(column.into()),
            TypedFilter::And(terms) => Filter::And(filters(terms)),
            TypedFilter::Or(terms) => Filter::Or(filters(terms)),
            TypedFilter::Not(term) => Filter::Not(Box::new(term.as_ref().into())),
        };
        Self { filter: Some(filter) }
    }
}
