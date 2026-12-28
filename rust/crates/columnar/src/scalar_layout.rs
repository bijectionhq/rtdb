use arrow_schema::DataType;
use rtdb_storage_encoding::{column_type::ColumnKind, scalar_table::is_flat};

/// Layouts with no child arrays, whose cells interleave without any validation that could reject them.
pub fn scalar_layout(data_type: &DataType) -> bool {
    ColumnKind::of(data_type).is_some_and(is_flat)
}
