mod float_vector;
mod float_vectors;
mod layout;
mod selection;

pub use float_vector::{FloatVector, RelayoutInput, nonnull, relayout};
pub use float_vectors::{PackedFloatColumn, float_vector_kind, pack_float_vectors};
pub use layout::{can_interleave_layout, compact_arrow_rows, flat, nested_layout, scalar_layout};
pub use selection::PredicateSelection;

fn invalid(code: &str, message: impl std::fmt::Display) -> rtdb_types::Anomaly {
    rtdb_types::Anomaly::incorrect(format!("rtdb.query/{code}"), message.to_string())
}

fn size_error() -> rtdb_types::Anomaly {
    invalid("column-size", "Column page exceeds addressable memory")
}
