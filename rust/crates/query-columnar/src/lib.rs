mod float_vector;
mod float_vectors;
mod layout;
mod selection;

pub use float_vector::{FloatVector, RelayoutInput, nonnull, relayout};
pub use float_vectors::{PackedFloatColumn, float_vector_kind, pack_float_vectors};
pub use layout::{may_have_date64, can_interleave_layout, compact_arrow_rows, flat, nested_layout, scalar_layout};
pub use selection::PredicateSelection;

fn invalid(code: &str, message: impl std::fmt::Display) -> rtdb_value::error::Anomaly {
    rtdb_value::error::Anomaly::incorrect(format!("rtdb.query/{code}"), message.to_string())
}

pub fn size_error() -> rtdb_value::error::Anomaly {
    invalid("column-size", "Column page exceeds addressable memory")
}

pub mod apply;
mod batch;
mod cells;
mod join_positions;
pub mod spans;

pub use apply::ApplyPages;
pub use batch::*;
pub use cells::{TextTypes, expression_value, periods};
pub use join_positions::{JoinPositions, ProbeRunSpans, ProbeRuns};
pub use layout::{captured_list_child, primitive_numeric, readable_numeric_union};

pub trait BatchWork: Sync {
    fn memory(&self) -> &std::sync::Arc<rtdb_budget::memory::MemoryBudget>;
    fn check_cancelled(&self) -> rtdb_value::error::Result<()>;

    fn check_cancelled_at(&self, index: usize) -> rtdb_value::error::Result<()> {
        if index % 1024 == 0 { self.check_cancelled() } else { Ok(()) }
    }
}

impl<T: BatchWork + Send> BatchWork for std::sync::Arc<T> {
    fn memory(&self) -> &std::sync::Arc<rtdb_budget::memory::MemoryBudget> { (**self).memory() }
    fn check_cancelled(&self) -> rtdb_value::error::Result<()> { (**self).check_cancelled() }
}

pub mod keys;
mod scalar_key;
pub use scalar_key::{ScalarColumn, ScalarKey, plain_key_metadata};

pub mod result;

pub async fn poll_nested_batch(input: &mut dyn BatchCursor) -> rtdb_value::error::Result<Option<ColumnBatch>> {
    let mut pull = input.next_batch();
    std::future::poll_fn(|context| stacker::maybe_grow(512 * 1024, 2 * 1024 * 1024, || pull.as_mut().poll(context))).await
}

pub mod gather;
mod cursors;
pub use cursors::{BatchProject, coalesce_pages, single_batch};

#[cfg(test)]
mod batch_contract;
#[cfg(test)]
mod apply_contract;

mod fragment;
pub use fragment::{FragmentBytes, decode_batches, decode_batches_observed, encode_batch, owned_record, with_borrowed_record};

#[cfg(test)]
mod fragment_contract;
