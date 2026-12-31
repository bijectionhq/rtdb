use rtdb_storage_encoding::ordered::StructFields;
use rtdb_value::error::{BusyKind, Kind};
use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound::{Excluded, Included, Unbounded};
use std::sync::{Arc, OnceLock};

use arrow_array::{Array, ArrayRef, NullArray, RecordBatch, StructArray, UnionArray};
use arrow_schema::{DataType, Field, SchemaRef, UnionMode};
use rtdb_columnar::{FundedBatch, FundedBufferBuilder, FundedColumn, copy_event_cells, estimate_event_copy_cell_bytes, event_relayout_bound, from_field, relayout_event_column};
use rtdb_budget::credit::{Credit, FundedVec, try_funded_vec_with_capacity, try_push};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_fold_core::erasure::LineageErasures;
use rtdb_format::event::{EncodedEvent, EventRef, PageEvent, StoredEvent};
#[cfg(test)]
use rtdb_format::event::StoredOperation;
use rtdb_format::batch::owned_event_batch;
use rtdb_format::trie::{EventRow, MemoryHashTrie, TrieConfig, TrieNode, base4_bucket};
use rtdb_index::moved_entry::Stamp;
use rtdb_index::projection::VersionId;
use {
    rtdb_storage_encoding::{coord::{DatabaseId, Version}, position::{TransactionKey, TxId}, id::{Iid, IidReader, TableIids}, time::{EventHeader, EventOp, EventPosition, RowVersion}},
    rtdb_value::{error::{Anomaly, Result}, time::Interval, timestamp::Timestamp},
    rtdb_storage_encoding::{id::{EntityId, TableRef}, logical::LogicalType, value::Value},
};

use rtdb_storage_encoding::byte_sum::ByteSum;
use crate::live::coverage::{Leaving, TableLeaving};
use crate::live::{IndexBatch, LiveRelation, RowSource};
use rtdb_catalog::TableMeta;
use crate::erasure::{page_event_mask, unit_mask_columns};
use rtdb_schema_vocab::relation_types::{absent_type, declare_column_types, merge_column_types};

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod cut_step;
mod index;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod index_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod layout_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod masked_row;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod rebind_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod slab_step;
mod staged;
mod table;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod table_step;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod time_step;
#[cfg(test)]
mod tests;

pub use self::{index::*, staged::*, table::*};

fn position(key: TransactionKey) -> Result<u64> {
    key.version().map(|version| version.0).ok_or_else(|| invalid("A live batch has a negative position"))
}

/// Whether `merge_column_types(table, appended)` would give `table` back unchanged, in field and leg order too.
pub(crate) fn absorbs_column_types(table: &StructFields<LogicalType>, appended: &StructFields<LogicalType>) -> bool {
    if identical_types(table, appended) { return true; }
    let appended_absent = absent_type(appended);
    appended.keys().all(|name| table.contains_key(name))
        && table.iter().all(|(name, ty)| {
            let other = appended.get(name).unwrap_or(&appended_absent);
            identical_type(ty, other) || type_absorbs(ty, other)
        })
}

/// Zero-allocation check for `identical_type(&ty.join(other), ty)` on common logical types,
/// falling back to `ty.join(other)` only for unions, run-end encodings, or non-canonical wrappers.
fn type_absorbs(ty: &LogicalType, other: &LogicalType) -> bool {
    if matches!(other, LogicalType::Nothing) {
        return ty.is_unencoded();
    }
    match (ty, other) {
        (LogicalType::Scalar(a), LogicalType::Scalar(b)) => a == b,
        (LogicalType::Null, LogicalType::Null) | (LogicalType::Nothing, LogicalType::Nothing) => true,
        (LogicalType::Maybe(inner), LogicalType::Null)
            if matches!(inner.as_ref(), LogicalType::Scalar(_) | LogicalType::List { .. } | LogicalType::Struct(_)) =>
        {
            inner.is_unencoded()
        }
        (LogicalType::Maybe(inner), LogicalType::Maybe(other_inner))
            if matches!(inner.as_ref(), LogicalType::Scalar(_) | LogicalType::List { .. } | LogicalType::Struct(_)) =>
        {
            type_absorbs(inner, other_inner)
        }
        (LogicalType::Maybe(inner), other)
            if matches!(inner.as_ref(), LogicalType::Scalar(_) | LogicalType::List { .. } | LogicalType::Struct(_))
                && matches!(other, LogicalType::Scalar(_) | LogicalType::List { .. } | LogicalType::Struct(_)) =>
        {
            type_absorbs(inner, other)
        }
        (LogicalType::List { kind: left_kind, element: left }, LogicalType::List { kind: right_kind, element: right }) => {
            left_kind == right_kind && type_absorbs(left, right)
        }
        (LogicalType::Struct(left), LogicalType::Struct(right)) => {
            right.keys().all(|name| left.contains_key(name))
                && left.iter().all(|(name, left_ty)| {
                    let right_ty = right.get(name).unwrap_or(&LogicalType::Null);
                    type_absorbs(left_ty, right_ty)
                })
        }
        (LogicalType::Union(_) | LogicalType::RunEndEncoded { .. }, _)
        | (_, LogicalType::Union(_) | LogicalType::RunEndEncoded { .. })
        | (LogicalType::Maybe(_), _) => identical_type(&ty.join(other), ty),
        _ => false,
    }
}

/// Whether two column-type maps are equal in the order of their fields and union legs at every depth too, which `==` ignores.
pub fn identical_types(left: &StructFields<LogicalType>, right: &StructFields<LogicalType>) -> bool {
    layout_step::same_arity(left.len(), right.len()) && left.iter().zip(right.iter())
        .all(|((left_name, left), (right_name, right))|
            layout_step::same_name(left_name.as_bytes(), right_name.as_bytes()) && identical_type(left, right))
}

fn identical_type(left: &LogicalType, right: &LogicalType) -> bool {
    match (left, right) {
        (LogicalType::Struct(left), LogicalType::Struct(right)) => identical_types(left, right),
        (LogicalType::Union(left), LogicalType::Union(right)) =>
            layout_step::same_arity(left.len(), right.len()) && left.iter().zip(right.iter()).all(|(left, right)| identical_type(left, right)),
        (LogicalType::Struct(_) | LogicalType::Union(_), _) => false,
        (LogicalType::List { .. } | LogicalType::Maybe(_) | LogicalType::RunEndEncoded { .. }, _) => identical_wrapper(left, right),
        (LogicalType::Nothing | LogicalType::Null | LogicalType::Scalar(_), _) => left == right,
    }
}

/// [`identical_type`] of a type that wraps one other. No other type is identical to one of these.
fn identical_wrapper(left: &LogicalType, right: &LogicalType) -> bool {
    match (left, right) {
        (LogicalType::List { kind: left_kind, element: left }, LogicalType::List { kind: right_kind, element: right }) =>
            left_kind == right_kind && identical_type(left, right),
        (LogicalType::Maybe(left), LogicalType::Maybe(right)) => identical_type(left, right),
        (LogicalType::RunEndEncoded { width: left_width, value: left }, LogicalType::RunEndEncoded { width: right_width, value: right }) =>
            left_width == right_width && identical_type(left, right),
        _ => false,
    }
}

pub fn document_type_bytes(name: &str, ty: &LogicalType, previous: Option<&LogicalType>) -> Result<usize> {
    let current = ty.retained_bytes()?;
    let prior = previous.map_or(Ok(0), LogicalType::retained_bytes)?;
    layout_step::document_charge(current, prior, name.len()).ok_or_else(|| invalid("Declared schema size overflow"))
}

fn invalid(message: impl std::fmt::Display) -> Anomaly { Anomaly::from_code(crate::errors::INVALID_LIVE_INDEX, message.to_string()) }

