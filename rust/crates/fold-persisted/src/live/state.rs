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
    rtdb_storage_encoding::{id::{EntityId, TableRef}, logical::{ListKind, LogicalType, ScalarType}, value::Value},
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

pub use self::index::{FrozenLive, LiveBatch, LiveIndex};
pub use self::staged::{SqlIndexEdit, SqlTable, StagedWrite, TableWrite};
pub use self::table::{BlockPages, LivePutCounts, LivePutOrder, LiveTable, LocatedRows, PagePuts};
pub(super) use self::table::ErasedPut;
#[cfg(test)]
use self::table::{BinaryKey, BinaryKeyLike};
use self::layout_step::{Absorption, Layout};

fn position(key: TransactionKey) -> Result<u64> {
    key.version().map(|version| version.0).ok_or_else(|| invalid("A live batch has a negative position"))
}

/// Whether `merge_column_types(table, appended)` would give `table` back unchanged, in field and leg order too.
pub(crate) fn absorbs_column_types(table: &StructFields<LogicalType>, appended: &StructFields<LogicalType>) -> bool {
    if std::ptr::eq(table, appended) {
        return true;
    }
    if appended.len() > table.len() {
        return false;
    }
    // A table's writes name its columns in one order almost always, and then no name is looked up.
    if layout_step::same_arity(table.len(), appended.len()) {
        if table.keys().eq(appended.keys()) {
            return table.values().zip(appended.values()).all(|(ty, other)| identical_type(ty, other) || type_absorbs(ty, other));
        }
        // Equal arity with distinct keys: every key of `table` found in `appended` proves identical key sets in one pass.
        return table.iter().all(|(name, ty)| {
            appended.get(name).is_some_and(|other| identical_type(ty, other) || type_absorbs(ty, other))
        });
    }
    let appended_absent = absent_type(appended);
    let mut ai = 0usize;
    let mut all_ok = true;
    for (name, ty) in table.iter() {
        if let Some((app_name, app_ty)) = appended.get_index(ai)
            && app_name == name
        {
            ai += 1;
            if !(identical_type(ty, app_ty) || type_absorbs(ty, app_ty)) {
                return false;
            }
        } else if !(identical_type(ty, &appended_absent) || type_absorbs(ty, &appended_absent)) {
            all_ok = false;
        }
    }
    if ai == appended.len() {
        return all_ok;
    }
    // Out-of-order subset: single pass counting matched keys avoids a second hash loop over `table`.
    let mut matched = 0usize;
    for (name, ty) in table.iter() {
        let other = match appended.get(name) {
            Some(other) => {
                matched += 1;
                other
            }
            None => &appended_absent,
        };
        if !(identical_type(ty, other) || type_absorbs(ty, other)) {
            return false;
        }
    }
    matched == appended.len()
}

type LayoutOf<'a> = layout_step::Layout<&'a ScalarType, (&'a ListKind, &'a LogicalType), &'a StructFields<LogicalType>, &'a LogicalType>;

fn layout_of(ty: &LogicalType) -> LayoutOf<'_> {
    match ty {
        LogicalType::Nothing => Layout::Nothing,
        LogicalType::Null => Layout::Null,
        LogicalType::Scalar(scalar) => Layout::Scalar(scalar),
        LogicalType::List { kind, element } => Layout::List((kind, element.as_ref())),
        LogicalType::Struct(fields) => Layout::Struct(fields),
        LogicalType::Maybe(value) => Layout::Optional {
            value: value.as_ref(),
            plain: matches!(value.as_ref(), LogicalType::Scalar(_) | LogicalType::List { .. } | LogicalType::Struct(_)),
        },
        LogicalType::Union(_) | LogicalType::RunEndEncoded { .. } => Layout::Mixed,
    }
}

/// Whether `identical_type(&ty.join(other), ty)`, building the join only where [`layout_step::absorption`] asks for it.
fn type_absorbs(ty: &LogicalType, other: &LogicalType) -> bool {
    match layout_step::absorption(layout_of(ty), layout_of(other), other) {
        Absorption::Always => true,
        Absorption::Never => false,
        Absorption::IfUnencoded => ty.is_unencoded(),
        Absorption::Scalars(left, right) => left == right,
        Absorption::Lists((left_kind, left), (right_kind, right)) => left_kind == right_kind && type_absorbs(left, right),
        Absorption::Structs(left, right) => right.keys().all(|name| left.contains_key(name))
            && left.iter().all(|(name, ty)| type_absorbs(ty, right.get(name).unwrap_or(&LogicalType::Null))),
        Absorption::Values(value, other) => type_absorbs(value, other),
        Absorption::Joined => identical_type(&ty.join(other), ty),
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

