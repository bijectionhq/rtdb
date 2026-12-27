//! Anomalies raised by the typed table engine.

#[path = "errors_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod errors_step;
use errors_step as step;

use rtdb_value::error::{Anomaly, BusyKind, Code, ConflictKind, FaultKind, IncorrectKind, Kind, LimitKind, UnsupportedKind};

pub const ORDERED_SUMMARY: Code = Code::new(
    "rtdb.adapter/ordered-summary",
    Kind::Fault(FaultKind::CorruptObject),
);
pub const INVALID_PREDICATE: Code = Code::new("rtdb.adapter/invalid-predicate", Kind::Incorrect(IncorrectKind::InvalidPredicate));
pub const SCALAR_OVERFLOW: Code = Code::new("rtdb.typed/scalar-overflow", Kind::Incorrect(IncorrectKind::NumericValueOutOfRange));
pub const SCALAR_INEXACT: Code = Code::new("rtdb.typed/scalar-inexact", Kind::Incorrect(IncorrectKind::Invalid));
pub const SCALAR_BY_ZERO: Code = Code::new("rtdb.typed/division-by-zero", Kind::Incorrect(IncorrectKind::Invalid));
pub const UNKNOWN_TABLE: Code = Code::new("rtdb/unknown-table", Kind::NotFound(rtdb_value::error::NotFoundKind::Table));
pub const INVALID_HELD_IMAGE: Code = Code::new("rtdb.typed/invalid-held-image", Kind::Incorrect(IncorrectKind::Invalid));
/// A geometry that a row holds is not a valid one, so no read can compare it. The read's own operands are not at fault.
/// The row can still be carried, replaced and erased.
pub const STORED_GEOMETRY: Code = Code::new("rtdb.typed/stored-geometry", Kind::Fault(FaultKind::CorruptObject));
/// A snapshot or a decided submission of an embedded engine that another version wrote. Nothing of it is opened.
pub const EMBEDDED_FORMAT: Code = Code::new("rtdb.typed/embedded-format", Kind::Unsupported(UnsupportedKind::Unsupported));
pub const FENCED: Code = Code::new("rtdb/fenced", Kind::Conflict(ConflictKind::FenceValueChanged));
pub const FENCES_UNCONFIRMED: Code = Code::new("rtdb/fences-unconfirmed", Kind::Conflict(ConflictKind::FencesUnconfirmed));
pub const FENCES_UNENROLLED: Code = Code::new("rtdb/fences-unenrolled", Kind::Busy(BusyKind::FencesUnenrolled));
pub const INCARNATION_CHANGED: Code = Code::new("rtdb/incarnation-changed", Kind::Conflict(ConflictKind::IncarnationChanged));
pub const FENCE_LINEAGE_SUPERSEDED: Code = Code::new("rtdb/fence-lineage-superseded", Kind::Conflict(ConflictKind::FenceLineageSuperseded));
pub const FENCE_REGISTER_BEHIND: Code = Code::new("rtdb/fence-register-behind", Kind::Busy(BusyKind::FenceRegisterBehind));
pub const FENCE_REGISTER_REBUILT: Code = Code::new("rtdb/fence-register-rebuilt", Kind::Busy(BusyKind::FenceRegisterRebuilt));
pub const FENCE_REGISTERS_UNAVAILABLE: Code = Code::new("rtdb/fence-registers-unavailable", Kind::Busy(BusyKind::FenceRegistersUnavailable));
pub const FENCE_CENSUS_UNSETTLED: Code = Code::new("rtdb/fence-census-unsettled", Kind::Busy(BusyKind::FenceCensusUnsettled));
pub const FENCE_REBUILD_UNKNOWN: Code = Code::new("rtdb/fence-rebuild-unknown", Kind::NotFound(rtdb_value::error::NotFoundKind::FenceRebuildUnknown));
pub const FENCE_REBUILD_CONFLICT: Code = Code::new("rtdb/fence-rebuild-conflict", Kind::Conflict(ConflictKind::FenceRebuildConflict));

pub const READ_PAGE_BYTES: Code = Code::new(
    "rtdb.typed/read-page-bytes",
    Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::MemoryBudget)),
);

/// A join that needs more than one join may hold. It would need as much again, so no later moment admits it.
pub const JOIN_STATE: Code = Code::new(
    "rtdb.typed/join-state",
    Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::MemoryBudget)),
);

/// Disclosure-safe refusal when a single indivisible hit or page metadata exceeds the
/// caller's requested `max_page_bytes` ceiling. Reports only the caller's own ceiling; [`first_row_exceeds_page`] also names the size of a row page's first row.
pub fn read_page_bytes_exceeded(limit: u64) -> Anomaly {
    page_refusal(step::private_page(limit))
}

/// The refusal of a page whose first row alone exceeds the caller's ceiling. The reader may see the row, so the refusal
/// says how many bytes the page needs to hold it, and the caller can raise the ceiling once.
pub fn first_row_exceeds_page(limit: u64, needed: u64) -> Anomaly {
    page_refusal(step::first_row(limit, needed))
}

fn context_key(field: step::Field) -> &'static str {
    step::field_name(field, MAX_PAGE_BYTES, "needed-page-bytes")
}

fn page_refusal(page: step::Page) -> Anomaly {
    let (field, limit) = step::limit_entry(page);
    let refusal = match step::row_bytes(page) {
        None => Anomaly::from_code(READ_PAGE_BYTES, "The read page exceeds the caller's max_page_bytes ceiling"),
        Some(needed) => Anomaly::from_code(
            READ_PAGE_BYTES,
            format!("The first row of the page needs {needed} bytes, and the caller's max_page_bytes is {limit}"),
        ),
    }.with_context(context_key(field), limit.into());
    match step::needed_entry(page) {
        Some((key, bytes)) => refusal.with_context(context_key(key), bytes.into()),
        None => refusal,
    }
}

const MAX_PAGE_BYTES: &str = "max-page-bytes";

/// The ceiling that [`read_page_bytes_exceeded`] reports.
pub fn max_page_bytes(refusal: &Anomaly) -> Option<u64> {
    step::read_limit(refusal.context.get(context_key(step::Field::Limit)).map(|value| value.as_u64()))
}
