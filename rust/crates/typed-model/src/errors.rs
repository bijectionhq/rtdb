//! Anomalies raised by the typed table engine.

#[path = "errors_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod errors_step;
use rtdb_value::error::public;
use errors_step as step;

use rtdb_value::error::{Anomaly, BusyKind, Code, ConflictKind, FaultKind, IncorrectKind, Kind, LimitKind, UnsupportedKind};

pub const ORDERED_SUMMARY: Code = public::CORRUPT_OBJECT.named("rtdb.adapter/ordered-summary");
pub const INVALID_PREDICATE: Code = public::INVALID_PREDICATE.named("rtdb.adapter/invalid-predicate");
pub const SCALAR_OVERFLOW: Code = Code::new("rtdb.typed/scalar-overflow", Kind::Incorrect(IncorrectKind::NumericValueOutOfRange));
pub const SCALAR_INEXACT: Code = Code::new("rtdb.typed/scalar-inexact", Kind::Incorrect(IncorrectKind::Invalid));
pub const SCALAR_BY_ZERO: Code = Code::new("rtdb.typed/division-by-zero", Kind::Incorrect(IncorrectKind::Invalid));
pub const UNKNOWN_TABLE: Code = public::TABLE.named("rtdb/unknown-table");
/// A geometry that a row holds is not a valid one, so no read can compare it. The read's own operands are not at fault.
/// The row can still be carried, replaced and erased.
pub const STORED_GEOMETRY: Code = public::CORRUPT_OBJECT.named("rtdb.typed/stored-geometry");
/// A snapshot or a decided submission of an embedded engine that another version wrote. Nothing of it is opened.
pub const EMBEDDED_FORMAT: Code = Code::new("rtdb.typed/embedded-format", Kind::Unsupported(UnsupportedKind::Unsupported));
pub const FENCED: Code = public::FENCE_VALUE_CHANGED.named("rtdb/fenced");
pub const FENCES_UNCONFIRMED: Code = public::FENCES_UNCONFIRMED.named("rtdb/fences-unconfirmed");
pub const FENCES_UNENROLLED: Code = public::FENCES_UNENROLLED.named("rtdb/fences-unenrolled");
pub const INCARNATION_CHANGED: Code = Code::new("rtdb/incarnation-changed", Kind::Conflict(ConflictKind::IncarnationChanged));
pub const FENCE_LINEAGE_SUPERSEDED: Code = public::FENCE_LINEAGE_SUPERSEDED.named("rtdb/fence-lineage-superseded");
pub const FENCE_REGISTER_BEHIND: Code = public::FENCE_REGISTER_BEHIND.named("rtdb/fence-register-behind");
pub const FENCE_REGISTER_REBUILT: Code = public::FENCE_REGISTER_REBUILT.named("rtdb/fence-register-rebuilt");
pub const FENCE_REGISTERS_UNAVAILABLE: Code = public::FENCE_REGISTERS_UNAVAILABLE.named("rtdb/fence-registers-unavailable");
pub const FENCE_CENSUS_UNSETTLED: Code = public::FENCE_CENSUS_UNSETTLED.named("rtdb/fence-census-unsettled");
pub const FENCE_REBUILD_UNKNOWN: Code = public::FENCE_REBUILD_UNKNOWN.named("rtdb/fence-rebuild-unknown");
pub const FENCE_REBUILD_CONFLICT: Code = public::FENCE_REBUILD_CONFLICT.named("rtdb/fence-rebuild-conflict");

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
