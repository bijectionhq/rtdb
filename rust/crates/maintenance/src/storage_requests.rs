//! Process-wide counts of the object store requests RTDB's own bookkeeping makes, which `rtdb-metrics` exports.

use std::sync::atomic::{AtomicU64, Ordering};

/// LISTs of a database's custody revocation records.
pub const REVOCATION_RECORD_LISTS_TOTAL: &str = "rtdb_custody_revocation_record_lists_total";

static REVOCATION_RECORD_LISTS: AtomicU64 = AtomicU64::new(0);

pub fn revocation_record_lists() -> u64 { REVOCATION_RECORD_LISTS.load(Ordering::Relaxed) }
pub fn record_revocation_record_list() { REVOCATION_RECORD_LISTS.fetch_add(1, Ordering::Relaxed); }
