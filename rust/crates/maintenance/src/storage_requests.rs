//! Process-wide counts of the object store requests RTDB's own bookkeeping makes, which `CollectionMetrics` exports.

use std::sync::atomic::{AtomicU64, Ordering};

/// LISTs of a database's erase ledger entries or custody revocation records.
pub const LEDGER_LISTS_TOTAL: &str = "rtdb_erase_ledger_lists_total";

static LEDGER_LISTS: AtomicU64 = AtomicU64::new(0);

pub fn ledger_lists() -> u64 { LEDGER_LISTS.load(Ordering::Relaxed) }
pub fn record_ledger_list() { LEDGER_LISTS.fetch_add(1, Ordering::Relaxed); }
