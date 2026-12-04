//! Process-wide counts of the object store requests RTDB's own bookkeeping makes.

use std::sync::atomic::{AtomicU64, Ordering};

static LEDGER_LISTS: AtomicU64 = AtomicU64::new(0);

pub fn record_ledger_list() { LEDGER_LISTS.fetch_add(1, Ordering::Relaxed); }
