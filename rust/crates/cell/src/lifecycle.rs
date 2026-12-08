//! Database lifecycle admission ([`desk::LifecycleDesk`]), execution ([`acts::LifecycleActs`]),
//! and node head authority ([`pool_heads::PoolHeads`] + [`seats::Seats`] via [`node_heads::NodeHeads`])
//! (Pass C §1.2–§1.3, §3.2–§3.3).

use std::sync::Arc;
use std::time::Duration;

use rtdb_history::lineage::ForkFilter;
use rtdb_store::register::Millis;
use rtdb_value::error::{Anomaly, Result};

use super::PoolLogs;

pub mod acts;
pub mod desk;
pub mod node_heads;
pub mod pool_heads;
pub mod receipt_step;
pub mod restore_points;
pub mod seats;
pub mod source_declaration;

pub(crate) use seats::{keep_parked_fence, keep_parked_seal, sealed_at_park};

/// Maximum number of (table, selector, optional id range) entries accepted when admitting a filtered fork.
pub const MAX_FORK_FILTER_ENTRIES: usize = 64;

pub fn admit_fork_filter(filter: &ForkFilter) -> Result<()> {
    if filter.entries().len() > MAX_FORK_FILTER_ENTRIES {
        return Err(Anomaly::incorrect(
            "rtdb/fork-range",
            format!("A fork filter admits at most {MAX_FORK_FILTER_ENTRIES} entries"),
        ));
    }
    Ok(())
}

/// How long a create or fork may take before its timer ends what it left, and how far ahead an awake cover fires.
#[derive(Clone, Copy, Debug)]
pub struct Timing {
    /// Unbound and unattached fork reservations expire after this window.
    pub bind: Duration,
    /// An `awake` cover fires this long after a wake; its writer refreshes while live.
    pub awake: Duration,
}

impl Default for Timing {
    fn default() -> Self {
        Self { bind: Duration::from_secs(300), awake: Duration::from_secs(300) }
    }
}

pub struct LifecycleLogs {
    pub pools: Arc<dyn PoolLogs>,
    pub parent_roots: Option<Arc<rtdb_fold_persisted::placed_roots::ParentRoots>>,
}

pub fn millis(duration: Duration) -> Millis {
    i64::try_from(duration.as_millis()).unwrap_or(i64::MAX)
}

pub use rtdb_log::{FENCE_CERTIFICATE, ROOT_UNSETTLED};
