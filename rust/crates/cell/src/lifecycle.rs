//! Database lifecycle admission ([`desk::LifecycleDesk`]), execution ([`acts::LifecycleActs`]),
//! and node head authority ([`pool_heads::PoolHeads`] + [`seats::Seats`] via [`node_heads::NodeHeads`])
//! (Pass C §1.2–§1.3, §3.2–§3.3).

use std::sync::Arc;
use std::time::Duration;

use super::PoolLogs;

pub mod acts;
mod birth_deadlines;
pub mod copy_export;
pub mod desk;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
pub mod dispute;
pub mod equivocation;
mod incident;
mod ledger_loss;
pub(crate) mod move_fence;
pub mod node_heads;
pub mod placement;
pub mod pool_heads;
pub mod quarantine_bound;
pub mod fork_list_step;
pub mod receipt_step;
pub mod region_recovery;
pub mod seats;
pub mod succession;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
pub mod tenure;
pub(crate) mod wake_step;

pub(crate) use incident::report_contradicted_fence;
pub(crate) use seats::{keep_parked_fence, keep_parked_seal, sealed_at_park};

pub(crate) fn dispatch_unavailable() -> rtdb_value::error::Anomaly {
    rtdb_value::error::Anomaly::from_code(rtdb_cell_records::errors::NO_NODE, "No serving node answered within the lifecycle deadline")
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
    pub parent_roots: Option<Arc<rtdb_fold_persisted::durable_roots::ParentRoots>>,
}

#[cfg(test)]
pub(crate) async fn seed_receipt_watermark(
    records: &rtdb_cell_records::records::ControlRecords,
    pool: &rtdb_store::register::Pool,
    through: i64,
) -> rtdb_value::error::Result<()> {
    let key = records.receipt_watermark_key(pool)?;
    records.receipt_watermarks().cas_update(&key, 1, |prior| {
        Ok(Some(prior.copied().map_or(through, |old| old.max(through))))
    }).await?.or_contended(&key)?;
    Ok(())
}
