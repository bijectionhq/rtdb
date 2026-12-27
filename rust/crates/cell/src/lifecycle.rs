//! Database lifecycle admission ([`desk::LifecycleDesk`]), execution ([`acts::LifecycleActs`]),
//! and node head authority ([`pool_heads::PoolHeads`] + [`seats::Seats`] via [`node_heads::NodeHeads`])
//! (Pass C §1.2–§1.3, §3.2–§3.3).

use std::sync::Arc;
use std::time::Duration;

use super::PoolLogs;

pub mod acts;
pub mod awaited_births;
mod birth_deadlines;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod caller_step;
pub mod copy_export;
pub mod desk;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod dispute;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod drop_judge_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod drop_park_step;
mod end_run;
pub mod equivocation;
pub mod family;
mod incident;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod key_answer;
pub mod key_holder;
mod ledger_loss;
pub(crate) mod move_fence;
pub mod node_heads;
pub mod placed_caller;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod placed_step;
pub mod placement;
mod place_run;
pub mod pool_heads;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod pool_heads_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod quarantine_bound;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod fork_list_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod receipt_step;
pub mod region_recovery;
pub mod seats;
mod started;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod started_step;
pub(crate) use started::{OwnWrite, aside, begun, may_stand, nothing_stands, own_write};
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod succession;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
pub mod tenure;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod wake_step;

pub(crate) use incident::report_contradicted_fence;
pub(crate) use seats::{keep_parked_fence, keep_parked_seal, sealed_at_park};

/// When the timer of a birth that Control reserves fires first: the dispatch and one whole attempt fit before it.
pub(crate) const RESERVED_BIRTH_BOUND: Duration = seats::BIRTH_BOUND.saturating_mul(2);

/// How long Control may take to write a birth record once it armed that timer. The timer ends no birth that it finds no trace
/// of, so a record written after it fired would stand without an end.
pub(crate) const BIRTH_RECORDED_WITHIN: Duration = seats::BIRTH_BOUND.saturating_sub(seats::BIRTH_IN_FLIGHT);

/// How often the timer of an unborn birth that is kept for its caller asks again whether it still is.
pub(crate) const UNBORN_REVIEW: Duration = seats::BIRTH_BOUND;

pub(crate) fn dispatch_unavailable() -> rtdb_value::error::Anomaly {
    rtdb_value::error::Anomaly::from_code(rtdb_cell_registers::errors::NO_NODE, "No serving node answered within the lifecycle deadline")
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
    records: &rtdb_cell_registers::records::ControlRecords,
    pool: &rtdb_store::register::Pool,
    through: i64,
) -> rtdb_value::error::Result<()> {
    let key = records.receipt_watermark_key(pool)?;
    records.receipt_watermarks().exchange(&key, rtdb_store::register::Attempts::UpTo(1), |prior| {
        rtdb_store::register::Ruling::Write(prior.copied().map_or(through, |old| old.max(through)))
    }).await?.into_update(&key)?.or_contended(&key)?;
    Ok(())
}
