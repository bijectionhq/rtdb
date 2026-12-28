//! Control-plane grant handed to a writer at seat open and its single sealed narrowing mutator
//! (Pass C §1.4, §3.4, T39, T39a, T40, T41, and binding Amendment 8).
//!
//! The writer reads and writes no control register for admission, format ceiling or quarantine:
//! - [`SeatGrant`] is built by the acting cell from `Standing` in the sealed head and the pool
//!   membership snapshot's format minimum, read once per seat.
//! - [`Narrowing`] is the only seated mutator (`restrict(&mut self, Narrowing) -> Drained`),
//!   draining wider-grant commits before `Suspending` is recorded.
//! - Equivocation is recorded through the cell's [`EquivocationRecorder`] before the writer answers, and
//!   returned to the acting side as [`EquivocationReport`] so the cell releases the seat and records what
//!   the recorder could not.

use rtdb_store::register::Db;
use rtdb_value::error::Result;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod grant_w35_step;
pub(super) use rtdb_tx_contract::writer_admission::scope_step;
pub use rtdb_tx_contract::writer_admission::{Narrowing, SeatGrant, WriterAdmission, retired_suspension};

/// Witness returned by `SeatLifecycle::restrict` once all commits admitted under the wider grant
/// have drained (Pass C §1.4, §3.4).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Drained {
    pub through: u64,
}

/// Equivocation evidence the writer hands to the acting cell, which releases the seat and records the quarantine
/// in `Standing` unless `recorded` says it is already durable (Pass C §3.4, T40).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EquivocationReport {
    pub genesis: Vec<u8>,
    pub held: Option<Vec<u8>>,
    pub sent: Vec<u8>,
    /// The recorder made this incident durable. It is never recorded twice: an operator may have resolved it since.
    pub recorded: bool,
}

/// The equivocation a writer withdrew over, shared with its handle until the acting cell takes it. It never travels in a
/// reply: a report in the reply of a caller that has gone would be lost with it.
#[derive(Clone, Default)]
pub(crate) struct ReportedEquivocation(std::sync::Arc<std::sync::Mutex<Option<EquivocationReport>>>);

impl ReportedEquivocation {
    fn slot(&self) -> std::sync::MutexGuard<'_, Option<EquivocationReport>> {
        self.0.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    pub(crate) fn report(&self, report: EquivocationReport) { *self.slot() = Some(report); }

    /// The report, unless the recorder made its incident durable.
    pub(crate) fn unrecorded(&self) -> Option<EquivocationReport> { self.slot().clone().filter(|report| grant_w35_step::owes_record(report.recorded)) }

    pub(crate) fn recorded(&self) {
        if let Some(report) = self.slot().as_mut() { report.recorded = true; }
    }

    pub(crate) fn take(&self) -> Option<EquivocationReport> { self.slot().take() }
}

/// Where a writer makes an equivocation durable before it answers any write of the refused batch.
///
/// A keeper that answers `Equivocated` stores nothing of the refused batch, and only the writer holds its seal. If the
/// writer's process dies first, the next writer can fence a quorum that agrees with itself and see no dispute.
#[async_trait::async_trait]
pub trait EquivocationRecorder: Send + Sync {
    /// Records the incident and its quarantine, or answers that it is not known to be recorded. The writer waits for this
    /// answer, so it is bounded in time.
    async fn record(&self, database: Db, report: &EquivocationReport) -> Result<()>;
}
