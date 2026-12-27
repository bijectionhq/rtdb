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

use logkeeper_contract::DbRef;
use rtdb_store::{register::Db};
use rtdb_value::coord::SuspensionFence;
use rtdb_value::error::{Anomaly, HeldScope, Result};
use rtdb_tx::request::RequestKind;
use serde::{Deserialize, Serialize};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(super) mod scope_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod seat_grant;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod grant_w35_step;
use scope_step::{ScopeVerdict, scope_verdict};
pub use seat_grant::{Narrowing, SeatGrant, WriterAdmission};

/// One database served under one writer epoch: the head version the writer's seal installed.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
#[serde(deny_unknown_fields)]
pub struct ScopeRef {
    pub database_id: Db,
    pub writer_epoch: u64,
}

/// The refusal of a call that names an epoch which a resume retired. The database lives, so a caller adds the scope in force
/// with [`in_scope`]. Without it, the refusal reads as the end of the database.
fn retired_epoch(named: u64) -> Anomaly {
    Anomaly::gone(format!("A resume retired the writer epoch {named}"))
}

/// `error` with the scope that is in force, which its caller goes on with.
fn in_scope(error: Anomaly, database: Db, current_epoch: u64, pool: &str, cell: &str) -> Anomaly {
    error.with_held_scope(&HeldScope {
        database: *database.0.as_bytes(), writer_epoch: current_epoch, pool: pool.to_owned(), cell: cell.to_owned(),
    })
}

/// The refusal of a suspension that names a retired epoch while `current_epoch` is in force.
pub fn retired_suspension(database: Db, named: u64, current_epoch: u64, pool: &str, cell: &str) -> Anomaly {
    in_scope(retired_epoch(named), database, current_epoch, pool, cell)
}

impl WriterAdmission {
    pub fn require_scope(self, db: &DbRef, current_epoch: u64, writer_epoch: u64) -> Result<()> {
        self.require_scope_for(db, current_epoch, writer_epoch, RequestKind::Write)
    }

    /// [`Self::require_scope`] for a request of `kind`: a suspension never blocks the right to erasure, so the erasure
    /// kind is checked against the epoch alone, and every other kind is also refused while suspended.
    pub fn require_scope_for(self, db: &DbRef, current_epoch: u64, writer_epoch: u64, kind: RequestKind) -> Result<()> {
        let error = match scope_verdict(writer_epoch, current_epoch, self.retired_through(), self.is_suspended(), kind == RequestKind::Erasure) {
            ScopeVerdict::Admitted => return Ok(()),
            ScopeVerdict::Suspended => return self.require_unsuspended(db),
            ScopeVerdict::Retired => retired_epoch(writer_epoch),
            ScopeVerdict::Stale => Anomaly::from_code(crate::errors::WRITER_EPOCH_STALE,
                format!("Writer epoch {writer_epoch} is outside the current serving scope")),
        };
        Err(in_scope(error, Db(rtdb_log::log_address::database(db)), current_epoch, db.pool.name.as_str(), db.cell.as_str()))
    }

    /// Refuses writer actions and commits that require an unsuspended database.
    pub fn require_unsuspended(self, db: &DbRef) -> Result<()> {
        match self.suspension_evidence() {
            Some((scope, fence)) => Err(Anomaly::suspended(
                &crate::errors::held_scope(db, *scope.database_id.0.as_bytes(), scope.writer_epoch),
                fence.map(|fence| (fence.version.0, fence.time_micros)),
            )),
            None => Ok(()),
        }
    }
}

impl Default for SeatGrant {
    fn default() -> Self {
        Self::initial()
    }
}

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

#[cfg(test)]
mod tests {
    use rtdb_value::error::AnomalyCategory;

    use super::*;

    #[test]
    fn a_narrowed_grant_commits_erasure_alone_and_keeps_what_it_retired() {
        let db = Db(uuid::Uuid::from_u128(7));
        assert_eq!(SeatGrant::default(), SeatGrant::Serving { retired_through: 0 });
        let grant = SeatGrant::Serving { retired_through: 4 };
        let wide = grant.to_admission(db, 6);
        assert_eq!(wide.suspension_evidence(), None);
        assert!(wide.allows_commit(false) && wide.allows_commit(true));
        let narrowed = grant.narrow(Narrowing::ToErasureOnly).to_admission(db, 6);
        assert!(!narrowed.allows_commit(false) && narrowed.allows_commit(true));
        assert_eq!(narrowed.retired_through(), 4);
        assert_eq!(narrowed.suspension_evidence(), Some((ScopeRef { database_id: db, writer_epoch: 6 }, None)));
    }

    #[test]
    fn a_retired_epoch_is_refused_with_the_scope_in_force() {
        let retired = retired_suspension(Db(uuid::Uuid::from_u128(7)), 4, 6, "pool-1", "cell-1");
        assert!(retired.is_gone());
        assert_eq!(retired.category(), AnomalyCategory::NotFound);
        assert_eq!(retired.context.get("writer-epoch").and_then(|epoch| epoch.as_u64()), Some(6));
        assert_eq!(retired.context.get("pool").and_then(|pool| pool.as_str()), Some("pool-1"));
    }

    #[test]
    fn seat_grant_preserves_suspended_scope_and_fence_across_admission_conversion() {
        let db = Db(uuid::Uuid::from_u128(7));
        let scope = ScopeRef { database_id: db, writer_epoch: 3 };
        let fence = Some(SuspensionFence { at: rtdb_value::coord::Lsn(42), version: rtdb_value::coord::Version(142), time_micros: Some(99) });
        let admission = WriterAdmission::Suspended { scope, fence, retired_through: 2 };
        let grant = SeatGrant::from_admission(admission);
        assert_eq!(grant.to_admission(db, 9), admission);
        assert_eq!(grant.narrow(Narrowing::ToErasureOnly).to_admission(db, 9), admission);
        let other = Db(uuid::Uuid::from_u128(8));
        assert_eq!(grant.to_admission(other, 9).suspension_evidence(), Some((scope, fence)));
    }
}
