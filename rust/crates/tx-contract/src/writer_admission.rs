//! What a seated writer admits under its standing grant, and how a seat's grant narrows.

use rtdb_domain::placement::DbRef;
use rtdb_register_schema::register::{Db, ScopeRef};
use rtdb_storage_encoding::coord::SuspensionFence;
use rtdb_value::error::{Anomaly, HeldScope, Result};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod scope_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod seat_grant;
use scope_step::{ScopeVerdict, scope_verdict};
pub use seat_grant::{Narrowing, SeatGrant, WriterAdmission};

/// The admission kind of a request, for writer admission checks: each `Request` family's own kind, and
/// [`RequestKind::Erasure`] for a typed submit whose every operation is an erase (the writer's `transact_kind`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RequestKind {
    Write,
    Erasure,
    Publication,
}

/// `writer_epoch` of `database` in the pool and the cell of `db`.
pub fn held_scope(db: &DbRef, database: [u8; 16], writer_epoch: u64) -> HeldScope {
    HeldScope {
        database,
        writer_epoch,
        pool: db.pool.name.as_str().to_owned(),
        cell: db.cell.as_str().to_owned(),
    }
}

/// The refusal of a call that names an epoch which a resume retired. The database lives, so a caller adds the scope in force
/// with [`in_scope`]. Without it, the refusal reads as the end of the database.
fn retired_epoch(named: u64) -> Anomaly {
    Anomaly::gone(format!("A resume retired the writer epoch {named}"))
}

/// `error` with the scope that is in force, which its caller goes on with.
fn in_scope(error: Anomaly, database: Db, current_epoch: u64, pool: &str, cell: &str) -> Anomaly {
    error.with_held_scope(&HeldScope {
        database: *database.0.as_bytes(),
        writer_epoch: current_epoch,
        pool: pool.to_owned(),
        cell: cell.to_owned(),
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
            ScopeVerdict::Stale => Anomaly::from_code(
                rtdb_domain::errors::WRITER_EPOCH_STALE,
                format!("Writer epoch {writer_epoch} is outside the current serving scope"),
            ),
        };
        Err(in_scope(error, Db(db.db), current_epoch, db.pool.name.as_str(), db.cell.as_str()))
    }

    /// Refuses writer actions and commits that require an unsuspended database.
    pub fn require_unsuspended(self, db: &DbRef) -> Result<()> {
        match self.suspension_evidence() {
            Some((scope, fence)) => Err(Anomaly::suspended(
                &held_scope(db, *scope.database_id.0.as_bytes(), scope.writer_epoch),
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
        let fence = Some(SuspensionFence {
            at: rtdb_storage_encoding::coord::Lsn(42),
            version: rtdb_storage_encoding::coord::Version(142),
            time_micros: Some(99),
        });
        let admission = WriterAdmission::Suspended { scope, fence, retired_through: 2 };
        let grant = SeatGrant::from_admission(admission);
        assert_eq!(grant.to_admission(db, 9), admission);
        assert_eq!(grant.narrow(Narrowing::ToErasureOnly).to_admission(db, 9), admission);
        let other = Db(uuid::Uuid::from_u128(8));
        assert_eq!(grant.to_admission(other, 9).suspension_evidence(), Some((scope, fence)));
    }
}
