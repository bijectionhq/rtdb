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
use rtdb_value::coord::TerminalCut;
use rtdb_value::error::{Anomaly, AnomalyCategory, Result, SUSPENDED, WRITER_EPOCH_STALE};
use serde::{Deserialize, Serialize};

/// One database served under one writer epoch: the head version the writer's seal installed.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScopeRef {
    pub database_id: Db,
    pub writer_epoch: u64,
}

/// What a seated writer admits under its standing grant.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WriterAdmission {
    /// Writes and calls naming the current, unretired writer epoch.
    Serving { retired_through: u64 },
    /// No commit but an erase, and no call naming a writer epoch. `fence` is absent while the suspension is decided.
    Suspended { scope: ScopeRef, fence: Option<TerminalCut>, retired_through: u64 },
}

impl WriterAdmission {
    pub fn require_scope(self, db: &DbRef, current_epoch: u64, writer_epoch: u64) -> Result<()> {
        self.require_epoch(db, current_epoch, writer_epoch)?;
        self.require_unsuspended(db)
    }

    /// [`Self::require_scope`] for a request of `kind`: a suspension never blocks the right to erasure, so the erasure
    /// kind is checked against the epoch alone, and every other kind is also refused while suspended.
    pub fn require_scope_for(self, db: &DbRef, current_epoch: u64, writer_epoch: u64, kind: rtdb_tx::request::RequestKind) -> Result<()> {
        match kind {
            rtdb_tx::request::RequestKind::Erasure => self.require_epoch(db, current_epoch, writer_epoch),
            _ => self.require_scope(db, current_epoch, writer_epoch),
        }
    }

    pub fn require_drop_scope(self, db: &DbRef, current_epoch: u64, writer_epoch: u64) -> Result<()> {
        let drop_epoch = match self {
            Self::Suspended { scope, .. } => scope.writer_epoch,
            Self::Serving { .. } => current_epoch,
        };
        self.require_epoch(db, drop_epoch, writer_epoch)
    }

    fn require_epoch(self, db: &DbRef, current_epoch: u64, writer_epoch: u64) -> Result<()> {
        let error = if self.retired_through() != 0 && writer_epoch <= self.retired_through() {
            Anomaly::gone(format!("A resume retired the writer epoch {writer_epoch}"))
        } else if writer_epoch != current_epoch || current_epoch == 0 {
            Anomaly::from_code(crate::errors::WRITER_EPOCH_STALE,
                format!("Writer epoch {writer_epoch} is outside the current serving scope"))
        } else {
            return Ok(());
        };
        Err(error
            .with_context("database", rtdb_log::log_address::database(db).simple().to_string().into())
            .with_context("writer-epoch", current_epoch.into())
            .with_context("pool", db.pool.name.as_str().into())
            .with_context("cell", db.cell.as_str().into()))
    }

    /// Refuses writer actions and commits that require an unsuspended database.
    pub fn require_unsuspended(self, db: &DbRef) -> Result<()> {
        match self {
            Self::Suspended { scope, fence, .. } => Err(Anomaly::suspended(
                *scope.database_id.0.as_bytes(), scope.writer_epoch, fence.map(|fence| (fence.position, fence.time_micros)),
            ).with_context("pool", db.pool.name.as_str().into()).with_context("cell", db.cell.as_str().into())),
            Self::Serving { .. } => Ok(()),
        }
    }

    pub fn retired_through(&self) -> u64 {
        match self {
            Self::Serving { retired_through } | Self::Suspended { retired_through, .. } => *retired_through,
        }
    }
}

/// Admission grant held by a seated writer for the lifetime of its seat (Pass C §3.4).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SeatGrant {
    /// Ordinary serving seat; `retired_through` is the highest writer epoch retired by any prior resume.
    Serving { retired_through: u64 },
    /// Erasure-only seat: admits only erases and no commits beyond erasure (used during the drain
    /// before `Suspending` and for transient erase-only seats while `Suspended`, Amendment 8).
    ErasureOnly {
        retired_through: u64,
        scope: Option<ScopeRef>,
        fence: Option<TerminalCut>,
    },
}

impl Default for SeatGrant {
    fn default() -> Self {
        Self::Serving { retired_through: 0 }
    }
}

impl SeatGrant {
    pub const fn from_admission(admission: WriterAdmission) -> Self {
        match admission {
            WriterAdmission::Serving { retired_through } => Self::Serving { retired_through },
            WriterAdmission::Suspended { scope, fence, retired_through } => Self::ErasureOnly {
                retired_through,
                scope: Some(scope),
                fence,
            },
        }
    }

    pub const fn to_admission(self, database_id: Db, writer_epoch: u64) -> WriterAdmission {
        match self {
            Self::Serving { retired_through } => WriterAdmission::Serving { retired_through },
            Self::ErasureOnly { retired_through, scope, fence } => WriterAdmission::Suspended {
                scope: match scope {
                    Some(scope) => scope,
                    None => ScopeRef { database_id, writer_epoch },
                },
                fence,
                retired_through,
            },
        }
    }

    pub const fn retired_through(self) -> u64 {
        match self {
            Self::Serving { retired_through } | Self::ErasureOnly { retired_through, .. } => retired_through,
        }
    }

    pub const fn is_erasure_only(self) -> bool {
        matches!(self, Self::ErasureOnly { .. })
    }

    /// True if this grant permits writing a batch with the given `erasure_only` classification.
    pub const fn allows_commit(self, erasure_only: bool) -> bool {
        match self {
            Self::Serving { .. } => true,
            Self::ErasureOnly { .. } => erasure_only,
        }
    }

    /// Checks a caller's requested `writer_epoch` against this seat's current epoch and grant.
    pub fn require_scope(self, current_epoch: u64, writer_epoch: u64) -> Result<()> {
        if self.retired_through() != 0 && writer_epoch <= self.retired_through() {
            return Err(Anomaly::gone(format!("A resume retired writer epoch {writer_epoch}")));
        }
        if writer_epoch != current_epoch || current_epoch == 0 {
            return Err(Anomaly::from_code(
                crate::errors::WRITER_EPOCH_STALE,
                format!("Writer epoch {writer_epoch} is outside the current serving scope"),
            ));
        }
        if self.is_erasure_only() {
            return Err(Anomaly::from_code(
                crate::errors::SUSPENDED,
                "The database is suspended and admits only ordered erasure",
            ));
        }
        Ok(())
    }

    /// Applies the sealed [`Narrowing`] transition in place.
    pub const fn narrow(self, narrowing: Narrowing) -> Self {
        match (self, narrowing) {
            (Self::ErasureOnly { retired_through, scope, fence }, Narrowing::ToErasureOnly) => {
                Self::ErasureOnly { retired_through, scope, fence }
            }
            (Self::Serving { retired_through }, Narrowing::ToErasureOnly) => Self::ErasureOnly {
                retired_through,
                scope: None,
                fence: None,
            },
        }
    }
}

/// Sealed narrowing mutator accepted by `SeatLifecycle::restrict` (T39a).
/// Every widening takes effect only at the next seat (reseal / `Reseat`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Narrowing {
    ToErasureOnly,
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
    use super::*;

    #[test]
    fn seat_grant_narrows_and_checks_scope() {
        let grant = SeatGrant::Serving { retired_through: 4 };
        assert!(grant.allows_commit(false));
        assert!(grant.allows_commit(true));
        assert!(grant.require_scope(6, 6).is_ok());
        let retired = grant.require_scope(6, 4).unwrap_err();
        assert!(retired.is_gone());
        assert_eq!(retired.category(), AnomalyCategory::NotFound);
        assert_eq!(grant.require_scope(6, 5).unwrap_err().code.name, WRITER_EPOCH_STALE);

        let narrowed = grant.narrow(Narrowing::ToErasureOnly);
        assert!(!narrowed.allows_commit(false));
        assert!(narrowed.allows_commit(true));
        assert_eq!(narrowed.retired_through(), 4);
        assert_eq!(narrowed.require_scope(6, 6).unwrap_err().code.name, SUSPENDED);
    }

    #[test]
    fn seat_grant_preserves_suspended_scope_and_fence_across_admission_conversion() {
        let db = Db(uuid::Uuid::from_u128(7));
        let scope = ScopeRef { database_id: db, writer_epoch: 3 };
        let fence = Some(TerminalCut { position: 42, time_micros: Some(99) });
        let admission = WriterAdmission::Suspended { scope, fence, retired_through: 2 };
        let grant = SeatGrant::from_admission(admission);
        assert!(grant.is_erasure_only());
        assert_eq!(grant.to_admission(db, 9), admission);
        assert_eq!(grant.narrow(Narrowing::ToErasureOnly).to_admission(db, 9), admission);
    }
}
