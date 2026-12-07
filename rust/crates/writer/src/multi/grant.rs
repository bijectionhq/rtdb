//! Control-plane grant handed to a writer at seat open and its single sealed narrowing mutator
//! (Pass C §1.4, §3.4, T39, T39a, T40, T41, and binding Amendment 8).
//!
//! The writer reads and writes no control register for admission, format ceiling or quarantine:
//! - [`SeatGrant`] is built by the acting cell from `Standing` in the sealed head and the pool
//!   membership snapshot's format minimum, read once per seat.
//! - [`Narrowing`] is the only seated mutator (`restrict(&mut self, Narrowing) -> Drained`),
//!   draining wider-grant commits before `Suspending` is recorded.
//! - Equivocation is returned to the acting side as [`EquivocationReport`] so the cell records
//!   quarantine in `Standing` and writes the create-only evidence record.

use rtdb_value::error::{Anomaly, AnomalyCategory, Result, SUSPENDED, WRITER_EPOCH_STALE};

/// Admission grant held by a seated writer for the lifetime of its seat (Pass C §3.4).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SeatGrant {
    /// Ordinary serving seat; `retired_through` is the highest writer epoch retired by any prior
    /// resume, and `format_ceiling` is the pool's minimum readable format sampled once at seat open.
    Serving { retired_through: u64, format_ceiling: u32 },
    /// Erasure-only seat: admits only erases and no commits beyond erasure (used during the drain
    /// before `Suspending` and for transient erase-only seats while `Suspended`, Amendment 8).
    ErasureOnly { format_ceiling: u32, retired_through: u64 },
}

impl Default for SeatGrant {
    fn default() -> Self {
        Self::Serving { retired_through: 0, format_ceiling: rtdb_format::FORMAT_VERSION }
    }
}

impl SeatGrant {
    pub const fn format_ceiling(self) -> u32 {
        match self {
            Self::Serving { format_ceiling, .. } | Self::ErasureOnly { format_ceiling, .. } => format_ceiling,
        }
    }

    pub const fn retired_through(self) -> u64 {
        match self {
            Self::Serving { retired_through, .. } | Self::ErasureOnly { retired_through, .. } => retired_through,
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

    /// Checks whether this seat may raise the log's format floor to `version` (T41).
    pub fn admits_format(self, version: u32) -> Result<()> {
        if self.format_ceiling() >= version {
            return Ok(());
        }
        Err(Anomaly::new(
            AnomalyCategory::Busy,
            super::FORMAT_GATE_CLOSED,
            format!("Pool format ceiling {} is below writer format {version}", self.format_ceiling()),
        )
        .with_context("format", version.into())
        .with_context("pool-reads", self.format_ceiling().into()))
    }

    /// Checks a caller's requested `writer_epoch` against this seat's current epoch and grant.
    pub fn require_scope(self, current_epoch: u64, writer_epoch: u64) -> Result<()> {
        if self.retired_through() != 0 && writer_epoch <= self.retired_through() {
            return Err(Anomaly::gone(format!("A resume retired writer epoch {writer_epoch}")));
        }
        if writer_epoch != current_epoch || current_epoch == 0 {
            return Err(Anomaly::new(
                AnomalyCategory::Conflict,
                WRITER_EPOCH_STALE,
                format!("Writer epoch {writer_epoch} is outside the current serving scope"),
            ));
        }
        if self.is_erasure_only() {
            return Err(Anomaly::new(
                AnomalyCategory::Conflict,
                SUSPENDED,
                "The database is suspended and admits only ordered erasure",
            ));
        }
        Ok(())
    }

    /// Applies the sealed [`Narrowing`] transition in place.
    pub const fn narrow(self, narrowing: Narrowing) -> Self {
        match narrowing {
            Narrowing::ToErasureOnly => Self::ErasureOnly {
                format_ceiling: self.format_ceiling(),
                retired_through: self.retired_through(),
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

/// Equivocation evidence returned by the writer to the acting cell so the cell records quarantine
/// in `Standing` in the seal that ends the seat (Pass C §3.4, T40).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct EquivocationReport {
    pub genesis: Vec<u8>,
    pub held: Option<Vec<u8>>,
    pub sent: Vec<u8>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn seat_grant_narrows_and_checks_format_ceiling_and_scope() {
        let grant = SeatGrant::Serving { retired_through: 4, format_ceiling: 228 };
        assert!(grant.allows_commit(false));
        assert!(grant.allows_commit(true));
        assert!(grant.admits_format(228).is_ok());
        assert_eq!(grant.admits_format(229).unwrap_err().code, super::super::FORMAT_GATE_CLOSED);
        assert!(grant.require_scope(6, 6).is_ok());
        assert_eq!(grant.require_scope(6, 4).unwrap_err().category, AnomalyCategory::Gone);
        assert_eq!(grant.require_scope(6, 5).unwrap_err().code, WRITER_EPOCH_STALE);

        let narrowed = grant.narrow(Narrowing::ToErasureOnly);
        assert!(!narrowed.allows_commit(false));
        assert!(narrowed.allows_commit(true));
        assert_eq!(narrowed.format_ceiling(), 228);
        assert_eq!(narrowed.retired_through(), 4);
        assert_eq!(narrowed.require_scope(6, 6).unwrap_err().code, SUSPENDED);
    }
}
