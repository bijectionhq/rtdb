#[path = "admission_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod admission_step;

use rtdb_log::segment_log::SeatedLog;
use rtdb_store::register::Db;
use super::grant::{WriterAdmission, scope_step};
use rtdb_tx::request::RequestKind;
use rtdb_value::error::{Anomaly, Result};

pub(super) struct AdmissionState {
    pub(super) suspension: WriterAdmission,
    pub(super) quarantined: bool,
}

impl Default for AdmissionState {
    fn default() -> Self {
        let (retired_through, quarantined) = admission_step::initial_state();
        Self { suspension: WriterAdmission::Serving { retired_through }, quarantined }
    }
}

pub(super) struct Admission;

impl Admission {
    pub(super) fn check(state: &AdmissionState, seat: Option<&SeatedLog>, kind: RequestKind) -> Result<()> {
        if scope_step::admits(state.suspension.is_suspended(), kind == RequestKind::Erasure) { Ok(()) } else { Self::require_unsuspended(state, seat) }
    }

    pub(super) fn require_unsuspended(state: &AdmissionState, seat: Option<&SeatedLog>) -> Result<()> {
        let seat = seat.ok_or_else(rtdb_log::errors::no_writer)?;
        state.suspension.require_unsuspended(&seat.log.db)
    }

    pub(super) fn require_clear(state: &AdmissionState, db: Db) -> Result<()> {
        if let Some(database) = admission_step::refused_database(state.quarantined, db) {
            return Err(Anomaly::from_code(
                crate::errors::WRITER_QUARANTINED,
                admission_step::quarantine_message(&database.to_string()),
            ));
        }
        Ok(())
    }
}
