use rtdb_log::segment_log::SeatedLog;
use rtdb_store::directory::{
    Db,
    registers::{quarantine::{QuarantineRecord, quarantined}, suspension::WriterAdmission},
};
use rtdb_tx::request::RequestKind;
use rtdb_value::error::Result;

pub(super) struct AdmissionState {
    pub(super) suspension: WriterAdmission,
    pub(super) quarantine: Option<QuarantineRecord>,
}

impl Default for AdmissionState {
    fn default() -> Self {
        Self { suspension: WriterAdmission::Serving { retired_through: 0 }, quarantine: None }
    }
}

pub(super) struct Admission;

impl Admission {
    pub(super) fn check(state: &AdmissionState, seat: Option<&SeatedLog>, kind: RequestKind) -> Result<()> {
        match state.suspension {
            WriterAdmission::Suspended { .. } if !matches!(kind, RequestKind::Erasure) => {
                Self::require_unsuspended(state, seat)
            }
            WriterAdmission::Suspended { .. } | WriterAdmission::Serving { .. } => Ok(()),
        }
    }

    pub(super) fn require_unsuspended(state: &AdmissionState, seat: Option<&SeatedLog>) -> Result<()> {
        let seat = seat.ok_or_else(rtdb_log::no_writer)?;
        state.suspension.require_unsuspended(&seat.log.db)
    }

    pub(super) fn require_clear(state: &AdmissionState, db: Db) -> Result<()> {
        if state.quarantine.is_some() { return Err(quarantined(db)); }
        Ok(())
    }
}
