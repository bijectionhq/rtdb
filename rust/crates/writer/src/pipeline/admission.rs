use rtdb_domain::placement::DbRef;
use super::grant::{WriterAdmission, scope_step};
use rtdb_tx::request::RequestKind;
use rtdb_value::error::Result;

/// What the writer admits under the suspension register.
pub(super) struct AdmissionState {
    pub(super) suspension: WriterAdmission,
}

impl Default for AdmissionState {
    fn default() -> Self { Self { suspension: WriterAdmission::Serving { retired_through: 0 } } }
}

impl AdmissionState {
    pub(super) fn check(&self, place: &DbRef, kind: RequestKind) -> Result<()> {
        if scope_step::admits(self.suspension.is_suspended(), kind == RequestKind::Erasure) { return Ok(()); }
        self.suspension.require_unsuspended(place)
    }
}
