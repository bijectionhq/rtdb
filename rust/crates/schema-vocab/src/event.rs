//! Opaque admission evidence shared by receipts and stored events.

use std::sync::Arc;
use rtdb_value::{error::{Anomaly, Result}, schema::{Schema, SchemaId}};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod event_step;

/// Encoded admission evidence in a protected event. Its authority comes from the authenticated event.
#[derive(Clone, PartialEq, Eq)]
pub struct EventAdmission(Arc<[u8]>);

impl EventAdmission {
    pub fn from_encoded(bytes: &[u8]) -> Result<Self> {
        if !event_step::event_admission_nonempty(bytes.len()) {
            return Err(Anomaly::from_code(crate::errors::INVALID_EVENT_DATA, "An encoded write admission must be nonempty"));
        }
        Ok(Self(Arc::from(bytes)))
    }

    pub fn encoded(&self) -> &[u8] { &self.0 }
}

impl Schema for EventAdmission {
    const NAME: &'static str = "rtdb.format.WriteAdmission";
    // SHA-256 of `rtdb.format.WriteAdmission/v1\0rtdb.admission.v1.WriteAdmission`.
    const ID: SchemaId = SchemaId(*b"\xca\x2f\xc4\x06\xe8\x65\xe6\xf4\xc3\x32\x0b\xf5\x6c\x8b\xc8\x02\x1e\x4f\x1b\xee\xbb\x62\xc6\xa9\x30\xfb\x0b\x6d\x67\xec\x0d\xe9");

    fn encode(&self) -> Result<Vec<u8>> { Ok(self.encoded().to_vec()) }

    fn try_decode(bytes: &[u8]) -> Result<Self> { Self::from_encoded(bytes) }
}

impl std::fmt::Debug for EventAdmission {
    fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        out.debug_struct("EventAdmission").field("bytes", &self.0.len()).finish()
    }
}
