use crate::error::{Anomaly, IncorrectKind, Kind, Result};
use sha2::{Digest, Sha256};

/// The client-owned bytes that accompany a committed event.
#[derive(Clone, PartialEq, Eq)]
pub struct ClientAdmissionTag(Vec<u8>);

impl ClientAdmissionTag {
    pub const VERSION: u32 = 1;
    pub const MAX_BYTES: usize = 1024;

    pub fn from_versioned(version: u32, payload: &[u8]) -> Result<Self> {
        if version != Self::VERSION {
            return Err(Anomaly::from_code(Kind::Incorrect(IncorrectKind::ClientAdmissionTagInvalid).code(),
                "The client admission tag version is unsupported"));
        }
        if payload.len() > Self::MAX_BYTES {
            return Err(Anomaly::from_code(Kind::Incorrect(IncorrectKind::ClientAdmissionTagTooLarge).code(),
                "The client admission tag exceeds 1024 bytes"));
        }
        Ok(Self(payload.to_vec()))
    }

    pub fn commitment(&self) -> [u8; 32] {
        Sha256::new_with_prefix(b"rtdb.client-admission/payload/v1\0")
            .chain_update(&self.0).finalize().into()
    }

    pub fn payload(&self) -> &[u8] {
        &self.0
    }
}

impl std::fmt::Debug for ClientAdmissionTag {
    fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        out.debug_struct("ClientAdmissionTag").field("bytes", &self.0.len()).finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn client_admission_tag_accepts_only_v1_and_preserves_every_byte() {
        assert!(ClientAdmissionTag::from_versioned(1, &[]).unwrap().payload().is_empty());
        let payload = [0xff, 0x00, 0xfe, 0x01].repeat(256);
        assert_eq!(ClientAdmissionTag::from_versioned(1, &payload).unwrap().payload(), payload.as_slice());
        for version in [0, 2, u32::MAX] {
            let error = ClientAdmissionTag::from_versioned(version, &payload).unwrap_err();
            assert_eq!(error.kind, Kind::Incorrect(IncorrectKind::ClientAdmissionTagInvalid));
        }
        let error = ClientAdmissionTag::from_versioned(1, &[0; 1025]).unwrap_err();
        assert_eq!(error.kind, Kind::Incorrect(IncorrectKind::ClientAdmissionTagTooLarge));
    }
}
