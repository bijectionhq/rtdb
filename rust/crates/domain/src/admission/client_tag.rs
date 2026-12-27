use rtdb_value::error::{Anomaly, IncorrectKind, Kind, Result};
use sha2::{Digest, Sha256};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod tag;
pub use tag::ClientAdmissionTag;
use tag::Refusal;

impl ClientAdmissionTag {
    pub fn from_versioned(version: u32, payload: &[u8]) -> Result<Self> {
        match Self::checked(version, payload) {
            Ok(tag) => Ok(tag),
            Err(Refusal::Version) => Err(Anomaly::from_code(Kind::Incorrect(IncorrectKind::ClientAdmissionTagInvalid).code(),
                "The client admission tag version is unsupported")),
            Err(Refusal::Size) => Err(Anomaly::from_code(Kind::Incorrect(IncorrectKind::ClientAdmissionTagTooLarge).code(),
                "The client admission tag exceeds 1024 bytes")),
        }
    }

    pub fn commitment(&self) -> [u8; 32] {
        Sha256::new_with_prefix(b"rtdb.client-admission/payload/v1\0")
            .chain_update(self.payload()).finalize().into()
    }
}

impl std::fmt::Debug for ClientAdmissionTag {
    fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        out.debug_struct("ClientAdmissionTag").field("bytes", &self.payload().len()).finish()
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
            let both = ClientAdmissionTag::from_versioned(version, &[0; 1025]).unwrap_err();
            assert_eq!(both.kind, Kind::Incorrect(IncorrectKind::ClientAdmissionTagInvalid));
        }
        let error = ClientAdmissionTag::from_versioned(1, &[0; 1025]).unwrap_err();
        assert_eq!(error.kind, Kind::Incorrect(IncorrectKind::ClientAdmissionTagTooLarge));
    }
}
