use std::num::NonZeroU64;

use crate::{error::{Anomaly, IncorrectKind, Kind, Result}, hash::Digest as Coordinate, names::CellName, tenant::TenantSelector};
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

/// A sampled point in the authority's authenticated stream.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AuthorityPosition {
    epoch: NonZeroU64,
    source: Coordinate,
    incarnation: [u8; 16],
    version: u64,
}

impl AuthorityPosition {
    pub fn from_coordinates(epoch: u64, source: Coordinate, incarnation: [u8; 16], version: u64) -> Result<Self> {
        let epoch = NonZeroU64::new(epoch).ok_or_else(invalid_provenance)?;
        if source == [0; 32] || incarnation == [0; 16] {
            return Err(invalid_provenance());
        }
        Ok(Self { epoch, source, incarnation, version })
    }

    pub fn epoch(&self) -> u64 { self.epoch.get() }

    pub fn source(&self) -> &Coordinate { &self.source }

    pub fn incarnation(&self) -> &[u8; 16] { &self.incarnation }

    pub fn version(&self) -> u64 { self.version }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PermitOrigin {
    Configured { actor: TenantSelector, grant: Coordinate },
    Capability { actor: TenantSelector, member: Coordinate },
    Development { realm: CellName, name: String, rule: Coordinate },
}

/// Data recorded when a Permit orders an event. This structure confers no authority.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PermitProvenance {
    position: AuthorityPosition,
    origin: PermitOrigin,
}

impl PermitProvenance {
    pub const VERSION: u32 = 1;

    pub fn recorded(realm: &CellName, version: u32, position: AuthorityPosition, origin: PermitOrigin) -> Result<Self> {
        let opened = Self::from_recorded_structure(version, position, origin)?;
        opened.require_realm(realm)?;
        Ok(opened)
    }

    /// Validates the body of stored provenance before any use of its owning realm.
    /// These facts do not authorize a reaction or another protected effect.
    pub fn from_recorded_structure(version: u32, position: AuthorityPosition, origin: PermitOrigin) -> Result<Self> {
        let valid = match &origin {
            PermitOrigin::Configured { actor, grant } => {
                *grant != [0; 32] && !matches!(actor, TenantSelector::CapabilityKey { .. }) && actor.valid()
            }
            PermitOrigin::Capability { actor, member } => *member != [0; 32] && actor.valid(),
            PermitOrigin::Development { name, rule, .. } => {
                *rule != [0; 32] && !name.trim().is_empty() && !name.contains('\0')
            }
        };
        if version != Self::VERSION || !valid {
            return Err(invalid_provenance());
        }
        Ok(Self { position, origin })
    }

    pub fn require_realm(&self, realm: &CellName) -> Result<()> {
        let matches = match &self.origin {
            PermitOrigin::Configured { actor, .. } | PermitOrigin::Capability { actor, .. } => actor.member_in(realm).is_some(),
            PermitOrigin::Development { realm: origin_realm, .. } => origin_realm == realm,
        };
        if matches { Ok(()) } else { Err(invalid_provenance()) }
    }

    pub fn position(&self) -> AuthorityPosition { self.position }

    pub fn origin(&self) -> &PermitOrigin { &self.origin }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WriteAdmission {
    pub provenance: PermitProvenance,
    pub client_tag: Option<ClientAdmissionTag>,
}

fn invalid_provenance() -> Anomaly {
    Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(), "The recorded write admission is invalid")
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
