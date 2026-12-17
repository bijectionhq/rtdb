use std::num::NonZeroU64;

use rtdb_value::{admission::ClientAdmissionTag, error::{Anomaly, IncorrectKind, Kind, Result}, hash::Digest as Coordinate};

use crate::{names::CellName, tenant::{AccountIncarnation, TenantSelector}};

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
    /// A listed local account named without proof.
    Development { realm: CellName, name: String, incarnation: AccountIncarnation, rule: Coordinate },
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
