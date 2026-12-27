#[path = "admission_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod admission_step;
pub mod client_tag;
use admission_step as step;

use std::num::NonZeroU64;

use {crate::admission::client_tag::ClientAdmissionTag, rtdb_value::{error::{Anomaly, IncorrectKind, Kind, Result}, hash::Digest as Coordinate}};

use crate::{names::CellName, tenant::{self, ActorKey}};

/// A sampled point in the authority's authenticated stream.
#[derive(Clone, Copy, Debug, Eq)]
pub struct AuthorityPosition {
    epoch: NonZeroU64,
    source: Coordinate,
    incarnation: [u8; 16],
    version: u64,
}

impl PartialEq for AuthorityPosition {
    fn eq(&self, other: &Self) -> bool {
        let stream = step::same_stream(
            step::same_source(self.source, other.source),
            step::same_incarnation(self.incarnation, other.incarnation),
        );
        step::same_position(self.clock(), other.clock(), stream)
    }
}

impl AuthorityPosition {
    fn clock(&self) -> (u64, u64) { step::clock(self.epoch.get(), self.version) }

    pub fn from_coordinates(epoch: u64, source: Coordinate, incarnation: [u8; 16], version: u64) -> Result<Self> {
        let epoch = NonZeroU64::new(epoch).ok_or_else(invalid_provenance)?;
        if !tenant::position_stands(&source, &incarnation) {
            return Err(invalid_provenance());
        }
        Ok(Self { epoch, source, incarnation, version })
    }

    pub fn epoch(&self) -> u64 { step::epoch(self.clock()) }

    pub fn source(&self) -> &Coordinate { &self.source }

    pub fn incarnation(&self) -> &[u8; 16] { &self.incarnation }

    pub fn version(&self) -> u64 { step::version(self.clock()) }
}

/// The authority that admitted a write, and the opaque key of who wrote.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PermitOrigin {
    /// A proved account under one configured grant.
    Configured { actor: ActorKey, grant: Coordinate },
    /// A holder or an account under one capability chain.
    Capability { actor: ActorKey, member: Coordinate },
    /// A listed local account named without proof.
    Development { actor: ActorKey, rule: Coordinate },
}

impl PermitOrigin {
    pub fn actor(&self) -> &ActorKey {
        match self {
            Self::Configured { actor, .. } | Self::Capability { actor, .. } | Self::Development { actor, .. } => actor,
        }
    }
}

/// Data recorded when a Permit orders an event. This structure confers no authority.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PermitProvenance {
    position: AuthorityPosition,
    origin: PermitOrigin,
}

impl PermitProvenance {
    pub const VERSION: u32 = tenant::PROVENANCE_VERSION;

    pub fn recorded(realm: &CellName, version: u32, position: AuthorityPosition, origin: PermitOrigin) -> Result<Self> {
        let opened = Self::from_recorded_structure(version, position, origin)?;
        opened.require_realm(realm)?;
        Ok(opened)
    }

    /// Validates the body of stored provenance before any use of its owning realm.
    /// These facts do not authorize a firing or another protected effect.
    pub fn from_recorded_structure(version: u32, position: AuthorityPosition, origin: PermitOrigin) -> Result<Self> {
        let identifier = match &origin {
            PermitOrigin::Configured { grant, .. } => grant,
            PermitOrigin::Capability { member, .. } => member,
            PermitOrigin::Development { rule, .. } => rule,
        };
        if !tenant::recordable(version, identifier) {
            return Err(invalid_provenance());
        }
        Ok(Self { position, origin })
    }

    pub fn require_realm(&self, realm: &CellName) -> Result<()> {
        if self.origin.actor().cell == *realm { Ok(()) } else { Err(invalid_provenance()) }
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
    fn a_position_needs_both_identifiers_and_an_epoch_but_allows_version_zero() {
        let position = |epoch, source, incarnation| AuthorityPosition::from_coordinates(epoch, source, incarnation, 0);
        let mut source = [0; 32];
        let mut incarnation = [0; 16];
        source[31] = 1;
        incarnation[15] = 1;
        assert!(position(0, source, incarnation).is_err());
        assert!(position(1, [0; 32], incarnation).is_err());
        assert!(position(1, source, [0; 16]).is_err());
        let held = position(1, source, incarnation).unwrap();
        assert_eq!((held.epoch(), held.source(), held.incarnation(), held.version()), (1, &source, &incarnation, 0));
    }

    #[test]
    fn a_position_distinguishes_every_coordinate() {
        let sample = |epoch, source, incarnation, version| {
            AuthorityPosition::from_coordinates(epoch, [source; 32], [incarnation; 16], version).unwrap()
        };
        let position = sample(1, 2, 3, 4);
        assert_eq!(position, sample(1, 2, 3, 4));
        assert_ne!(position, sample(5, 2, 3, 4));
        assert_ne!(position, sample(1, 5, 3, 4));
        assert_ne!(position, sample(1, 2, 5, 4));
        assert_ne!(position, sample(1, 2, 3, 5));
    }

    #[test]
    fn every_origin_needs_its_identifier_and_opens_only_in_its_actors_cell() {
        let cell = CellName::try_from("here".to_owned()).unwrap();
        let other = CellName::try_from("there".to_owned()).unwrap();
        let actor = ActorKey { cell: cell.clone(), digest: [9; 32] };
        let position = AuthorityPosition::from_coordinates(1, [1; 32], [2; 16], 0).unwrap();
        let open = |version, origin| PermitProvenance::from_recorded_structure(version, position, origin);
        let origins: [fn(ActorKey, Coordinate) -> PermitOrigin; 3] = [
            |actor, grant| PermitOrigin::Configured { actor, grant },
            |actor, member| PermitOrigin::Capability { actor, member },
            |actor, rule| PermitOrigin::Development { actor, rule },
        ];
        for origin in origins {
            assert!(open(1, origin(actor.clone(), [0; 32])).is_err());
            assert!(open(2, origin(actor.clone(), [1; 32])).is_err());
            let opened = open(1, origin(actor.clone(), [1; 32])).unwrap();
            assert_eq!(opened.origin().actor(), &actor);
            assert!(opened.require_realm(&cell).is_ok());
            assert!(opened.require_realm(&other).is_err());
        }
    }
}
