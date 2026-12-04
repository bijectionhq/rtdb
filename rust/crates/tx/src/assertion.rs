use std::num::NonZeroU64;

use rtdb_format::{AssertionId, AssertionWireError, RootLandingTarget};

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct PlacedId {
    pub route: [u8; 32],
    pub assertion: AssertionId,
}

impl PlacedId {
    pub const WIDTH: usize = 64;

    pub fn from_bytes(bytes: [u8; Self::WIDTH]) -> Self {
        Self {
            route: field(&bytes, 0),
            assertion: AssertionId::from_bytes(field(&bytes, 32)),
        }
    }

    pub fn to_bytes(self) -> [u8; Self::WIDTH] {
        let mut bytes = [0; Self::WIDTH];
        bytes[..32].copy_from_slice(&self.route);
        bytes[32..].copy_from_slice(&self.assertion.to_bytes());
        bytes
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Position {
    pub line_generation: [u8; 16],
    pub publication: u64,
    pub ordinal: NonZeroU64,
}

impl Position {
    pub const WIDTH: usize = 32;

    pub fn from_bytes(bytes: [u8; Self::WIDTH]) -> Result<Self, AssertionWireError> {
        Ok(Self {
            line_generation: field(&bytes, 0),
            publication: u64::from_be_bytes(field(&bytes, 16)),
            ordinal: NonZeroU64::new(u64::from_be_bytes(field(&bytes, 24)))
                .ok_or(AssertionWireError)?,
        })
    }

    pub fn to_bytes(self) -> [u8; Self::WIDTH] {
        let mut bytes = [0; Self::WIDTH];
        bytes[..16].copy_from_slice(&self.line_generation);
        bytes[16..24].copy_from_slice(&self.publication.to_be_bytes());
        bytes[24..].copy_from_slice(&self.ordinal.get().to_be_bytes());
        bytes
    }
}

pub const ASSERTION_FAMILY_FENCES: &str = "bj_fact_assertion_family_fences";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AssertionFamilyFenceMarker {
    pub selected: Position,
    pub winner: Position,
    pub order: uuid::Uuid,
    pub inventory: [u8; 32],
}

impl AssertionFamilyFenceMarker {
    pub const WIDTH: usize = 1 + 2 * Position::WIDTH + 16 + 32;

    pub fn family_id(text: &str) -> Result<[u8; 16], AssertionWireError> {
        let id = uuid::Uuid::parse_str(text).map_err(|_| AssertionWireError)?;
        if id.is_nil() || id.simple().to_string() != text {
            return Err(AssertionWireError);
        }
        Ok(*id.as_bytes())
    }

    pub fn decode(bytes: &[u8]) -> Result<Self, AssertionWireError> {
        let bytes: &[u8; Self::WIDTH] = bytes.try_into().map_err(|_| AssertionWireError)?;
        let order = uuid::Uuid::from_bytes(field(bytes, 1 + 2 * Position::WIDTH));
        let inventory = field(bytes, 1 + 2 * Position::WIDTH + 16);
        if bytes[0] != 2 || order.is_nil() || inventory == [0; 32] {
            return Err(AssertionWireError);
        }
        Ok(Self {
            selected: Position::from_bytes(field(bytes, 1))?,
            winner: Position::from_bytes(field(bytes, 1 + Position::WIDTH))?,
            order,
            inventory,
        })
    }

    pub fn to_bytes(self) -> [u8; Self::WIDTH] {
        let mut bytes = [0; Self::WIDTH];
        bytes[0] = 2;
        bytes[1..33].copy_from_slice(&self.selected.to_bytes());
        bytes[33..65].copy_from_slice(&self.winner.to_bytes());
        bytes[65..81].copy_from_slice(self.order.as_bytes());
        bytes[81..].copy_from_slice(&self.inventory);
        bytes
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PlacementBinding {
    pub assertion: AssertionId,
    pub stage: [u8; 16],
    pub capsule_digest: [u8; 32],
    pub position: Position,
    pub clock_commitment: [u8; 32],
    pub address_extent_commitment: [u8; 32],
    pub disclosure_scope: [u8; 32],
    pub membership_commitment: [u8; 32],
}

impl PlacementBinding {
    pub const WIDTH: usize = 241;

    pub fn from_bytes(bytes: [u8; Self::WIDTH]) -> Result<Self, AssertionWireError> {
        if bytes[0] != 1 {
            return Err(AssertionWireError);
        }
        Ok(Self {
            assertion: AssertionId::from_bytes(field(&bytes, 1)),
            stage: field(&bytes, 33),
            capsule_digest: field(&bytes, 49),
            position: Position::from_bytes(field(&bytes, 81))?,
            clock_commitment: field(&bytes, 113),
            address_extent_commitment: field(&bytes, 145),
            disclosure_scope: field(&bytes, 177),
            membership_commitment: field(&bytes, 209),
        })
    }

    pub fn to_bytes(self) -> [u8; Self::WIDTH] {
        let mut bytes = [0; Self::WIDTH];
        bytes[0] = 1;
        bytes[1..33].copy_from_slice(&self.assertion.to_bytes());
        bytes[33..49].copy_from_slice(&self.stage);
        bytes[49..81].copy_from_slice(&self.capsule_digest);
        bytes[81..113].copy_from_slice(&self.position.to_bytes());
        bytes[113..145].copy_from_slice(&self.clock_commitment);
        bytes[145..177].copy_from_slice(&self.address_extent_commitment);
        bytes[177..209].copy_from_slice(&self.disclosure_scope);
        bytes[209..].copy_from_slice(&self.membership_commitment);
        bytes
    }
}

/// The original ordered Root occurrence and the exact frames its landing
/// receipt accepted. The installed release owner authenticates the order.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RootLandingBinding {
    pub position: Position,
    pub assertion: AssertionId,
    pub stage: [u8; 16],
    pub target: RootLandingTarget,
    pub payload_digest: [u8; 32],
    pub link_digest: [u8; 32],
}

impl RootLandingBinding {
    pub const WIDTH: usize = 248;

    pub fn from_bytes(bytes: [u8; Self::WIDTH]) -> Result<Self, AssertionWireError> {
        let binding = Self {
            position: Position::from_bytes(field(&bytes, 0))?,
            assertion: AssertionId::from_bytes(field(&bytes, 32)),
            stage: field(&bytes, 64),
            target: RootLandingTarget::from_bytes(field(&bytes, 80))?,
            payload_digest: field(&bytes, 184),
            link_digest: field(&bytes, 216),
        };
        if binding.position.line_generation == [0; 16] || binding.stage == [0; 16]
            || [binding.payload_digest, binding.link_digest].contains(&[0; 32])
        {
            return Err(AssertionWireError);
        }
        Ok(binding)
    }

    pub fn to_bytes(self) -> [u8; Self::WIDTH] {
        let mut bytes = [0; Self::WIDTH];
        bytes[..32].copy_from_slice(&self.position.to_bytes());
        bytes[32..64].copy_from_slice(&self.assertion.to_bytes());
        bytes[64..80].copy_from_slice(&self.stage);
        bytes[80..184].copy_from_slice(&self.target.to_bytes());
        bytes[184..216].copy_from_slice(&self.payload_digest);
        bytes[216..].copy_from_slice(&self.link_digest);
        bytes
    }
}

fn field<const N: usize>(bytes: &[u8], at: usize) -> [u8; N] {
    let mut result = [0; N];
    result.copy_from_slice(&bytes[at..at + N]);
    result
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn placed_id_starts_with_the_route() {
        let assertion = AssertionId::from_mint_block([1; 16], [2; 16]);
        let placed = PlacedId { route: [3; 32], assertion };
        let bytes = placed.to_bytes();
        assert_eq!(&bytes[..32], &[3; 32]);
        assert_eq!(&bytes[32..48], &[1; 16]);
        assert_eq!(&bytes[48..], &[2; 16]);
        assert_eq!(PlacedId::from_bytes(bytes), placed);
    }
}
