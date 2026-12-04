use std::{error::Error, fmt};

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct AssertionId([u8; 32]);

impl AssertionId {
    pub const WIDTH: usize = 32;

    pub fn from_bytes(bytes: [u8; Self::WIDTH]) -> Self {
        Self(bytes)
    }

    pub fn to_bytes(self) -> [u8; Self::WIDTH] {
        self.0
    }

    pub fn from_mint_block(namespace: [u8; 16], encrypted_counter: [u8; 16]) -> Self {
        let mut bytes = [0; Self::WIDTH];
        bytes[..16].copy_from_slice(&namespace);
        bytes[16..].copy_from_slice(&encrypted_counter);
        Self(bytes)
    }
}

/// A Root search projection uses its physical key only for custody and
/// erasure. Overlay and rank identities use the borrowed logical address.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RootFamilyDerivativeId<'a> {
    pub family: [u8; 16],
    pub member: AssertionId,
    pub address: &'a [u8],
}

impl<'a> RootFamilyDerivativeId<'a> {
    pub const PREFIX: &'static [u8] = b"BJFR2";
    pub const MAX_KEY_BYTES: usize = 512;

    pub fn parse(key: &'a [u8]) -> Result<Option<Self>, AssertionWireError> {
        let Some(rest) = key.strip_prefix(Self::PREFIX) else { return Ok(None); };
        let (family, rest) = rest.split_first_chunk::<16>().ok_or(AssertionWireError)?;
        let (member, address) = rest.split_first_chunk::<32>().ok_or(AssertionWireError)?;
        // Preserve the admission ceiling of the previously charged physical selector.
        if 6 + 32 + 1 + 64 + 1 + 2 * address.len() > Self::MAX_KEY_BYTES
            || *family == [0; 16] || *member == [0; 32]
            || rtdb_types::RootRowCarrier::parse(address).is_none()
        {
            return Err(AssertionWireError);
        }
        Ok(Some(Self { family: *family, member: AssertionId::from_bytes(*member), address }))
    }
}

/// The destination slot fixed by the reviewed landing before RTDB assigns
/// the publication position.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RootLandingTarget {
    pub receipt: [u8; 32],
    pub review_slot: u64,
    pub address_extent: [u8; 32],
    pub disclosure: [u8; 32],
}

impl RootLandingTarget {
    pub const WIDTH: usize = 104;

    pub fn from_bytes(bytes: [u8; Self::WIDTH]) -> Result<Self, AssertionWireError> {
        let target = Self {
            receipt: field(&bytes, 0),
            review_slot: u64::from_be_bytes(field(&bytes, 32)),
            address_extent: field(&bytes, 40),
            disclosure: field(&bytes, 72),
        };
        if [target.receipt, target.address_extent, target.disclosure].contains(&[0; 32]) {
            return Err(AssertionWireError);
        }
        Ok(target)
    }

    pub fn to_bytes(self) -> [u8; Self::WIDTH] {
        let mut bytes = [0; Self::WIDTH];
        bytes[..32].copy_from_slice(&self.receipt);
        bytes[32..40].copy_from_slice(&self.review_slot.to_be_bytes());
        bytes[40..72].copy_from_slice(&self.address_extent);
        bytes[72..].copy_from_slice(&self.disclosure);
        bytes
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AssertionWireError;

impl fmt::Display for AssertionWireError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("invalid assertion wire value")
    }
}

impl Error for AssertionWireError {}

fn field<const N: usize>(bytes: &[u8], at: usize) -> [u8; N] {
    let mut result = [0; N];
    result.copy_from_slice(&bytes[at..at + N]);
    result
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn root_family_derivative_keeps_logical_and_physical_coordinates_distinct() {
        let mut address = rtdb_types::RootRowCarrier::table_prefix(&[1; 16]).to_vec();
        address.extend_from_slice(&[0, 255, 0, 255]);
        address.extend_from_slice(&[2; 64]);
        address.extend_from_slice(&[0, 1]);
        let key = [RootFamilyDerivativeId::PREFIX, &[1; 16], &[0xab; 32], &address].concat();
        let id = RootFamilyDerivativeId::parse(&key).unwrap().unwrap();
        assert_eq!(id.family, [1; 16]);
        assert_eq!(id.member.to_bytes(), [0xab; 32]);
        assert_eq!(id.address, address.as_slice());
        assert_eq!(RootFamilyDerivativeId::parse(id.address).unwrap(), None);
        assert!(RootFamilyDerivativeId::parse(&key[..key.len() - 1]).is_err());
        assert_eq!(RootFamilyDerivativeId::parse(b"bjrl1/old").unwrap(), None);
    }
}
