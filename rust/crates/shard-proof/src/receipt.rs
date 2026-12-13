//! The placed opening of a cross-owner receipt.

use prost::Message;
use rtdb_history::certificate::Invalid;
use rtdb_value::error::Result;

/// The tenant-free opening of a coordinator's committed Xact.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct XactOpening {
    pub version: u64,
    pub coordinator: u32,
    pub participants: Vec<u32>,
}

impl XactOpening {
    pub fn valid(&self) -> bool {
        self.version > 0 && self.participants.binary_search(&self.coordinator).is_ok()
            && self.participants.windows(2).all(|pair| pair[0] < pair[1])
    }
}

// This remains the payload of Applied tag 14.
#[derive(Message)]
struct WireXactOpening {
    #[prost(uint64, tag = "1")]
    version: u64,
    #[prost(uint32, tag = "2")]
    coordinator: u32,
    #[prost(uint32, repeated, tag = "3")]
    participants: Vec<u32>,
}

impl XactOpening {
    /// Length of the retained opening at the start of a receipt envelope.
    pub fn retained_len(bytes: &[u8]) -> Result<usize> {
        let header = bytes.first_chunk::<16>().ok_or_else(|| Invalid::Ack.anomaly())?;
        let count = u32::from_be_bytes(header[12..].try_into().expect("four count bytes"));
        usize::try_from(count).ok().and_then(|count| count.checked_mul(4))
            .and_then(|length| length.checked_add(header.len()))
            .filter(|&length| length <= bytes.len())
            .ok_or_else(|| Invalid::Ack.anomaly())
    }

    pub fn from_retained(bytes: &[u8], basis: u64) -> Result<Self> {
        let invalid = || Invalid::Ack.anomaly();
        if Self::retained_len(bytes)? != bytes.len() {
            return Err(invalid());
        }
        let (version, bytes) = bytes.split_first_chunk().ok_or_else(invalid)?;
        let (coordinator, bytes) = bytes.split_first_chunk().ok_or_else(invalid)?;
        let (_, participants) = bytes.split_first_chunk::<4>().ok_or_else(invalid)?;
        let opening = Self {
            version: u64::from_be_bytes(*version),
            coordinator: u32::from_be_bytes(*coordinator),
            participants: participants.as_chunks::<4>().0.iter().map(|id| u32::from_be_bytes(*id)).collect(),
        };
        if opening.version != basis || !opening.valid() {
            return Err(invalid());
        }
        Ok(opening)
    }

    pub fn retained_bytes(&self, basis: u64) -> Result<Vec<u8>> {
        let invalid = || Invalid::Ack.anomaly();
        if self.version != basis || !self.valid() {
            return Err(invalid());
        }
        let count = u32::try_from(self.participants.len()).map_err(|_| invalid())?;
        let mut bytes = self.version.to_be_bytes().to_vec();
        bytes.extend(self.coordinator.to_be_bytes());
        bytes.extend(count.to_be_bytes());
        for participant in &self.participants {
            bytes.extend(participant.to_be_bytes());
        }
        Ok(bytes)
    }

    pub(crate) fn from_wire(bytes: &[u8]) -> Result<Self> {
        let wire = WireXactOpening::decode(bytes).map_err(|_| Invalid::Ack.anomaly())?;
        let opening = Self { version: wire.version, coordinator: wire.coordinator, participants: wire.participants };
        if !opening.valid() {
            return Err(Invalid::Ack.anomaly());
        }
        Ok(opening)
    }

    pub fn wire_bytes(&self) -> Vec<u8> {
        WireXactOpening {
            version: self.version, coordinator: self.coordinator, participants: self.participants.clone(),
        }.encode_to_vec()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exact_applied_extension_keeps_the_old_message_payload() {
        let opening = XactOpening { version: 9, coordinator: 2, participants: vec![0, 1, 2] };
        let retained = [0, 0, 0, 0, 0, 0, 0, 9, 0, 0, 0, 2, 0, 0, 0, 3, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0, 2];
        let wire = [8, 9, 16, 2, 26, 3, 0, 1, 2];
        assert_eq!(opening.retained_bytes(9).unwrap(), retained);
        assert_eq!(opening.wire_bytes(), wire);
        let applied = rtdb_adapter_api::data::v1::Applied {
            extension: Some(opening.wire_bytes().into()), ..Default::default()
        };
        assert_eq!(applied.encode_to_vec(), [0x72, 9, 8, 9, 16, 2, 26, 3, 0, 1, 2]);
        assert_eq!(XactOpening::from_retained(&retained, 9).unwrap(), opening);
        assert_eq!(XactOpening::from_wire(&wire).unwrap(), opening);
        assert!(XactOpening::from_retained(&retained, 8).is_err());
        assert!(XactOpening::from_retained(&retained[..retained.len()-1], 9).is_err());
    }
}
