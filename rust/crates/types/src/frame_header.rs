//! Public metadata authenticated by the log writer's batch seal.

use sha2::{Digest as _, Sha256};
use uuid::Uuid;

use rtdb_value::{error::{Anomaly, Result}, lineage::ForkFilter};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ForkBirthCut {
    pub child: Uuid,
    pub parent: Uuid,
    pub position: u64,
    pub time_micros: Option<i64>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ForkBirth {
    pub cut: ForkBirthCut,
    pub filter_digest: Option<[u8; 32]>,
}

pub struct ForkBirthRecord<'a> {
    pub cut: ForkBirthCut,
    pub filter: Option<&'a ForkFilter>,
}

pub struct ForkFilterOpening {
    pub filter: ForkFilter,
    pub salt: [u8; 32],
}

impl ForkFilterOpening {
    pub fn verifies(&self, birth: &ForkBirth) -> Result<bool> {
        Ok(birth.filter_digest == Some(fork_filter_digest(&self.salt, &self.filter)?))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FrameKind {
    Control,
    Batch,
    Pending,
    Terminal(u64),
}

/// The recorded time is write metadata. The digest is hiding, and the header carries
/// no subject or user identifier. Fork metadata identifies databases and the parent cut.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FrameHeader {
    pub recorded_micros: i64,
    pub kind: FrameKind,
    pub digest: [u8; 32],
    pub birth: Option<ForkBirth>,
}

impl FrameHeader {
    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut bytes = vec![2];
        bytes.extend(self.recorded_micros.to_be_bytes());
        bytes.extend(self.digest);
        match self.kind {
            FrameKind::Control => bytes.push(0),
            FrameKind::Batch => bytes.push(1),
            FrameKind::Pending => bytes.push(2),
            FrameKind::Terminal(original) => {
                bytes.push(3);
                bytes.extend(original.to_be_bytes());
            }
        }
        let Some(birth) = &self.birth else { return Ok(bytes); };
        bytes.extend(birth.cut.child.as_bytes());
        bytes.extend(birth.cut.parent.as_bytes());
        bytes.extend(birth.cut.position.to_be_bytes());
        match birth.cut.time_micros {
            None => bytes.push(0),
            Some(time) => {
                bytes.push(1);
                bytes.extend(time.to_be_bytes());
            }
        }
        if let Some(digest) = birth.filter_digest { bytes.extend(digest); }
        Ok(bytes)
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let bytes = bytes.strip_prefix(&[2]).ok_or_else(malformed)?;
        let (time, bytes) = bytes.split_first_chunk::<8>().ok_or_else(malformed)?;
        let (digest, bytes) = bytes.split_first_chunk::<32>().ok_or_else(malformed)?;
        let (kind, bytes) = match bytes.split_first() {
            Some((0, bytes)) => (FrameKind::Control, bytes),
            Some((1, bytes)) => (FrameKind::Batch, bytes),
            Some((2, bytes)) => (FrameKind::Pending, bytes),
            Some((3, bytes)) => {
                let (original, rest) = bytes.split_first_chunk::<8>().ok_or_else(malformed)?;
                (FrameKind::Terminal(u64::from_be_bytes(*original)), rest)
            }
            _ => return Err(malformed()),
        };
        let birth = if bytes.is_empty() {
            None
        } else {
            let (child, bytes) = bytes.split_first_chunk::<16>().ok_or_else(malformed)?;
            let (parent, bytes) = bytes.split_first_chunk::<16>().ok_or_else(malformed)?;
            let (position, bytes) = bytes.split_first_chunk::<8>().ok_or_else(malformed)?;
            let (time_micros, digest) = match bytes.split_first() {
                Some((0, digest)) => (None, digest),
                Some((1, bytes)) => {
                    let (time, digest) = bytes.split_first_chunk::<8>().ok_or_else(malformed)?;
                    (Some(i64::from_be_bytes(*time)), digest)
                }
                _ => return Err(malformed()),
            };
            Some(ForkBirth {
                cut: ForkBirthCut {
                    child: Uuid::from_bytes(*child), parent: Uuid::from_bytes(*parent),
                    position: u64::from_be_bytes(*position), time_micros,
                },
                filter_digest: if digest.is_empty() { None } else { Some(digest.try_into().map_err(|_| malformed())?) },
            })
        };
        Ok(Self { recorded_micros: i64::from_be_bytes(*time), kind, digest: *digest, birth })
    }

    pub fn commitment(&self, record_leaf: &[u8; 32]) -> Result<[u8; 32]> {
        let header_leaf = hash(b"logkeeper/plain-header/v1\0", &[&self.encode()?]);
        Ok(hash(b"rtdb/plain-commit/v1\0", &[&header_leaf, record_leaf]))
    }
}

/// An opening that can be held after the record's salt and plaintext are erased.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FrameOpening {
    pub header: FrameHeader,
    pub record_leaf: [u8; 32],
}

impl FrameOpening {
    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut bytes = self.record_leaf.to_vec();
        bytes.extend(self.header.encode()?);
        Ok(bytes)
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let (record_leaf, header) = bytes.split_first_chunk::<32>().ok_or_else(malformed)?;
        Ok(Self { header: FrameHeader::decode(header)?, record_leaf: *record_leaf })
    }

    pub fn commitment(&self) -> Result<[u8; 32]> {
        self.header.commitment(&self.record_leaf)
    }
}

pub fn record_leaf(salt: &[u8; 32], plaintext: &[u8]) -> [u8; 32] {
    hash(b"logkeeper/plain-record/v1\0", &[salt, plaintext])
}

pub fn hiding_digest(salt: &[u8; 32], plaintext: &[u8]) -> [u8; 32] {
    hash(b"rtdb/frame-digest/v1\0", &[salt, plaintext])
}

pub fn fork_filter_digest(salt: &[u8; 32], filter: &ForkFilter) -> Result<[u8; 32]> {
    Ok(hash(b"rtdb/fork-filter/v1\0", &[salt, &filter.split_bytes()?]))
}

fn hash(domain: &[u8], parts: &[&[u8]]) -> [u8; 32] {
    let mut hash = Sha256::new_with_prefix(domain);
    for part in parts { hash.update(part); }
    hash.finalize().into()
}

fn malformed() -> Anomaly {
    Anomaly::fault("rtdb.adapter/frame-header", "Invalid committed frame header")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn public_header_contains_only_time_and_a_hiding_digest_for_a_data_frame() {
        let plaintext = b"subject=patient-123;value=yes";
        let first = FrameHeader { recorded_micros: -17, kind: FrameKind::Batch, digest: hiding_digest(&[1; 32], plaintext), birth: None };
        let second = FrameHeader { digest: hiding_digest(&[2; 32], plaintext), ..first.clone() };
        let bytes = first.encode().unwrap();
        assert_eq!(bytes.len(), 1 + 8 + 32 + 1);
        assert!(!bytes.windows(b"patient-123".len()).any(|part| part == b"patient-123"));
        assert_ne!(first.digest, second.digest);
        assert_eq!(FrameHeader::decode(&bytes).unwrap(), first);
    }

    #[test]
    fn fork_header_binds_child_filter_digest_and_parent_cut() {
        let birth = ForkBirth {
            cut: ForkBirthCut { child: Uuid::from_u128(2), parent: Uuid::from_u128(1), position: 19, time_micros: Some(-7) },
            filter_digest: Some([5; 32]),
        };
        let header = FrameHeader { recorded_micros: 21, kind: FrameKind::Control, digest: [3; 32], birth: Some(birth) };
        let leaf = [4; 32];
        let commit = header.commitment(&leaf).unwrap();
        let bytes = header.encode().unwrap();
        assert_eq!(FrameHeader::decode(&bytes).unwrap().commitment(&leaf).unwrap(), commit);
        let mut edited = header.clone();
        edited.birth.as_mut().unwrap().cut.position += 1;
        assert_ne!(edited.commitment(&leaf).unwrap(), commit);
    }

    #[test]
    fn a_version_one_birth_header_with_a_clear_filter_is_refused() {
        let mut bytes = vec![1];
        bytes.extend(21_i64.to_be_bytes());
        bytes.extend([3; 32]);
        bytes.push(0);
        bytes.extend(Uuid::from_u128(2).as_bytes());
        bytes.extend(Uuid::from_u128(1).as_bytes());
        bytes.extend(19_u64.to_be_bytes());
        bytes.push(0);
        bytes.extend(ForkFilter::Prefix(b"orders/".to_vec()).split_bytes().unwrap());
        assert_eq!(FrameHeader::decode(&bytes).unwrap_err().code, "rtdb.adapter/frame-header");
    }
}
