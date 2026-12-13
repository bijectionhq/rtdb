use rtdb_history::mark_fold::FoldLeaf;

const OWNER_SEGMENT_BYTES: usize = 68;

/// One entry of the owner segment index (R79 §3.2, S1): from log position `base_lsn` of `shard`'s database under `epoch`,
/// its frames lie in `segment`, whose genesis digests to `genesis_digest`. The index is ordered by `(shard, epoch,
/// base_lsn)`; an entry at a base at or below an earlier one's supersedes it (S2).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
pub struct SegmentEntry {
    pub shard: u32,
    pub epoch: u64,
    pub base_lsn: u64,
    pub segment: [u8; 16],
    pub genesis_digest: [u8; 32],
}

impl SegmentEntry {
    /// The index order.
    pub fn key(&self) -> (u32, u64, u64) { (self.shard, self.epoch, self.base_lsn) }

    pub fn bytes(&self) -> [u8; OWNER_SEGMENT_BYTES] {
        let mut bytes = [0; OWNER_SEGMENT_BYTES];
        bytes[..4].copy_from_slice(&self.shard.to_be_bytes());
        bytes[4..12].copy_from_slice(&self.epoch.to_be_bytes());
        bytes[12..20].copy_from_slice(&self.base_lsn.to_be_bytes());
        bytes[20..36].copy_from_slice(&self.segment);
        bytes[36..].copy_from_slice(&self.genesis_digest);
        bytes
    }

    pub fn from_bytes(bytes: &[u8; OWNER_SEGMENT_BYTES]) -> Self {
        Self {
            shard: u32::from_be_bytes(bytes[..4].try_into().expect("segment shard width")),
            epoch: u64::from_be_bytes(bytes[4..12].try_into().expect("segment epoch width")),
            base_lsn: u64::from_be_bytes(bytes[12..20].try_into().expect("segment base width")),
            segment: bytes[20..36].try_into().expect("segment identity width"),
            genesis_digest: bytes[36..].try_into().expect("segment genesis width"),
        }
    }
}

impl FoldLeaf for SegmentEntry {
    const DOMAIN: &'static [u8] = b"rtdb/mark-fold/segment/v1\0";

    fn encode(&self) -> Vec<u8> { self.bytes().to_vec() }

    fn decode(bytes: &[u8]) -> Option<Self> {
        Some(Self::from_bytes(bytes.try_into().ok()?))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_segment_leaf_keeps_its_order_key_bytes_and_hash() {
        let entry = SegmentEntry { shard: 2, epoch: 3, base_lsn: 1, segment: [5; 16], genesis_digest: [6; 32] };
        let bytes = [
            &[0, 0, 0, 2][..],
            &[0, 0, 0, 0, 0, 0, 0, 3],
            &[0, 0, 0, 0, 0, 0, 0, 1],
            &[5; 16],
            &[6; 32],
        ].concat();
        assert_eq!(entry.key(), (2, 3, 1));
        assert_eq!(entry.encode(), bytes);
        assert_eq!(SegmentEntry::decode(&bytes), Some(entry));
        assert_eq!(SegmentEntry::decode(&bytes[..bytes.len() - 1]), None);
        let mut trailing = bytes;
        trailing.push(0);
        assert_eq!(SegmentEntry::decode(&trailing), None);
        assert_eq!(entry.leaf(), [
            0x30, 0x30, 0xae, 0xf2, 0x30, 0x90, 0x98, 0x38, 0xfb, 0xd8, 0x9e, 0xb0, 0x38, 0xd6, 0x84, 0x80,
            0x91, 0xdd, 0x41, 0x91, 0xae, 0x9f, 0x12, 0x45, 0xae, 0xc8, 0x0d, 0x6f, 0xe9, 0x1a, 0x44, 0xb7,
        ]);
    }
}
