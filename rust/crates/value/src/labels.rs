use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct LabelScope {
    pub read: BTreeSet<Vec<u8>>,
    pub write: BTreeSet<Vec<u8>>,
}

impl LabelScope {
    pub fn main_read_database_id(&self, database_id: [u8; 16]) -> [u8; 16] {
        use sha2::{Digest, Sha256};
        let mut hash = Sha256::new();
        hash.update(b"rtdb.v1/main-merged-visibility");
        hash.update(&database_id);
        for label in &self.read {
            hash.update(&(label.len() as u64).to_be_bytes());
            hash.update(label);
        }
        hash.finalize()[..16].try_into().expect("SHA-256 contains 16 bytes")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn main_read_namespace_preserves_sorted_read_labels_and_ignores_write_labels() {
        let scope = LabelScope {
            read: BTreeSet::from([b"bc".to_vec(), b"a".to_vec()]),
            write: BTreeSet::from([b"write-only".to_vec()]),
        };
        let expected = [
            0xab, 0x61, 0x7c, 0x3a, 0x71, 0x77, 0x3f, 0x58,
            0xb8, 0x41, 0xbf, 0x21, 0x13, 0x62, 0xf4, 0x94,
        ];
        assert_eq!(scope.main_read_database_id([3; 16]), expected);
        assert_eq!(LabelScope { write: BTreeSet::new(), ..scope }.main_read_database_id([3; 16]), expected);
    }
}
