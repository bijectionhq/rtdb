use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};

use crate::value::Value;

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

/// The principal's read scope, placed unchanged from auth admission.
///
/// An unrestricted reader is explicit ([`ReaderScope::Unrestricted`]).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum ReaderScope {
    /// Unrestricted full-read scope: every winning row version is visible.
    #[default]
    Unrestricted,
    /// Label-scoped reader: a winning version of a governed table is visible iff its label is in `labels.read`.
    Scoped { labels: LabelScope },
}

impl ReaderScope {
    pub fn unrestricted() -> Self {
        Self::Unrestricted
    }

    pub fn scoped(labels: LabelScope) -> Self {
        Self::Scoped { labels }
    }

    pub fn is_scoped(&self) -> bool {
        matches!(self, Self::Scoped { .. })
    }

    pub fn labels(&self) -> Option<&LabelScope> {
        match self {
            Self::Unrestricted => None,
            Self::Scoped { labels } => Some(labels),
        }
    }

    pub fn admits_bytes(&self, label: Option<&[u8]>) -> bool {
        match self {
            Self::Unrestricted => true,
            Self::Scoped { labels } => label.is_some_and(|bytes| !bytes.is_empty() && labels.read.contains(bytes)),
        }
    }

    pub fn admits_value(&self, value: &Value) -> bool {
        match self {
            Self::Unrestricted => true,
            Self::Scoped { labels } => match value {
                Value::Binary(bytes) | Value::FixedSizeBinary(bytes) if !bytes.is_empty() => labels.read.contains(bytes),
                _ => false,
            },
        }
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

    #[test]
    fn only_a_nonempty_label_in_the_read_scope_is_visible() {
        let scope = ReaderScope::scoped(LabelScope {
            read: BTreeSet::from([vec![1]]),
            write: BTreeSet::new(),
        });
        assert!(scope.admits_value(&Value::Binary(vec![1])));
        assert!(scope.admits_value(&Value::FixedSizeBinary(vec![1])));
        assert!(!scope.admits_value(&Value::Binary(vec![2])));
        assert!(!scope.admits_value(&Value::Binary(vec![])));
        assert!(!scope.admits_value(&Value::Null));
        assert!(ReaderScope::unrestricted().admits_value(&Value::Null));
    }
}
