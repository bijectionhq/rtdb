#![forbid(unsafe_code)]

//! The salted mark of a label in a zone map.
//!
//! The pages of a data file and the sections of an index mark the labels that they hold by this one rule, so one mask of a
//! reader's scope prunes both. The salt goes when its owner is erased, and no label is readable from its mark.

use sha2::{Digest, Sha256};

use crate::tag_marks::{Tag, joined, tag_mark};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod zone_label_w41_step;

/// The tag that stands for `label` under `salt`.
pub fn label_tag(salt: &[u8; 32], label: &[u8]) -> Tag {
    let mut hash = Sha256::new_with_prefix(b"rtdb/zone-map-label/v1\0");
    hash.update(salt);
    hash.update(zone_label_w41_step::hashed_length(label.len()).to_be_bytes());
    hash.update(label);
    hash.finalize().into()
}

/// The mark of `label` under `salt`: one bit of 64.
pub fn label_bit(salt: &[u8; 32], label: &[u8]) -> u64 { tag_mark(&label_tag(salt, label)) }

/// The marks of all `labels` under `salt`.
pub fn label_mask<I, B>(salt: &[u8; 32], labels: I) -> u64
where
    I: IntoIterator<Item = B>,
    B: AsRef<[u8]>,
{
    labels.into_iter().fold(0, |marks, label| joined(marks, label_bit(salt, label.as_ref())))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn repeated_labels_keep_the_same_single_bit() {
        let salt = [0x93; 32];
        let bit = label_bit(&salt, b"warehouse");
        assert_eq!(bit.count_ones(), 1);
        assert_eq!(label_mask(&salt, [b"warehouse", b"warehouse"]), bit);
    }
}
