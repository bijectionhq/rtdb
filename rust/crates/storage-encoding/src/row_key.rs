//! A composite primary key orders the first component before its opaque suffix.

#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod key;
#[allow(dead_code, reason = "Verus-verified module; row_key pre-sizes the buffer directly.")]
#[path = "row_key_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod row_key_step;

pub use key::{row_key_into, split_key};
#[cfg(verus_keep_ghost)]
pub use key::{is_at, one_row, row_key_spec};

#[allow(clippy::indexing_slicing, reason = "The range index stays below the length of the slice.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod range;

pub use range::{row_prefix_range, row_prefixes};
#[cfg(verus_keep_ghost)]
pub use range::holds;

/// Concatenating the ordered leading component with its suffix preserves tuple order.
pub fn row_key(prefix: &[u8], id: &[u8]) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(prefix.len().saturating_add(id.len()).saturating_add(2));
    row_key_into(prefix, id, &mut bytes);
    bytes
}

/// Use a storage key for one lookup without retaining its bytes.
pub fn with_row_key<R>(prefix: &[u8], id: &[u8], lookup: impl FnOnce(&[u8]) -> R) -> R {
    crate::scratch::with_bytes(|key| {
        row_key_into(prefix, id, key);
        lookup(key)
    })
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use super::*;

    #[test]
    fn nested_lookups_preserve_the_outer_storage_key() {
        with_row_key(b"p\0m", b"id", |outer| {
            with_row_key(b"q", b"", |inner| assert_eq!(inner, row_key(b"q", b"")));
            assert_eq!(outer, row_key(b"p\0m", b"id"));
        });
        with_row_key(b"", b"x", |key| assert_eq!(key, &[0, 1, b'x']));
    }

    #[test]
    fn ranges_of_whole_prefixes_select_those_prefixes_and_any_other_range_selects_none() {
        let range = |prefix: &[u8]| row_prefix_range(prefix).unwrap();
        assert_eq!(row_prefixes(&[range(b"a"), range(b"b")]), Some(BTreeSet::from([b"a".to_vec(), b"b".to_vec()])));
        assert_eq!(row_prefixes(&[]), None, "no range names no prefix");
        assert_eq!(row_prefixes(&[(row_key(b"a", b"x"), None)]), None, "a range that starts inside a prefix is a key range");
        assert_eq!(row_prefixes(&[(row_key(b"a", &[]), None)]), None, "a complete range ends at the encoded prefix’s successor");
        assert_eq!(row_prefixes(&[range(b"a"), (Vec::new(), None)]), None, "one key range among prefixes selects keys");
    }

    #[test]
    fn repeated_ranges_keep_one_member_and_a_partial_range_refuses_every_order() {
        let last = vec![0xff; 65535];
        let mut ranges = [b"a\0".as_slice(), &last, b"", b"a", b"a\0", &last].map(|name| row_prefix_range(name).unwrap());
        let names = BTreeSet::from([Vec::new(), b"a".to_vec(), b"a\0".to_vec(), last]);
        assert_eq!(row_prefixes(&ranges).as_ref(), Some(&names));
        ranges.reverse();
        assert_eq!(row_prefixes(&ranges).as_ref(), Some(&names));
        ranges[0].1 = Some(Vec::new());
        for _ in 0..ranges.len() {
            assert_eq!(row_prefixes(&ranges), None);
            ranges.rotate_left(1);
        }
    }

    #[test]
    fn tuple_order_compares_component_bytes_before_length_and_escapes_zeros() {
        assert!(row_key(b"aa", b"z") < row_key(b"b", b"a"));
        assert!(row_key(b"a", b"\xff") < row_key(b"a\0", b""));
        assert!(split_key(b"a\0\x02").is_none());
    }

    #[test]
    fn a_row_key_splits_back_into_its_prefix_and_id() {
        let key = row_key(b"acct\0eu", b"id");
        assert_eq!(split_key(&key), Some((b"acct\0eu".to_vec(), b"id".as_slice())));
        assert_eq!(split_key(&[0, 9, 1]), None);
    }
}
