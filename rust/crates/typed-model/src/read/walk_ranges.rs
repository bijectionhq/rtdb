#![allow(unexpected_cfgs)]

#[cfg(all(verus_keep_ghost, typed_area))]
use vstd::prelude::*;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_cursor_leaves_the_keys_behind_it() {
        let ranges = [range(b"a", b"c", false), range(b"c", b"", false)];
        let left = |cursor: &[u8], again| owed_ranges(&ranges, cursor, again).into_iter().map(|range| range.keys).collect::<Vec<_>>();
        assert_eq!(left(b"b", true), [(b"b".to_vec(), b"c".to_vec()), (b"c".to_vec(), Vec::new())]);
        assert_eq!(left(b"b", false), [(b"b\0".to_vec(), b"c".to_vec()), (b"c".to_vec(), Vec::new())]);
        assert_eq!(left(b"x", false), [(b"x\0".to_vec(), Vec::new())]);
        assert!(owed_ranges(&[range(b"", b"c", true)], b"", false).is_empty());
    }
}
