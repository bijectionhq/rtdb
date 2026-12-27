//! Scalar fields and discriminants of the maintained ranked answer format.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (if value { 1u8 } else { 0u8 })))]
pub(super) fn bool_tag(value: bool) -> u8 { if value { 1 } else { 0 } }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (if present { 1u8 } else { 0u8 })))]
pub(super) fn option_tag(present: bool) -> u8 { bool_tag(present) }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (if committed { 1u8 } else { 2u8 })))]
pub(super) fn origin_tag(committed: bool) -> u8 { if committed { 1 } else { 2 } }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (if published { 1u8 } else { 0u8 })))]
pub(super) fn mode_tag(published: bool) -> u8 { bool_tag(published) }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out as int == ordinal as int))]
pub(super) fn ordinal_word(ordinal: usize) -> u64 { ordinal as u64 }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == ((value as u128) >> 64u128) as u64))]
pub(super) fn high_word(value: i128) -> u64 { ((value as u128) >> 64) as u64 }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == value as u64))]
pub(super) fn low_word(value: i128) -> u64 { value as u64 }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (index < length)))]
pub(super) fn has_item(index: usize, length: usize) -> bool { index < length }

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires index < usize::MAX,
    ensures out == index + 1,
))]
pub(super) fn after_item(index: usize) -> usize { index + 1 }

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Shape {
    Spatial,
    Vector,
    Text,
    Fused,
    JoinedLeft,
    Joined,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out == 1) <==> (shape is Spatial),
    (out == 2) <==> (shape is Vector),
    (out == 3) <==> (shape is Text),
    (out == 4) <==> (shape is Fused),
    (out == 5) <==> (shape is JoinedLeft),
    (out == 6) <==> (shape is Joined),
))]
pub(super) fn snapshot_tag(shape: Shape) -> u8 {
    match shape {
        Shape::Spatial => 1,
        Shape::Vector => 2,
        Shape::Text => 3,
        Shape::Fused => 4,
        Shape::JoinedLeft => 5,
        Shape::Joined => 6,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn signed_statistics_keep_both_words() {
        for value in [i128::MIN, -1, 0, 1, (1i128 << 64) + 3, i128::MAX] {
            let bytes = [high_word(value).to_be_bytes(), low_word(value).to_be_bytes()].concat();
            assert_eq!(bytes, value.to_be_bytes());
        }
    }

    #[test]
    fn every_snapshot_has_its_own_tag() {
        use Shape::*;
        assert_eq!([Spatial, Vector, Text, Fused, JoinedLeft, Joined].map(snapshot_tag), [1, 2, 3, 4, 5, 6]);
        assert_eq!([false, true].map(origin_tag), [2, 1]);
        assert_eq!([false, true].map(mode_tag), [0, 1]);
        assert_eq!([false, true].map(option_tag), [0, 1]);
        assert!(has_item(usize::MAX - 1, usize::MAX));
        assert!(!has_item(after_item(usize::MAX - 1), usize::MAX));
    }
}
