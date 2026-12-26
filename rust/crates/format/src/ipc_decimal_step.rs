//! Decimal schema admission before the Arrow metadata is converted or patched.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Roots have depth zero. A leaf at the limit is legal, a child of that leaf is not.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> depth < 64,
    out matches Some(child) ==> child == depth + 1 && child <= 64,
))]
pub(super) fn child_depth(depth: usize) -> Option<usize> {
    if depth < 64 { Some(depth + 1) } else { None }
}

/// Inspect the full signed FlatBuffer field before narrowing it to the native width.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (width == 32 || width == 64 || width == 128 || width == 256),
    out ==> (width as u16) as int == width,
))]
pub(super) fn supported_width(width: i32) -> bool {
    matches!(width, 32 | 64 | 128 | 256)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (key@ == precision@ || key@ == scale@)))]
pub(super) fn reserved_key(key: &str, precision: &str, scale: &str) -> bool {
    key == precision || key == scale
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn nesting_and_width_are_checked_before_narrowing() {
        assert_eq!(child_depth(63), Some(64));
        assert_eq!(child_depth(64), None);
        assert_eq!(child_depth(usize::MAX), None);
        for width in [32, 64, 128, 256] {
            assert!(supported_width(width));
            assert!(!supported_width(width + 65_536));
            assert!(!supported_width(width - 65_536));
        }
    }

    #[test]
    fn only_exact_annotation_names_are_reserved() {
        assert!(reserved_key("p", "p", "s"));
        assert!(reserved_key("s", "p", "s"));
        assert!(!reserved_key("s.ext", "p", "s"));
        assert!(!reserved_key("P", "p", "s"));
    }
}
