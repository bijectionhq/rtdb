//! Decimal schema admission before the Arrow metadata is converted or patched.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Roots have depth zero and the deepest field is at depth 64.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (depth <= 64)))]
pub(super) fn depth_allowed(depth: usize) -> bool { depth <= 64 }

/// Refuse descent beyond the deepest legal leaf.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> depth < 64,
    out matches Some(child) ==> child == depth + 1 && child <= 64,
))]
pub(super) fn child_depth(depth: usize) -> Option<usize> {
    let child = depth.checked_add(1)?;
    if depth_allowed(child) { Some(child) } else { None }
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

/// Only an admitted signed width can become the unsigned width of a coefficient.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Some) == (width == 32 || width == 64 || width == 128 || width == 256),
    out matches Some(bits) ==> bits == width,
))]
pub(super) fn wire_width(width: i32) -> Option<u16> {
    if supported_width(width) { Some(width as u16) } else { None }
}

#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum WidthFault { Unsupported, BigEndian }

/// The field's signed width is checked before the byte order of the schema.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Err(WidthFault::Unsupported) <==> !(width == 32 || width == 64 || width == 128 || width == 256),
    out matches Err(WidthFault::BigEndian) <==> big && (width == 32 || width == 64 || width == 128 || width == 256),
    out matches Ok(bits) ==> !big && bits == width,
))]
pub(super) fn read_width(width: i32, big: bool) -> Result<u16, WidthFault> {
    match wire_width(width) {
        None => Err(WidthFault::Unsupported),
        Some(_) if big => Err(WidthFault::BigEndian),
        Some(bits) => Ok(bits),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> replacements > 0))]
pub(super) fn needs_copy(replacements: usize) -> bool { replacements != 0 }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> remaining == 0))]
pub(super) fn all_consumed(remaining: usize) -> bool { remaining == 0 }

/// A FlatBuffer root offset occupies the first four bytes of the rewritten schema.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Some) == (size >= 4),
    out matches Some(end) ==> end == 4 && end <= size,
))]
pub(super) fn root_size(size: usize) -> Option<usize> {
    if size >= 4 { Some(4) } else { None }
}

/// Rebase the copied FlatBuffer without touching a parameter word after its root.
#[allow(clippy::indexing_slicing, reason = "root_size admits only a complete four-byte slot.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> old(bytes)@.len() >= 4,
    final(bytes)@.len() == old(bytes)@.len(),
    out is None ==> final(bytes)@ == old(bytes)@,
    out is Some ==> final(bytes)@.subrange(0, 4) == root@,
    forall|i: int| 4 <= i < old(bytes)@.len() ==> #[trigger] final(bytes)@[i] == old(bytes)@[i],
))]
pub(super) fn write_root(bytes: &mut [u8], root: [u8; 4]) -> Option<()> {
    let end = root_size(bytes.len())?;
    bytes[0..end].copy_from_slice(&root);
    #[cfg(verus_keep_ghost)]
    proof! { assert(bytes@.subrange(0, 4) =~= root@); }
    Some(())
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
            assert_eq!(read_width(width, false), Ok(width as u16));
            assert_eq!(read_width(width, true), Err(WidthFault::BigEndian));
            assert_eq!(read_width(width - 65_536, true), Err(WidthFault::Unsupported));
            assert_eq!(read_width(width + 65_536, false), Err(WidthFault::Unsupported));
            assert_eq!(wire_width(width), Some(width as u16));
            assert_eq!(wire_width(width + 65_536), None);
            assert_eq!(wire_width(width - 65_536), None);
            assert!(!supported_width(width + 65_536));
            assert!(!supported_width(width - 65_536));
        }
    }

    #[test]
    fn only_changed_schemas_need_a_root_word_and_no_parameter_may_remain() {
        assert!(!needs_copy(0) && needs_copy(1));
        assert!(all_consumed(0) && !all_consumed(1));
        assert_eq!([3, 4, usize::MAX].map(root_size), [None, Some(4), Some(4)]);
        let mut bytes = [9u8; 8];
        let root = [4, 3, 2, 1];
        assert_eq!(write_root(&mut bytes[..3], root), None);
        assert_eq!(bytes, [9; 8]);
        assert_eq!(write_root(&mut bytes, root), Some(()));
        assert_eq!(bytes, [4, 3, 2, 1, 9, 9, 9, 9]);
    }

    #[test]
    fn only_exact_annotation_names_are_reserved() {
        assert!(reserved_key("p", "p", "s"));
        assert!(reserved_key("s", "p", "s"));
        assert!(!reserved_key("s.ext", "p", "s"));
        assert!(!reserved_key("P", "p", "s"));
    }
}
