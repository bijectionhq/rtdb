//! Which columns count towards a range and how much of a qualifying key names its group.

#![allow(unexpected_cfgs)]

use std::cmp::Ordering;

#[cfg(verus_keep_ghost)]
use rtdb_scalar::lex;
use rtdb_value::lex_native;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A compound index needs a value for every column.
/// A missing field and an explicit null or undefined field all leave the row out.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> nullish == Some(false)))]
pub(crate) fn present(nullish: Option<bool>) -> bool {
    matches!(nullish, Some(false))
}

/// A missing or non-binary column fails an equality filter even when the expected bytes are empty.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (actual matches Some(bytes) && bytes@ == expected@),
))]
pub(crate) fn equals(actual: Option<&[u8]>, expected: &[u8]) -> bool {
    match actual {
        Some(bytes) => matches!(lex_native::compare(bytes, expected), Ordering::Equal),
        None => false,
    }
}

/// A qualifying row needs a binary key even for a prefix of width zero.
/// Without a width its whole key names the group.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match binary {
        None => out is None,
        Some(key) => match width {
            None => out matches Some(part) && part@ == key@,
            Some(n) => match out {
                Some(part) => n <= key@.len() && part@ == key@.take(n as int),
                None => key@.len() < n,
            },
        },
    },
))]
#[allow(clippy::indexing_slicing, reason = "Verus proves the range in bounds.")]
pub(crate) fn group_part(binary: Option<&[u8]>, width: Option<u32>) -> Option<&[u8]> {
    let Some(key) = binary else { return None };
    match width {
        None => Some(key),
        Some(width) => if key.len() < width as usize { None } else {
            let part = &key[0..width as usize];
            #[cfg(verus_keep_ghost)]
            proof! { assert(part@ =~= key@.take(width as int)); }
            Some(part)
        },
    }
}

/// A missing bound limits nothing, but an explicitly empty upper bound leaves no key.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (indexed matches Some(key)
        && (lower matches Some(low) ==> !lex::before(key@, low@))
        && (upper matches Some(high) ==> lex::before(key@, high@))),
))]
pub(crate) fn lies_between(indexed: Option<&[u8]>, lower: Option<&[u8]>, upper: Option<&[u8]>) -> bool {
    let Some(key) = indexed else { return false };
    if let Some(low) = lower {
        if matches!(lex_native::compare(key, low), Ordering::Less) { return false; }
    }
    match upper {
        Some(high) => matches!(lex_native::compare(key, high), Ordering::Less),
        None => true,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn absence_never_counts_as_an_empty_key() {
        assert!(!present(None) && !present(Some(true)) && present(Some(false)));
        assert!(!equals(None, b"") && equals(Some(b""), b""));
        assert!(!equals(Some(b"ab"), b"a"));
        assert_eq!(group_part(None, Some(0)), None);
        assert_eq!(group_part(Some(b""), Some(0)), Some(&b""[..]));
        assert_eq!(group_part(Some(b"ab"), Some(3)), None);
        assert_eq!(group_part(Some(b"ab"), Some(1)), Some(&b"a"[..]));
        assert_eq!(group_part(Some(b"ab"), None), Some(&b"ab"[..]));
    }

    #[test]
    fn only_a_missing_upper_bound_is_open_ended() {
        assert!(!lies_between(None, None, None));
        assert!(lies_between(Some(b""), None, None));
        assert!(!lies_between(Some(b""), None, Some(b"")));
        assert!(lies_between(Some(b"a"), Some(b"a"), Some(b"a\0")));
        assert!(!lies_between(Some(b"a\0"), Some(b"a"), Some(b"a\0")));
    }
}
