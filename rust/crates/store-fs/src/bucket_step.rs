//! Decisions for the local bucket's object names and directory inventory.

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn ordinary_byte(b: u8) -> bool {
    b != 0 && b != 47 && b != 58 && b != 92
}

pub(crate) open spec fn object_suffix(s: Seq<u8>) -> bool {
    &&& s.len() >= 4
    &&& s[s.len() - 4] == 46
    &&& s[s.len() - 3] == 111
    &&& s[s.len() - 2] == 98
    &&& s[s.len() - 1] == 106
}

pub(crate) open spec fn lower_hex(b: u8) -> bool {
    48 <= b <= 57 || 97 <= b <= 102
}

pub(crate) open spec fn hex_text(s: Seq<u8>, width: int) -> bool {
    s.len() == width && forall|i: int| 0 <= i < s.len() ==> lower_hex(#[trigger] s[i])
}
}

/// No empty, hidden or already suffixed component can name an object.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (part@.len() > 0 && part@[0] != 46 && !object_suffix(part@)
        && forall|j: int| 0 <= j < part@.len() ==> ordinary_byte(#[trigger] part@[j])),
))]
#[allow(clippy::indexing_slicing, reason = "The length guards each suffix access and bounds the scan.")]
pub(crate) fn component(part: &[u8]) -> bool {
    let n = part.len();
    if n == 0 || part[0] == b'.' {
        return false;
    }
    if n >= 4 && part[n - 4] == b'.' && part[n - 3] == b'o' && part[n - 2] == b'b' && part[n - 1] == b'j' {
        return false;
    }
    let mut i = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            n == part@.len(),
            i <= part@.len(),
            forall|j: int| 0 <= j < i ==> ordinary_byte(#[trigger] part@[j]),
        decreases part@.len() - i,
    ))]
    while i < n {
        let b = part[i];
        if b == 0 || b == b'/' || b == b':' || b == b'\\' {
            #[cfg(verus_keep_ghost)]
            proof! { assert(!ordinary_byte(part@[i as int])); }
            return false;
        }
        i += 1;
    }
    true
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> hex_text(text@, width as int)))]
#[allow(clippy::indexing_slicing, reason = "The scan stays below the checked width.")]
pub(crate) fn hex(text: &[u8], width: usize) -> bool {
    if text.len() != width {
        return false;
    }
    let mut i = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            text@.len() == width,
            i <= width,
            forall|j: int| 0 <= j < i ==> lower_hex(#[trigger] text@[j]),
        decreases width - i,
    ))]
    while i < width {
        let b = text[i];
        if !((b >= b'0' && b <= b'9') || (b >= b'a' && b <= b'f')) {
            #[cfg(verus_keep_ghost)]
            proof! { assert(!lower_hex(text@[i as int])); }
            return false;
        }
        i += 1;
    }
    true
}

/// Both directions reserve the same three-component prefix, independently of scope.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (keys && log)))]
pub(crate) fn log_prefix(keys: bool, log: bool) -> bool {
    keys && log
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (segment && !extra && hex_text(row@, 32) && hex_text(column@, 32)),
))]
pub(crate) fn log_pair(row: &[u8], segment: bool, column: &[u8], extra: bool) -> bool {
    segment && !extra && hex(row, 32) && hex(column, 32)
}

/// Each identifier occupies sixteen directories of two hexadecimal digits each.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> (levels == 32 && all_pairs),
    out matches Some(mid) ==> mid == 16 && mid * 2 == levels,
))]
pub(crate) fn log_midpoint(levels: usize, all_pairs: bool) -> Option<usize> {
    if levels == 32 && all_pairs { Some(16) } else { None }
}

/// Only a new lock file or a complete big-endian counter may be read.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> (length == 0 || length == 8),
    out matches Some(n) ==> n == length && n <= 8,
))]
pub(crate) fn counter_bytes(length: u64) -> Option<usize> {
    match length {
        0 => Some(0),
        8 => Some(8),
        _ => None,
    }
}

/// A missing object or staging file is harmless. Every other I/O error survives.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match result {
        Ok(value) => out == Ok::<Option<T>, E>(Some(value)),
        Err(error) => if missing { out == Ok::<Option<T>, E>(None) } else { out == Err::<Option<T>, E>(error) },
    },
))]
pub(crate) fn optional<T, E>(result: Result<T, E>, missing: bool) -> Result<Option<T>, E> {
    match result {
        Ok(value) => Ok(Some(value)),
        Err(error) => if missing { Ok(None) } else { Err(error) },
    }
}

/// Skip the lock file and staged writes before asking for their metadata.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (name@.len() == 0 || name@[0] != 46),
))]
#[allow(clippy::indexing_slicing, reason = "The empty name returns before indexing.")]
pub(crate) fn visible(name: &[u8]) -> bool {
    name.is_empty() || name[0] != b'.'
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) enum Entry<T> {
    Directory,
    Object(T),
    Skip,
    Invalid,
}

/// Only regular files with the object suffix supply a leaf.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Directory <==> directory,
    out is Invalid <==> (!directory && !file),
    out is Skip <==> (!directory && file && leaf is None),
    out is Object <==> (!directory && file && leaf is Some),
    out matches Entry::Object(value) ==> leaf == Some(value),
))]
pub(crate) fn entry<T>(directory: bool, file: bool, leaf: Option<T>) -> Entry<T> {
    if directory {
        Entry::Directory
    } else if file {
        match leaf {
            Some(value) => Entry::Object(value),
            None => Entry::Skip,
        }
    } else {
        Entry::Invalid
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (in_prefix && after_cursor)))]
pub(crate) fn listed(in_prefix: bool, after_cursor: bool) -> bool {
    in_prefix && after_cursor
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Some <==> row is Some && segment is Some && column is Some,
        out matches Some((r, s, c)) ==> row == Some(r) && segment == Some(s) && column == Some(c),
))]
pub(crate) fn log_components<T>(row: Option<T>, segment: Option<T>, column: Option<T>) -> Option<(T, T, T)> {
    match (row, segment, column) {
        (Some(r), Some(s), Some(c)) => Some((r, s, c)),
        _ => None,
    }
}
