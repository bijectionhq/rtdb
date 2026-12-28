//! The grammar of a stored object's path, as text.
//!
//! A path is relative, its components are separated by `/`, and no component is empty or begins with a dot. The key home's
//! top-level directory is no path of a data store. Whoever holds only the text of a name, such as a signed inventory,
//! judges it here; the blob port's `ObjectKey` is a text that passed.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::{prelude::*, utf8};

/// The key home's top-level directory. No data-store key names it, so no store, read tier, replica, peer or disk
/// cache can be handed key material.
pub const KEY_HOME_PREFIX: &str = "keys";

#[cfg(verus_keep_ghost)]
verus! {
    pub open spec fn acceptable(raw: Seq<u8>, i: int, path: bool) -> bool {
        &&& raw[i] != 0 && raw[i] != 58 && raw[i] != 92
        &&& !path ==> raw[i] != 47
        &&& (i == 0 || raw[i - 1] == 47) ==> raw[i] != 47 && raw[i] != 46
    }

    pub open spec fn normal(raw: Seq<u8>, path: bool) -> bool {
        &&& raw.len() > 0
        &&& raw.last() != 47
        &&& forall|i: int| 0 <= i < raw.len() ==> #[trigger] acceptable(raw, i, path)
    }

    pub open spec fn private_root(raw: Seq<u8>) -> bool {
        raw.len() >= 4 && raw.take(4) == seq![107u8, 101, 121, 115] &&
            (raw.len() == 4 || raw[4] == 47)
    }

    pub open spec fn name(raw: Seq<u8>) -> bool {
        normal(raw, true) && !private_root(raw)
    }

    pub open spec fn child(parent: Seq<u8>, raw: Seq<u8>) -> bool {
        raw.len() > parent.len() && raw.take(parent.len() as int) == parent &&
            raw[parent.len() as int] == 47
    }
}

/// One scan for both a whole path and a single provider directory entry.
/// A separator introduces a nonempty component without a leading dot.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == normal(raw@, path),))]
pub fn allowed(raw: &[u8], path: bool) -> bool {
    if raw.is_empty() || raw[raw.len() - 1] == b'/' { return false; }
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= raw.len(),
            forall|j: int| 0 <= j < i ==> #[trigger] acceptable(raw@, j, path),
        decreases raw.len() - i,
    ))]
    while i < raw.len() {
        let b = raw[i];
        if matches!(b, b'\\' | b':' | 0)
            || (!path && b == b'/')
            || ((i == 0 || raw[i - 1] == b'/') && matches!(b, b'.' | b'/'))
        {
            #[cfg(verus_keep_ghost)]
            proof! { assert(!acceptable(raw@, i as int, path)); }
            return false;
        }
        #[cfg(verus_keep_ghost)]
        proof! { assert(acceptable(raw@, i as int, path)); }
        i += 1;
    }
    true
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (raw@.len() >= prefix@.len() && raw@.take(prefix@.len() as int) == prefix@),
))]
pub fn starts(raw: &[u8], prefix: &[u8]) -> bool {
    let found = raw.starts_with(prefix);
    #[cfg(verus_keep_ghost)]
    proof! {
        if found { assert(raw@.take(prefix@.len() as int) =~= prefix@); }
    }
    found
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == private_root(raw@),))]
pub fn reserved(raw: &[u8]) -> bool {
    let root = KEY_HOME_PREFIX.as_bytes();
    #[cfg(verus_keep_ghost)]
    proof! {
        reveal_strlit("keys");
        assert(KEY_HOME_PREFIX@ =~= seq!['k', 'e', 'y', 's']);
        assert forall|i: int| 0 <= i < KEY_HOME_PREFIX@.len() implies
            '\0' <= #[trigger] KEY_HOME_PREFIX@[i] <= '\u{7f}' by {
            if i == 0 {} else if i == 1 {} else if i == 2 {} else { assert(i == 3); }
        }
        utf8::is_ascii_chars_encode_utf8(KEY_HOME_PREFIX@);
        assert(root@ =~= seq![107u8, 101, 121, 115]) by {
            assert(root@[0] == 107 && root@[1] == 101 && root@[2] == 121 && root@[3] == 115);
        }
    }
    starts(raw, root) && (raw.len() == root.len() || raw[root.len()] == b'/')
}

/// Whether `path` names an object of a data store.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == name(utf8::encode_utf8(path@)), utf8::encode_utf8(path@).len() <= usize::MAX,
))]
pub fn is_name(path: &str) -> bool {
    let raw = path.as_bytes();
    #[cfg(verus_keep_ghost)]
    proof! { vstd::slice::axiom_spec_len(raw); }
    allowed(raw, true) && !reserved(raw)
}

/// Strict containment at a slash boundary. This also applies before a
/// listed name has been validated or a fixed parent has been allocated.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == child(utf8::encode_utf8(directory@), utf8::encode_utf8(path@)),
        utf8::encode_utf8(path@).len() <= usize::MAX,
))]
pub fn below(path: &str, directory: &str) -> bool {
    let raw = path.as_bytes();
    let base = directory.as_bytes();
    raw.len() > base.len() && raw[base.len()] == b'/' && starts(raw, base)
}
