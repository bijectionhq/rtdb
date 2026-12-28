//! The spelling of a stored object's key, and which object spaces name an allocation.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The namespace of a stored object's name, including catalog pages and producer allocations.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq, PartialOrd, Ord, Hash))]
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub struct ObjectSpace(pub(super) [u8; 32]);

#[cfg(verus_keep_ghost)]
verus! {
    impl ObjectSpace {
        pub closed spec fn namespace(self) -> Seq<u8> { self.0@ }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl ObjectSpace {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.namespace() == bytes@))]
    pub const fn from_bytes(bytes: [u8; 32]) -> Self { Self(bytes) }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == self.namespace()))]
    pub const fn bytes(self) -> [u8; 32] { self.0 }
}

#[cfg(verus_keep_ghost)]
verus! {

/// `~objects/`
pub open spec fn root_bytes() -> Seq<u8> { seq![126u8, 111u8, 98u8, 106u8, 101u8, 99u8, 116u8, 115u8, 47u8] }

pub open spec fn rooted(key: Seq<u8>) -> bool {
    key.len() >= 9 && forall|i: int| 0 <= i < 9 ==> #[trigger] key[i] == root_bytes()[i]
}

/// No slash stands from `from` up to `end`.
pub open spec fn unbroken(key: Seq<u8>, from: int, end: int) -> bool {
    forall|i: int| from <= i < end && i < key.len() ==> #[trigger] key[i] != 47
}

pub open spec fn slash_at(key: Seq<u8>, from: int, at: Option<usize>) -> bool {
    match at {
        Some(at) => from <= at < key.len() && key[at as int] == 47 && unbroken(key, from, at as int),
        None => unbroken(key, from, key.len() as int),
    }
}

/// The first half of the name is zero.
pub open spec fn unnamed(space: Seq<u8>) -> bool { forall|i: int| 0 <= i < 16 ==> #[trigger] space[i] == 0 }

/// The version occupies the top four bits of octet 6, the variant the top two bits of octet 8.
pub open spec fn producer_uuid(id: Seq<u8>) -> bool {
    id.len() == 16 && id[6] >> 4u8 == 4u8 && id[8] >> 6u8 == 2u8
}

}

/// Whether the space belongs to the default storage namespace.
#[allow(clippy::indexing_slicing, reason = "A name has thirty-two bytes, and `at` stays below sixteen.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> unnamed(space@)))]
pub(super) fn is_default_space(space: &[u8; 32]) -> bool {
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= 16,
            forall|i: int| 0 <= i < at ==> #[trigger] space@[i] == 0,
        decreases 16 - at,
    ))]
    while at < 16 {
        if space[at] != 0 { return false; }
        at += 1;
    }
    true
}

/// The half of the name that holds the allocation.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ =~= space@.subrange(16, 32)))]
pub(super) fn allocation_half(space: &[u8; 32]) -> [u8; 16] {
    [
        space[16], space[17], space[18], space[19], space[20], space[21], space[22], space[23],
        space[24], space[25], space[26], space[27], space[28], space[29], space[30], space[31],
    ]
}

/// Recover a UUID v4 only from the default namespace, checking the bits in the returned allocation itself.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Some) == (unnamed(space@) && producer_uuid(space@.subrange(16, 32))),
    out matches Some(id) ==> id@ == space@.subrange(16, 32),
))]
pub(super) fn producer_allocation(space: &[u8; 32]) -> Option<[u8; 16]> {
    if !is_default_space(space) { return None; }
    let id = allocation_half(space);
    if id[6] >> 4u8 != 4 || id[8] >> 6u8 != 2 { return None; }
    Some(id)
}

/// The bytes that each object key starts with.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ =~= root_bytes()))]
pub(super) fn object_root() -> [u8; 9] {
    [126, 111, 98, 106, 101, 99, 116, 115, 47]
}

#[allow(clippy::indexing_slicing, reason = "The length check leaves room for the entire root.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> rooted(key@)))]
pub(super) fn is_rooted(key: &[u8]) -> bool {
    if key.len() < 9 { return false; }
    let root = object_root();
    let prefix = &key[..9];
    #[cfg(verus_keep_ghost)]
    proof! {
        if rooted(key@) { assert(prefix@ =~= root_bytes()); }
        if prefix@ == root_bytes() {
            assert forall|i: int| 0 <= i < 9 implies #[trigger] key@[i] == root_bytes()[i] by {
                assert(key@[i] == prefix@[i]);
            }
        }
    }
    same_spelling(&root, prefix)
}

/// The first slash at `from` or behind it.
#[allow(clippy::indexing_slicing, reason = "`at` stays below the length of the key.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures slash_at(key@, from as int, out), out matches Some(at) ==> at < usize::MAX,
))]
pub(super) fn slash_from(key: &[u8], from: usize) -> Option<usize> {
    let mut at = from;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            from <= at,
            unbroken(key@, from as int, at as int),
        decreases key@.len() - at,
    ))]
    while at < key.len() {
        if key[at] == 47 { return Some(at); }
        at += 1;
    }
    None
}

/// Where the database of an object key starts and ends, and where its sequence starts.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        Some((from, end, sequence)) => rooted(key@) && from == 9 && slash_at(key@, 9, Some(end)) && sequence == end + 1,
        None => !rooted(key@) || slash_at(key@, 9, None),
    },
))]
pub(super) fn split_key(key: &[u8]) -> Option<(usize, usize, usize)> {
    if !is_rooted(key) { return None; }
    match slash_from(key, 9) {
        Some(end) => Some((9, end, end + 1)),
        None => None,
    }
}

/// Whether the bytes are spelled exactly as written.
#[allow(clippy::indexing_slicing, reason = "Both have one length, and `at` stays below it.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> written@ == key@))]
pub(super) fn same_spelling(written: &[u8], key: &[u8]) -> bool {
    if written.len() != key.len() { return false; }
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= written@.len(),
            written@.len() == key@.len(),
            forall|i: int| 0 <= i < at ==> #[trigger] written@[i] == key@[i],
        decreases written@.len() - at,
    ))]
    while at < written.len() {
        if written[at] != key[at] { return false; }
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(written@ =~= key@); }
    true
}
