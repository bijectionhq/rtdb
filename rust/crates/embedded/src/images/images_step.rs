//! What the root of an image says, which roots and images stand, and what a retirement removes first.
//!
//! `verification/verus/w33_c06_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a file of the image directory holds.
#[derive(Clone, Copy)]
pub(super) enum Filed {
    Root,
    Image,
}

/// The parts of the plain text of a root.
pub(super) struct ManifestFields<'a> {
    pub(super) incarnation: &'a [u8],
    pub(super) sequence: &'a [u8],
    pub(super) version: &'a [u8],
    pub(super) ordinal: &'a [u8],
    pub(super) digest: &'a [u8],
    pub(super) key: &'a [u8],
}

#[cfg(verus_keep_ghost)]
verus! {

/// Some byte is not zero.
pub open spec fn marked(bytes: Seq<u8>) -> bool {
    exists|i: int| 0 <= i < bytes.len() && #[trigger] bytes[i] != 0
}

pub open spec fn manifest(
    incarnation: Seq<u8>, sequence: Seq<u8>, version: Seq<u8>, ordinal: Seq<u8>, digest: Seq<u8>, key: Seq<u8>,
) -> Seq<u8> {
    incarnation + sequence + version + ordinal + digest + key
}

/// `0` to `9`, `A` to `F` and `a` to `f`.
pub open spec fn digit(byte: u8) -> bool {
    48 <= byte <= 57 || 65 <= byte <= 70 || 97 <= byte <= 102
}

pub open spec fn all_digits(name: Seq<u8>) -> bool {
    forall|i: int| 0 <= i < name.len() ==> digit(#[trigger] name[i])
}

/// The name of a root is that of the birth, or a digest of 32 bytes in hexadecimal.
pub open spec fn checkpoint_name(birth: bool, name: Seq<u8>) -> bool {
    birth || (name.len() == 64 && all_digits(name))
}

pub(super) open spec fn filing<T>(root: Option<T>, image: Option<T>) -> Option<(T, Filed)> {
    match root {
        Some(id) => Some((id, Filed::Root)),
        None => match image {
            Some(id) => Some((id, Filed::Image)),
            None => None,
        },
    }
}

}

/// Whether an incarnation names a log. One that is all zero names none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> marked(incarnation@)))]
pub(super) fn names_log(incarnation: &[u8]) -> bool {
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= incarnation@.len(),
            forall|i: int| 0 <= i < at ==> #[trigger] incarnation@[i] == 0,
        decreases incarnation@.len() - at,
    ))]
    while at < incarnation.len() {
        if incarnation[at] != 0 { return true; }
        at += 1;
    }
    false
}

/// The plain text of a root. It holds a key, so its 100 bytes are reserved at once and never move.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == manifest(incarnation@, sequence@, version@, ordinal@, digest@, key@),
))]
pub(super) fn manifest_bytes(
    incarnation: &[u8; 16], sequence: &[u8; 8], version: &[u8; 8], ordinal: &[u8; 4], digest: &[u8; 32], key: &[u8],
) -> Vec<u8> {
    let mut plain: Vec<u8> = Vec::with_capacity(100);
    plain.extend_from_slice(incarnation.as_slice());
    plain.extend_from_slice(sequence.as_slice());
    plain.extend_from_slice(version.as_slice());
    plain.extend_from_slice(ordinal.as_slice());
    plain.extend_from_slice(digest.as_slice());
    plain.extend_from_slice(key);
    #[cfg(verus_keep_ghost)]
    proof! { assert(plain@ =~= manifest(incarnation@, sequence@, version@, ordinal@, digest@, key@)); }
    plain
}

/// The parts of the plain text of a root. Nothing where it is not whole, or names no log.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> bytes@.len() == 100 && marked(bytes@.subrange(0, 16)),
        out matches Some(fields) ==> {
            &&& fields.incarnation@.len() == 16 && fields.sequence@.len() == 8 && fields.version@.len() == 8
            &&& fields.ordinal@.len() == 4 && fields.digest@.len() == 32 && fields.key@.len() == 32
            &&& bytes@ == manifest(fields.incarnation@, fields.sequence@, fields.version@, fields.ordinal@, fields.digest@, fields.key@)
        },
))]
pub(super) fn manifest_fields(bytes: &[u8]) -> Option<ManifestFields<'_>> {
    if bytes.len() != 100 { return None; }
    let (incarnation, after_incarnation) = bytes.split_at(16);
    #[cfg(verus_keep_ghost)]
    proof! { assert(incarnation@ =~= bytes@.subrange(0, 16)); }
    if !names_log(incarnation) { return None; }
    let (sequence, after_sequence) = after_incarnation.split_at(8);
    let (version, after_version) = after_sequence.split_at(8);
    let (ordinal, after_ordinal) = after_version.split_at(4);
    let (digest, key) = after_ordinal.split_at(32);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(after_ordinal@ =~= digest@ + key@);
        assert(after_version@ =~= ordinal@ + after_ordinal@);
        assert(after_sequence@ =~= version@ + after_version@);
        assert(after_incarnation@ =~= sequence@ + after_sequence@);
        assert(bytes@ =~= incarnation@ + after_incarnation@);
        assert(bytes@ =~= manifest(incarnation@, sequence@, version@, ordinal@, digest@, key@));
    }
    Some(ManifestFields { incarnation, sequence, version, ordinal, digest, key })
}

/// Whether a root may be opened. `signed` says whether the checkpoint signs its digest, and is `None` for the birth, which no
/// checkpoint names.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> signed != Some(false)))]
pub(super) fn root_stands(signed: Option<bool>) -> bool {
    match signed {
        Some(signed) => signed,
        None => true,
    }
}

/// Whether a retirement takes a file: neither the root that is kept nor its image.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !(kept_root || kept_image)))]
pub(super) fn is_left(kept_root: bool, kept_image: bool) -> bool {
    !kept_root && !kept_image
}

/// What a file is, by the suffix that its name has. `root` and `image` hold the name without that suffix.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == filing(root, image)))]
pub(super) fn filed<T>(root: Option<T>, image: Option<T>) -> Option<(T, Filed)> {
    match root {
        Some(id) => Some((id, Filed::Root)),
        None => match image {
            Some(id) => Some((id, Filed::Image)),
            None => None,
        },
    }
}

#[allow(clippy::manual_range_contains, reason = "Verus reads the comparisons and no method of a range.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> digit(byte)))]
pub(super) fn is_digit(byte: u8) -> bool {
    (48 <= byte && byte <= 57) || (65 <= byte && byte <= 70) || (97 <= byte && byte <= 102)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> all_digits(name@)))]
pub(super) fn is_hexadecimal(name: &[u8]) -> bool {
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= name@.len(),
            forall|i: int| 0 <= i < at ==> digit(#[trigger] name@[i]),
        decreases name@.len() - at,
    ))]
    while at < name.len() {
        if !is_digit(name[at]) { return false; }
        at += 1;
    }
    true
}

/// Whether a file of the image directory can be of a checkpoint. A retirement refuses any other, and removes nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> checkpoint_name(birth, name@)))]
pub(super) fn names_checkpoint(birth: bool, name: &[u8]) -> bool {
    birth || (name.len() == 64 && is_hexadecimal(name))
}

/// The order of a retirement. An image whose root is gone opens nothing, so every root goes before any image.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == roots@ + images@))]
pub(super) fn roots_first<T>(roots: Vec<T>, images: Vec<T>) -> Vec<T> {
    let mut names = roots;
    let mut rest = images;
    names.append(&mut rest);
    names
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> names > 0))]
pub(super) fn owes_removal(names: usize) -> bool {
    names != 0
}
