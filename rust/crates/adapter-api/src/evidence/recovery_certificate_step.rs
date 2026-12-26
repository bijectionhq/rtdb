//! Pure Verus-verified validation and tag-mapping decisions for
//! `adapter-api/src/evidence/recovery_certificate.rs`.
//!
//! `verification/verus/w12_aigabw_steps` mounts this file and `rust/crates/adapter-api` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Exact number of elements in an encoded `RegionalHead` CBOR array.
pub const REGIONAL_HEAD_CBOR_ARITY: u64 = 2;

/// Exact number of regional keys carried by a `RecoveryBucket`.
pub const BUCKET_REGIONAL_KEYS: usize = 2;

/// Exact byte length of a SHA-256 digest carried on the wire.
pub const DIGEST_BYTES: usize = 32;

/// Exact byte length of a UUID carried on the wire.
pub const UUID_BYTES: usize = 16;

/// Pure classification of `Stale` observation refusal causes (`0..=4`).
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum StaleCause {
    Unanswered,
    OtherChallenge,
    Undated,
    TooOld,
    Ahead,
}

/// Pure mirror of `HeldRows` for wire-tag conversion.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum HeldRowsTag {
    NotKnown,
    None,
    Some,
}

/// Whether the CBOR array header of a `RegionalHead` carries the exact required 2 elements.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (arity == REGIONAL_HEAD_CBOR_ARITY),
))]
pub fn regional_head_cbor_arity_ok(arity: u64) -> bool {
    arity == REGIONAL_HEAD_CBOR_ARITY
}

/// Whether a regional head's serving scope matches both the expected `cell` and `pool`.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (cell_matches && pool_matches),
))]
pub fn regional_head_scope_matches(cell_matches: bool, pool_matches: bool) -> bool {
    cell_matches && pool_matches
}

/// Maps a `Stale` observation cause to its stable ordinal (`0..=4`).
#[cfg_attr(verus_keep_ghost, verus_spec(ord =>
    ensures
        ord == 0u8 <==> cause is Unanswered,
        ord == 1u8 <==> cause is OtherChallenge,
        ord == 2u8 <==> cause is Undated,
        ord == 3u8 <==> cause is TooOld,
        ord == 4u8 <==> cause is Ahead,
        ord <= 4u8,
))]
pub fn stale_cause_ordinal(cause: StaleCause) -> u8 {
    match cause {
        StaleCause::Unanswered => 0,
        StaleCause::OtherChallenge => 1,
        StaleCause::Undated => 2,
        StaleCause::TooOld => 3,
        StaleCause::Ahead => 4,
    }
}

/// The five fields authenticated by the independent view. The server's witness time stays outside it.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Coverage<'a> {
    pub manifest: &'a [u8],
    pub certificate: &'a [u8],
    pub position: u64,
    pub version: u64,
    pub census: i64,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.manifest@ == manifest@, out.certificate@ == certificate@,
    out.position == position, out.version == version, out.census == census,
))]
pub(super) fn coverage_fields<'a>(
    manifest: &'a [u8; 32], certificate: &'a [u8; 32], position: u64, version: u64, census: i64,
) -> Coverage<'a> {
    Coverage { manifest: manifest.as_slice(), certificate: certificate.as_slice(), position, version, census }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (named@ == expected@)))]
fn coverage_digest(named: &[u8], expected: &[u8; 32]) -> bool {
    let same = named == expected.as_slice();
    #[cfg(verus_keep_ghost)]
    proof! { if same { assert(named@ =~= expected@); } }
    same
}

/// The keeper position and logical version belong to different coordinate spaces.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (stated.manifest@ == manifest@ && stated.certificate@ == certificate@
        && stated.position == position && stated.version == version && stated.census == census),
))]
pub(super) fn covered_cut_matches(
    stated: Coverage<'_>, manifest: &[u8; 32], certificate: &[u8; 32], position: u64, version: u64, census: i64,
) -> bool {
    coverage_digest(stated.manifest, manifest)
        && coverage_digest(stated.certificate, certificate)
        && stated.position == position
        && stated.version == version
        && stated.census == census
}

/// Whether a `RecoveryBucket` carries the exact pair of regional keys.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (count == BUCKET_REGIONAL_KEYS),
))]
pub fn bucket_regional_key_count_ok(count: usize) -> bool {
    count == BUCKET_REGIONAL_KEYS
}

/// Whether a decoded `WriterFence` targets the expected `RegionLoss`.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == same_loss,
))]
pub fn writer_fence_loss_matches(same_loss: bool) -> bool {
    same_loss
}

/// Whether a decoded `DeclaredLossBirth` matches both the expected `RegionLoss` and `source_database`.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (loss_matches && source_db_matches),
))]
pub fn declared_loss_birth_matches(loss_matches: bool, source_db_matches: bool) -> bool {
    loss_matches && source_db_matches
}

/// Maps a `HeldRowsTag` to its stable ordinal (`0=NotKnown`, `1=None`, `2=Some`).
#[cfg_attr(verus_keep_ghost, verus_spec(ord =>
    ensures
        ord == 0u8 <==> tag is NotKnown,
        ord == 1u8 <==> tag is None,
        ord == 2u8 <==> tag is Some,
        ord <= 2u8,
))]
pub fn held_rows_tag_ordinal(tag: HeldRowsTag) -> u8 {
    match tag {
        HeldRowsTag::NotKnown => 0,
        HeldRowsTag::None => 1,
        HeldRowsTag::Some => 2,
    }
}

/// Whether a witnessed timestamp or reader expiry lies strictly after the 1970 epoch.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (micros > 0i64),
))]
pub fn witnessed_moment_valid(micros: i64) -> bool {
    micros > 0
}

/// Whether a wire `u64` field is nonzero as required for barriers, epochs, and window bounds.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (number > 0u64),
))]
pub fn nonzero_u64_valid(number: u64) -> bool {
    number > 0
}

/// Whether a raw byte slice has the exact 32-byte SHA-256 digest length.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (len == DIGEST_BYTES),
))]
pub fn digest_len_valid(len: usize) -> bool {
    len == DIGEST_BYTES
}

/// Whether a wire UUID slice has 16 bytes and is non-nil.
#[cfg_attr(verus_keep_ghost, verus_spec(ok =>
    ensures
        ok == (len == UUID_BYTES && !is_nil),
))]
pub fn uuid_bytes_valid(len: usize, is_nil: bool) -> bool {
    len == UUID_BYTES && !is_nil
}
