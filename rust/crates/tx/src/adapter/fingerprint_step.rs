//! Canonical presence and byte order of submission commitment fields.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(crate) enum FenceInput<B, F> { Unchanged(B), Bind(B, F) }

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn encoded(field: Option<Vec<u8>>, bytes: Seq<u8>) -> bool {
    field is Some && field->Some_0@ == bytes
}

pub open spec fn optional(field: Option<Vec<u8>>, digest: Option<[u8; 32]>) -> bool {
    match digest {
        Some(value) => encoded(field, value@),
        None => field is None,
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == bytes@,
))]
pub(crate) fn field_bytes(bytes: &[u8]) -> Vec<u8> {
    let mut field = Vec::with_capacity(bytes.len());
    field.extend_from_slice(bytes);
    field
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures encoded(out, bytes@),
))]
pub(crate) fn required_field(bytes: &[u8]) -> Option<Vec<u8>> {
    Some(field_bytes(bytes))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures encoded(out, digest@),
))]
pub(crate) fn digest_field(digest: [u8; 32]) -> Option<Vec<u8>> {
    required_field(&digest)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures optional(out, digest),
))]
pub(crate) fn optional_digest(digest: Option<[u8; 32]>) -> Option<Vec<u8>> {
    match digest {
        Some(value) => digest_field(value),
        None => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures encoded(out.0, database@), encoded(out.1, retry@),
))]
pub(crate) fn identity_fields(database: &[u8], retry: &[u8]) -> (Option<Vec<u8>>, Option<Vec<u8>>) {
    (required_field(database), required_field(retry))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures encoded(out.0, primary@), optional(out.1, alternative),
))]
pub(crate) fn arm_fields(
    primary: [u8; 32], alternative: Option<[u8; 32]>,
) -> (Option<Vec<u8>>, Option<Vec<u8>>) {
    (digest_field(primary), optional_digest(alternative))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures optional(out.0, premises), encoded(out.1, primary@), optional(out.2, alternative),
))]
pub(crate) fn part_fields(
    premises: Option<[u8; 32]>, primary: [u8; 32], alternative: Option<[u8; 32]>,
) -> (Option<Vec<u8>>, Option<Vec<u8>>, Option<Vec<u8>>) {
    let arms = arm_fields(primary, alternative);
    (optional_digest(premises), arms.0, arms.1)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match fences {
        None => FenceInput::Unchanged(base), Some(value) => FenceInput::Bind(base, value),
    },
))]
pub(crate) fn fence_input<B, F>(base: B, fences: Option<F>) -> FenceInput<B, F> {
    match fences {
        Some(value) => FenceInput::Bind(base, value),
        None => FenceInput::Unchanged(base),
    }
}
