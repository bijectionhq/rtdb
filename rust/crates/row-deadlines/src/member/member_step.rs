//! What a gated reaction edit may consume, and the key under which a member keeps its progress.
//!
//! `verification/verus/w20_c04_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]
#![allow(clippy::indexing_slicing, reason = "The loop invariant bounds the index.")]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Where the progress of a gated lane comes from.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum GatedStart<T> {
    Stored(T),
    /// No wake waits, so the lane starts with its enrollment.
    Enrollment,
    /// A wake waits, and nothing says how far its place came.
    Lost,
}

#[cfg(verus_keep_ghost)]
verus! {

/// `admitted` holds none for an enrollment that does not name its members.
pub(crate) open spec fn member(keyed: bool, admitted: Option<bool>) -> bool {
    !keyed && admitted != Some(false)
}

/// The first bytes of `key` are `prefix`.
pub(crate) open spec fn starts_with(key: Seq<u8>, prefix: Seq<u8>) -> bool {
    prefix.len() <= key.len() && forall|j: int| 0 <= j < prefix.len() ==> #[trigger] key[j] == prefix[j]
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> guarded == generation))]
pub(crate) fn guards_layout(guarded: u64, generation: u64) -> bool {
    guarded == generation
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match stored {
        Some(progress) => out == GatedStart::Stored(progress),
        None => if waits { out is Lost } else { out is Enrollment },
    },
))]
pub(crate) fn gated_start<T>(stored: Option<T>, waits: bool) -> GatedStart<T> {
    match stored {
        Some(progress) => GatedStart::Stored(progress),
        None => if waits { GatedStart::Lost } else { GatedStart::Enrollment },
    }
}

/// Whether a consume without a lane may take this place.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> member(keyed, admitted)))]
pub(crate) fn takes_member(keyed: bool, admitted: Option<bool>) -> bool {
    match admitted {
        Some(admitted) => !keyed && admitted,
        None => !keyed,
    }
}

/// Whether the slot of the place waits for this event. `pending` holds none where the place has no slot.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> pending == Some(true)))]
pub(crate) fn wakes(pending: Option<bool>) -> bool {
    match pending {
        Some(same) => same,
        None => false,
    }
}

/// Adds the bytes of its next part to a key.
#[cfg_attr(verus_keep_ghost, verus_spec(
    ensures
        starts_with(final(key)@, old(key)@),
        final(key)@.len() == old(key)@.len() + part@.len(),
        forall|j: int| old(key)@.len() <= j < final(key)@.len() ==>
            #[trigger] final(key)@[j] == part@[j - old(key)@.len()],
))]
pub(crate) fn append_part(key: &mut Vec<u8>, part: &[u8]) {
    let mut i = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= part@.len(),
            key@.len() == old(key)@.len() + i,
            forall|j: int| 0 <= j < old(key)@.len() ==> #[trigger] key@[j] == old(key)@[j],
            forall|j: int| old(key)@.len() <= j < key@.len() ==> #[trigger] key@[j] == part@[j - old(key)@.len()],
        decreases part@.len() - i,
    ))]
    while i < part.len() {
        key.push(part[i]);
        i += 1;
    }
}
