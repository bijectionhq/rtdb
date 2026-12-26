//! In-memory bucket creation, snapshot reads and initial replica posture.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn vacant(present: bool) -> bool { !present }

pub open spec fn created(present: bool, bytes: Seq<u8>) -> Option<Seq<u8>> {
    if present { None } else { Some(bytes) }
}

pub open spec fn initial_key() -> (bool, bool, bool) { (true, true, true) }
pub open spec fn disabled(enabled: bool) -> bool { !enabled }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0, !out.1, !out.2,
))]
pub(crate) fn bucket_flags() -> (bool, bool, bool) {
    (true, false, false)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == initial_key(),
))]
pub(crate) fn replica_flags() -> (bool, bool, bool) {
    (true, true, true)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out,
))]
pub(crate) fn replica_in_step() -> bool {
    false
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> disabled(enabled),
))]
pub(crate) fn key_disabled(enabled: bool) -> bool {
    !enabled
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> vacant(present),
))]
pub(crate) fn can_create(present: bool) -> bool {
    !present
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == bytes@,
))]
pub(crate) fn object_bytes(bytes: &[u8]) -> Vec<u8> {
    let mut copy = Vec::with_capacity(bytes.len());
    let mut i = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= bytes@.len(),
            copy@.len() == i,
            forall|j: int| 0 <= j < i ==> #[trigger] copy@[j] == bytes@[j],
        decreases bytes@.len() - i,
    ))]
    while i < bytes.len() {
        copy.push(bytes[i]);
        i += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(copy@ =~= bytes@); }
    copy
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (match out { Some(value) => Some(value@), None => None }) == created(present, bytes@),
))]
pub(crate) fn create_bytes(present: bool, bytes: &[u8]) -> Option<Vec<u8>> {
    if can_create(present) { Some(object_bytes(bytes)) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures (out is Some) == (held is Some),
        held is Some ==> (out->Some_0)@ == (held->Some_0)@,
))]
pub(crate) fn read_bytes(held: Option<&Vec<u8>>) -> Option<Vec<u8>> {
    match held {
        Some(bytes) => Some(object_bytes(bytes.as_slice())),
        None => None,
    }
}
