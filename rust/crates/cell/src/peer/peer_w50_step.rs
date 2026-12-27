//! A handoff names the authenticated peer only when every byte of its writer key agrees.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn same_writer(peer: &[u8], writer: &[u8]) -> bool {
    peer@.len() == writer@.len()
        && (forall|i: int| 0 <= i < peer@.len() ==> #[trigger] peer@[i] == writer@[i])
}
}

#[allow(clippy::indexing_slicing, reason = "The key lengths and loop invariant bound both indices.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires peer.len() == 32, writer.len() == 32,
    ensures out == same_writer(peer, writer),
))]
pub(super) fn source_writer(peer: &[u8], writer: &[u8]) -> bool {
    let mut i = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            peer.len() == 32,
            writer.len() == 32,
            i <= peer.len(),
            forall|j: int| 0 <= j < i ==> #[trigger] peer@[j] == writer@[j],
        decreases peer.len() - i,
    ))]
    while i < peer.len() {
        if peer[i] != writer[i] { return false; }
        i += 1;
    }
    true
}
