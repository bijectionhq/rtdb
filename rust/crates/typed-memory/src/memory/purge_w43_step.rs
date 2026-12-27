//! A settled erase contributes independently to inherited and keyless journal progress.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: memory_evidence = RTDB.Writer.MemoryEvidence.contribution
pub(super) open spec fn contribution(own: bool, names_keys: bool) -> (usize, usize) {
    (if own { 0usize } else { 1usize }, if names_keys { 0usize } else { 1usize })
}

// lean-link: memory_evidence = RTDB.Writer.MemoryEvidence.advanced
pub(super) open spec fn advanced(now: (usize, usize), prior: (usize, usize)) -> bool {
    prior.0 < now.0 || prior.1 < now.1
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == contribution(own, names_keys),
))]
pub(super) fn settled_counts(own: bool, names_keys: bool) -> (usize, usize) {
    let inherited = if own { 0 } else { 1 };
    let keyless = if names_keys { 0 } else { 1 };
    (inherited, keyless)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> advanced(now, prior),
))]
pub(super) fn discarded(now: (usize, usize), prior: (usize, usize)) -> bool {
    now.0 > prior.0 || now.1 > prior.1
}
