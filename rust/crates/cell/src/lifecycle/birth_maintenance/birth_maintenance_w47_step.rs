//! Which maintenance observations a newborn database needs at its current head.
#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum BirthHead {
    Open,
    Sealed,
    Ended,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn reads_root(head: BirthHead) -> bool {
    !(head is Ended)
}

pub(super) open spec fn probes_expiry(head: BirthHead) -> bool {
    head is Sealed
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == reads_root(head)))]
pub(super) fn read_root(head: BirthHead) -> bool {
    matches!(head, BirthHead::Open | BirthHead::Sealed)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == probes_expiry(head)))]
pub(super) fn probe_expiry(head: BirthHead) -> bool {
    matches!(head, BirthHead::Sealed)
}
