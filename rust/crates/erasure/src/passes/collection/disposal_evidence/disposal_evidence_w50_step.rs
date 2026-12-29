//! Which stage of disposal owns the directories of one key family.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum SweptWith {
    Objects,
    Progress,
    Ledger,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn sweep_phase_spec(patch: bool, progress: bool) -> SweptWith {
    if progress { SweptWith::Progress } else if patch { SweptWith::Ledger } else { SweptWith::Objects }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => requires !(patch && progress), ensures out == sweep_phase_spec(patch, progress)))]
pub(super) fn sweep_phase(patch: bool, progress: bool) -> SweptWith {
    if patch { SweptWith::Ledger } else if progress { SweptWith::Progress } else { SweptWith::Objects }
}
