//! Obligations of a landed seal, including release on both forms of drop.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub enum Seal { Drop, Adopt, Release, Keep }

pub struct Effects {
    pub release: bool,
    pub project_drop: bool,
    pub adopted: bool,
}

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn releases(seal: Seal) -> bool {
    seal is Drop || seal is Release
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.release <==> releases(seal),
        out.project_drop <==> seal is Drop,
        out.adopted <==> seal is Adopt,
))]
pub(crate) fn effects(seal: Seal) -> Effects {
    match seal {
        Seal::Drop => Effects { release: true, project_drop: true, adopted: false },
        Seal::Release => Effects { release: true, project_drop: false, adopted: false },
        Seal::Adopt => Effects { release: false, project_drop: false, adopted: true },
        Seal::Keep => Effects { release: false, project_drop: false, adopted: false },
    }
}
