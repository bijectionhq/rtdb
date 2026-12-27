//! What an admitted capability may ask of a floor, and with whose signature its answers are stated.
//!
//! `verification/verus/w38_c06_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// Raising a floor reaches every row of the database, so it takes full authority over the rows beside the signed act.
pub(super) open spec fn whole(covers: bool, unrestricted: bool, reads: bool, writes: bool) -> bool {
    covers && unrestricted && reads && writes
}

}

/// Whether a capability may raise the floor of a database.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> acts && whole(covers, unrestricted, reads, writes),
))]
pub(super) fn raises_floor(acts: bool, covers: bool, unrestricted: bool, reads: bool, writes: bool) -> bool {
    acts && covers && unrestricted && reads && writes
}

/// The signer to state an answer with, `Some(None)` where the pool has none. `None` where the pool has one that is not
/// open here: an answer without its signature would look like one of a pool without a signer.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> has_signer && opened is None,
    out == Some(None::<S>) <==> !has_signer,
    has_signer && opened is Some ==> out == Some(opened),
))]
pub(super) fn stating<S>(has_signer: bool, opened: Option<S>) -> Option<Option<S>> {
    if !has_signer {
        return Some(None);
    }
    match opened {
        Some(signer) => Some(Some(signer)),
        None => None,
    }
}
