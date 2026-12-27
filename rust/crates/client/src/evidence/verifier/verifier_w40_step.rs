//! Whose statement counts, which request it answers, and which takeover a cell believes.
//!
//! `verification/verus/w40_c06_steps` mounts this file and `rust/crates/client` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a certificate of a takeover is to the cell that reads it.
pub(super) enum Takeover {
    /// No key of the cell's Control signed it.
    Unsigned,
    /// Another cell took over.
    Elsewhere,
    Admitted,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn takeover_of(signed: bool, here: bool) -> Takeover {
    if !signed { Takeover::Unsigned } else if !here { Takeover::Elsewhere } else { Takeover::Admitted }
}

pub(super) open spec fn in_scope(cell: bool, pool: bool) -> bool { cell && pool }

}

/// Which cell a certificate names is asked only of a signed one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == takeover_of(signed, here)))]
pub(super) fn takeover(signed: bool, here: bool) -> Takeover {
    if !signed {
        Takeover::Unsigned
    } else if here {
        Takeover::Admitted
    } else {
        Takeover::Elsewhere
    }
}

/// Whether a seal names both the cell of the anchors and the pool of the key that opened it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> in_scope(cell, pool)))]
pub(super) fn is_in_scope(cell: bool, pool: bool) -> bool {
    cell && pool
}

/// Whether a statement binds the original loss and both database identities.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (loss && source && replacement)))]
pub(super) fn answers_request(loss: bool, source: bool, replacement: bool) -> bool {
    loss && source && replacement
}
