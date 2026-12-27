//! Which replacement the witness names for one source under one loss, without the register.
//!
//! The image of a source is opened for a birth only after the witness named the replacement. A name that is given up is never
//! taken again, so an attempt that was late finds that out here. A replacement gives its name up only once its head slot is
//! fenced, which happens only where nothing was born. `verification/verus/exposure_slot` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The answer to a replacement that asks to be named.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Naming {
    /// Nobody is named, so it is.
    Take,
    /// It is named already.
    Stands,
    /// Another one is named, or this one gave its name up.
    Refuse,
}

/// `named`: whether the replacement that the witness names is this one. `None` if it names nobody. `given_up`: this one gave its
/// name up.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Take <==> !given_up && named is None,
        out is Stands <==> !given_up && named == Some(true),
))]
pub fn naming(named: Option<bool>, given_up: bool) -> Naming {
    if given_up {
        return Naming::Refuse;
    }
    match named {
        None => Naming::Take,
        Some(true) => Naming::Stands,
        Some(false) => Naming::Refuse,
    }
}

/// Whether a replacement whose id is spent may give its name up. `fenced`: its head slot is fenced, so nothing was born under it.
/// A spent id that is not fenced had a database, and that one may have come from the image.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (named is None || (named == Some(true) && fenced)),
))]
pub fn gives_up(named: Option<bool>, fenced: bool) -> bool {
    match named {
        None => true,
        Some(true) => fenced,
        Some(false) => false,
    }
}
