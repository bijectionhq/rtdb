//! How one expiry page of a local database ends.
//!
//! `verification/verus/w29_c20_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the judge said of an expiry page: `H` is the head that it made, and `R` why it was refused.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum PageEnd<H, R> {
    Applied(H),
    /// The page changed nothing.
    Validated,
    /// Refused, whether or not the refusal was recorded.
    Refused(R),
}

#[cfg(verus_keep_ghost)]
verus! {

/// The answer for a page. Only an applied one has a cut, and only a refused one fails the sweep.
pub(crate) open spec fn swept<H, R>(end: PageEnd<H, R>) -> Result<Option<H>, R> {
    match end {
        PageEnd::Applied(head) => Ok(Some(head)),
        PageEnd::Validated => Ok(None),
        PageEnd::Refused(reason) => Err(reason),
    }
}

}

/// The cut that a page made, if it made one, or the reason that ends the sweep.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == swept(end),
))]
pub(crate) fn swept_cut<H, R>(end: PageEnd<H, R>) -> Result<Option<H>, R> {
    match end {
        PageEnd::Applied(head) => Ok(Some(head)),
        PageEnd::Validated => Ok(None),
        PageEnd::Refused(reason) => Err(reason),
    }
}
