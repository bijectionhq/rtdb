//! Whether the writer on a seat decides, and why it does not.
//!
//! A writer is on its seat from its start to its withdrawal, but it decides only while its [`WriterMode`] is `Serving`. A
//! failed write leaves it recovering, on the same seat and under the same credential, until a recovery forms it a new token.
//! `verification/verus/seat_serving` mounts this file.

#![allow(unexpected_cfgs)]

use super::mode::WriterMode;
use super::phase::{Occupant, Phase};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

impl<P, E, O, W> Phase<P, E, O, W, WriterMode> {
    /// Whether the writer on the seat decides and appends.
    pub(crate) open spec fn decides(self) -> bool {
        self.occupant_spec() matches Some(occupant) && occupant.mode is Serving
    }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<W, O> Occupant<W, O, WriterMode> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self.mode is Serving)))]
    pub(crate) fn serves(&self) -> bool {
        match &self.mode {
            WriterMode::Serving(_) => true,
            WriterMode::Recovering => false,
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<P, E, O, W, M> Phase<P, E, O, W, M> {
    /// The writer on this seat, serving or recovering.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out is Some == self.serving_spec() is Some,
            out matches Some(writer) ==> self.occupant_spec()->Some_0.writer == *writer,
    ))]
    pub(crate) fn writer(&self) -> Option<&W> {
        match self {
            Phase::Writing { occupant, .. } => Some(&occupant.writer),
            _ => None,
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<P, E, O, W> Phase<P, E, O, W, WriterMode> {
    /// The writer, while it is serving.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out is Some == self.decides(),
            out matches Some(writer) ==> self.occupant_spec()->Some_0.writer == *writer,
    ))]
    pub(crate) fn serving_writer(&self) -> Option<&W> {
        match self {
            Phase::Writing { occupant, .. } => if occupant.serves() { Some(&occupant.writer) } else { None },
            _ => None,
        }
    }

    /// Whether a writer is on the seat and a failed write left it recovering.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == (self.serving_spec() is Some && !self.decides()),
    ))]
    pub(crate) fn recovering(&self) -> bool {
        match self {
            Phase::Writing { occupant, .. } => !occupant.serves(),
            _ => false,
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<P, E, O: Copy, W> Phase<P, E, O, W, WriterMode> {
    /// Stops the writer on this seat deciding until a recovery forms it a new token. The writer keeps its seat, its credential, its prefix and what its park admits.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        ensures
            !final(self).decides(),
            old(self).serving_spec() is None ==> *final(self) == *old(self),
            final(self).serving_spec() == old(self).serving_spec(),
            final(self).opened_spec() == old(self).opened_spec(),
            final(self).health_spec() == old(self).health_spec(),
            final(self).admits_batches() == old(self).admits_batches(),
    ))]
    pub(crate) fn recover(&mut self) {
        *self = match self.take() {
            Phase::Writing { prefix, occupant } => {
                let Occupant { writer, opened, mode: _, admits, seated } = occupant;
                Phase::Writing { prefix, occupant: Occupant { writer, opened, mode: WriterMode::Recovering, admits, seated } }
            }
            other => other,
        };
    }
}
