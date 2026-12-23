//! Whether the cell takes away the registers of a database, from what its head proves. Verus area `registers_step`.
//!
//! The registers are the last that tells of the database, so only a head that says how it ended lets them go.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the head of the database proves.
#[derive(Clone, Copy)]
pub enum HeadProof {
    Absent,
    /// A fence says that nothing is ever born under the id.
    Unborn,
    /// The log is read as ended. `told` says that the end can be recorded.
    Ended { told: bool },
    /// The log is not read as ended. `end` says that the head is an End all the same, and `forgotten` that its terminal
    /// register and its binding are gone.
    Unended { end: bool, forgotten: bool },
}

#[derive(Clone, Copy)]
pub enum RegistersNext {
    Dispose,
    /// An earlier disposal took them, so nothing is left to do.
    Disposed,
    Keep,
}

/// Disposal forgets the terminal register and the binding last. So an End without both was disposed.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Dispose <==> head is Unborn || head == (HeadProof::Ended { told: true }),
    out is Disposed <==> head == (HeadProof::Unended { end: true, forgotten: true }),
))]
pub fn registers_next(head: HeadProof) -> RegistersNext {
    match head {
        HeadProof::Unborn | HeadProof::Ended { told: true } => RegistersNext::Dispose,
        HeadProof::Unended { end: true, forgotten: true } => RegistersNext::Disposed,
        HeadProof::Absent | HeadProof::Ended { told: false } | HeadProof::Unended { .. } => RegistersNext::Keep,
    }
}
