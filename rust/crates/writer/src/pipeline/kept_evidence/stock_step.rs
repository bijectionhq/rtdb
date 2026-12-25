//! How a raise and a measure change what the writer knows of the evidence below its floor.
//!
//! `verification/verus/kept_stock` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Stock {
    /// The archive's floor, as the head annex records it.
    pub floor: u64,
    /// What lay below the floor at the last measure.
    pub bytes: u64,
    /// No raise has passed the floor of the last measure. False until the first one.
    pub current: bool,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn after_raise(stock: Stock, floor: u64) -> Stock {
    if floor > stock.floor { Stock { floor, bytes: stock.bytes, current: false } } else { stock }
}

pub open spec fn after_measure(stock: Stock, floor: u64, bytes: u64) -> Stock {
    if stock.floor <= floor { Stock { floor, bytes, current: true } } else { Stock { floor: stock.floor, bytes, current: false } }
}

} // verus!

/// The head carries `floor` after a raise.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == after_raise(stock, floor)))]
pub(crate) fn raised(stock: Stock, floor: u64) -> Stock {
    if floor > stock.floor { Stock { floor, bytes: stock.bytes, current: false } } else { stock }
}

/// A measure counted `bytes` below `floor`. A raise during the read asks for another measure.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == after_measure(stock, floor, bytes)))]
pub(crate) fn measured(stock: Stock, floor: u64, bytes: u64) -> Stock {
    if stock.floor <= floor { Stock { floor, bytes, current: true } } else { Stock { floor: stock.floor, bytes, current: false } }
}

/// Whether the writer measures again: the log has a `limit`, and either the floor moved since the last measure or the limit
/// holds writes back, where collection may have made `room`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (limit && (!stock.current || !room))))]
pub(crate) fn owes_measure(limit: bool, stock: Stock, room: bool) -> bool { limit && (!stock.current || !room) }
