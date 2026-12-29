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

// lean-link: writer_floor = RTDB.Writer.FloorRaise.measurementFloor
pub open spec fn measurement_floor_spec(held: u64, recorded: Option<u64>) -> u64 {
    match recorded {
        None => held,
        Some(observed) => if held < observed { observed } else { held },
    }
}

pub open spec fn after_raise(stock: Stock, floor: u64) -> Stock {
    if floor > stock.floor { Stock { floor, bytes: stock.bytes, current: false } } else { stock }
}

pub open spec fn after_measure(stock: Stock, floor: u64, bytes: u64) -> Stock {
    if stock.floor <= floor { Stock { floor, bytes, current: true } } else { Stock { floor: stock.floor, bytes, current: false } }
}

} // verus!

/// On opening a writer, even a zero floor has no current measurement.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.floor == 0, out.bytes == 0, !out.current,
))]
pub(crate) fn unmeasured() -> Stock {
    Stock { floor: 0, bytes: 0, current: false }
}

/// A local raise can overtake the head read before the archive scan begins.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == measurement_floor_spec(held, recorded),
    held <= out,
    recorded matches Some(at) ==> at <= out,
))]
pub(crate) fn measurement_floor(held: u64, recorded: Option<u64>) -> u64 {
    match recorded {
        Some(observed) => held.max(observed),
        None => held,
    }
}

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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_raise_before_the_scan_moves_its_floor_and_a_later_raise_requires_another_scan() {
        let fresh = unmeasured();
        assert!(owes_measure(true, fresh, true));
        let before = raised(fresh, 9);
        assert_eq!(measurement_floor(before.floor, None), 9);
        assert_eq!(measurement_floor(before.floor, Some(u64::MAX)), u64::MAX);
        let floor = measurement_floor(before.floor, Some(7));
        assert_eq!(floor, 9);
        let stale = measured(raised(before, 10), floor, 45);
        assert!(owes_measure(true, stale, true));
        assert_eq!(stale.floor, 10);
        let current = measured(stale, measurement_floor(stale.floor, Some(10)), 51);
        assert!(!owes_measure(true, current, true));
        assert!(owes_measure(true, current, false));
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (finished != Some(false)),
))]
pub(super) fn can_measure(finished: Option<bool>) -> bool {
    match finished { None => true, Some(done) => done }
}
