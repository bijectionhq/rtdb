//! Which count and unit tell a gRPC peer how long a call may take.
//!
//! Mounted by Verus area `wire_rules`.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The largest count that the eight digits of a `grpc-timeout` hold.
pub(super) const MOST: u32 = 99_999_999;

/// The units of a `grpc-timeout`, from the finest.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum TimeoutUnit {
    Nanosecond,
    Microsecond,
    Millisecond,
    Second,
    Minute,
    Hour,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn asked(secs: u64, nanos: u32) -> int {
    secs as int * 1_000_000_000 + nanos as int
}

/// The nanoseconds that `count` of a unit last.
pub(super) open spec fn lasting(count: int, unit: TimeoutUnit) -> int {
    match unit {
        TimeoutUnit::Nanosecond => count,
        TimeoutUnit::Microsecond => count * 1_000,
        TimeoutUnit::Millisecond => count * 1_000_000,
        TimeoutUnit::Second => count * 1_000_000_000,
        TimeoutUnit::Minute => count * 60_000_000_000,
        TimeoutUnit::Hour => count * 3_600_000_000_000,
    }
}

/// `total` nanoseconds need more digits than there are in the unit before this one.
pub(super) open spec fn outgrows_finer(total: int, unit: TimeoutUnit) -> bool {
    match unit {
        TimeoutUnit::Nanosecond => true,
        TimeoutUnit::Microsecond => total >= lasting(MOST as int + 1, TimeoutUnit::Nanosecond),
        TimeoutUnit::Millisecond => total >= lasting(MOST as int + 1, TimeoutUnit::Microsecond),
        TimeoutUnit::Second => total >= lasting(MOST as int + 1, TimeoutUnit::Millisecond),
        TimeoutUnit::Minute => total >= lasting(MOST as int + 1, TimeoutUnit::Second),
        TimeoutUnit::Hour => total >= lasting(MOST as int + 1, TimeoutUnit::Minute),
    }
}

/// The unit that a gRPC peer reads from a letter.
pub(super) open spec fn unit_read(letter: char) -> Option<TimeoutUnit> {
    if letter == 'n' { Some(TimeoutUnit::Nanosecond) }
    else if letter == 'u' { Some(TimeoutUnit::Microsecond) }
    else if letter == 'm' { Some(TimeoutUnit::Millisecond) }
    else if letter == 'S' { Some(TimeoutUnit::Second) }
    else if letter == 'M' { Some(TimeoutUnit::Minute) }
    else if letter == 'H' { Some(TimeoutUnit::Hour) }
    else { None }
}

}

/// The finest unit whose count fits, rounded down so that the peer never waits longer than was asked.
/// Only a wait past the largest count of hours is cut to it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0 <= MOST,
    lasting(out.0 as int, out.1) <= asked(secs, nanos),
    asked(secs, nanos) < lasting(out.0 as int + 1, out.1) || (out.1 is Hour && out.0 == MOST),
    outgrows_finer(asked(secs, nanos), out.1),
))]
pub(super) fn timeout_parts(secs: u64, nanos: u32) -> (u32, TimeoutUnit) {
    let total = secs as u128 * 1_000_000_000 + nanos as u128;
    let most = MOST as u128;
    if total <= most {
        (total as u32, TimeoutUnit::Nanosecond)
    } else if total / 1_000 <= most {
        ((total / 1_000) as u32, TimeoutUnit::Microsecond)
    } else if total / 1_000_000 <= most {
        ((total / 1_000_000) as u32, TimeoutUnit::Millisecond)
    } else if total / 1_000_000_000 <= most {
        ((total / 1_000_000_000) as u32, TimeoutUnit::Second)
    } else if total / 60_000_000_000 <= most {
        ((total / 60_000_000_000) as u32, TimeoutUnit::Minute)
    } else if total / 3_600_000_000_000 <= most {
        ((total / 3_600_000_000_000) as u32, TimeoutUnit::Hour)
    } else {
        (MOST, TimeoutUnit::Hour)
    }
}

/// The letter that names a unit to the peer.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures unit_read(out) == Some(unit)))]
pub(super) fn unit_letter(unit: TimeoutUnit) -> char {
    match unit {
        TimeoutUnit::Nanosecond => 'n',
        TimeoutUnit::Microsecond => 'u',
        TimeoutUnit::Millisecond => 'm',
        TimeoutUnit::Second => 'S',
        TimeoutUnit::Minute => 'M',
        TimeoutUnit::Hour => 'H',
    }
}
