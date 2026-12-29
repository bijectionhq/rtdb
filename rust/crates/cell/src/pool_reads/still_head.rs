//! Whether the head that a followed replica showed was the database's newest when it was asked for. Verus area
//! `followed_head`.
//!
//! A replica that follows reads the log to its tip, so what it shows holds every record that was acknowledged before it was
//! asked. A replica of a parked database reads nothing more. What it lacks was written by a later writer, which took the seat
//! before it acknowledged anything, and every seat has an epoch of its own. So the caller reads the standing afterwards, and
//! compares its epoch with the one that the replica opened under.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// `opened` is the epoch of the last seat when the replica opened, `now` the one read after the capture.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (opened == now)))]
pub(super) fn still_head(opened: u64, now: u64) -> bool { opened == now }

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_captured_head_stands_only_until_another_writer_took_the_seat() {
        assert!(still_head(4, 4));
        assert!(!still_head(4, 5));
    }
}
