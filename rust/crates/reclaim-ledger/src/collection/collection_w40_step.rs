//! When a listing that provider tokens lead through goes round in a circle.
//!
//! This is the cycle detection of Brent. It keeps one token as a checkpoint and compares each later one with it. After as many steps
//! as the interval has, the checkpoint moves up and the interval doubles.
//!
//! `verification/verus/w40_c05_steps` mounts this file and `rust/crates/reclaim-ledger` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How far a scan is past its checkpoint, and how far it may go before the checkpoint moves.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Lap {
    pub age: u64,
    pub interval: u64,
}

/// What the next token does to a scan.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Turn {
    /// The token came before, or the scan is past what its checkpoint allows.
    Refused,
    /// The token becomes the checkpoint, for this many steps.
    Checkpoint { interval: u64 },
    /// The scan goes on under the same checkpoint.
    Further { age: u64 },
}

#[cfg(verus_keep_ghost)]
verus! {

/// A scan before its first token has no checkpoint. It takes that token as one, for a single step.
pub(super) open spec fn turned(lap: Option<Lap>, repeats: bool) -> Turn {
    match lap {
        None => Turn::Checkpoint { interval: 1 },
        Some(lap) => if repeats || lap.age >= lap.interval {
            Turn::Refused
        } else if lap.age + 1 < lap.interval {
            Turn::Further { age: (lap.age + 1) as u64 }
        } else if 2 * lap.interval <= u64::MAX {
            Turn::Checkpoint { interval: (2 * lap.interval) as u64 }
        } else {
            Turn::Refused
        },
    }
}

}

/// Takes the next token. `repeats` says that it is the last one or the checkpoint.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == turned(lap, repeats)))]
pub(super) fn turn(lap: Option<Lap>, repeats: bool) -> Turn {
    match lap {
        None => Turn::Checkpoint { interval: 1 },
        Some(lap) => {
            if repeats || lap.age >= lap.interval {
                return Turn::Refused;
            }
            let age = lap.age + 1;
            if age < lap.interval {
                Turn::Further { age }
            } else if lap.interval <= 0x7fff_ffff_ffff_ffff {
                Turn::Checkpoint { interval: lap.interval * 2 }
            } else {
                Turn::Refused
            }
        }
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_checkpoint_moves_up_after_its_interval_and_the_next_one_lasts_twice_as_long() {
        let after = |age, interval| turn(Some(Lap { age, interval }), false);
        assert_eq!(turn(None, false), Turn::Checkpoint { interval: 1 });
        assert_eq!(after(0, 1), Turn::Checkpoint { interval: 2 });
        assert_eq!((after(0, 2), after(1, 2)), (Turn::Further { age: 1 }, Turn::Checkpoint { interval: 4 }));
        assert_eq!(turn(Some(Lap { age: 0, interval: 2 }), true), Turn::Refused);
        assert_eq!((after(2, 2), after(u64::MAX - 1, u64::MAX)), (Turn::Refused, Turn::Refused));
    }
}
