//! The single instant a statement sees, fixed at statement start.

use rtdb_storage_encoding::instant_text::Instant;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Observed time is floored at the read cut. A pinned clock supplies the exact instant.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq, Hash))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct StatementInstant {
    instant: Instant,
    pinned: bool,
}

#[cfg(verus_keep_ghost)]
verus! {

impl StatementInstant {
    pub closed spec fn clock(self) -> Instant { self.instant }

    pub closed spec fn fixed(self) -> bool { self.pinned }
}

pub(crate) open spec fn no_later(left: Instant, right: Instant) -> bool {
    left.second() < right.second() || (left.second() == right.second() && left.nano() <= right.nano())
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl StatementInstant {
    /// Compare the full instant, preserving nanoseconds even within the same cut microsecond.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        !out.fixed(),
        floor is None ==> out.clock() == wall,
        floor matches Some(cut) ==> out.clock() == (if no_later(wall, cut) { cut } else { wall }),
        floor matches Some(cut) ==> (cut.nano() < 1_000_000_000 && wall.nano() < 1_000_000_000 ==>
            out.clock().since_epoch() == (if wall.since_epoch() < cut.since_epoch() {
                cut.since_epoch()
            } else {
                wall.since_epoch()
            })),
    ))]
    pub(super) fn at_floor(wall: Instant, floor: Option<Instant>) -> Self {
        let instant = match floor {
            None => wall,
            Some(cut) => {
                #[cfg(verus_keep_ghost)]
                proof! {
                    wall.counts_its_nanoseconds();
                    cut.counts_its_nanoseconds();
                }
                if wall.seconds() < cut.seconds()
                    || (wall.seconds() == cut.seconds() && wall.nanos() <= cut.nanos())
                {
                    cut
                } else {
                    wall
                }
            }
        };
        Self { instant, pinned: false }
    }

    /// A pinned statement instant (`SET CLOCK_TIME`) is used as given and never floored.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.fixed(), out.clock() == instant))]
    pub const fn pinned(instant: Instant) -> Self {
        Self { instant, pinned: true }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.clock()))]
    pub const fn as_instant(self) -> Instant {
        self.instant
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.fixed()))]
    pub const fn is_pinned(self) -> bool {
        self.pinned
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;
    use rtdb_value::timestamp::Timestamp;

    #[test]
    fn observation_respects_both_sides_of_the_last_microsecond_before_the_epoch() {
        let floor = Timestamp(-1);
        let cut = Instant::from(floor);
        let before = Instant::new(-1, 999_998_999).unwrap();
        let after = Instant::new(-1, 999_999_001).unwrap();
        for (wall, expected) in [(before, cut), (cut, cut), (after, after), (Instant::default(), Instant::default())] {
            let observed = StatementInstant::observed_instant(wall, Some(floor));
            assert!(!observed.is_pinned());
            assert_eq!(observed.as_instant(), expected);
            assert_eq!(StatementInstant::observed_instant(wall, None).as_instant(), wall);
            let pinned = StatementInstant::pinned(wall);
            assert!(pinned.is_pinned());
            assert_eq!(pinned.as_instant(), wall);
        }
    }
}
