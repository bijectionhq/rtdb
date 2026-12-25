//! When a delivery window is open and how much of it is left. All times are nanoseconds. Verus area `delivery_window`.
//!
//! A window has up to three parts, each on a clock of its own: the scheduling clock, which stands still while the host is
//! suspended, the wall clock, which can be stepped back, and the clock that counts a suspend. The window is open only while
//! each part is.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The part of a window on the clock that counts a suspend: open from `from` until just before `until`. That clock starts
/// again with the host, so a reading below `from` is of another boot.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) struct Span {
    pub from: u128,
    pub until: u128,
}

#[cfg(verus_keep_ghost)]
verus! {

impl Span {
    pub(crate) open spec fn open_at(self, now: u128) -> bool { self.from <= now < self.until }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Span {
    /// The part that no clock reading opens.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures forall|now: u128| !#[trigger] out.open_at(now)))]
    pub(crate) fn closed() -> Self { Self { from: 0, until: 0 } }

    /// The part from `now` on for `allowance`. None past the end of the clock.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out matches Some(span) ==> span.from == now && span.until == now + allowance,
        out is None ==> now + allowance > u128::MAX,
    ))]
    pub(crate) fn starting(now: u128, allowance: u128) -> Option<Self> {
        if allowance <= u128::MAX - now { Some(Self { from: now, until: now + allowance }) } else { None }
    }

    /// The part in which both are open. Without a common clock (`shared`) nothing orders them, and none is.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        forall|now: u128| #[trigger] out.open_at(now) <==> shared && self.open_at(now) && other.open_at(now),
        shared ==> out.until <= self.until && out.until <= other.until,
    ))]
    pub(crate) fn overlap(self, other: Self, shared: bool) -> Self {
        if !shared { return Self::closed(); }
        Self {
            from: if self.from < other.from { other.from } else { self.from },
            until: if self.until < other.until { self.until } else { other.until },
        }
    }

    /// What is left at `now`, or none if the part is not open.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Some <==> self.open_at(now),
        out matches Some(left) ==> left == self.until - now,
    ))]
    pub(crate) fn left(self, now: u128) -> Option<u128> {
        if self.from <= now && now < self.until { Some(self.until - now) } else { None }
    }
}

/// What a window still leaves, or none once any part has ended. `sampled_before`: the scheduling clock is not behind the
/// sample that the window began with. `tick` and `wall` are what their parts leave, none if the part has ended; a window
/// without a wall clock has no `wall` part. `suspend` is what the part leaves that counts a suspend: a host that cannot
/// count one has none, and delivers nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(left) ==> {
        &&& 0 < left
        &&& sampled_before
        &&& (tick matches Some(tick) && left <= tick)
        &&& (wall matches Some(part) ==> (part matches Some(wall) && left <= wall))
        &&& (suspend matches Some(suspend) && left <= suspend)
    },
    out is None ==> {
        ||| !sampled_before
        ||| !(tick matches Some(tick) && 0 < tick)
        ||| (wall matches Some(part) && !(part matches Some(wall) && 0 < wall))
        ||| !(suspend matches Some(suspend) && 0 < suspend)
    },
))]
pub(crate) fn time_left(sampled_before: bool, tick: Option<u128>, wall: Option<Option<u128>>, suspend: Option<u128>) -> Option<u128> {
    if !sampled_before { return None; }
    let (Some(tick), Some(suspend)) = (tick, suspend) else { return None; };
    let both = if tick < suspend { tick } else { suspend };
    let left = match wall {
        None => both,
        Some(None) => return None,
        Some(Some(wall)) => if wall < both { wall } else { both },
    };
    if left == 0 { None } else { Some(left) }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_window_is_open_only_while_each_part_is() {
        assert_eq!(time_left(true, Some(5), Some(Some(3)), Some(9)), Some(3));
        assert_eq!(time_left(true, Some(5), None, Some(4)), Some(4));
        for ended in [
            time_left(false, Some(5), None, Some(4)),
            time_left(true, None, None, Some(4)),
            time_left(true, Some(0), None, Some(4)),
            time_left(true, Some(5), Some(None), Some(4)),
            time_left(true, Some(5), Some(Some(0)), Some(4)),
            time_left(true, Some(5), Some(Some(3)), None),
        ] {
            assert_eq!(ended, None);
        }
    }

    #[test]
    fn two_parts_overlap_only_on_one_clock() {
        let (a, b) = (Span::starting(5, 10).unwrap(), Span::starting(8, 20).unwrap());
        assert_eq!(a.overlap(b, true), Span { from: 8, until: 15 });
        assert_eq!(a.overlap(b, false), Span::closed());
        assert_eq!((a.left(4), a.left(5), a.left(14), a.left(15)), (None, Some(10), Some(1), None));
        assert_eq!(Span::closed().left(0), None);
        assert_eq!(Span::starting(u128::MAX, 1), None);
    }
}
