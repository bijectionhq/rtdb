//! How the keeper time evidence of one append joins what earlier appends showed.
//!
//! A keeper's clock may lag another's, so a later quorum can read an earlier instant. The lower end of the raw readings
//! never falls for that (`joined`), and the upper end never lies below it. The upper end of a widened witness covers every
//! reading of its round, each moved later by the most that its clock may be behind (`raised`, taken once per reading from
//! the witness's own lower end). A round of `KeeperTime` meets the floor that an earlier round left (`floor`), and its upper
//! end rises to that floor (`enclosing`).
//!
//! One law holds for all of them: a reported bound is never tighter than what the evidence shows. A floor is one that some
//! round read, so its span ended at or after it, and an upper end is at or above every one that the evidence gave.
//!
//! A time that becomes a commit time has a second law, since what is stored never falls again: with at most one wrong clock,
//! the keepers' or this host's, it lies no further past the true time than what the keepers signed and one limit allow. A
//! round's upper end and the ceiling of an append are both held to it (`taken`, `in_reach`), from the last instant that is known to have
//! passed (`reference`, `carried`). The offset of this host's clock is learned from appends and refusals under the same limit
//! (`shown`, `learned`).
//!
//! `verification/verus/witness_floor` mounts this file. Lean `RecordedTime.keeperAdvance` is the rule of `floor` and
//! `enclosing`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
    /// A reading `at` of a clock that may be `behind` microseconds late, moved later by that much. A bound past the signed
    /// range counts as its end, and so does an instant past it.
    pub open spec fn latest(at: i64, behind: u64) -> int {
        let most = if behind > i64::MAX { i64::MAX as int } else { behind as int };
        if at + most > i64::MAX { i64::MAX as int } else { at + most }
    }

    /// The floor of a round that read `fresh`, met with the floor an earlier round left.
    // lean-link: keeper_advance = RTDB.System.Assumptions.keeperAdvance
    pub open spec fn merged(retained: Option<int>, fresh: int) -> int {
        match retained {
            Some(prior) => if prior >= fresh { prior } else { fresh },
            None => fresh,
        }
    }

    /// The upper end of a round whose floor is `lower`.
    // lean-link: keeper_advance = RTDB.System.Assumptions.keeperAdvance
    pub open spec fn enclosed(lower: int, upper: int) -> int {
        if upper >= lower { upper } else { lower }
    }

    /// The floor that an earlier round left, if its clock policy covers the one asked for.
    pub open spec fn usable(held: Option<i64>, covers: bool) -> Option<int> {
        match held {
            Some(prior) if covers => Some(prior as int),
            _ => None,
        }
    }

    /// The instant `known` after `passed` microseconds, or the end of the signed range.
    pub open spec fn later(known: int, passed: int) -> int {
        if known + passed > i64::MAX { i64::MAX as int } else { known + passed }
    }

    /// How far a clock that read `at` is ahead of one that read `local`.
    pub open spec fn beyond(at: int, local: int) -> int {
        if at > local { at - local } else { 0 }
    }

    pub open spec fn measured(at: int, local: int) -> int {
        let gap = beyond(at, local);
        if gap > i64::MAX { i64::MAX as int } else { gap }
    }

    /// The offset that an accepted append shows: the least reading of its quorum in full, since a right clock read no less,
    /// and the greatest, which one wrong clock decides, up to `usual`.
    pub open spec fn offset_of(local: int, lo: int, hi: int, usual: int) -> int {
        let most = if beyond(hi, local) > usual { usual } else { beyond(hi, local) };
        if beyond(lo, local) > most { beyond(lo, local) } else { most }
    }

    /// The bounds `(lower, upper)` are true of a span that began at `began` and ended at `ended`.
    pub open spec fn bounds(span: (i64, i64), began: int, ended: int) -> bool {
        span.0 <= ended && began <= span.1
    }
}

/// The span `(lo, hi)` of the raw readings after an append whose quorum read `now`, where the appends before it showed
/// `held`: `lo` is the later of the two, and `hi` is the new one unless it lies below `lo`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        held is None ==> out == now,
        held matches Some(held) ==> {
            &&& out.0 == if held.0 > now.0 { held.0 } else { now.0 }
            &&& out.1 == if now.1 > out.0 { now.1 } else { out.0 }
        },
))]
pub fn joined(held: Option<(i64, i64)>, now: (i64, i64)) -> (i64, i64) {
    match held {
        None => now,
        Some((floor, _)) => {
            let lo = if floor > now.0 { floor } else { now.0 };
            (lo, if now.1 > lo { now.1 } else { lo })
        }
    }
}

/// The floor of a round that read `fresh`, where an earlier round left `held` under a policy that `covers` the one asked
/// for or not, and whether `held` stays the retained floor. A floor under a narrower policy says nothing here.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.0 == merged(usable(held, covers), fresh as int),
        out.1 <==> (usable(held, covers) matches Some(prior) && prior >= fresh),
))]
pub fn floor(held: Option<i64>, covers: bool, fresh: i64) -> (i64, bool) {
    match held {
        Some(prior) if covers && prior >= fresh => (prior, true),
        _ => (fresh, false),
    }
}

/// The upper end of a round whose floor is `lower`. Every span of the round began at or before `upper`, so a later end stays
/// true of them.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == enclosed(lower as int, upper as int)))]
pub fn enclosing(lower: i64, upper: i64) -> i64 {
    if upper >= lower { upper } else { lower }
}

/// The upper end `held` after one more reading `at` of a clock that may be `behind` microseconds late.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out >= held,
        out >= latest(at, behind),
        out == held || out == latest(at, behind),
))]
pub fn raised(held: i64, at: i64, behind: u64) -> i64 {
    let most = if behind > i64::MAX as u64 { i64::MAX } else { behind as i64 };
    let end = if at > i64::MAX - most { i64::MAX } else { at + most };
    if end > held { end } else { held }
}

/// What a writer does with the time that it was told.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Taken {
    /// It may become a commit time, as it was told.
    Time,
    /// The keepers told none: too few answered, or their signed bounds do not meet. Another round may tell it.
    Unknown,
    /// It lies past `reach`, the last instant that a right clock can tell now. More than one clock is wrong.
    Beyond { reach: i64 },
}

/// The instant `known` after `passed` microseconds.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == later(known as int, passed as int)))]
pub fn carried(known: i64, passed: u64) -> i64 {
    let at = known as i128 + passed as i128;
    if at > i64::MAX as i128 { i64::MAX } else { at as i64 }
}

/// Whether the time `told` may become a commit time at `now`, an instant that is known to have passed. Nothing brings a
/// stored time down again, so one that lies more than `most` past `now` is refused, and never cut to fit.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == match told {
            None => Taken::Unknown,
            Some(at) => if at <= later(now as int, most as int) {
                Taken::Time
            } else {
                Taken::Beyond { reach: later(now as int, most as int) as i64 }
            },
        },
))]
pub fn taken(told: Option<i64>, now: i64, most: u64) -> Taken {
    let reach = carried(now, most);
    match told {
        None => Taken::Unknown,
        Some(at) => if at <= reach { Taken::Time } else { Taken::Beyond { reach } },
    }
}

/// How long ago an instant was read, by this host's clock that counts through a suspend: the least and the most time that
/// can have passed, since that clock may run fast or slow.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Waited {
    pub least: u64,
    pub most: u64,
}

/// The instant that a round is held against, where the last round read `last` and this host's wall clock reads `wall`: the
/// later of the two. A pause that no clock of this host counts leaves the first too early for good, and the wall is set again
/// after it. So a time that lies too far needs wrong keepers and a wrong wall together.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match last {
        None => wall as int,
        Some((at, waited)) => if later(at as int, waited.most as int) >= wall {
            later(at as int, waited.most as int)
        } else {
            wall as int
        },
    },
))]
pub fn reference(last: Option<(i64, Waited)>, wall: i64) -> i64 {
    match last {
        None => wall,
        Some((at, waited)) => {
            let passed = carried(at, waited.most);
            if passed >= wall { passed } else { wall }
        }
    }
}

/// Whether this host's own clock may propose the time `at`, where the last round read `known`. The shortest wait counts, so a
/// host clock that runs fast moves the limit nowhere. A round that may be older than `old` vouches for nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (waited.most <= old && at <= later(later(known as int, waited.least as int), most as int)),
))]
pub fn in_reach(at: i64, known: i64, waited: Waited, most: u64, old: u64) -> bool {
    waited.most <= old && at <= carried(carried(known, waited.least), most)
}

/// The time that ends what lapses here, where this host's wall clock reads `wall` and the last round read `known`: the wall,
/// or the instant that has passed for certain where the wall lies before it or more than `most` beyond it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures ({
        let passed = later(known as int, waited.least as int);
        out == if passed <= wall && wall <= later(passed, most as int) { wall as int } else { passed }
    }),
))]
pub fn vouched(wall: i64, known: i64, waited: Waited, most: u64) -> i64 {
    let passed = carried(known, waited.least);
    if passed <= wall && wall <= carried(passed, most) { wall } else { passed }
}

/// How far the keepers' clocks are ahead of this host's, which read `local`, after an append that they accepted with the
/// readings `lo` to `hi`. `None` where it is more than `most`: this host's clock proposes no commit time then.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires usual <= most, most <= i64::MAX,
    ensures out == if offset_of(local as int, lo as int, hi as int, usual as int) <= most {
        Some(offset_of(local as int, lo as int, hi as int, usual as int) as i64)
    } else {
        None::<i64>
    },
))]
pub fn shown(local: i64, lo: i64, hi: i64, usual: u64, most: u64) -> Option<i64> {
    let least = ahead(lo, local);
    let furthest = ahead(hi, local);
    let furthest = if furthest > usual as i128 { usual as i128 } else { furthest };
    let offset = if least > furthest { least } else { furthest };
    if offset <= most as i128 { Some(offset as i64) } else { None }
}

/// The offset after all keepers refused an append because their clocks were past its ceiling, `wall` by a quorum of them:
/// a `margin` more than what they told. `None` where they are more than `most` ahead.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires margin <= i64::MAX - most, most <= i64::MAX,
    ensures out == if beyond(wall as int, local as int) <= most {
        Some((beyond(wall as int, local as int) + margin) as i64)
    } else {
        None::<i64>
    },
))]
pub fn learned(local: i64, wall: i64, margin: u64, most: u64) -> Option<i64> {
    let ahead = ahead(wall, local);
    if ahead <= most as i128 { Some((ahead + margin as i128) as i64) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == beyond(at as int, local as int)))]
fn ahead(at: i64, local: i64) -> i128 {
    if at > local { at as i128 - local as i128 } else { 0 }
}

/// The least error of the wall clock that explains one round, in microseconds.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct WallError {
    pub behind_us: i64,
    pub ahead_us: i64,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out >= 0,
        out == if at as int - local as int > i64::MAX { i64::MAX as int }
            else { beyond(at as int, local as int) },
))]
fn distance(at: i64, local: i64) -> i64 {
    let gap = ahead(at, local);
    if gap > i64::MAX as i128 { i64::MAX } else { gap as i64 }
}

/// A wall behind the earliest possible end or ahead of the latest possible start has a measurable error.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.behind_us == measured(earliest_end as int, after as int),
        out.ahead_us == measured(before as int, latest_begin as int),
))]
pub fn wall_error(before: i64, after: i64, earliest_end: i64, latest_begin: i64) -> WallError {
    WallError {
        behind_us: distance(earliest_end, after),
        ahead_us: distance(before, latest_begin),
    }
}

/// A keeper round counts a slow clock each time, but reports it only once per run.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Lag {
    WithinLimit,
    First,
    Continuing,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is WithinLimit <==> behind <= limit,
        out is First <==> behind > limit && previous <= limit,
        out is Continuing <==> behind > limit && previous > limit,
))]
pub fn lag(previous: i64, behind: i64, limit: i64) -> Lag {
    if behind <= limit { Lag::WithinLimit }
    else if previous <= limit { Lag::First }
    else { Lag::Continuing }
}

/// Neither sample can be published while one counter still carries its initial value.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> behind_us != unread && ahead_us != unread,
        out matches Some(error) ==> error.behind_us == behind_us && error.ahead_us == ahead_us,
))]
pub fn reading(behind_us: i64, ahead_us: i64, unread: i64) -> Option<WallError> {
    if behind_us == unread || ahead_us == unread { None }
    else { Some(WallError { behind_us, ahead_us }) }
}

#[cfg(test)]
mod tests {
    use super::*;

    const LIMIT: u64 = 600_000_000;
    const YEAR: i64 = 365 * 86_400 * 1_000_000;

    #[test]
    fn a_slow_clock_is_reported_again_only_after_recovery() {
        assert_eq!(lag(-1, 11, 10), Lag::First);
        assert_eq!(lag(11, 12, 10), Lag::Continuing);
        assert_eq!(lag(12, 10, 10), Lag::WithinLimit);
        assert_eq!(lag(10, 11, 10), Lag::First);
        assert_eq!(reading(-1, 0, -1), None);
        assert_eq!(reading(0, -1, -1), None);
        assert_eq!(reading(0, 3, -1), Some(WallError { behind_us: 0, ahead_us: 3 }));
    }

    #[test]
    fn a_time_is_taken_up_to_the_limit_and_never_cut() {
        assert_eq!(taken(Some(LIMIT as i64 + 7), 7, LIMIT), Taken::Time);
        assert_eq!(taken(Some(LIMIT as i64 + 8), 7, LIMIT), Taken::Beyond { reach: LIMIT as i64 + 7 });
        assert_eq!(taken(None, 7, LIMIT), Taken::Unknown);
        assert_eq!(taken(Some(i64::MAX), i64::MAX - 1, LIMIT), Taken::Time);
    }

    #[test]
    fn the_wall_ends_a_lapse_only_near_the_known_instant() {
        let waited = Waited { least: 2, most: 4 };
        assert_eq!(vouched(LIMIT as i64 + 7, 5, waited, LIMIT), LIMIT as i64 + 7);
        assert_eq!(vouched(LIMIT as i64 + 8, 5, waited, LIMIT), 7);
        assert_eq!(vouched(YEAR, 5, waited, LIMIT), 7);
        assert_eq!(vouched(3, 5, waited, LIMIT), 7);
    }

    #[test]
    fn a_round_is_held_against_the_later_clock() {
        let waited = Waited { least: 2, most: 4 };
        assert_eq!(reference(None, 3), 3);
        assert_eq!(reference(Some((5, waited)), 3), 9);
        assert_eq!(reference(Some((5, waited)), YEAR), YEAR);
    }

    #[test]
    fn a_host_proposes_by_the_shortest_wait_and_never_on_an_old_round() {
        let waited = Waited { least: 2, most: 4 };
        assert!(in_reach(LIMIT as i64 + 7, 5, waited, LIMIT, 4));
        assert!(!in_reach(LIMIT as i64 + 8, 5, waited, LIMIT, 4));
        assert!(!in_reach(5, 5, waited, LIMIT, 3));
    }

    #[test]
    fn the_offset_falls_again_and_one_fast_keeper_moves_it_a_second_at_most() {
        // A refused append opens a margin above what it told, and the next accepted one gives it back.
        assert_eq!(learned(1_000, 501_000, 250_000, LIMIT), Some(750_000));
        assert_eq!(shown(1_000, 1_000, 1_200, 1_000_000, LIMIT), Some(200));
        assert_eq!(shown(1_000, 1_000, 1_000 + YEAR, 1_000_000, LIMIT), Some(1_000_000));
        // A host that is behind both readings of a quorum follows them, up to the limit.
        assert_eq!(shown(0, 300_000_000, 300_000_001, 1_000_000, LIMIT), Some(300_000_000));
        assert_eq!(shown(0, LIMIT as i64 + 1, LIMIT as i64 + 1, 1_000_000, LIMIT), None);
        assert_eq!(learned(0, YEAR, 250_000, LIMIT), None);
        assert_eq!(learned(5_000, 1_000, 250_000, LIMIT), Some(250_000));
    }
}
