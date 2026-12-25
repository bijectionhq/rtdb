//! Which samples of a series a reader sees.
//!
//! A sample is seen where its label is admitted, no unit of it is closed, and it has not expired. The read of an instant takes
//! the latest sample that is seen: one that is expired, erased or withheld leaves its instant empty, and the read goes on to
//! the one before it. An index judges a run of samples at once, and says no more of it than each of its samples would.
//!
//! `verification/verus/series_page` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Held {
    /// The reader may see its label.
    pub(super) admitted: bool,
    /// An erase closed one of its units.
    pub(super) closed: bool,
    pub(super) deadline: Option<i64>,
}

/// What a run of samples has in common.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Run {
    /// None where its labels differ.
    pub(super) admitted: Option<bool>,
    /// None where its units differ.
    pub(super) closed: Option<bool>,
    /// The first deadline of its samples and the last. No deadline is later than every other.
    pub(super) earliest: Option<i64>,
    pub(super) latest: Option<i64>,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Judged {
    Seen,
    Unseen,
    /// Its samples may differ, and each part of the run is judged.
    Mixed,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn lasts(deadline: Option<i64>, time: i64) -> bool { deadline matches Some(end) ==> time < end }

pub(super) open spec fn seen(sample: Held, time: i64) -> bool {
    sample.admitted && !sample.closed && lasts(sample.deadline, time)
}

/// The sample can be one of the run.
pub(super) open spec fn of_run(run: Run, sample: Held) -> bool {
    &&& run.admitted matches Some(all) ==> sample.admitted == all
    &&& run.closed matches Some(all) ==> sample.closed == all
    &&& forall|time: i64| (lasts(run.earliest, time) ==> #[trigger] lasts(sample.deadline, time))
        && (lasts(sample.deadline, time) ==> lasts(run.latest, time))
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == lasts(deadline, time)))]
pub(super) fn stands(deadline: Option<i64>, time: i64) -> bool {
    match deadline { Some(end) => time < end, None => true }
}

/// When a sample is seen no more. One that is staged with a lifetime of nothing is never seen.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures forall|time: i64| #[trigger] lasts(out, time) == (lasts(ends, time) && (after matches Some(offset) ==> 0 < offset)),
))]
pub(super) fn ends_at(ends: Option<i64>, after: Option<i64>) -> Option<i64> {
    if let Some(offset) = after {
        if offset <= 0 { return Some(i64::MIN); }
    }
    ends
}

/// The first of two deadlines: both samples stand until then.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures forall|time: i64| #[trigger] lasts(out, time) == (lasts(a, time) && lasts(b, time)),
))]
pub(super) fn first_end(a: Option<i64>, b: Option<i64>) -> Option<i64> {
    match (a, b) {
        (Some(left), Some(right)) => Some(if left < right { left } else { right }),
        (Some(left), None) => Some(left),
        (None, right) => right,
    }
}

/// The last of two deadlines: one of the samples stands until then.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures forall|time: i64| #[trigger] lasts(out, time) == (lasts(a, time) || lasts(b, time)),
))]
pub(super) fn last_end(a: Option<i64>, b: Option<i64>) -> Option<i64> {
    match (a, b) {
        (Some(left), Some(right)) => Some(if left < right { right } else { left }),
        _ => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == seen(sample, time)))]
pub(super) fn sees(sample: Held, time: i64) -> bool { sample.admitted && !sample.closed && stands(sample.deadline, time) }

/// What a reader sees of a whole run.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        Judged::Seen => forall|sample: Held| #[trigger] of_run(run, sample) ==> seen(sample, time),
        Judged::Unseen => forall|sample: Held| #[trigger] of_run(run, sample) ==> !seen(sample, time),
        // One sample is never mixed, so the parts of a run come to an end.
        Judged::Mixed => run.admitted is None || run.closed is None || run.earliest != run.latest,
    },
))]
pub(super) fn judged(run: Run, time: i64) -> Judged {
    if !stands(run.latest, time) || matches!(run.admitted, Some(false)) || matches!(run.closed, Some(true)) { return Judged::Unseen; }
    if run.admitted.is_none() || run.closed.is_none() || !stands(run.earliest, time) { return Judged::Mixed; }
    Judged::Seen
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_run_says_what_each_of_its_samples_says() {
        let ends = [None, Some(i64::MIN), Some(4), Some(5), Some(9)];
        for a in ends {
            for b in ends {
                for admitted in [true, false] {
                    for closed in [true, false] {
                        let run = Run { admitted: Some(admitted), closed: Some(closed), earliest: first_end(a, b), latest: last_end(a, b) };
                        let each = [a, b].map(|deadline| sees(Held { admitted, closed, deadline }, 4));
                        let whole = match each { [true, true] => Judged::Seen, [false, false] => Judged::Unseen, _ => Judged::Mixed };
                        assert_eq!(judged(run, 4), whole, "{a:?} {b:?}");
                    }
                }
            }
        }
        let run = Run { admitted: None, closed: Some(false), earliest: None, latest: None };
        assert_eq!([judged(run, 0), judged(Run { closed: Some(true), ..run }, 0)], [Judged::Mixed, Judged::Unseen]);
    }

    #[test]
    fn a_lifetime_of_nothing_is_never_seen() {
        assert_eq!([ends_at(Some(7), None), ends_at(None, Some(3)), ends_at(None, Some(0))], [Some(7), None, Some(i64::MIN)]);
        assert!(!stands(ends_at(None, Some(-1)), i64::MIN) && stands(Some(5), 4) && !stands(Some(5), 5));
    }
}
