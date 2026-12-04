//! The writer tick's deadline queue (IDEAL L9): each database this node writes waits in it at its own next deadline,
//! and the tick visits only the databases due, so the work it does per second grows with the databases due, never with
//! the databases held.

use std::collections::BTreeSet;
use std::time::Duration;

use tokio::time::Instant;

/// The shortest wait the tick schedules, so that a database whose chores keep failing is not visited in a spin.
pub(crate) const MIN_TICK: Duration = Duration::from_millis(100);

/// Passive: the keys due, ordered by deadline. Each key's deadline lives on its owner, in the slot passed with it,
/// which the queue keeps in step: a key is queued exactly when its slot is `Some`, at the instant the slot holds.
#[derive(Debug)]
pub(crate) struct Deadlines<K> {
    order: BTreeSet<(Instant, K)>,
}

impl<K> Default for Deadlines<K> {
    fn default() -> Self { Self { order: BTreeSet::new() } }
}

impl<K: Ord + Copy> Deadlines<K> {
    /// Queues `key` at `at`, unless its slot already holds an earlier deadline. Answers whether `at` became the
    /// queue's earliest, which the tick must wake for.
    pub(crate) fn schedule(&mut self, key: K, slot: &mut Option<Instant>, at: Instant) -> bool {
        if let Some(current) = *slot {
            if current <= at { return false; }
            self.order.remove(&(current, key));
        }
        *slot = Some(at);
        self.order.insert((at, key));
        self.order.first() == Some(&(at, key))
    }

    pub(crate) fn unschedule(&mut self, key: K, slot: &mut Option<Instant>) {
        if let Some(current) = slot.take() {
            self.order.remove(&(current, key));
        }
    }

    /// The earliest deadline queued.
    pub(crate) fn next(&self) -> Option<Instant> { self.order.first().map(|(at, _)| *at) }

    /// Dequeues every key due by `now`, earliest first; their slots are left for the caller to clear. Reads no key
    /// that is not due.
    pub(crate) fn take_due(&mut self, now: Instant) -> Vec<K> {
        let mut due = Vec::new();
        while let Some(&(at, key)) = self.order.first() {
            if at > now { break; }
            self.order.pop_first();
            due.push(key);
        }
        due
    }
}

/// What a visit to a written database left, for its next deadline.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Left {
    /// A chore failed, or more may be owed: visit again within a tick.
    pub again: bool,
    /// When the database last appended; the keeper witness of that append comes due β later.
    pub appended: Option<Instant>,
    /// When the database is next due to park, if idle parking parks it.
    pub park: Option<Instant>,
    /// When its writer's segment comes due to roll by its age (`SeatStatus::roll_due`), if the visit could read it.
    pub roll: Option<Instant>,
}

/// The next deadline of a database a visit `left` at `now`: within a tick when it wants one, else the earliest of its
/// witness coming due, its segment's roll and its park. A database that parks on no timer here is visited every
/// `quiet` in its place, so no held database goes longer than its park or `quiet` without a visit.
pub(crate) fn next_visit(now: Instant, left: Left, tick: Duration, beta: Duration, quiet: Duration) -> Instant {
    if left.again { return now + tick.max(MIN_TICK); }
    let witness = left.appended.map(|at| at + beta).filter(|due| now < *due + tick);
    let idle = left.park.unwrap_or(now + quiet);
    [witness, left.roll].into_iter().flatten().fold(idle, Instant::min).max(now + MIN_TICK)
}

#[cfg(test)]
mod tests {
    use super::*;

    const SECOND: Duration = Duration::from_secs(1);

    /// Visits drain `queue` at each due deadline for `span`, counting every key a visit reads; a visited key is
    /// queued again `every` later.
    fn visits(queue: &mut Deadlines<usize>, slots: &mut [Option<Instant>], start: Instant, span: Duration, every: impl Fn(usize) -> Duration) -> usize {
        let mut visited = 0;
        let mut now = start;
        while let Some(at) = queue.next().filter(|at| *at <= start + span) {
            now = now.max(at);
            for key in queue.take_due(now) {
                visited += 1;
                slots[key] = None;
                queue.schedule(key, &mut slots[key], now + every(key));
            }
        }
        visited
    }

    #[test]
    fn a_tick_over_many_idle_databases_visits_only_those_due() {
        let start = Instant::now();
        let held = 10_000;
        let mut queue = Deadlines::default();
        let mut slots = vec![None; held];
        for key in 0..held {
            let at = if key < 3 { start + SECOND } else { start + Duration::from_secs(300) };
            assert_eq!(queue.schedule(key, &mut slots[key], at), key == 0, "only the first key queued is the earliest");
        }
        assert!(queue.take_due(start).is_empty(), "nothing is due before its deadline");
        assert_eq!(queue.take_due(start + SECOND), vec![0, 1, 2], "the tick reads the three due, not the 10,000 held");
        assert_eq!(queue.next(), Some(start + Duration::from_secs(300)));
    }

    #[test]
    fn an_hour_of_three_active_databases_among_ten_thousand_idle_costs_visits_of_the_active_ones_alone() {
        let start = Instant::now();
        let held = 10_000;
        let mut queue = Deadlines::default();
        let mut slots = vec![None; held];
        for key in 0..held {
            queue.schedule(key, &mut slots[key], start + if key < 3 { SECOND } else { Duration::from_secs(7_200) });
        }
        let visited = visits(&mut queue, &mut slots, start, Duration::from_secs(3_600), |_| SECOND);
        assert_eq!(visited, 3 * 3_600, "a visit per active database per second, none for the idle ones");
    }

    #[test]
    fn an_earlier_deadline_replaces_a_later_one_and_a_later_one_never_replaces_an_earlier() {
        let start = Instant::now();
        let mut queue = Deadlines::default();
        let mut slot = None;
        assert!(queue.schedule(7, &mut slot, start + 10 * SECOND));
        assert!(!queue.schedule(7, &mut slot, start + 20 * SECOND));
        assert_eq!(slot, Some(start + 10 * SECOND));
        assert!(queue.schedule(7, &mut slot, start + SECOND));
        assert_eq!(queue.take_due(start + 10 * SECOND), vec![7], "queued once, at its earliest deadline");
        let mut slot = None;
        queue.schedule(8, &mut slot, start);
        queue.unschedule(8, &mut slot);
        assert_eq!((slot, queue.next()), (None, None));
    }

    fn idle() -> Left { Left { again: false, appended: None, park: None, roll: None } }

    #[test]
    fn an_idle_database_is_next_visited_at_its_park_and_not_before() {
        let now = Instant::now();
        let park = now + Duration::from_secs(300);
        let quiet = Duration::from_secs(60);
        assert_eq!(next_visit(now, Left { park: Some(park), ..idle() }, SECOND, SECOND, quiet), park);
        assert_eq!(next_visit(now, idle(), SECOND, SECOND, quiet), now + quiet, "a database that parks on no timer is visited every quiet");
        let long_ago = Left { appended: Some(now), park: Some(park), ..idle() };
        assert_eq!(next_visit(now + quiet, long_ago, SECOND, SECOND, quiet), park, "a witness long folded asks for nothing");
    }

    #[test]
    fn an_append_is_visited_when_its_witness_comes_due_and_a_failed_chore_within_a_tick() {
        let now = Instant::now();
        let park = now + Duration::from_secs(300);
        let quiet = Duration::from_secs(60);
        let beta = Duration::from_millis(500);
        let appended = Left { appended: Some(now), park: Some(park), ..idle() };
        assert_eq!(next_visit(now, appended, SECOND, beta, quiet), now + beta);
        let late = now + beta + Duration::from_millis(10);
        assert_eq!(next_visit(late, appended, SECOND, beta, quiet), late + MIN_TICK, "a witness that just came due is looked at again");
        assert_eq!(next_visit(now, Left { again: true, ..appended }, SECOND, beta, quiet), now + SECOND);
    }

    #[test]
    fn an_idle_segment_is_visited_when_it_comes_due_to_roll() {
        let now = Instant::now();
        let quiet = Duration::from_secs(60);
        let roll = now + Duration::from_secs(10);
        assert_eq!(next_visit(now, Left { roll: Some(roll), park: Some(now + Duration::from_secs(300)), ..idle() }, SECOND, SECOND, quiet), roll);
        assert_eq!(next_visit(now, Left { roll: Some(roll), ..idle() }, SECOND, SECOND, quiet), roll, "before the quiet visit");
        let late = now + Duration::from_secs(3_600);
        assert_eq!(next_visit(now, Left { roll: Some(late), ..idle() }, SECOND, SECOND, quiet), now + quiet, "the quiet visit comes first");
    }

    /// Every held database stays queued no further ahead than its park or the quiet visit, whatever else it owes:
    /// the bound within which a visit sees an obligation that appeared with no append, such as a revocation a read's
    /// ledger refresh found.
    #[test]
    fn no_held_database_waits_past_its_park_or_the_quiet_visit() {
        let now = Instant::now();
        let quiet = Duration::from_secs(60);
        let park = now + Duration::from_secs(300);
        let far = now + Duration::from_secs(86_400);
        for left in [
            Left { park: Some(park), roll: Some(far), ..idle() },
            Left { park: None, roll: Some(far), appended: Some(now), ..idle() },
            Left { park: None, roll: None, ..idle() },
        ] {
            let bound = left.park.unwrap_or(now + quiet);
            assert!(next_visit(now, left, SECOND, SECOND, quiet) <= bound, "{left:?}");
        }
    }
}
