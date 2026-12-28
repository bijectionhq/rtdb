//! A writer whose node cannot use its segment keys. The node keeps the seat, asks the ranked successor whether it can use
//! its keys, and hands the database over only on a proof ([`key_act`] decides each step). A node that leaves asks at once.

#[path = "key_watch_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod key_watch_step;
use key_watch_step as step;

use std::{collections::BTreeMap, time::Duration};

use futures::StreamExt;
use bijection_effects::Tick;
use {logkeeper_primitives::{KEY_WATCH, L_KEY}, logkeeper_contract::SegmentId};
use rtdb_cell_membership::{dispatch::DispatchBudget, membership::WriterPeer};
use rtdb_observe::Incident;
use rtdb_store::register::Db;
use rtdb_storage_encoding::coord::DatabaseId;
use rtdb_value::error::{Anomaly, Code, Result};
use tokio_util::sync::CancellationToken;

use super::{mover::{Mover, TAKEOVER_WITHIN}, wait_step};
use crate::lifecycle::{acts::MoveFenceTarget, dispatch_unavailable, succession::{KeyAct, KeyQuestion, key_act}};
use rtdb_cell_registers::passes::{Due, Job, run_job};
use crate::passes::stopped_by;
use crate::peer::{Answer, ProbeKeys, Request};

/// How long a node's own tests of its segment keys fail before it asks the successor, and the least time between two
/// questions for one database.
///
/// It is as long as a key copy can stay in memory after its last proof, so a key home that is away for less moves nothing.
/// It is no shorter than one whole move, so a database is never asked about while an earlier answer can still move it.
pub(super) const SEAT_WITHOUT_KEY_FOR: Duration = L_KEY.saturating_add(KEY_WATCH);
const _: () = assert!(SEAT_WITHOUT_KEY_FOR.as_nanos() >= L_KEY.as_nanos() + KEY_WATCH.as_nanos());
const _: () = assert!(SEAT_WITHOUT_KEY_FOR.as_nanos() >= TAKEOVER_WITHIN.as_nanos());

/// How long a node remembers that it gave a database away for want of a key.
const MOVES_COUNTED_FOR: Duration = Duration::from_secs(24 * 60 * 60);

/// The wait before the next question after `moves` moves within [`MOVES_COUNTED_FOR`]: twice as long for each.
///
/// Two nodes whose keys fail in turn would otherwise pass a database back and forth for ever. The waits of one node are
/// sums of a doubling series, so it gives a database away at most eleven times within a day.
fn wait_after(moves: usize) -> Duration {
    Duration::from_micros(wait_step::move_wait(micros(SEAT_WITHOUT_KEY_FOR), moves))
}

/// How often a node tests its keys for the seats that are in doubt.
///
/// After tests in a row with the same outcome the wait before the next one is twice as long each time, and never longer than
/// the wait before a question. The first waits add up to [`SEAT_WITHOUT_KEY_FOR`], so the test that finds a question due comes
/// no later for it.
const LOOK_EVERY: Duration = Duration::from_secs(5);
/// How long one own test may take. A slower one has failed.
const OWN_KEYS_WITHIN: Duration = Duration::from_secs(5);
/// How long a node that leaves waits before it asks. Its database loses this writer in any case.
const LEAVING_WAITS_US: u64 = 0;
/// How many seats one look tests, all at once and the longest untested first. It bounds what a node asks of the key home
/// when very many of its writers owe a roll together, as after an outage of that key home.
const TESTS_A_LOOK: usize = 64;
/// How many questions and moves run at once.
pub(super) const QUESTIONS_AT_ONCE: usize = 16;

/// Seats that this node kept although it cannot use its segment keys, because no successor proved that it can or because the
/// longer wait after earlier moves still runs.
pub const SEAT_WITHOUT_KEY_TOTAL: &str = "rtdb_seat_without_key_total";

/// Moves for want of a key by a node that had already given the same database away within the last day.
pub const SEAT_MOVED_OFTEN_TOTAL: &str = "rtdb_seat_moved_often_total";

/// Metric name and anomaly code for each series a host registers at startup.
pub const METRICS: [(&str, Code); 2] = [
    (SEAT_WITHOUT_KEY_TOTAL, rtdb_log::errors::SEGMENT_KEY_UNAVAILABLE),
    (SEAT_MOVED_OFTEN_TOTAL, rtdb_log::errors::SEGMENT_KEY_UNAVAILABLE),
];

/// A held writer and the segment whose key it needs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct KeySeat {
    pub(super) writer_epoch: u64,
    pub(super) segment: SegmentId,
}

/// What this node remembers of one database between two looks.
#[derive(Clone, Default)]
struct Doubt {
    /// The seat, and when the first of its failed tests began. `None` once a test worked.
    unread: Option<(KeySeat, Tick)>,
    /// The seat's last own test, and how many in a row had its outcome. It outlives the doubt for a while, so a writer that
    /// is refused again and again is not tested at every look.
    tested: Option<Tested>,
    /// When the last question to a successor began. It outlives the seat, so a database that comes back is not asked about
    /// again at once.
    asked: Option<Tick>,
    /// When an operator was last told that the seat stays.
    told: Option<Tick>,
    /// When this node gave the database away for want of a key, within [`MOVES_COUNTED_FOR`]. Only this node's own moves,
    /// and only since it started.
    moves: Vec<Tick>,
}

#[derive(Clone, Copy)]
struct Tested {
    seat: KeySeat,
    at: Tick,
    worked: bool,
    alike: u32,
}

impl KeySeat {
    fn same(self, other: Self) -> bool {
        step::same_seat(self.writer_epoch, self.segment.0, other.writer_epoch, other.segment.0)
    }
}

impl Doubt {
    fn retain_moves(&mut self, now: Tick) {
        self.moves.retain(|moved| {
            step::within_window(now.saturating_duration_since(*moved).as_nanos(), MOVES_COUNTED_FOR.as_nanos())
        });
    }

    fn for_seat(mut self, seat: KeySeat, now: Tick) -> Self {
        self.unread = self.unread.and_then(|failure| step::failure_for(failure.0.same(seat), failure));
        self.retain_moves(now);
        self
    }

    fn remember_without_seat(&mut self, now: Tick) -> bool {
        self.unread = None;
        self.retain_moves(now);
        let last = self.asked.max(self.tested.map(|test| test.at));
        let age = last.map(|at| now.saturating_duration_since(at).as_nanos());
        step::remember(self.moves.len(), step::recent_activity(age, SEAT_WITHOUT_KEY_FOR.as_nanos()))
    }

    fn record_test(&mut self, seat: KeySeat, at: Tick, worked: bool) {
        let last = self.tested.and_then(|last| step::streak_input(last.seat.same(seat), last.worked, last.alike));
        self.tested = Some(Tested { seat, at, worked, alike: wait_step::streak(last, worked) });
    }

    /// Whether another own test of `seat` is due at `now`.
    fn test_due(&self, seat: KeySeat, now: Tick) -> bool {
        let last = self.tested.map(|last| (last.seat.same(seat), last.alike, micros(now.saturating_duration_since(last.at))));
        wait_step::seat_due(last, micros(LOOK_EVERY), micros(SEAT_WITHOUT_KEY_FOR))
    }
}

/// The answer of `successor` that it could use its keys for one database at one head version. [`Mover::ask_successor`]
/// alone makes it and [`Mover::hand_over_proved`] uses it up, so no proof serves two moves.
struct KeyProof {
    db_id: DatabaseId,
    seat: KeySeat,
    successor: WriterPeer,
}

fn micros(duration: Duration) -> u64 { wait_step::capped_micros(duration.as_micros()) }

/// Looks at the seats in doubt until the node stops. A look treats every seat to its end before the next one begins.
pub(super) async fn watch_segment_keys(mover: &Mover, cancellation: CancellationToken) {
    run_job(KeyWatch { mover, doubts: BTreeMap::new() }, stopped_by(&cancellation, &mover.exit)).await;
}

/// The node's looks at the seats in doubt, and what each look leaves for the next.
struct KeyWatch<'a> {
    mover: &'a Mover,
    doubts: BTreeMap<DatabaseId, Doubt>,
}

impl Job for KeyWatch<'_> {
    async fn due(&mut self) -> Due {
        self.mover.dialer.monotonic().sleep(LOOK_EVERY).await;
        Due::Pass
    }

    async fn pass(&mut self) { self.mover.look_at_keys(&mut self.doubts).await; }
}

impl Mover {
    async fn look_at_keys(&self, doubts: &mut BTreeMap<DatabaseId, Doubt>) {
        // A drain already moves every database.
        if self.presence.is_draining() { return; }
        let now = self.dialer.monotonic().now();
        let seats = self.residency.seats_in_key_doubt();
        let mut looks: Vec<_> = seats.into_iter().map(|(db_id, seat)| {
            let doubt = doubts.remove(&db_id).unwrap_or_default();
            (db_id, seat, doubt.for_seat(seat, now))
        }).collect();
        // The other databases keep only what still delays a test or a question: the last ones and the moves of the last day.
        doubts.retain(|_, doubt| doubt.remember_without_seat(now));
        looks.sort_by_key(|(_, _, doubt)| doubt.tested.map(|last| last.at));
        let (due, later): (Vec<_>, Vec<_>) = looks.into_iter().partition(|(_, seat, doubt)| doubt.test_due(*seat, now));
        let mut due = due.into_iter();
        let count = step::test_count(due.len(), TESTS_A_LOOK);
        let tested: Vec<_> = due.by_ref().take(count).collect();
        doubts.extend(due.chain(later).map(|(db_id, _, doubt)| (db_id, doubt)));
        let questions = &tokio::sync::Semaphore::new(QUESTIONS_AT_ONCE);
        let looked: Vec<_> = futures::stream::iter(tested)
            .map(|(db_id, seat, doubt)| async move { (db_id, self.look_at_key(db_id, seat, doubt, questions).await) })
            .buffer_unordered(TESTS_A_LOOK)
            .collect().await;
        doubts.extend(looked);
    }

    async fn look_at_key(&self, db_id: DatabaseId, seat: KeySeat, mut doubt: Doubt, questions: &tokio::sync::Semaphore) -> Doubt {
        let clock = self.dialer.monotonic();
        let since = |from: Tick| micros(clock.now().saturating_duration_since(from));
        let (wait_us, good_us) = (micros(wait_after(doubt.moves.len())), micros(TAKEOVER_WITHIN));

        let began = clock.now();
        let worked = self.own_keys_work(db_id, seat, &DispatchBudget::within(clock, OWN_KEYS_WITHIN)).await.is_ok();
        doubt.record_test(seat, began, worked);
        if worked {
            self.residency.keys_work(db_id, seat);
            doubt.unread = None;
            return doubt;
        }
        let (_, failing_since) = *doubt.unread.get_or_insert((seat, began));
        let idle = KeyQuestion::Idle { since_us: doubt.asked.map(since) };
        if key_act(Some(since(failing_since)), idle, wait_us, good_us) != KeyAct::Ask {
            let told = doubt.told.max(doubt.asked).max(Some(failing_since));
            let delayed_us = doubt.moves.last().and(told).map(since);
            if step::delay_alarm_due(delayed_us, micros(SEAT_WITHOUT_KEY_FOR)) {
                doubt.told = Some(clock.now());
                self.alarm(db_id, format!("The next question waits longer, after {} moves within a day", doubt.moves.len()));
            }
            return doubt;
        }

        // The wait for a turn comes before the budget, and the second own test after the answer.
        let Ok(_turn) = questions.acquire().await else { return doubt };
        // The question, the second own test, the fence and the successor's seal spend this one budget, which starts before the
        // question is sent.
        let asked = clock.now();
        doubt.asked = Some(asked);
        let budget = &DispatchBudget::within(clock, TAKEOVER_WITHIN);
        let proof = self.ask_successor(db_id, seat, budget).await;
        let unread_us = match self.own_keys_work(db_id, seat, budget).await {
            Ok(()) => None,
            Err(_) => Some(since(failing_since)),
        };
        // Counted from here, the next test finds the next question due.
        doubt.record_test(seat, clock.now(), unread_us.is_none());
        let answered = KeyQuestion::Answered { proved: proof.is_ok(), age_us: since(asked) };
        match (key_act(unread_us, answered, wait_us, good_us), proof) {
            (KeyAct::Move, Ok(proof)) => {
                let successor = proof.successor.node().clone();
                // A move that fails counts too, because the seat can already be gone.
                doubt.moves.push(clock.now());
                if step::repeated_move(doubt.moves.len()) { self.moved_often(db_id, doubt.moves.len()); }
                match self.hand_over_proved(proof, budget).await {
                    Ok(()) => tracing::warn!(%db_id, %successor, "This node could not use its segment keys and handed the database to a node that can"),
                    Err(error) => self.alarm(db_id, format!("The move to {successor}, which can use the keys, failed: {}", error.code.name)),
                }
            }
            (KeyAct::Keep, _) => {
                self.residency.keys_work(db_id, seat);
                doubt.unread = None;
            }
            (_, Err(error)) => self.alarm(db_id, format!("No successor proved that it can use the keys: {}", error.code.name)),
            (_, Ok(proof)) => self.alarm(db_id, format!("The proof of {} came too late for a move", proof.successor.node())),
        }
        doubt
    }

    /// Moves a database off a node that leaves, after its ordinary move failed and the writer stayed. Answers false, and
    /// moves nothing, where this node's keys work, because then something else stopped that move.
    ///
    /// The node stops soon, so it does not wait [`SEAT_WITHOUT_KEY_FOR`] first. The rest is as in [`Self::look_at_key`]: two
    /// failed tests of its own, and between them the successor's proof. Both tests, the question and the move spend one
    /// budget of [`TAKEOVER_WITHIN`], and the end of the drain cuts it short.
    pub(super) async fn leave_without_key(&self, db_id: DatabaseId) -> Result<bool> {
        let seat = self.residency.key_seat(db_id).ok_or_else(|| no_proof("this node no longer holds the writer"))?;
        let clock = self.dialer.monotonic();
        let began = clock.now();
        let since_began = || micros(clock.now().saturating_duration_since(began));
        let budget = &DispatchBudget::within(clock, TAKEOVER_WITHIN);
        if self.own_keys_work(db_id, seat, budget).await.is_ok() { return Ok(false); }
        let proof = self.ask_successor(db_id, seat, budget).await;
        let unread_us = self.own_keys_work(db_id, seat, budget).await.err().map(|_| since_began());
        let answered = KeyQuestion::Answered { proved: proof.is_ok(), age_us: since_began() };
        match (key_act(unread_us, answered, LEAVING_WAITS_US, micros(TAKEOVER_WITHIN)), proof) {
            (KeyAct::Move, Ok(proof)) => self.hand_over_proved(proof, budget).await.map(|()| true),
            (KeyAct::Keep, _) => Ok(false),
            (_, Err(error)) => Err(error),
            (_, Ok(_)) => Err(no_proof("the proof came too late for a move")),
        }
    }

    /// The writer stays where it is, and an operator is told: once for each question, so the count rises while it lasts.
    /// `detail` is logged, so it names an error by its code only: the text can come from another node or from the writer.
    fn alarm(&self, db_id: DatabaseId, detail: String) {
        tracing::error!(%db_id, detail, "This node writes the database and cannot use its segment keys");
        self.residency.incidents().record(
            Incident::new(SEAT_WITHOUT_KEY_TOTAL, rtdb_log::errors::SEGMENT_KEY_UNAVAILABLE.name, detail).with_database(db_id.to_string()),
        );
    }

    /// Tells an operator that the database goes back and forth.
    fn moved_often(&self, db_id: DatabaseId, moves: usize) {
        let detail = format!("This node gave the database away {moves} times within a day because it could not use its segment keys");
        tracing::error!(%db_id, detail, "A database moves between nodes that cannot use its segment keys");
        self.residency.incidents().record(
            Incident::new(SEAT_MOVED_OFTEN_TOTAL, rtdb_log::errors::SEGMENT_KEY_UNAVAILABLE.name, detail).with_database(db_id.to_string()),
        );
    }

    /// The test that the successor has to pass, on this node: it reads the stored key of the segment past every copy in
    /// memory, then creates and deletes one that no segment owns. A roll needs all three, so a node that can only read
    /// stays in doubt. It ends within [`OWN_KEYS_WITHIN`] and `budget`. A key that it created and could not delete again
    /// goes with the orphan keys.
    async fn own_keys_work(&self, db_id: DatabaseId, seat: KeySeat, budget: &DispatchBudget) -> Result<()> {
        let log = self.residency.seats().pool_log().database(db_id.uuid());
        let test = rtdb_net::timeout(self.dialer.monotonic().as_ref(), OWN_KEYS_WITHIN, log.probe_keys(seat.segment));
        budget.run(test).await.flatten().ok_or_else(dispatch_unavailable)?
    }

    /// Asks the ranked successor of `db_id` to use its keys once, for the head as it is now. The answer must repeat the
    /// question, with its random value.
    async fn ask_successor(&self, db_id: DatabaseId, seat: KeySeat, budget: &DispatchBudget) -> Result<KeyProof> {
        let successor = self.successor(db_id).ok_or_else(|| no_proof("no other node of the pool can take the database"))?;
        let db = Db(db_id.uuid());
        let seats = self.residency.seats();
        let observed = budget.run(seats.observe(db)).await.ok_or_else(dispatch_unavailable)??
            .filter(|observed| observed.head.value.segment().is_some_and(|segment| segment.id == seat.segment))
            .ok_or_else(|| no_proof("the head left the segment"))?;
        let question = ProbeKeys {
            db,
            head: observed.head.version.0,
            segment: uuid::Uuid::from_u128(seat.segment.0),
            successor: successor.writer(),
            asked: rtdb_effects::entropy::uuid_from(self.residency.entropy()).map_err(|_| rtdb_value::errors::entropy_failed())?,
        };
        match self.dialer.request_writer_peer(&successor, &Request::ProbeKeys(question.clone()), budget).await? {
            Answer::KeysProved(answered) if answered == question => Ok(KeyProof { db_id, seat, successor }),
            Answer::Refused(error) => Err(error),
            _ => Err(no_proof("the answer is to another question")),
        }
    }

    /// The planned move to the node that gave `proof`, for the tenure and segment it names and no other.
    async fn hand_over_proved(&self, proof: KeyProof, budget: &DispatchBudget) -> Result<()> {
        let KeyProof { db_id, seat: KeySeat { writer_epoch, segment }, successor } = proof;
        self.hand_over_for(db_id, &successor, budget, MoveFenceTarget::UnreadTenure { writer_epoch, segment }).await
    }
}

fn no_proof(reason: &'static str) -> Anomaly {
    Anomaly::from_code(rtdb_cell_registers::errors::TAKEOVER, reason)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_move_backoff_can_raise_a_delay_alarm_and_the_interval_is_inclusive() {
        let interval = micros(SEAT_WITHOUT_KEY_FOR);
        assert!(!step::delay_alarm_due(None, interval));
        assert!(!step::delay_alarm_due(Some(interval - 1), interval));
        assert!(step::delay_alarm_due(Some(interval), interval));
        assert!(step::delay_alarm_due(Some(u64::MAX), interval));
    }

    #[test]
    fn the_second_and_each_later_move_tells_the_operator() {
        assert!(!step::repeated_move(0));
        assert!(!step::repeated_move(1));
        assert!(step::repeated_move(2));
        assert!(step::repeated_move(3));
    }

    #[test]
    fn each_move_within_a_day_doubles_the_wait_and_eleven_fill_the_day() {
        assert_eq!(wait_after(0), SEAT_WITHOUT_KEY_FOR);
        assert_eq!(micros(Duration::MAX), u64::MAX);
        assert_eq!(wait_after(usize::MAX), Duration::from_micros(u64::MAX));
        for moves in 0..40 { assert!(wait_after(moves + 1) >= wait_after(moves).saturating_mul(if moves < 31 { 2 } else { 1 })); }
        let spent = |moves: usize| (1..moves).map(wait_after).sum::<Duration>();
        assert!(spent(11) < MOVES_COUNTED_FOR, "the eleventh move still fits");
        assert!(spent(12) >= MOVES_COUNTED_FOR, "the twelfth does not");
    }

    #[test]
    fn a_leaving_node_asks_at_once_and_still_moves_only_on_a_proof_and_its_own_failed_test() {
        let act = |unread_us, proved, age_us| key_act(unread_us, KeyQuestion::Answered { proved, age_us }, LEAVING_WAITS_US, 30);
        assert_eq!(act(Some(0), true, 30), KeyAct::Move);
        assert_eq!(act(None, true, 0), KeyAct::Keep, "its own keys work again");
        assert_eq!(act(Some(0), false, 0), KeyAct::Alarm, "the successor has no key either");
        assert_eq!(act(Some(0), true, 31), KeyAct::Alarm, "the proof is too old");
    }

    #[test]
    fn own_tests_back_off_to_the_wait_before_a_question_and_not_past_it() {
        let wait_to_test = |alike| Duration::from_micros(wait_step::wait_to_test(alike, micros(LOOK_EVERY), micros(SEAT_WITHOUT_KEY_FOR)));
        assert_eq!((1..=3).map(wait_to_test).sum::<Duration>(), SEAT_WITHOUT_KEY_FOR, "the fourth test finds the question due");
        for alike in 1..70 { assert!(wait_to_test(alike) <= wait_to_test(alike + 1)); }
        assert_eq!(wait_to_test(u32::MAX), SEAT_WITHOUT_KEY_FOR);
    }

    #[test]
    fn a_new_segment_or_another_outcome_starts_the_waits_again() {
        let (seat, start) = (KeySeat { writer_epoch: 1, segment: SegmentId(1) }, Tick::from_std(std::time::Instant::now()));
        let at = |seconds| start + Duration::from_secs(seconds);
        let mut doubt = Doubt::default();
        assert!(doubt.test_due(seat, start), "a seat without a test is due at once");
        doubt.record_test(seat, start, false);
        assert!(!doubt.test_due(seat, at(4)) && doubt.test_due(seat, at(5)));
        doubt.record_test(seat, at(5), false);
        assert!(!doubt.test_due(seat, at(14)) && doubt.test_due(seat, at(15)));
        assert!(doubt.test_due(KeySeat { segment: SegmentId(2), ..seat }, at(5)), "a roll made another segment");
        assert!(doubt.test_due(KeySeat { writer_epoch: 2, ..seat }, at(5)));
        assert_eq!(wait_step::streak(Some((true, false, u32::MAX)), false), u32::MAX);
        assert_eq!(wait_step::streak(Some((false, false, u32::MAX)), false), 1);
        doubt.record_test(seat, at(15), true);
        assert!(doubt.test_due(seat, at(20)), "another outcome");
    }
}
