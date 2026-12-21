#![feature(proc_macro_hygiene)]

extern crate self as logkeeper_contract;
extern crate self as rtdb_value;

// The law is read from the immutable, common Logkeeper revision in
// Cargo and Lake. The RTDB deadline and journal modules are production.
mod witnessed_time;
pub use witnessed_time::{DeadlineVerdict, judge_witness};

#[path = "../../../../rust/crates/value/src/timestamp.rs"]
mod timestamp;

#[path = "../../../../rust/crates/log/src/time/deadline.rs"]
mod deadline;

#[path = "../../../../rust/crates/reclaim/src/history.rs"]
mod production;

#[path = "../../../../rust/crates/reclaim-ledger/src/collection/frontier.rs"]
mod frontier;

#[path = "../../../../rust/crates/reclaim-ledger/src/collection/retirement.rs"]
mod retirement;

#[path = "../../../../verification/verus/reclaim_kernel/laws.rs"]
mod laws;

use deadline::WitnessedDeadline;
use frontier::{ends_at, first_in, follows, projects, row_deadlines, row_links, terminal};
use laws::{
    Scan, admissible_cut, backed_range, collection_receipt_matches_journal, released_range, sampled, sampled_range, terminal_trace,
};
use retirement::{Row, SegmentRetirementState::Settled};
use timestamp::Timestamp;
use vstd::prelude::*;

verus! {

/// The two bounds of a single keeper round need no ordering assumption.
/// Its lower bound alone determines expiry.
fn witnessed_receipt(
    entries: &[(u128, Row<WitnessedDeadline>)], lower: Timestamp, upper: Timestamp,
    candidate: u64, previous: u64, archive_bound: u64,
    Ghost(scan): Ghost<Scan<u128, WitnessedDeadline>>,
) -> (receipt: Option<u64>)
    ensures
        (receipt is Some) == (previous < candidate && admissible_cut(entries@, |id: u128| id,
            |until: WitnessedDeadline| until.instant().0 <= lower.0, archive_bound)),
        receipt matches Some(version) ==> {
            let links = row_links(entries@, |id: u128| id);
            let past = |d: WitnessedDeadline| d.instant().0 <= lower.0;
            &&& version == candidate && previous < version
            &&& (archive_bound <= 1 || (exists|base: u64|
                #[trigger] first_in(links, links.len() as int, Some(base))
                    && released_range(entries@, past, base, archive_bound)
                    && (sampled(scan, entries@) ==> backed_range(scan, entries@, past, base, archive_bound))))
        },
{
    let key = |id: u128| -> (value: u128)
        ensures value == id,
    { id };
    let expired = |until: WitnessedDeadline| -> (yes: bool)
        ensures yes == (until.instant().0 <= lower.0),
    {
        matches!(until.judge_interval(lower, upper), DeadlineVerdict::Past)
    };
    proof {
        assert(projects(key, |id: u128| id));
        assert(projects(expired, |until: WitnessedDeadline| until.instant().0 <= lower.0));
    }
    let receipt = collection_receipt_matches_journal(
        entries, key, expired, candidate, previous, archive_bound, 0,
        Ghost(|id: u128| id), Ghost(|until: WitnessedDeadline| until.instant().0 <= lower.0),
    );
    proof {
        if receipt is Some && archive_bound > 1 {
            let links = row_links(entries@, |id: u128| id);
            let past = |d: WitnessedDeadline| d.instant().0 <= lower.0;
            let (base, order) = choose|b: u64, o: Seq<usize>| {
                &&& first_in(links, links.len() as int, Some(b))
                &&& #[trigger] follows(links, Some(b), o)
                &&& frontier::walked(links, b, o)
                &&& archive_bound <= frontier::after_chain(b, frontier::last_end(links, o))
                &&& released_range(entries@, past, b, archive_bound)
            };
            if sampled(scan, entries@) {
                sampled_range(scan, entries@, past, base, archive_bound);
            }
        }
    }
    receipt
}

/// The local beginning at one forces the receipt to release every
/// observed copy starting there, including a zero-length rival.
proof fn at_origin(
    rows: Seq<(u128, Row<WitnessedDeadline>)>, floor: Timestamp, i: int,
)
    requires
        0 <= i < rows.len(), rows[0].1.extent.begins_log, rows[0].1.extent.base == 1,
        rows[i].1.extent.base == 1,
        admissible_cut(rows, |id: u128| id, |d: WitnessedDeadline| d.instant().0 <= floor.0, 3),
    ensures rows[i].1.state matches Settled(d) && d.instant().0 <= floor.0,
{
    let links = row_links(rows, |id: u128| id);
    let past = |d: WitnessedDeadline| d.instant().0 <= floor.0;
    let (b, o) = choose|b: u64, o: Seq<usize>| {
        &&& first_in(links, links.len() as int, Some(b))
        &&& #[trigger] follows(links, Some(b), o)
        &&& frontier::walked(links, b, o)
        &&& 3 <= frontier::after_chain(b, frontier::last_end(links, o))
        &&& released_range(rows, past, b, 3)
    };
    assert(links[0].begins_log && b <= 1);
    assert(laws::released(rows[i].1, past));
}

/// The same certified prefix is held immediately before the deadline
/// and released at equality. Omitting a single unsettled empty extent
/// turns a refusal into a receipt even at the same witnessed time.
#[verifier::spinoff_prover]
fn missing_copy_changes_the_receipt(Ghost(scan): Ghost<Scan<u128, WitnessedDeadline>>) {
    let origin = Row {
        format: retirement::SEGMENT_RETIREMENT_FORMAT,
        extent: retirement::SegmentExtent { base: 1, end: 2, begins_log: true, predecessor: None },
        state: Settled(WitnessedDeadline::from_micros(20)),
    };
    let rival = Row {
        format: retirement::SEGMENT_RETIREMENT_FORMAT,
        extent: retirement::SegmentExtent { base: 1, end: 0, begins_log: false, predecessor: None },
        state: retirement::SegmentRetirementState::Pending,
    };
    let listed = [(1u128, origin)];
    let both = [(1u128, origin), (2u128, rival)];
    let before = witnessed_receipt(&listed, Timestamp(19), Timestamp(25), 2, 1, 3, Ghost(scan));
    let exact = witnessed_receipt(&listed, Timestamp(20), Timestamp(25), 2, 1, 3, Ghost(scan));
    let held = witnessed_receipt(&both, Timestamp(20), Timestamp(25), 2, 1, 3, Ghost(scan));
    proof {
        if before is Some { at_origin(listed@, Timestamp(19), 0); }
        if held is Some { at_origin(both@, Timestamp(20), 1); }
        assert(before is None && held is None);
        let id = |id: u128| id;
        let past = |d: WitnessedDeadline| d.instant().0 <= 20;
        let links = row_links(listed@, id);
        let order = seq![0usize];
        assert(links[0].begins_log && links[0].base == 1);
        assert(first_in(links, 1, Some(1)));
        assert(follows(links, Some(1), order));
        assert(frontier::walked(links, 1, order));
        assert(frontier::last_end(links, order) == Some(2));
        assert(laws::released(listed@[0].1, past));
        assert forall|p: u64| 1 <= p < 3 implies
            #[trigger] laws::released_position(listed@, past, p) by {
            assert(listed@[0].1.extent.base <= p <= listed@[0].1.extent.end);
        }
        assert(released_range(listed@, past, 1, 3));
        assert(admissible_cut(listed@, id, past, 3));
        assert(exact == Some(2u64));
    }
}

/// Evaluate the persisted scalar in the same interval as a direct read.
fn read_terminal(maximum: i64, lower: Timestamp, upper: Timestamp)
    -> (answer: (WitnessedDeadline, bool))
    ensures answer.0.instant().0 == maximum, answer.1 == (maximum <= lower.0),
{
    let until = WitnessedDeadline::from_micros(maximum);
    let past = matches!(until.judge_interval(lower, upper), DeadlineVerdict::Past);
    (until, past)
}

/// Over signed point observations, two stored deadlines are equivalent
/// exactly when equal. The earlier point distinguishes every unequal pair.
fn terminal_probe(left: i64, right: i64) -> (probe: (Timestamp, bool, bool))
    ensures
        probe.1 == (left <= probe.0.0),
        probe.2 == (right <= probe.0.0),
        (probe.1 == probe.2) == (left == right),
{
    let at = Timestamp(if left <= right { left } else { right });
    let (_, a) = read_terminal(left, at, at);
    let (_, b) = read_terminal(right, at, at);
    (at, a, b)
}

/// After validating the named end of a terminal tile, its maximum
/// deadline answers every future expiry question on the tile, including
/// one at exact equality.
fn witnessed_terminal(
    entries: &[(u128, Row<WitnessedDeadline>)], last: u128, end: u64,
    lower: Timestamp, upper: Timestamp,
) -> (receipt: Option<(WitnessedDeadline, bool)>)
    ensures receipt matches Some((until, past)) ==> {
        let links = row_links(entries@, |id: u128| id);
        &&& past == (until.instant().0 <= lower.0)
        &&& past == (forall|i: int| 0 <= i < entries@.len() ==>
            (#[trigger] entries@[i].1.state matches Settled(d) && d.instant().0 <= lower.0))
        &&& exists|i: int| 0 <= i < entries@.len() &&
            (#[trigger] entries@[i].1.state matches Settled(d) && d.instant() == until.instant())
        &&& exists|o: Seq<usize>| #[trigger] follows(links, None, o) && ends_at(links, o, last, end)
    },
{
    let key = |id: u128| -> (value: u128) ensures value == id, { id };
    let micros = |d: WitnessedDeadline| -> (value: i64)
        ensures value == d.instant().0,
    { d.as_micros() };
    let count = entries.len();
    let Some(maximum) = terminal(
        last, end, entries, key, micros,
        Ghost(|id: u128| id), Ghost(|d: WitnessedDeadline| d.instant().0),
    ) else {
        return None;
    };
    let (until, past) = read_terminal(maximum, lower, upper);
    proof {
        let links = row_links(entries@, |id: u128| id);
        let deadlines = row_deadlines(entries@, |d: WitnessedDeadline| d.instant().0);
        assert(links.len() == count);
        terminal_trace(links, deadlines, last, end, Some(maximum));
        let at = choose|i: int| 0 <= i < deadlines.len() && #[trigger] deadlines[i] == Some(maximum);
        assert(entries@[at].1.state matches Settled(d) && d.instant() == until.instant());
        if past {
            assert forall|i: int| 0 <= i < entries@.len() implies
                (#[trigger] entries@[i].1.state matches Settled(d) && d.instant().0 <= lower.0) by {
                assert(deadlines[i] matches Some(d) && d <= maximum);
            }
        }
    }
    Some((until, past))
}

}

fn main() {}
