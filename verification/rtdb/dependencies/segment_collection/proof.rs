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
    Scan, backed_range, collection_receipt_matches_journal, released_range, sampled, sampled_range, terminal_trace,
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
    ensures receipt matches Some(version) ==> {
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
            let base = choose|base: u64| #[trigger] first_in(links, links.len() as int, Some(base))
                && released_range(entries@, past, base, archive_bound);
            if sampled(scan, entries@) {
                sampled_range(scan, entries@, past, base, archive_bound);
            }
        }
    }
    receipt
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
