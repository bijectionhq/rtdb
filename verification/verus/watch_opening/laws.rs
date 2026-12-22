// The opening of a database subscription (RTDB `Read.WatchOpening`).
// The caller, `Subscriber::next`, asks for the committed end in a round sent after it sampled the feed, and reports
// what `unreported` returns before any later feed entry.
use crate::opening::{unreported, Reported};
use vstd::prelude::*;

verus! {

/// A commit after the starting cut that the round covers is reached by the opening report.
pub fn a_commit_before_the_round_is_reported(held: u64, committed: u64, commit: u64)
    requires held < commit <= committed,
{
    let opening = unreported(held, committed);
    assert(opening == Some(committed));
}

/// The reports of one subscription, over whatever the opening round and the feed name: they rise, and each named position
/// after the starting cut is at or below one of them (Lean `WatchOpening.reports_increase`, `follow_reaches`).
pub fn a_subscription_reports_every_advance_once(cut: u64, named: &[u64]) -> (out: Vec<u64>)
    ensures
        forall|i: int| 0 <= i < out@.len() ==> cut < #[trigger] out@[i],
        forall|i: int, j: int| 0 <= i < j < out@.len() ==> #[trigger] out@[i] < #[trigger] out@[j],
        forall|k: int| 0 <= k < named@.len() && cut < #[trigger] named@[k] ==> out@.len() > 0 && named@[k] <= out@.last(),
{
    let mut reported = Reported::starting_at(cut);
    let mut out: Vec<u64> = Vec::new();
    let mut next: usize = 0;
    while next < named.len()
        invariant
            next <= named@.len(),
            reported.at() == (if out@.len() == 0 { cut } else { out@.last() }),
            forall|i: int| 0 <= i < out@.len() ==> cut < #[trigger] out@[i],
            forall|i: int, j: int| 0 <= i < j < out@.len() ==> #[trigger] out@[i] < #[trigger] out@[j],
            forall|k: int| 0 <= k < next ==> #[trigger] named@[k] <= reported.at(),
        decreases named@.len() - next,
    {
        let ghost before = out@;
        if let Some(position) = reported.report(named[next]) {
            proof {
                if before.len() > 0 {
                    assert(before.last() < position);
                    assert forall|i: int| 0 <= i < before.len() implies #[trigger] before[i] < position by {
                        if i < before.len() - 1 { assert(before[i] < before[before.len() - 1]); }
                    }
                }
            }
            out.push(position);
            assert(out@ == before.push(position));
        }
        next += 1;
    }
    out
}

/// A subscriber that already holds the committed end hears nothing twice.
pub fn a_held_end_is_not_reported_again(held: u64, committed: u64)
    requires committed <= held,
{
    let opening = unreported(held, committed);
    assert(opening is None);
}

}
