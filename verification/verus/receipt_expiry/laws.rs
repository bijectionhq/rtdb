// A receipt between the order that it answers and its sweep.
use crate::{receipt_expiry_step::{
    SettledReceipt, advancing, expired_through, is_over, pass_bound, swept_through, widening,
}, register::Ruling};
use vstd::prelude::*;

verus! {

/// EXPIRY-1: a receipt that the cutoff reaches was stamped at least the time for repeats and the clocks' margin before the
/// keepers' lower bound of now.
fn a_receipt_is_kept_for_its_repeats(
    lo_micros: i64, retry_secs: u64, retry_nanos: u32, skew_millis: i64, margin_micros: u64, issued_at: i64,
) {
    let cutoff = expired_through(lo_micros, retry_secs, retry_nanos, skew_millis, margin_micros);
    if let Some(through) = cutoff {
        assert(issued_at <= through ==> issued_at * 1_000 + retry_secs * 1_000_000 + margin_micros <= lo_micros);
        assert(issued_at <= through && skew_millis > 0
            ==> (issued_at + skew_millis) * 1_000 + retry_secs * 1_000_000 <= lo_micros);
    }
}

/// EXPIRY-2: a floor never falls, and it rises to nothing but the keepers' word under the policy that is required.
fn a_floor_only_rises_and_only_on_evidence(held: Option<i64>, policy_stands: bool, covered: bool, witnessed: i64) {
    let ruling = advancing(held, policy_stands, covered, witnessed);
    if let Ruling::Write(floor) = ruling {
        assert(covered);
        assert(held matches Some(held) ==> held <= floor);
        assert(floor == witnessed || held == Some(floor));
    }
}

/// EXPIRY-3: registered clock bounds never narrow, so no cutoff is computed with a smaller margin than an earlier one.
fn a_registered_policy_never_narrows<B: Copy, C: Fn(B, B) -> bool, J: Fn(B, B) -> B>(
    held: Option<B>, asked: B, covers: C, join: J, Ghost(wider): Ghost<spec_fn(B, B) -> bool>,
)
    requires
        forall|a: B, b: B| call_requires(covers, (a, b)),
        forall|a: B, b: B| call_requires(join, (a, b)),
        forall|a: B, b: B| #[trigger] call_ensures(covers, (a, b), true) ==> wider(a, b),
        forall|a: B, b: B, both: B| #[trigger] call_ensures(join, (a, b), both) ==> wider(both, a) && wider(both, b),
        forall|a: B| #[trigger] wider(a, a),
{
    let ruling: Ruling<B, ()> = widening(held, asked, covers, join);
    if let Ruling::Write(next) = ruling {
        assert(wider(next, asked));
        assert(held matches Some(held) ==> wider(next, held));
    }
    assert(ruling is Keep ==> (held matches Some(held) && wider(held, asked)));
}

/// EXPIRY-4: an order without its outcome, and a fork that is still reserved, keep their receipt. A receipt that is over
/// stays so while the bound rises, so a second look before the deletion takes nothing back.
fn an_open_receipt_stays(receipt: SettledReceipt, through: i64, later: i64)
    requires through <= later,
{
    let over = is_over(receipt, through);
    assert(!receipt.finished ==> !over);
    assert(receipt.fork_until matches Some(until) && through < until ==> !over);
    let still = is_over(receipt, later);
    assert(over ==> still);
}

/// EXPIRY-5: a pass answers for no later bound than the one that it began with, and for nothing where it left a receipt.
fn a_pass_answers_for_what_it_judged(swept: Option<i64>, begun: i64, bound: i64, left_none: bool) {
    let judged = pass_bound(Some(begun), bound);
    let answer = swept_through(swept, judged, left_none);
    assert(answer matches Some(through) ==> through <= begun || swept == Some(through));
    assert(!left_none ==> answer == swept);
}

}
