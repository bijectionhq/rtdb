//! Composition and boundary laws for the production decisions.

use crate::{
    fixed::{ascii, digits}, local_listener_step as listener, publication_step as publication,
    quarantine_step as quarantine, range_scan_step as scan, renewal_step as renewal,
    shortest::{folded, read_either_case, size, text},
};
use vstd::prelude::*;

verus! {

proof fn gauges_forget_the_start_of_a_cumulative_stream(start: u64)
    ensures publication::point_start(false, publication::point_start(true, start)) == 0,
{
}

proof fn summary_ranks_increase_in_wire_order(first: usize, second: usize)
    requires first < second < 3,
    ensures publication::percentile(first) < publication::percentile(second),
{
}

proof fn a_moved_head_cannot_install(observed: u64, expected: u64, ended: bool, on_segment: bool)
    requires observed != expected,
    ensures quarantine::installation_spec(observed, expected, ended, on_segment) is Moved,
{
}

proof fn recovery_and_a_continuing_head_certify_the_same_bound(held: u64, recovered: u64)
    requires held == recovered,
    ensures
        quarantine::accepted(held, true) == quarantine::accepted(recovered, held == recovered),
        quarantine::accepted(held, true) == Some(held),
{
}

proof fn the_recorded_bytes_determine_a_unique_seal(record: Seq<u8>, one: Seq<u8>, other: Seq<u8>)
    requires quarantine::same_seal(record, one), quarantine::same_seal(record, other),
    ensures one == other,
{
    assert(one =~= record);
    assert(other =~= record);
}

proof fn either_grpc_topology_adds_one_loop(pgwire: bool, address: u64)
    ensures
        listener::advertised(Some(address), None) == listener::advertised(None, Some(address)),
        listener::count(pgwire, true) == listener::count(pgwire, false) + 1,
{
}

proof fn read_ahead_never_spends_more_than_an_eighth(limit: usize, used: usize, cap: u64)
    ensures
        scan::budget(scan::spare(limit, used), cap) * 8 <= scan::spare(limit, used),
        scan::budget(scan::spare(limit, used), cap) <= cap,
{
}

proof fn shortening_a_contiguous_run_preserves_the_budget(start: u64, middle: u64, end: u64, cap: u64)
    requires start <= middle <= end, scan::fits(start, end, cap),
    ensures scan::fits(start, middle, cap), scan::fits(middle, end, cap),
{
}

proof fn the_first_digit_is_zero_only_for_zero(value: u64)
    ensures
        1 <= size(value),
        digits(value, size(value)).len() == size(value),
        (digits(value, size(value))[0] == 48) == (value == 0),
    decreases value,
{
    if value < 16 {
        assert(size(value) == 1);
        assert(digits(value / 16, 0).len() == 0);
        assert(digits(value, 1)[0] == ascii(value as int));
    } else {
        the_first_digit_is_zero_only_for_zero(value / 16);
        assert(size(value) == size(value / 16) + 1);
        assert(digits(value, size(value))[0] == digits(value / 16, size(value / 16))[0]);
    }
}

/// Every accepted spelling starting with a zero body digit is the two-byte spelling of zero.
fn only_a_single_digit_can_start_with_zero(input: &[u8]) -> (out: Option<u64>)
    requires input@.len() >= 2, input@[1] == 48,
    ensures
        out matches Some(value) ==> value == 0 && input@.len() == 2 && input@[0] == 48,
        input@.len() == 2 && input@[0] == 48 ==> out == Some(0u64),
{
    let parsed = read_either_case(input);
    if let Some(value) = parsed {
        proof {
            the_first_digit_is_zero_only_for_zero(value);
            assert(folded(input@)[1] == digits(value, size(value))[0]);
            assert(value == 0 && size(value) == 1);
            assert(folded(input@)[0] == 48);
        }
    }
    proof {
        if input@.len() == 2 && input@[0] == 48 {
            assert(size(0) == 1);
            assert(digits(0, 0).len() == 0);
            assert(digits(0, 1) =~= seq![48u8]);
            assert(text(0) =~= seq![48u8, 48u8]);
            assert(folded(input@) =~= text(0));
        }
    }
    parsed
}

fn either_case_names_the_same_digit(upper: u8) -> (out: (Option<u64>, Option<u64>))
    requires 65 <= upper <= 70,
    ensures out.0 == out.1, out.0 == Some((upper - 55) as u64),
{
    let capital = [48u8, upper];
    let lower = [48u8, upper + 32];
    proof {
        let value = (upper - 55) as u64;
        assert(size(value) == 1);
        assert(digits(value / 16, 0).len() == 0);
        assert(digits(value, 1) =~= seq![(upper + 32) as u8]);
        assert(folded(capital@) =~= text(value));
        assert(folded(lower@) =~= text(value));
    }
    (read_either_case(&capital), read_either_case(&lower))
}

fn saturation_never_reopens_a_spent_window(elapsed: u128, patience: u128, error: u64)
    -> (out: (u64, u64, renewal::AfterAsking<u64>))
    requires patience <= elapsed,
    ensures
        out.0 as int == if elapsed as int > u64::MAX as int { u64::MAX as int } else { elapsed as int },
        out.1 as int == if patience as int > u64::MAX as int { u64::MAX as int } else { patience as int },
        out.1 <= out.0,
        out.2 == renewal::AfterAsking::End(error),
{
    let waited = renewal::retry_micros(elapsed);
    let budget = renewal::retry_micros(patience);
    let verdict = renewal::after_asking(Err(error), true, waited, budget);
    (waited, budget, verdict)
}

fn only_silence_can_spend_the_remaining_window(elapsed: u128, patience: u128, unjudged: bool, error: u64) {
    let waited = renewal::retry_micros(elapsed);
    let budget = renewal::retry_micros(patience);
    let verdict = renewal::after_asking(Err(error), unjudged, waited, budget);
    assert((verdict is AskAgain) == (unjudged && elapsed < patience && (elapsed as int) < u64::MAX as int));
    assert(!(verdict is AskAgain) ==> verdict == renewal::AfterAsking::End(error));
    let grant = renewal::after_asking(Ok::<(), u64>(()), false, waited, budget);
    assert(grant is Release);
}

}
