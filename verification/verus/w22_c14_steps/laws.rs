//! Composition laws for the six production step modules.

use crate::{
    append_capacity_step as clock, checked_step as checked, global_generations_step as globals,
    fixed, publish_step as publish, receipt_write_step as receipts, counts as stability,
};
use vstd::prelude::*;

verus! {

proof fn unnamed_tables_have_the_same_subject(left: &str, right: &str)
    ensures
        checked::subject(checked::disclosed(false, left)) == checked::subject(checked::disclosed(false, right)),
        checked::subject(checked::disclosed(true, left)) == left@,
{
}

proof fn later_census_floors_preserve_an_early_report(commit: i64, old_floor: i64, new_floor: i64)
    requires checked::before_floor(commit, old_floor), old_floor <= new_floor,
    ensures checked::before_floor(commit, new_floor),
{
}

proof fn a_lower_digit_round_trips(n: u8, recovered: u8)
    requires n < 16,
    ensures
        fixed::valid(fixed::ascii(n as int)),
        recovered < 16 && fixed::ascii(n as int) == fixed::ascii(recovered as int) ==> recovered == n,
{
}

fn a_reservation_recovers_all_its_bytes(text: &[u8], original: &[u8; 32])
    requires text@ == fixed::hex(original@),
{
    proof { fixed::width(original@); }
    let decoded = fixed::decode_bytes::<32>(text);
    assert(decoded is Some);
    if let Some(bytes) = decoded {
        proof { fixed::equal_bytes(bytes@, original@); }
        assert(bytes@ == original@);
    }
}

fn one_reservation_cannot_have_two_times(word: u64, first: i64, second: i64) {
    if let Some(wire) = receipts::fork_stamp(word) {
        let accepts_first = receipts::same_fork_stamp(wire, first);
        let accepts_second = receipts::same_fork_stamp(wire, second);
        assert(accepts_first && accepts_second ==> first == second && first >= 0);
        assert(accepts_first <==> word as int == first as int);
    } else {
        assert(word as int > i64::MAX as int);
    }
}

proof fn reported_time_recovers_the_pacing_clock(nanos: u64)
    ensures clock::bounded(clock::ticks(clock::parts(nanos).0, clock::parts(nanos).1)) == nanos,
{
    vstd::arithmetic::div_mod::lemma_fundamental_div_mod(nanos as int, 1_000_000_000);
    vstd::arithmetic::div_mod::lemma_mod_pos_bound(nanos as int, 1_000_000_000);
}

proof fn a_later_tick_cannot_reduce_the_budget_clock(one: u64, two: u64, a: u32, b: u32)
    requires one < two, a < 1_000_000_000,
    ensures clock::bounded(clock::ticks(one, a)) <= clock::bounded(clock::ticks(two, b)),
{
}

fn round_trip_preserves_sample_eligibility(nanos: u64) {
    let (seconds, fraction) = clock::duration_parts(nanos);
    let time = clock::pacing_time(seconds, fraction);
    let eligible = clock::timed_sample(time);
    assert(time == nanos);
    assert(eligible <==> nanos > 0);
}

proof fn taking_a_shorter_prefix_twice_is_stable(short: usize, long: usize, count: usize)
    requires short <= long,
    ensures stability::retained_count(short, stability::retained_count(long, count)) == stability::retained_count(short, count),
{
}

proof fn a_missing_score_certifies_only_a_tie(tied: bool)
    ensures stability::certifies(tied, None) == tied,
        stability::certifies(tied, None) == stability::certifies(tied, Some(false)),
{
}

proof fn a_rival_conflict_is_observed_and_overrides_unknown(settling: bool)
    ensures publish::observation(publish::rival(false, true)) == (true, false),
        !publish::preserves(settling, true),
{
}

proof fn an_interrupted_read_cannot_settle_an_unknown()
    ensures publish::observation(publish::rival(false, false)) == (false, false),
        publish::preserves(true, false),
{
}

proof fn the_last_allowed_send_ends_retries(sent: u32, limit: u32)
    requires publish::can_resend(sent, limit), sent + 1 == limit,
    ensures !publish::can_resend((sent + 1) as u32, limit),
{
}

proof fn a_generation_visible_before_rewind_was_visible_at_the_head(first: u64, cap: u64, head: u64)
    requires globals::starts(Some(first)), globals::reached(first, cap), cap <= head,
    ensures globals::reached(first, head), head > 0,
{
}

proof fn a_longer_key_limit_keeps_the_first_key(size: usize, old_limit: usize, new_limit: usize)
    requires globals::key_fits(size, old_limit), old_limit <= new_limit,
    ensures globals::key_fits(size, new_limit) && globals::follows(None),
{
}

}
