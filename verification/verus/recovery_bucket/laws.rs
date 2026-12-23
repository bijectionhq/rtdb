// How the recovery buckets of one class follow each other (`rtdb_keys` `BucketSchedule`).
use crate::bucket_step::{Admission, admission, epoch_at, generation_numbers, start_of, term};
use vstd::arithmetic::div_mod::{lemma_fundamental_div_mod, lemma_mod_pos_bound};
use vstd::prelude::*;

verus! {

/// A time is covered by the bucket of its epoch, which may be used at that time.
pub fn a_time_is_covered_and_admitted(at: i64, width: u64, window: u64)
    requires 0 < width,
{
    if let Some(epoch) = epoch_at(at, width) {
        proof {
            let whole = at as int / width as int;
            lemma_fundamental_div_mod(at as int, width as int);
            lemma_mod_pos_bound(at as int, width as int);
            assert(whole >= 0) by (nonlinear_arith) requires whole == at as int / width as int, at >= 0, width > 0;
            assert((epoch - 1) * width == width * whole) by (nonlinear_arith) requires epoch - 1 == whole;
        }
        let start = start_of(epoch, width);
        assert(start is Some);
        if let Some(start) = start {
            assert(start <= at < start + width);
            if let Some(term) = term(start, width, window) {
                assert(term.start <= at < term.end <= term.expires_at);
                let open = admission(term.start, term.expires_at, at);
                assert(open is Open);
            }
        }
    }
}

/// Each bucket starts where the one before it ends.
pub fn consecutive_buckets_leave_no_gap(epoch: u64, width: u64, window: u64)
    requires 0 < epoch < u64::MAX,
{
    proof {
        assert(epoch * width == (epoch - 1) * width + width) by (nonlinear_arith);
    }
    if let (Some(start), Some(next)) = (start_of(epoch, width), start_of(epoch + 1, width)) {
        if let Some(term) = term(start, width, window) {
            assert(term.end == next);
        }
    }
}

/// Destroying the generations of one bucket destroys none of another.
pub fn two_buckets_share_no_generation(one: u64, two: u64)
    requires 0 < one, 0 < two, one != two,
{
    if let (Some(a), Some(b)) = (generation_numbers(one), generation_numbers(two)) {
        assert(a.0 != b.0 && a.0 != b.1 && a.0 != b.2);
        assert(a.1 != b.0 && a.1 != b.1 && a.1 != b.2);
        assert(a.2 != b.0 && a.2 != b.1 && a.2 != b.2);
    }
}

/// A bucket that expired is never admitted again.
pub fn an_expired_bucket_stays_expired(start: i64, expires_at: i64, now: i64, later: i64)
    requires now <= later,
{
    let was = admission(start, expires_at, now);
    let is = admission(start, expires_at, later);
    assert(was is Expired ==> is is Expired);
}

}
