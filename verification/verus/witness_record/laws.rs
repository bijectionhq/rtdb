// What a run of changes leaves in a recovery witness record (`rtdb_keys` `RecoveryWitness`).
use crate::record_step::{GrantStep, grant_step, publication_advances};
use vstd::prelude::*;

verus! {

/// Over any run of requests, each `(until, now)`, by the one admitted loss, no request shortens the reader grant.
pub fn no_renewal_shortens_a_grant(generation: u64, first: i64, requests: &[(i64, i64)]) -> (out: i64)
    ensures out >= first,
{
    let mut until = first;
    let mut at = 0usize;
    while at < requests.len()
        invariant at <= requests@.len(), until >= first,
        decreases requests@.len() - at,
    {
        let (asked, now) = requests[at];
        match grant_step(generation, generation, Some((true, until)), asked, now) {
            GrantStep::Renew => { until = asked; }
            _ => {}
        }
        at = at + 1;
    }
    until
}

/// A second loss never takes over the generation that another loss holds.
pub fn another_loss_is_refused(serving: u64, expected: u64, held_until: i64, until: i64, now: i64) {
    let step = grant_step(serving, expected, Some((false, held_until)), until, now);
    assert(step is Refuse);
}

/// The newest publication, each `(expiry, covered position)`, expires no earlier and covers no less than any that it
/// replaced: once it has expired, so has every older one.
pub fn an_expired_newest_rules_out_the_older(first: (i64, u64), later: &[(bool, (i64, u64))]) -> (out: (i64, u64))
    ensures out.0 >= first.0, out.1 >= first.1,
{
    let mut newest = first;
    let mut at = 0usize;
    while at < later.len()
        invariant at <= later@.len(), newest.0 >= first.0, newest.1 >= first.1,
        decreases later@.len() - at,
    {
        let (same_class, next) = later[at];
        if publication_advances(same_class, newest, next) {
            newest = next;
        }
        at = at + 1;
    }
    newest
}

}
