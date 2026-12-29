// Until when a storage credential is used.
use crate::life_step::*;
use vstd::prelude::*;

verus! {

/// CREDENTIAL-LIFE-1: no request goes out with a credential that is over, neither from the cache nor after a refresh that
/// failed.
fn an_ended_credential_is_not_used(life: CredentialLifetime, now: i64, margin: u64, out_of_reach: bool)
    requires end_of(life) matches Some(end) && end <= now,
{
    let cached = reuses(life, now, margin);
    let old = stands_in(life, out_of_reach, now);
    assert(!cached && !old);
}

/// CREDENTIAL-LIFE-2: an old credential stands in only where its source was out of reach and the credential itself states its
/// end. A source that refuses, such as after a revocation, ends the use at once.
fn a_refusal_ends_the_use(life: CredentialLifetime, now: i64) {
    let old = stands_in(life, false, now);
    assert(!old);
    if let CredentialLifetime::ReadAgainAt(_) = life {
        let kept = stands_in(life, true, now);
        assert(!kept);
    }
}

/// CREDENTIAL-LIFE-3: a file gives a credential that is live now, and no end that the file states is left out.
fn a_file_gives_a_live_credential(stated: Option<u64>, now: i64, ttl: u64) {
    if let Some(life) = of_file(stated, now, ttl) {
        let ghost over = end_of(life);
        assert(over matches Some(end) && now < end);
        let cached = reuses(life, now, 0);
        assert(cached);
        assert(stated matches Some(seconds) ==> over == Some((seconds * 1_000_000) as i64));
    }
}

}
