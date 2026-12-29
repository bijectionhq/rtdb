//! Whether a signed statement of what a server observed answers this request, and how old it may be.
//!
//! The seal of the statement is checked by its own verifier. A seal alone shows who made the statement and not when, so an old
//! statement passes it as well. The reader therefore sends a fresh challenge, and the signer seals it together with the
//! time that it read its clock, before the observation.
#![allow(unexpected_cfgs)]

use rtdb_value::timestamp::Timestamp;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the reader of a signed observation asked for, and what it accepts.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Asked {
    /// Fresh random bytes, for this request alone.
    pub challenge: [u8; 32],
    /// The reader's clock when it judges the answer.
    pub now: Timestamp,
    pub max_age_micros: u64,
    /// How far the signer's clock may be ahead of the reader's.
    pub max_ahead_micros: u64,
}

/// Why a signed observation does not count for a request.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Stale {
    /// It carries no challenge.
    Unanswered,
    /// It carries the challenge of another request.
    OtherChallenge,
    /// It states no time.
    Undated,
    TooOld,
    /// Its time is ahead of the reader's clock by more than the reader accepts.
    Ahead,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The challenge is the reader's, and the time lies within its two limits.
pub open spec fn answers(asked: Asked, echoed: Option<Seq<u8>>, observed_at: Option<Timestamp>) -> bool {
    &&& echoed == Some(asked.challenge@)
    &&& observed_at matches Some(at)
        && asked.now.0 - at.0 <= asked.max_age_micros && at.0 - asked.now.0 <= asked.max_ahead_micros
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (echoed@ == challenge@)))]
fn same_challenge(echoed: &[u8], challenge: &[u8; 32]) -> bool {
    if echoed.len() != 32 { return false; }
    let mut at: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(invariant
        at <= 32,
        echoed@.len() == 32,
        forall|i: int| 0 <= i < at ==> echoed@[i] == challenge@[i],
        decreases 32 - at,
    ))]
    while at < 32 {
        if echoed[at] != challenge[at] { return false; }
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(echoed@ =~= challenge@); }
    true
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Asked {
    /// Whether an observation with these two sealed fields answers this request and is young enough. The caller has checked
    /// the seal over both.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            (out is Ok) == answers(*self, match echoed { Some(bytes) => Some(bytes@), None => None }, observed_at),
            (out matches Err(Stale::Unanswered)) <==> (echoed is None),
            (out matches Err(Stale::OtherChallenge)) <==> (echoed matches Some(bytes) && bytes@ != self.challenge@),
            out matches Err(Stale::Undated) ==> observed_at is None,
            out matches Err(Stale::TooOld) ==> (observed_at matches Some(at) && self.now.0 - at.0 > self.max_age_micros),
            out matches Err(Stale::Ahead) ==> (observed_at matches Some(at) && at.0 - self.now.0 > self.max_ahead_micros),
    ))]
    pub fn judge(&self, echoed: Option<&[u8]>, observed_at: Option<Timestamp>) -> Result<(), Stale> {
        let Some(echoed) = echoed else { return Err(Stale::Unanswered) };
        if !same_challenge(echoed, &self.challenge) { return Err(Stale::OtherChallenge); }
        let Some(at) = observed_at else { return Err(Stale::Undated) };
        if at.micros_until(self.now) > self.max_age_micros { return Err(Stale::TooOld); }
        if self.now.micros_until(at) > self.max_ahead_micros { return Err(Stale::Ahead); }
        Ok(())
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    const ASKED: Asked = Asked { challenge: [7; 32], now: Timestamp(1_000), max_age_micros: 100, max_ahead_micros: 10 };

    #[test]
    fn an_observation_counts_only_for_its_own_request() {
        let at = Some(Timestamp(950));
        assert_eq!(ASKED.judge(Some(&[7; 32]), at), Ok(()));
        assert_eq!(ASKED.judge(None, at), Err(Stale::Unanswered));
        assert_eq!(ASKED.judge(Some(&[8; 32]), at), Err(Stale::OtherChallenge));
        assert_eq!(ASKED.judge(Some(&[7; 31]), at), Err(Stale::OtherChallenge));
        assert_eq!(ASKED.judge(Some(&[7; 33]), at), Err(Stale::OtherChallenge));
        assert_eq!(ASKED.judge(Some(&[]), at), Err(Stale::OtherChallenge));
    }

    #[test]
    fn a_bad_challenge_takes_precedence_over_a_missing_time() {
        let requests = [ASKED];
        let asked = requests[0];
        let mut other = asked.challenge;
        other[31] ^= 1;
        let missing = asked.judge(None, None);
        let different = asked.judge(Some(&other), None);
        assert_eq!(missing.as_ref().err().copied(), Some(Stale::Unanswered));
        assert_eq!(different.as_ref().err().copied(), Some(Stale::OtherChallenge));
        assert_eq!(asked.judge(Some(&asked.challenge), None), Err(Stale::Undated));
    }

    #[test]
    fn the_time_of_an_observation_lies_within_both_limits() {
        let judged = |at| ASKED.judge(Some(&[7; 32]), at);
        assert_eq!(judged(None), Err(Stale::Undated));
        assert_eq!(judged(Some(Timestamp(900))), Ok(()));
        assert_eq!(judged(Some(Timestamp(899))), Err(Stale::TooOld));
        assert_eq!(judged(Some(Timestamp(1_010))), Ok(()));
        assert_eq!(judged(Some(Timestamp(1_011))), Err(Stale::Ahead));
        assert_eq!(judged(Some(Timestamp(i64::MIN))), Err(Stale::TooOld));
        assert_eq!(judged(Some(Timestamp(i64::MAX))), Err(Stale::Ahead));
    }
}
