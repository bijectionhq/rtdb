//! Laws about what a provider's answers prove, stated over the shipped steps.

use vstd::prelude::*;

use crate::proof_step::{Asked, Left, Said, Times, claims_agree, time_left, user_agrees, vouched};

verus! {

/// A token that another client asked for proves nobody here.
pub fn a_token_of_another_client_proves_nobody(said: Said, asked: Asked, subject: &[u8], times: Times)
    requires said.client matches Some(client) ==> client@ != asked.client@,
{
    let status = vouched(true, true, said, asked);
    let claims = claims_agree(times, said, asked, subject);
    assert(!status && !claims);
}

/// An answer that names no subject agrees with none.
pub fn no_subject_agrees_with_none(said: Said, asked: Asked, subject: &[u8], times: Times)
    requires said.subject is None,
{
    let claims = claims_agree(times, said, asked, subject);
    let user = user_agrees(true, said, subject);
    assert(!claims && !user);
}

/// A token that has ended has no time left, whatever else it states.
pub fn an_ended_token_has_no_time_left(now: i64, times: Times, most: u64)
    requires times.expires matches Some(end) && end <= now,
{
    let left = time_left(now, times, most);
    assert(left is Refused || left == Left::AtMost(0));
}

/// A token that states its issue is worth at most the greatest age.
pub fn a_proof_never_outlives_its_age(now: i64, times: Times, most: u64)
    requires times.issued is Some,
{
    let left = time_left(now, times, most);
    assert(left matches Left::AtMost(micros) ==> micros <= most);
    assert(!(left is Unstated));
}

} // verus!
