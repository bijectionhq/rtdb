use vstd::prelude::*;

use crate::peer_step::*;
use crate::pool_role::PoolRole;

verus! {

/// A follower or an analytical reader answers no RPC that a member answers, to whomever it presents its certificate.
fn a_reader_never_answers_as_a_member(server: bool, asked_pool: bool, own_pool: bool, from_ingress: bool, analytical: bool) {
    let role = if analytical { PoolRole::AnalyticalReader } else { PoolRole::Follower };
    let reads = may_answer_reads(server, true, asked_pool, own_pool, from_ingress, role);
    let member = may_answer_as_member(reads, role);
    assert(!member);
    assert(reads ==> own_pool);
}

/// A chain that is valid by its first end is valid by every certificate in it.
fn a_valid_chain_holds_no_ended_certificate(ends: &[i64], now: i64)
    requires ends@.len() > 0,
{
    if let Some(first) = first_end(ends) {
        if is_valid_until(now, ends[first]) {
            assert(forall|i: int| 0 <= i < ends@.len() ==> now < #[trigger] ends@[i]);
        }
    }
}

/// An operator's name holds no colon and no slash, so the URI that is made of it splits in one way.
fn an_operator_name_holds_no_separator(name: &[u8], at: usize)
    requires at < name@.len(),
{
    if is_operator_name(name) {
        assert(named_with(name@[at as int]));
        assert(name@[at as int] != 47 && name@[at as int] != 58);
    }
}

} // verus!
