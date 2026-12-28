//! Laws about who is let in, stated over the shipped steps.

use vstd::prelude::*;

use crate::login_step::{Place, Rule, decides, gives, in_block, is_for, lets_in, passes};
use crate::principal_step::{AccountProof, over_whole_database};

verus! {

/// Without a rule for the name that was proved, or with rules for it at other addresses alone, nobody is let in, whatever name was
/// typed and whatever rule that one has. So a session is not taken up from where its login would be refused.
pub fn no_rule_lets_nobody_in(rules: &[Rule], typed: Option<&[u8]>, who: &[u8])
    requires forall|i: int| 0 <= i < rules@.len() ==> passes(#[trigger] rules@[i], Some(who)),
{
    let out = lets_in(rules, typed, who);
    assert(!gives(rules@, Some(who))) by {
        assert forall|at: int| !decides(rules@, Some(who), at) by {
            if decides(rules@, Some(who), at) {
                assert(passes(rules@[at], Some(who)));
            }
        }
    }
    assert(!out);
}

/// Where the first rule for the proved name asks for another method, or names an address that cannot be compared, no rule behind it
/// helps, and no other typed name either.
pub fn no_weaker_method_by_another_name(rules: &[Rule], typed: Option<&[u8]>, who: &[u8], first: usize)
    requires
        first < rules@.len(),
        is_for(rules@[first as int], Some(who)),
        !(rules@[first as int].place is Outside),
        !rules@[first as int].gives || rules@[first as int].place is Unknown,
        forall|i: int| 0 <= i < first ==> passes(#[trigger] rules@[i], Some(who)),
{
    let out = lets_in(rules, typed, who);
    assert(!gives(rules@, Some(who))) by {
        assert forall|at: int| !(decides(rules@, Some(who), at) && rules@[at].gives) by {
            if decides(rules@, Some(who), at) {
                if at > first {
                    assert(passes(rules@[first as int], Some(who)));
                }
                if at < first {
                    assert(passes(rules@[at], Some(who)));
                }
            }
        }
    }
    assert(!out);
}

/// Credentials identify a tenant member. The embedded owner is a member by construction.
pub fn credentials_identify_a_member(kind: AccountProof) {
    let member = kind.identifies_member();
    let proved = kind.proves_account();
    assert(proved ==> member);
    assert(kind is EmbeddedOwner ==> member && !proved);
}

pub fn a_name_is_no_proof() {
    let member = AccountProof::Named.identifies_member();
    let proved = AccountProof::Named.proves_account();
    assert(!member && !proved);
}

/// A block of full length holds one address.
pub fn a_full_block_is_one_address(network: u128, address: u128) {
    let inside = in_block(network, address, 128, 128);
    assert(network >> 0u128 == network && address >> 0u128 == address) by (bit_vector);
    assert(inside == (network == address));
}

pub fn an_unknown_actor_cannot_erase(holds: bool) {
    let whole = over_whole_database(false, holds);
    assert(!whole);
}

} // verus!
