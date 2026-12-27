//! Laws about who is let in, stated over the shipped steps.

use vstd::prelude::*;

use crate::login_step::{Admitted, Place, Rule, Shown, admitted, covers_write, decides, gives, in_block, is_for, lets_in, passes};
use crate::principal_step::over_whole_database;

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

/// No chain counts on a connection without a proved key, and a typed name never carries one.
pub fn a_chain_is_held_by_a_key(shown: Shown, roots: bool) {
    let without = admitted(shown, true, false, roots);
    assert(without is NoKey);
    let typed = admitted(Shown::Name, true, true, true);
    assert(typed is ChainOfKey);
}

/// Who shows nothing gets nothing without a chain.
pub fn who_shows_nothing_is_nobody(keyed: bool, roots: bool) {
    let out = admitted(Shown::Nothing, false, keyed, roots);
    assert(out is Nobody);
}

/// A block of full length holds one address.
pub fn a_full_block_is_one_address(network: u128, address: u128) {
    let inside = in_block(network, address, 128, 128);
    assert(network >> 0u128 == network && address >> 0u128 == address) by (bit_vector);
    assert(inside == (network == address));
}

/// A right over some labels is none over the whole database, and Write over no label covers no labelled row.
pub fn a_part_is_not_the_whole(known: bool, holds: bool, writes: bool) {
    let whole = over_whole_database(known, holds, false);
    let covered = covers_write(writes, false, false);
    assert(!whole && !covered);
}

} // verus!
