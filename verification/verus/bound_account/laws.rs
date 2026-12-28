//! What the movements of an escrowed bound come to together. Each law runs the shipped functions, one after the other.

use vstd::prelude::*;

use rtdb_storage_encoding::tally::a_key_leaves;

use crate::account::{BlockRow, BoundRow, Refused, refusal};

verus! {

// LAW BOUND-ACCOUNT-1. A spend is refused only where it does not fit: when a lending parent has no loan for it, what all blocks
// hold but the asker's own headroom comes with the spend to more than the maximum. The refusal can always be stated.
pub fn a_refused_spend_does_not_fit(parent: &mut BoundRow, owner: u64, block: &mut BlockRow, add: u64, now: i64) -> (out: Option<Refused>)
    requires
        old(parent).sound(),
        old(parent).mode is Lending,
        old(block).headroom <= old(parent).lists(owner),
    ensures
        out matches Some(refused) ==> refused.max == old(parent).max && refused.spent + add > refused.max,
        out is None ==> final(block).headroom >= add && final(block).lent_under == final(parent).max,
{
    let lent = parent.lend(owner, block, add, now);
    if lent.is_some() { return None; }
    proof { a_key_leaves(parent.blocks@, owner); }
    let refused = refusal(parent, block, add);
    assert(refused is Some);
    refused
}

// LAW BOUND-ACCOUNT-2. A loan that is folded back leaves what a fold without the loan leaves: the parent lists what the owner
// spent, and the free amount less the debt is the same.
pub fn a_loan_folds_back(parent: &mut BoundRow, owner: u64, block: &mut BlockRow, need: u64, now: i64)
    requires
        old(parent).sound(),
        old(block).spent + old(block).headroom == old(parent).lists(owner),
    ensures
        final(parent).sound(),
        final(block).spent == old(block).spent,
        final(block).headroom == 0,
        final(parent).lists(owner) == old(block).spent,
        final(parent).free - final(parent).debt == old(parent).free - old(parent).debt + old(block).headroom,
{
    proof { a_key_leaves(parent.blocks@, owner); }
    let _ = parent.lend(owner, block, need, now);
    let _ = parent.fold(owner, block);
}

// LAW BOUND-ACCOUNT-3. Once a spend was committed as debt, a credit of its block goes to the parent, which pays the debt first.
pub fn a_credit_after_a_debt_pays_the_parent(parent: &mut BoundRow, owner: u64, block: &mut BlockRow, add: u64, delta: i64)
    requires
        old(parent).sound(),
        old(block).headroom <= old(parent).lists(owner),
        add > 0,
        delta < 0,
{
    if parent.owe(owner, block, add) {
        let asked = block.credits_the_parent(delta);
        assert(asked);
    }
}

}
