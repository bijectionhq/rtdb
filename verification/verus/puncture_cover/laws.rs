// Which leaves a subtree derives, and which ones a puncture keeps (`rtdb_keys` `ggm::Cover::puncture`).
use crate::path::{beside, holds, leaves, planted, turn, width};
use vstd::arithmetic::{
    div_mod::{lemma_div_denominator, lemma_fundamental_div_mod, lemma_mod_pos_bound},
    power2::{lemma2_to64, lemma_pow2_pos, lemma_pow2_unfold, pow2},
};
use vstd::prelude::*;

verus! {

/// The subtree of `prefix` at `depth` derives `leaf`.
pub(crate) open spec fn derives(depth: nat, prefix: nat, leaf: nat) -> bool { leaf / width(depth) == prefix }

/// `leaf` lies in a half that the path to the subtree of `prefix` at `depth` leaves below `above`.
pub(crate) open spec fn kept(prefix: nat, depth: nat, above: nat, leaf: nat) -> bool
    decreases depth - above,
{
    above < depth && (derives(above + 1, beside((prefix / pow2((depth - above - 1) as nat)) as nat), leaf)
        || kept(prefix, depth, above + 1, leaf))
}

/// A subtree is its two halves, which share no leaf.
pub(crate) proof fn two_halves_make_a_subtree(above: nat, taken: nat, leaf: nat)
    requires above < 32,
    ensures
        derives(above, (taken / 2) as nat, leaf)
            <==> derives(above + 1, taken, leaf) || derives(above + 1, beside(taken), leaf),
        !(derives(above + 1, taken, leaf) && derives(above + 1, beside(taken), leaf)),
{
    let half = width(above + 1);
    assert((32 - (above + 1)) as nat == ((32 - above) as nat - 1) as nat);
    lemma_pow2_pos((32 - (above + 1)) as nat);
    lemma_pow2_unfold((32 - above) as nat);
    lemma_div_denominator(leaf as int, half as int, 2);
    assert(width(above) == half * 2);
}

/// The leaves of a node above a punctured subtree are the punctured ones and those of the halves that the puncture leaves,
/// and no leaf is both.
pub(crate) proof fn a_puncture_keeps_every_other_leaf(prefix: nat, depth: nat, above: nat, leaf: nat)
    requires above <= depth <= 32,
    ensures
        derives(above, (prefix / pow2((depth - above) as nat)) as nat, leaf)
            <==> derives(depth, prefix, leaf) || kept(prefix, depth, above, leaf),
        !(derives(depth, prefix, leaf) && kept(prefix, depth, above, leaf)),
    decreases depth - above,
{
    if above == depth {
        lemma2_to64();
        assert(prefix / 1 == prefix);
    } else {
        let below = (depth - above - 1) as nat;
        let taken = (prefix / pow2(below)) as nat;
        lemma_pow2_pos(below);
        lemma_pow2_unfold((depth - above) as nat);
        assert(((depth - above) as nat - 1) as nat == below);
        lemma_div_denominator(prefix as int, pow2(below) as int, 2);
        assert(pow2((depth - above) as nat) == pow2(below) * 2);
        two_halves_make_a_subtree(above, taken, leaf);
        assert((depth - (above + 1)) as nat == below);
        a_puncture_keeps_every_other_leaf(prefix, depth, above + 1, leaf);
    }
}

/// The half that a step leaves derives no leaf of the punctured subtree, which lies in the half that it takes.
pub(crate) fn a_step_leaves_no_punctured_leaf(prefix: u64, depth: u8, above: u8, leaf: u64)
    requires above < depth <= 32,
{
    let step = turn(prefix, depth, above);
    let gone = holds(depth, prefix, 32, leaf);
    let left = holds(above + 1, step.left, 32, leaf);
    proof {
        a_puncture_keeps_every_other_leaf(prefix as nat, depth as nat, above as nat, leaf as nat);
        assert(left ==> kept(prefix as nat, depth as nat, above as nat, leaf as nat));
    }
    assert(!(gone && left));
}

/// A node derives exactly the leaves of its range, which is what the check of a cover compares.
pub(crate) fn a_node_derives_the_leaves_of_its_range(depth: u8, prefix: u64, leaf: u64)
    requires planted(depth, prefix),
{
    let (start, end) = leaves(depth, prefix);
    let derived = holds(depth, prefix, 32, leaf);
    proof {
        let wide = width(depth as nat) as int;
        let high = leaf as int / wide;
        lemma_pow2_pos((32 - depth) as nat);
        lemma_fundamental_div_mod(leaf as int, wide);
        lemma_mod_pos_bound(leaf as int, wide);
        assert(high == prefix ==> wide * high == prefix * wide) by (nonlinear_arith);
        assert(high < prefix ==> wide * high + wide <= prefix * wide) by (nonlinear_arith) requires wide > 0;
        assert(high > prefix ==> wide * high >= prefix * wide + wide) by (nonlinear_arith) requires wide > 0;
    }
    assert(derived <==> start <= leaf < end);
}

}
