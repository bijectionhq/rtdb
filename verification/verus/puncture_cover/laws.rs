// Which leaves a subtree derives, and which ones a puncture keeps (`rtdb_keys` `ggm::Cover::puncture`).
use crate::cut::{Subtree, a_puncture_keeps_every_other_leaf, covers, cut, kept, parts_cover, reaches};
use crate::path::{holds, leaves, planted, turn, width};
use vstd::arithmetic::{
    div_mod::{lemma_fundamental_div_mod, lemma_mod_pos_bound},
    power2::lemma_pow2_pos,
};
use vstd::prelude::*;

verus! {

/// The half that a step leaves derives no leaf of the punctured subtree, which lies in the half that it takes.
pub(crate) fn a_step_leaves_no_punctured_leaf(prefix: u64, depth: u8, above: u8, leaf: u64)
    requires above < depth <= 32,
{
    let step = turn(prefix, depth, above);
    let gone = holds(depth, prefix, 32, leaf);
    let left = holds(above + 1, step.left, 32, leaf);
    proof {
        a_puncture_keeps_every_other_leaf(prefix as nat, depth as nat, above as nat, leaf as nat);
        reveal(kept);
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

/// A puncture takes the leaves of its subtree and no leaf beside it, whatever the cover was.
pub(crate) fn a_puncture_takes_its_subtree_and_nothing_beside_it(nodes: &[Subtree], gone: Subtree, leaf: Ghost<nat>)
    requires
        gone.depth <= 32,
        forall|i: int| 0 <= i < nodes@.len() ==> (#[trigger] nodes@[i]).depth <= 32,
{
    let parts = cut(nodes, gone);
    assert(reaches(gone, leaf@) ==> !parts_cover(nodes@, parts@, leaf@));
    assert(covers(nodes@, leaf@) && !reaches(gone, leaf@) ==> parts_cover(nodes@, parts@, leaf@));
}

}
