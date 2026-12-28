//! What a puncture leaves of a keyring's cover.
//!
//! A node inside the punctured subtree goes. One that holds it is split along the path to it, and only the halves that the
//! path leaves stay. Every other node stays whole. So the cover still derives every leaf that it derived before, but none of
//! the punctured ones (`cut`). `super::Cover::puncture` only computes the seeds of the halves.
//!
//! The Verus area `puncture_cover` proves this file.

#![allow(unexpected_cfgs)]

use super::path::{holds, turn};
#[cfg(verus_keep_ghost)]
use {
    super::path::{beside, width},
    vstd::{
        arithmetic::{div_mod::lemma_div_denominator, power2::{lemma2_to64, lemma_pow2_adds, lemma_pow2_pos, lemma_pow2_unfold, pow2}},
        prelude::*,
    },
};

/// The subtree of the leaves whose top `depth` bits are `prefix`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq, PartialOrd, Ord))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) struct Subtree {
    pub(crate) depth: u8,
    pub(crate) prefix: u64,
}

/// One step towards a punctured subtree.
#[derive(Clone, Copy)]
pub(super) struct Step {
    /// The half that the path leaves. It stays in the cover.
    pub(super) left: Subtree,
    /// The half that the path takes: zero is the lower, one the upper.
    pub(super) bit: u64,
}

/// What stays of one node, which is named by its place in the cover.
pub(super) enum Part {
    Whole(usize),
    Split { node: usize, steps: Vec<Step> },
}

#[cfg(verus_keep_ghost)]
verus! {

/// The subtree of `prefix` at `depth` derives `leaf`.
pub(super) open spec fn derives(depth: nat, prefix: nat, leaf: nat) -> bool { leaf / width(depth) == prefix }

/// `leaf` lies in a half that the path to the subtree of `prefix` at `depth` leaves below `above`.
#[verifier::opaque]
pub(super) open spec fn kept(prefix: nat, depth: nat, above: nat, leaf: nat) -> bool
    decreases depth - above,
{
    above < depth && (derives(above + 1, beside((prefix / pow2((depth - above - 1) as nat)) as nat), leaf)
        || kept(prefix, depth, above + 1, leaf))
}

pub(super) open spec fn reaches(at: Subtree, leaf: nat) -> bool { derives(at.depth as nat, at.prefix as nat, leaf) }

/// A node of the cover derives `leaf`.
pub(super) open spec fn covers(nodes: Seq<Subtree>, leaf: nat) -> bool {
    exists|i: int| 0 <= i < nodes.len() && reaches(#[trigger] nodes[i], leaf)
}

/// One of the halves that the path leaves derives `leaf`.
pub(super) open spec fn left_by(steps: Seq<Step>, leaf: nat) -> bool {
    exists|i: int| 0 <= i < steps.len() && reaches((#[trigger] steps[i]).left, leaf)
}

pub(super) open spec fn part_reaches(nodes: Seq<Subtree>, part: Part, leaf: nat) -> bool {
    match part {
        Part::Whole(node) => node < nodes.len() && reaches(nodes[node as int], leaf),
        Part::Split { node: _, steps } => left_by(steps@, leaf),
    }
}

/// What stays of the cover derives `leaf`.
pub(super) open spec fn parts_cover(nodes: Seq<Subtree>, parts: Seq<Part>, leaf: nat) -> bool {
    exists|i: int| 0 <= i < parts.len() && part_reaches(nodes, #[trigger] parts[i], leaf)
}

/// A subtree is its two halves, which share no leaf.
pub(super) proof fn two_halves_make_a_subtree(above: nat, taken: nat, leaf: nat)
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
pub(super) proof fn a_puncture_keeps_every_other_leaf(prefix: nat, depth: nat, above: nat, leaf: nat)
    requires above <= depth <= 32,
    ensures
        derives(above, (prefix / pow2((depth - above) as nat)) as nat, leaf)
            <==> derives(depth, prefix, leaf) || kept(prefix, depth, above, leaf),
        !(derives(depth, prefix, leaf) && kept(prefix, depth, above, leaf)),
    decreases depth - above,
{
    reveal(kept);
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

/// A leaf of a subtree lies in the one subtree at each depth above that holds it.
proof fn a_leaf_has_one_subtree_at_each_depth(depth: nat, prefix: nat, above: nat, leaf: nat)
    requires above <= depth <= 32, derives(depth, prefix, leaf),
    ensures leaf / width(above) == prefix / pow2((depth - above) as nat),
{
    let (narrow, more) = ((32 - depth) as nat, (depth - above) as nat);
    lemma_pow2_pos(narrow);
    lemma_pow2_pos(more);
    lemma_pow2_adds(narrow, more);
    assert(narrow + more == (32 - above) as nat);
    lemma_div_denominator(leaf as int, pow2(narrow) as int, pow2(more) as int);
}

proof fn one_more_node(nodes: Seq<Subtree>, node: Subtree, leaf: nat)
    ensures covers(nodes.push(node), leaf) <==> covers(nodes, leaf) || reaches(node, leaf),
{
    let more = nodes.push(node);
    assert(more[nodes.len() as int] == node);
    if covers(more, leaf) {
        let i = choose|i: int| 0 <= i < more.len() && reaches(#[trigger] more[i], leaf);
        if i < nodes.len() { assert(more[i] == nodes[i]); }
    }
    if covers(nodes, leaf) {
        let i = choose|i: int| 0 <= i < nodes.len() && reaches(#[trigger] nodes[i], leaf);
        assert(more[i] == nodes[i]);
    }
}

proof fn one_more_step(steps: Seq<Step>, step: Step, leaf: nat)
    ensures left_by(steps.push(step), leaf) <==> left_by(steps, leaf) || reaches(step.left, leaf),
{
    let more = steps.push(step);
    assert(more[steps.len() as int] == step);
    if left_by(more, leaf) {
        let i = choose|i: int| 0 <= i < more.len() && reaches((#[trigger] more[i]).left, leaf);
        if i < steps.len() { assert(more[i] == steps[i]); }
    }
    if left_by(steps, leaf) {
        let i = choose|i: int| 0 <= i < steps.len() && reaches((#[trigger] steps[i]).left, leaf);
        assert(more[i] == steps[i]);
    }
}

proof fn one_more_part(nodes: Seq<Subtree>, parts: Seq<Part>, part: Part, leaf: nat)
    ensures parts_cover(nodes, parts.push(part), leaf) <==> parts_cover(nodes, parts, leaf) || part_reaches(nodes, part, leaf),
{
    let more = parts.push(part);
    assert(more[parts.len() as int] == part);
    if parts_cover(nodes, more, leaf) {
        let i = choose|i: int| 0 <= i < more.len() && part_reaches(nodes, #[trigger] more[i], leaf);
        if i < parts.len() { assert(more[i] == parts[i]); }
    }
    if parts_cover(nodes, parts, leaf) {
        let i = choose|i: int| 0 <= i < parts.len() && part_reaches(nodes, #[trigger] parts[i], leaf);
        assert(more[i] == parts[i]);
    }
}

} // verus!

/// The steps from the depth `above` to `gone`. The halves that they leave derive what the path does not take.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires above <= gone.depth <= 32,
    ensures
        forall|leaf: nat| #[trigger] left_by(out@, leaf) <==> kept(gone.prefix as nat, gone.depth as nat, above as nat, leaf),
        out@.len() == gone.depth - above,
        forall|i: int| 0 <= i < out@.len() ==> (#[trigger] out@[i]).left.depth == above + i + 1
            && out@[i].bit == (gone.prefix as nat / pow2((gone.depth - above - i - 1) as nat)) % 2,
))]
fn steps(gone: Subtree, above: u8) -> Vec<Step> {
    let mut out: Vec<Step> = Vec::new();
    let mut depth = above;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            above <= depth <= gone.depth <= 32,
            out@.len() == depth - above,
            forall|leaf: nat| #[trigger] kept(gone.prefix as nat, gone.depth as nat, above as nat, leaf)
                <==> left_by(out@, leaf) || kept(gone.prefix as nat, gone.depth as nat, depth as nat, leaf),
            forall|i: int| 0 <= i < out@.len() ==> (#[trigger] out@[i]).left.depth == above + i + 1
                && out@[i].bit == (gone.prefix as nat / pow2((gone.depth - above - i - 1) as nat)) % 2,
        decreases gone.depth - depth,
    ))]
    while depth < gone.depth {
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = out@; }
        let taken = turn(gone.prefix, gone.depth, depth);
        let step = Step { left: Subtree { depth: depth + 1, prefix: taken.left }, bit: taken.bit };
        out.push(step);
        #[cfg(verus_keep_ghost)]
        proof! {
            let (prefix, end) = (gone.prefix as nat, gone.depth as nat);
            assert forall|leaf: nat| #[trigger] kept(prefix, end, above as nat, leaf)
                <==> left_by(out@, leaf) || kept(prefix, end, (depth + 1) as nat, leaf) by {
                one_more_step(before, step, leaf);
                reveal(kept);
                assert(kept(prefix, end, depth as nat, leaf)
                    <==> reaches(step.left, leaf) || kept(prefix, end, (depth + 1) as nat, leaf));
            }
        }
        depth += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|leaf: nat| #[trigger] left_by(out@, leaf)
            <==> kept(gone.prefix as nat, gone.depth as nat, above as nat, leaf) by {
            reveal(kept);
            assert(!kept(gone.prefix as nat, gone.depth as nat, depth as nat, leaf));
        }
    }
    out
}

/// What stays of `nodes` without `gone`: every leaf that they derive and `gone` does not, and no other.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        gone.depth <= 32,
        forall|i: int| 0 <= i < nodes@.len() ==> (#[trigger] nodes@[i]).depth <= 32,
    ensures
        forall|leaf: nat| #[trigger] parts_cover(nodes@, out@, leaf) <==> covers(nodes@, leaf) && !reaches(gone, leaf),
))]
pub(super) fn cut(nodes: &[Subtree], gone: Subtree) -> Vec<Part> {
    let mut out: Vec<Part> = Vec::new();
    let mut at: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= nodes@.len(),
            gone.depth <= 32,
            forall|i: int| 0 <= i < nodes@.len() ==> (#[trigger] nodes@[i]).depth <= 32,
            forall|leaf: nat| #[trigger] parts_cover(nodes@, out@, leaf)
                <==> covers(nodes@.subrange(0, at as int), leaf) && !reaches(gone, leaf),
        decreases nodes@.len() - at,
    ))]
    while at < nodes.len() {
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = out@; }
        let node = nodes[at];
        let part = if node.depth < gone.depth {
            if holds(node.depth, node.prefix, gone.depth, gone.prefix) {
                Some(Part::Split { node: at, steps: steps(gone, node.depth) })
            } else {
                Some(Part::Whole(at))
            }
        } else if holds(gone.depth, gone.prefix, node.depth, node.prefix) {
            None
        } else {
            Some(Part::Whole(at))
        };
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost told = part; }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|leaf: nat| (match told { Some(stays) => part_reaches(nodes@, stays, leaf), None => false })
                <==> #[trigger] reaches(node, leaf) && !reaches(gone, leaf) by {
                if node.depth < gone.depth {
                    a_puncture_keeps_every_other_leaf(gone.prefix as nat, gone.depth as nat, node.depth as nat, leaf);
                    if reaches(gone, leaf) {
                        a_leaf_has_one_subtree_at_each_depth(gone.depth as nat, gone.prefix as nat, node.depth as nat, leaf);
                    }
                } else if reaches(node, leaf) {
                    a_leaf_has_one_subtree_at_each_depth(node.depth as nat, node.prefix as nat, gone.depth as nat, leaf);
                }
            }
        }
        if let Some(part) = part {
            out.push(part);
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            let seen = nodes@.subrange(0, at as int);
            assert(nodes@.subrange(0, at + 1) =~= seen.push(node));
            assert forall|leaf: nat| #[trigger] parts_cover(nodes@, out@, leaf)
                <==> covers(nodes@.subrange(0, at + 1), leaf) && !reaches(gone, leaf) by {
                one_more_node(seen, node, leaf);
                assert(parts_cover(nodes@, before, leaf) <==> covers(seen, leaf) && !reaches(gone, leaf));
                assert(reaches(node, leaf) || !reaches(node, leaf));
                match told {
                    Some(stays) => { one_more_part(nodes@, before, stays, leaf); }
                    None => {}
                }
            }
        }
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(nodes@.subrange(0, at as int) =~= nodes@); }
    out
}
