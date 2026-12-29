//! One walk over the nodes of a tree. A check over a whole plan sees every node, each once.
//!
//! A check that missed a node would take a plan with a volatile call for one that can run once, or a new column for one
//! that no node uses. [`nodes`] gives the nodes with no recursion, so the depth of a plan does not bound it. Verus area
//! `node_walk` proves that the list is the tree in its written order: a node, then the nodes of each of its inputs.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(not(verus_keep_ghost))]
pub trait Rooted: Sized {}

/// The immediate children of a relation node, in written order.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum ChildInputs<T> {
    Leaf,
    One(T),
    Pair(T, T),
}

#[cfg(verus_keep_ghost)]
verus! {

/// A node with its inputs. The height falls towards the leaves.
pub trait Rooted: Sized {
    spec fn inputs(&self) -> Seq<Self>;

    spec fn height(&self) -> nat;

    proof fn falls(&self)
        ensures
            forall|at: int| 0 <= at < self.inputs().len() ==> (#[trigger] self.inputs()[at]).height() < self.height();
}

/// The nodes of the tree at `node` in their written order.
pub open spec fn within<T: Rooted>(node: T) -> Seq<T>
    decreases node.height(), 1int, 0int,
{
    seq![node] + within_first(node, node.inputs().len())
}

proof fn within_head<T: Rooted>(node: T)
    ensures within(node) == seq![node] + within_first(node, node.inputs().len()),
{
    reveal(within_first);
}

/// The nodes of the first `end` inputs of `node`.
#[verifier::opaque]
pub open spec fn within_first<T: Rooted>(node: T, end: nat) -> Seq<T>
    decreases node.height(), 0int, end as int,
{
    if end == 0 {
        Seq::empty()
    } else {
        let input = node.inputs()[end - 1];
        within_first(node, (end - 1) as nat) + (if input.height() < node.height() { within(input) } else { Seq::empty() })
    }
}

/// The nodes that a stack of subtrees still holds, its top first.
#[verifier::opaque]
pub open spec fn waiting<T: Rooted>(pending: Seq<&T>) -> Seq<T>
    decreases pending.len(),
{
    if pending.len() == 0 {
        Seq::empty()
    } else {
        within(*pending.last()) + waiting(pending.drop_last())
    }
}

pub(crate) open spec fn written<T>(children: ChildInputs<&T>) -> Seq<T> {
    match children {
        ChildInputs::Leaf => Seq::empty(),
        ChildInputs::One(child) => seq![*child],
        ChildInputs::Pair(first, second) => seq![*first, *second],
    }
}

pub open spec fn on_top<T>(before: Seq<&T>, after: Seq<&T>, inputs: Seq<T>) -> bool {
    &&& after.len() == before.len() + inputs.len()
    &&& forall|at: int| 0 <= at < before.len() ==> #[trigger] after[at] == before[at]
    &&& forall|at: int| before.len() <= at < after.len() ==>
        *(#[trigger] after[at]) == inputs[after.len() - 1 - at]
}

/// `after` is the stack `before` with the inputs of `node` on it, the first on top.
pub open spec fn holds_inputs<T: Rooted>(before: Seq<&T>, after: Seq<&T>, node: T) -> bool {
    on_top(before, after, node.inputs())
}

/// The first `taken` inputs, and what the stack holds beneath them.
proof fn the_stack_holds_the_inputs<T: Rooted>(before: Seq<&T>, after: Seq<&T>, node: T, taken: nat)
    requires
        holds_inputs(before, after, node),
        taken <= node.inputs().len(),
    ensures
        waiting(after) =~= within_first(node, taken) + waiting(after.take(after.len() - taken)),
    decreases taken,
{
    reveal(within_first);
    if taken == 0 {
        assert(after.take(after.len() as int) =~= after);
    } else {
        let less = (taken - 1) as nat;
        the_stack_holds_the_inputs(before, after, node, less);
        node.falls();
        let rest = after.take(after.len() - less);
        assert(rest.last() == after[after.len() - less - 1]);
        assert(*rest.last() == node.inputs()[less as int]);
        assert(rest.drop_last() =~= after.take(after.len() - taken));
        assert(waiting(rest) == within(*rest.last()) + waiting(rest.drop_last())) by { reveal(waiting); }
    }
}

} // verus!

/// The first child must be popped next, ahead of any pending sibling.
#[cfg_attr(verus_keep_ghost, verus_spec(ensures
    on_top(old(pending)@, final(pending)@, written(children)),
))]
pub(crate) fn push_children<'a, T>(children: ChildInputs<&'a T>, pending: &mut Vec<&'a T>) {
    match children {
        ChildInputs::Leaf => {}
        ChildInputs::One(child) => pending.push(child),
        ChildInputs::Pair(first, second) => {
            pending.push(second);
            pending.push(first);
        }
    }
}

/// What the walk asks of a node.
pub trait Inputs: Rooted {
    /// Puts the inputs on the stack, the first on top.
    #[cfg_attr(verus_keep_ghost, verus_spec(ensures holds_inputs(old(pending)@, final(pending)@, *self)))]
    fn push_inputs<'a>(&'a self, pending: &mut Vec<&'a Self>);
}

/// Every node of the tree at `root`: a node before its inputs, and one input before the next.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out@.len() == within(*root).len(),
        forall|at: int| 0 <= at < out@.len() ==> *(#[trigger] out@[at]) == within(*root)[at],
))]
pub fn nodes<'a, T: Inputs>(root: &'a T) -> Vec<&'a T> {
    let mut found: Vec<&'a T> = Vec::new();
    let mut pending: Vec<&'a T> = Vec::new();
    pending.push(root);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(pending@.last() == root);
        assert(pending@.drop_last() =~= Seq::<&T>::empty());
        reveal(waiting);
        assert(waiting(pending@.drop_last()) == Seq::<T>::empty());
        assert(waiting(pending@) =~= within(*root));
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            found@.len() + waiting(pending@).len() == within(*root).len(),
            forall|at: int| 0 <= at < found@.len() ==> *(#[trigger] found@[at]) == within(*root)[at],
            waiting(pending@) =~= within(*root).skip(found@.len() as int),
        ensures
            pending@.len() == 0,
        decreases waiting(pending@).len(),
    ))]
    loop {
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = pending@; }
        let Some(node) = pending.pop() else { break };
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost rest = pending@;
            let ghost left = within(*root).skip(found@.len() as int);
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(before.last() == node);
            assert(rest =~= before.drop_last());
            assert(waiting(before) == within(*node) + waiting(rest)) by { reveal(waiting); }
        }
        found.push(node);
        node.push_inputs(&mut pending);
        #[cfg(verus_keep_ghost)]
        proof! {
            let inputs = node.inputs().len();
            the_stack_holds_the_inputs(rest, pending@, *node, inputs);
            assert(pending@.take(pending@.len() - inputs) =~= rest);
            assert(waiting(pending@) =~= within_first(*node, inputs) + waiting(rest));
            within_head(*node);
            assert(within(*node) == seq![*node] + within_first(*node, inputs));
            assert(left =~= within(*node) + waiting(rest));
            assert(left =~= seq![*node] + waiting(pending@));
            assert(left[0] == *node);
            assert(waiting(pending@) =~= left.skip(1));
            assert(left.skip(1) =~= within(*root).skip(found@.len() as int));
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(waiting(pending@) == Seq::<T>::empty()) by { reveal(waiting); } }
    found
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    struct Tree(u32, Vec<Tree>);

    impl Rooted for Tree {}

    impl Inputs for Tree {
        fn push_inputs<'a>(&'a self, pending: &mut Vec<&'a Self>) { pending.extend(self.1.iter().rev()); }
    }

    #[test]
    fn the_walk_lists_each_node_once_in_the_written_order() {
        let leaf = |name| Tree(name, Vec::new());
        let tree = Tree(0, vec![Tree(1, vec![leaf(2), leaf(3)]), leaf(4), Tree(5, vec![leaf(6)])]);
        assert_eq!(nodes(&tree).into_iter().map(|node| node.0).collect::<Vec<_>>(), [0, 1, 2, 3, 4, 5, 6]);
    }
}
