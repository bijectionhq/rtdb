//! A run of inner joins in another order joins the same inputs under the same tests.
//!
//! The order comes from a search over estimates that nobody has to trust. [`run_of`] takes a run apart: the joins and the
//! selections of a plan down to the inputs that are neither. [`further_tests`] compares the plan with the query. It answers
//! only where the plan joins each input as often as the query does and asks each test of the query as often, and it gives
//! the tests that the plan asks besides. The caller must know those to follow from the query's own.
//!
//! An inner join of a run of inputs is the selection of its tests over their pairs, in whichever order they stand (Lean
//! `Plan.Rule.joinComm`, `joinAssoc`, `selectIntoCondition`, `conditionIntoLeft`). Verus area `join_order` checks the code.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::{multiset::Multiset, prelude::*};

/// One node of a join run, referring to its children by earlier indices in the run's node table.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum JoinNode {
    /// An inner join of `left` and `right`, and the tests of its condition.
    Join { left: usize, right: usize, tests: Vec<usize> },
    /// A selection over `input`.
    Select { input: usize, tests: Vec<usize> },
    /// Any other plan, identified by its input id.
    Input(usize),
}

#[cfg(verus_keep_ghost)]
verus! {

/// Each node refers only to strictly earlier nodes in the table, so the table is acyclic.
pub open spec fn well_formed(nodes: Seq<JoinNode>) -> bool {
    forall|at: int| 0 <= at < nodes.len() ==> match #[trigger] nodes[at] {
        JoinNode::Join { left, right, .. } => (left as int) < at && (right as int) < at,
        JoinNode::Select { input, .. } => (input as int) < at,
        JoinNode::Input(_) => true,
    }
}

/// The inputs that the run joins, each as often as it stands there.
#[verifier::opaque]
pub open spec fn inputs_of(nodes: Seq<JoinNode>, at: int) -> Multiset<usize>
    decreases at,
{
    if 0 <= at < nodes.len() {
        match nodes[at] {
            JoinNode::Join { left, right, .. } => if (left as int) < at && (right as int) < at {
                inputs_of(nodes, left as int).add(inputs_of(nodes, right as int))
            } else {
                Multiset::empty()
            },
            JoinNode::Select { input, .. } => if (input as int) < at {
                inputs_of(nodes, input as int)
            } else {
                Multiset::empty()
            },
            JoinNode::Input(id) => Multiset::singleton(id),
        }
    } else {
        Multiset::empty()
    }
}

/// The tests that the run asks, each as often as it asks it.
#[verifier::opaque]
pub open spec fn tests_of(nodes: Seq<JoinNode>, at: int) -> Multiset<usize>
    decreases at,
{
    if 0 <= at < nodes.len() {
        match nodes[at] {
            JoinNode::Join { left, right, tests } => if (left as int) < at && (right as int) < at {
                tests@.to_multiset().add(tests_of(nodes, left as int).add(tests_of(nodes, right as int)))
            } else {
                Multiset::empty()
            },
            JoinNode::Select { input, tests } => if (input as int) < at {
                tests@.to_multiset().add(tests_of(nodes, input as int))
            } else {
                Multiset::empty()
            },
            JoinNode::Input(_) => Multiset::empty(),
        }
    } else {
        Multiset::empty()
    }
}

#[verifier::opaque]
pub open spec fn size_of_run(nodes: Seq<JoinNode>, at: int) -> nat
    decreases at,
{
    if 0 <= at < nodes.len() {
        match nodes[at] {
            JoinNode::Join { left, right, .. } => if (left as int) < at && (right as int) < at {
                1 + size_of_run(nodes, left as int) + size_of_run(nodes, right as int)
            } else {
                1
            },
            JoinNode::Select { input, .. } => if (input as int) < at {
                1 + size_of_run(nodes, input as int)
            } else {
                1
            },
            JoinNode::Input(_) => 1,
        }
    } else {
        0
    }
}

/// What a stack of node indices still holds.
#[verifier::opaque]
pub open spec fn held_inputs(nodes: Seq<JoinNode>, pending: Seq<usize>) -> Multiset<usize>
    decreases pending.len(),
{
    if pending.len() == 0 {
        Multiset::empty()
    } else {
        held_inputs(nodes, pending.drop_last()).add(inputs_of(nodes, pending.last() as int))
    }
}

#[verifier::opaque]
pub open spec fn held_tests(nodes: Seq<JoinNode>, pending: Seq<usize>) -> Multiset<usize>
    decreases pending.len(),
{
    if pending.len() == 0 {
        Multiset::empty()
    } else {
        held_tests(nodes, pending.drop_last()).add(tests_of(nodes, pending.last() as int))
    }
}

#[verifier::opaque]
pub open spec fn held_size(nodes: Seq<JoinNode>, pending: Seq<usize>) -> nat
    decreases pending.len(),
{
    if pending.len() == 0 {
        0
    } else {
        held_size(nodes, pending.drop_last()) + size_of_run(nodes, pending.last() as int)
    }
}

proof fn holds_one_more(nodes: Seq<JoinNode>, pending: Seq<usize>, node: usize)
    ensures
        held_inputs(nodes, pending.push(node)) == held_inputs(nodes, pending).add(inputs_of(nodes, node as int)),
        held_tests(nodes, pending.push(node)) == held_tests(nodes, pending).add(tests_of(nodes, node as int)),
        held_size(nodes, pending.push(node)) == held_size(nodes, pending) + size_of_run(nodes, node as int),
{
    reveal(held_inputs);
    reveal(held_tests);
    reveal(held_size);
    assert(pending.push(node).drop_last() =~= pending);
    assert(pending.push(node).last() == node);
}

proof fn empty_stack(nodes: Seq<JoinNode>, pending: Seq<usize>)
    requires pending.len() == 0,
    ensures
        held_inputs(nodes, pending) == Multiset::<usize>::empty(),
        held_tests(nodes, pending) == Multiset::<usize>::empty(),
        held_size(nodes, pending) == 0,
{
    reveal(held_inputs);
    reveal(held_tests);
    reveal(held_size);
}

proof fn nothing_is_held()
    ensures
        Seq::<usize>::empty().to_multiset() == Multiset::<usize>::empty(),
{
    broadcast use vstd::multiset::group_multiset_axioms;
    let none = Seq::<usize>::empty();
    vstd::seq_lib::to_multiset_len(none);
    vstd::multiset::lemma_multiset_empty_len(none.to_multiset());
    assert(none.to_multiset() =~= Multiset::<usize>::empty());
}

} // verus!

/// The inputs and the tests of a run of joins.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct JoinRun { pub inputs: Vec<usize>, pub tests: Vec<usize> }

/// Takes a run of joins apart.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        well_formed(nodes@),
        root < nodes@.len(),
    ensures
        out.inputs@.to_multiset() == inputs_of(nodes@, root as int),
        out.tests@.to_multiset() == tests_of(nodes@, root as int),
))]
pub fn run_of(nodes: &[JoinNode], root: usize) -> JoinRun {
    let mut inputs: Vec<usize> = Vec::new();
    let mut tests: Vec<usize> = Vec::new();
    let mut pending: Vec<usize> = Vec::new();
    pending.push(root);
    #[cfg(verus_keep_ghost)]
    proof! {
        broadcast use vstd::multiset::group_multiset_axioms;
        nothing_is_held();
        empty_stack(nodes@, Seq::empty());
        holds_one_more(nodes@, Seq::empty(), root);
        assert(pending@ =~= Seq::<usize>::empty().push(root));
        assert(inputs@ =~= Seq::<usize>::empty());
        assert(tests@ =~= Seq::<usize>::empty());
        assert(inputs@.to_multiset().add(held_inputs(nodes@, pending@)) =~= inputs_of(nodes@, root as int));
        assert(tests@.to_multiset().add(held_tests(nodes@, pending@)) =~= tests_of(nodes@, root as int));
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            well_formed(nodes@),
            root < nodes@.len(),
            forall|k: int| 0 <= k < pending@.len() ==> (#[trigger] pending@[k]) < nodes@.len(),
            inputs@.to_multiset().add(held_inputs(nodes@, pending@)) == inputs_of(nodes@, root as int),
            tests@.to_multiset().add(held_tests(nodes@, pending@)) == tests_of(nodes@, root as int),
        ensures
            pending@.len() == 0,
        decreases held_size(nodes@, pending@),
    ))]
    loop {
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost before = pending@;
            let ghost had_inputs = inputs@;
            let ghost had_tests = tests@;
        }
        let Some(at) = pending.pop() else { break };
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost rest = pending@; }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(before =~= rest.push(at));
            assert(at < nodes@.len());
            holds_one_more(nodes@, rest, at);
            reveal(inputs_of);
            reveal(tests_of);
            reveal(size_of_run);
        }
        match &nodes[at] {
            JoinNode::Join { left, right, tests: found } => {
                let left = *left;
                let right = *right;
                let mut k: usize = 0;
                #[cfg_attr(verus_keep_ghost, verus_spec(
                    invariant
                        k <= found@.len(),
                        tests@ == had_tests + found@.take(k as int),
                    decreases found@.len() - k,
                ))]
                while k < found.len() {
                    tests.push(found[k]);
                    #[cfg(verus_keep_ghost)]
                    proof! {
                        assert(found@.take(k + 1) =~= found@.take(k as int).push(found@[k as int]));
                        assert(tests@ =~= had_tests + found@.take(k + 1));
                    }
                    k += 1;
                }
                pending.push(right);
                pending.push(left);
                #[cfg(verus_keep_ghost)]
                proof! {
                    broadcast use vstd::multiset::group_multiset_axioms;
                    assert(found@.take(found@.len() as int) =~= found@);
                    holds_one_more(nodes@, rest, right);
                    holds_one_more(nodes@, rest.push(right), left);
                    assert(pending@ =~= rest.push(right).push(left));
                    assert(tests@ =~= had_tests + found@);
                    vstd::seq_lib::lemma_multiset_commutative(had_tests, found@);
                    assert(inputs@.to_multiset().add(held_inputs(nodes@, pending@))
                        =~= had_inputs.to_multiset().add(held_inputs(nodes@, before)));
                    assert(tests@.to_multiset().add(held_tests(nodes@, pending@))
                        =~= had_tests.to_multiset().add(held_tests(nodes@, before)));
                }
            }
            JoinNode::Select { input, tests: found } => {
                let input = *input;
                let mut k: usize = 0;
                #[cfg_attr(verus_keep_ghost, verus_spec(
                    invariant
                        k <= found@.len(),
                        tests@ == had_tests + found@.take(k as int),
                    decreases found@.len() - k,
                ))]
                while k < found.len() {
                    tests.push(found[k]);
                    #[cfg(verus_keep_ghost)]
                    proof! {
                        assert(found@.take(k + 1) =~= found@.take(k as int).push(found@[k as int]));
                        assert(tests@ =~= had_tests + found@.take(k + 1));
                    }
                    k += 1;
                }
                pending.push(input);
                #[cfg(verus_keep_ghost)]
                proof! {
                    broadcast use vstd::multiset::group_multiset_axioms;
                    assert(found@.take(found@.len() as int) =~= found@);
                    holds_one_more(nodes@, rest, input);
                    assert(pending@ =~= rest.push(input));
                    assert(tests@ =~= had_tests + found@);
                    vstd::seq_lib::lemma_multiset_commutative(had_tests, found@);
                    assert(tests@.to_multiset().add(held_tests(nodes@, pending@))
                        =~= had_tests.to_multiset().add(held_tests(nodes@, before)));
                }
            }
            JoinNode::Input(id) => {
                let id = *id;
                inputs.push(id);
                #[cfg(verus_keep_ghost)]
                proof! {
                    broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};
                    assert(inputs@ =~= had_inputs.push(id));
                    assert(inputs@.to_multiset().add(held_inputs(nodes@, pending@))
                        =~= had_inputs.to_multiset().add(held_inputs(nodes@, before)));
                    assert(tests@.to_multiset().add(held_tests(nodes@, pending@))
                        =~= had_tests.to_multiset().add(held_tests(nodes@, before)));
                }
            }
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        broadcast use vstd::multiset::group_multiset_axioms;
        empty_stack(nodes@, pending@);
        assert(inputs@.to_multiset() =~= inputs_of(nodes@, root as int));
        assert(tests@.to_multiset() =~= tests_of(nodes@, root as int));
    }
    JoinRun { inputs, tests }
}

/// The first of `items` that is `one`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(at) ==> at < items@.len() && items@[at as int] == one,
))]
fn place_of(items: &[usize], one: usize) -> Option<usize> {
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= items@.len(),
        decreases items@.len() - at,
    ))]
    while at < items.len() {
        if items[at] == one { return Some(at); }
        at += 1;
    }
    None
}

/// What `offered` holds besides `wanted`, or none where it lacks one of them.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(further) ==>
            offered@.to_multiset() == wanted@.to_multiset().add(further@.to_multiset()),
))]
fn besides(wanted: Vec<usize>, offered: Vec<usize>) -> Option<Vec<usize>> {
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost all_wanted = wanted@.to_multiset();
        let ghost all_offered = offered@.to_multiset();
    }
    let mut wanted = wanted;
    let mut offered = offered;
    let mut further: Vec<usize> = Vec::new();
    #[cfg(verus_keep_ghost)]
    proof! {
        broadcast use vstd::multiset::group_multiset_axioms;
        nothing_is_held();
        assert(further@ =~= Seq::<usize>::empty());
        assert(all_offered.add(wanted@.to_multiset())
            =~= all_wanted.add(further@.to_multiset()).add(offered@.to_multiset()));
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            all_offered.add(wanted@.to_multiset())
                == all_wanted.add(further@.to_multiset()).add(offered@.to_multiset()),
        ensures
            offered@.len() == 0,
        decreases offered@.len(),
    ))]
    loop {
        #[cfg(verus_keep_ghost)]
        proof_decl! {
            let ghost had_offered = offered@;
            let ghost had_wanted = wanted@;
            let ghost had_further = further@;
        }
        let Some(one) = offered.pop() else { break };
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost item = one; }
        #[cfg(verus_keep_ghost)]
        proof! { assert(had_offered =~= offered@.push(item)); }
        match place_of(wanted.as_slice(), one) {
            Some(at) => {
                let _ = wanted.remove(at);
                #[cfg(verus_keep_ghost)]
                proof! {
                    broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};
                    assert(had_wanted.contains(had_wanted[at as int]));
                    assert(had_wanted.to_multiset().count(item) > 0);
                    assert(wanted@ =~= had_wanted.remove(at as int));
                    assert(had_wanted.to_multiset() =~= wanted@.to_multiset().insert(item));
                }
            }
            None => further.push(one),
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            broadcast use {vstd::multiset::group_multiset_axioms, vstd::seq_lib::group_to_multiset_ensures};
            assert(had_offered.to_multiset() =~= offered@.to_multiset().insert(item));
            assert(further@ == had_further || further@ =~= had_further.push(item));
            let now = all_offered.add(wanted@.to_multiset());
            let then = all_wanted.add(further@.to_multiset()).add(offered@.to_multiset());
            assert forall|e: usize| now.count(e) == then.count(e) by {
                let was = all_offered.add(had_wanted.to_multiset());
                assert(was.count(e) == all_wanted.add(had_further.to_multiset()).add(had_offered.to_multiset()).count(e));
            }
            assert(now =~= then);
        }
    }
    if wanted.len() != 0 { return None; }
    #[cfg(verus_keep_ghost)]
    proof! {
        broadcast use vstd::multiset::group_multiset_axioms;
        nothing_is_held();
        assert(wanted@ =~= Seq::<usize>::empty());
        assert(offered@ =~= Seq::<usize>::empty());
        assert(all_offered =~= all_offered.add(wanted@.to_multiset()));
        assert(all_offered =~= all_wanted.add(further@.to_multiset()));
    }
    Some(further)
}

/// The tests that `plan` asks besides those of the run `query`, or none where `plan` is not the same run: it joins the same
/// inputs, each as often, and asks each test of the query as often.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        well_formed(nodes@),
        root < nodes@.len(),
    ensures
        out matches Some(further) ==> {
            &&& inputs_of(nodes@, root as int) == query.inputs@.to_multiset()
            &&& tests_of(nodes@, root as int) == query.tests@.to_multiset().add(further@.to_multiset())
        },
))]
pub fn further_tests(query: JoinRun, nodes: &[JoinNode], root: usize) -> Option<Vec<usize>> {
    let found = run_of(nodes, root);
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost wanted = query.inputs@; }
    let JoinRun { inputs, tests } = query;
    let Some(other_inputs) = besides(inputs, found.inputs) else { return None };
    if other_inputs.len() != 0 { return None; }
    #[cfg(verus_keep_ghost)]
    proof! {
        broadcast use vstd::multiset::group_multiset_axioms;
        nothing_is_held();
        assert(other_inputs@ =~= Seq::<usize>::empty());
        assert(wanted.to_multiset().add(other_inputs@.to_multiset()) =~= wanted.to_multiset());
    }
    besides(tests, found.tests)
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    enum Plan { Table(usize), Select(Box<Plan>, Vec<usize>), Join(Box<Plan>, Box<Plan>, Vec<usize>) }
    use Plan::{Join, Select, Table};

    fn encode(plan: Plan, out: &mut Vec<JoinNode>) -> usize {
        let node = match plan {
            Table(id) => JoinNode::Input(id),
            Select(input, tests) => {
                let input = encode(*input, out);
                JoinNode::Select { input, tests }
            }
            Join(left, right, tests) => {
                let left = encode(*left, out);
                let right = encode(*right, out);
                JoinNode::Join { left, right, tests }
            }
        };
        let id = out.len();
        out.push(node);
        id
    }

    fn join(left: Plan, right: Plan, tests: &[usize]) -> Plan { Join(Box::new(left), Box::new(right), tests.to_vec()) }
    fn further(plan: Plan) -> Option<Vec<usize>> {
        let mut query_nodes = Vec::new();
        let query_root = encode(
            join(join(Table(1), Table(2), &[12]), Select(Box::new(Table(3)), vec![3]), &[23, 23]),
            &mut query_nodes,
        );
        let mut plan_nodes = Vec::new();
        let plan_root = encode(plan, &mut plan_nodes);
        further_tests(run_of(&query_nodes, query_root), &plan_nodes, plan_root)
    }

    #[test]
    fn another_order_has_the_same_inputs_and_asks_each_test_as_often() {
        assert_eq!(further(join(Table(1), join(Table(3), Table(2), &[23, 3, 23]), &[12])), Some(vec![]));
        assert_eq!(further(join(Table(1), join(Table(3), Table(2), &[23, 13, 3, 23]), &[12])), Some(vec![13]));
        assert_eq!(further(join(Table(1), join(Table(3), Table(2), &[23, 23]), &[12])), None);
        assert_eq!(further(join(Table(1), join(Table(3), Table(2), &[23, 3]), &[12])), None);
        assert_eq!(further(join(Table(1), Table(2), &[12, 3, 23, 23])), None);
        assert_eq!(further(join(join(Table(1), Table(3), &[23, 3, 23]), join(Table(2), Table(2), &[]), &[12])), None);
    }
}
