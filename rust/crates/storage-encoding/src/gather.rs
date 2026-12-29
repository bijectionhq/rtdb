//! The one walk that hashes a value with its members, over the tree of [`crate::tree`].
//!
//! Whoever hashes says of each head whether it is hashed alone or how it takes in its members: in their order, or as a
//! sum that forgets it ([`Gather`]). [`gather`] does the rest. Two laws say when values share a hash: where a comparison
//! that reads no more than the hash finds them equal (`equal_values_gather_the_same`), and where only the order of summed
//! members differs (`a_sum_forgets_the_order`).
//!
//! What stays outside the proof is the opening of a node, and the steps of the caller.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub use crate::tree::{Shape, TreeNode};
#[cfg(verus_keep_ghost)]
use {crate::tree::{Tree, TruthRule, truth, truth_from}, rtdb_scalar::truth::conjunction};

/// What the head of a node says about its hash.
#[derive(Clone, Copy)]
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub enum Gather {
    /// The hash of a node without members, or of one whose members do not count.
    Leaf(u32),
    /// The members, one after the other in their order.
    Fold,
    /// The members in any order.
    Sum,
}

#[cfg(verus_keep_ghost)]
verus! {

pub type Step = spec_fn(u32, u32) -> u32;

/// How a hash is built: what each head says, and the steps that take in one more member.
#[verifier::reject_recursive_types(H)]
pub ghost struct Hashing<H> { pub says: spec_fn(H) -> Gather, pub fold: Step, pub add: Step }

pub open spec fn gathered<H>(by: Hashing<H>, tree: Tree<H>) -> u32
    decreases tree, 0int,
{
    match (by.says)(tree.head) {
        Gather::Leaf(hash) => hash,
        Gather::Fold => run(by, by.fold, tree.members, tree.members.len() as int),
        Gather::Sum => run(by, by.add, tree.members, tree.members.len() as int),
    }
}

/// The hash after the first `upto` members.
#[verifier::opaque]
pub open spec fn run<H>(by: Hashing<H>, step: Step, members: Seq<Tree<H>>, upto: int) -> u32
    decreases members, upto,
{
    if 0 < upto <= members.len() { step(run(by, step, members, upto - 1), gathered(by, members[upto - 1])) } else { 0 }
}

/// The comparison finds no two heads equal that the hash tells apart.
pub open spec fn reads_no_more<H>(rule: TruthRule<H>, by: Hashing<H>) -> bool {
    forall|a: H, b: H| match #[trigger] rule(a, b) {
        Some(Some(true)) => (by.says)(a) == (by.says)(b) && (by.says)(a) is Leaf,
        Some(_) => true,
        None => (by.says)(a) == (by.says)(b),
    }
}

// LAW: values that a comparison finds equal share their hash, at every depth.
pub proof fn equal_values_gather_the_same<H>(rule: TruthRule<H>, by: Hashing<H>, a: Tree<H>, b: Tree<H>)
    requires reads_no_more(rule, by), truth(rule, a, b) == Some(true),
    ensures gathered(by, a) == gathered(by, b),
    decreases a, 0int,
{
    reveal(run);
    reveal(truth_from);
    let said = rule(a.head, b.head);
    if said is None {
        equal_members_gather_the_same(rule, by, a.members, b.members, 0);
        runs_agree(by, by.fold, a.members, b.members, a.members.len() as int);
        runs_agree(by, by.add, a.members, b.members, a.members.len() as int);
    }
}

proof fn equal_members_gather_the_same<H>(rule: TruthRule<H>, by: Hashing<H>, a: Seq<Tree<H>>, b: Seq<Tree<H>>, at: int)
    requires reads_no_more(rule, by), 0 <= at, a.len() == b.len(), truth_from(rule, a, b, at) == Some(true),
    ensures forall|i: int| at <= i < a.len() ==> gathered(by, #[trigger] a[i]) == gathered(by, b[i]),
    decreases a, a.len() - at,
{
    reveal(truth_from);
    if at < a.len() {
        let (first, rest) = (truth(rule, a[at], b[at]), truth_from(rule, a, b, at + 1));
        assert(conjunction(first, rest) == Some(true) ==> first == Some(true) && rest == Some(true));
        equal_values_gather_the_same(rule, by, a[at], b[at]);
        equal_members_gather_the_same(rule, by, a, b, at + 1);
    }
}

proof fn runs_agree<H>(by: Hashing<H>, step: Step, a: Seq<Tree<H>>, b: Seq<Tree<H>>, upto: int)
    requires
        a.len() == b.len(), upto <= a.len(),
        forall|i: int| 0 <= i < a.len() ==> gathered(by, #[trigger] a[i]) == gathered(by, b[i]),
    ensures run(by, step, a, upto) == run(by, step, b, upto),
    decreases upto,
{
    reveal(run);
    if 0 < upto {
        runs_agree(by, step, a, b, upto - 1);
        assert(gathered(by, a[upto - 1]) == gathered(by, b[upto - 1]));
    }
}

pub open spec fn hashes<H>(by: Hashing<H>, members: Seq<Tree<H>>) -> Seq<u32> {
    Seq::new(members.len(), |i: int| gathered(by, members[i]))
}

/// [`run`] as the fold of a sequence.
proof fn run_folds<H>(by: Hashing<H>, step: Step, members: Seq<Tree<H>>, upto: int)
    requires 0 <= upto <= members.len(),
    ensures run(by, step, members, upto) == hashes(by, members).take(upto).fold_left(0u32, step),
    decreases upto,
{
    reveal(run);
    let all = hashes(by, members);
    if 0 < upto {
        run_folds(by, step, members, upto - 1);
        assert(all.take(upto).drop_last() =~= all.take(upto - 1));
        assert(all.take(upto).last() == gathered(by, members[upto - 1]));
    }
}

// LAW: a sum depends on the hashes of its members and not on the order that they are stored in. So it holds at every
// depth: members that differ only in the order of their own members have the same hashes already.
pub proof fn a_sum_forgets_the_order<H>(by: Hashing<H>, a: Tree<H>, b: Tree<H>)
    requires
        vstd::seq_lib::commutative_foldl(by.add),
        (by.says)(a.head) is Sum, (by.says)(b.head) is Sum,
        hashes(by, a.members).to_multiset() == hashes(by, b.members).to_multiset(),
    ensures gathered(by, a) == gathered(by, b),
{
    reveal(run);
    let (one, other) = (hashes(by, a.members), hashes(by, b.members));
    run_folds(by, by.add, a.members, a.members.len() as int);
    run_folds(by, by.add, b.members, b.members.len() as int);
    assert(one.take(a.members.len() as int) =~= one);
    assert(other.take(b.members.len() as int) =~= other);
    vstd::seq_lib::lemma_fold_left_permutation(one, other, by.add, 0u32);
}

/// Successful head reads and both combination steps agree with the same hash model.
pub open spec fn implements_hash<T: TreeNode, E, S: Fn(&T) -> Result<Gather, E>, F: Fn(u32, u32) -> u32, A: Fn(u32, u32) -> u32>(
    says: S, fold: F, add: A, by: Hashing<T::Head>,
) -> bool {
    &&& forall|node: &T, said: Result<Gather, E>| #[trigger] call_ensures(says, (node,), said) && said is Ok
        ==> said->Ok_0 == (by.says)(node.tree().head)
    &&& forall|hash: u32, member: u32, next: u32| #[trigger] call_ensures(fold, (hash, member), next)
        ==> next == (by.fold)(hash, member)
    &&& forall|hash: u32, member: u32, next: u32| #[trigger] call_ensures(add, (hash, member), next)
        ==> next == (by.add)(hash, member)
}

} // verus!

/// The hash of a value. `says` reads a head or refuses it, and `fold` and `add` take one more member into a hash.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        exists|by: Hashing<T::Head>| #[trigger] implements_hash::<T, E, S, F, A>(says, fold, add, by),
        forall|node: &T| #[trigger] call_requires(says, (node,)),
        forall|hash: u32, member: u32| #[trigger] call_requires(fold, (hash, member)),
        forall|hash: u32, member: u32| #[trigger] call_requires(add, (hash, member)),
    ensures
        forall|by: Hashing<T::Head>| #[trigger] implements_hash::<T, E, S, F, A>(says, fold, add, by)
            ==> (out matches Ok(hash) ==> hash == gathered(by, value.tree())),
        out matches Err(refusal) ==> exists|node: &T| #[trigger] call_ensures(says, (node,), Err(refusal)),
    decreases value.tree(),
))]
pub fn gather<T: TreeNode, E, S, F, A>(value: &T, says: S, fold: F, add: A) -> Result<u32, E>
where S: Fn(&T) -> Result<Gather, E> + Copy, F: Fn(u32, u32) -> u32 + Copy, A: Fn(u32, u32) -> u32 + Copy {
    let head = says(value);
    let ordered = match head {
        Ok(Gather::Leaf(hash)) => return Ok(hash),
        Ok(Gather::Fold) => true,
        Ok(Gather::Sum) => false,
        Err(refusal) => {
            let out: Result<u32, E> = Err(refusal);
            #[cfg(verus_keep_ghost)]
            proof! {
                assert(call_ensures(says, (value,), Result::<Gather, E>::Err(out->Err_0)));
            }
            return out;
        }
    };
    let many = value.count();
    let mut hash = 0;
    let mut at = 0;
    #[cfg(verus_keep_ghost)]
    proof! { reveal(run); }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            many == value.tree().members.len(), at <= many,
            exists|by: Hashing<T::Head>| #[trigger] implements_hash::<T, E, S, F, A>(says, fold, add, by),
            forall|node: &T| #[trigger] call_requires(says, (node,)),
            forall|hash: u32, member: u32| #[trigger] call_requires(fold, (hash, member)),
            forall|hash: u32, member: u32| #[trigger] call_requires(add, (hash, member)),
            forall|by: Hashing<T::Head>| #[trigger] implements_hash::<T, E, S, F, A>(says, fold, add, by) ==> {
                &&& (by.says)(value.tree().head) == if ordered { Gather::Fold } else { Gather::Sum }
                &&& hash == run(by, if ordered { by.fold } else { by.add }, value.tree().members, at as int)
            },
        decreases many - at,
    ))]
    while at < many {
        let one = value.member(at);
        #[cfg(verus_keep_ghost)]
        proof! {
            reveal(run);
            crate::tree::member_decreases(value.tree(), at as int);
        }
        let said = gather(&one, says, fold, add);
        let member = match said {
            Ok(member) => member,
            Err(refusal) => return Err(refusal),
        };
        hash = if ordered { fold(hash, member) } else { add(hash, member) };
        at += 1;
    }
    Ok(hash)
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[derive(Clone)]
    enum Shown { Number(u32), List(Vec<Shown>), Set(Vec<Shown>) }

    impl Shape for Shown {}

    impl TreeNode for Shown {
        fn count(&self) -> usize { match self { Self::List(members) | Self::Set(members) => members.len(), Self::Number(_) => 0 } }
        fn member(&self, at: usize) -> Self {
            match self { Self::List(members) | Self::Set(members) => members[at].clone(), Self::Number(_) => unreachable!() }
        }
    }

    fn hash(value: &Shown) -> Result<u32, u32> {
        gather(value, |node| match node {
            Shown::Number(9) => Err(9),
            Shown::Number(number) => Ok(Gather::Leaf(*number)),
            Shown::List(_) => Ok(Gather::Fold),
            Shown::Set(_) => Ok(Gather::Sum),
        }, |hash, member| hash * 31 + member, |sum, member| sum + member)
    }

    #[test]
    fn a_list_hashes_in_order_and_a_set_in_any() {
        let numbers = |members: &[u32]| members.iter().copied().map(Shown::Number).collect::<Vec<_>>();
        assert_eq!(hash(&Shown::List(numbers(&[1, 2]))), Ok(33));
        assert_eq!(hash(&Shown::List(numbers(&[2, 1]))), Ok(63));
        for members in [[1, 2], [2, 1]] {
            assert_eq!(hash(&Shown::List(vec![Shown::Set(numbers(&members)), Shown::Number(4)])), Ok(97));
        }
        assert_eq!(hash(&Shown::Set(vec![Shown::List(numbers(&[1, 9]))])), Err(9));
    }
}
