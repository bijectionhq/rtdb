//! Lists of shared things that hold each of them once, as a read holds its contexts and the owners of what it reads.
//!
//! The proof in `verification/verus/shared_once` assumes that comparison tests handle identity and cloning preserves it.
//! Both callers use `Arc::ptr_eq` and `Arc::clone` for that purpose.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(not(verus_keep_ghost))]
pub(crate) trait Known {}
#[cfg(not(verus_keep_ghost))]
impl<T: ?Sized> Known for std::sync::Arc<T> {}

#[cfg(verus_keep_ghost)]
verus! {

pub trait Known {
    /// Which thing this handle leads to.
    spec fn leads_to(&self) -> int;
}

pub open spec fn holds<T: Known>(list: Seq<T>, thing: int) -> bool {
    exists|i: int| 0 <= i < list.len() && (#[trigger] list[i]).leads_to() == thing
}

pub open spec fn once_each<T: Known>(list: Seq<T>) -> bool {
    forall|i: int, j: int| 0 <= i < j < list.len() ==> (#[trigger] list[i]).leads_to() != (#[trigger] list[j]).leads_to()
}

pub proof fn one_more<T: Known>(list: Seq<T>, one: T)
    ensures
        forall|thing: int| #[trigger] holds(list.push(one), thing) == (holds(list, thing) || thing == one.leads_to()),
        once_each(list) && !holds(list, one.leads_to()) ==> once_each(list.push(one)),
{
    let next = list.push(one);
    assert forall|thing: int| #[trigger] holds(next, thing) == (holds(list, thing) || thing == one.leads_to()) by {
        if holds(list, thing) {
            let i = choose|i: int| 0 <= i < list.len() && (#[trigger] list[i]).leads_to() == thing;
            assert(next[i] == list[i]);
        }
        if thing == one.leads_to() { assert(next[list.len() as int] == one); }
        if holds(next, thing) {
            let i = choose|i: int| 0 <= i < next.len() && (#[trigger] next[i]).leads_to() == thing;
            if i < list.len() { assert(next[i] == list[i]); }
        }
    }
    if once_each(list) && !holds(list, one.leads_to()) {
        assert forall|i: int, j: int| 0 <= i < j < next.len()
            implies (#[trigger] next[i]).leads_to() != (#[trigger] next[j]).leads_to() by {
            assert(next[i] == list[i]);
            if j < list.len() { assert(next[j] == list[j]); }
        }
    }
}

pub open spec fn compares<T: Known, Same: Fn(&T, &T) -> bool>(same: Same) -> bool {
    &&& forall|a: &T, b: &T| #[trigger] same.requires((a, b))
    &&& forall|a: &T, b: &T, out: bool| #[trigger] same.ensures((a, b), out) ==> out == (a.leads_to() == b.leads_to())
}

pub open spec fn shares<T: Known, Share: Fn(&T) -> T>(share: Share) -> bool {
    &&& forall|a: &T| #[trigger] share.requires((a,))
    &&& forall|a: &T, out: T| #[trigger] share.ensures((a,), out) ==> out.leads_to() == a.leads_to()
}

} // verus!

#[cfg(all(verus_keep_ghost, feature = "verus"))]
#[verifier::external]
mod believed {
    use vstd::prelude::*;
    vstd::prelude::verus! {
        #[verifier::external]
        impl<T: ?Sized> super::Known for std::sync::Arc<T> {
            open spec fn leads_to(&self) -> int { 0 }
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires compares(*same),
    ensures out == holds(list@, one.leads_to()),
))]
fn is_held<T: Known, Same: Fn(&T, &T) -> bool>(list: &[T], one: &T, same: &Same) -> bool {
    let mut read = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            compares(*same),
            read <= list@.len(),
            forall|i: int| 0 <= i < read ==> (#[trigger] list@[i]).leads_to() != one.leads_to(),
        decreases list@.len() - read,
    ))]
    while read < list.len() {
        if same(&list[read], one) { return true; }
        read += 1;
    }
    false
}

/// `kept` with everything of `more` that it does not hold yet, each once and in the order of `more`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires compares(same), shares(share),
    ensures
        forall|thing: int| #[trigger] holds(out@, thing) == (holds(kept@, thing) || holds(more@, thing)),
        once_each(kept@) ==> once_each(out@),
        kept@.len() <= out@.len(),
        forall|i: int| 0 <= i < kept@.len() ==> #[trigger] out@[i] == kept@[i],
))]
pub(crate) fn joined<T: Known, Same: Fn(&T, &T) -> bool, Share: Fn(&T) -> T>(
    kept: Vec<T>, more: &[T], same: Same, share: Share,
) -> Vec<T> {
    let mut out = kept;
    let mut read = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            compares(same), shares(share),
            read <= more@.len(),
            forall|thing: int| #[trigger] holds(out@, thing) == (holds(kept@, thing) || holds(more@.take(read as int), thing)),
            once_each(kept@) ==> once_each(out@),
            kept@.len() <= out@.len(),
            forall|i: int| 0 <= i < kept@.len() ==> #[trigger] out@[i] == kept@[i],
        decreases more@.len() - read,
    ))]
    while read < more.len() {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(more@.take(read + 1) =~= more@.take(read as int).push(more@[read as int]));
            one_more(more@.take(read as int), more@[read as int]);
        }
        if !is_held(&out, &more[read], &same) {
            let one = share(&more[read]);
            #[cfg(verus_keep_ghost)]
            proof! { one_more(out@, one); }
            out.push(one);
        }
        read += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(more@.take(read as int) =~= more@); }
    out
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use super::*;

    #[test]
    fn plain_values_do_not_acquire_handle_identity_on_erasure() {
        trait Candidate<Kind> { fn check() {} }
        impl<T> Candidate<()> for T {}
        struct Handle;
        impl<T: Known> Candidate<Handle> for T {}

        <u64 as Candidate<_>>::check();
        <Box<u64> as Candidate<_>>::check();
    }

    #[test]
    fn a_join_distinguishes_allocations_behind_trait_objects() {
        let a: Arc<dyn Send + Sync> = Arc::new(1);
        let b: Arc<dyn Send + Sync> = Arc::new(1);
        let out = joined(vec![a.clone()], &[a.clone(), b.clone()], Arc::ptr_eq, Arc::clone);
        assert_eq!(out.len(), 2);
        assert!([a, b].iter().zip(&out).all(|(one, held)| Arc::ptr_eq(one, held)));
    }

    #[test]
    fn a_joined_list_holds_each_handle_once_and_the_first_list_first() {
        let (a, b, c) = (Arc::new(1), Arc::new(1), Arc::new(1));
        let out = joined(vec![b.clone(), a.clone()], &[a.clone(), c.clone(), c.clone()], Arc::ptr_eq, Arc::clone);
        assert_eq!(out.len(), 3);
        assert!([b, a, c].iter().zip(&out).all(|(one, held)| Arc::ptr_eq(one, held)));
    }
}
