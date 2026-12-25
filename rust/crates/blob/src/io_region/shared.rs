//! Lists of shared things that hold each of them once, as a read holds its contexts and the owners of what it reads.
//!
//! What makes two of them the same is the premise [`Shared`]. `verification/verus/shared_once` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
use std::sync::Arc;
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use vstd::prelude::*;

#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
pub(crate) trait Known {}
#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
impl<T> Known for T {}

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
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

} // verus!

/// A handle that others may hold as well.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
pub(crate) trait Shared: Known + Sized {
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out == (self.leads_to() == other.leads_to())))]
    fn same(&self, other: &Self) -> bool;

    /// One more handle to the same thing.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out.leads_to() == self.leads_to()))]
    fn share(&self) -> Self;
}

#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
impl<T: ?Sized> Shared for Arc<T> {
    fn same(&self, other: &Self) -> bool { Arc::ptr_eq(self, other) }
    fn share(&self) -> Self { Arc::clone(self) }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out == holds(list@, one.leads_to())))]
fn is_held<T: Shared>(list: &[T], one: &T) -> bool {
    let mut read = 0;
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        invariant
            read <= list@.len(),
            forall|i: int| 0 <= i < read ==> (#[trigger] list@[i]).leads_to() != one.leads_to(),
        decreases list@.len() - read,
    ))]
    while read < list.len() {
        if list[read].same(one) { return true; }
        read += 1;
    }
    false
}

/// `kept` with everything of `more` that it does not hold yet, each once and in the order of `more`.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    forall|thing: int| #[trigger] holds(out@, thing) == (holds(kept@, thing) || holds(more@, thing)),
    once_each(kept@) ==> once_each(out@),
    kept@.len() <= out@.len(),
    forall|i: int| 0 <= i < kept@.len() ==> #[trigger] out@[i] == kept@[i],
))]
pub(crate) fn joined<T: Shared>(kept: Vec<T>, more: &[T]) -> Vec<T> {
    let mut out = kept;
    let mut read = 0;
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        invariant
            read <= more@.len(),
            forall|thing: int| #[trigger] holds(out@, thing) == (holds(kept@, thing) || holds(more@.take(read as int), thing)),
            once_each(kept@) ==> once_each(out@),
            kept@.len() <= out@.len(),
            forall|i: int| 0 <= i < kept@.len() ==> #[trigger] out@[i] == kept@[i],
        decreases more@.len() - read,
    ))]
    while read < more.len() {
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            assert(more@.take(read + 1) =~= more@.take(read as int).push(more@[read as int]));
            one_more(more@.take(read as int), more@[read as int]);
        }
        if !is_held(&out, &more[read]) {
            let one = more[read].share();
            #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
            proof! { one_more(out@, one); }
            out.push(one);
        }
        read += 1;
    }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { assert(more@.take(read as int) =~= more@); }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_joined_list_holds_each_handle_once_and_the_first_list_first() {
        let (a, b, c) = (Arc::new(1), Arc::new(1), Arc::new(1));
        let out = joined(vec![b.clone(), a.clone()], &[a.clone(), c.clone(), c.clone()]);
        assert_eq!(out.len(), 3);
        assert!([b, a, c].iter().zip(&out).all(|(one, held)| Arc::ptr_eq(one, held)));
    }
}
