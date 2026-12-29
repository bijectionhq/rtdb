//! What a search and a join of the packed tree tell their caller: which nodes it was asked about, and which items it was given.
//!
//! The caller decides which nodes to pass over. A walk keeps in ghost sets what the caller refused and what it was given, so
//! that `searched` and `paired` can promise that nothing else is missing. The ports [`Steers`] and [`SteersPairs`] promise
//! nothing, and nothing is assumed of them. `verification/verus/box_tree` mounts this file.

#![allow(unexpected_cfgs)]

use super::nodes::{Members, Visits, VisitsPairs};

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The caller of a search. `take` says whether it wants no more.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) trait Steers<E> {
    fn charge(&mut self) -> Result<(), E>;

    fn allow(&mut self, id: usize) -> bool;

    fn take(&mut self, item: usize) -> bool;
}

/// The caller of a join. `take` says whether it wants no more.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) trait SteersPairs<E> {
    fn charge(&mut self) -> Result<(), E>;

    fn allow(&mut self, left: usize, right: usize) -> bool;

    fn take(&mut self, a: usize, b: usize) -> Result<bool, E>;
}

/// A search that its caller steers by node and by item.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) struct Search<S> {
    steer: S,
    #[cfg(verus_keep_ghost)]
    given: Ghost<Set<usize>>,
    #[cfg(verus_keep_ghost)]
    passed: Ghost<Set<usize>>,
}

/// A join that its caller steers by pair of nodes and by pair of items.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) struct Pairs<S> {
    steer: S,
    #[cfg(verus_keep_ghost)]
    given: Ghost<Set<(usize, usize)>>,
    #[cfg(verus_keep_ghost)]
    passed: Ghost<Set<(usize, usize)>>,
}

#[cfg(not(verus_keep_ghost))]
impl<S> Members for Search<S> {}
#[cfg(not(verus_keep_ghost))]
impl<S> Members for Pairs<S> {}

#[cfg(verus_keep_ghost)]
verus! {

impl<S> Members for Search<S> {
    /// The caller was given the item.
    closed spec fn seen(&self, item: usize) -> bool { self.given@.contains(item) }
    /// The caller passed over the node.
    closed spec fn refused(&self, id: usize) -> bool { self.passed@.contains(id) }
    closed spec fn seen_pair(&self, a: usize, b: usize) -> bool { false }
    closed spec fn refused_pair(&self, left: usize, right: usize) -> bool { false }
}

impl<S> Members for Pairs<S> {
    closed spec fn seen(&self, item: usize) -> bool { false }
    closed spec fn refused(&self, id: usize) -> bool { false }
    /// The caller was given the pair.
    closed spec fn seen_pair(&self, a: usize, b: usize) -> bool { self.given@.contains((a, b)) }
    /// The caller passed over the pair of nodes.
    closed spec fn refused_pair(&self, left: usize, right: usize) -> bool { self.passed@.contains((left, right)) }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<S> Search<S> {
    /// Nothing was given and nothing passed over yet.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures forall|item: usize| !(#[trigger] out.seen(item)), forall|id: usize| !(#[trigger] out.refused(id)),
    ))]
    pub(crate) fn new(steer: S) -> Self {
        Search {
            steer,
            #[cfg(verus_keep_ghost)]
            given: verus_exec_expr!(Ghost(Set::empty())),
            #[cfg(verus_keep_ghost)]
            passed: verus_exec_expr!(Ghost(Set::empty())),
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<S> Pairs<S> {
    /// Nothing was given and nothing passed over yet.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            forall|a: usize, b: usize| !(#[trigger] out.seen_pair(a, b)),
            forall|left: usize, right: usize| !(#[trigger] out.refused_pair(left, right)),
    ))]
    pub(crate) fn new(steer: S) -> Self {
        Pairs {
            steer,
            #[cfg(verus_keep_ghost)]
            given: verus_exec_expr!(Ghost(Set::empty())),
            #[cfg(verus_keep_ghost)]
            passed: verus_exec_expr!(Ghost(Set::empty())),
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<E, S> Visits<E> for Search<S>
where
    S: Steers<E>,
{
    fn enter(&mut self, id: usize) -> Result<bool, E> {
        match self.steer.charge() { Ok(()) => {}, Err(error) => return Err(error) }
        let allowed = self.steer.allow(id);
        #[cfg(verus_keep_ghost)]
        proof! { if !allowed { self.passed@ = self.passed@.insert(id); } }
        Ok(allowed)
    }

    fn visit(&mut self, item: usize) -> Result<bool, E> {
        #[cfg(verus_keep_ghost)]
        proof! { self.given@ = self.given@.insert(item); }
        Ok(self.steer.take(item))
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<E, S> VisitsPairs<E> for Pairs<S>
where
    S: SteersPairs<E>,
{
    fn charge(&mut self) -> Result<(), E> { self.steer.charge() }

    fn allow(&mut self, left: usize, right: usize) -> bool {
        let allowed = self.steer.allow(left, right);
        #[cfg(verus_keep_ghost)]
        proof! { if !allowed { self.passed@ = self.passed@.insert((left, right)); } }
        allowed
    }

    fn visit(&mut self, a: usize, b: usize) -> Result<bool, E> {
        #[cfg(verus_keep_ghost)]
        proof! { self.given@ = self.given@.insert((a, b)); }
        self.steer.take(a, b)
    }
}
