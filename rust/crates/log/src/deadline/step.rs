//! Whether a head takes new deadline roots.
//!
//! New roots are computed from old ones, and they hold every deadline that the old ones held. So they replace those old ones
//! only: over other roots they would lose what stood there. Roots are digests of what they hold, so equal roots hold the same.
//!
//! `verification/verus/deadline_step` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use {vstd::prelude::*, vstd::std_specs::cmp::*};

/// Roots `to`, computed from the roots `from`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Step<T> {
    from: T,
    to: T,
}

/// What a head answers to a step.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Placed<T> {
    /// The head takes these roots.
    Names(T),
    /// An append whose outcome is not settled may still change the roots.
    Undecided,
    /// The head names other roots than the ones that the step began at.
    Elsewhere,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn exact<T: PartialEq>() -> bool {
    T::obeys_eq_spec() && forall|a: T, b: T| #[trigger] a.eq_spec(&b) <==> a == b
}

impl<T> Step<T> {
    pub closed spec fn start(self) -> T { self.from }

    pub closed spec fn end(self) -> T { self.to }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<T: Copy + PartialEq> Step<T> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.start() == from, out.end() == to))]
    pub fn new(from: T, to: T) -> Self { Self { from, to } }

    /// A publication that changes no root.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.start() == roots, out.end() == roots))]
    pub fn same(roots: T) -> Self { Self { from: roots, to: roots } }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.end()))]
    pub fn to(self) -> T { self.to }

    /// The answer of a head that names `current`, with or without an unsettled append.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires exact::<T>(),
        ensures
            out is Undecided <==> pending,
            out matches Placed::Names(next) ==> next == self.end() && current == self.start(),
            !pending && current == self.start() ==> out is Names,
    ))]
    pub fn over(self, current: T, pending: bool) -> Placed<T> {
        if pending {
            Placed::Undecided
        } else if current == self.from {
            Placed::Names(self.to)
        } else {
            Placed::Elsewhere
        }
    }
}

/// Whether a step tells a fire: it names a fired root that the head did not name, and the slots moved with it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> names_fired && !same_fired && !same_slots))]
pub fn fires(names_fired: bool, same_fired: bool, same_slots: bool) -> bool {
    names_fired && !same_fired && !same_slots
}
