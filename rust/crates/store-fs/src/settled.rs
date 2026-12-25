//! When what a directory shows may be told to a caller. Verus area `settled_names`.
//!
//! The file of the root's exclusive lock counts the changes to the names under the root. A handle raises the count, under the
//! lock, before it changes a name. So a handle that finds its own count again knows that nobody else changed a name since,
//! and that the directories it synced are still durable as it sees them.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// When a directory is synced for an answer.
#[derive(Clone, Copy)]
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub(crate) enum Step {
    /// The operation has changed nothing and stands for no change.
    Before,
    /// The operation made a change, or answers for an earlier attempt that may have made it.
    After,
}

/// What a directory showed, or a change to it, before the directory was synced. An earlier change may be visible only in the
/// cache of the machine, and a loss of power takes it back. So the value comes out only through [`Self::settled`].
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) struct Unsettled<T> {
    value: T,
    /// Something was there. Without it the value tells that something is absent.
    found: bool,
    step: Step,
}

/// The sync of the directory of an answer.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) enum Flush<E> {
    /// This handle found the directory durable, and nobody changed a name since.
    Known,
    /// The objects of the caller are leases. A loss of power ends each process that could hold one, so nobody is promised that
    /// a lease outlasts it.
    Lease,
    /// The directory is not there, and its root is. No operation removes a directory, so this one never held an object.
    Nowhere(E),
    Ran(Result<(), E>),
}

/// An answer that cannot be given.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub(crate) struct Refused<E> {
    pub(crate) error: E,
    /// A change may stand all the same.
    pub(crate) unknown: bool,
}

#[cfg(verus_keep_ghost)]
verus! {

impl<T> Unsettled<T> {
    pub(crate) closed spec fn shown(self) -> T { self.value }
    pub(crate) closed spec fn is_found(self) -> bool { self.found }
    pub(crate) closed spec fn during(self) -> Step { self.step }
}

impl<E> Flush<E> {
    /// An answer that found something, or that found nothing, survives a loss of power as far as it is promised to.
    pub(crate) open spec fn vouches(self, found: bool) -> bool {
        match self {
            Flush::Known | Flush::Lease => true,
            Flush::Nowhere(_) => !found,
            Flush::Ran(ran) => ran is Ok,
        }
    }

    pub(crate) open spec fn error(self) -> E {
        match self {
            Flush::Nowhere(error) => error,
            Flush::Ran(ran) => ran->Err_0,
            _ => arbitrary(),
        }
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<T> Unsettled<T> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.shown() == value, out.is_found() == found, out.during() == step,
    ))]
    pub(crate) fn new(value: T, found: bool, step: Step) -> Self {
        Self { value, found, step }
    }

    /// The value, and whether to remember that its directory is durable.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Ok <==> flush.vouches(self.is_found()),
        out matches Ok(told) ==> told.0 == self.shown() && (told.1 <==> flush is Ran),
        out matches Err(refused) ==> refused.error == flush.error() && (refused.unknown <==> self.during() is After),
    ))]
    pub(crate) fn settled<E>(self, flush: Flush<E>) -> Result<(T, bool), Refused<E>> {
        let unknown = matches!(self.step, Step::After);
        match flush {
            Flush::Known | Flush::Lease => Ok((self.value, false)),
            Flush::Nowhere(error) => if self.found { Err(Refused { error, unknown }) } else { Ok((self.value, false)) },
            Flush::Ran(Ok(())) => Ok((self.value, true)),
            Flush::Ran(Err(error)) => Err(Refused { error, unknown }),
        }
    }
}

/// Whether another handle may have changed a name since this one held the lock last, when the count was `settled`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (settled != count)))]
pub(crate) fn is_changed(settled: u64, count: u64) -> bool {
    settled != count
}

/// The count to store before a name changes. `None`: there is none left.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> count == u64::MAX,
    out matches Some(next) ==> next == count + 1,
))]
pub(crate) fn raised(count: u64) -> Option<u64> {
    if count < u64::MAX { Some(count + 1) } else { None }
}
