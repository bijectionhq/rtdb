//! A canonical leaf is retained exactly while it has a positive number of contributors.

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[repr(transparent)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Contributions(u64);

#[cfg(verus_keep_ghost)]
verus! {

impl Contributions {
    pub(super) closed spec fn count(self) -> int { self.0 as int }

    #[verifier::type_invariant]
    closed spec fn positive(self) -> bool { self.0 > 0 }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Contributions {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.count() == 1))]
    pub(super) fn one() -> Self {
        Self(1)
    }

    /// Stage the final count so installation cannot overflow after another leaf has changed.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            self.count() >= 1,
            (out is Some) == (self.count() + added.count() <= u64::MAX),
            out matches Some(total) ==> total.count() == self.count() + added.count(),
    ))]
    pub(super) fn combined(self, added: Self) -> Option<Self> {
        #[cfg(verus_keep_ghost)]
        proof! { use_type_invariant(&self); }
        match self.0.checked_add(added.0) {
            Some(total) => Some(Self(total)),
            None => None,
        }
    }

    /// Only the last contributor removes a leaf.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            self.count() >= 1,
            (out is None) == (self.count() == 1),
            out matches Some(rest) ==> rest.count() + 1 == self.count(),
    ))]
    pub(super) fn retracted(self) -> Option<Self> {
        #[cfg(verus_keep_ghost)]
        proof! { use_type_invariant(&self); }
        if self.0 == 1 { None } else { Some(Self(self.0 - 1)) }
    }
}

/// Count the collection itself in the limit. A duplicate consumes no component.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (added == 0 || retained + added < limit),
))]
pub(super) fn components_fit(retained: usize, added: usize, limit: usize) -> bool {
    added == 0 || (retained < limit && added < limit - retained)
}
