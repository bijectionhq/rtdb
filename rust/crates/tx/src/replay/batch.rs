//! A staged decision bound to the exact sections it emitted.

#![allow(unexpected_cfgs)]

use super::{Arc, Binding, ResolvedTransact, StagedWrite};
use crate::transact::judged::Judged;
#[cfg(verus_keep_ghost)]
use {crate::transact::judged::staged_from, vstd::prelude::*};

/// An application decision, the rows staged from it and the binding to the sections it emitted, without retaining a second
/// batch payload.
pub struct StagedBatch {
    judged: Judged<Arc<ResolvedTransact>, Arc<StagedWrite>>,
    binding: Binding,
}

#[cfg(verus_keep_ghost)]
verus! {
    impl StagedBatch {
        pub closed spec fn record(&self) -> Arc<ResolvedTransact> { self.judged.parts().0 }

        pub closed spec fn staged(&self) -> Arc<StagedWrite> { self.judged.parts().1 }

        /// The sections that the record emitted.
        pub(super) closed spec fn bound(&self) -> Binding { self.binding }

        /// Whether the staged rows are still those of the record.
        pub closed spec fn current(&self) -> bool { self.judged.current() }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl StagedBatch {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures (out.record(), out.staged()) == judged.parts(), out.current() == judged.current(), out.bound() == binding,
    ))]
    pub(super) fn new(judged: Judged<Arc<ResolvedTransact>, Arc<StagedWrite>>, binding: Binding) -> Self {
        Self { judged, binding }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures *out == self.record()))]
    pub(super) fn shared(&self) -> &Arc<ResolvedTransact> { self.judged.record() }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures *out == self.bound()))]
    pub(super) fn binding(&self) -> &Binding { &self.binding }

    /// The staged rows, for a read of the speculative head.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures *out == self.staged()))]
    pub fn write(&self) -> &Arc<StagedWrite> { self.judged.rows() }

    /// The rows this batch may install: those staged from its record, and none once a settlement rewrote its receipt.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out.is_some() == self.current(),
            out matches Some(rows) ==> *rows == self.staged() && staged_from(self.record(), *rows),
    ))]
    pub fn installable(&self) -> Option<&Arc<StagedWrite>> { self.judged.installable() }

    /// Replaces the record by its settled form, bound to the sections it now emits.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires kept && staged_from(old(self).record(), old(self).staged()) ==> staged_from(record, old(self).staged()),
        ensures
            final(self).record() == record, final(self).staged() == old(self).staged(),
            final(self).current() == (old(self).current() && kept),
            final(self).bound() == binding,
    ))]
    pub(super) fn settle(&mut self, record: Arc<ResolvedTransact>, kept: bool, binding: Binding) {
        self.judged.settle(record, kept);
        self.binding = binding;
    }
}
