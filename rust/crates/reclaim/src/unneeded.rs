//! The evidence that one object can be deleted: nobody can need it.
//!
//! A wrong value deletes stored bytes, so it is neither `Clone` nor `Copy`. The close of the object's name takes it
//! (`rtdb_unit_store::retirement::RetirementProbe::close_after`), and so does the deletion of an object whose family
//! closes no name (`ObjectRetirement::retire_ungated`), as [`Abandoned`]. `verification/verus/reclaim_kernel_step` mounts this file.
#![allow(unexpected_cfgs)]

use rtdb_blob::{Observed, ReadSince};
use rtdb_unit_contract::key::ObjectKey;
use rtdb_storage_encoding::coord::DatabaseId;

use crate::kernel_step::{Removal, removal_step};
#[cfg(verus_keep_ghost)]
use {crate::kernel_step::removal_of, vstd::prelude::*};

/// Nobody can need `object`, which `database` retired or uploaded, by readings that all hold from `since`.
///
/// ```compile_fail,E0382
/// fn twice(evidence: rtdb_reclaim::Unneeded) -> (rtdb_reclaim::Unneeded, rtdb_reclaim::Unneeded) { (evidence, evidence) }
/// ```
///
/// ```compile_fail,E0599
/// fn copied(evidence: rtdb_reclaim::Unneeded) -> rtdb_reclaim::Unneeded { evidence.clone() }
/// ```
#[must_use]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Unneeded { database: DatabaseId, object: ObjectKey, since: ReadSince }

/// [`Unneeded`] for an object of a database that ended. Nothing closes the name, so a write can follow the readings. No
/// reader opens an ended database, and its next inventory finds what was written late, so that write serves nobody.
#[must_use]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Abandoned(Unneeded);

#[cfg(verus_keep_ghost)]
verus! {
    impl Unneeded {
        pub closed spec fn of_database(&self) -> DatabaseId { self.database }
        pub closed spec fn of_object(&self) -> ObjectKey { self.object }
        pub closed spec fn holds_from(&self) -> ReadSince { self.since }
    }

    impl Abandoned {
        pub closed spec fn evidence(&self) -> Unneeded { self.0 }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Unneeded {
    /// The one constructor. It forms the evidence exactly where the kernel's step deletes, and otherwise answers what
    /// keeps the object. That each fact is true of this database and object, and that `since` is the earliest place of
    /// all of them, is for the functions of [`crate::removal`], its only callers.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        (out is Ok) == (removal_of(coverage_known, unsettled, reached, unrooted_tail, live_claim) is Delete),
        out matches Ok(unneeded) ==> unneeded.of_database() == database && unneeded.of_object() == object
            && unneeded.holds_from() == since,
        out matches Err(kept) ==> kept == removal_of(coverage_known, unsettled, reached, unrooted_tail, live_claim),
    ))]
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn decide<R>(
        database: DatabaseId, object: ObjectKey,
        coverage_known: bool, unsettled: bool, reached: Option<R>, unrooted_tail: bool, live_claim: bool,
        since: ReadSince,
    ) -> Result<Self, Removal<R>> {
        let step = removal_step(coverage_known, unsettled, reached, unrooted_tail, live_claim);
        if !matches!(step, Removal::Delete) { return Err(step); }
        Ok(Self { database, object, since })
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.of_database()))]
    pub fn database(&self) -> DatabaseId { self.database }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures *out == self.of_object()))]
    pub fn object(&self) -> &ObjectKey { &self.object }

    /// The same evidence once it also rests on a reading from `other`. The place only moves back.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.of_database() == self.of_database(), out.of_object() == self.of_object(),
        out.holds_from().place() <= self.holds_from().place(), out.holds_from().place() <= other.place(),
    ))]
    pub fn earliest(self, other: ReadSince) -> Self {
        Self { database: self.database, object: self.object, since: self.since.earliest(other) }
    }

    /// The evidence for a name that is never closed: it forms only where the database of the object `ended`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        (out is Some) == ended,
        out matches Some(abandoned) ==> abandoned.evidence().of_database() == self.of_database()
            && abandoned.evidence().of_object() == self.of_object()
            && abandoned.evidence().holds_from().place() <= self.holds_from().place()
            && abandoned.evidence().holds_from().place() <= since.place(),
    ))]
    pub(crate) fn abandoned(self, ended: bool, since: ReadSince) -> Option<Abandoned> {
        if ended { Some(Abandoned(self.earliest(since))) } else { None }
    }

    /// Whether this is about `object`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self.of_object().raw() == object.raw())))]
    pub fn names(&self, object: &ObjectKey) -> bool {
        let same = self.object.as_str().as_bytes() == object.as_str().as_bytes();
        #[cfg(verus_keep_ghost)]
        proof! { if same { assert(self.object.raw() =~= object.raw()); } }
        same
    }

    /// Whether every reading behind this began after the observation had answered.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self.holds_from().place() > observed.place())))]
    pub fn follows(&self, observed: Observed) -> bool { self.since.follows(observed) }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Abandoned {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures *out == self.evidence().of_object()))]
    pub fn object(&self) -> &ObjectKey { &self.0.object }
}
