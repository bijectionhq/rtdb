//! Which names a retirement takes, and what a caller may conclude from the register of one.
//!
//! `verification/verus/unit_retirement` mounts this file.

#![allow(unexpected_cfgs)]

use crate::unit_name::KeyFamily;
use super::admission::{Admission, Change, LateSend, RecoveryTarget};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How a caller wants an object gone.
#[derive(Clone, Copy)]
pub(super) enum Job {
    /// Through the closed register of its name.
    Retire,
    /// The same, for a name found by a scan of the registers.
    Resume,
    /// Without a register, for a name of an ended database.
    Unfenced,
    /// Out of ephemeral custody.
    Lease,
}

/// Read-only projection of a permanent admission. No observation here
/// authorizes closing an open name or recreating a missing register.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub enum RetirementState {
    Open,
    Owed,
    Settled,
}

/// Why a register can't be edited so.
pub(super) enum Barred {
    /// The name is given up for good. Only this permits choosing another name.
    Closed,
    Conflict,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The family has a register for each name, which has to be closed before the object goes.
pub(super) open spec fn gated(family: KeyFamily) -> bool {
    family.storage() is Unit || family is RootOfPositions
}

pub(super) open spec fn takes(job: Job, family: KeyFamily) -> bool {
    match job {
        Job::Retire => gated(family),
        Job::Resume => family is RootOfPositions,
        Job::Unfenced => !gated(family),
        Job::Lease => family is HeldAnswer,
    }
}

/// No reader takes what a late send stores under a closed name of `family`.
pub(super) open spec fn unread(family: KeyFamily) -> bool {
    family is Object || family is CatalogPage || family is ErasurePatch || family is AdapterEvidence
        || family is RootOfPositions
}

}

/// Whether `job` may delete objects of `family`. `covers` says that the right to delete is one over the mount at hand.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (covers && takes(job, family)),))]
pub(super) fn admits(job: Job, family: KeyFamily, covers: bool) -> bool {
    covers && match job {
        Job::Retire => family.requires_close(),
        Job::Resume => matches!(family, KeyFamily::RootOfPositions),
        Job::Unfenced => !family.requires_close(),
        Job::Lease => matches!(family, KeyFamily::HeldAnswer),
    }
}

/// What an unanswered send to a name of `family` can still do after the close. A writer claims each upload of the four
/// sealed families under the keyring that seals it before it sends, and collection gives up a claim only once that keyring
/// opens the object no more. A root opens without a key, but no reader of a listed root takes one whose name is closed
/// (`UnitStore::name_is_closed`), and the writer publishes a root only after its answer. The bytes of every other family
/// open, or have no claim that names their keyring.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures (out is Unreadable) == unread(family),))]
pub(super) fn late_send(family: KeyFamily) -> LateSend {
    match family {
        KeyFamily::Object | KeyFamily::CatalogPage | KeyFamily::ErasurePatch | KeyFamily::AdapterEvidence
            | KeyFamily::RootOfPositions => LateSend::Unreadable,
        KeyFamily::EraseLedger | KeyFamily::EraseProgress | KeyFamily::WrappedTokenKey | KeyFamily::HeldAnswer
            | KeyFamily::ManifestOfIds | KeyFamily::CollectionOfNames => LateSend::Readable,
    }
}

/// Whether a send is over, so that its register counts it no longer. `unknown` is `None` for a send that the provider carried
/// out or that never left, and otherwise says whether its failure leaves open what became of it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (unknown != Some(true)),))]
pub(super) fn is_over(unknown: Option<bool>) -> bool { !matches!(unknown, Some(true)) }

/// Whether a listed register of `size` bytes is a settled one. `header` is the length of the format tag before the record. No
/// edit leaves that state, so an older listing is right about it too.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures forall|state: Admission| #[trigger] state.valid() && header + state.record().wire().len() == size ==>
        out == (state is Settled),
))]
pub(super) fn listed_settled(size: u64, header: u64) -> bool {
    match size.checked_sub(header) {
        Some(record) => Admission::settled_length(record),
        None => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Admission {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures (out is Open) == (self is Open), (out is Owed) == (self is Closed), (out is Settled) == (self is Settled),
    ))]
    pub(super) fn state(&self) -> RetirementState {
        match self {
            Self::Open { .. } => RetirementState::Open,
            Self::Closed { .. } => RetirementState::Owed,
            Self::Settled => RetirementState::Settled,
        }
    }

    /// Whether the open name has a registered transfer to `bucket`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == (Self::prior(*sample) matches Self::Open { target: RecoveryTarget::Bucket(held), .. }
            && held@ == bucket@),
    ))]
    pub(super) fn ships_to<T>(sample: &Option<(Self, T)>, bucket: &str) -> bool {
        match sample {
            Some((Self::Open { target: RecoveryTarget::Bucket(held), .. }, _)) => held.as_str() == bucket,
            _ => false,
        }
    }

    /// Whether the name is open and no transfer was ever registered for it.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == (Self::prior(*sample) matches Self::Open { target: RecoveryTarget::Local, .. }),
    ))]
    pub(super) fn is_local<T>(sample: &Option<(Self, T)>) -> bool {
        matches!(sample, None | Some((Self::Open { target: RecoveryTarget::Local, .. }, _)))
    }

    /// [`Self::edit`], with the reason where it refuses. An answer to a closed name is refused, so nothing publishes the
    /// upload. A transfer to one is a conflict like any other, because its caller looks for no other name.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires Self::prior(sample).valid(),
        ensures
            (out is Ok) == Self::prior(sample).permits(change),
            out matches Ok((guard, raw)) ==> guard == Self::guard(sample)
                && Self::prior(sample).replacement(change, raw@),
            out matches Err(barred) ==>
                (barred is Closed) == (!(Self::prior(sample) is Open) && !(change is Ship)),
    ))]
    pub(super) fn admitted<T>(sample: Option<(Self, T)>, change: Change<'_>) -> Result<(Option<T>, Vec<u8>), Barred> {
        if Self::retired(&sample) && !matches!(change, Change::Ship(_)) { return Err(Barred::Closed); }
        match Self::edit(sample, change) {
            Some(edit) => Ok(edit),
            None => Err(Barred::Conflict),
        }
    }
}
