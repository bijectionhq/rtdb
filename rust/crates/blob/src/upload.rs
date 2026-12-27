//! What a provider's observation proves of one exact staged or fork upload.

use logkeeper_proto::{ImmutableSettlement, TaggedSettlement};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a read-back decides for an immutable, create-only staged or fork upload
/// bound to both expected content (size + digest) and a unique per-attempt
/// upload operation identity (`rtdb_upload_op`).
///
/// This separates provider facts (whether THIS exact upload operation committed
/// the occupying object) from content convergence (whether another operation
/// placed identical immutable bytes at the key).
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum StagedUploadSettlement {
    /// The object is present, matches expected content, and carries this exact
    /// upload's operation identity: this upload committed.
    Owned,
    /// The object is present and matches expected content, but carries another
    /// upload's operation identity (or none): this upload did not create the
    /// occupying object.
    OtherOperation,
    /// The object is present with different content (size or digest mismatch):
    /// a definite conflict regardless of operation metadata.
    Conflict,
    /// The key is absent on read-back: nothing is observed at the key.
    Unsettled,
}

/// Settles an operation- and content-bound staged or fork upload from one
/// read-back:
/// - `observed_present`: `true` iff an object currently exists at the target key.
/// - `content_matches`: `true` iff the observed object matches expected size
///   and digest (and any provider-verified checksum/tag binding).
/// - `operation_matches`: `true` iff the observed object carries this exact
///   upload attempt's unique operation identity.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    if !observed_present {
        out == StagedUploadSettlement::Unsettled
    } else if !content_matches {
        out == StagedUploadSettlement::Conflict
    } else if operation_matches {
        out == StagedUploadSettlement::Owned
    } else {
        out == StagedUploadSettlement::OtherOperation
    }
))]
pub fn settle_staged_upload(
    observed_present: bool,
    content_matches: bool,
    operation_matches: bool,
) -> StagedUploadSettlement {
    if !observed_present {
        StagedUploadSettlement::Unsettled
    } else if !content_matches {
        StagedUploadSettlement::Conflict
    } else if operation_matches {
        StagedUploadSettlement::Owned
    } else {
        StagedUploadSettlement::OtherOperation
    }
}

/// Projects [`StagedUploadSettlement`] onto immutable same-content convergence
/// ([`ImmutableSettlement`]), forgetting operation identity.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match settlement {
        StagedUploadSettlement::Owned | StagedUploadSettlement::OtherOperation => ImmutableSettlement::Won,
        StagedUploadSettlement::Conflict => ImmutableSettlement::Conflict,
        StagedUploadSettlement::Unsettled => ImmutableSettlement::Unsettled,
    }
))]
pub fn staged_upload_content(settlement: StagedUploadSettlement) -> ImmutableSettlement {
    match settlement {
        StagedUploadSettlement::Owned | StagedUploadSettlement::OtherOperation => {
            ImmutableSettlement::Won
        }
        StagedUploadSettlement::Conflict => ImmutableSettlement::Conflict,
        StagedUploadSettlement::Unsettled => ImmutableSettlement::Unsettled,
    }
}

/// Projects this observation onto the same create-only mutation as the operation id.
/// Only a present object with both matching content and matching id can credit this attempt.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match settlement {
        StagedUploadSettlement::Owned => TaggedSettlement::Landed,
        StagedUploadSettlement::OtherOperation | StagedUploadSettlement::Conflict => TaggedSettlement::Lost,
        StagedUploadSettlement::Unsettled => TaggedSettlement::Resend,
    }
))]
pub fn staged_upload_operation(settlement: StagedUploadSettlement) -> TaggedSettlement {
    match settlement {
        StagedUploadSettlement::Owned => TaggedSettlement::Landed,
        StagedUploadSettlement::OtherOperation | StagedUploadSettlement::Conflict => TaggedSettlement::Lost,
        StagedUploadSettlement::Unsettled => TaggedSettlement::Resend,
    }
}

/// Strength of the provider answer for one exact native handle.
/// The caller checks identity before using either projection.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ForkCancellation {
    /// Excludes every late transfer from this handle.
    Fenced,
    /// No empty allocation remains. An already authorized transfer may still land.
    AllocationReleased,
    Unconfirmed,
}

impl ForkCancellation {
    /// Sufficient for an allocation which never acquired payload authority.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == !matches!(self, ForkCancellation::Unconfirmed)
    ))]
    pub fn releases_allocation(self) -> bool {
        matches!(self, Self::Fenced | Self::AllocationReleased)
    }

    /// The fence input to settle_cancelled_upload after payload authorization.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == matches!(self, ForkCancellation::Fenced)
    ))]
    pub fn fences_transfer(self) -> bool {
        matches!(self, Self::Fenced)
    }
}

/// What cancellation plus read-back decides for a staged or fork upload.
///
/// Only two facts terminate an upload safely:
/// 1. The provider confirms THIS exact single-use upload already committed
///    ([`Self::Committed`]), or
/// 2. The provider fenced cancellation (`provider_fenced == true`), ruling out
///    any late write from this handle, so read-back decides [`Self::ConvergedOther`],
///    [`Self::Conflict`], or [`Self::Abandoned`].
///
/// Whenever `provider_fenced == false` (racing S3 multipart completion, delayed
/// Azure block-list commit, or ambiguous GCS `2xx` cancel) and this exact
/// upload is not confirmed [`Self::Committed`], the upload remains
/// [`Self::Pending`] — never dismissing an unfenced handle that could still
/// land late or resurrect an erased key.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum CancelSettlement {
    /// This exact upload operation committed the expected immutable content.
    Committed,
    /// Cancellation was fenced and another operation already placed identical
    /// immutable content at the key.
    ConvergedOther,
    /// Cancellation was fenced and rival bytes occupy the key.
    Conflict,
    /// Cancellation was fenced and the key is absent: no late write can land.
    Abandoned,
    /// Cancellation was not fenced and this exact upload is not confirmed to
    /// have committed: a late write cannot be ruled out.
    Pending,
}

/// Settles a cancelled staged or fork upload from provider fence strength and
/// read-back evidence, delegating object classification to
/// [`settle_staged_upload`].
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    if observed_present && content_matches && operation_matches {
        out == CancelSettlement::Committed
    } else if !provider_fenced {
        out == CancelSettlement::Pending
    } else if !observed_present {
        out == CancelSettlement::Abandoned
    } else if content_matches {
        out == CancelSettlement::ConvergedOther
    } else {
        out == CancelSettlement::Conflict
    }
))]
pub fn settle_cancelled_upload(
    provider_fenced: bool,
    observed_present: bool,
    content_matches: bool,
    operation_matches: bool,
) -> CancelSettlement {
    match settle_staged_upload(observed_present, content_matches, operation_matches) {
        StagedUploadSettlement::Owned => CancelSettlement::Committed,
        StagedUploadSettlement::OtherOperation => {
            if provider_fenced {
                CancelSettlement::ConvergedOther
            } else {
                CancelSettlement::Pending
            }
        }
        StagedUploadSettlement::Conflict => {
            if provider_fenced {
                CancelSettlement::Conflict
            } else {
                CancelSettlement::Pending
            }
        }
        StagedUploadSettlement::Unsettled => {
            if provider_fenced {
                CancelSettlement::Abandoned
            } else {
                CancelSettlement::Pending
            }
        }
    }
}

/// Whether a cancelled upload settlement has discharged the physical late-write
/// obligation (`true` iff the upload either definitely committed or was
/// provider-fenced so no late write from this handle can land).
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == !matches!(settlement, CancelSettlement::Pending)
))]
pub fn cancel_physically_settled(settlement: CancelSettlement) -> bool {
    !matches!(settlement, CancelSettlement::Pending)
}

#[cfg(test)]
mod tests {
    use super::*;
    use logkeeper_proto::{settle_immutable, settle_tagged_mutation};

    #[test]
    fn upload_observations_preserve_both_content_and_operation_identity() {
        for present in [false, true] {
            for same in [false, true] {
                for own in [false, true] {
                    let result = settle_staged_upload(present, same, own);
                    assert_eq!(staged_upload_content(result), settle_immutable(present, same));
                    assert_eq!(staged_upload_operation(result), settle_tagged_mutation(true, false, false, present, same && own, false));
                }
            }
        }
    }

    #[test]
    fn allocation_release_only_pays_unsent_custody() {
        for (answer, released, fenced) in [
            (ForkCancellation::Unconfirmed, false, false),
            (ForkCancellation::AllocationReleased, true, false),
            (ForkCancellation::Fenced, true, true),
        ] {
            assert_eq!(answer.releases_allocation(), released);
            assert_eq!(answer.fences_transfer(), fenced);
            let rival = settle_cancelled_upload(answer.fences_transfer(), true, true, false);
            assert_eq!(cancel_physically_settled(rival), fenced);
            assert_eq!(
                settle_cancelled_upload(answer.fences_transfer(), true, true, true),
                CancelSettlement::Committed,
            );
        }
    }

    #[test]
    fn cancelled_upload_settlement_never_fabricates_termination_when_unfenced() {
        // Owned commitment terminates even when provider cancellation was unconfirmed (lost success).
        for provider_fenced in [false, true] {
            assert_eq!(
                settle_cancelled_upload(provider_fenced, true, true, true),
                CancelSettlement::Committed,
            );
        }
        // Unfenced cancellation never dismisses OtherOperation, Conflict, or Unsettled (absence).
        for present in [false, true] {
            for content_matches in [false, true] {
                for op_matches in [false, true] {
                    if !(present && content_matches && op_matches) {
                        assert_eq!(
                            settle_cancelled_upload(false, present, content_matches, op_matches),
                            CancelSettlement::Pending,
                        );
                    }
                }
            }
        }
        // Fenced cancellation classifies all non-owned observations definitively.
        assert_eq!(settle_cancelled_upload(true, true, true, false), CancelSettlement::ConvergedOther);
        assert_eq!(settle_cancelled_upload(true, true, false, false), CancelSettlement::Conflict);
        assert_eq!(settle_cancelled_upload(true, true, false, true), CancelSettlement::Conflict);
        assert_eq!(settle_cancelled_upload(true, false, false, false), CancelSettlement::Abandoned);
        assert_eq!(settle_cancelled_upload(true, false, true, true), CancelSettlement::Abandoned);
    }
}
