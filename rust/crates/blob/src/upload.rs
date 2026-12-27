//! What a provider's observation proves of one exact staged or fork upload.

use logkeeper_primitives::{ImmutableSettlement, TaggedSettlement};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod upload_step;

pub(crate) use upload_step::{Attachment, attachment, committed_first, fenced_content, recheck_after_cancel};

pub use upload_step::{
    CancelSettlement, ForkCancellation, StagedUploadSettlement, cancel_physically_settled, settle_cancelled_upload,
    settle_staged_upload,
};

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

#[cfg(test)]
mod tests {
    use super::*;
    use logkeeper_primitives::{settle_immutable, settle_tagged_mutation};

    #[test]
    fn only_owned_completion_overrides_cancellation_failure() {
        let cancelled = Err("cancel");
        let failed = Err::<Option<()>, _>("lookup");
        assert!(!committed_first(&failed));
        assert!(!recheck_after_cancel(&cancelled));
        assert_eq!(attachment(cancelled, failed), Err("cancel"));
        assert_eq!(attachment(cancelled, Ok(None::<()>)), Err("cancel"));
        assert_eq!(attachment(cancelled, Ok(Some(()))), Ok(Attachment::Answer(CancelSettlement::Committed)));
        for answer in [ForkCancellation::Unconfirmed, ForkCancellation::AllocationReleased, ForkCancellation::Fenced] {
            let fenced = answer == ForkCancellation::Fenced;
            assert_eq!(recheck_after_cancel(&Ok::<_, &str>(answer)), fenced);
            assert_eq!(attachment(Ok(answer), failed), Err("lookup"));
            assert_eq!(
                attachment(Ok::<_, &str>(answer), Ok(None::<()>)),
                Ok(if fenced { Attachment::ReadBack } else { Attachment::Answer(CancelSettlement::Pending) }),
            );
        }
    }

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
