//! What the readback of one exact upload, and the answer to its cancellation, settle.
//!
//! `verification/verus/w37_c02_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a read-back decides for an immutable, create-only staged or fork upload
/// bound to both expected content (size + digest) and a unique per-attempt
/// upload operation identity (`rtdb_upload_op`).
///
/// This separates provider facts (whether THIS exact upload operation committed
/// the occupying object) from content convergence (whether another operation
/// placed identical immutable bytes at the key).
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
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

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn staged(present: bool, same_content: bool, own: bool) -> StagedUploadSettlement {
    if !present {
        StagedUploadSettlement::Unsettled
    } else if !same_content {
        StagedUploadSettlement::Conflict
    } else if own {
        StagedUploadSettlement::Owned
    } else {
        StagedUploadSettlement::OtherOperation
    }
}

pub open spec fn cancelled(fenced: bool, present: bool, same_content: bool, own: bool) -> CancelSettlement {
    if present && same_content && own {
        CancelSettlement::Committed
    } else if !fenced {
        CancelSettlement::Pending
    } else if !present {
        CancelSettlement::Abandoned
    } else if same_content {
        CancelSettlement::ConvergedOther
    } else {
        CancelSettlement::Conflict
    }
}

/// Whether no late write of the upload can land any more.
pub open spec fn physically_settled(settlement: CancelSettlement) -> bool {
    !(settlement is Pending)
}

pub open spec fn releases(answer: ForkCancellation) -> bool {
    !(answer is Unconfirmed)
}

pub open spec fn fences(answer: ForkCancellation) -> bool {
    answer is Fenced
}

}

/// Settles an operation- and content-bound staged or fork upload from one
/// read-back:
/// - `observed_present`: `true` iff an object currently exists at the target key.
/// - `content_matches`: `true` iff the observed object matches expected size
///   and digest (and any provider-verified checksum/tag binding).
/// - `operation_matches`: `true` iff the observed object carries this exact
///   upload attempt's unique operation identity.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == staged(observed_present, content_matches, operation_matches)))]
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

/// What the read-back of one exact upload leaves its caller to answer.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) enum StagedReceipt<T> {
    /// This upload placed the object, which its evidence names.
    Owned(T),
    OtherOperation,
    Conflict,
    Unsettled,
}

/// `content` is `None` where no object was read, and `owner` is the evidence that this exact upload placed the object.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match (content, owner) {
        (None, _) => StagedReceipt::Unsettled,
        (Some(same), held) => if !same {
            StagedReceipt::Conflict
        } else {
            match held {
                Some(evidence) => StagedReceipt::Owned(evidence),
                None => StagedReceipt::OtherOperation,
            }
        },
    },
))]
pub(crate) fn staged_receipt<T>(content: Option<bool>, owner: Option<T>) -> StagedReceipt<T> {
    let settlement = settle_staged_upload(content.is_some(), matches!(content, Some(true)), owner.is_some());
    match (settlement, owner) {
        (StagedUploadSettlement::Owned, Some(evidence)) => StagedReceipt::Owned(evidence),
        (StagedUploadSettlement::OtherOperation, _) => StagedReceipt::OtherOperation,
        (StagedUploadSettlement::Conflict, _) => StagedReceipt::Conflict,
        // The rule owns only an upload whose evidence was read.
        (StagedUploadSettlement::Owned, None) | (StagedUploadSettlement::Unsettled, _) => StagedReceipt::Unsettled,
    }
}

/// Content convergence credits the same bytes from any operation.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if settlement is Unsettled { unsettled }
                   else if settlement is Conflict { conflict }
                   else { won },
))]
pub(crate) fn content_projection<T>(settlement: StagedUploadSettlement, won: T, conflict: T, unsettled: T) -> T {
    match settlement {
        StagedUploadSettlement::Owned | StagedUploadSettlement::OtherOperation => won,
        StagedUploadSettlement::Conflict => conflict,
        StagedUploadSettlement::Unsettled => unsettled,
    }
}

/// A create-only attempt loses to any rival and can resend only on absence.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if settlement is Owned { landed }
                   else if settlement is Unsettled { resend }
                   else { lost },
))]
pub(crate) fn operation_projection<T>(settlement: StagedUploadSettlement, landed: T, lost: T, resend: T) -> T {
    match settlement {
        StagedUploadSettlement::Owned => landed,
        StagedUploadSettlement::OtherOperation | StagedUploadSettlement::Conflict => lost,
        StagedUploadSettlement::Unsettled => resend,
    }
}

/// Strength of the provider answer for one exact native handle.
/// The caller checks identity before using either projection.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ForkCancellation {
    /// Excludes every late transfer from this handle.
    Fenced,
    /// No empty allocation remains. An already authorized transfer may still land.
    AllocationReleased,
    Unconfirmed,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl ForkCancellation {
    /// Sufficient for an allocation which never acquired payload authority.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == releases(self)))]
    pub fn releases_allocation(self) -> bool {
        matches!(self, Self::Fenced | Self::AllocationReleased)
    }

    /// The fence input to settle_cancelled_upload after payload authorization.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == fences(self)))]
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
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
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
    out == cancelled(provider_fenced, observed_present, content_matches, operation_matches),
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
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == physically_settled(settlement)))]
pub fn cancel_physically_settled(settlement: CancelSettlement) -> bool {
    !matches!(settlement, CancelSettlement::Pending)
}

/// Only a positive reply for this exact upload can settle before cancellation answers.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (*completed matches Ok(Some(_))),
))]
pub(crate) fn committed_first<T, E>(completed: &Result<Option<T>, E>) -> bool {
    matches!(completed, Ok(Some(_)))
}

/// A concurrent miss can predate the final write that the fence excludes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (*cancelled == Ok(ForkCancellation::Fenced)),
))]
pub(crate) fn recheck_after_cancel<E>(cancelled: &Result<ForkCancellation, E>) -> bool {
    match cancelled {
        Ok(answer) => answer.fences_transfer(),
        Err(_) => false,
    }
}

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Attachment {
    Answer(CancelSettlement),
    ReadBack,
}

/// An owned completion overrides a failed cancellation.
/// Otherwise the first error is the cancellation error, and only a fenced miss authorizes read-back.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match (cancelled, completed) {
        (_, Ok(Some(_))) => Ok(Attachment::Answer(CancelSettlement::Committed)),
        (Err(error), _) => Err(error),
        (Ok(_), Err(error)) => Err(error),
        (Ok(answer), Ok(None)) => if fences(answer) {
            Ok(Attachment::ReadBack)
        } else {
            Ok(Attachment::Answer(CancelSettlement::Pending))
        },
    },
))]
pub(crate) fn attachment<T, E>(
    cancelled: Result<ForkCancellation, E>, completed: Result<Option<T>, E>,
) -> Result<Attachment, E> {
    if committed_first(&completed) {
        return Ok(Attachment::Answer(CancelSettlement::Committed));
    }
    let answer = match cancelled {
        Ok(answer) => answer,
        Err(error) => return Err(error),
    };
    if let Err(error) = completed { return Err(error); }
    if answer.fences_transfer() {
        Ok(Attachment::ReadBack)
    } else {
        Ok(Attachment::Answer(CancelSettlement::Pending))
    }
}

/// A fenced miss with no owned completion can only report absence, rival content or a conflict.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match content {
        Some(true) => CancelSettlement::ConvergedOther,
        Some(false) => CancelSettlement::Conflict,
        None => CancelSettlement::Abandoned,
    },
))]
pub(crate) fn fenced_content(content: Option<bool>) -> CancelSettlement {
    settle_cancelled_upload(true, content.is_some(), matches!(content, Some(true)), false)
}
