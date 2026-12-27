//! The public archive error for each refusal of an observation.
//!
//! `verification/verus/w42_a04_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::ArchiveError;
use rtdb_history::archive::Refusal;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn translates(reason: Refusal, error: ArchiveError) -> bool {
    match error {
        ArchiveError::AuthorityUnavailable => reason is AuthorityUnavailable,
        ArchiveError::GrantRevoked => reason is GrantRevoked,
        ArchiveError::SourceChanged => reason is SourceChanged,
        ArchiveError::Unavailable => reason is ProviderUnavailable,
        ArchiveError::ClosurePending => reason is ClosurePending,
        ArchiveError::PublicationUnknown => reason is PublicationUnknown,
        ArchiveError::InvalidHistory => reason is InvalidHistory,
        ArchiveError::OutsideArchive => reason is OutsideArchive,
        ArchiveError::Corrupt => reason is Corrupt,
        ArchiveError::Pinned => reason is Pinned,
        ArchiveError::TooLarge => reason is TooLarge,
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures translates(reason, out)))]
pub(super) fn archive_error(reason: Refusal) -> ArchiveError {
    match reason {
        Refusal::AuthorityUnavailable => ArchiveError::AuthorityUnavailable,
        Refusal::GrantRevoked => ArchiveError::GrantRevoked,
        Refusal::SourceChanged => ArchiveError::SourceChanged,
        Refusal::ProviderUnavailable => ArchiveError::Unavailable,
        Refusal::ClosurePending => ArchiveError::ClosurePending,
        Refusal::PublicationUnknown => ArchiveError::PublicationUnknown,
        Refusal::InvalidHistory => ArchiveError::InvalidHistory,
        Refusal::OutsideArchive => ArchiveError::OutsideArchive,
        Refusal::Corrupt => ArchiveError::Corrupt,
        Refusal::Pinned => ArchiveError::Pinned,
        Refusal::TooLarge => ArchiveError::TooLarge,
    }
}
