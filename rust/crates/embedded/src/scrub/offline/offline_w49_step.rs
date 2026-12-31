//! Structural decisions from the names and public metadata of an offline store.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[cfg_attr(verus_keep_ghost, derive(Structural))]
pub enum ScrubSeverity {
    Error,
    /// Unpublished work. Leave it for the owner to settle.
    Recoverable,
}

/// Structural findings only. An intact envelope can still fail authentication.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), vstd::prelude::verus_verify)]
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ScrubIssue<E, D> {
    Io(E),
    /// The log at `log/` is open, or damaged as told.
    Log(D),
    UnsupportedDirectory,
    InvalidLayout,
    UnexpectedEntry,
    WrongLength,
    InvalidHeader,
    RootDigestMismatch,
    MissingCheckpoint,
    InterruptedCreation,
    StagedWrite,
    OrphanImage,
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), vstd::prelude::verus_verify)]
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct ScrubFinding<P, E, D> {
    /// Relative to the requested directory. A dot denotes the directory itself.
    pub file: P,
    pub issue: ScrubIssue<E, D>,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<P, E, D> ScrubFinding<P, E, D> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        (out is Recoverable) <==> (self.issue is InterruptedCreation || self.issue is StagedWrite || self.issue is OrphanImage),
    ))]
    pub fn severity(&self) -> ScrubSeverity {
        match &self.issue {
            ScrubIssue::InterruptedCreation | ScrubIssue::StagedWrite | ScrubIssue::OrphanImage => ScrubSeverity::Recoverable,
            ScrubIssue::Io(_) | ScrubIssue::UnsupportedDirectory | ScrubIssue::InvalidLayout | ScrubIssue::UnexpectedEntry
            | ScrubIssue::WrongLength | ScrubIssue::InvalidHeader | ScrubIssue::RootDigestMismatch | ScrubIssue::MissingCheckpoint
            | ScrubIssue::Log(_) => ScrubSeverity::Error,
        }
    }
}

#[derive(Clone, Copy)]
pub(super) enum Layout { Log, Invalid, Unknown }

#[derive(Clone, Copy)]
pub(super) enum ImageEntry { Root, Image, Staged, Unexpected }

pub(super) enum RootCheck { InvalidHeader, Birth, VerifyDigest }

// Logkeeper payload header, id, salt and tag.
#[cfg_attr(verus_keep_ghost, verus::internal(open))]
pub(super) const PAYLOAD_OVERHEAD: usize = 9 + 16 + 48;
// A sealed RTDB root carries the fixed 68-byte manifest.
#[cfg_attr(verus_keep_ghost, verus::internal(open))]
pub(super) const ROOT_SIZE: usize = PAYLOAD_OVERHEAD + 68;

pub(super) enum FileKind {
    Marker,
    Staged,
    Image,
    Checkpoint,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn has_local_markers(next: bool, primary: bool, secondary: bool, keeper: bool, register: bool) -> bool {
    (keeper || register) && (next || (primary && secondary))
}

pub(super) open spec fn lower_hex(byte: u8) -> bool {
    b'0' <= byte <= b'9' || b'a' <= byte <= b'f'
}

pub(super) open spec fn image_entry(valid: bool, temporary: bool, root: bool, image: bool) -> ImageEntry {
    if !valid || !(root || image) { ImageEntry::Unexpected }
    else if temporary { ImageEntry::Staged }
    else if root { ImageEntry::Root }
    else { ImageEntry::Image }
}

}

/// Even one unfinished publication prevents a clean report.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> findings@.len() == 0))]
pub(super) fn report_clean<T>(findings: &[T]) -> bool {
    findings.is_empty()
}

/// Birth has no digest in its name but still requires the payload header.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is InvalidHeader) <==> !header,
    (out is Birth) <==> header && birth,
    (out is VerifyDigest) <==> header && !birth,
))]
pub(super) fn root_check(header: bool, birth: bool) -> RootCheck {
    if !header { return RootCheck::InvalidHeader; }
    if birth { RootCheck::Birth } else { RootCheck::VerifyDigest }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> has_local_markers(next, primary, secondary, keeper, register)))]
pub(super) fn local_store(next: bool, primary: bool, secondary: bool, keeper: bool, register: bool) -> bool {
    (next || (primary && secondary)) && (keeper || register)
}

/// Called only after ruling out a published or interrupted site marker.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Log) <==> store,
    (out is Invalid) <==> !store && cache && contents,
    (out is Unknown) <==> !store && !(cache && contents),
))]
pub(super) fn unmarked(store: bool, cache: bool, contents: bool) -> Layout {
    if store {
        Layout::Log
    } else if cache && contents {
        Layout::Invalid
    } else {
        Layout::Unknown
    }
}

/// Only a standalone database has a session lock.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> shared || (standalone && session)))]
pub(super) fn site_member(shared: bool, standalone: bool, session: bool) -> bool {
    shared || (standalone && session)
}

#[allow(clippy::manual_is_ascii_check, clippy::manual_range_contains, reason = "Verus checks both byte intervals.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> lower_hex(byte)))]
fn digest_digit(byte: u8) -> bool {
    (b'0' <= byte && byte <= b'9') || (b'a' <= byte && byte <= b'f')
}

/// A published image is named by the 32-byte digest of its root.
#[allow(clippy::indexing_slicing, reason = "The loop guard bounds the index.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (name@.len() == 64 && (forall|i: int| 0 <= i < name@.len() ==> lower_hex(#[trigger] name@[i]))),
))]
pub(super) fn digest_name(name: &[u8]) -> bool {
    if name.len() != 64 { return false; }
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            name@.len() == 64,
            at <= name@.len(),
            forall|i: int| 0 <= i < at ==> lower_hex(#[trigger] name@[i]),
        decreases name@.len() - at,
    ))]
    while at < name.len() {
        if !digest_digit(name[at]) { return false; }
        at += 1;
    }
    true
}

/// Check the public size before reading a prefix. A staged file may still be empty.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> match kind {
        FileKind::Marker => len == 0,
        FileKind::Staged => true,
        FileKind::Image => len >= 73,
        FileKind::Checkpoint => len == 141,
    },
))]
pub(super) fn valid_length(kind: FileKind, len: u64) -> bool {
    match kind {
        FileKind::Marker => len == 0,
        FileKind::Staged => true,
        FileKind::Image => len >= PAYLOAD_OVERHEAD as u64,
        FileKind::Checkpoint => len == ROOT_SIZE as u64,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == image_entry(valid, temporary, root, image)))]
pub(super) fn classify_image(valid: bool, temporary: bool, root: bool, image: bool) -> ImageEntry {
    if !valid { return ImageEntry::Unexpected; }
    if temporary && (root || image) { return ImageEntry::Staged; }
    if root { ImageEntry::Root } else if image { ImageEntry::Image } else { ImageEntry::Unexpected }
}

pub(super) enum Marker { Ignore, Conflict, Standalone, Shared }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Ignore) <==> !(standalone || shared),
    (out is Conflict) <==> (seen && (standalone || shared)),
    (out is Standalone) <==> (!seen && standalone),
    (out is Shared) <==> (!seen && !standalone && shared),
))]
pub(super) fn marker(seen: bool, standalone: bool, shared: bool) -> Marker {
    if !standalone && !shared { return Marker::Ignore; }
    if seen { return Marker::Conflict; }
    if standalone { Marker::Standalone } else { Marker::Shared }
}

pub(super) enum SiteCheck { Interrupted, WithSession, WithoutSession }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Interrupted) <==> creating,
    (out is WithSession) <==> (!creating && standalone),
    (out is WithoutSession) <==> (!creating && !standalone),
))]
pub(super) fn site_check(creating: bool, standalone: bool) -> SiteCheck {
    if creating { return SiteCheck::Interrupted; }
    if standalone { SiteCheck::WithSession } else { SiteCheck::WithoutSession }
}

pub(super) enum FileCheck { Unexpected, WrongLength, MetadataOnly, Read }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Unexpected) <==> !regular,
    (out is WrongLength) <==> (regular && !valid),
    (out is MetadataOnly) <==> (regular && valid && prefix == 0),
    (out is Read) <==> (regular && valid && prefix > 0),
))]
pub(super) fn file_check(regular: bool, valid: bool, prefix: usize) -> FileCheck {
    if !regular { return FileCheck::Unexpected; }
    if !valid { return FileCheck::WrongLength; }
    if prefix == 0 { FileCheck::MetadataOnly } else { FileCheck::Read }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (birth || digest)))]
pub(super) fn image_identity(birth: bool, digest: bool) -> bool {
    birth || digest
}
