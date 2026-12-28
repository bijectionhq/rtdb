//! Structural decisions from the names and public metadata of an offline store.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, Eq, PartialEq))]
pub enum ScrubSeverity {
    Error,
    /// Unpublished work. Leave it for the owner to settle.
    Recoverable,
}

/// Structural findings only. An intact envelope can still fail authentication.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, Eq, PartialEq))]
pub enum ScrubIssue<E> {
    Io(E),
    UnsupportedDirectory,
    InvalidLayout,
    UnexpectedEntry,
    WrongLength,
    InvalidHeader,
    RootDigestMismatch,
    MissingCheckpoint,
    MissingManifest,
    InterruptedCreation,
    StagedWrite,
    OrphanImage,
}

#[cfg_attr(not(verus_keep_ghost), derive(Clone, Debug, Eq, PartialEq))]
pub struct ScrubFinding<P, E> {
    /// Relative to the requested directory. A dot denotes the directory itself.
    pub file: P,
    pub issue: ScrubIssue<E>,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<P, E> ScrubFinding<P, E> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        (out is Recoverable) <==> (self.issue is InterruptedCreation || self.issue is StagedWrite || self.issue is OrphanImage),
    ))]
    pub fn severity(&self) -> ScrubSeverity {
        match &self.issue {
            ScrubIssue::InterruptedCreation | ScrubIssue::StagedWrite | ScrubIssue::OrphanImage => ScrubSeverity::Recoverable,
            ScrubIssue::Io(_) | ScrubIssue::UnsupportedDirectory | ScrubIssue::InvalidLayout | ScrubIssue::UnexpectedEntry
            | ScrubIssue::WrongLength | ScrubIssue::InvalidHeader | ScrubIssue::RootDigestMismatch | ScrubIssue::MissingCheckpoint
            | ScrubIssue::MissingManifest => ScrubSeverity::Error,
        }
    }
}

#[derive(Clone, Copy)]
pub(super) enum Layout { Log, Journal, Invalid, Unknown }

#[derive(Clone, Copy)]
pub(super) enum ImageEntry { Root, Image, Staged, Unexpected }

pub(super) enum RootCheck { InvalidHeader, Birth, VerifyDigest }

#[derive(Clone, Copy)]
pub(super) enum Envelope { Key, Manifest, Object }

// Public header, directory generation, salt and tag.
const OBJECT_OVERHEAD: u64 = 9 + 8 + 48;
// Logkeeper payload header, id, salt and tag.
pub(super) const PAYLOAD_OVERHEAD: usize = 9 + 16 + 48;
// A sealed RTDB root carries the fixed 68-byte manifest.
pub(super) const ROOT_SIZE: usize = PAYLOAD_OVERHEAD + 68;

pub(super) enum FileKind {
    Marker,
    Witness,
    RegisterRoot,
    Journal(Envelope),
    Staged,
    Rekey,
    Data,
    Image,
    Checkpoint,
}

#[derive(Clone, Copy)]
pub(super) enum OpaqueEntry { Directory, File, Unexpected }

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

pub(super) open spec fn envelope_fits(kind: Envelope, len: u64, overhead: u64) -> bool {
    match kind {
        Envelope::Key => len == overhead + 32,
        Envelope::Manifest => overhead < len,
        Envelope::Object => len >= overhead,
    }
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
    (out is Log) <==> store && !journal,
    (out is Journal) <==> store && journal,
    (out is Invalid) <==> !store && cache && contents,
    (out is Unknown) <==> !store && !(cache && contents),
))]
pub(super) fn unmarked(store: bool, journal: bool, cache: bool, contents: bool) -> Layout {
    if store {
        if journal { Layout::Journal } else { Layout::Log }
    } else if cache && contents {
        Layout::Invalid
    } else {
        Layout::Unknown
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> common || (log && log_part) || (!log && journal_part),
))]
pub(super) fn site_member(log: bool, common: bool, log_part: bool, journal_part: bool) -> bool {
    common || if log { log_part } else { journal_part }
}

/// No link or special file is allowed among the opaque entries.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Directory) <==> directory,
    (out is File) <==> !directory && regular,
    (out is Unexpected) <==> !directory && !regular,
))]
pub(super) fn opaque_entry(directory: bool, regular: bool) -> OpaqueEntry {
    if directory { OpaqueEntry::Directory } else if regular { OpaqueEntry::File } else { OpaqueEntry::Unexpected }
}

#[allow(clippy::manual_is_ascii_check, clippy::manual_range_contains, reason = "Verus checks both byte intervals.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> lower_hex(byte)))]
fn digest_digit(byte: u8) -> bool {
    (b'0' <= byte && byte <= b'9') || (b'a' <= byte && byte <= b'f')
}

/// Journal manifests and published images use the same 32-byte digest spelling.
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

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> envelope_fits(kind, len, overhead)))]
pub(super) fn fits(kind: Envelope, len: u64, overhead: u64) -> bool {
    match kind {
        Envelope::Key => overhead.checked_add(32) == Some(len),
        Envelope::Manifest => len > overhead,
        Envelope::Object => len >= overhead,
    }
}

/// Check the public size before reading a prefix. A staged file may still be empty.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> match kind {
        FileKind::Marker => len == 0,
        FileKind::Witness => len == 36,
        FileKind::RegisterRoot => len >= 164,
        FileKind::Journal(envelope) => envelope_fits(envelope, len, 65),
        FileKind::Staged => true,
        FileKind::Rekey => len == 80,
        FileKind::Data => len >= 48,
        FileKind::Image => len >= 73,
        FileKind::Checkpoint => len == 141,
    },
))]
pub(super) fn valid_length(kind: FileKind, len: u64) -> bool {
    match kind {
        FileKind::Marker => len == 0,
        FileKind::Witness => len == 36,
        FileKind::RegisterRoot => len >= 36 + 80 + 48,
        FileKind::Journal(envelope) => fits(envelope, len, OBJECT_OVERHEAD),
        FileKind::Staged => true,
        FileKind::Rekey => len == 80,
        FileKind::Data => len >= 48,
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
