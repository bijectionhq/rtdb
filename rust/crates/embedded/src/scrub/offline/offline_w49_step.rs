//! Structural decisions from the names and public metadata of an offline store.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
pub(super) enum Layout { Log, Journal, Invalid, Unknown }

#[derive(Clone, Copy)]
pub(super) enum ImageEntry { Root, Image, Staged, Unexpected }

#[derive(Clone, Copy)]
pub(super) enum Envelope { Key, Manifest, Object }

#[derive(Clone, Copy)]
pub(super) enum OpaqueEntry { Directory, File, Unexpected }

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn has_local_markers(next: bool, primary: bool, secondary: bool, keeper: bool, register: bool) -> bool {
    (keeper || register) && (next || (primary && secondary))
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

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires overhead <= u64::MAX - 32,
    ensures out <==> envelope_fits(kind, len, overhead),
))]
pub(super) fn fits(kind: Envelope, len: u64, overhead: u64) -> bool {
    match kind {
        Envelope::Key => len == overhead + 32,
        Envelope::Manifest => len > overhead,
        Envelope::Object => len >= overhead,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == image_entry(valid, temporary, root, image)))]
pub(super) fn classify_image(valid: bool, temporary: bool, root: bool, image: bool) -> ImageEntry {
    if !valid { return ImageEntry::Unexpected; }
    if temporary && (root || image) { return ImageEntry::Staged; }
    if root { ImageEntry::Root } else if image { ImageEntry::Image } else { ImageEntry::Unexpected }
}
