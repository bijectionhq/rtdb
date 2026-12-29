//! The suffix of a stored erase patch identifies the replacement it carries.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum PatchKind {
    Pages,
    Metadata,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (kind is Pages),
))]
pub(super) fn page_patch(kind: PatchKind) -> bool {
    matches!(kind, PatchKind::Pages)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (kind is Metadata),
))]
pub(super) fn metadata_patch(kind: PatchKind) -> bool {
    matches!(kind, PatchKind::Metadata)
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn suffix(kind: PatchKind) -> Seq<char> {
    match kind {
        PatchKind::Pages => "pages"@,
        PatchKind::Metadata => "meta"@,
    }
}

pub(super) open spec fn recognized(name: Seq<char>) -> Option<PatchKind> {
    if name == suffix(PatchKind::Pages) { Some(PatchKind::Pages) }
    else if name == suffix(PatchKind::Metadata) { Some(PatchKind::Metadata) }
    else { None }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == suffix(kind)))]
pub(super) const fn extension(kind: PatchKind) -> &'static str {
    match kind {
        PatchKind::Pages => "pages",
        PatchKind::Metadata => "meta",
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == recognized(name@)))]
pub(super) fn parse_extension(name: &str) -> Option<PatchKind> {
    if name == extension(PatchKind::Pages) { return Some(PatchKind::Pages); }
    if name == extension(PatchKind::Metadata) { return Some(PatchKind::Metadata); }
    None
}
