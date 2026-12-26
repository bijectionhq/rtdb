//! What a recorded overlay page must name, and when an overlay names one page twice.
//!
//! `verification/verus/w27_c06_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What an overlaid page leaves out.
pub(super) enum Gap {
    Patch,
    Page,
    PatchPage,
}

/// The page that an entry replaces and the page of the patch that it reads in its place.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Ok(pair) ==> page == Some(pair.0) && patch_page == Some(pair.1),
    out matches Err(gap) ==> (gap is Page && page is None) || (gap is PatchPage && page is Some && patch_page is None),
))]
pub(super) fn coordinates(page: Option<u32>, patch_page: Option<u32>) -> Result<(u32, u32), Gap> {
    match (page, patch_page) {
        (Some(page), Some(patch_page)) => Ok((page, patch_page)),
        (None, _) => Err(Gap::Page),
        (Some(_), None) => Err(Gap::PatchPage),
    }
}

/// The two pages as an overlay records them. `coordinates` reads them back.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.0 == Some(page), out.1 == Some(patch_page)))]
pub(super) fn recorded(page: u32, patch_page: u32) -> (Option<u32>, Option<u32>) {
    (Some(page), Some(patch_page))
}

/// Whether some page has two entries: a map by page then holds fewer than were read.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> distinct != entries))]
pub(super) fn names_twice(distinct: usize, entries: usize) -> bool {
    distinct != entries
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out@ == match gap {
        Gap::Patch => "an overlaid page names no patch"@,
        Gap::Page => "an overlaid page names no page"@,
        Gap::PatchPage => "an overlaid page names no patch page"@,
    },
))]
pub(super) fn reason(gap: Gap) -> &'static str {
    match gap {
        Gap::Patch => "an overlaid page names no patch",
        Gap::Page => "an overlaid page names no page",
        Gap::PatchPage => "an overlaid page names no patch page",
    }
}
