//! Which window a page of the retained Home stream is for, and how far it was applied.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if windows == 1 && tables == 1 { Some(0usize) } else { None },
))]
pub(crate) fn selected_window(windows: usize, tables: usize) -> Option<usize> {
    if tables == 1 && windows == 1 { Some(0) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if through <= applied { through } else { applied },
))]
pub(crate) fn applied_top(through: u64, applied: u64) -> u64 {
    if applied < through { applied } else { through }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if after > limit { None } else if partial { Some(after) } else if after == limit { None } else { Some(limit) }),
))]
pub(super) fn page_cut(after: u64, limit: u64, partial: bool) -> Option<u64> {
    if partial && after <= limit { Some(after) } else if after < limit { Some(limit) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (overlaps && (hint == None || hint == Some(owner))),
))]
pub(super) fn accepts_owner(overlaps: bool, hint: Option<u32>, owner: u32) -> bool { overlaps && match hint { Some(id) => id == owner, None => true } }

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out >= after, out >= limit, out >= marker,
    out == after || out == limit || out == marker,
))]
pub(super) fn idle_lower(limit: u64, after: u64, marker: u64) -> u64 {
    let cursor = if after > limit { after } else { limit };
    if marker > cursor { marker } else { cursor }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (timed || (idle && (checkpoint matches Some(end) && at <= end))),
))]
pub(super) fn tells_time(timed: bool, idle: bool, at: u64, checkpoint: Option<u64>) -> bool {
    timed || match checkpoint { Some(end) => idle && at <= end, None => false }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (match standing { None => 0u64, Some(floor) => floor }),
))]
pub(super) fn collection_floor(standing: Option<u64>) -> u64 { match standing { Some(version) => version, None => 0 } }

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Header {
    Unsupported,
    Birth,
    Record,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Unsupported <==> extension,
    out is Birth <==> !extension && genesis,
    out is Record <==> !extension && !genesis,
))]
pub(super) fn page_header(extension: bool, genesis: bool) -> Header {
    if extension { Header::Unsupported } else if genesis { Header::Birth } else { Header::Record }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_unknown_extension_cannot_be_skipped_as_a_birth() {
        assert!(matches!(page_header(true, true), Header::Unsupported));
        assert!(matches!(page_header(false, true), Header::Birth));
        assert!(matches!(page_header(false, false), Header::Record));
    }
}
