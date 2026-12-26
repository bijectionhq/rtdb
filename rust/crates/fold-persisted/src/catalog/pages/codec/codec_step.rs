//! Decoding decisions for the positional catalog page and its optional sections.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(super) enum Layout { Current, Retired, Unsupported }

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Retired <==> format == masked || format == extension,
        out is Current <==> format == current && format != masked && format != extension,
        out is Unsupported <==> format != current && format != masked && format != extension,
))]
pub(super) fn format_of(format: u32, current: u32, masked: u32, extension: u32) -> Layout {
    if format == masked || format == extension {
        Layout::Retired
    } else if format == current {
        Layout::Current
    } else {
        Layout::Unsupported
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (remaining > 0),
))]
// lean-link: checkpoint_readback = RTDB.Recovery.CheckpointReadback.hasTail
pub(super) fn has_tail(remaining: usize) -> bool {
    remaining != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (required_pages > 0),
))]
pub(super) fn inline_fault(required_pages: usize) -> bool {
    required_pages != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> 1 <= pages <= maximum,
))]
pub(super) fn paged_fault(pages: usize, maximum: usize) -> bool {
    pages == 0 || pages > maximum
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (next > previous),
))]
pub(super) fn rises(previous: u32, next: u32) -> bool {
    previous < next
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (distinct != entries),
))]
pub(super) fn repeats(distinct: usize, entries: usize) -> bool {
    distinct != entries
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (placements > 0),
))]
pub(super) fn is_counted(placements: usize) -> bool {
    placements != 0
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retired_formats_take_precedence_and_unrecognized_formats_are_unsupported() {
        assert!(matches!(format_of(29, 29, 28, 29), Layout::Retired));
        assert!(matches!(format_of(30, 33, 28, 29), Layout::Unsupported));
        assert!(matches!(format_of(33, 33, 28, 29), Layout::Current));
    }

    #[test]
    fn register_pages_need_a_nonempty_bounded_list_and_strict_frontiers() {
        assert!(paged_fault(0, usize::MAX));
        assert!(!paged_fault(usize::MAX, usize::MAX));
        assert!(paged_fault(2, 1));
        assert!(inline_fault(1));
        assert!(!rises(u32::MAX, u32::MAX));
        assert!(rises(0, u32::MAX));
    }
}
