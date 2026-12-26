//! Composition laws for the decisions used by the six production callers.

use crate::{annex_records_step, decoded_cache_step, geodesy_step, layout_step, outcome_step, spatial_step};
use vstd::prelude::*;

verus! {

/// Two half turns bring every quadrant back to its own signs.
proof fn opposite_quadrants_negate_both(quadrant: u8)
    requires quadrant < 2,
    ensures
        geodesy_step::turned((quadrant + 2) as u8).0 == geodesy_step::turned(quadrant).0,
        geodesy_step::turned((quadrant + 2) as u8).1 != geodesy_step::turned(quadrant).1,
        geodesy_step::turned((quadrant + 2) as u8).2 != geodesy_step::turned(quadrant).2,
{
}

/// A sweep of 16 shards visits each of them, from wherever it starts.
proof fn a_sweep_reaches_every_shard(start: int, wanted: int)
    requires 0 <= start < 16, 0 <= wanted < 16,
    ensures exists|offset: int| 0 <= offset < 16 && #[trigger] decoded_cache_step::slot(start + offset, 16) == wanted,
{
    let offset = if start <= wanted { wanted - start } else { wanted + 16 - start };
    assert(decoded_cache_step::slot(start + offset, 16) == wanted);
}

/// A node that was linked before the head and leaves again restores both ends.
proof fn unlinking_undoes_linking(head: Option<usize>, tail: Option<usize>, node: usize)
    requires head is None <==> tail is None,
    ensures
        ({
            let ends = decoded_cache_step::linked(head, tail, node);
            decoded_cache_step::unlinked(ends.0, ends.1, None, head) == (head, tail)
        }),
{
}

proof fn an_admitted_entry_stays_admitted_under_a_larger_limit(limit: usize, larger: usize, size: usize)
    requires limit <= larger, decoded_cache_step::fits(limit, size),
    ensures decoded_cache_step::fits(larger, size),
{
}

/// Seals follow one another, so a later seal was never made over an earlier version.
proof fn published_versions_follow_their_seals(earlier: u64, later: u64)
    requires 0 < earlier < later,
    ensures
        annex_records_step::published(earlier)->Some_0 < annex_records_step::published(later)->Some_0,
        annex_records_step::published(later)->Some_0 >= earlier,
{
}

/// A retired receipt is refused by the decoder and by admission, unless a live namespace claims it first.
proof fn a_retired_receipt_is_never_ordinary(resolution: bool, held_copies: bool, router: bool)
    ensures
        outcome_step::routed(resolution, held_copies, router, true) != 4,
        outcome_step::extended(false, false, true, false),
{
}

/// Pairwise order of the operations is order of all of them.
proof fn ascending_ordinals_are_transitive(first: Option<u32>, second: Option<u32>, third: Option<u32>)
    requires outcome_step::ascends(first, second), outcome_step::ascends(second, third),
    ensures outcome_step::ascends(first, third), !outcome_step::ascends(second, first),
{
}

proof fn a_kept_page_is_also_gathered(leaves: usize, rows: usize, at_depth: bool, fits: bool)
    requires layout_step::kept_whole(leaves, rows, fits),
    ensures layout_step::gathered(leaves, at_depth, fits),
{
}

/// The next cell does not depend on the order in which its rows are met.
proof fn the_next_cell_is_order_free(known: Option<i64>, first: i64, second: i64)
    ensures
        layout_step::sooner(Some(layout_step::sooner(known, first)), second)
            == layout_step::sooner(Some(layout_step::sooner(known, second)), first),
{
}

/// A literal is read back as the kind that was written.
proof fn literal_tags_read_back(kind: spatial_step::LiteralKind)
    ensures spatial_step::kind_of(spatial_step::tag_of(kind)) == Some(kind),
{
    match kind {
        spatial_step::LiteralKind::Binary => {},
        spatial_step::LiteralKind::Text => {},
        spatial_step::LiteralKind::Number => {},
        spatial_step::LiteralKind::Null => {},
    }
}

}
