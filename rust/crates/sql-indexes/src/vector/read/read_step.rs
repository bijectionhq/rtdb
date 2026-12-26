//! When a vector read may trust a calibrated router, how a posting is laid out, and which rows witness a rank.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The key of a row that has no distance.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Unscored {
    Null,
    /// The least distance, so that no reader stops before the row is resolved.
    Least,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The bytes of a posting: one float64 for each component, one bit for each in the binary code, and the time.
pub open spec fn posting_bytes(dimensions: int) -> int {
    8 * dimensions + (dimensions + 7) / 8 + 8
}

pub open spec fn pinned(unfiltered: bool, system_point: bool, same_time: bool, valid_point: bool, overlaid: bool) -> bool {
    unfiltered && system_point && same_time && valid_point && !overlaid
}

pub open spec fn routed(limit: usize, approximate: bool, pinned: bool, embedded: bool) -> bool {
    limit > 0 && approximate && pinned && embedded
}

pub open spec fn enough(cell: usize, budget: usize, held: usize, prior: usize, least: usize) -> bool {
    cell >= budget && held - prior > least
}

}

/// Where the components of a posting end, if it has the length of so many dimensions.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> dimensions <= 0x0fff_ffff && payload as int == posting_bytes(dimensions as int),
        out matches Some(end) ==> end as int == 8 * dimensions,
))]
pub(super) fn components_end(dimensions: usize, payload: usize) -> Option<usize> {
    if dimensions > 0x0fff_ffff { return None; }
    let end = 8 * dimensions;
    let code = (dimensions + 7) / 8;
    if payload == end + code + 8 { Some(end) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> components as int == dimensions as int,
))]
pub(super) fn fits_index(components: usize, dimensions: u32) -> bool {
    components == dimensions as usize
}

/// A router was calibrated on one cut, over every row of it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> pinned(unfiltered, system_point, same_time, valid_point, overlaid),
))]
pub(super) fn reads_pinned_cut(
    unfiltered: bool, system_point: bool, same_time: bool, valid_point: bool, overlaid: bool,
) -> bool {
    unfiltered && system_point && same_time && valid_point && !overlaid
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> routed(limit, approximate, pinned_cut, embedded),
))]
pub(super) fn asks_routers(limit: usize, approximate: bool, pinned_cut: bool, embedded: bool) -> bool {
    limit != 0 && approximate && pinned_cut && embedded
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (table && projection && generation && place),
))]
pub(super) fn routes_index(table: bool, projection: bool, generation: bool, place: bool) -> bool {
    table && projection && generation && place
}

/// The exceptions of a home table alone say whether its calibrated router answers for every row.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (home && calibrated),
))]
pub(super) fn exceptions_first(home: bool, calibrated: bool) -> bool {
    home && calibrated
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if null_probe || nulls_first { Unscored::Null } else { Unscored::Least },
))]
pub(super) fn unscored(null_probe: bool, nulls_first: bool) -> Unscored {
    if null_probe || nulls_first { Unscored::Null } else { Unscored::Least }
}

/// Whether the calibrated cells are read and they nominated more rows than a scan without a router takes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> enough(cell, budget, held, prior, least),
))]
pub(super) fn read_enough(cell: usize, budget: usize, held: usize, prior: usize, least: usize) -> bool {
    cell >= budget && held >= prior && held - prior > least
}

/// A row counts once toward the first page, and only if the read can answer it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (nominated && visible),
))]
pub(super) fn witnesses_rank(nominated: bool, visible: bool) -> bool {
    nominated && visible
}
