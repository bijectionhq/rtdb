//! Which sum a direct measurement takes, what a boundary piece adds to an area, and the open part of a closed ring.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a direct measurement sums.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum DirectSum { ExactArea, RingAreas, Lines }

/// What one piece of a boundary adds to an area.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum PieceArea { Exact, Nothing, Arc }

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn direct_rule(area: bool, cartesian: bool) -> DirectSum {
    if !area { DirectSum::Lines } else if cartesian { DirectSum::ExactArea } else { DirectSum::RingAreas }
}

/// An edge along meridians turns at a pole alone, and the poles are added apart. No planar edge is left out.
pub(crate) open spec fn piece_rule(cartesian: bool, along_meridians: bool) -> PieceArea {
    if cartesian { PieceArea::Exact } else if along_meridians { PieceArea::Nothing } else { PieceArea::Arc }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == direct_rule(area, cartesian),
))]
pub(crate) fn direct_sum(area: bool, cartesian: bool) -> DirectSum {
    match (area, cartesian) {
        (true, true) => DirectSum::ExactArea,
        (true, false) => DirectSum::RingAreas,
        (false, _) => DirectSum::Lines,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == piece_rule(cartesian, along_meridians),
))]
pub(crate) fn piece_area(cartesian: bool, along_meridians: bool) -> PieceArea {
    match (cartesian, along_meridians) {
        (true, _) => PieceArea::Exact,
        (false, true) => PieceArea::Nothing,
        (false, false) => PieceArea::Arc,
    }
}

/// The vertices of a ring without the one that closes it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <= vertices, vertices > 0 ==> out + 1 == vertices,
))]
pub(crate) fn open_vertices(vertices: usize) -> usize {
    if vertices == 0 { 0 } else { vertices - 1 }
}
