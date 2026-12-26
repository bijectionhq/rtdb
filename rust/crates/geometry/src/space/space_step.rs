//! Which parameters, names and models a geometry space admits, and which refusal comes first.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
/// A space parameter must be finite and strictly positive.
// lean-link: spatial_distance = RTDB.Query.Binary64.finitePositive
pub open spec fn is_positive_spec(bits: u64) -> bool {
    0 < bits && bits < 9218868437227405312
}

/// Whether a name of this length may stand, where `control` says that it holds a control character.
pub(super) open spec fn bounded_name(length: int, control: bool) -> bool {
    0 < length && length <= 4096 && !control
}

/// Whether the edges are those that the frame measures along.
pub(super) open spec fn along(frame: Frame, edges: Edges) -> bool {
    match frame {
        Frame::Ellipsoid => edges is Elliptic,
        Frame::Sphere => edges is Circular,
        Frame::Cartesian => edges is Straight,
    }
}

/// Whether the frame gives the ordinates a meaning.
pub(super) open spec fn measured(frame: Frame, ordinates: Ordinates) -> bool {
    match frame {
        Frame::Ellipsoid => ordinates is Flat || ordinates is Ellipsoidal,
        Frame::Sphere => ordinates is Flat,
        Frame::Cartesian => true,
    }
}
}

/// The kind of a coordinate frame.
#[derive(Clone, Copy)]
pub(super) enum Frame {
    Ellipsoid,
    Sphere,
    Cartesian,
}

/// The kind of the edges between two positions.
#[derive(Clone, Copy)]
pub(super) enum Edges {
    Straight,
    Elliptic,
    Circular,
}

/// What the ordinates of a position are read against.
#[derive(Clone, Copy)]
pub(super) enum Ordinates {
    /// There is no height.
    Flat,
    /// A height above the ellipsoid.
    Ellipsoidal,
    /// A height along a Cartesian axis or above a named reference.
    Other,
}

/// Why a space is refused.
#[derive(Clone, Copy)]
pub(super) enum Refusal {
    RelativeError,
    FrameName,
    Edges,
    VerticalName,
    Ordinates,
}

/// Whether the bits are those of a finite number above zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> is_positive_spec(bits),
))]
pub(super) fn is_positive(bits: u64) -> bool {
    bits != 0 && bits < 0x7ff0_0000_0000_0000
}

/// Whether a positive number is below one. The bits of positive numbers have the order of the numbers, and one has these.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> bits < 0x3ff0_0000_0000_0000,
))]
pub(super) fn is_below_one(bits: u64) -> bool {
    bits < 0x3ff0_0000_0000_0000
}

/// Whether positions are longitude and latitude.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> frame is Cartesian,
))]
pub(super) fn is_geographic(frame: Frame) -> bool {
    matches!(frame, Frame::Ellipsoid | Frame::Sphere)
}

/// Whether a name of `length` bytes may stand. `control` says whether it holds a control character.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> bounded_name(length as int, control),
))]
pub(super) fn name_stands(length: usize, control: bool) -> bool {
    length != 0 && length <= 4096 && !control
}

/// Whether the name of a part that may have none stands.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        name is None ==> out,
        name matches Some(told) ==> (out <==> bounded_name(told.0 as int, told.1)),
))]
pub(super) fn any_name_stands(name: Option<(usize, bool)>) -> bool {
    match name {
        Some((length, control)) => name_stands(length, control),
        None => true,
    }
}

/// Whether the edges are those of the frame.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> along(frame, edges),
))]
pub(super) fn edges_fit(frame: Frame, edges: Edges) -> bool {
    match frame {
        Frame::Ellipsoid => matches!(edges, Edges::Elliptic),
        Frame::Sphere => matches!(edges, Edges::Circular),
        Frame::Cartesian => matches!(edges, Edges::Straight),
    }
}

/// Whether the frame gives the ordinates a meaning.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> measured(frame, ordinates),
))]
pub(super) fn ordinates_fit(frame: Frame, ordinates: Ordinates) -> bool {
    match frame {
        Frame::Ellipsoid => matches!(ordinates, Ordinates::Flat | Ordinates::Ellipsoidal),
        Frame::Sphere => matches!(ordinates, Ordinates::Flat),
        Frame::Cartesian => true,
    }
}

/// Whether positions have no height.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> ordinates is Flat,
))]
pub(super) fn is_flat(ordinates: Ordinates) -> bool {
    matches!(ordinates, Ordinates::Flat)
}

/// The first reason to refuse a space, or `None` where it stands.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> (below_one && frame_named && along(frame, edges) && vertical_named && measured(frame, ordinates)),
        out == Some(Refusal::RelativeError) <==> !below_one,
        out == Some(Refusal::FrameName) <==> (below_one && !frame_named),
        out == Some(Refusal::Edges) <==> (below_one && frame_named && !along(frame, edges)),
        out == Some(Refusal::VerticalName) <==> (below_one && frame_named && along(frame, edges) && !vertical_named),
))]
pub(super) fn refusal(
    below_one: bool, frame_named: bool, frame: Frame, edges: Edges, vertical_named: bool, ordinates: Ordinates,
) -> Option<Refusal> {
    if !below_one {
        Some(Refusal::RelativeError)
    } else if !frame_named {
        Some(Refusal::FrameName)
    } else if !edges_fit(frame, edges) {
        Some(Refusal::Edges)
    } else if !vertical_named {
        Some(Refusal::VerticalName)
    } else if !ordinates_fit(frame, ordinates) {
        Some(Refusal::Ordinates)
    } else {
        None
    }
}

/// The bytes that a space keeps: its own, and those of its names. They stop at the memory that an address reaches.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        own + frame + vertical <= usize::MAX ==> out == own + frame + vertical,
        own + frame + vertical > usize::MAX ==> out == usize::MAX,
))]
pub(super) fn retained(own: usize, frame: usize, vertical: usize) -> usize {
    if frame > usize::MAX - own || vertical > usize::MAX - own - frame { usize::MAX } else { own + frame + vertical }
}
