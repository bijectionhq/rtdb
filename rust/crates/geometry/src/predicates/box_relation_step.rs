//! What the signs of an edge and the pieces of a geometry say of its relation to a box. The signs are computed by `arcs`.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

use std::cmp::Ordering;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How an edge runs, from whether its ends are one position or poles.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Ends {
    /// Both ends are one position.
    Same,
    /// It starts at a pole, so it runs along the meridian of its far end.
    FromPole,
    /// It ends at a pole, so it runs along the meridian of its start.
    ToPole,
    /// No end is a pole.
    Apart,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn reversed(order: Ordering) -> Ordering {
    match order {
        Ordering::Less => Ordering::Greater,
        Ordering::Equal => Ordering::Equal,
        Ordering::Greater => Ordering::Less,
    }
}

}

/// Whether an arc climbs at a point, by the sign of its descent there.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> descent < 0))]
pub(super) fn climbs(descent: i8) -> bool {
    descent < 0
}

/// Whether an arc falls at a point, by the sign of its descent there.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> descent > 0))]
pub(super) fn falls(descent: i8) -> bool {
    descent > 0
}

/// Whether the vertex of an arc can still raise its highest latitude above the one compared with. Nothing is above a pole.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (reached is Greater || pole)))]
pub(super) fn may_rise(reached: Ordering, pole: bool) -> bool {
    match reached {
        Ordering::Greater => false,
        Ordering::Less | Ordering::Equal => !pole,
    }
}

/// Whether the vertex of an arc can still lower its lowest latitude below the one compared with. Nothing is below a pole.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (reached is Less || pole)))]
pub(super) fn may_sink(reached: Ordering, pole: bool) -> bool {
    match reached {
        Ordering::Less => false,
        Ordering::Greater | Ordering::Equal => !pole,
    }
}

/// How an eastward arc stands to a position on its side of the box. A position north of the arc is on its left, where the
/// sign is positive, so the arc is lower there.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Less <==> sign > 0, out is Greater <==> sign < 0,
))]
pub(super) fn arc_against(sign: i8) -> Ordering {
    if sign > 0 {
        Ordering::Less
    } else if sign < 0 {
        Ordering::Greater
    } else {
        Ordering::Equal
    }
}

/// How the lowest point stands to a latitude, from how the highest point of the mirrored arc stands to the mirrored one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == reversed(order)))]
pub(super) fn mirrored(order: Ordering) -> Ordering {
    match order {
        Ordering::Less => Ordering::Greater,
        Ordering::Equal => Ordering::Equal,
        Ordering::Greater => Ordering::Less,
    }
}

/// Whether a stretch reaches the south side of a box, from how its highest latitude stands to that side.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> highest is Less))]
pub(super) fn reaches(highest: Ordering) -> bool {
    match highest {
        Ordering::Less => false,
        Ordering::Equal | Ordering::Greater => true,
    }
}

/// How an edge runs. One position is no edge between poles, whatever its latitude.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Same <==> same,
        out is FromPole <==> (!same && from_pole),
        out is ToPole <==> (!same && !from_pole && to_pole),
))]
pub(super) fn ends(same: bool, from_pole: bool, to_pole: bool) -> Ends {
    if same {
        Ends::Same
    } else if from_pole {
        Ends::FromPole
    } else if to_pole {
        Ends::ToPole
    } else {
        Ends::Apart
    }
}

/// Whether a box is the whole globe: it has every longitude and both poles.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (!every_longitude || !south_pole || !north_pole)))]
pub(super) fn whole_globe(every_longitude: bool, south_pole: bool, north_pole: bool) -> bool {
    every_longitude && south_pole && north_pole
}

/// Whether a line is one position, which has no edge.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> positions == 1))]
pub(super) fn lone_position(positions: usize) -> bool {
    positions == 1
}

/// The answer that the pieces of a geometry settle. One piece that was found settles it, and without an area nothing else
/// can be. None where the inside of an area has to be asked.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == Some(true) <==> found,
        out == Some(false) <==> (!found && !areas),
        out is None <==> (!found && areas),
))]
pub(super) fn settled(found: bool, areas: bool) -> Option<bool> {
    if found {
        Some(true)
    } else if areas {
        None
    } else {
        Some(false)
    }
}
