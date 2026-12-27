//! Spatial columns keep their distinct kinds but accept the same spatial tests.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

use crate::filter::kind::{Fault, Kind};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn declared(non_spatial: Option<Kind>, point: bool) -> Kind {
    match non_spatial {
        Some(kind) => kind,
        None => if point { Kind::Point } else { Kind::Geometry },
    }
}

pub(super) open spec fn refusal(kind: Kind) -> Option<Fault> {
    if kind is Point || kind is Geometry { None } else { Some(Fault::NoSpatial(kind)) }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == declared(non_spatial, point)))]
pub(super) fn declared_kind(non_spatial: Option<Kind>, point: bool) -> Kind {
    if let Some(kind) = non_spatial { return kind; }
    if point { Kind::Point } else { Kind::Geometry }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == refusal(kind),
))]
pub(super) fn spatial_fault(kind: Kind) -> Option<Fault> {
    match kind {
        Kind::Point | Kind::Geometry => None,
        Kind::Bool | Kind::Int64 | Kind::Float64 | Kind::Utf8 | Kind::Binary | Kind::Timestamp
        | Kind::Id | Kind::Vector | Kind::List | Kind::Struct | Kind::Decimal => Some(Fault::NoSpatial(kind)),
    }
}
