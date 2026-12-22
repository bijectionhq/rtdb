//! A bounded control distinguishes standing data from three reserved
//! operations. No untyped annex write may introduce a reserved control.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
#[repr(u8)]
pub enum ControlKind {
    Standing = 1,
    Move = 2,
    Terminal = 3,
    Resume = 4,
}

impl ControlKind {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == match self {
            Self::Standing => 1u8,
            Self::Move => 2,
            Self::Terminal => 3,
            Self::Resume => 4,
        },
    ))]
    pub(crate) fn wire(self) -> u8 {
        self as u8
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match value {
        1 => Some(ControlKind::Standing),
        2 => Some(ControlKind::Move),
        3 => Some(ControlKind::Terminal),
        4 => Some(ControlKind::Resume),
        _ => None,
    },
))]
pub(super) fn decode(value: u8) -> Option<ControlKind> {
    match value {
        1 => Some(ControlKind::Standing),
        2 => Some(ControlKind::Move),
        3 => Some(ControlKind::Terminal),
        4 => Some(ControlKind::Resume),
        _ => None,
    }
}

/// A birth or direct write has no preparation. A seal may carry
/// only the reserved control that its own admission established.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (
        moving == (kind == Some(ControlKind::Move))
        && ending == (kind == Some(ControlKind::Terminal))
        && resuming == (kind == Some(ControlKind::Resume))
    ),
))]
pub(crate) fn admitted(kind: Option<ControlKind>, moving: bool, ending: bool, resuming: bool) -> bool {
    match kind {
        None | Some(ControlKind::Standing) => !moving && !ending && !resuming,
        Some(ControlKind::Move) => moving && !ending && !resuming,
        Some(ControlKind::Terminal) => !moving && ending && !resuming,
        Some(ControlKind::Resume) => !moving && !ending && resuming,
    }
}
