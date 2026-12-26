//! A bounded control distinguishes standing data from three reserved
//! operations. No untyped annex write may introduce a reserved control.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[repr(u8)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ControlKind {
    Standing = 1,
    Move = 2,
    Terminal = 3,
    Resume = 4,
}

/// A Move refusal has to open exactly the selected control to recover its operation id.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum WriteFence<T> {
    Open,
    Move(T),
    Resume,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match selected {
        Some((ControlKind::Move, record)) => WriteFence::Move(record),
        Some((ControlKind::Resume, _)) => WriteFence::Resume,
        Some((ControlKind::Standing, _)) | Some((ControlKind::Terminal, _)) | None => WriteFence::Open,
    },
))]
pub(crate) fn write_fence<T>(selected: Option<(ControlKind, T)>) -> WriteFence<T> {
    match selected {
        None | Some((ControlKind::Standing, _)) | Some((ControlKind::Terminal, _)) => WriteFence::Open,
        Some((ControlKind::Move, entry)) => WriteFence::Move(entry),
        Some((ControlKind::Resume, _)) => WriteFence::Resume,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (fence is Move || fence is Resume),
))]
pub(crate) fn selects_transfer<T>(fence: WriteFence<T>) -> bool {
    matches!(fence, WriteFence::Move(_) | WriteFence::Resume)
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

/// The bounded control occupies bits 8 to 10. Bit 9 is mandatory.
/// A pending append (bit 10) belongs to a neutral digest (bit 8).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match pending {
        None => 0x0200u16,
        Some(false) => 0x0300,
        Some(true) => 0x0700,
    },
))]
pub(super) fn control_flags(pending: Option<bool>) -> u16 {
    match pending {
        None => 0x0200,
        Some(false) => 0x0300,
        Some(true) => 0x0700,
    }
}

/// Retain the reserved high bits in the comparison to reject unknown flags.
/// The outer option admits the word, the inner option specifies the digest.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match flags & 0xf700u16 {
        0x0200 => Some(None),
        0x0300 => Some(Some(false)),
        0x0700 => Some(Some(true)),
        _ => None,
    },
))]
pub(super) fn read_control_flags(flags: u16) -> Option<Option<bool>> {
    match flags & 0xf700 {
        0x0200 => Some(None),
        0x0300 => Some(Some(false)),
        0x0700 => Some(Some(true)),
        _ => None,
    }
}

/// An end order replaces the slots digest in a terminal annex.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (ordered ==> kind == ControlKind::Terminal && !slots),
))]
pub(super) fn valid_order(kind: ControlKind, ordered: bool, slots: bool) -> bool {
    !ordered || (matches!(kind, ControlKind::Terminal) && !slots)
}

/// The genesis position cannot carry either coordinate of a restore point.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (remaining == 0 && ((lsn || time) ==> position > 0)),
))]
pub(super) fn complete(remaining: usize, position: u64, lsn: bool, time: bool) -> bool {
    remaining == 0 && (position != 0 || (!lsn && !time))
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

#[cfg(verus_keep_ghost)]
verus! {
/// The versions the installed control and head still need.
pub open spec fn kept(kind: ControlKind, selected: bool, cold: bool) -> int {
    match kind {
        ControlKind::Move => if selected { 2 } else { 3 },
        ControlKind::Resume => if cold { 4 } else { 3 },
        ControlKind::Standing | ControlKind::Terminal => if cold { 1 } else { 2 },
    }
}
}

/// Whether a control edit leaves enough versions to finish the operation.
/// Logkeeper prepares the actual successor on the matched record.
/// Logkeeper keeps two versions after a hot head (Park, End) and one after a
/// cold head (End). No End is admitted while a Move or a Resume is selected,
/// so selecting one also keeps the edits that conclude it:
/// - a Move the adoption, the finish and the End. A Move already `selected`
///   is revised only once adopted, which leaves the finish and the End;
/// - a Resume the seat, the completion, the Park and the End. A Resume
///   revised on the hot head it seated has its seat behind it.
///
/// `cold` is the shape of the head the edit leaves.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (version + 1 + kept(kind, selected, cold) <= u64::MAX),
))]
pub(crate) fn has_room(version: u64, kind: ControlKind, selected: bool, cold: bool) -> bool {
    let kept = match kind {
        ControlKind::Move => if selected { 2 } else { 3 },
        ControlKind::Resume => if cold { 4 } else { 3 },
        ControlKind::Standing | ControlKind::Terminal => if cold { 1 } else { 2 },
    };
    version < u64::MAX - kept
}

#[cfg(test)]
#[test]
fn a_control_edit_keeps_the_versions_that_conclude_it_and_end_the_database() {
    for (kind, selected, cold, kept) in [
        (ControlKind::Move, false, true, 3), (ControlKind::Move, true, true, 2),
        (ControlKind::Resume, false, true, 4), (ControlKind::Resume, false, false, 3),
        (ControlKind::Standing, false, true, 1), (ControlKind::Standing, false, false, 2),
    ] {
        let last = u64::MAX - kept - 1;
        assert!(has_room(last, kind, selected, cold), "{kind:?}");
        assert!(!has_room(last + 1, kind, selected, cold), "{kind:?}");
        assert!(!has_room(u64::MAX, kind, selected, cold), "{kind:?}");
    }
}

#[cfg(test)]
#[test]
fn the_selected_move_keeps_its_record_and_only_a_transfer_fences_writes() {
    assert!(matches!(write_fence(Some((ControlKind::Move, 17u64))), WriteFence::Move(17)));
    assert!(matches!(write_fence(Some((ControlKind::Resume, 19u64))), WriteFence::Resume));
    for (selected, fenced) in [
        (None, false), (Some(ControlKind::Standing), false), (Some(ControlKind::Terminal), false),
        (Some(ControlKind::Move), true), (Some(ControlKind::Resume), true),
    ] {
        assert_eq!(selects_transfer(write_fence(selected.map(|kind| (kind, ())))), fenced);
    }
}
