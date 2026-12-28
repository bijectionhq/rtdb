//! Which byte names the kind of a frame in the log of an embedded database, and what a reader makes of it.
//!
//! `verification/verus/embedded_record` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

use rtdb_frame_evidence::frame_header::DecisionKind;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The byte of a kind. A marker holds no decision and has none.
pub(super) open spec fn kind_byte(kind: Option<DecisionKind>) -> u8 {
    match kind {
        None => 0,
        Some(DecisionKind::Submit) => 1,
        Some(DecisionKind::Register) => 2,
        Some(DecisionKind::Answers) => 3,
        Some(DecisionKind::Collection) => 5,
        Some(DecisionKind::Witness) => 6,
        Some(DecisionKind::Publication) => 7,
    }
}

/// A marker moves no counter and holds nothing.
pub(super) open spec fn admitted(kind: Option<DecisionKind>, stands: bool, empty: bool) -> bool {
    kind is None ==> stands && empty
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == kind_byte(kind)))]
pub(super) fn tag(kind: Option<DecisionKind>) -> u8 {
    match kind {
        None => 0,
        Some(DecisionKind::Submit) => 1,
        Some(DecisionKind::Register) => 2,
        Some(DecisionKind::Answers) => 3,
        Some(DecisionKind::Collection) => 5,
        Some(DecisionKind::Witness) => 6,
        Some(DecisionKind::Publication) => 7,
    }
}

/// The kind that a frame with this byte holds, `Some(None)` for a marker, or `None` where no writer makes such a frame.
/// `stands` says that the frame leaves the tip as it was, and `empty` that nothing follows its counters.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(kind) ==> kind_byte(kind) == byte && admitted(kind, stands, empty),
    out is None ==> forall|kind: Option<DecisionKind>| #[trigger] kind_byte(kind) == byte ==> !admitted(kind, stands, empty),
))]
pub(super) fn entry(byte: u8, stands: bool, empty: bool) -> Option<Option<DecisionKind>> {
    match byte {
        0 => if stands && empty { Some(None) } else { None },
        1 => Some(Some(DecisionKind::Submit)),
        2 => Some(Some(DecisionKind::Register)),
        3 => Some(Some(DecisionKind::Answers)),
        5 => Some(Some(DecisionKind::Collection)),
        6 => Some(Some(DecisionKind::Witness)),
        7 => Some(Some(DecisionKind::Publication)),
        _ => None,
    }
}
