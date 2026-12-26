//! Which raise answers the request and which restore retires an incarnation.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
/// The incarnation that the restore at `marker` retired: the restore opened the newer one, and lies above its cap.
pub open spec fn retired(newer: Option<u64>, marker: u64, cap: u64, version: Option<u64>) -> bool {
    newer == Some(marker) && cap < (if version is Some { version->0 } else { marker })
}

/// An incarnation that a birth or a restore before `marker` opened.
pub open spec fn opened_before(opened: Option<u64>, marker: u64) -> bool {
    opened is Some ==> opened->0 < marker
}
}

/// Whether the restore at `marker` retired this incarnation. A marker without its own version stands at itself.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> retired(newer, marker, cap, version)))]
pub(super) fn retires(newer: Option<u64>, marker: u64, cap: u64, version: Option<u64>) -> bool {
    let above = match version {
        Some(version) => version,
        None => marker,
    };
    match newer {
        Some(opened) => opened == marker && cap < above,
        None => false,
    }
}

/// Whether an incarnation opened before the restore that retired it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> opened_before(opened, marker)))]
pub(super) fn opens_before(opened: Option<u64>, marker: u64) -> bool {
    match opened {
        Some(opened) => opened < marker,
        None => true,
    }
}

/// Where a raise of the history floor went.
#[derive(Clone, Copy)]
pub(super) struct Raise {
    /// The floor that the answer says was asked for.
    pub(super) requested: u64,
    pub(super) raised_to: u64,
    /// The cut of the holder that kept the floor lower.
    pub(super) clamp: Option<u64>,
}

/// Whether the raise answers the one to `asked`. It goes to what was asked, or to the clamp that lies below it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (raise.requested == asked && (match raise.clamp {
        None => raise.raised_to == asked,
        Some(clamp) => clamp < asked && raise.raised_to == clamp,
    })),
))]
pub(super) fn raise_fits(asked: u64, raise: Raise) -> bool {
    raise.requested == asked && match raise.clamp {
        None => raise.raised_to == asked,
        Some(clamp) => clamp < asked && raise.raised_to == clamp,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_clamp_at_the_asked_floor_is_no_clamp() {
        assert!(!raise_fits(9, Raise { requested: 9, raised_to: 9, clamp: Some(9) }));
        assert!(raise_fits(9, Raise { requested: 9, raised_to: 4, clamp: Some(4) }));
    }
}
