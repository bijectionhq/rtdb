//! Batch limits, row-window charges and live history selection for projected seeks.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// Only a spent window with no counted result can search beyond the ordinary batch.
pub(super) open spec fn room(
    wanted: Option<usize>, counted: usize, cap: usize, search: Option<usize>,
) -> Option<usize> {
    let ordinary = match wanted {
        Some(limit) => if limit <= counted { 0usize }
            else if limit - counted < cap { (limit - counted) as usize } else { cap },
        None => cap,
    };
    if ordinary == 0 {
        None
    } else {
        match search {
            Some(size) => Some(if counted == 0 && size > ordinary { size } else { ordinary }),
            None => Some(ordinary),
        }
    }
}

pub(super) open spec fn examines(selected: Option<bool>, admitted: bool) -> bool {
    admitted && selected != Some(false)
}

}

/// None ends the walk before another key or page can be taken.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires cap > 0,
    ensures
        out == room(wanted, counted, cap, search),
        out matches Some(size) ==> size > 0,
        wanted matches Some(limit) ==> (out is None <==> counted >= limit),
))]
pub(super) fn batch_room(
    wanted: Option<usize>, counted: usize, cap: usize, search: Option<usize>,
) -> Option<usize> {
    let size = match wanted {
        Some(limit) => {
            if counted >= limit { return None; }
            let left = limit - counted;
            if left < cap { left } else { cap }
        }
        None => cap,
    };
    match search {
        Some(more) if counted == 0 && more > size => Some(more),
        _ => Some(size),
    }
}

/// A spent window with no counted result can still resolve keys that require no further page.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> ended && counted > 0))]
pub(super) fn stop_after_batch(ended: bool, counted: usize) -> bool {
    ended && counted != 0
}

/// A repeated single-row page and a page charged in an earlier pass both cost the window nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !again && !decoded))]
pub(super) fn charge_persisted(again: bool, decoded: bool) -> bool {
    !(again || decoded)
}

/// An unsettled history takes the admitted prefix. A settled one examines only its closure.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> examines(selected, admitted)))]
pub(super) fn examine_live(selected: Option<bool>, admitted: bool) -> bool {
    match selected {
        Some(kept) => kept && admitted,
        None => admitted,
    }
}
