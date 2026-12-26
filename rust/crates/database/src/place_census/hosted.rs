//! Evidence from the captured head that a hosted place census may use.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: place_census
pub(super) enum Selection<T> {
    Unknown,
    Restricted,
    Read(T),
}

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: place_census = RTDB.Read.PlaceCensus.selectTable
pub(super) open spec fn select_table_spec<T>(found: Option<(T, bool)>, whole: bool) -> Selection<T> {
    match found {
        None => Selection::Unknown,
        Some((table, dropped)) => if dropped { Selection::Unknown }
            else if whole { Selection::Read(table) } else { Selection::Restricted },
    }
}

// lean-link: place_census = RTDB.Read.PlaceCensus.retainedPin
pub(super) open spec fn retained_pin_spec<P>(pin: Option<(i64, P)>, floor: i64) -> Option<P> {
    match pin {
        None => None,
        Some((time, held)) => if floor <= time { Some(held) } else { None },
    }
}

// lean-link: place_census = RTDB.Read.PlaceCensus.capTag
pub(super) open spec fn cap_tag_spec(valid: Option<bool>) -> u8 {
    match valid { None => 0, Some(dated) => if dated { 2 } else { 1 } }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == select_table_spec(found, whole)))]
pub(super) fn select_table<T>(found: Option<(T, bool)>, whole: bool) -> Selection<T> {
    match found {
        None | Some((_, true)) => Selection::Unknown,
        Some((table, false)) => if whole { Selection::Read(table) } else { Selection::Restricted },
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == retained_pin_spec(pin, floor)))]
pub(super) fn retained_pin<P>(pin: Option<(i64, P)>, floor: i64) -> Option<P> {
    match pin {
        Some((time, held)) if time >= floor => Some(held),
        _ => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == cap_tag_spec(valid)))]
pub(super) fn cap_tag(valid: Option<bool>) -> u8 {
    match valid { None => 0, Some(false) => 1, Some(true) => 2 }
}
