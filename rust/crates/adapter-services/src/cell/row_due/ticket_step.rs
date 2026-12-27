//! Framing and positional fields of a fired row ticket.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Eight fields identify the row and its purpose, then five identify this firing.
const FIELDS: u64 = 13;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Firing {
    pub at_micros: i64,
    pub fired_at_micros: i64,
    pub event_id: [u8; 16],
    pub edit_generation: [u8; 16],
    pub certificate: Option<[u8; 32]>,
}

type Times = (i64, i64);
type Ids = ([u8; 16], [u8; 16]);

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (13u64, (firing.at_micros, firing.fired_at_micros),
        (firing.event_id, firing.edit_generation), firing.certificate),
))]
pub(super) fn write_firing(firing: Firing) -> (u64, Times, Ids, Option<[u8; 32]>) {
    let times = (firing.at_micros, firing.fired_at_micros);
    let ids = (firing.event_id, firing.edit_generation);
    (FIELDS, times, ids, firing.certificate)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> count == 13))]
pub(super) fn ticket_width(count: u64) -> bool {
    count == FIELDS
}

/// Even one extra item outside the array invalidates the signed statement.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if finished {
        Some(Firing {
            at_micros: times.0, fired_at_micros: times.1, event_id: ids.0, edit_generation: ids.1, certificate,
        })
    } else { None },
))]
pub(super) fn read_firing(times: Times, ids: Ids, certificate: Option<[u8; 32]>, finished: bool) -> Option<Firing> {
    if !finished { return None; }
    Some(Firing {
        at_micros: times.0, fired_at_micros: times.1, event_id: ids.0, edit_generation: ids.1, certificate,
    })
}
