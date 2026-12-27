//! How many fields each part of a failover certificate has, and which end a database in it came to.
//!
//! `verification/verus/w40_c06_steps` mounts this file and `rust/crates/recovery-proof` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The lists of a certificate that have a fixed number of fields.
pub(super) enum Layout {
    Certificate,
    Database,
    TakenOver,
}

/// The end that the bytes of a database announce.
pub(super) enum End {
    IdSpent,
    Serves,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn width(layout: Layout) -> u64 {
    match layout { Layout::Certificate => 9, Layout::Database => 3, Layout::TakenOver => 5 }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == width(layout)))]
pub(super) fn fields(layout: Layout) -> u64 {
    match layout {
        Layout::Certificate => 9,
        Layout::Database => 3,
        Layout::TakenOver => 5,
    }
}

/// `absent` says that a null stands where the birth of the replacement would, and `found` how many fields a list there has. A list
/// of any other length is no end at all.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match out {
        Some(End::IdSpent) => absent,
        Some(End::Serves) => !absent && found == Some(width(Layout::TakenOver)),
        None => !absent && found != Some(width(Layout::TakenOver)),
    },
))]
pub(super) fn end_read(absent: bool, found: Option<u64>) -> Option<End> {
    if absent {
        return Some(End::IdSpent);
    }
    match found {
        Some(count) => if count == 5 { Some(End::Serves) } else { None },
        None => None,
    }
}
