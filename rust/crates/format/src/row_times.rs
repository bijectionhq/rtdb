//! The least and the greatest times of the rows of a file. A read passes over a file whose times exclude what it looks for,
//! so a time that takes the place of another one hides rows.
//!
//! The six numbers of a stored summary are taken apart here and nowhere else into three pairs, each of one time.
//! `verification/verus/told` proves it against the declaration of the message.

#![allow(unexpected_cfgs)]

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use vstd::prelude::*;

use crate::trie::proto::TemporalMetadata;

pub use crate::time_bounds::{Extremes, RowTimes, merged};

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    out.valid_from.least == wire.min_valid_from, out.valid_from.most == wire.max_valid_from,
    out.valid_to.least == wire.min_valid_to, out.valid_to.most == wire.max_valid_to,
    out.system_from.least == wire.min_system_from, out.system_from.most == wire.max_system_from,
))]
pub fn row_times(wire: &TemporalMetadata) -> RowTimes {
    let TemporalMetadata { min_valid_from, max_valid_from, min_valid_to, max_valid_to, min_system_from, max_system_from } = wire;
    RowTimes {
        valid_from: Extremes { least: *min_valid_from, most: *max_valid_from },
        valid_to: Extremes { least: *min_valid_to, most: *max_valid_to },
        system_from: Extremes { least: *min_system_from, most: *max_system_from },
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    out.min_valid_from == times.valid_from.least, out.max_valid_from == times.valid_from.most,
    out.min_valid_to == times.valid_to.least, out.max_valid_to == times.valid_to.most,
    out.min_system_from == times.system_from.least, out.max_system_from == times.system_from.most,
))]
pub fn row_times_message(times: RowTimes) -> TemporalMetadata {
    let RowTimes { valid_from, valid_to, system_from } = times;
    TemporalMetadata {
        min_valid_from: valid_from.least, max_valid_from: valid_from.most, min_valid_to: valid_to.least, max_valid_to: valid_to.most,
        min_system_from: system_from.least, max_system_from: system_from.most,
    }
}
