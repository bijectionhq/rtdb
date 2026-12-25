//! Where an erase of a whole row stands in the order of events, and which versions of the row it takes.
//!
//! A history that shares the erase takes it at the erase's own place. Any other history takes it where one of its records
//! first reflected it, so a version written after that record stays, though its clock may show the time of the erase.
//!
//! Verus area `mark_order`.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use rtdb_value::timestamp::Timestamp;

/// Where an erase sits in its database's event order, `(system time, version, ordinal)` compared lexicographically: it covers
/// every version at or below it, so a put later in the same system time re-inserts its entity.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq, PartialOrd, Ord, serde::Serialize, serde::Deserialize))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub struct EraseMark {
    pub time: Timestamp,
    pub version: u64,
    pub ordinal: u64,
}

#[cfg(verus_keep_ghost)]
verus! {

impl EraseMark {
    /// The version at `(time, version, ordinal)` is not after this place.
    pub open spec fn reaches(self, time: Timestamp, version: u64, ordinal: u64) -> bool {
        ||| time.0 < self.time.0
        ||| time.0 == self.time.0 && version < self.version
        ||| time.0 == self.time.0 && version == self.version && ordinal <= self.ordinal
    }
}

/// An erase at `t_e` takes the version at `(time, version, ordinal)`. `here` says that the reader's history shares the erase, at
/// `position` and event ordinal `last`. Otherwise `reflected` is the version of the reader's record that first reflected it. An
/// erase that no record reflected yet takes every version of its time.
pub open spec fn takes(
    t_e: Timestamp, position: u64, last: u64, here: bool, reflected: Option<u64>, time: Timestamp, version: u64, ordinal: u64,
) -> bool {
    ||| time.0 < t_e.0
    ||| time.0 == t_e.0 && (if here { version < position || (version == position && ordinal <= last) } else {
            match reflected { Some(at) => version < at, None => true }
        })
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl EraseMark {
    /// The place through which an erase of a whole row takes the versions of a history. None where it takes none.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        forall|time: Timestamp, version: u64, ordinal: u64|
            #[trigger] takes(t_e, position, last, here, reflected, time, version, ordinal)
                == (out matches Some(mark) && mark.reaches(time, version, ordinal)),
        out matches Some(mark) && here ==> mark.time == t_e && mark.version == position && mark.ordinal == last,
        out matches Some(mark) && !here && reflected != Some(0u64) ==> mark.time == t_e && mark.ordinal == u64::MAX
            && mark.version == (match reflected { Some(at) => at - 1, None => u64::MAX as int }),
        out is None ==> !here && reflected == Some(0u64),
    ))]
    pub fn of_row(t_e: Timestamp, position: u64, last: u64, here: bool, reflected: Option<u64>) -> Option<Self> {
        if here { return Some(Self { time: t_e, version: position, ordinal: last }); }
        match reflected {
            None => Some(Self { time: t_e, version: u64::MAX, ordinal: u64::MAX }),
            Some(at) => if at > 0 {
                Some(Self { time: t_e, version: at - 1, ordinal: u64::MAX })
            } else if t_e.0 > i64::MIN {
                Some(Self { time: Timestamp(t_e.0 - 1), version: u64::MAX, ordinal: u64::MAX })
            } else {
                None
            },
        }
    }

    /// Whether this erase covers a version at `system_from` with event ordinal `ordinal`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.reaches(system_from, version, ordinal)))]
    pub fn covers(self, system_from: Timestamp, version: u64, ordinal: u64) -> bool {
        if system_from.0 != self.time.0 { return system_from.0 < self.time.0; }
        if version != self.version { return version < self.version; }
        ordinal <= self.ordinal
    }

    /// Whether the erase took effect above `cut`. The place of an erase that this history reflects ends just before the version
    /// that reflects it, with every ordinal.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == (self.version > cut || (self.version == cut && self.ordinal == u64::MAX)),
    ))]
    pub(super) fn is_since(self, cut: u64) -> bool {
        self.version > cut || (self.version == cut && self.ordinal == u64::MAX)
    }
}

/// The first version of the reader's history that knows of the erase: what was decided below it was decided without the erase.
/// One that no record reflected yet follows everything.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (if here { position } else { match reflected { Some(at) => at, None => u64::MAX } }),
))]
pub(super) fn takes_effect_at(position: u64, here: bool, reflected: Option<u64>) -> u64 {
    if here { return position; }
    match reflected {
        Some(at) => at,
        None => u64::MAX,
    }
}
