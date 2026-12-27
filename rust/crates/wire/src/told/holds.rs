//! What the owner of the legal holds decided over a lost region (`rtdb.operator.v1.RegionHoldDecision`), and where a held copy
//! goes (`rtdb.data.v1.Hold`).
//!
//! RTDB cannot check the answer and destroys data on it, so an answer that lacks a part is no answer.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use rtdb_value::needed::{exact, present, Lack, Refused};

/// A decision over everything that a lost cell held above its certified cut.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum RegionRuling {
    NoneStands { readings: [u8; 32], read_micros: i64 },
    Released { statement: [u8; 32] },
}

/// The fields of `RegionHoldDecision` as they came or as they go.
#[derive(Clone, Copy)]
pub enum RegionForm<'a> {
    NoneStands { readings: &'a [u8], read_micros: Option<i64> },
    Released { statement: &'a [u8] },
}

/// Where a copy under a hold goes: to one named place, or to the place of each erased version.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Placement<'a> {
    At(&'a [u8]),
    Source,
}

#[cfg(verus_keep_ghost)]
verus! {

impl RegionForm<'_> {
    pub open spec fn says(self, ruling: RegionRuling) -> bool {
        match self {
            Self::NoneStands { readings, read_micros } => {
                &&& ruling matches RegionRuling::NoneStands { readings: digest, read_micros: at }
                    && readings@ == digest@ && read_micros == Some(at)
                &&& readings@.len() == 32
            },
            Self::Released { statement } => {
                &&& ruling matches RegionRuling::Released { statement: digest } && statement@ == digest@
                &&& statement@.len() == 32
            },
        }
    }
}

/// A form says one decision over a lost region at most.
pub proof fn one_region_ruling(form: RegionForm<'_>, one: RegionRuling, other: RegionRuling)
    requires form.says(one), form.says(other),
    ensures one == other,
{
    match (one, other) {
        (RegionRuling::NoneStands { readings: a, .. }, RegionRuling::NoneStands { readings: b, .. }) => { assert(a =~= b); },
        (RegionRuling::Released { statement: a }, RegionRuling::Released { statement: b }) => { assert(a =~= b); },
        _ => {},
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.says(*ruling)))]
pub fn region_form(ruling: &RegionRuling) -> RegionForm<'_> {
    match ruling {
        RegionRuling::NoneStands { readings, read_micros } =>
            RegionForm::NoneStands { readings: readings.as_slice(), read_micros: Some(*read_micros) },
        RegionRuling::Released { statement } => RegionForm::Released { statement: statement.as_slice() },
    }
}

/// The decision over a lost region. Without the time of the earliest reading nobody can tell whether the holds were read
/// after the certified cut.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Ok(ruling) ==> (form matches Some(told) && told.says(ruling)),
    out is Err ==> (form matches Some(told) ==> forall|ruling: RegionRuling| !#[trigger] told.says(ruling)),
))]
pub fn region_of(form: Option<RegionForm<'_>>) -> Result<RegionRuling, Refused> {
    Ok(match present("holds.decision", form)? {
        RegionForm::NoneStands { readings, read_micros } => RegionRuling::NoneStands {
            readings: exact::<32>("holds.none_stands.readings_digest", readings)?,
            read_micros: present("holds.none_stands.read_micros", read_micros)?,
        },
        RegionForm::Released { statement } =>
            RegionRuling::Released { statement: exact::<32>("holds.released.statement_digest", statement)? },
    })
}

/// Where the copies of a hold go, for the one who sends it and for the one who reads it. A hold that says no place is refused,
/// and an empty place is none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Ok(placement) ==> told == Some(placement),
    out is Err <==> (told is None || (told matches Some(Placement::At(place)) && place@.len() == 0)),
))]
pub fn placed(told: Option<Placement<'_>>) -> Result<Placement<'_>, Refused> {
    match present("hold.at", told)? {
        Placement::At(place) => {
            if place.is_empty() {
                return Err(Refused { field: "hold.place", lack: Lack::Missing });
            }
            Ok(Placement::At(place))
        }
        Placement::Source => Ok(Placement::Source),
    }
}
