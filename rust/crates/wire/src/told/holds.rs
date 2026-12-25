//! What the owner of the legal holds decided: over a drop (`rtdb.admission.v1.HoldDecision`), over a lost region
//! (`rtdb.operator.v1.RegionHoldDecision`), and where a held copy goes (`rtdb.data.v1.Hold`).
//!
//! RTDB cannot check the answer and destroys data on it, so an answer that lacks a part is no answer.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use rtdb_value::needed::{exact, present, Lack, Refused};

/// A decision over a drop, with the two databases that it names.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Statement {
    pub dropped: [u8; 16],
    pub listed: [u8; 16],
    /// The restore that hides the head and over which this was decided, by the digest of its order.
    pub restore: Option<[u8; 32]>,
    pub ruling: Ruling,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Ruling {
    NoneStands { database: [u8; 16], position: u64, fence_version: Option<u64> },
    Released { statement: [u8; 32], fence_version: Option<u64> },
    NoInstallation,
    BranchRetired { database: [u8; 16], position: u64 },
}

/// The fields of `HoldDecision` as they came or as they go. No decision is `None`.
#[derive(Clone, Copy)]
pub struct StatementForm<'a> {
    pub dropped: &'a [u8],
    pub listed: &'a [u8],
    pub restore: Option<&'a [u8]>,
    pub ruling: Option<RulingForm<'a>>,
}

#[derive(Clone, Copy)]
pub enum RulingForm<'a> {
    NoneStands { database: &'a [u8], position: Option<u64>, fence_version: Option<u64> },
    Released { statement: &'a [u8], fence_version: Option<u64> },
    NoInstallation,
    BranchRetired { database: &'a [u8], position: Option<u64> },
}

/// A decision over everything that a lost cell held above its certified cut.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum RegionRuling {
    NoneStands { readings: [u8; 32], read_micros: i64 },
    Released { statement: [u8; 32] },
    NoInstallation,
}

/// The fields of `RegionHoldDecision` as they came or as they go.
#[derive(Clone, Copy)]
pub enum RegionForm<'a> {
    NoneStands { readings: &'a [u8], read_micros: Option<i64> },
    Released { statement: &'a [u8] },
    NoInstallation,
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

impl StatementForm<'_> {
    pub open spec fn says(self, statement: Statement) -> bool {
        &&& self.dropped@.len() == 16
        &&& self.dropped@ == statement.dropped@
        &&& self.listed@.len() == 16
        &&& self.listed@ == statement.listed@
        &&& match self.restore {
            Some(restore) => statement.restore matches Some(named) && restore@ == named@ && restore@.len() == 32,
            None => statement.restore is None,
        }
        &&& self.ruling matches Some(form) && form.says(statement.ruling)
    }
}

impl RulingForm<'_> {
    pub open spec fn says(self, ruling: Ruling) -> bool {
        match self {
            Self::NoneStands { database, position, fence_version } => {
                &&& ruling matches Ruling::NoneStands { database: named, position: at, fence_version: fence }
                    && database@ == named@ && position == Some(at) && fence_version == fence
                &&& database@.len() == 16
            },
            Self::Released { statement, fence_version } => {
                &&& ruling matches Ruling::Released { statement: digest, fence_version: fence }
                    && statement@ == digest@ && fence_version == fence
                &&& statement@.len() == 32
            },
            Self::NoInstallation => ruling is NoInstallation,
            Self::BranchRetired { database, position } => {
                &&& ruling matches Ruling::BranchRetired { database: named, position: at }
                    && database@ == named@ && position == Some(at)
                &&& database@.len() == 16
            },
        }
    }
}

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
            Self::NoInstallation => ruling is NoInstallation,
        }
    }
}

/// A form says one decision at most.
pub proof fn one_ruling(form: RulingForm<'_>, one: Ruling, other: Ruling)
    requires form.says(one), form.says(other),
    ensures one == other,
{
    match (one, other) {
        (Ruling::NoneStands { database: a, .. }, Ruling::NoneStands { database: b, .. }) => { assert(a =~= b); },
        (Ruling::Released { statement: a, .. }, Ruling::Released { statement: b, .. }) => { assert(a =~= b); },
        (Ruling::BranchRetired { database: a, .. }, Ruling::BranchRetired { database: b, .. }) => { assert(a =~= b); },
        _ => {},
    }
}

/// A form says one statement at most.
pub proof fn one_statement(form: StatementForm<'_>, one: Statement, other: Statement)
    requires form.says(one), form.says(other),
    ensures one == other,
{
    assert(one.dropped =~= other.dropped);
    assert(one.listed =~= other.listed);
    if form.restore is Some {
        assert(one.restore->0 =~= other.restore->0);
    }
    one_ruling(form.ruling->0, one.ruling, other.ruling);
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

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.says(*statement)))]
pub fn statement_form(statement: &Statement) -> StatementForm<'_> {
    let ruling = match &statement.ruling {
        Ruling::NoneStands { database, position, fence_version } =>
            RulingForm::NoneStands { database: database.as_slice(), position: Some(*position), fence_version: *fence_version },
        Ruling::Released { statement, fence_version } =>
            RulingForm::Released { statement: statement.as_slice(), fence_version: *fence_version },
        Ruling::NoInstallation => RulingForm::NoInstallation,
        Ruling::BranchRetired { database, position } =>
            RulingForm::BranchRetired { database: database.as_slice(), position: Some(*position) },
    };
    let restore = match &statement.restore {
        Some(restore) => Some(restore.as_slice()),
        None => None,
    };
    StatementForm { dropped: statement.dropped.as_slice(), listed: statement.listed.as_slice(), restore, ruling: Some(ruling) }
}

/// The decision that a drop's order carries. Silence is no decision, and neither is one without the version at which the
/// holds were read.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Ok(statement) ==> form.says(statement),
    out is Err ==> forall|statement: Statement| !#[trigger] form.says(statement),
))]
pub fn statement_of(form: StatementForm<'_>) -> Result<Statement, Refused> {
    let dropped = exact::<16>("holds.dropped_database_id", form.dropped)?;
    let listed = exact::<16>("holds.listed_database_id", form.listed)?;
    let restore = match form.restore {
        Some(restore) => Some(exact::<32>("holds.hidden_restore_id", restore)?),
        None => None,
    };
    let ruling = match present("holds.decision", form.ruling)? {
        RulingForm::NoneStands { database, position, fence_version } => Ruling::NoneStands {
            database: exact::<16>("holds.none_stands.database_id", database)?,
            position: present("holds.none_stands.position", position)?,
            fence_version,
        },
        RulingForm::Released { statement, fence_version } => Ruling::Released {
            statement: exact::<32>("holds.released.statement_digest", statement)?,
            fence_version,
        },
        RulingForm::NoInstallation => Ruling::NoInstallation,
        RulingForm::BranchRetired { database, position } => Ruling::BranchRetired {
            database: exact::<16>("holds.branch_retired.database_id", database)?,
            position: present("holds.branch_retired.position", position)?,
        },
    };
    Ok(Statement { dropped, listed, restore, ruling })
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.says(*ruling)))]
pub fn region_form(ruling: &RegionRuling) -> RegionForm<'_> {
    match ruling {
        RegionRuling::NoneStands { readings, read_micros } =>
            RegionForm::NoneStands { readings: readings.as_slice(), read_micros: Some(*read_micros) },
        RegionRuling::Released { statement } => RegionForm::Released { statement: statement.as_slice() },
        RegionRuling::NoInstallation => RegionForm::NoInstallation,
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
        RegionForm::NoInstallation => RegionRuling::NoInstallation,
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
