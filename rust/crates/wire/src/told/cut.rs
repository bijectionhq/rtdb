//! What a message says of a cut: `rtdb.v1.tables.Cut`, and `rtdb.v1.tables.NamedCut` in an order for a step that nobody can undo.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use rtdb_storage_encoding::needed::{exact, present, Lack, Refused};

/// The fields of `rtdb.v1.tables.Cut` or `rtdb.v1.tables.NamedCut` as they came or as they go.
#[derive(Clone, Copy)]
pub struct NamedForm<'a> {
    pub database: &'a [u8],
    pub position: Option<u64>,
    pub time_micros: Option<i64>,
}

/// One version of one database, with the time of its data if a batch gave it one.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Named {
    pub database: [u8; 16],
    pub position: u64,
    pub time_micros: Option<i64>,
}

#[cfg(verus_keep_ghost)]
verus! {

impl NamedForm<'_> {
    pub open spec fn says(self, cut: Named) -> bool {
        &&& self.database@.len() == 16
        &&& self.database@ == cut.database@
        &&& self.position == Some(cut.position)
        &&& self.time_micros == cut.time_micros
    }
}

/// A form says one cut at most.
pub proof fn one_cut(form: NamedForm<'_>, one: Named, other: Named)
    requires form.says(one), form.says(other),
    ensures one == other,
{
    assert(one.database =~= other.database);
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.says(*cut)))]
pub fn named_form(cut: &Named) -> NamedForm<'_> {
    NamedForm { database: cut.database.as_slice(), position: Some(cut.position), time_micros: cut.time_micros }
}

/// The cut that a message names. A position that was lost is never the empty database at zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Ok(cut) ==> form.says(cut),
    out is Err ==> forall|cut: Named| !#[trigger] form.says(cut),
))]
pub fn said(form: NamedForm<'_>) -> Result<Named, Refused> {
    let database = exact::<16>("database_id", form.database)?;
    let position = present("position", form.position)?;
    Ok(Named { database, position, time_micros: form.time_micros })
}

/// The cut that an order over `database` names. Without its position it is no cut, and never the empty database at zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Ok(cut) ==> form.says(cut) && cut.database@ == database@,
    out is Err ==> forall|cut: Named| #[trigger] form.says(cut) ==> cut.database@ != database@,
    form.position is None ==> out is Err,
))]
pub fn named_of(form: NamedForm<'_>, database: [u8; 16]) -> Result<Named, Refused> {
    let cut = said(form)?;
    let told = cut.database;
    let same = told == database;
    #[cfg(verus_keep_ghost)]
    proof! { if same { assert(told@ =~= database@); } }
    if !same {
        return Err(Refused { field: "database_id", lack: Lack::Another });
    }
    Ok(cut)
}
