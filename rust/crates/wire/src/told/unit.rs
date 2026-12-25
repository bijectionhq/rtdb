//! One generation of a protection that an erase closes or a put carries: `rtdb.data.v1.GenerationUnit`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use rtdb_value::needed::{exact, present, Refused};

/// The fields of `rtdb.data.v1.GenerationUnit` as they came or as they go.
#[derive(Clone, Copy)]
pub struct UnitForm<'a> {
    pub protection: &'a [u8],
    pub generation: Option<u64>,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Unit {
    pub protection: [u8; 32],
    pub generation: u64,
}

#[cfg(verus_keep_ghost)]
verus! {

impl UnitForm<'_> {
    pub open spec fn says(self, unit: Unit) -> bool {
        &&& self.protection@.len() == 32
        &&& self.protection@ == unit.protection@
        &&& self.generation == Some(unit.generation)
    }
}

/// A form says one generation at most.
pub proof fn one_unit(form: UnitForm<'_>, one: Unit, other: Unit)
    requires form.says(one), form.says(other),
    ensures one == other,
{
    assert(one.protection =~= other.protection);
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.says(*unit)))]
pub fn unit_form(unit: &Unit) -> UnitForm<'_> {
    UnitForm { protection: unit.protection.as_slice(), generation: Some(unit.generation) }
}

/// The generation that a form names. Without its number it is none, and never the first one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Ok(unit) ==> form.says(unit),
    out is Err ==> forall|unit: Unit| !#[trigger] form.says(unit),
))]
pub fn unit_of(form: UnitForm<'_>) -> Result<Unit, Refused> {
    let protection = exact::<32>("protection", form.protection)?;
    let generation = present("generation", form.generation)?;
    Ok(Unit { protection, generation })
}
