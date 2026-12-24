//! Who issued a fence, as a message and a stored record say it: `rtdb.data.v1.Lineage` and `rtdb.fold.FenceFloors.Issuer`.
//!
//! The edition of an issuer decides which of two may still raise a fence. The epoch of the register's store is zero until
//! the store is rebuilt, so zero is said and never assumed: an issuer without it would be one from before the rebuild.
//! `verification/verus/told` mounts this file.

#![allow(unexpected_cfgs)]

use std::num::NonZeroU64;

#[cfg(verus_keep_ghost)]
use vstd::{prelude::*, std_specs::nonzero::nonzero_from_primitive};

use rtdb_value::needed::{exact, present, Lack, Refused};

/// The fields of an issuer as they came or as they go.
#[derive(Clone, Copy)]
pub struct IssuedForm<'a> {
    pub store_epoch: Option<u64>,
    pub generation: Option<u64>,
    pub lineage: &'a [u8],
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Issued {
    pub store_epoch: u64,
    pub generation: NonZeroU64,
    pub lineage: [u8; 28],
}

#[cfg(verus_keep_ghost)]
verus! {

impl IssuedForm<'_> {
    pub open spec fn says(self, issued: Issued) -> bool {
        &&& self.store_epoch == Some(issued.store_epoch)
        &&& self.generation == Some(issued.generation@)
        &&& self.lineage@.len() == 28
        &&& self.lineage@ == issued.lineage@
    }
}

/// A form says one issuer at most.
pub proof fn one_issued(form: IssuedForm<'_>, one: Issued, other: Issued)
    requires form.says(one), form.says(other),
    ensures one == other,
{
    assert(nonzero_from_primitive(one.generation@) == one.generation);
    assert(nonzero_from_primitive(other.generation@) == other.generation);
    assert(one.lineage =~= other.lineage);
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.says(*issued)))]
pub fn issued_form(issued: &Issued) -> IssuedForm<'_> {
    IssuedForm {
        store_epoch: Some(issued.store_epoch), generation: Some(issued.generation.get()), lineage: issued.lineage.as_slice(),
    }
}

/// The issuer that a form names. It is refused where the epoch or the generation was left out, and where the generation is zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Ok(issued) ==> form.says(issued),
    out is Err ==> forall|issued: Issued| !#[trigger] form.says(issued),
))]
pub fn issued_of(form: IssuedForm<'_>) -> Result<Issued, Refused> {
    let store_epoch = present("issuer.store_epoch", form.store_epoch)?;
    let generation = present("issuer.generation", form.generation)?;
    let lineage = exact::<28>("issuer.lineage", form.lineage)?;
    match NonZeroU64::new(generation) {
        Some(generation) => Ok(Issued { store_epoch, generation, lineage }),
        None => Err(Refused { field: "issuer.generation", lack: Lack::Zero }),
    }
}
