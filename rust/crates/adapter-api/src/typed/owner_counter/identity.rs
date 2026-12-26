//! Which tenure and actor a counter names, after the byte widths have been checked.

use rtdb_typed::{fence::FenceActor, owner_counter::Tenure};
use rtdb_value::coord::DatabaseId;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(super) type Fields = ([u8; 16], Option<u32>, u64, [u8; 32]);

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Problem {
    InvalidAddress,
    MissingOwner,
}

/// Owner zero has an explicit representation.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.0 == tenure.database.0,
        out.1 == Some(tenure.owner),
        out.2 == tenure.epoch,
        out.3@ == actor.bytes(),
))]
pub(super) fn write_identity(tenure: Tenure, actor: FenceActor) -> Fields {
    (tenure.database.0, Some(tenure.owner), tenure.epoch, actor.digest())
}

/// An invalid key or epoch takes precedence over a missing owner.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == Err(Problem::InvalidAddress) <==> (!key_valid || fields.2 == 0),
        out == Err(Problem::MissingOwner) <==> (key_valid && fields.2 != 0 && fields.1 is None),
        out is Ok <==> (key_valid && fields.2 != 0 && fields.1 is Some),
        out matches Ok(identity) ==> (
            identity.0.database.0 == fields.0
            && Some(identity.0.owner) == fields.1
            && identity.0.epoch == fields.2
            && identity.1.bytes() == fields.3@
        ),
))]
pub(super) fn read_identity(fields: Fields, key_valid: bool) -> Result<(Tenure, FenceActor), Problem> {
    let (database, owner, epoch, actor) = fields;
    if !key_valid || epoch == 0 {
        return Err(Problem::InvalidAddress);
    }
    match owner {
        Some(owner) => Ok((Tenure { database: DatabaseId(database), owner, epoch }, FenceActor::new(actor))),
        None => Err(Problem::MissingOwner),
    }
}
