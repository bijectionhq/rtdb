//! The issuer of an ended database head.

use crate::ended_w45_step;
use vstd::prelude::*;

verus! {

/// A head that embeds an address is the end of one database at most.
proof fn an_addressed_end_has_one_issuer(one: u128, other: u128, last: Option<u128>, checkpoint: Option<u128>)
    requires
        last is Some || checkpoint is Some,
        ended_w45_step::ends(one, last, checkpoint),
        ended_w45_step::ends(other, last, checkpoint),
    ensures one == other,
{
}

/// A head whose record and checkpoint are of two logs is the end of no database.
proof fn a_mixed_end_has_no_issuer(database: u128, last: u128, checkpoint: u128)
    requires last != checkpoint,
    ensures !ended_w45_step::ends(database, Some(last), Some(checkpoint)),
{
}

/// An end without a record embeds no address.
proof fn an_empty_end_embeds_no_address(database: u128)
    ensures
        ended_w45_step::ends(database, None, None),
{
}

}
