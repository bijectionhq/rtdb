//! Composition laws for the end of a database, from its head and from a terminal receipt.

use crate::{ended_w45_step, reply_w45_step::{self, Terminal}};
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

/// A receipt that names another database is foreign, whatever it carries.
proof fn a_foreign_receipt_stays_foreign(cut: bool, position: Option<u64>, sealed: bool, frame: bool)
    ensures
        reply_w45_step::form(cut, false, position, sealed, frame) == Terminal::Foreign,
        reply_w45_step::form(false, cut, position, sealed, frame) == Terminal::Foreign,
{
}

/// The version of a database with a record is taken from a signed frame alone.
proof fn a_nonempty_end_is_signed(position: u64, sealed: bool, frame: bool)
    requires position > 0,
    ensures reply_w45_step::form(true, true, Some(position), sealed, frame) == Terminal::Signed,
{
}

/// An end without a record embeds no address, and its receipt needs no signature. Both hold for the database asked.
proof fn an_empty_end_agrees_on_both_sides(database: u128)
    ensures
        ended_w45_step::ends(database, None, None),
        reply_w45_step::form(true, true, Some(0u64), false, false) == Terminal::Empty,
        reply_w45_step::form(true, true, None, false, false) == Terminal::Signed,
{
}

}
