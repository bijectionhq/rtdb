// What an id alone tells of a database.
use crate::address_step::{asks_elsewhere, names, pool_told, tells, Confirmed, NameGrant, PoolTold, Unbound};
use vstd::prelude::*;

verus! {

/// A database that the grants of the caller do not name is answered as an id that no database has.
pub fn not_there_is_not_yours() {
    let unknown = tells(Unbound::Unknown);
    let ungranted = tells(Unbound::Ungranted);
    assert(unknown == ungranted && !unknown);
}

/// A register that could not be read is never answered as a refusal.
pub fn an_unread_register_refuses_nobody() {
    let elsewhere = asks_elsewhere(Confirmed::Unread);
    assert(!elsewhere);
}

/// A caller whose ceiling does not cover the serving pool hears that and no pool.
pub fn a_pool_outside_the_ceiling_is_not_named() {
    let told = pool_told(Some(false));
    assert(told is OutsideCeiling);
}

/// A database without a name and one whose name no grant holds are the same answer, and neither is an error.
pub fn a_name_without_a_grant_is_no_error() {
    let unnamed = names(NameGrant::Unnamed);
    let ungranted = names(NameGrant::Ungranted);
    assert(unnamed == ungranted && unnamed == Some(false));
}

}
