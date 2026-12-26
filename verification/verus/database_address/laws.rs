// What an id alone tells of a database.
use crate::address_step::{asks_elsewhere, names, pool_told, tells, Confirmed, NameGrant, PoolTold, Unbound};
use crate::address_step::{configured_birth, end_micros, lost_rescope};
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

pub fn a_conflicting_birth_never_uses_an_authorized_name() {
    let conflict = configured_birth(Some(false));
    let absent = configured_birth(None);
    assert(!conflict && absent);
}

pub fn the_redirect_does_not_move_the_surviving_cut(source: u64, target: u64, at: u64) {
    let kept = lost_rescope(source, target, Some(at));
    let unknown = lost_rescope(source, target, None::<u64>);
    assert(kept == (target, Some((source, at))));
    assert(unknown == (target, None::<(u64, u64)>));
}

pub fn a_later_record_cannot_move_an_end_earlier(first: i64, last: i64)
    requires first <= last,
{
    let a = end_micros(first);
    let b = end_micros(last);
    assert(a <= b);
}

}
