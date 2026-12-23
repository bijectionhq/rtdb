// What an id alone tells of a database.
use crate::address_step::{asks_elsewhere, tells, Confirmed, Unbound};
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

}
