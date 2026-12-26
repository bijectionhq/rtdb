//! When an entry of the installed keepers can be asked, and when a handover has to write the record again.
//!
//! `verification/verus/w22_c02_steps` mounts this file and `rust/crates/log` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
pub(super) enum Form { Roster, Genesis }

pub(super) enum Change { NewRoster, SaveGenesis, Keep, Lost, Conflict }

/// A roster may start a record. Preserving an empty predecessor requires a matching record,
/// and no retry can replace a full genesis with its compact roster.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is NewRoster <==> held is None && requested is Roster,
    out is Lost <==> held is None && requested is Genesis,
    out is Conflict <==> (held matches Some((_, false))),
    out is SaveGenesis <==> held == Some((Form::Roster, true)) && requested is Genesis,
    out is Keep <==> held == Some((Form::Genesis, true)) ||
        (held == Some((Form::Roster, true)) && requested is Roster),
))]
pub(super) fn change(requested: Form, held: Option<(Form, bool)>) -> Change {
    match (requested, held) {
        (Form::Roster, None) => Change::NewRoster,
        (Form::Genesis, None) => Change::Lost,
        (_, Some((_, false))) => Change::Conflict,
        (Form::Genesis, Some((Form::Roster, true))) => Change::SaveGenesis,
        (Form::Roster, Some((Form::Roster, true))) | (_, Some((Form::Genesis, true))) => Change::Keep,
    }
}

/// A public Cold read here or Cold or Hot read at the destination follows the private roster read.
/// Exposure would have published at least the private install's successor.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> 0 < public && public <= expected,
))]
pub(super) fn abandoned(expected: u64, public: u64) -> bool {
    public != 0 && public <= expected
}

/// A head that advanced beyond the predecessor needs no empty-segment entry.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == Ok(false) <==> next != base,
    out == Ok(true) <==> next == base && segment == genesis,
    out is Err <==> next == base && segment != genesis,
))]
pub(super) fn preserve(next: u64, base: u64, segment: u128, genesis: u128) -> Result<bool, ()> {
    if next != base { return Ok(false); }
    if segment != genesis { return Err(()); }
    Ok(true)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (stored == requested && same_database),
))]
// lean-link: keeper_round = RTDB.Log.KeeperRound.openGenesis
pub(super) fn open_genesis(stored: u128, requested: u128, same_database: bool) -> bool {
    same_database && stored == requested
}

/// Whether an entry names a keeper to ask. No segment is installed without members, so an entry without them is damaged.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> members > 0))]
pub(super) fn names_keepers(members: usize) -> bool {
    members > 0
}

/// Whether the record lost an entry. Forgetting adds none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires after <= before,
    ensures out <==> after < before,
))]
pub(super) fn let_go(before: usize, after: usize) -> bool {
    after != before
}

/// Whether nobody took over an entry, so that the record stands as it is.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> owed == 0))]
pub(super) fn keeps_all(owed: usize) -> bool {
    owed == 0
}
