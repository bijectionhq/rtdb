//! Which login and which order key an account can give.
//!
//! `verification/verus/w39_c08_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The positive millisecond of a time in microseconds after 1970. A time below 1 millisecond after 1970 has none.
pub(super) open spec fn millis_of(micros: int) -> Option<int> {
    if micros < 1000 { None } else { Some(micros / 1000) }
}

/// Whether a millisecond is one after 1970, as RTDB asks of the time of a key.
pub(super) open spec fn after_1970(millis: int) -> bool { millis > 0 }

}

/// Whether an account can have the name. A colon would end the name inside a basic login.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !empty && !has_colon))]
pub(super) fn account_fits(empty: bool, has_colon: bool) -> bool {
    !empty && !has_colon
}

/// Whether a key has a length that RTDB takes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> shortest <= length <= longest))]
pub(super) fn key_fits(length: usize, shortest: usize, longest: usize) -> bool {
    shortest <= length && length <= longest
}

/// The positive millisecond with which a key made at `micros` begins.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match out {
        Some(millis) => millis_of(micros as int) == Some(millis as int) && millis > 0,
        None => millis_of(micros as int) is None,
    },
))]
pub(super) fn key_millis(micros: i64) -> Option<u64> {
    if micros < 1000 {
        None
    } else {
        Some(micros as u64 / 1000)
    }
}

/// Whether a key begins with a time that RTDB takes. A key too short to begin with one has none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (issued is Some && after_1970(issued->Some_0 as int)),
))]
pub(super) fn key_dated(issued: Option<i64>) -> bool {
    match issued {
        Some(millis) => millis > 0,
        None => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (position == 0 && !timed && !sealed || position > 0 && sealed),
))]
pub(super) fn terminal_cut(position: u64, timed: bool, sealed: bool) -> bool {
    if position == 0 { !timed && !sealed } else { sealed }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (epoch > 0 && epoch >= first_epoch && head >= floor && head >= birth),
))]
pub(super) fn lineage_bounds(epoch: u64, first_epoch: u64, head: u64, floor: u64, birth: u64) -> bool {
    epoch > 0 && epoch >= first_epoch && head >= floor && head >= birth
}

pub(super) enum CreateRefusal { Spent, InProgress, Propagate }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Spent <==> unborn,
    out is InProgress <==> !unborn && unavailable,
    out is Propagate <==> !unborn && !unavailable,
))]
pub(super) fn create_refusal(unborn: bool, unavailable: bool) -> CreateRefusal {
    if unborn { CreateRefusal::Spent }
    else if unavailable { CreateRefusal::InProgress }
    else { CreateRefusal::Propagate }
}

pub(super) enum ForkRefusal { Spent, CutGone, Propagate }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Spent <==> spent,
    out is CutGone <==> !spent && (retired || lost),
    out is Propagate <==> !spent && !retired && !lost,
))]
pub(super) fn fork_refusal(spent: bool, retired: bool, lost: bool) -> ForkRefusal {
    if spent { ForkRefusal::Spent }
    else if retired || lost { ForkRefusal::CutGone }
    else { ForkRefusal::Propagate }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> birth_matches && head_matches && !timed,
))]
pub(super) fn lineage_identity(birth_matches: bool, head_matches: bool, timed: bool) -> bool {
    birth_matches && head_matches && !timed
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> same_database && same_origin))]
pub(super) fn birth_matches(same_database: bool, same_origin: bool) -> bool {
    same_database && same_origin
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> epoch > 0))]
pub(super) fn freeze_epoch(epoch: u64) -> bool {
    epoch != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> same_scope && !fenced && token_len == 0 && key_len == 0,
))]
pub(super) fn ended_epoch(same_scope: bool, fenced: bool, token_len: usize, key_len: usize) -> bool {
    same_scope && !fenced && token_len == 0 && key_len == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> revision > 0 && same_scope && same_cell && pool_len > 0 && same_token && same_key,
))]
pub(super) fn freeze_scope(
    revision: u64, same_scope: bool, same_cell: bool, pool_len: usize, same_token: bool, same_key: bool,
) -> bool {
    revision != 0 && same_scope && same_cell && pool_len != 0 && same_token && same_key
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> same_database && position == Some(version) && time == expected_time && !nested_seal,
))]
pub(super) fn freeze_cut(
    same_database: bool, position: Option<u64>, version: u64, time: Option<i64>, expected_time: Option<i64>, nested_seal: bool,
) -> bool {
    same_database && position == Some(version) && time == expected_time && !nested_seal
}

pub(super) enum FenceRecord { Empty, Frame, Birth }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (record is Frame || (record is Empty && !timed)),
))]
pub(super) fn fence_record(record: FenceRecord, timed: bool) -> bool {
    match record {
        FenceRecord::Empty => !timed,
        FenceRecord::Frame => true,
        FenceRecord::Birth => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> !same_database && !zero && batch_len != Some(0) &&
        ((position == 0 && !timed && batch_len is None) || (position > 0 && batch_len is Some)),
))]
pub(super) fn terminal_seal(
    same_database: bool, zero: bool, batch_len: Option<usize>, position: u64, timed: bool,
) -> bool {
    !same_database && !zero && batch_len != Some(0) && terminal_cut(position, timed, batch_len.is_some())
}

pub(super) enum TerminalReply<T> { Missing, Awaiting(bool), Sealed(T) }
pub(super) enum TerminalAction<T> { Pending, Ended, Malformed, Check(T) }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Pending <==> ((!ended && reply is Missing) || (ended && reply == TerminalReply::Awaiting(true))),
    out is Ended <==> ended && reply is Missing,
    out is Malformed <==> ((!ended && !(reply is Missing)) || reply == TerminalReply::Awaiting(false)),
    out is Check <==> ended && reply is Sealed,
    out matches TerminalAction::Check(seal) ==> reply == TerminalReply::Sealed(seal),
))]
pub(super) fn terminal_action<T>(ended: bool, reply: TerminalReply<T>) -> TerminalAction<T> {
    match reply {
        TerminalReply::Missing => if ended { TerminalAction::Ended } else { TerminalAction::Pending },
        TerminalReply::Awaiting(waiting) => {
            if ended && waiting { TerminalAction::Pending } else { TerminalAction::Malformed }
        }
        TerminalReply::Sealed(seal) => if ended { TerminalAction::Check(seal) } else { TerminalAction::Malformed },
    }
}
