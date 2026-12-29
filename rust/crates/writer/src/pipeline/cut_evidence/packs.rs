//! How much evidence a database may keep below its history floor before client work waits.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How many times the retained-log quota the archive may keep below the history floor before client writes other than erasures wait.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const KEPT_EVIDENCE_QUOTAS: u64 = 48;

#[cfg(verus_keep_ghost)]
verus! {
    /// The evidence is below 48 quotas, which is [`KEPT_EVIDENCE_QUOTAS`].
    // lean-link: evidence_room = RTDB.Writer.LogHeadroom.room
    pub(crate) open spec fn has_room(kept: u64, quota: u64) -> bool { kept < 48 * quota }
}

/// Whether a database that keeps `kept` bytes of evidence below its history floor may take any client write under the
/// retained-log quota `quota`. Without a quota nothing is limited.
///
/// The answer is about new writes only. It never lets evidence go: a pack leaves when `Archive::evidence_bound` says that no
/// retry can need it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (quota matches Some(quota) ==> has_room(kept, quota)),
))]
pub(crate) fn evidence_has_room(kept: u64, quota: Option<u64>) -> bool {
    match quota {
        None => true,
        Some(quota) => kept / KEPT_EVIDENCE_QUOTAS < quota,
    }
}

/// How many erasure records a database may append while the evidence below its floor is at the limit.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(crate) const ERASURE_RESERVE_RECORDS: u64 = 1 << 24;

#[cfg(verus_keep_ghost)]
verus! {
    /// The count once a group is admitted under a reserve of `reserve` records.
    // lean-link: evidence_room = RTDB.Writer.LogHeadroom.past
    pub(crate) open spec fn past(room: bool, erasures: Option<u64>, spent: u64, reserve: u64) -> Option<int> {
        if room {
            Some(0)
        } else {
            match erasures {
                Some(records) => if spent + records <= reserve { Some(spent + records) } else { None },
                _ => None,
            }
        }
    }

    // lean-link: evidence_room = RTDB.Writer.LogHeadroom.takes
    pub(crate) open spec fn takes(beyond: bool, erases: bool) -> bool { beyond ==> erases }
}

/// Whether a record may draw on the erasure reserve. `beyond` says that it commits more than erasure
/// (`rtdb_tx::log_entry::commits_beyond_erasure`), and `erases` that it erases a version the database stores
/// (`rtdb_tx::log_entry::erases_stored_versions`). A submit is atomic, so one with an effective erase draws whole. An erase
/// that selects nothing carries no other work through.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == takes(beyond, erases)))]
pub(crate) fn takes_reserve(beyond: bool, erases: bool) -> bool {
    !beyond || erases
}

/// The erasure records appended past the limit once a group of client work is admitted, or `None` when the group waits.
///
/// `room` is [`evidence_has_room`]. `erasures` counts the group's records when each of them [`takes_reserve`], and is `None`
/// for any other client work. `spent` is the count before the group. Work that carries no effective erase, however much
/// evidence it left, takes nothing from what erasures may still append.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> past(room, erasures, spent, ERASURE_RESERVE_RECORDS) is None,
    out matches Some(count) ==> past(room, erasures, spent, ERASURE_RESERVE_RECORDS) == Some(count as int),
))]
pub(crate) fn spent_past_limit(room: bool, erasures: Option<u64>, spent: u64) -> Option<u64> {
    if room { return Some(0); }
    match erasures {
        Some(records) => {
            if spent <= ERASURE_RESERVE_RECORDS && records <= ERASURE_RESERVE_RECORDS - spent { Some(spent + records) } else { None }
        }
        None => None,
    }
}
