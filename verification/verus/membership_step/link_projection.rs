// Projection of `plan_renew` and `renew_step`, composed as `MembershipAgent::renew_once` composes them, onto
// `RTDB.Cell.Membership.renew` for `verification/rtdb/link` (`areas/membership_step`).
use crate::renew::{RenewState, RenewWriteOutcome, plan_renew, renew_step};
use vstd::prelude::*;

verus! {

/// `renew` on a coded presence and outcome. A presence is `(kind, time, tagged, tag)`: kind 1 advertises `tag`
/// until `time`, kind 2 lapsed at `time` (with last tag `tag` if `tagged`), kind 3 is displaced, any other kind is
/// starting; untagged parts are 0. An outcome is `(outcome, written, expiry)`: 0 applied `written` until
/// `now + ttl`, 1 read back this process's own record `written` until `expiry`, 2 a foreign record, 3 an absent
/// record, any other a transport failure.
// lean-link: membership_step = RTDB.Cell.Membership.renew
pub open spec fn renew_code(
    kind: int, time: int, tagged: bool, tag: int, now: int, ttl: int, outcome: int, written: int, expiry: int,
) -> (int, int, bool, int) {
    if kind == 3 { (3, 0, false, 0) }
    else if outcome == 0 { (1, now + ttl, true, written) }
    else if outcome == 1 {
        if expiry <= now { (2, if kind == 2 { time } else { expiry }, true, written) }
        else { (1, expiry, true, written) }
    }
    else if outcome == 2 { (3, 0, false, 0) }
    else if outcome == 3 { (2, if kind == 1 || kind == 2 { time } else { now }, false, 0) }
    else if kind == 2 { (2, time, tagged, if tagged { tag } else { 0 }) }
    else if kind == 1 && time <= now { (2, time, true, tag) }
    else if kind == 1 { (1, time, true, tag) }
    else { (0, 0, false, 0) }
}

pub fn renewal_projects_to_the_link(
    kind: u8, time: i64, tagged: bool, tag: u64, now: i64,
    outcome: u8, written: u64, expiry: i64, applied_until: i64,
) {
    let current = if kind == 1 {
        RenewState::Active { tag, expires_at_millis: time }
    } else if kind == 2 {
        RenewState::Lapsed { since_millis: time, last_tag: if tagged { Some(tag) } else { None } }
    } else if kind == 3 {
        RenewState::Displaced
    } else {
        RenewState::Starting
    };
    let write = if outcome == 0 {
        RenewWriteOutcome::Applied { tag: written, expires_at_millis: applied_until }
    } else if outcome == 1 {
        RenewWriteOutcome::ConflictOwnPresent { tag: written, expires_at_millis: expiry }
    } else if outcome == 2 {
        RenewWriteOutcome::ConflictForeignPresent
    } else if outcome == 3 {
        RenewWriteOutcome::ConflictAbsent
    } else {
        RenewWriteOutcome::TransportError
    };
    let planned = plan_renew(&current);
    let prior_expiry = match planned {
        Some((_, prior)) => prior,
        None => None,
    };
    let next = renew_step(&current, now, prior_expiry, write);
    let ghost observed = match next {
        RenewState::Starting => (0int, 0int, false, 0int),
        RenewState::Active { tag, expires_at_millis } => (1int, expires_at_millis as int, true, tag as int),
        RenewState::Lapsed { since_millis, last_tag } => match last_tag {
            Some(last) => (2int, since_millis as int, true, last as int),
            None => (2int, since_millis as int, false, 0int),
        },
        RenewState::Displaced => (3int, 0int, false, 0int),
    };
    assert(observed == renew_code(kind as int, time as int, tagged, tag as int, now as int,
        applied_until as int - now as int, outcome as int, written as int, expiry as int));
}

}
