//! Which refusal an anomaly gives before its kind alone decides, and what a refusal says of cuts, roots and pins.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

use rtdb_value::{error::{Kind, RouteRefusal, public}, outcome::Retry};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A route or feature refusal that takes precedence over the request leaf.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Early<'a> {
    Moved(&'a str, u64),
    Gone,
    NotSeat,
    NoWriter,
    ReservationDisabled,
    Unsupported,
    /// None: the leaf of the kind decides.
    ByLeaf,
}

#[cfg(verus_keep_ghost)]
verus! {

/// A cut as the wire tells it: its position is always there, also that of the empty database.
pub open spec fn told(position: u64, time: Option<i64>) -> (Option<u64>, Option<i64>) { (Some(position), time) }

}

/// Moved and Gone apply to the route itself. NotSeat and NoWriter require an unqualified refusal.
/// A disabled reservation takes precedence over the general unsupported feature.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match (*kind, detail) {
        (Kind::Route(RouteRefusal::Moved { pool, generation }), _) =>
            out matches Early::Moved(holder, at) && holder@ == pool@ && at == generation,
        (Kind::Route(RouteRefusal::Gone), _) => out is Gone,
        (Kind::Route(RouteRefusal::NotSeat), None) => out is NotSeat,
        (Kind::Route(RouteRefusal::NoWriter), None) => out is NoWriter,
        _ => if detail == Some(public::Detail::of_wire(156)) {
            out is ReservationDisabled
        } else if (*kind) is Unsupported {
            out is Unsupported
        } else {
            out is ByLeaf
        },
    },
))]
pub(super) fn early_step(kind: &Kind, detail: Option<public::Detail>) -> Early<'_> {
    match (kind, detail) {
        (Kind::Route(RouteRefusal::Moved { pool, generation }), _) => Early::Moved(pool.as_str(), *generation),
        (Kind::Route(RouteRefusal::Gone), _) => Early::Gone,
        (Kind::Route(RouteRefusal::NotSeat), None) => Early::NotSeat,
        (Kind::Route(RouteRefusal::NoWriter), None) => Early::NoWriter,
        (_, Some(public::RESERVATION_DISABLED)) => Early::ReservationDisabled,
        (Kind::Unsupported(_), _) => Early::Unsupported,
        (Kind::Route(RouteRefusal::NotHere { .. } | RouteRefusal::WriterClosing
            | RouteRefusal::NotSeat | RouteRefusal::NoWriter)
        | Kind::Incorrect(_) | Kind::NotFound(_) | Kind::Forbidden(_) | Kind::Conflict(_)
        | Kind::Busy(_) | Kind::Unavailable(_) | Kind::Interrupted(_) | Kind::Fault(_), _) => Early::ByLeaf,
    }
}

/// Whether the caller of a refused conflict may send the same request again: the conflict passes, or the head moved under
/// an order that had stated nothing wrong. A version that moved, or a remedy, asks for another request.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (retry is Later || (head_moved && !structural && remedy is None)),
))]
pub(super) fn conflict_retry_step<T>(retry: Retry, head_moved: bool, structural: bool, remedy: Option<T>) -> bool {
    matches!(retry, Retry::Later) || head_moved && !structural && remedy.is_none()
}

/// A repeatable conflict carries the original diagnostic as its Busy code.
/// The public head-moved detail alone cannot make a version mismatch retryable.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if retry is Later || (detail == Some(public::Detail::of_wire(29)) && !structural && remedy is None) {
        Some(code)
    } else { None },
))]
pub(super) fn conflict_busy_step<T>(
    retry: Retry, detail: Option<public::Detail>, structural: bool, remedy: Option<T>, code: &str,
) -> Option<&str> {
    let head_moved = matches!(detail, Some(public::HEAD_MOVED));
    if conflict_retry_step(retry, head_moved, structural, remedy) { Some(code) } else { None }
}

/// Whether two texts are the same, byte for byte.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> left@ == right@))]
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
pub(super) fn same_text(left: &[u8], right: &[u8]) -> bool {
    if left.len() != right.len() {
        return false;
    }
    let mut at = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= left@.len(),
            left@.len() == right@.len(),
            forall|i: int| 0 <= i < at ==> #[trigger] left@[i] == right@[i],
        decreases left@.len() - at,
    ))]
    while at < left.len() {
        if left[at] != right[at] {
            return false;
        }
        at += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(left@ =~= right@); }
    true
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) const UNSPECIFIED: i32 = 0;
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) const ENDED: i32 = 5;

/// Only an exact cause in the route context identifies an ended database.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if cause is Some && cause->0@ == ended@ { 5i32 } else { 0i32 },
))]
pub(super) fn gone_cause_step(cause: Option<&[u8]>, ended: &[u8]) -> i32 {
    match cause {
        Some(name) => if same_text(name, ended) { ENDED } else { UNSPECIFIED },
        None => UNSPECIFIED,
    }
}

/// Whether a refusal over the limit of pins says whose pins are full.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> (!class && !account)))]
pub(super) fn names_pins(class: bool, account: bool) -> bool {
    class || account
}

/// The number of a full pin class on the wire, where zero says that no class is named.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        class matches Some(number) ==> out == number,
        class is None ==> out == 0,
))]
pub(super) fn class_number(class: Option<i32>) -> i32 {
    match class {
        Some(number) => number,
        None => 0,
    }
}

/// Only decoded predicate evidence can replace the generic code and the outer status message.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match decoded {
        Ok(Some(pair)) => out == pair,
        Ok(None) | Err(_) => out.0@ == general@ && out.1@ == message@,
    },
))]
pub(super) fn predicate_status_step<E>(
    decoded: Result<Option<(String, String)>, E>, general: &str, message: &str,
) -> (String, String) {
    match decoded {
        Ok(Some((code, detail))) => (code, detail),
        Ok(None) | Err(_) => (general.to_string(), message.to_string()),
    }
}

/// A malformed diagnostic cannot supply the name of the missing table.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match parsed {
        Some(Ok(table)) => out == Some(table),
        Some(Err(_)) | None => out is None,
    },
))]
pub(super) fn table_name_step<T, E>(parsed: Option<Result<T, E>>) -> Option<T> {
    match parsed {
        Some(Ok(table)) => Some(table),
        Some(Err(_)) | None => None,
    }
}

/// Each pin quota names its own witness, even when both quotas are full.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    class matches Some(number) ==> out.0 == number,
    class is None ==> out.0 == 0,
    account matches Some(id) ==> out.1@ == id@,
    account is None ==> out.1@.len() == 0,
))]
pub(super) fn pin_fields_step(class: Option<i32>, account: Option<&[u8]>) -> (i32, &[u8]) {
    let bytes: &[u8] = match account {
        Some(id) => id,
        None => &[],
    };
    (class_number(class), bytes)
}

/// The position and the time of a cut on the wire.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == told(position, time)))]
pub(super) fn cut_told(position: u64, time: Option<i64>) -> (Option<u64>, Option<i64>) {
    (Some(position), time)
}

/// A decided fence belongs only to the database of a complete held scope.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> (database is Some && fence is Some),
    out matches Some((db, cut)) ==> database == Some(db)
        && (fence matches Some((position, time)) && cut == told(position, time)),
))]
pub(super) fn suspension_cut(
    database: Option<[u8; 16]>, fence: Option<(u64, Option<i64>)>,
) -> Option<([u8; 16], (Option<u64>, Option<i64>))> {
    match (database, fence) {
        (Some(db), Some((position, time))) => Some((db, cut_told(position, time))),
        (None, _) | (Some(_), None) => None,
    }
}

/// The cuts of the restore that undid a position: its marker and its cap, both at the time of the cap.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 == told(marker, cap_time), out.1 == told(cap, cap_time),
))]
pub(super) fn restore_told(marker: u64, cap: u64, cap_time: Option<i64>) -> ((Option<u64>, Option<i64>), (Option<u64>, Option<i64>)) {
    (cut_told(marker, cap_time), cut_told(cap, cap_time))
}

/// A limit on the wire. None is cut short.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == limit))]
pub(super) fn limit_told(limit: usize) -> u64 {
    limit as u64
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct RootFields<'a> {
    pub(super) id: Option<&'a str>,
    pub(super) version: Option<u64>,
    pub(super) current: Option<u64>,
    pub(super) pool: Option<&'a str>,
}

/// A refusal names one grant root, including its version even when zero.
/// The pool and current version are independent observations about that same root.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match root {
        None => out.id is None && out.version is None && out.current is None && out.pool is None,
        Some((id, version, current, pool)) =>
            out.id == Some(id) && out.version == Some(version) && out.current == current && out.pool == pool,
    },
))]
pub(super) fn root_fields_step<'a>(root: Option<(&'a str, u64, Option<u64>, Option<&'a str>)>) -> RootFields<'a> {
    match root {
        Some((id, version, current, pool)) => RootFields {
            id: Some(id), version: Some(version), current, pool,
        },
        None => RootFields { id: None, version: None, current: None, pool: None },
    }
}
