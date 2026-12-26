//! Pure verified decision steps and state machines for `rtdb-cell::head_access`.
//!
//! Covers pool-feed standing decoding, observed-line source routing, fence-enrollment
//! disposal classification, judged-binding head outcomes, owner-feed name matching,
//! route-change wait gating, sealed-binding terminal selection, quarantine end excuses,
//! archive floor raising, unnamed-database ownership checks, signed-binding verification
//! gating, route-confirmation validation, and pool-feed selection.
//!
//! `verification/verus/w12_csde_steps` mounts this file and `rust/crates/cell` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Input category for `decode_feed_standing`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum StandingFeedInput {
    Ended,
    Quarantined,
    Serving,
    SuspendingOrSuspended,
    Resuming,
}

/// Output category for `decode_feed_standing`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum FeedStandingTag {
    Quarantined,
    Serving,
    Suspended,
    Resuming,
}

/// Pure tag mirroring `Head` variants for `observed_line`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum HeadLineKind {
    Hot,
    Cold,
    EndWithRoot,
    EndWithoutRoot,
}

/// Source chosen by `observed_line` to compute `FrameCoordinates`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ObservedLineSource {
    SignedBirth,
    FirstFrame,
    DecodeRoot,
    None,
}

/// Outcome of inspecting `LogEnded::read` in `fence_enrollments`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum EnrollmentHeadVerdict {
    Disposed,
    NotDisposed,
    PropagateError,
}

/// Outcome of reading a head in `HeadAccess::judged`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum JudgedHeadOutcome {
    ReadEnded,
    Unknown,
    KeepTold,
    PropagateError,
}

/// Maps a decoded `Standing` category to `FeedStandingTag`, rejecting `Ended` on a non-End head.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (input is Ended) ==> (out is None),
        (input is Quarantined) ==> (out matches Some(FeedStandingTag::Quarantined)),
        (input is Serving) ==> (out matches Some(FeedStandingTag::Serving)),
        (input is SuspendingOrSuspended) ==> (out matches Some(FeedStandingTag::Suspended)),
        (input is Resuming) ==> (out matches Some(FeedStandingTag::Resuming)),
))]
pub fn feed_standing_kind(input: StandingFeedInput) -> Option<FeedStandingTag> {
    match input {
        StandingFeedInput::Ended => None,
        StandingFeedInput::Quarantined => Some(FeedStandingTag::Quarantined),
        StandingFeedInput::Serving => Some(FeedStandingTag::Serving),
        StandingFeedInput::SuspendingOrSuspended => Some(FeedStandingTag::Suspended),
        StandingFeedInput::Resuming => Some(FeedStandingTag::Resuming),
    }
}

/// Decides which source `observed_line` uses to derive `FrameCoordinates`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        has_birth ==> (out is SignedBirth),
        (!has_birth && head_kind is Hot) ==> (out is FirstFrame),
        (!has_birth && (head_kind is Cold || head_kind is EndWithRoot)) ==> (out is DecodeRoot),
        (!has_birth && head_kind is EndWithoutRoot) ==> (out is None),
))]
pub fn observed_line_source(has_birth: bool, head_kind: HeadLineKind) -> ObservedLineSource {
    if has_birth {
        return ObservedLineSource::SignedBirth;
    }
    match head_kind {
        HeadLineKind::Hot => ObservedLineSource::FirstFrame,
        HeadLineKind::Cold | HeadLineKind::EndWithRoot => ObservedLineSource::DecodeRoot,
        HeadLineKind::EndWithoutRoot => ObservedLineSource::None,
    }
}

/// Classifies the `LogEnded::read` result for a routed fence enrollment.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        is_ok ==> (out is Disposed),
        (!is_ok && is_not_ended) ==> (out is NotDisposed),
        (!is_ok && !is_not_ended) ==> (out is PropagateError),
))]
pub fn enrollment_head_verdict(is_ok: bool, is_not_ended: bool) -> EnrollmentHeadVerdict {
    if is_ok {
        EnrollmentHeadVerdict::Disposed
    } else if is_not_ended {
        EnrollmentHeadVerdict::NotDisposed
    } else {
        EnrollmentHeadVerdict::PropagateError
    }
}

/// Classifies a head read inside `HeadAccess::judged`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (is_ok && is_end_head) ==> (out is ReadEnded),
        (is_ok && !is_end_head) ==> (out is KeepTold),
        (!is_ok && is_retired_unborn) ==> (out is Unknown),
        (!is_ok && !is_retired_unborn && is_not_found) ==> (out is KeepTold),
        (!is_ok && !is_retired_unborn && !is_not_found) ==> (out is PropagateError),
))]
pub fn judged_head_outcome(
    is_ok: bool,
    is_end_head: bool,
    is_retired_unborn: bool,
    is_not_found: bool,
) -> JudgedHeadOutcome {
    if is_ok {
        if is_end_head {
            JudgedHeadOutcome::ReadEnded
        } else {
            JudgedHeadOutcome::KeepTold
        }
    } else if is_retired_unborn {
        JudgedHeadOutcome::Unknown
    } else if is_not_found {
        JudgedHeadOutcome::KeepTold
    } else {
        JudgedHeadOutcome::PropagateError
    }
}

/// Whether `owner_feed_binding` accepts a bound name against an optional requested filter name.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (has_bound && (!has_expected_name || name_eq)),
))]
pub fn owner_feed_name_matches(
    has_bound: bool,
    has_expected_name: bool,
    name_eq: bool,
) -> bool {
    has_bound && (!has_expected_name || name_eq)
}

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: archive_owner = RTDB.Cell.ArchiveOwner.owns
pub open spec fn owns_archive(owner: u32, home: u32) -> bool {
    owner == home
}

// lean-link: archive_owner = RTDB.Cell.ArchiveOwner.counterOwner
pub open spec fn owns_counter(owner: u32, home: u32, requested: u128, database: u128) -> bool {
    owns_archive(owner, home) && requested == database
}

// lean-link: archive_owner = RTDB.Cell.ArchiveOwner.installed
pub open spec fn installed_revision(hot: bool, revision: u64) -> Option<u64> {
    if hot { Some(revision) } else { None }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == owns_archive(owner, home),
))]
pub fn archive_owner(owner: u32, home: u32) -> bool {
    home == owner
}

/// A live counter names the captured database as well as the single-log ordinal.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == owns_counter(owner, home, requested, database),
))]
pub fn counter_owner(owner: u32, home: u32, requested: u128, database: u128) -> bool {
    archive_owner(owner, home) && database == requested
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == installed_revision(hot, revision),
))]
pub fn installed_owner_head(hot: bool, revision: u64) -> Option<u64> {
    if !hot { return None; }
    Some(revision)
}

/// Whether `route_changes` parks on the shared route view (deadline remaining and page empty).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (before_deadline && is_empty_page),
))]
pub fn route_changes_should_hold(before_deadline: bool, is_empty_page: bool) -> bool {
    before_deadline && is_empty_page
}

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: held_routes
pub enum HeldRefusal {
    Expired(u64),
    Ahead,
}

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: held_routes = RTDB.Cell.HeldRoutes.pageEnd
pub open spec fn cut(offset: int, entries: int, limit: int) -> int {
    if offset + limit < entries { offset + limit } else { entries }
}

// lean-link: held_routes = RTDB.Cell.HeldRoutes.coversNext
pub open spec fn covers_next(start: u64, cursor: u64, listed: usize) -> bool {
    start <= cursor && cursor - start < listed
}

// lean-link: held_routes = RTDB.Cell.HeldRoutes.refusalApplies
pub open spec fn refusal_applies(start: u64, cursor: u64, refusal: HeldRefusal) -> bool {
    match refusal {
        HeldRefusal::Expired(floor) => cursor + 1 < floor,
        HeldRefusal::Ahead => cursor == start,
    }
}
}

/// The held suffix consumes the smaller of the remaining entries and the requested allowance.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <= limit,
    offset >= entries ==> out == 0,
    offset <= entries ==> offset + out == cut(offset as int, entries as int, limit as int),
))]
pub fn page_part(offset: usize, entries: usize, limit: usize) -> usize {
    if offset >= entries { return 0; }
    let left = entries - offset;
    if left < limit { left } else { limit }
}

/// The first entry after the held cursor must still be in the shared page.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> covers_next(start, cursor, listed),
        out matches Some(offset) ==> offset < listed && start + offset == cursor,
))]
pub fn held_offset(start: u64, cursor: u64, listed: usize) -> Option<usize> {
    if cursor < start { return None; }
    let skipped = cursor - start;
    if (skipped as u128) < listed as u128 { Some(skipped as usize) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == refusal_applies(start, cursor, refusal),
))]
pub fn held_refusal(start: u64, cursor: u64, refusal: HeldRefusal) -> bool {
    match refusal {
        HeldRefusal::Expired(floor) => floor > 0 && cursor < floor - 1,
        HeldRefusal::Ahead => start == cursor,
    }
}

/// A shared position cannot hold more registrations than the node has slots.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> count < capacity,
    out matches Some(after) ==> after == count + 1 && after <= capacity,
))]
pub fn joined(count: usize, capacity: usize) -> Option<usize> {
    if count >= capacity { None } else { Some(count + 1) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> count > 0))]
pub fn has_reads(count: usize) -> bool {
    count != 0
}

/// Forget the position when the last waiter leaves.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> count <= 1,
        out matches Some(left) ==> left > 0 && left + 1 == count,
))]
pub fn remaining_interest(count: usize) -> Option<usize> {
    if count <= 1 { None } else { Some(count - 1) }
}

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: idle_owner = RTDB.Cell.IdleOwner.eligible
pub open spec fn idle_request_spec(terminal: bool, home: u64, after: u64, applied: u64, through: u64) -> bool {
    !terminal && home <= after && after <= applied && applied < through
}

// lean-link: idle_owner = RTDB.Cell.IdleOwner.advances
pub open spec fn idle_advance_spec(applied: u64, mark: Option<u64>) -> bool {
    match mark {
        Some(position) => applied < position,
        None => false,
    }
}

// lean-link: idle_owner = RTDB.Cell.IdleOwner.mayRetry
pub open spec fn idle_retry_spec(peer_io: bool, tried: usize, attempts: usize) -> bool {
    peer_io && tried < attempts
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == idle_request_spec(terminal, home, after, applied, through),
))]
pub fn idle_request(terminal: bool, home: u64, after: u64, applied: u64, through: u64) -> bool {
    !(terminal || after < home || after > applied || through <= applied)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == idle_advance_spec(applied, mark),
))]
pub fn idle_advance(applied: u64, mark: Option<u64>) -> bool {
    match mark { Some(position) => position > applied, None => false }
}

/// The first call is already included in the number tried.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> idle_retry_spec(peer_io, tried, attempts),
        out matches Some(next) ==> next == tried + 1 && next <= attempts,
))]
pub fn idle_retry(peer_io: bool, tried: usize, attempts: usize) -> Option<usize> {
    if !peer_io || tried >= attempts { None } else { Some(tried + 1) }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum IdleReply<E> {
    Empty,
    MissingPosition,
    MissingTime(E),
    Mark(u64, i64),
}

/// A zero position denotes no mark. An explicitly reported zero time is still a witness.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match time {
        Ok(micros) => if position == 0 { IdleReply::MissingPosition } else { IdleReply::Mark(position, micros) },
        Err(refused) => if position == 0 { IdleReply::Empty } else { IdleReply::MissingTime(refused) },
    },
))]
pub fn idle_reply<E>(position: u64, time: Result<i64, E>) -> IdleReply<E> {
    match (position, time) {
        (0, Err(_)) => IdleReply::Empty,
        (0, Ok(_)) => IdleReply::MissingPosition,
        (_, Err(refused)) => IdleReply::MissingTime(refused),
        (_, Ok(micros)) => IdleReply::Mark(position, micros),
    }
}

/// Whether `sealed_binding` answers from the recorded terminal decision rather than routed binding.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (has_terminal && has_replay),
))]
pub fn sealed_binding_uses_terminal(has_terminal: bool, has_replay: bool) -> bool {
    has_terminal && has_replay
}

/// Whether a head's `End` excuses a lingering quarantine record (declared loss or empty-memo drop).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (is_lost_end || is_empty_memo_terminal),
))]
pub fn quarantine_end_excuses(is_lost_end: bool, is_empty_memo_terminal: bool) -> bool {
    is_lost_end || is_empty_memo_terminal
}

/// Whether the floor in force on a cut view strictly raises the current archive floor.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> in_force > current_floor,
))]
pub fn archive_floor_raises(in_force: u64, current_floor: u64) -> bool {
    in_force > current_floor
}

/// A restore position and the time witnessed at that position travel together.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: floor_raise
pub struct FloorCut {
    pub position: u64,
    pub time: Option<i64>,
}

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: floor_raise = RTDB.Serve.RestorableFloor.lowerCut
pub open spec fn floor_bound_spec(current: FloorCut, bound: Option<FloorCut>) -> FloorCut {
    match bound {
        Some(cut) => if cut.position < current.position { cut } else { current },
        None => current,
    }
}

// lean-link: floor_raise = RTDB.Serve.RestorableFloor.incarnationFloor
pub open spec fn incarnation_floor_spec(database: FloorCut, cap: Option<FloorCut>, birth: Option<FloorCut>) -> FloorCut {
    floor_bound_spec(floor_bound_spec(database, cap), birth)
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == floor_bound_spec(current, bound), out.position <= current.position,
))]
pub fn floor_bound(current: FloorCut, bound: Option<FloorCut>) -> FloorCut {
    match bound {
        Some(cut) if current.position > cut.position => cut,
        Some(_) | None => current,
    }
}

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: floor_raise = RTDB.Serve.RestorableFloor.surveyFits
pub open spec fn survey_fits(retired: bool, count: usize, maximum: usize) -> bool {
    if retired { count < maximum } else { count <= maximum }
}
}

/// A raised head already carries the authoritative position and witness.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> position == 0))]
pub fn needs_birth(position: u64) -> bool {
    position == 0
}

/// A missing birth permits the recorded cold cap. A known birth without a point does not.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    birth matches Some(Some(cut)) ==> out == cut,
    birth == Some(None) ==> out.position == 0 && out.time == original_time,
    birth is None ==> out.time == original_time && out.position == match cold_cap { Some(cap) => cap, None => 0u64 },
))]
pub fn starting_floor(original_time: Option<i64>, birth: Option<Option<FloorCut>>, cold_cap: Option<u64>) -> FloorCut {
    match (birth, cold_cap) {
        (Some(Some(cut)), _) => cut,
        (None, Some(cap)) => FloorCut { position: cap, time: original_time },
        (Some(None), _) | (None, None) => FloorCut { position: 0, time: original_time },
    }
}

/// One slot is reserved for the live incarnation. A target set contains descendants only.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Survey {
    Retired(usize),
    Targets(usize),
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    count matches Survey::Retired(n) ==> out == survey_fits(true, n, maximum),
    count matches Survey::Targets(n) ==> out == survey_fits(false, n, maximum),
    count matches Survey::Retired(n) ==> (out <==> n + 1 <= maximum),
    count matches Survey::Targets(n) ==> (out <==> n <= maximum),
))]
pub fn fits_survey(count: Survey, maximum: usize) -> bool {
    match count {
        Survey::Retired(n) => n < maximum,
        Survey::Targets(n) => n <= maximum,
    }
}

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Target {
    Root,
    Direct,
    Indirect,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Root <==> child == root,
    out is Direct <==> child != root && parent == root,
    out is Indirect <==> child != root && parent != root,
))]
pub fn target(root: u128, parent: u128, child: u128) -> Target {
    if child == root { Target::Root }
    else if parent == root { Target::Direct }
    else { Target::Indirect }
}

/// The first time witness at the lowest position wins, just as when a cap ties a fork bound.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    lowest is None ==> out == next,
    lowest matches Some(current) ==> out == floor_bound_spec(current, Some(next)),
    out.position <= next.position,
    lowest matches Some(current) ==> out.position <= current.position,
))]
pub fn lowest_birth(lowest: Option<FloorCut>, next: FloorCut) -> FloorCut {
    match lowest {
        Some(current) => floor_bound(current, Some(next)),
        None => next,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> observed == current))]
pub fn head_stood_still(observed: u64, current: u64) -> bool {
    observed == current
}

/// A retired incarnation first takes its restore cap. A lower fork birth applies to every incarnation.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == incarnation_floor_spec(database, cap, birth), out.position <= database.position,
))]
pub fn incarnation_floor(database: FloorCut, cap: Option<FloorCut>, birth: Option<FloorCut>) -> FloorCut {
    let shared = floor_bound(database, cap);
    floor_bound(shared, birth)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (previous < marker),
))]
pub fn predecessor_descends(previous: u64, marker: u64) -> bool {
    previous < marker
}

/// Whether `unnamed` may disclose status for `database` (either published under `name` or current state names `db`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (published_matches || state_matches_db),
))]
pub fn unnamed_belongs_to_database(published_matches: bool, state_matches_db: bool) -> bool {
    published_matches || state_matches_db
}

/// Whether a signed birth matches the recorded class, terms, and kept writer binding.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (class_eq && terms_eq && writer_binding_ok),
))]
pub fn signed_binding_terms_valid(
    class_eq: bool,
    terms_eq: bool,
    writer_binding_ok: bool,
) -> bool {
    class_eq && terms_eq && writer_binding_ok
}

/// Whether `confirm_database_route` finds the head and route register still agreeing with `route`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (head_in_pool && has_current_route && pool_eq && gen_eq),
))]
pub fn route_confirmation_matches(
    head_in_pool: bool,
    has_current_route: bool,
    pool_eq: bool,
    gen_eq: bool,
) -> bool {
    head_in_pool && has_current_route && pool_eq && gen_eq
}

/// Whether `pool_feed` returns the installed feed for `pool`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (has_feed && same_pool),
))]
pub fn pool_feed_matches_pool(has_feed: bool, same_pool: bool) -> bool {
    has_feed && same_pool
}
