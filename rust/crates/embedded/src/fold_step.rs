//! Pure decisions shared by the embedded fold, its local journal and checkpoint images.
#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> floor <= position))]
pub(crate) fn retained(position: u64, floor: u64) -> bool {
    position >= floor
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (sealed_empty && match oldest_held { None => true, Some(at) => floor <= at }),
))]
pub(crate) fn can_compact_volatile(sealed_empty: bool, oldest_held: Option<u64>, floor: u64) -> bool {
    sealed_empty && match oldest_held {
        None => true,
        Some(at) => retained(at, floor),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (omitted && position > 0)))]
pub(crate) fn rebuild_after_compaction(omitted: bool, position: u64) -> bool {
    omitted && !is_genesis(position)
}

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: embedded_wal = RTDB.Recovery.EmbeddedWal.atHead
pub(crate) open spec fn at_head_spec(recorded: u64, head: u64) -> bool {
    recorded == head
}

// lean-link: embedded_wal = RTDB.Recovery.EmbeddedWal.carriesErase
pub(crate) open spec fn carries_erase(position: u64, floor: u64, units: usize) -> bool {
    floor <= position || units > 0
}

// lean-link: embedded_wal = RTDB.Recovery.EmbeddedWal.indexCandidate
pub(crate) open spec fn index_candidate_spec<T>(reached: Option<T>, position: u64, floor: u64) -> Option<T> {
    if position <= floor { reached } else { None }
}

// lean-link: embedded_wal = RTDB.Recovery.EmbeddedWal.omitIndexEntry
pub(crate) open spec fn omit_index_entry_spec(survives: Option<bool>) -> bool {
    survives == Some(false)
}

// lean-link: embedded_wal = RTDB.Recovery.EmbeddedWal.activationDue
pub(crate) open spec fn activation_due_spec(pending: bool, redefined: bool) -> bool {
    pending || redefined
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> at_head_spec(recorded, head)))]
pub(crate) fn at_head(recorded: u64, head: u64) -> bool {
    head == recorded
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    defined is None ==> out == 0,
    defined matches Some(generation) ==> out == generation,
))]
pub(crate) fn section_generation(defined: Option<u64>) -> u64 {
    match defined { Some(generation) => generation, None => 0 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> missing > 0))]
pub(crate) fn needs_sections(missing: u64) -> bool {
    missing != 0
}

/// Publishing an unrelated write cannot cancel the scan owed since opening or redefinition.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> activation_due_spec(pending, redefined)))]
pub(crate) fn activation_due(pending: bool, redefined: bool) -> bool {
    redefined || pending
}

#[allow(clippy::indexing_slicing, reason = "The nonempty branch has a first stage.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is None) <==> stages@.len() == 0,
    stages@.len() > 0 ==> (out matches Some(stage) && *stage == stages@[0]),
))]
pub(crate) fn activation_stage<T>(stages: &[T]) -> Option<&T> {
    if stages.is_empty() { None } else { Some(&stages[0]) }
}

/// A failed scan releases no partial batch and cannot undo the decision that prompted it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    scan matches Ok(requests) ==> out@ == requests@,
    scan is Err ==> out@.len() == 0,
))]
pub(crate) fn activation_batch<T, E>(scan: Result<Vec<T>, E>) -> Vec<T> {
    match scan { Ok(requests) => requests, Err(_) => Vec::new() }
}

pub(crate) enum EraseImage { Full, UnitsOnly, Omit }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Full) <==> floor <= position,
    (out is UnitsOnly) <==> (position < floor && units > 0),
    (out is Omit) <==> !carries_erase(position, floor, units),
))]
pub(crate) fn erase_image(position: u64, floor: u64, units: usize) -> EraseImage {
    if retained(position, floor) { EraseImage::Full }
    else if units == 0 { EraseImage::Omit }
    else { EraseImage::UnitsOnly }
}

/// Only a put carries an identifier cell to decode.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    is_put ==> out == column,
    !is_put ==> out is None,
))]
pub(crate) fn put_column<T>(column: Option<T>, is_put: bool) -> Option<T> {
    if is_put { column } else { None }
}

/// Entries after the floor still have readers even when their row has disappeared.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == index_candidate_spec(reached, at, floor)))]
pub(crate) fn index_candidate<T>(reached: Option<T>, at: u64, floor: u64) -> Option<T> {
    if advances(at, floor) { None } else { reached }
}

/// Look up the decoded row among surviving keys, or the original entry among surviving places.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    row matches Some(key) ==> out == (keys, key),
    row is None ==> out == (places, entry),
))]
pub(crate) fn index_target<S, K>(keys: S, places: S, row: Option<K>, entry: K) -> (S, K) {
    match row { Some(key) => (keys, key), None => (places, entry) }
}

/// An event without a binary put identifier gives no evidence that its target is gone.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> omit_index_entry_spec(survives)))]
pub(crate) fn omit_index_entry(survives: Option<bool>) -> bool {
    matches!(survives, Some(false))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> count > 0))]
pub(crate) fn checkpoint_stream(count: usize) -> bool {
    count != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (sequence == expected && ordinal == slot)))]
pub(crate) fn image_tip(sequence: u64, ordinal: u32, expected: u64, slot: u32) -> bool {
    sequence == expected && ordinal == slot
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (same_database && at == expected)))]
pub(crate) fn matches_cut(same_database: bool, at: u64, expected: u64) -> bool {
    same_database && at == expected
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (!orphaned && match last { Some(at) => at == version, None => version == 0 })))]
pub(crate) fn complete_batches(orphaned: bool, last: Option<u64>, version: u64) -> bool {
    !orphaned && match last { Some(at) => at == version, None => version == 0 }
}

pub(crate) enum Stamp { Head, Genesis, Batch }

pub(crate) enum SubmitRoute { Foreign, Expired, Prepare }

pub(crate) enum Witness { Unasked, Inline, Recorded }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> at > head,
    (out == Some(Stamp::Head)) <==> at == head,
    (out == Some(Stamp::Genesis)) <==> (at == 0 && head > 0),
    (out == Some(Stamp::Batch)) <==> (0 < at && at < head),
))]
pub(crate) fn stamp_source(at: u64, head: u64) -> Option<Stamp> {
    if at > head { None } else if at == head { Some(Stamp::Head) }
    else if at == 0 { Some(Stamp::Genesis) } else { Some(Stamp::Batch) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Foreign <==> !local,
    out is Expired <==> (local && expired),
    out is Prepare <==> (local && !expired),
))]
pub(crate) fn submit_route(local: bool, expired: bool) -> SubmitRoute {
    if !local { SubmitRoute::Foreign } else if expired { SubmitRoute::Expired } else { SubmitRoute::Prepare }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures (out.0 <==> witness is Recorded), (out.1 <==> !(witness is Unasked))))]
pub(crate) fn witness_work(witness: Witness) -> (bool, bool) {
    match witness {
        Witness::Unasked => (false, false),
        Witness::Inline => (false, true),
        Witness::Recorded => (true, true),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> number == generation))]
pub(crate) fn generation_matches(number: u64, generation: u64) -> bool {
    number == generation
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> floor < at))]
pub(crate) fn advances(at: u64, floor: u64) -> bool {
    at > floor
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == latest || out == Some(at),
    match out {
        Some(high) => at <= high && match latest { Some(prior) => prior <= high, None => true },
        None => false,
    },
))]
pub(crate) fn latest_erase(latest: Option<u64>, at: u64) -> Option<u64> {
    match latest {
        Some(old) if old > at => Some(old),
        _ => Some(at),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> (match candidate { Some(at) => checkpoint < at, None => false }),
    out is Some ==> out == candidate,
))]
pub(crate) fn outstanding_floor(candidate: Option<u64>, checkpoint: u64) -> Option<u64> {
    match candidate {
        Some(at) if advances(at, checkpoint) => Some(at),
        _ => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> budget < shared))]
pub(crate) fn scan_isolated(budget: usize, shared: usize) -> bool {
    budget < shared
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> position == 0))]
pub(crate) fn is_genesis(position: u64) -> bool {
    position == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures (out is None <==> position == u64::MAX), out matches Some(next) ==> next as int == position + 1))]
pub(crate) fn successor(position: u64) -> Option<u64> {
    position.checked_add(1)
}

pub(crate) struct LocalWrite {
    pub(crate) answer_floor: u64,
    pub(crate) writer_bound: bool,
    pub(crate) counter_epoch: u64,
    pub(crate) position: Option<u64>,
}

/// The embedded writer opens its own witnesses and uses a single counter epoch.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.answer_floor == retained_floor,
    out.writer_bound,
    out.counter_epoch == 1,
    (out.position is None <==> head == u64::MAX),
    out.position matches Some(next) ==> next as int == head + 1,
))]
pub(crate) fn local_write(head: u64, retained_floor: u64) -> LocalWrite {
    LocalWrite { answer_floor: retained_floor, writer_bound: true, counter_epoch: 1, position: successor(head) }
}

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: feed_delivery = RTDB.Read.FeedPage.Assembly.pageSelection
pub(crate) open spec fn page_selection_spec<T>(requested: T, literal: Option<T>) -> T {
    match literal { Some(reduced) => reduced, None => requested }
}

// lean-link: feed_delivery = RTDB.Read.FeedPage.Assembly.sameGroup
pub(crate) open spec fn same_group(previous: Option<u64>, incoming: u64) -> bool {
    previous == Some(incoming)
}

// lean-link: feed_delivery = RTDB.Read.FeedPage.Assembly.resumeSkip
pub(crate) open spec fn resume_skip(commit: u64, after: u64, ordinal: u64) -> u64 {
    if commit == after { ordinal } else { 0 }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == page_selection_spec(requested, literal)))]
pub(crate) fn page_selection<T>(requested: T, literal: Option<T>) -> T {
    match literal { Some(places) => places, None => requested }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> same_group(prior, at)))]
pub(crate) fn continues_group(prior: Option<u64>, at: u64) -> bool {
    prior == Some(at)
}

/// Where the page ends if the next selected delivery does not fit.
pub(crate) enum GroupBoundary { Empty, Complete(u64), Partial }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Empty) <==> (previous is None),
    (out is Partial) <==> same_group(previous, incoming),
    out matches GroupBoundary::Complete(last) ==> previous == Some(last) && last != incoming,
))]
pub(crate) fn group_boundary(previous: Option<u64>, incoming: u64) -> GroupBoundary {
    match previous {
        None => GroupBoundary::Empty,
        Some(_) if continues_group(previous, incoming) => GroupBoundary::Partial,
        Some(last) => GroupBoundary::Complete(last),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (same && visible && !masked && resume_skip(at, start, ordinal) == 0)))]
pub(crate) fn transition_allowed(same: bool, visible: bool, masked: bool, at: u64, start: u64, ordinal: u64) -> bool {
    same && visible && !masked && (ordinal == 0 || at != start)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (!withheld && (visible || prior) && (needs_schema ==> defined))))]
pub(crate) fn project_touch(withheld: bool, visible: bool, prior: bool, needs_schema: bool, defined: bool) -> bool {
    !withheld && (visible || prior) && (!needs_schema || defined)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !(empty || schema)))]
pub(crate) fn named_touch(empty: bool, schema: bool) -> bool {
    !empty && !schema
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0 as int == (if inside && start > 0 { start - 1 } else { start as int }),
    out.1 == match through { Some(stop) => if stop < head { stop } else { head }, None => head },
))]
pub(crate) fn scan_window(start: u64, inside: bool, through: Option<u64>, head: u64) -> (u64, u64) {
    let after = if inside && start > 0 { start - 1 } else { start };
    let end = match through { Some(stop) if stop < head => stop, _ => head };
    (after, end)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is None) <==> (same_group(previous, at) && count == u64::MAX),
    out matches Some(index) ==> index as int == (if same_group(previous, at) { count + 1 } else { 1 }),
))]
pub(crate) fn receipt_index(previous: Option<u64>, at: u64, count: u64) -> Option<u64> {
    if continues_group(previous, at) { count.checked_add(1) } else { Some(1) }
}

pub(crate) enum Barrier<R, C, L> {
    Held(bool),
    Refused(R),
    Unknown(C),
    DeclaredLoss(L),
}

pub(crate) enum Stop<C, L> {
    Mismatch,
    Unknown(C),
    DeclaredLoss(L),
}

pub(crate) enum Publication<R, C, L> {
    Install,
    Reject(R),
    Stop(Stop<C, L>),
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    match barrier {
        Barrier::Held(true) => out is Install,
        Barrier::Held(false) => out == Publication::Stop(Stop::Mismatch),
        Barrier::Refused(reason) => out == Publication::Reject(reason),
        Barrier::Unknown(claim) => out == Publication::Stop(Stop::Unknown(claim)),
        Barrier::DeclaredLoss(loss) => out == Publication::Stop(Stop::DeclaredLoss(loss)),
    },
))]
pub(crate) fn publication<R, C, L>(barrier: Barrier<R, C, L>) -> Publication<R, C, L> {
    match barrier {
        Barrier::Held(true) => Publication::Install,
        Barrier::Held(false) => Publication::Stop(Stop::Mismatch),
        Barrier::Refused(reason) => Publication::Reject(reason),
        Barrier::Unknown(claim) => Publication::Stop(Stop::Unknown(claim)),
        Barrier::DeclaredLoss(loss) => Publication::Stop(Stop::DeclaredLoss(loss)),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (prior_matches && kind_matches)))]
pub(crate) fn replay_follows(prior_matches: bool, kind_matches: bool) -> bool {
    prior_matches && kind_matches
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> references == 1))]
pub(crate) fn exclusive(references: usize) -> bool {
    references == 1
}

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: embedded_wal = RTDB.Recovery.EmbeddedWal.advancesClock
pub(crate) open spec fn advances_clock(prior: Option<i64>, offered: i64) -> bool {
    match prior { Some(lower) => lower < offered, None => true }
}

// lean-link: embedded_wal = RTDB.Recovery.EmbeddedWal.clockRecord
pub(crate) open spec fn clock_move_spec(prior: Option<i64>, offered: i64) -> Option<i64> {
    match prior {
        None => Some(offered),
        Some(held) => if held < offered { Some(offered) } else { None },
    }
}

// lean-link: embedded_wal = RTDB.Recovery.EmbeddedWal.clockWitness
pub(crate) open spec fn clock_witness(lower: Option<i64>, ordered: Option<i64>) -> Option<i64> {
    match lower { Some(bound) => Some(bound), None => ordered }
}

// lean-link: embedded_wal = RTDB.Recovery.EmbeddedWal.laterTime
pub(crate) open spec fn later_time(prior: Option<i64>, offered: i64) -> i64 {
    match prior {
        None => offered,
        Some(at) => if at < offered { offered } else { at },
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> advances_clock(held, at)))]
pub(crate) fn newer(held: Option<i64>, at: i64) -> bool {
    match held { Some(old) => at > old, None => true }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == clock_move_spec(held, at)))]
pub(crate) fn clock_move(held: Option<i64>, at: i64) -> Option<i64> {
    if newer(held, at) { Some(at) } else { None }
}

pub(crate) struct WriteTimes {
    pub(crate) observed: i64,
    pub(crate) lower: i64,
    pub(crate) upper: i64,
    pub(crate) census: i64,
}

/// A later commit time advances the census without authorizing earlier expiry of a retry key.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.observed == now,
    Some(out.lower) == clock_witness(held, Some(now)),
    out.upper == later_time(held, now),
    out.census == later_time(Some(head), now),
    out.lower <= out.upper && now <= out.upper && head <= out.census,
))]
pub(crate) fn write_times(held: Option<i64>, now: i64, head: i64) -> WriteTimes {
    let lower = match held { Some(bound) => bound, None => now };
    let upper = if now < lower { lower } else { now };
    let census = if now < head { head } else { now };
    WriteTimes { observed: now, lower, upper, census }
}

pub(crate) enum Constraint { Requested, Hold(u64), Birth(u64) }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Requested) <==> (
        (match held { Some(h) => requested <= h, None => true })
        && (match birth { Some(b) => requested <= b, None => true })
    ),
    match held {
        Some(h) => (out == Constraint::Hold(h)) <==> (h < requested && match birth { Some(b) => h <= b, None => true }),
        None => !(out is Hold),
    },
    match birth {
        Some(b) => (out == Constraint::Birth(b)) <==> (b < requested && match held { Some(h) => b < h, None => true }),
        None => !(out is Birth),
    },
))]
pub(crate) fn floor_clamp(requested: u64, held: Option<u64>, birth: Option<u64>) -> Constraint {
    let hold = match held {
        Some(at) if at < requested => at,
        _ => requested,
    };
    match birth {
        Some(at) if at < hold => Constraint::Birth(at),
        _ if hold < requested => Constraint::Hold(hold),
        _ => Constraint::Requested,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out >= at, out >= retained, out == at || out == retained))]
pub(crate) fn floor_target(at: u64, retained: u64) -> u64 {
    if at < retained { retained } else { at }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (unread || (exact && all_ended))))]
pub(crate) fn expiry_candidate(unread: bool, exact: bool, all_ended: bool) -> bool {
    unread || exact && all_ended
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> expires <= now))]
pub(crate) fn due(expires: i64, now: i64) -> bool {
    expires <= now
}

pub(crate) enum FloorCheck { Missing, Ahead, Valid }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Missing) <==> (head is None),
    (out is Ahead) <==> (head matches Some(at) && target > at),
    (out is Valid) <==> (head matches Some(at) && target <= at),
))]
pub(crate) fn check_member_floor(head: Option<u64>, target: u64) -> FloorCheck {
    match head {
        None => FloorCheck::Missing,
        Some(at) if advances(target, at) => FloorCheck::Ahead,
        Some(_) => FloorCheck::Valid,
    }
}

/// Whether a sweep tries again with fewer rows: its request, the memory that it reads or its record was too large.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (request || memory || record)))]
pub(crate) fn sweeps_fewer(request: bool, memory: bool, record: bool) -> bool {
    request || memory || record
}

/// How many rows the next try of a sweep has. A single row is not divided, so the tries end.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> rows <= 1,
    out matches Some(fewer) ==> 0 < fewer < rows && rows - 1 <= 2 * fewer <= rows,
))]
pub(crate) fn fewer_rows(rows: usize) -> Option<usize> {
    if rows > 1 { Some(rows / 2) } else { None }
}

/// A full page of due entries leaves the following deadline unknown.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> due_count == page_size))]
pub(crate) fn whole_due_page(due_count: usize, page_size: usize) -> bool {
    due_count != page_size
}

/// A shortened batch or a passed entry can leave an earlier deadline than the page reported.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    !out <==> (!whole || submitted != nominated || passed),
))]
pub(crate) fn next_expiry_known(whole: bool, submitted: usize, nominated: usize, passed: bool) -> bool {
    whole && submitted == nominated && !passed
}

/// Whether the sweeps that went on behind a passed entry start over: none behind it is due by `now`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (next is None || next->0 > now)))]
pub(crate) fn starts_over(next: Option<i64>, now: i64) -> bool {
    match next { Some(at) => at > now, None => true }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> last == Some(head)))]
pub(crate) fn definition_changed(last: Option<u64>, head: u64) -> bool {
    match last { Some(at) => at_head(at, head), None => false }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    requested is None ==> out == head,
    requested matches Some(version) ==> out == version,
))]
pub(crate) fn table_check_version(requested: Option<u64>, head: u64) -> u64 {
    match requested { Some(version) => version, None => head }
}
