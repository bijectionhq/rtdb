//! Lifecycle decisions shared by ordered local family members.
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A sparse, cumulative annotation needs only its most recent predecessor.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (match predecessor { Some(at) => if at < floor { at } else { floor }, None => floor }),
))]
// lean-link: family_member = RTDB.Read.FamilyIntake.evidenceBaseline
pub(super) fn evidence_baseline(floor: u64, predecessor: Option<u64>) -> u64 {
    match predecessor {
        Some(at) if at < floor => at,
        _ => floor,
    }
}

/// A filtered birth has no inherited receipts. History collection alone
/// cannot end a receipt, including one whose frame has been retired.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (0 < at && at <= head && (inherits || birth < at) && !expired),
))]
// lean-link: family_member = RTDB.Read.FamilyIntake.receiptEvidence
pub(super) fn receipt_evidence(inherits: bool, birth: u64, head: u64, at: u64, expired: bool) -> bool {
    0 < at && at <= head && (inherits || birth < at) && !expired
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Some) == (epoch < u64::MAX),
    out matches Some(next) ==> next as int == epoch as int + 1,
))]
pub(super) fn successor(epoch: u64) -> Option<u64> {
    if epoch == u64::MAX { None } else { Some(epoch + 1) }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum TerminalHold { Absent, AboveTier, OutOfRange, Until(i64) }

/// A positive sub-microsecond hold has an endpoint at the current stamp.
/// Only a zero duration omits the endpoint entirely.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Absent) == (nanos == 0),
    (out is AboveTier) == (nanos / 1000 > cap),
    (out is OutOfRange) == (nanos / 1000 <= cap && (
        nanos / 1000 > i64::MAX || now as int + (nanos as int) / 1000 > i64::MAX)),
    (out is Until) == (nanos > 0 && nanos / 1000 <= cap && nanos / 1000 <= i64::MAX
        && now as int + (nanos as int) / 1000 <= i64::MAX),
    out matches TerminalHold::Until(end) ==> end as int == now as int + (nanos as int) / 1000,
))]
pub(super) fn terminal_hold(now: i64, nanos: u128, cap: u64) -> TerminalHold {
    if nanos == 0 { return TerminalHold::Absent; }
    let micros = nanos / 1000;
    if micros > cap as u128 { return TerminalHold::AboveTier; }
    if micros > i64::MAX as u128 { return TerminalHold::OutOfRange; }
    let delta = micros as i64;
    if now > i64::MAX - delta { return TerminalHold::OutOfRange; }
    TerminalHold::Until(now + delta)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Some) == (last < i64::MAX),
    out matches Some(dropped) ==> dropped as int == last as int + 1,
))]
pub(super) fn drop_tick(last: i64) -> Option<i64> {
    if last == i64::MAX { None } else { Some(last + 1) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (match hold {
        None => dropped,
        Some(bound) => if bound > dropped { bound } else { dropped },
    }),
))]
// lean-link: family_member = RTDB.Read.FamilyIntake.retirementBase
pub(super) fn retirement_base(dropped: i64, hold: Option<i64>) -> i64 {
    match hold {
        Some(until) => if until > dropped { until } else { dropped },
        None => dropped,
    }
}

/// A retired member consumes the same birth slot as a live one. Unborn fences consume none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == ((retired as int) + (live as int) <= epoch),
))]
// lean-link: family_member = RTDB.Read.FamilyIntake.rosterFits
pub(super) fn roster_fits(retired: u64, live: u64, epoch: u64) -> bool {
    retired <= epoch && live <= epoch - retired
}

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: family_member = RTDB.Read.FamilyIntake.revisionStep
pub(super) open spec fn revision_step(prior: u64, epoch: u64, next: u64) -> bool {
    prior < epoch && (next as int) == (prior as int) + 1
}
}

/// Reopening a retired member advances its root revision exactly as retiring it did.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Some) == (prior < epoch),
    out matches Some(next) ==> revision_step(prior, epoch, next),
))]
pub(super) fn next_revision(prior: u64, epoch: u64) -> Option<u64> {
    if prior < epoch { Some(prior + 1) } else { None }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn the_last_birth_can_retire_without_wrapping_a_revision() {
    assert!(roster_fits(0, 0, 0));
    assert!(!roster_fits(1, 0, 0));
    assert!(roster_fits(u64::MAX - 1, 1, u64::MAX));
    assert!(!roster_fits(u64::MAX, 1, u64::MAX));
    assert_eq!(next_revision(u64::MAX - 1, u64::MAX), Some(u64::MAX));
    assert_eq!(next_revision(u64::MAX, u64::MAX), None);
    assert_eq!(next_revision(1, 1), None);
}

/// Retirement reserves the identity even when no descendant remains.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (!live && !retired),
))]
pub(super) fn fresh_member(live: bool, retired: bool) -> bool {
    !(live || retired)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (0 < born && born <= epoch && unique),
))]
// lean-link: family_member = RTDB.Read.FamilyIntake.birthSlot
pub(super) fn birth_slot(born: u64, epoch: u64, unique: bool) -> bool {
    born != 0 && born <= epoch && unique
}

/// A trimmed history may start after birth, but never before it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (born <= observed && observed <= epoch),
))]
// lean-link: family_member = RTDB.Read.FamilyIntake.observation
pub(super) fn observed_at(born: u64, observed: u64, epoch: u64) -> bool {
    observed >= born && observed <= epoch
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (distinct == encoded && !includes_self &&
        ((root && distinct == 0) || (!root && includes_root))),
))]
pub(super) fn ancestry_shape(
    distinct: usize, encoded: usize, includes_self: bool, root: bool, includes_root: bool,
) -> bool {
    if includes_self || distinct != encoded { return false; }
    if root { distinct == 0 } else { includes_root }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (same_root && ancestor < born && inherited),
))]
// lean-link: family_member = RTDB.Read.FamilyIntake.liveAncestor
pub(super) fn live_ancestor(same_root: bool, ancestor: u64, born: u64, inherited: bool) -> bool {
    ancestor < born && same_root && inherited
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum HeadEdit { Invalid, Keep, Append, Replace }

/// Repeated observations of one turn have a single intake position.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Invalid) == (head < previous || floor > head),
    (out is Keep) == (head == previous && floor <= head),
    (out is Append) == (previous < head && floor <= head && last != epoch),
    (out is Replace) == (previous < head && floor <= head && last == epoch),
))]
pub(super) fn head_edit(last: u64, previous: u64, epoch: u64, head: u64, floor: u64) -> HeadEdit {
    if head < previous || head < floor {
        HeadEdit::Invalid
    } else if head == previous {
        HeadEdit::Keep
    } else if last == epoch {
        HeadEdit::Replace
    } else {
        HeadEdit::Append
    }
}

/// Every snapshot edge must increase strictly in both coordinates.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (earlier < later && old_head < new_head),
))]
// lean-link: family_member = RTDB.Read.FamilyIntake.headEdge
pub(super) fn increasing_heads(earlier: u64, old_head: u64, later: u64, new_head: u64) -> bool {
    earlier < later && old_head < new_head
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (position < floor),
))]
// lean-link: family_member = RTDB.Read.FamilyIntake.expiredHead
pub(super) fn retired_head(position: u64, floor: u64) -> bool {
    position < floor
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (observed <= intake)))]
// lean-link: family_member = RTDB.Read.FamilyIntake.visibleTurn
pub(super) fn visible_turn(observed: u64, intake: u64) -> bool {
    intake >= observed
}

/// The partition point is the first later turn, possibly past the last entry.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Some) == (visible > 0),
    out matches Some(index) ==> index as int + 1 == visible && index < visible,
))]
pub(super) fn last_visible(visible: usize) -> Option<usize> {
    if visible == 0 { None } else { Some(visible - 1) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (visits > 0 && rows > 0 && bytes > 0 && limit > 0),
))]
// lean-link: family_member = RTDB.Read.FamilyIntake.funded
pub(super) fn scan_budget(visits: u32, rows: u32, bytes: usize, limit: u32) -> bool {
    visits != 0 && rows != 0 && bytes != 0 && limit != 0
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Resume { Invalid, Retired, Admit }

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: family_member = RTDB.Read.FamilyIntake.admitted
pub(super) open spec fn resume_allowed(
    same_request: bool, issued: u64, revision: u64, intake: u64, epoch: u64, member: u64, positioned: bool,
) -> bool {
    same_request && issued == revision && member <= intake && intake <= epoch && (!positioned || member > 0)
}
}

/// Check the request identity before revealing whether retirement changed the roster.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Retired) == (same_request && issued != revision),
    (out is Invalid) == (!same_request || (issued == revision && (
        intake > epoch || member > intake || (positioned && member == 0)))),
    (out is Admit) == resume_allowed(same_request, issued, revision, intake, epoch, member, positioned),
))]
pub(super) fn resume_scan(
    same_request: bool, issued: u64, revision: u64, intake: u64, epoch: u64, member: u64, positioned: bool,
) -> Resume {
    if !same_request {
        Resume::Invalid
    } else if issued != revision {
        Resume::Retired
    } else if intake > epoch || member > intake || (positioned && member == 0) {
        Resume::Invalid
    } else {
        Resume::Admit
    }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum ScanStep { Resume, CheckRoster(u32), Visit(u32) }

/// Visits count the member just read. An unfinished member owns the next position.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Resume) == (visits <= 1 || positioned),
    (out is CheckRoster) == (visits > 1 && !positioned && hits > 0),
    out matches ScanStep::CheckRoster(left) ==> 0 < left && left as int + 1 == visits,
    (out is Visit) == (visits > 1 && !positioned && hits == 0),
    out matches ScanStep::Visit(left) ==> 0 < left && left as int + 1 == visits,
))]
pub(super) fn after_visit(visits: u32, hits: usize, positioned: bool) -> ScanStep {
    if visits <= 1 || positioned {
        ScanStep::Resume
    } else if hits > 0 {
        ScanStep::CheckRoster(visits - 1)
    } else {
        ScanStep::Visit(visits - 1)
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn a_member_position_cannot_escape_its_request_revision_or_intake() {
    assert!(scan_budget(2, 3, 5, 1));
    assert!(!scan_budget(0, 3, 5, 1));
    assert!(!scan_budget(2, 0, 5, 1));
    assert!(!scan_budget(2, 3, 0, 1));
    assert!(!scan_budget(2, 3, 5, 0));
    assert!(matches!(resume_scan(false, 1, 2, 4, 5, 3, true), Resume::Invalid));
    assert!(matches!(resume_scan(true, 1, 2, 4, 5, 3, true), Resume::Retired));
    assert!(matches!(resume_scan(true, 2, 2, 4, 5, 0, true), Resume::Invalid));
    assert!(matches!(resume_scan(true, 2, 2, 4, 5, 5, false), Resume::Invalid));
    assert!(matches!(resume_scan(true, 2, 2, 4, 5, 4, true), Resume::Admit));
    assert!(matches!(after_visit(2, 0, true), ScanStep::Resume));
    assert!(matches!(after_visit(1, 0, false), ScanStep::Resume));
    assert!(matches!(after_visit(2, 0, false), ScanStep::Visit(1)));
    assert!(matches!(after_visit(1, 1, false), ScanStep::Resume));
    assert!(matches!(after_visit(2, 1, false), ScanStep::CheckRoster(1)));
    assert!(matches!(after_visit(u32::MAX, 1, false), ScanStep::CheckRoster(left) if left == u32::MAX - 1));
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum RestoreTarget {
    Invalid,
    Retired,
    Unchanged,
    Exhausted,
    Rewind(u64),
}

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: restore_order = RTDB.System.OrderedRestore.restoreTarget
pub open spec fn restore_target_spec(
    own: bool, cap: u64, head: u64, floor: u64, undone: bool, same_time: bool,
) -> bool {
    own && floor <= cap && cap <= head && !undone && same_time
}

// lean-link: restore_order = RTDB.System.OrderedRestore.restoreMarker
pub open spec fn restore_marker_spec(cap: u64, head: u64, marker: u64) -> bool {
    cap < head && head < u64::MAX && (marker as int) == (head as int) + 1
}
}

/// A retired cut cannot be restored even if the Store retained its frame.
/// A restore to the head needs no successor, including at the last position.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Retired) <==> (own && cap <= head && (cap < floor || undone)),
    (out is Invalid) <==> (!own || cap > head || (cap >= floor && !undone && !same_time)),
    (out is Unchanged) <==> (restore_target_spec(own, cap, head, floor, undone, same_time) && cap == head),
    (out is Exhausted) <==> (restore_target_spec(own, cap, head, floor, undone, same_time)
        && cap < head && head == u64::MAX),
    (out is Rewind) <==> (restore_target_spec(own, cap, head, floor, undone, same_time)
        && cap < head && head < u64::MAX),
    out matches RestoreTarget::Rewind(marker) ==> restore_marker_spec(cap, head, marker),
))]
pub fn restore_target(
    own: bool, cap: u64, head: u64, floor: u64, undone: bool, same_time: bool,
) -> RestoreTarget {
    if !own || cap > head {
        RestoreTarget::Invalid
    } else if cap < floor || undone {
        RestoreTarget::Retired
    } else if !same_time {
        RestoreTarget::Invalid
    } else if cap == head {
        RestoreTarget::Unchanged
    } else if head == u64::MAX {
        RestoreTarget::Exhausted
    } else {
        RestoreTarget::Rewind(head + 1)
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn restoring_at_the_last_position_never_wraps_or_revives_history() {
    use RestoreTarget::*;
    let plan = |cap, undone, same| restore_target(true, cap, u64::MAX, 5, undone, same);
    assert!(matches!(plan(4, false, false), Retired));
    assert!(matches!(plan(5, true, true), Retired));
    assert!(matches!(plan(5, false, false), Invalid));
    assert!(matches!(plan(5, false, true), Exhausted));
    assert!(matches!(plan(u64::MAX, false, true), Unchanged));
    assert!(matches!(restore_target(true, 5, u64::MAX - 1, 5, false, true), Rewind(u64::MAX)));
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(PartialEq, Eq, Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum ForkAccess {
    Open,
    HoldEnded,
    PastSeal,
}

/// The exact endpoint and an absent hold both refuse a new opening.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (match deadline { None => false, Some(bound) => now < bound }),
))]
// lean-link: family_member = RTDB.Read.FamilyIntake.terminalHeld
pub(super) fn terminal_held(deadline: Option<i64>, now: i64) -> bool {
    match deadline {
        Some(end) => now < end,
        None => false,
    }
}

/// A seal is a ceiling while its hold lasts. Expiry takes priority over history evidence.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Open) <==> (terminal is None || (held && cap <= terminal->0)),
    (out is HoldEnded) <==> (terminal is Some && !held),
))]
pub(super) fn fork_access(cap: u64, terminal: Option<u64>, held: bool) -> ForkAccess {
    if let Some(position) = terminal {
        if !held { return ForkAccess::HoldEnded; }
        if cap > position { return ForkAccess::PastSeal; }
    }
    ForkAccess::Open
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(PartialEq, Eq, Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Seal {
    HeadMoved,
    WrongParent,
    ChildSuspended,
    ChildAdvanced,
    OutstandingWork,
    Admit,
}

/// The closing head and every reserved source include the presence of the reading.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (database == other && position == through && time == reading),
))]
// lean-link: restore_order = RTDB.System.OrderedRestore.sameFamilyCut
pub(super) fn same_family_cut(
    database: u128, position: u64, time: Option<i64>, other: u128, through: u64, reading: Option<i64>,
) -> bool {
    if database != other || position != through { return false; }
    match (time, reading) {
        (Some(left), Some(right)) => left == right,
        (None, None) => true,
        (None, Some(_)) | (Some(_), None) => false,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn a_seal_binds_the_database_position_and_optional_reading() {
    let agrees = |id, at, stamp| same_family_cut(u128::MAX, 7, Some(i64::MIN), id, at, stamp);
    assert!(agrees(u128::MAX, 7, Some(i64::MIN)));
    assert!(!agrees(u64::MAX as u128, 7, Some(i64::MIN)));
    assert!(!agrees(u128::MAX, 6, Some(i64::MIN)));
    assert!(!agrees(u128::MAX, 7, None));
    assert!(!agrees(u128::MAX, 7, Some(i64::MAX)));
    assert!(same_family_cut(1, 0, None, 1, 0, None));
    assert!(!same_family_cut(1, 0, None, 1, 0, Some(i64::MIN)));
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is HeadMoved) <==> !same_head,
    (out is WrongParent) <==> (same_head && !(direct_child && published && whole)),
    (out is ChildSuspended) <==> (same_head && direct_child && published && whole && suspended),
    (out is ChildAdvanced) <==> (same_head && direct_child && published && whole && !suspended && !at_birth),
    (out is OutstandingWork) <==> (same_head && direct_child && published && whole && !suspended && at_birth
        && (keyed || (ordinary && !continues))),
    (out is Admit) <==> (same_head && direct_child && published && whole && !suspended && at_birth
        && !keyed && (continues || !ordinary)),
))]
#[allow(clippy::too_many_arguments)]
pub fn seal(
    same_head: bool, direct_child: bool, published: bool, whole: bool,
    suspended: bool, at_birth: bool, continues: bool, ordinary: bool, keyed: bool,
) -> Seal {
    if !same_head { Seal::HeadMoved }
    else if !direct_child || !published || !whole { Seal::WrongParent }
    else if suspended { Seal::ChildSuspended }
    else if !at_birth { Seal::ChildAdvanced }
    else if keyed || (ordinary && !continues) { Seal::OutstandingWork }
    else { Seal::Admit }
}

/// A replacement at an explicit cut can name one child. A split at the closing cut needs two.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (children > 0 && children <= 16 && (explicit_source || children >= 2)
        && closing > 0 && closing_timed && source > 0 && source_timed),
))]
// lean-link: restore_order = RTDB.System.OrderedRestore.splitShape
pub(super) fn split_shape(
    explicit_source: bool, children: usize, closing: u64, closing_timed: bool, source: u64, source_timed: bool,
) -> bool {
    let minimum = if explicit_source { 1 } else { 2 };
    minimum <= children && children <= 16 && closing != 0 && closing_timed && source != 0 && source_timed
}

/// Only a position from this database can be compared numerically with its head.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (inherited && (!own || source <= head)),
))]
// lean-link: restore_order = RTDB.System.OrderedRestore.splitLineage
pub(super) fn split_lineage(inherited: bool, own: bool, source: u64, head: u64) -> bool {
    inherited && !(own && source > head)
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn a_single_replacement_needs_an_explicit_stamped_source_in_the_lineage() {
    assert!(!split_shape(false, 1, 8, true, 8, true));
    assert!(split_shape(true, 1, 8, true, 5, true));
    assert!(split_shape(false, 16, 8, true, 8, true));
    assert!(!split_shape(true, 17, 8, true, 5, true));
    assert!(!split_shape(true, 0, 8, true, 5, true));
    assert!(!split_shape(true, 2, 8, false, 5, true));
    assert!(!split_shape(true, 2, 8, true, 5, false));
    assert!(!split_shape(true, 2, 8, true, 0, true));
    assert!(!split_shape(true, 2, 0, true, 5, true));
    assert!(!split_lineage(false, false, 5, 8));
    assert!(!split_lineage(true, true, 9, 8));
    assert!(split_lineage(true, true, 8, 8));
    assert!(split_lineage(true, false, 9, 8));
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(PartialEq, Eq, Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum SplitChild {
    NotReserved,
    WrongCut,
    WrongFilter,
    Admit,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(PartialEq, Eq, Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Settlement {
    Idle,
    Exhausted,
    At(i64),
}

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: restore_order = RTDB.System.OrderedRestore.splitChild
pub open spec fn split_child_spec(reserved: bool, at_source: bool, same_filter: bool) -> bool {
    reserved && at_source && same_filter
}

// lean-link: restore_order = RTDB.System.OrderedRestore.settlementTime
pub open spec fn settlement_time_spec(required: i64, previous: i64, at: i64) -> bool {
    previous < i64::MAX && (if required > previous { at == required } else { (at as int) == (previous as int) + 1 })
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is NotReserved) <==> !reserved,
    (out is WrongCut) <==> (reserved && !at_source),
    (out is WrongFilter) <==> (reserved && at_source && !same_filter),
    (out is Admit) <==> split_child_spec(reserved, at_source, same_filter),
))]
pub fn split_child(reserved: bool, at_source: bool, same_filter: bool) -> SplitChild {
    if !reserved { SplitChild::NotReserved }
    else if !at_source { SplitChild::WrongCut }
    else if !same_filter { SplitChild::WrongFilter }
    else { SplitChild::Admit }
}

/// Use the latest outstanding erase, even on a retry whose reply was redacted.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Idle) <==> (pending is None),
    (out is Exhausted) <==> (pending is Some && previous == Some(i64::MAX)),
    (out is At) <==> (pending is Some && previous != Some(i64::MAX)),
    out matches Settlement::At(at) ==> (
        (previous is None ==> pending == Some(at))
        && (previous is Some ==> settlement_time_spec(pending->0, previous->0, at))
    ),
))]
pub fn settlement_time(pending: Option<i64>, previous: Option<i64>) -> Settlement {
    let Some(required) = pending else { return Settlement::Idle };
    let Some(last) = previous else { return Settlement::At(required) };
    if last == i64::MAX { Settlement::Exhausted }
    else if required > last { Settlement::At(required) }
    else { Settlement::At(last + 1) }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn settlement_needs_a_tick_only_for_real_debt() {
    assert_eq!(settlement_time(None, Some(i64::MAX)), Settlement::Idle);
    assert_eq!(settlement_time(Some(10), Some(i64::MAX)), Settlement::Exhausted);
    assert_eq!(settlement_time(Some(10), Some(10)), Settlement::At(11));
    assert_eq!(settlement_time(Some(10), Some(11)), Settlement::At(12));
    assert_eq!(settlement_time(Some(10), Some(1)), Settlement::At(10));
    assert_eq!(settlement_time(Some(i64::MIN), None), Settlement::At(i64::MIN));
}
