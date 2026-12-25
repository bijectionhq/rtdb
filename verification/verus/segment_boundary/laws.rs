use crate::boundary::{AdvanceError, BatchClock, BatchOrder, stage};
use crate::coord::{DatabaseId, Lsn, Version, WriterEpoch};
use crate::cut::{classify, opens, BoundaryError, CutReplay, FrameSegment, Misplaced, SegmentOpening};
use crate::diagnostics::Diagnostics;
use crate::outcome::{Fate, Outcome, Recourse, Standing, cause_of, fate_of};
use crate::position::{TransactionKey, TxId, rises};
use crate::refresh::{AfterFailure, Refresh};
use crate::ends::{FreshEnd, SettledEnd};
use crate::replay::Replayed;
use crate::replay_order::{Pass, following, page_limit, page_start, retained_retry};
use crate::sections::FlushCut;
use crate::timestamp::Timestamp;
use vstd::prelude::*;

verus! {

/// A group that `sealed_tail` admits at `first` writes each frame at the position the frame carries, in order, and passes no
/// position a `u64` cannot hold. With `first` one above the end of the log, these are `Stamps` and `Fits` in Bijection's
/// `AppendedFrames` for each frame of the group.
fn a_group_is_stamped(first: u64, at: &[u64]) -> (out: bool)
    ensures out == forall|i: int| 0 <= i < at@.len() ==> first + i == #[trigger] at@[i],
{
    let mut i: usize = 0;
    while i < at.len()
        invariant i <= at@.len(), forall|j: int| 0 <= j < i ==> first + j == #[trigger] at@[j],
        decreases at@.len() - i,
    {
        if !crate::stamped::carries(first, i as u64, at[i]) {
            assert(first + i != at@[i as int]);
            return false;
        }
        i += 1;
    }
    true
}

// The retained tail need not contain the source. It must still supply
// the first successor, all later links and the original oldest-first
// order. Projecting an unowned or unrelated step to None blocks the walk.
fn retained_rolls() {
    let active = Some((4u128, 3u128));
    let tail = [None, Some((2u128, 1u128)), Some((3u128, 2u128))];
    let ghost project = |e: Option<(u128, u128)>| e;
    let link = |e: &Option<(u128, u128)>| -> (r: Option<(u128, u128)>) ensures r == *e, { *e };
    let mut visited = Ghost(0nat);
    let all = #[verus_spec(with Ghost(project))]
        crate::selection::between(1, &active, tail.as_slice(), link, &mut visited);
    assert(crate::selection::path(1, active, tail@, project, 1)) by {
        assert forall |j: int| 1 <= j < tail@.len() implies
            #[trigger] crate::selection::connected(1, active, tail@, project, j) by {
            assert(j == 1 || j == 2);
        }
    }
    assert(all is Some);
    let path = all.unwrap();
    assert(path@ == tail@.subrange(1, 3));
    assert(visited@ == 3);
    assert(path@[0] == Some((2u128, 1u128)));
    assert(path@[1] == Some((3u128, 2u128)));
    let direct = #[verus_spec(with Ghost(project))]
        crate::selection::between(3, &active, tail.as_slice(), link, &mut visited);
    assert(crate::selection::path(3, active, tail@, project, 3));
    assert(direct is Some && visited@ == 1);
    let gap = [Some((2u128, 1u128))];
    let missing = #[verus_spec(with Ghost(project))]
        crate::selection::between(1, &active, gap.as_slice(), link, &mut visited);
    assert(!crate::selection::connected(1, active, gap@, project, 0));
    assert(missing is None);
    let foreign = [Some((2u128, 1u128)), None];
    let unowned = #[verus_spec(with Ghost(project))]
        crate::selection::between(1, &active, foreign.as_slice(), link, &mut visited);
    assert(!crate::selection::connected(1, active, foreign@, project, 1));
    assert(unowned is None);
}

// A segment's identity is independent of its base. The newest segment
// containing the cursor can supply the empty-page law directly. If a
// sealed segment is punctured, only its own successor can restart us.
fn selected_probe(
    active: &(u64, u64), tail: &[(u64, u64)], at: u64, target: u64,
    capacity: usize, head: u64, probe: bool,
)
    requires 0 < at <= target, 0 < capacity,
{
    let floor = if tail.is_empty() { active.0 } else { tail[0].0 };
    let ghost project = |segment: (u64, u64)| segment.0;
    let base = |segment: &(u64, u64)| -> (n: u64) ensures n == segment.0, { segment.0 };
    let located = #[verus_spec(with Ghost(project))]
        crate::selection::select(at, active, tail, base);
    let Some((held, end)) = located else {
        assert(at < floor);
        return;
    };
    assert(held.0 <= at);
    assert((end is Some) <==> (at < active.0));
    if let Some(last) = end {
        let next = following(last);
        assert(next is Some);
        let successor = next.unwrap();
        assert(at < successor);
        let retry = retained_retry(Pass::Target(target), at - 1, target, successor, None);
        assert((retry == Some(target)) <==> last <= target);
    }
    let size = page_limit(at, target, capacity);
    assert(0 < size <= capacity);
    assert(at + size <= target + 1);
    if floor == 0 || floor > at || head < floor - 1 { return; }
    let from = if at < held.0 { held.0 } else { at };
    if size == 0 || head < from {
        let answer = page_start(floor, head, at, probe, end.is_none(), true);
        assert((answer is ProbeEnd) <==> (probe && active.0 <= at));
        assert((answer is Gap) <==> (!probe || at < active.0));
    }
}

// An empty intermediate roll preserves the first position of its
// successor. Segment identities and successor cuts still differ.
fn repeated_segment_bases() {
    let active = (12u64, 5u64);
    let tail = [(2u64, 1u64), (5, 2), (5, 3), (9, 4)];
    let ghost project = |segment: (u64, u64)| segment.0;
    let base = |segment: &(u64, u64)| -> (n: u64) ensures n == segment.0, { segment.0 };
    let located = #[verus_spec(with Ghost(project))]
        crate::selection::select(5, &active, tail.as_slice(), base);
    assert(tail@[2].0 <= 5);
    assert(located is Some);
    let (held, end) = located.unwrap();
    assert(end is Some);
    assert(held.1 == 3 && end == Some(8u64));
}

// The same physical lookup feeds page reads, seated replay and the
// checkpoint fence. No adjacency or uniqueness of segment bases is
// assumed. A gap before all retained segments gives no seated placement.
fn selected_boundary(
    active: &(u64, bool), tail: &[(u64, bool)], at: Lsn, end: Lsn,
    writer: BatchClock, position: Version, root: Option<Version>, before: bool,
) {
    let ghost project = |segment: (u64, bool)| segment.0;
    let base = |segment: &(u64, bool)| -> (n: u64) ensures n == segment.0, { segment.0 };
    let located = #[verus_spec(with Ghost(project))]
        crate::selection::select(at.0, active, tail, base);
    let Some((segment, last)) = located else {
        assert(at.0 < active.0);
        assert(forall|i: int| 0 <= i < tail@.len() ==> at.0 < #[trigger] tail@[i].0);
        return;
    };
    assert(last matches Some(k) ==> at.0 <= k);
    let selected = crate::cut::segment_start(Lsn(segment.0), segment.1);
    let placed = selected.locate(at);
    assert(!(placed is Unknown));
    let cut = writer.select().section(end);
    let read = placed.replay(&cut, at, position, root, before);
    let issued = selected.boundary(end, end, writer.select());
    assert((read is Ok) == (at.0 == segment.0 && issued == Ok(cut)));
    assert((read is Ok) == (segment.1 && at.0 == segment.0 && end.0 + 1 == at.0));
    if read.is_ok() {
        let needed = placed.required(at, false);
        assert(needed == if at.0 == 1 { None } else { Some(end) });
        let named = opens(end, Some(cut));
        assert(named);
    }
}

// A checkpoint opens at 5, is rolled empty, then the successor writes
// at 5. Selecting by base alone would replay that frame as a cold start.
fn empty_roll_changes_placement(writer: BatchClock, position: Version) {
    let active = (8u64, true);
    let tail = [(5u64, false), (5u64, true)];
    let ghost project = |segment: (u64, bool)| segment.0;
    let base = |segment: &(u64, bool)| -> (n: u64) ensures n == segment.0, { segment.0 };
    let located = #[verus_spec(with Ghost(project))]
        crate::selection::select(5, &active, tail.as_slice(), base);
    assert(tail@[1].0 <= 5);
    let (selected, _) = located.unwrap();
    assert(*selected == (5u64, true));
    let continuing = crate::cut::segment_start(Lsn(selected.0), selected.1);
    let earlier = crate::cut::segment_start(Lsn(tail[0].0), tail[0].1);
    let cut = continuing.boundary(Lsn(4), Lsn(4), writer.select()).ok().unwrap();
    let accepted = continuing.locate(Lsn(5)).replay(&cut, Lsn(5), position, Some(position), false);
    let refused = earlier.locate(Lsn(5)).replay(&cut, Lsn(5), position, Some(position), false);
    assert(accepted == Ok(CutReplay::Covered));
    assert(refused == Err(Misplaced::NotFirst));
}

// The writer and replay agree on the physical predecessor independently
// of the logical offset, installed root, and boundary payload.
pub fn opening_at_prefix(
    applied: Lsn, base: Lsn, through_tx: Option<Version>,
    position: Version, root: Option<Version>, before: bool,
) {
    let start = crate::cut::segment_start(base, true);
    let empty = matches!(start.opening(applied), Some(SegmentOpening::Boundary(_)));
    let first = start.locate(base);
    let cut = FlushCut::Boundary { end: applied, through_tx };
    let opened = first.replay(&cut, base, position, root, before);
    assert(empty == (opened is Ok));
    assert(empty == (applied.0 + 1 == base.0));
    assert(empty ==> 0 < base.0 && applied.0 < u64::MAX);
}

/// A writer refuses the first record of a segment exactly if replay would. A record anywhere else, and a fork's genesis,
/// passes, so this rule closes no database that still can write.
pub fn admitted_opening(base: Lsn, continues: bool, at: Lsn, fork: bool, cut: Option<FlushCut>) {
    let start = crate::cut::segment_start(base, continues);
    let admitted = start.admits(at, fork, cut);
    match start.locate(at).required(at, fork) {
        Some(end) => {
            let read = opens(end, cut);
            assert(admitted == read);
        },
        None => { assert(admitted); },
    }
    assert(fork || at.0 != base.0 || !continues ==> admitted);
    assert(!fork && at.0 == base.0 && continues && at.0 > 1 && cut is None ==> !admitted);
}

// The writer may emit a boundary precisely when its observed prefix,
// current segment and promised end agree. The seated reader must then
// parse this actual section and recover its local frozen key if compatible.
pub fn emitted_boundary(
    applied: Lsn, base: Lsn, continues: bool, promised: Lsn, writer: BatchClock, reader: BatchClock,
    position: Version, root: Option<Version>, before: bool,
) {
    let start = crate::cut::segment_start(base, continues);
    let ghost adjacent = applied.0 + 1 == base.0;
    let opening = start.opening(applied);
    assert((opening matches Some(SegmentOpening::Boundary(_))) == (adjacent && continues));
    assert((opening == Some(SegmentOpening::Beacon)) == (adjacent && !continues));
    let selected = writer.select();
    let result = start.boundary(applied, promised, selected);
    assert((result is Ok) == (adjacent && continues && promised == applied));
    assert((result == Err(BoundaryError::Exhausted)) == (applied == promised && applied.0 == u64::MAX));
    let first = start.locate(base);
    let trial = FlushCut::Boundary { end: promised, through_tx: None };
    let placement = first.replay(&trial, base, position, root, before);
    assert((result is Ok) == (promised == applied && placement is Ok));
    if let Ok(cut) = result {
        let required = first.required(base, false);
        assert(required == if base.0 == 1 { None } else { Some(promised) });
        let named = opens(promised, Some(cut));
        assert(named);
        let action = first.replay(&cut, base, position, root, before);
        let decision = classify(&cut, position, root, before);
        assert(action == Ok(decision));
        let through = cut.through_tx();
        let local = reader.select();
        let recovered = local.replay(through);
        assert((recovered == Some(selected.frozen())) == (local.frozen() == selected.frozen()));
        assert(recovered is Some ==> recovered == Some(local.frozen()));
        assert(through == None && !(root matches Some(k) && position.0 <= k.0) ==> action == Ok(CutReplay::Pending));
        let repeated = start.boundary(base, promised, writer.select());
        assert(repeated == Err(BoundaryError::Misplaced));
    }
}

pub fn admission(serving: bool, recovering: bool) {
    let current = Refresh::Current.start(serving, recovering);
    let read = Refresh::Read.start(serving, recovering);
    let write = Refresh::Write.start(serving, recovering);
    assert((current == None) == recovering);
    assert(!recovering ==> current == Some(Refresh::Current));
    assert(read == Some(Refresh::Read));
    assert(write == if serving { Some(Refresh::Write) } else { read });
}

// Inspect the whole refresh decision with the original request, error
// and seat. A possible expiry requires that the exact boundary the
// writer could append there would itself pass the reader's cut check.
pub fn failed_refresh<E, S: Copy>(
    request: Refresh, serving: bool, recovering: bool, error: E, fenced: bool,
    applied: Option<u64>, active: Option<(u64, S)>, continues: bool, position: Version,
) {
    let Some(purpose) = request.start(serving, recovering) else {
        assert(request is Current && recovering);
        return;
    };
    let observed = match active {
        Some((base, seat)) => Some((crate::cut::segment_start(Lsn(base), continues), seat)),
        None => None,
    };
    let result = purpose.failed(error, fenced, applied, observed);
    assert((result is Stop) == (!fenced || applied is None));
    if !fenced || applied.is_none() {
        assert(result == AfterFailure::Stop(error));
        return;
    }
    let end = Lsn(applied.unwrap());
    let probe = match active {
        Some((base, seat)) => {
            let start = crate::cut::segment_start(Lsn(base), continues);
            if continues {
                let first = start.locate(Lsn(base));
                let cut = FlushCut::Boundary { end, through_tx: None };
                let trial = first.replay(&cut, Lsn(base), position, None, false);
                if trial.is_ok() { Some(seat) } else { None }
            } else if matches!(start.opening(end), Some(SegmentOpening::Beacon)) {
                Some(seat)
            } else { None }
        }
        None => None,
    };
    assert(result == match request {
        Refresh::Current => AfterFailure::Withdraw(Err(error)),
        Refresh::Write if serving && probe is Some => AfterFailure::Probe(probe->Some_0),
        _ => AfterFailure::Withdraw(Ok(())),
    });
    assert((result is Probe) == (
        request is Write && serving && (active matches Some((base, _)) && end.0 + 1 == base)
    ));
}

// E carries all fields of the refusal other than the actual production
// diagnostics. Code identity is supplied by the transaction API.
fn selected_status<T, E>(
    input: Result<T, (E, Diagnostics)>, missing: bool,
) -> (out: Result<Option<T>, (E, Diagnostics)>)
    ensures out == match input {
        Ok(answer) => Ok(Some(answer)),
        Err((cause, diagnostics)) => if missing && !diagnostics.prior_use_unknown {
            Ok(None)
        } else {
            Err((cause, diagnostics))
        },
    },
{
    let classify = |error: &(E, Diagnostics)| -> (flags: (bool, bool))
        ensures flags == (missing, error.1.prior_use_unknown),
    {
        (missing, error.1.prior_use_unknown())
    };
    crate::status::optional(input, classify)
}

// For *any* refusal code, even UnknownTransaction itself, a current
// refresh failure cannot release an empty lookup. The marker changes
// neither the cause, the retry delay nor the original Busy code.
pub fn failed_lookup<T, E, S>(
    serving: bool, recovering: bool, error: E, diagnostics: Diagnostics, missing: bool,
    fenced: bool, applied: Option<u64>, active: Option<(crate::cut::SegmentStart, S)>,
) {
    let refusal = (error, diagnostics);
    let refreshed = match Refresh::Current.start(serving, recovering) {
        None => Err(refusal),
        Some(current) => match current.failed(refusal, fenced, applied, active) {
            AfterFailure::Stop(e) => Err(e),
            AfterFailure::Withdraw(result) => result,
            AfterFailure::Probe(_) => Ok(()),
        },
    };
    assert(refreshed == Err(refusal));
    if let Err((cause, mut marked)) = refreshed {
        marked.mark_prior_use_unknown();
        let answer = selected_status::<T, E>(Err((cause, marked)), missing);
        assert(answer matches Err((held, d)) && held == error && d.prior_use_unknown
            && d.retry_after == diagnostics.retry_after && d.busy_code == diagnostics.busy_code);
    }
}

// The saved state is consumed only when the writer future returns.
// A cancelled or dropped future leaves the armed state in place.
pub fn send_reply<T, E>(before: Standing, reply: Result<T, E>, read: Fate) {
    let mut live = before;
    let saved = live.mark_uncertain();
    assert(live == Standing::InDoubt);
    let classify = |_e: &E| -> (fate: Fate) ensures fate == read { read };
    let answer = Outcome::of(reply, classify);
    let after = saved.after(&answer);
    assert((after is InDoubt) == (before is InDoubt || (reply is Err && read is Unknown)));
    assert(match reply {
        Ok(item) => answer == Outcome::<T, E>::Decided(item),
        Err(e) => fate_of(answer) == Some(read) && cause_of(answer) == Some(e),
    });
}

// Prefix of a single unresolved call. A key-only status hit can occur
// between any two attempts. A later miss cannot erase that observation.
#[derive(Clone, Copy)]
enum Observation {
    BeforePoll,
    Missing,
    Occupied,
    Dropped,
    Returned(bool),
}

spec fn safe(item: Observation) -> bool {
    item is BeforePoll || item is Missing || item == Observation::Returned(false)
}

fn pending_history(events: &[Observation]) -> (state: Standing)
    ensures
        (state is Clean) == (forall |i: int| 0 <= i < events@.len() ==> safe(#[trigger] events@[i])),
{
    let mut live = Standing::Clean;
    let mut n = 0;
    while n < events.len()
        invariant
            n <= events@.len(),
            (live is Clean) == (forall |i: int| 0 <= i < n ==> safe(#[trigger] events@[i])),
        decreases events@.len() - n,
    {
        let current = events[n];
        let ghost prior = live;
        match current {
            Observation::BeforePoll | Observation::Missing => {}
            Observation::Occupied | Observation::Dropped => {
                live.mark_uncertain();
            }
            Observation::Returned(pending) => {
                let saved = live.mark_uncertain();
                let fate = if pending { Fate::Unknown { recourse: Recourse::SameKey } } else { Fate::Transient };
                let answer = Outcome::<(), bool>::undecided(fate, pending);
                live = saved.after(&answer);
                assert((live is InDoubt) == (saved is InDoubt || pending));
            }
        }
        assert((live is Clean) == (prior is Clean && safe(current)));
        assert((forall |i: int| 0 <= i < n + 1 ==> safe(#[trigger] events@[i])) == (prior is Clean && safe(current)));
        n += 1;
    }
    live
}

fn pending_settlement<E>(events: &[Observation], error: E, original: Diagnostics) {
    let state = pending_history(events);
    let mark = |item: (E, Diagnostics)| -> (out: (E, Diagnostics))
        ensures out.0 == item.0 && out.1.prior_use_unknown
            && out.1.retry_after == item.1.retry_after && out.1.busy_code == item.1.busy_code,
    {
        let (cause, mut d) = item;
        d.mark_prior_use_unknown();
        (cause, d)
    };
    let (cause, settled) = state.settle((error, original), mark);
    let uncertain = settled.prior_use_unknown();
    assert(cause == error && settled.retry_after == original.retry_after && settled.busy_code == original.busy_code);
    assert(uncertain == (original.prior_use_unknown ||
        exists |i: int| 0 <= i < events@.len() && !safe(#[trigger] events@[i])));
}

// The live clock can contain an already absorbed head. A receipt-only
// transaction above it must still be frozen, even with no visible rows.
pub fn exact_boundary(clock: BatchClock, end: Lsn, recorded: Option<Version>) {
    let flushed = clock.flushed();
    let latest = clock.latest();
    let cut = clock.select();
    proof {
        match latest {
            None => assert(cut.frozen() == None),
            Some(key) => {
                if flushed == None || (flushed is Some && flushed->Some_0.tx_id.0 < key.tx_id.0) {
                    assert(key.tx_id.0 >= 0);
                    assert(cut.frozen() == Some(key));
                } else {
                    assert(cut.frozen() == None);
                }
            },
        }
    }
    let section = cut.section(end);
    let written = section.through_tx();
    assert(section == (FlushCut::Boundary { end, through_tx: written }));
    let recovered = cut.replay(recorded);
    assert((recovered is Some) == (recorded == written));
    assert(recovered matches Some(Some(key)) ==> latest == Some(key));
    assert(recovered matches Some(Some(key)) ==> key.tx_id.0 >= 0);
    assert(recovered matches Some(Some(key)) ==> recorded == Some(Version(key.tx_id.0 as u64)));
    assert(recovered == Some(None) <==> (recorded == None && written == None));
}

// Independently opened clocks can differ in their absorbed prefix and in
// local times. A matching version always recovers the reader's exact key.
pub fn transfer(writer: BatchClock, reader: BatchClock, end: Lsn) {
    let a = writer.select();
    let b = reader.select();
    let version = a.section(end).through_tx();
    let recovered = b.replay(version);
    assert((recovered == Some(a.frozen())) == (a.frozen() == b.frozen()));
    assert(recovered is Some ==> recovered == Some(b.frozen()));
    assert(a.frozen() matches Some(w) ==> (b.frozen() matches Some(r) ==>
        ((recovered is Some) == (w.tx_id == r.tx_id))));
}

// The signed id and the version line are partial inverses. This also
// characterizes equality between a pending write and a receipt's key.
pub fn transaction_key(version: Version, time: Timestamp, pending: TransactionKey) {
    let id = version.tx_id();
    let key = version.transaction_key(time);
    let back = pending.version();
    assert((id is Some) == (version.0 <= i64::MAX));
    assert((key is Some) == (id is Some));
    assert((back is Some) == (pending.tx_id.0 >= 0));
    assert((key == Some(pending)) == (back == Some(version) && pending.system_time == time));
    if let Some(k) = key {
        assert(id == Some(k.tx_id));
        let address = k.version();
        assert(address == Some(version));
        assert(k.system_time == time);
    }
    if let Some(v) = back {
        let restored = v.transaction_key(pending.system_time);
        assert(restored == Some(pending));
    }
}

// Installation and a single tail decision use the same signed range.
// The selected logical end replays to the exact tail key. At a second
// installation this key is already absorbed, even at equal timestamps.
pub fn installed_tail(frontier: Version, at: Timestamp, next: Version, time: Timestamp, end: Lsn) {
    let opened = frontier.transaction_key(at);
    let tail = next.transaction_key(time);
    assert((opened is Some && tail is Some) == (frontier.0 <= i64::MAX && next.0 <= i64::MAX));
    let (Some(first), Some(key)) = (opened, tail) else { return };
    let clock = crate::boundary::opened(Some(first));
    let empty = clock.select().replay(None);
    assert(empty == Some(None));
    let staged = stage(Some(first), key);
    assert((staged is Some) == (frontier.0 < next.0 && at.0 <= time.0));
    let Some(order) = staged else { return };
    let (applied, position) = clock.advance(order).ok().unwrap();
    assert(position == next);
    let written = applied.select().section(end).through_tx();
    assert(written == Some(next));
    let read = applied.select().replay(written);
    assert(read == Some(Some(key)));
    let rebuilt = written.unwrap().transaction_key(time);
    let reopened = crate::boundary::opened(rebuilt);
    let latest = reopened.latest();
    let absorbed = reopened.select().replay(None);
    assert(latest == Some(key));
    assert(absorbed == Some(None));
}

// The complete predecessor must still agree after staging. An initial
// negative position has no log version even when the predecessor is empty.
pub fn staged(clock: BatchClock, predecessor: Option<TransactionKey>, key: TransactionKey) {
    let ordered = key.advances(predecessor);
    let actual = clock.latest();
    let prior = clock.flushed();
    let pending = stage(predecessor, key);
    assert((pending is Some) == ordered);
    if let Some(order) = pending {
        let next = clock.advance(order);
        assert((next == Err(AdvanceError::StalePredecessor)) == (actual != predecessor));
        assert((next == Err(AdvanceError::BeforeLog)) == (actual == predecessor && key.tx_id.0 < 0));
        assert((next is Ok) == (actual == predecessor && key.tx_id.0 >= 0));
        if let Ok((after, at)) = next {
            let committed = after.latest();
            let flushed = after.flushed();
            assert(flushed == prior);
            assert(committed == Some(key) && at.0 == key.tx_id.0);
            assert(actual matches Some(p) ==>
                p.tx_id.0 < key.tx_id.0 && p.system_time.0 <= key.system_time.0);
        }
    }
}

pub(crate) open spec fn applied(orders: Seq<BatchOrder>, count: int) -> Seq<TransactionKey> {
    Seq::new(count as nat, |i: int| orders[i].pair().1)
}

/// The batches that `BatchClock::group` applies continue the line whose last batch the clock completed. So the times of the
/// whole log do not fall from one version to the next, whatever its length.
pub(crate) proof fn a_group_continues_the_line(line: Seq<TransactionKey>, clock: BatchClock, orders: Seq<BatchOrder>, count: int)
    requires
        rises(line),
        clock.accepted(orders, count),
        clock.marks().1 == (if line.len() == 0 { None } else { Some(line.last()) }),
    ensures rises(line + applied(orders, count)),
    decreases count,
{
    if count == 0 {
        assert(line + applied(orders, 0) =~= line);
    } else {
        a_group_continues_the_line(line, clock, orders, count - 1);
        let before = line + applied(orders, count - 1);
        let key = orders[count - 1].pair().1;
        let after = line + applied(orders, count);
        assert(after =~= before.push(key));
        assert(clock.refusal(orders, count - 1) == None::<AdvanceError>);
        assert forall|i: int, j: int| 0 <= i < j < after.len() implies
            (#[trigger] after[i]).tx_id.0 < (#[trigger] after[j]).tx_id.0
                && after[i].system_time.0 <= after[j].system_time.0
        by {
            let end = before.len() - 1;
            assert(after[i] == before[i]);
            if j < before.len() {
                assert(after[j] == before[j]);
            } else {
                assert(clock.head_at(orders, count - 1) == Some(before[end])) by {
                    if count == 1 {
                        assert(before =~= line);
                    }
                }
                if i < end {
                    assert(before[i].tx_id.0 < before[end].tx_id.0);
                }
            }
        }
    }
}

pub fn version_not_time(position: i64, written_time: Timestamp, local_time: Timestamp, end: Lsn)
    requires position >= 0,
{
    let written_key = TransactionKey { tx_id: TxId(position), system_time: written_time };
    let local_key = TransactionKey { tx_id: TxId(position), system_time: local_time };
    let start = crate::boundary::opened(None);
    let (writer, at) = start.advance(stage(None, written_key).unwrap()).ok().unwrap();
    let (reader, here) = start.advance(stage(None, local_key).unwrap()).ok().unwrap();
    assert(at == here && at.0 == position);
    let version = writer.select().section(end).through_tx();
    let recovered = reader.select().replay(version);
    assert(version == Some(at));
    assert(recovered == Some(Some(local_key)));
    assert((recovered == Some(Some(written_key))) == (local_time == written_time));
}

// A successful chain has room for every staged transaction. The bound
// charges actual version positions, including writes with zero rows.
proof fn room(start: BatchClock, first: TransactionKey, orders: Seq<BatchOrder>, n: int)
    requires start.marks().1 == Some(first), start.accepted(orders, n),
    ensures start.head_at(orders, n) matches Some(last) &&
        first.tx_id.0 + n <= last.tx_id.0 && first.system_time.0 <= last.system_time.0 &&
        (forall|i: int| 0 <= i < n ==>
            first.tx_id.0 + i + 1 <= #[trigger] orders[i].pair().1.tx_id.0 <= last.tx_id.0 - (n - i - 1)),
    decreases n,
{
    if n > 0 {
        assert(start.refusal(orders, n - 1) == None);
        room(start, first, orders, n - 1);
        let last = orders[n - 1].pair().1;
        assert forall|i: int| 0 <= i < n implies
            first.tx_id.0 + i + 1 <= #[trigger] orders[i].pair().1.tx_id.0 <= last.tx_id.0 - (n - i - 1)
        by {
            if i < n - 1 {
                let prior = start.head_at(orders, n - 1)->Some_0;
                assert(orders[i].pair().1.tx_id.0 <= prior.tx_id.0 - (n - i - 2));
            }
        }
    }
}

// The interval bound is attainable for every length, even when the time
// never advances. This is a bound on logical positions only. Allocation
// and table capacity are separate obligations.
pub fn tight_capacity(first: TransactionKey, n: usize, extra: TransactionKey)
    requires first.tx_id.0 >= 0, first.tx_id.0 + n <= i64::MAX,
{
    let start = crate::boundary::opened(Some(first));
    let mut group = Vec::<BatchOrder>::new();
    let mut last = first;
    let mut i = 0usize;
    while i < n
        invariant
            first.tx_id.0 >= 0,
            first.tx_id.0 + n <= i64::MAX,
            i <= n,
            group@.len() == i,
            start.marks() == (Some(first), Some(first)),
            start.accepted(group@, i as int),
            start.head_at(group@, i as int) == Some(last),
            last.tx_id.0 == first.tx_id.0 + i,
            last.system_time == first.system_time,
        decreases n - i,
    {
        let next = TransactionKey {
            tx_id: TxId(last.tx_id.0 + 1),
            system_time: first.system_time,
        };
        let order = stage(Some(last), next).unwrap();
        let ghost prior = group@;
        group.push(order);
        assert forall|j: int| 0 <= j <= i implies {
            &&& #[trigger] start.refusal(group@, j) == None
            &&& start.head_at(group@, j) matches Some(key) ==>
                key.tx_id.0 < group@[j].pair().1.tx_id.0 &&
                key.system_time.0 <= group@[j].pair().1.system_time.0
        } by {
            assert(start.head_at(group@, j) == start.head_at(prior, j));
            if j < i { assert(start.refusal(prior, j) == None); }
        }
        last = next;
        i += 1;
    }
    let read = |o: &BatchOrder| -> (v: BatchOrder) ensures v == *o, { *o };
    let result = start.group(group.as_slice(), read);
    proof { assert(crate::boundary::projection(group@, read, group@)); }
    if let Err(error) = result {
        proof {
            let j = choose |j: int| 0 <= j < group@.len() && start.accepted(group@, j)
                && #[trigger] start.refusal(group@, j) == Some(error);
            assert(start.refusal(group@, j) == None);
        }
        assert(false);
        return;
    }
    let (after, positions) = result.ok().unwrap();
    let latest = after.latest().unwrap();
    assert(latest == last);
    assert(latest.tx_id.0 == first.tx_id.0 + n && latest.system_time == first.system_time);
    proof { room(start, first, group@, n as int); }
    assert forall|j: int| 0 <= j < n implies #[trigger] positions@[j] == first.tx_id.0 + j + 1 by {
        assert(positions@[j] == group@[j].pair().1.tx_id.0);
    }
    let extension = stage(Some(latest), extra);
    assert(first.tx_id.0 + n == i64::MAX ==> extension == None);
}

// Absorbing the earlier cut cannot move the first invalid link in a group.
proof fn rejected(
    start: BatchClock, other: BatchClock, orders: Seq<BatchOrder>, error: AdvanceError,
)
    requires
        start.marks().1 == other.marks().1,
        exists |i: int| 0 <= i < orders.len() && start.accepted(orders, i)
            && #[trigger] start.refusal(orders, i) == Some(error),
    ensures
        !other.accepted(orders, orders.len() as int),
        forall|j: int| 0 <= j < orders.len() && other.accepted(orders, j)
            && #[trigger] other.refusal(orders, j) != None ==> other.refusal(orders, j) == Some(error),
{
    let i = choose |i: int| 0 <= i < orders.len() && start.accepted(orders, i)
        && #[trigger] start.refusal(orders, i) == Some(error);
    assert(other.refusal(orders, i) == Some(error));
    assert forall|j: int| 0 <= j < orders.len() && other.accepted(orders, j)
        && #[trigger] other.refusal(orders, j) != None implies other.refusal(orders, j) == Some(error) by {
        if i < j { assert(other.refusal(orders, i) == None); }
        if j < i { assert(start.refusal(orders, j) == None); }
    }
}

// Absorption commutes with any group applied after a nonempty cut.
// An empty group leaves only the first cut. Every nonempty successful
// group supplies the same new selection before and after absorption.
pub fn pending_cut(flushed: Option<TransactionKey>, first: TransactionKey, writes: &[BatchOrder], end: Lsn)
    requires
        first.tx_id.0 >= 0,
        flushed matches Some(p) ==> p.tx_id.0 < first.tx_id.0 && p.system_time.0 <= first.system_time.0,
{
    let start = crate::boundary::opened(flushed);
    let sealed = start.advance(stage(flushed, first).unwrap()).ok().unwrap().0;
    let frozen = sealed.select();
    let first_version = frozen.section(end).through_tx();
    assert(first_version == Some(Version(first.tx_id.0 as u64)));
    let original = frozen.replay(first_version);
    assert(original == Some(Some(first)));
    let early = sealed.absorb(first).unwrap();
    let empty = early.select().replay(None);
    assert(empty == Some(None));
    let ghost orders = writes@;
    let read = |o: &BatchOrder| -> (v: BatchOrder) ensures v == *o, { *o };
    let before = sealed.group(writes, read);
    let after = early.group(writes, read);
    proof { assert(crate::boundary::projection(writes@, read, orders)); }
    match (before, after) {
        (Err(error), result) => {
            proof { rejected(sealed, early, orders, error); }
            assert(result == Err(error));
        }
        (Ok(_), Err(error)) => {
            proof { rejected(early, sealed, orders, error); }
            assert(false);
        }
        (Ok((pending, left)), Ok((resumed, right))) => {
            assert(left@ =~= right@);
            proof { room(sealed, first, orders, orders.len() as int); }
            let delayed = pending.absorb(first).unwrap();
            assert(delayed.marks() == resumed.marks());
            let repeated = delayed.absorb(first);
            assert(repeated == None);
            let written = pending.select().section(end).through_tx();
            let version = delayed.select().section(end).through_tx();
            let observed = resumed.select().replay(version);
            let stale = resumed.select().replay(first_version);
            assert(stale == None);
            assert(writes@.len() <= i64::MAX - first.tx_id.0);
            if writes.len() == 0 {
                assert(written == first_version && version == None && observed == Some(None));
            } else {
                let latest = resumed.latest().unwrap();
                assert(first.tx_id.0 + writes@.len() <= latest.tx_id.0);
                assert(first.system_time.0 <= latest.system_time.0);
                assert forall|i: int| 0 <= i < left@.len() implies
                    first.tx_id.0 + i + 1 <= #[trigger] left@[i] <= latest.tx_id.0 - (left@.len() - i - 1)
                by {
                    assert(left@[i] == orders[i].pair().1.tx_id.0);
                }
                assert(left@[left@.len() - 1] == latest.tx_id.0);
                assert((latest.tx_id.0 == first.tx_id.0 + left@.len()) ==
                    (forall|i: int| 0 <= i < left@.len() ==> #[trigger] left@[i] == first.tx_id.0 + i + 1));
                assert(written == version && version == Some(Version(latest.tx_id.0 as u64)));
                assert(observed == Some(Some(latest)));
                let final_clock = resumed.absorb(latest).unwrap();
                let done = final_clock.select().replay(None);
                assert(done == Some(None));
            }
        }
    }
}

// The sampled physical tip, seal and transaction version remain separate.
// Every emitted own cut is interior, preserves all bytes, and on pending
// replay returns the reader's own clock only at the sampled version.
pub fn emitted_own(
    base: Lsn, continues: bool, applied: Lsn, writer: TransactionKey,
    previous: Lsn, last: Lsn, commit: Lsn, bound: usize, seal: [u8; crate::sections::BATCH_SEAL_BYTES],
    frame: Version, root: Option<Version>, before: bool, reader: Option<TransactionKey>, pending: bool,
) {
    let Some(through) = writer.version() else {
        assert(writer.tx_id.0 < 0);
        return;
    };
    assert(through.0 == writer.tx_id.0);
    let segment = crate::cut::segment_start(base, continues);
    let sample = segment.own_tip(applied, through);
    assert((sample is Ok) == (base.0 <= applied.0 < u64::MAX));
    let Ok(tip) = sample else { return; };
    let section = tip.section(previous, last, commit, bound, seal);
    assert((section is Some) == (base.0 <= previous.0 + 1 && previous.0 < last.0 <= commit.0
        && last.0 <= previous.0 + bound && last == applied));
    let Some(cut) = section else { return; };
    assert(cut == (FlushCut::Own { through_tx: through, seal }));
    let at = Lsn(following(applied.0).unwrap());
    let place = segment.locate(at);
    assert(place == (FrameSegment::Interior { base }));
    let debt = place.required(at, false);
    assert(debt == None);
    let action = place.replay(&cut, at, frame, root, before);
    let expected = classify(&cut, frame, root, before);
    assert(action == Ok(expected));
    let valid = place.sealed(at, previous, last, commit, bound);
    assert(valid == Ok(()));
    let key = crate::cut::own(reader, cut.through_tx().unwrap(), pending);
    match reader {
        Some(local) if local.tx_id.0 == writer.tx_id.0 => {
            if pending { assert(key == Err(crate::cut::OwnError::Pending)); }
            else {
                assert(key == Ok(local));
                assert((key == Ok(writer)) == (local.system_time == writer.system_time));
            }
        }
        _ => { assert(key == Err(crate::cut::OwnError::WrongHead)); }
    }
}

// For a fresh own cut, changing a physical seal coordinate can never
// substitute an adjacent logical version for the committed end.
fn own_evidence(base: Lsn, at: Lsn, previous: Lsn, last: Lsn, commit: Lsn, other: Lsn, bound: usize) {
    let unknown = FrameSegment::Unknown;
    let place = FrameSegment::Interior { base };
    let original = unknown.sealed(at, previous, last, commit, bound);
    let seated = place.sealed(at, previous, last, commit, bound);
    let changed = unknown.sealed(at, previous, other, commit, bound);
    assert((original is Ok) == (last.0 + 1 == at.0 && previous.0 < last.0 <= commit.0
        && last.0 <= previous.0 + bound));
    assert((seated is Ok) == (original is Ok && base.0 <= previous.0 + 1));
    assert(original is Ok && changed is Ok ==> last == other);
    let empty = unknown.sealed(at, last, last, commit, bound);
    assert(empty is Err);
    let missing = unknown.sealed(at, previous, last, Lsn(0), bound);
    assert(missing is Err);
}

// A seated opening demands the exact physical predecessor before consulting
// the database frontier. An unseated read still requires adjacency.
pub fn continuation(
    end: Lsn, at: Lsn, cut: FlushCut, frame: Version, root: Option<Version>, before: bool,
) {
    let first = FrameSegment::First { boundary: Some(end) };
    let required = first.required(at, false);
    let birth = first.required(at, true);
    assert(birth == None);
    assert(required == if at.0 == 1 { None } else { Some(end) });
    let missing = opens(end, None);
    assert(!missing);
    let names = opens(end, Some(cut));
    let seated = first.replay(&cut, at, frame, root, before);
    let unknown = FrameSegment::Unknown.replay(&cut, at, frame, root, before);
    let interior = FrameSegment::Interior { base: Lsn(1) }.replay(&cut, at, frame, root, before);
    let initial = FrameSegment::First { boundary: None }.replay(&cut, at, frame, root, before);
    let decision = classify(&cut, frame, root, before);
    assert((names && (seated is Ok)) == (
        cut matches FlushCut::Boundary { end: named, .. } && named == end && at.0 == end.0 + 1
    ));
    assert(names && (seated is Ok) ==> seated == Ok(decision));
    match cut {
        FlushCut::Own { .. } => {
            assert(!names && seated == Err(Misplaced::OwnFirst) && initial == seated);
            assert(unknown == Ok(decision) && interior == unknown);
        }
        FlushCut::Boundary { end: named, .. } => {
            assert((unknown is Ok) == (at.0 == named.0 + 1));
            assert(unknown == seated);
            assert(interior is Err && initial is Err);
            assert(named.0 == u64::MAX ==> seated == Err(Misplaced::Exhausted));
        }
    }
}

// Adjacent logical positions can have any physical offset. In particular,
// a root at the end of a sealed segment does not settle an empty boundary.
pub fn opening(flushed: Option<TransactionKey>, end: Lsn, root: Version, frame: Version, key: TransactionKey)
    requires
        frame.0 == root.0 + 1,
        key.tx_id.0 >= 0,
        flushed matches Some(p) ==> p.tx_id.0 < key.tx_id.0 && p.system_time.0 <= key.system_time.0,
{
    let start = crate::boundary::opened(flushed);
    let empty = start.select();
    let empty_section = empty.section(end);
    let owed = classify(&empty_section, frame, Some(root), true);
    assert(owed == CutReplay::Pending);
    let empty_key = empty.replay(empty_section.through_tx());
    assert(empty_key == Some(None));

    let applied = start.advance(stage(flushed, key).unwrap()).ok().unwrap().0;
    let selected = applied.select();
    let section = selected.section(end);
    let from_root = classify(&section, frame, Some(root), true);
    let already = classify(&section, frame, Some(frame), false);
    let fresh = classify(&section, frame, Some(root), false);
    let no_root = classify(&section, frame, None, true);
    assert(from_root == CutReplay::Opening);
    assert(already == CutReplay::Covered);
    assert(fresh == CutReplay::Pending && no_root == CutReplay::Pending);
    let replayed = selected.replay(section.through_tx());
    assert(replayed == Some(Some(key)));
}

// Writer succession. A successor recovering at the fresh head h, after a predecessor acknowledged through a and a
// settlement installed i, serves exactly when h loses neither end and the replayed prefix is its own and retains
// every position above a. It then loses no acknowledged or installed position, replays only retained positions, and
// resumes on the cursor of h alone. The uninterrupted writer, which acknowledged through h itself, serves under the
// same prefix whenever the successor does, so both begin at the same state on the same cut. The successor's fresh
// pipeline decides through the row cut of the head it captured at h's version. That capture succeeds only when the
// applied position is not newer than h, and a head's applied basis never lies below its row cut, so no durable decision
// lies beyond the head: the cursor resumes at h + 1, and when the seat's fresh segment continues there, the boundary
// cut it owes is placed at h and is the successor's first record.
pub(crate) fn succession(
    acknowledged: u64, installed: Option<SettledEnd>, database: DatabaseId, segment: u128, head: u64, writer_epoch: u64,
    fenced: u64, replayed: Replayed, own_replayed: Replayed, start: crate::cursor::Opening,
    current: u64, applied: crate::basis_head::AppliedBasis, recorded: Option<crate::scoped_head::RecordedCut>,
    base: Lsn, live: crate::live::Boundary,
)
    requires own_replayed == replayed, own_replayed.cut() <= start.at(), start.owner() == database,
{
    let row = applied.row_cut().0;
    let captured = applied.capture(Version(current), recorded);
    let resumed = crate::cursor::after(head, current, row);
    if captured.is_some() {
        assert(row <= current);
        assert(head < u64::MAX ==> (resumed matches Some((decided, next)) && decided == current && next == head + 1));
    }
    if head < u64::MAX && base.0 == head + 1 {
        let start = crate::cut::segment_start(base, true);
        let opening = start.opening(Lsn(head));
        assert(opening == Some(SegmentOpening::Boundary(Lsn(head))));
        let cut = start.boundary(Lsn(head), Lsn(head), live);
        assert(cut matches Ok(FlushCut::Boundary { end, .. }) && end == Lsn(head));
        if captured.is_some() {
            assert(resumed matches Some((_, next)) && next == base.0);
        }
    }
    // Both claims name the same fresh round. A head below the end the predecessor was sealed at forms none.
    let round = FreshEnd::answered(database, segment, WriterEpoch(writer_epoch), head);
    let (claim, own) = match (
        crate::cursor::claimed(WriterEpoch(writer_epoch), Some(round), fenced),
        crate::cursor::claimed(WriterEpoch(writer_epoch), Some(round), fenced),
    ) {
        (Some(claim), Some(own)) => (claim, own),
        _ => {
            assert(head < fenced);
            return;
        }
    };
    // The writer that opens a seat of this database answers for the claimed head itself, so it always keeps it.
    let Some(own) = own.opens(start) else { assert(false); return; };
    // The recovering writer replays through the kept head and installs its acknowledged end from the serving token
    // alone: every position the predecessor acknowledged or settled lies at or below the successor's acknowledged end,
    // which is exactly the fresh head, so a retry of any of them reads the successor's replayed state.
    match crate::cursor::kept(claim, acknowledged, installed) {
        Ok(kept) => {
            assert(acknowledged <= head);
            assert(installed matches Some(end) ==> end.at() <= head);
            let replay = kept.head();
            assert(replay == head);
            match kept.serving(replayed) {
                Some(serving) => {
                    let successor = serving.head();
                    // The state it serves is its image and every later position through that head.
                    let end = serving.replayed().head();
                    assert(end == successor && replayed.applied() == crate::visit::span(replayed.origin(), successor));
                    assert(replayed.origin() <= replayed.cut() <= successor);
                    assert(successor == head && acknowledged <= successor);
                    assert(installed matches Some(end) ==> end.at() <= successor);
                    assert(replayed.authority() <= writer_epoch && replayed.retained() <= acknowledged + 1);
                    // The uninterrupted writer serves under the same prefix and resumes on the same cursor.
                    let uninterrupted = own.serving(own_replayed);
                    assert(uninterrupted is Some);
                }
                // Refused for a replay of another database, one that ended elsewhere, a newer authority, or a trimmed position
                // just above the acknowledged end.
                None => assert(replayed.owner() != database || replayed.end() != head || replayed.authority() > writer_epoch
                    || acknowledged + 1 < replayed.retained()),
            }
        }
        Err(crate::cursor::NotKept::Foreign) => assert(installed matches Some(end) && end.owner() != claim.answer().owner()),
        Err(crate::cursor::NotKept::Lost(protected)) => assert(head < protected),
    }
}

// The successor's durable state only moves forward from the prefix it was captured at. Its pipeline starts at the prefix
// the serving token captures (`Serving::captures`, called by `successor_pipeline`), and every publication it installs
// afterwards, a reload included, keeps its durable state only when `durable::forward` admits the move; otherwise the
// publication refuses and the writer withdraws, serving nothing more (`Publication::install`, `follow_successors`).
// Folding a control frame and rebasing the representation keep the durable cut. So every durable position the serving
// successor reads at lies at or above the serving head. `installs` are the durable positions the publications reach.
pub(crate) fn durable_after_succession(serving: &crate::cursor::Serving, prefix_head: u64, installs: &Vec<u64>) -> (out: Option<u64>)
    ensures out matches Some(durable) ==> serving.ends().1 <= durable,
{
    if !serving.captures(prefix_head) {
        return None;
    }
    let mut durable = prefix_head;
    let mut i: usize = 0;
    while i < installs.len()
        invariant
            serving.ends().1 <= durable,
            i <= installs.len(),
        decreases installs.len() - i,
    {
        let next = installs[i];
        if !crate::durable::forward(durable, next) {
            return None;
        }
        durable = next;
        i += 1;
    }
    Some(durable)
}

// A retry after a lost acknowledgement, across writer succession. The predecessor's transaction at position `original`
// is durable in the log, so the successor's fresh head covers it (the Logkeeper fresh-head premise `original <= head`;
// for a position the predecessor acknowledged or settled the kept head gives it with no premise). The successor serves
// only through the serving token, formed when its replayed prefix reached exactly the kept head; its pipeline is
// captured at that prefix and its durable state only moves forward from there (`durable_after_succession`, over the
// prefix `captured` it was built from and the durable positions `installs` its publications reached). A retry lookup
// answers only from a read set at that durable state's own cut (`find_receipt_at` refuses `READ_SET_CUT` otherwise, and
// `needs_receipt_refresh` refreshes a read prepared under another generation or cut), so the read holds the original
// transaction. This is the readiness premise of Lean `Placement.original_turn` (`Turn.ready`: the read is at the
// predecessor cut and no recorded transaction lies above it), whose answer is then the original receipt identity.
pub fn retry_after_succession(
    claim: crate::cursor::Claim, acknowledged: u64, installed: Option<SettledEnd>, replayed: Replayed,
    original: u64, captured: u64, installs: &Vec<u64>,
) {
    let head = claim.head();
    match crate::cursor::kept(claim, acknowledged, installed) {
        Ok(kept) => match kept.serving(replayed) {
            Some(serving) => {
                let successor = serving.head();
                assert(replayed.end() == successor && successor == head);
                let settled = match installed {
                    Some(end) => original <= end.end(),
                    None => false,
                };
                if original <= acknowledged || settled {
                    assert(original <= successor);
                }
                // A retry lookup reads at the durable state's own cut.
                if let Some(read) = durable_after_succession(&serving, captured, installs) {
                    if original <= head {
                        assert(original <= read);
                    }
                }
            }
            None => assert(replayed.owner() != claim.answer().owner() || replayed.end() != head
                || replayed.authority() > claim.authority()
                || acknowledged + 1 < replayed.retained()),
        },
        Err(crate::cursor::NotKept::Foreign) => assert(installed matches Some(end) && end.owner() != claim.answer().owner()),
        Err(crate::cursor::NotKept::Lost(protected)) => assert(head < protected),
    }
}

// Recovery from a fresh checkpoint answers as if uninterrupted. The status inquiry decides its answer through
// `inquiry::answer`, which reads only the durable summary, the principal and the query once the serving writer is not
// deciding the queried key, and no writer decides a key at or below its durable cut (the recovering writer's fresh
// pipeline decides nothing). Lean `CheckpointReadback.selected_replay` gives the recovered summary as the fold of the log
// through the target, which the uninterrupted writer also holds (`CheckpointReadback.recovered_answers`), so the
// summaries are equal. Then for every principal and every query the recovered writer gives the uninterrupted answer,
// including whether that principal's receipt namespace holds the receipt at all and the write admission the receipt
// discloses: the receipt row holds that admission beside its body, so `read` returns it from the summary and no
// retained log entry, which reclamation may have removed, takes part in the answer.
pub fn recovered_inquiry<S, P, Q, A, F: FnOnce(&S, &P, Q) -> A, G: FnOnce() -> A>(
    recovered: &S, uninterrupted: &S, principal: &P, query: Q, again: Q,
    read: F, reread: F, pending: G, repending: G, meaning: Ghost<spec_fn(S, P, Q) -> A>,
)
    requires
        *recovered == *uninterrupted,
        query == again,
        call_requires(read, (recovered, principal, query)),
        call_requires(reread, (uninterrupted, principal, again)),
        forall|s: S, p: P, q: Q, a: A| #[trigger] call_ensures(read, (&s, &p, q), a) ==> a == meaning@(s, p, q),
        forall|s: S, p: P, q: Q, a: A| #[trigger] call_ensures(reread, (&s, &p, q), a) ==> a == meaning@(s, p, q),
{
    let after = crate::inquiry::answer(false, recovered, principal, query, read, pending);
    let before = crate::inquiry::answer(false, uninterrupted, principal, again, reread, repending);
    assert(after == before);
}
}
