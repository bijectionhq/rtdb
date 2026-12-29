use crate::production::{TimeRefusal, TimeReq, assign, after, step_past, earliest, predecessor, settled};
use crate::{coord::{Cut, TimedCut, Version}, event_revision, pipeline, sequencer::{self, Fault}, version_line};
use crate::time_window::{TimeWindow, WindowFit};
use crate::timestamp::Timestamp;
use crate::transact::{FrameOrder, GrantedTime, OrderFields, RecordOrder, Ungranted, granted_at};
use crate::position::TransactionKey;
use vstd::{prelude::*, std_specs::iter::IteratorSpec};

verus! {

pub fn no_assignment_uses_the_open_endpoint() {
    let automatic = assign(None, None, TimeReq::Observed(i64::MAX));
    let hinted = assign(None, None, TimeReq::Hint { hint: i64::MAX, observed: 0 });
    assert(automatic == Err(TimeRefusal::Exhausted));
    assert(hinted == Err(TimeRefusal::Exhausted));
}

// A single request distinguishes any two codes. Equal codes answer every
// observed and hinted request identically, even when both clocks have run out.
pub fn clock_quotient(a: Option<i64>, b: Option<i64>, lead: Option<u64>, req: TimeReq) {
    let x = earliest(a);
    let y = earliest(b);
    let left = assign(lead, a, req);
    let right = assign(lead, b, req);
    let probe_a = assign(None, a, TimeReq::Observed(i64::MIN));
    let probe_b = assign(None, b, TimeReq::Observed(i64::MIN));
    assert((probe_a == probe_b) == (x == y));
    assert(x == y ==> left == right);
}

// Every code occurs and a successful assignment carries enough information
// to recover exactly the predecessor recorded in the transaction frame.
pub fn predecessor_roundtrip(code: i64, old: Option<i64>, lead: Option<u64>, req: TimeReq) {
    let decoded = predecessor(code);
    let encoded = earliest(decoded);
    assert(encoded == code);
    let bound = earliest(old);
    let raw = predecessor(bound);
    let assigned = assign(lead, old, req);
    assert((raw == old) == (old != Some(i64::MAX)));
    assert(assigned is Ok ==> bound < i64::MAX && raw == old);
}

pub fn hints_clamp_before_stepping_past_the_predecessor() {
    let clamped = assign(Some(10), Some(90), TimeReq::Hint { hint: 300, observed: 100 });
    let stepped = assign(Some(10), Some(110), TimeReq::Hint { hint: 300, observed: 100 });
    assert(clamped == Ok(110));
    assert(stepped == Ok(111));
}

// LAW TIME-SYSTEM-STRICT. A read basis names a transaction by its system time, so a tie never advances.
pub fn a_tied_time_does_not_advance(previous: i64) {
    let tied = assign(None, Some(previous), TimeReq::Observed(previous));
    assert(tied != Ok(previous));
}

// LAW TIME-SYSTEM-FIRST.
pub fn first_uses_the_clock(candidate: i64) {
    let assigned = assign(None, None, TimeReq::Observed(candidate));
    assert(assigned == if candidate < i64::MAX { Ok(candidate) } else { Err(TimeRefusal::Exhausted) });
}

// LAW TIME-SYSTEM-CLOCK.
pub fn an_advancing_clock_is_used_unchanged(previous: i64, candidate: i64)
    requires previous < candidate < i64::MAX,
{
    let assigned = assign(None, Some(previous), TimeReq::Observed(candidate));
    assert(assigned == Ok(candidate));
}

// LAW TIME-SYSTEM-MONOTONIC.
pub fn every_automatic_assignment_advances(previous: i64, candidate: i64) {
    let assigned = assign(None, Some(previous), TimeReq::Observed(candidate));
    if let Ok(time) = assigned {
        assert(previous < time);
    }
}

// LAW TIME-SYSTEM-SETTLED. An answer as of `asked` from a head that settles it is final: no later commit, automatic or
// hinted, takes a time at or before `asked`.
pub fn a_settled_time_gains_no_commit(last: Option<i64>, asked: i64, lead: Option<u64>, req: TimeReq) {
    let held = settled(last, asked);
    let later = assign(lead, last, req);
    if let Ok(time) = later {
        assert(held ==> asked < time);
    }
}

// LAW TIME-SYSTEM-MINIMAL.
pub fn a_stalled_clock_advances_one_tick(previous: i64, candidate: i64)
    requires candidate <= previous, previous + 1 < i64::MAX,
{
    let assigned = assign(None, Some(previous), TimeReq::Observed(candidate));
    assert(assigned == Ok((previous + 1) as i64));
}

// LAW TIME-SYSTEM-EXHAUSTION.
pub fn the_maximum_cannot_be_advanced(candidate: i64) {
    let last = assign(None, Some(i64::MAX - 1), TimeReq::Observed(candidate));
    let open = assign(None, Some(i64::MAX), TimeReq::Observed(candidate));
    assert(last == Err(TimeRefusal::Exhausted));
    assert(open == last);
}

pub fn an_advancing_hint_without_a_lead_limit_is_used_unchanged(previous: i64, hint: i64, observed: i64)
    requires previous < hint < i64::MAX,
{
    let assigned = assign(None, Some(previous), TimeReq::Hint { hint, observed });
    assert(assigned == Ok(hint));
}

// LAW TIME-WITNESSED (Pass E-assign, §3.2, X1). The writer's witnessed grant (`grant_witnessed`, then
// `rtdb_tx::time_window::erase_stamp` for an erase) gives every seated row or catalog write, a timed one included,
// this assignment with the keepers' witnessed upper bound as its observation and the pipeline's speculative
// predecessor: the least addressable time at least the witnessed upper bound and strictly after the predecessor, and a
// refusal only when no addressable time is both.
pub fn a_witnessed_time_is_the_least_time_at_the_witness_and_after_the_predecessor(previous: Option<i64>, upper: i64) {
    let assigned = assign(None, previous, TimeReq::Observed(upper));
    match assigned {
        Ok(time) => {
            assert(upper <= time);
            assert(after(previous, time));
            assert(time < i64::MAX);
            assert(time as int == step_past(previous, upper as int));
        }
        Err(refusal) => {
            assert(refusal == TimeRefusal::Exhausted);
            assert(step_past(previous, upper as int) >= i64::MAX as int);
        }
    }
}

// A witness at or behind the speculative predecessor steps one past it instead of waiting; one ahead is used as is.
pub fn a_witness_behind_the_speculative_predecessor_steps_one_past_it() {
    let behind = assign(None, Some(500), TimeReq::Observed(100));
    let tied = assign(None, Some(500), TimeReq::Observed(500));
    let ahead = assign(None, Some(100), TimeReq::Observed(500));
    let first = assign(None, None, TimeReq::Observed(500));
    assert(behind == Ok(501));
    assert(tied == Ok(501));
    assert(ahead == Ok(500));
    assert(first == Ok(500));
}

// LAW TIME-WITNESSED-NOT-BEFORE (Pass E-window, §3.2, X1f). `decide_request` admits a write with `not_before` only once
// the keepers' witnessed lower bound reaches it, and the grant assigns this time over the same witness's upper bound, so
// a committed write is never before `not_before`: `t >= hi >= lo >= not_before`.
pub fn a_write_admitted_at_its_window_is_never_before_not_before(
    previous: Option<Timestamp>, lower: i64, upper: i64, not_before: i64, before: Option<Timestamp>,
)
    requires not_before <= lower, lower <= upper,
{
    let time = GrantedTime { predecessor: previous, request: TimeReq::Observed(upper), lead: None };
    let window = TimeWindow { not_before: Some(Timestamp(not_before)), before };
    let ghost predecessor = match previous { Some(t) => Some(t.0), None => None };
    match time.assigned() {
        Ok(at) => {
            assert(at.0 as int == step_past(predecessor, upper as int));
            assert(upper <= at.0);
            assert(not_before <= at.0);
            let fit = window.fit(at);
            assert(fit != WindowFit::Early);
            assert((fit == WindowFit::Inside) == !(before matches Some(end) && end.0 <= at.0));
        }
        Err(fault) => {
            assert(fault == TimeRefusal::Exhausted);
            assert(step_past(predecessor, upper as int) >= i64::MAX as int);
        }
    }
}

// Accepted scalar fields are exactly the image of valid frame orders.
// This quantifies over both ends, including absent mandatory fields.
pub fn order_inverse(order: FrameOrder, wire: OrderFields, timed_refusal: bool) {
    let encoded = order.fields();
    let decoded = encoded.open(timed_refusal);
    assert(decoded == if order.valid(timed_refusal) { Some(order) } else { None });
    if let Some(recovered) = wire.open(timed_refusal) {
        let back = recovered.fields();
        assert(back == wire);
        assert(recovered.valid(timed_refusal));
    }
}

// Rebinding rejects a stale grant before assigning a time. Every
// successful rebind can be reopened under either outcome tag.
pub fn rebound_order(g: GrantedTime, cut: TimedCut, position: u64, now: Timestamp,
    snapshot: Timestamp, before: Option<Timestamp>, timed_refusal: bool,
) {
    let prior = cut.basis.position();
    let head = cut.system_time;
    let out = g.rebound(cut, Version(position), now, snapshot, before);
    let ghost last = if prior == 0 { None } else { Some(head) };
    let ghost stale = last matches Some(t) && !(g.predecessor matches Some(p) && t.0 <= p.0);
    if prior.checked_add(1) != Some(position) {
        assert(out == Ok(None));
        return;
    }
    let assigned = g.assigned();
    assert(stale ==> out == Ok(None));
    assert(!stale ==> (out is Err) == (assigned is Err));
    assert((out matches Ok(Some(_))) == (!stale && (assigned matches Ok(t)
        && snapshot.0 <= t.0 && !(before matches Some(end) && end.0 <= t.0))));
    let Ok(Some(order)) = out else { return };
    let wire = order.fields();
    let replayed = wire.open(timed_refusal);
    assert(replayed == Some(order));
    assert(order.predecessor_position.0 == prior && order.predecessor_time == last);
    assert(order.position.0 == position && order.observed == now);
    assert(order.assignment == Some(g) && assigned == Ok(order.time));
    assert(prior > 0 ==> head.0 < order.time.0 < i64::MAX);
}

// No well-formedness obligation on the supplied receipt or fields.
// A successful replay derives the predecessor comparison and address
// from the two actual openings, including intervening control records.
pub fn record_replay<G>(head: TimedCut, at: u64, receipt: TimedCut, replayed: bool, guard: &Option<G>, transient: bool, floor: Timestamp,
    census: Timestamp, wire: OrderFields, timed_refusal: bool,
) {
    let request_only = crate::settlement::request_only(replayed, guard, transient);
    let checked = RecordOrder::check(head, at, receipt, request_only, floor, census);
    assert((checked is Some) == (
        head.basis.database.0 == receipt.basis.database.0
        && head.basis.version.0 < at && at == receipt.basis.version.0 && !replayed && guard.is_none() && !transient
        && (head.basis.version.0 == 0 || head.system_time.0 <= receipt.system_time.0)
        && receipt.system_time.0 < i64::MAX && floor.0 <= census.0 < i64::MAX));
    let Some(order) = checked else { return };
    let prior = order.head();
    assert(prior == head);
    let Some(frame) = wire.open(timed_refusal) else { return };
    let matches = order.accepts(frame);
    let ghost last = if head.basis.version.0 == 0 { None } else { Some(head.system_time) };
    assert(matches == (
        head.basis.version.0 <= frame.predecessor_position.0
        && frame.predecessor_position.0 + 1 == receipt.basis.version.0
        && frame.predecessor_time == last
        && (frame.predecessor_time matches Some(t) ==> t.0 <= receipt.system_time.0)
        && frame.position == receipt.basis.version && frame.time == receipt.system_time));
}

// The index always counts the entire selected arm. Only an erase
// consumes a receipt. The caller projects the selected mutations to bool.
#[verifier::opaque]
spec fn erased(ops: Seq<bool>, i: int) -> int
    decreases i,
{
    if i <= 0 { 0 } else { erased(ops, i - 1) + if ops[i - 1] { 1int } else { 0int } }
}

spec fn exact_id(ops: Seq<bool>, ids: Seq<[u8; 16]>, position: Version, i: int) -> bool {
    let n = erased(ops, i);
    &&& 0 <= n < ids.len()
    &&& position.0 > 0
    &&& i <= u32::MAX
    &&& ids[n]@ == crate::erasure::wire(position.0, i as u32)
}

spec fn exact_ids(ops: Seq<bool>, ids: Seq<[u8; 16]>, position: Version) -> bool {
    &&& ids.len() == erased(ops, ops.len() as int)
    &&& forall|i: int| 0 <= i < ops.len() && #[trigger] ops[i] ==> exact_id(ops, ids, position, i)
}

// The production replay loop interleaves checks for adds and deadlines.
// Here every operation is visited in that order, including non-erases.
fn consume_ids(ops: &[bool], ids: &[[u8; 16]], position: Version) -> (out: bool)
    ensures out == exact_ids(ops@, ids@, position),
{
    let mut rest = ids;
    let mut i = 0;
    assert(erased(ops@, 0) == 0) by { reveal(erased); }
    while i < ops.len()
        invariant
            i <= ops.len(),
            0 <= erased(ops@, i as int) <= ids@.len(),
            rest@ == ids@.skip(erased(ops@, i as int)),
            forall|k: int| 0 <= k < i && #[trigger] ops@[k] ==> exact_id(ops@, ids@, position, k),
        decreases ops.len() - i,
    {
        assert(erased(ops@, i + 1) == erased(ops@, i as int) + if ops@[i as int] { 1int } else { 0int }) by {
            reveal(erased);
        }
        if ops[i] {
            let got = crate::erasures::take(rest, position, i);
            assert(got.is_some() == exact_id(ops@, ids@, position, i as int));
            let Some(next) = got else {
                assert(!exact_ids(ops@, ids@, position));
                return false;
            };
            assert(next@ =~= ids@.skip(erased(ops@, i as int + 1)));
            rest = next;
        }
        i += 1;
    }
    rest.is_empty()
}

// Count every earlier erase once. Its submitted index is strictly
// below the next index, so the set cannot silently drop a duplicate.
proof fn notice_prefix(ops: Seq<bool>, ids: Seq<[u8; 16]>, position: Version, n: int)
    requires 0 <= n <= ops.len(), exact_ids(ops, ids, position),
    ensures
        0 <= erased(ops, n) <= ids.len(),
        crate::erasures::legal(position, ids, erased(ops, n)),
        forall|q: u32| #[trigger] crate::erasures::member(ids, erased(ops, n), q)
            == (q < n && ops[q as int]),
    decreases n,
{
    reveal(erased);
    if n == 0 { return; }
    let i = n - 1;
    notice_prefix(ops, ids, position, i);
    let prior = erased(ops, i);
    if ops[i] {
        assert(exact_id(ops, ids, position, i));
        crate::erasure::fields(position.0, i as u32);
        assert(crate::erasures::bound(position, ids[prior]));
        assert(!crate::erasures::member(ids, prior, i as u32));
        crate::erasures::step(position, ids, prior, i as u32);
    }
    assert forall|q: u32| #[trigger] crate::erasures::member(ids, erased(ops, n), q)
        == (q < n && ops[q as int]) by {
        if q == i { assert(ops[q as int] == ops[i]); }
    }
}

// A winner can be installed by a different publisher. The archive can be
// proposed independently again. Only the original checked bits may survive.
pub fn replay_erasures(order: &RecordOrder, wire: OrderFields, timed_refusal: bool,
    ops: &[bool], ids: &[[u8; 16]], q: u32,
    sealed_at: Timestamp, standing: &std::collections::BTreeSet<u32>,
    archived_at: Timestamp, archived: &std::collections::BTreeSet<u32>,
)
    requires
        vstd::std_specs::btree::btree_set_inv(standing),
        vstd::std_specs::btree::btree_set_inv(archived),
{
    let Some(frame) = wire.open(timed_refusal) else { return };
    if !order.accepts(frame) { return; }
    let ghost issued = order.pair().1.basis.version;
    assert(issued.0 > 0 && frame.position == issued);
    let ok = consume_ids(ops, ids, frame.position);
    assert(ok == exact_ids(ops@, ids@, issued));
    if ok {
        proof { notice_prefix(ops@, ids@, issued, ops@.len() as int); }
        let ordinals = crate::erasures::ordinals(frame.position, ids).unwrap();
        let found = ordinals.contains(&q);
        assert(ordinals@.len() == ids@.len());
        assert(found == (q < ops.len() && ops@[q as int]));

        let published = crate::operations::same(frame.time, &ordinals, sealed_at, standing);
        let covered = crate::operations::same(archived_at, archived, sealed_at, standing);
        let ghost expected = order.pair().1.system_time;
        assert(published == (sealed_at == expected && standing@ == ordinals@));
        assert((published && covered) == (sealed_at == expected && standing@ == ordinals@
            && archived_at == expected && archived@ == ordinals@));
        if published {
            let committed = standing.contains(&q);
            assert(committed == (q < ops.len() && ops@[q as int]));
            if covered {
                let retired = archived.contains(&q);
                assert(retired == (q < ops.len() && ops@[q as int]));
                assert(archived@.len() == ids@.len());
            }
        }
    }
}

// The writer prepares and stages by traversing two copies of the same
// reservation. Both iterators yield exactly the same grant and key at
// any ordinal, and neither can emit a spurious final item.
fn paired(batch: sequencer::Batch, i: usize) -> (out: Option<(sequencer::Grant, TransactionKey)>)
    requires batch.remaining() == batch.items(),
    ensures
        out == if i < batch.items().len() { Some(batch.items()[i as int]) } else { None },
{
    let mut prepare = batch;
    let mut publish = batch;
    let mut j = 0usize;
    while j < i
        invariant
            j <= i,
            j <= batch.items().len(),
            prepare.remaining() == batch.items().skip(j as int),
            publish.remaining() == prepare.remaining(),
        decreases i - j,
    {
        let a = prepare.next();
        let b = publish.next();
        assert(a == b);
        if a.is_none() { return None; }
        j += 1;
        assert(prepare.remaining() =~= batch.items().skip(j as int));
    }
    let a = prepare.next();
    let b = publish.next();
    assert(a == b);
    a
}

// Preflight is both necessary and sufficient on an arbitrary signed
// stream. Both inclusive position bounds and the open time end matter.
pub fn mapped_batch(db: [u8; 16], last: u64, next: u64, offset: i64, previous: Option<Timestamp>,
    floor: Timestamp, count: usize, i: usize,
) {
    let Some(v) = version_line::version(next, offset) else { return };
    let seq = sequencer::home(Version(last));
    let out = seq.batch(next, Version(v), previous, floor, count);
    let ghost first = match previous {
        Some(t) if floor.0 <= t.0 => t.0 + 1,
        _ => floor.0 as int,
    };
    assert((out == Err(Fault::Order)) == (count > 0 && v <= last));
    assert((out is Ok) == (count == 0 || (v > last && next + count <= u64::MAX + 1
        && next + offset + count <= i64::MAX + 1 && first + count <= i64::MAX)));
    let Ok(batch) = out else { return };
    let item = paired(batch, i);
    assert((item is Some) == (i < count));
    let Some((grant, key)) = item else { return };
    let p = next + i as u64;
    let at = version_line::version(p, offset);
    assert(at == Some(grant.version.0));
    let position = version_line::position(grant.version.0, offset);
    assert(position == Some(p));
    assert(grant.fit == WindowFit::Inside);
    let time = grant.time.assigned().ok().unwrap();
    assert(time.0 as int == first + i && time.0 < i64::MAX);
    assert(key.tx_id.0 == v + i && key.system_time == time);
    let single = seq.grant(grant.version, grant.time.predecessor, floor, TimeWindow::OPEN);
    assert(single == Ok(grant));
    if i > 0 {
        let (_, prior) = paired(batch, i - 1).unwrap();
        assert(key.tx_id.0 == prior.tx_id.0 + 1 && key.system_time.0 == prior.system_time.0 + 1);
        assert(grant.time.predecessor == Some(prior.system_time));
        let prev = prior.version().unwrap();
        let head = TimedCut { basis: Cut::new(db, prev.0), system_time: prior.system_time };
        let rebound = grant.time.rebound(head, grant.version, floor, prior.system_time, None);
        let frame = rebound.ok().unwrap().unwrap();
        let fields = frame.fields();
        let readback = fields.open(false).unwrap();
        assert(readback == frame && readback.assignment == Some(grant.time));
        assert(readback.position == grant.version && readback.time == key.system_time);
        assert(readback.predecessor_position == prev && readback.predecessor_time == Some(prior.system_time));
        let receipt = TimedCut { basis: Cut::new(db, grant.version.0), system_time: key.system_time };
        let checked = RecordOrder::check(head, grant.version.0, receipt, false, prior.system_time, time).unwrap();
        let same_record = checked.accepts(readback);
        assert(same_record);
        let ordered = crate::boundary::stage(Some(prior), key);
        let installed = crate::boundary::opened(Some(prior));
        let (applied, address) = installed.advance(ordered.unwrap()).ok().unwrap();
        assert(address == grant.version);
        let recovered = applied.select().replay(Some(address));
        assert(recovered == Some(Some(key)));
    } else {
        assert(grant.time.predecessor == previous);
    }
}

// The gate may decline the mutation after the prefix check. A clock
// failure does not produce a durable decline. Every accepted timestamp
// must pass the same ordering checks on follower replay.
pub fn retirement_replay(head: TimedCut, position: u64, supplied: Option<GrantedTime>,
    observed: Timestamp, floor: Timestamp, census: Option<Timestamp>,
) {
    let prior = head.predecessor_time();
    let assigned = match GrantedTime::at_head(head, observed, supplied) {
        Ok(assigned) => assigned,
        Err(Ungranted::Uncovered) => {
            assert(supplied matches Some(g) && !g.covers(prior));
            return;
        }
        Err(Ungranted::Refused(reason)) => {
            assert(reason == TimeRefusal::Exhausted);
            return;
        }
    };
    let grant = assigned.grant();
    assert(grant.covers(prior));
    if let Some(g) = supplied {
        assert(grant == g);
    } else {
        assert(grant == (GrantedTime { predecessor: prior, request: TimeReq::Observed(observed.0), lead: None }));
    }
    let outcome = assigned.retirement(head, position, floor, census);
    let time = assigned.time();
    assert(grant.result() == Ok::<Timestamp, TimeRefusal>(time));
    assert(time.0 < i64::MAX);
    assert(prior matches Some(t) ==> t.0 < time.0);
    let moment = match census {
        Some(t) => t,
        None => Timestamp(time.0.max(floor.0)),
    };
    assert((outcome is Some) == (head.basis.version.0 < position
        && floor.0 <= moment.0 < i64::MAX));
    let Some((cut, at)) = outcome else { return };
    assert(cut.system_time == time && at == moment);
    assert(cut.basis.version.0 == position && cut.basis.database == head.basis.database);
    let replayed = RecordOrder::check(head, position, cut, false, floor, at);
    assert(replayed matches Some(order) && order.pair() == (head, cut));
}

/// The answer of `at_head`, `None` where the grant does not cover the head.
fn given(head: TimedCut, now: Timestamp, supplied: Option<GrantedTime>) -> (out: Option<Result<Timestamp, TimeRefusal>>)
    ensures out == match granted_at(head, now, supplied) {
        Some(g) => Some(g.result()),
        None => None,
    },
{
    let decision = GrantedTime::at_head(head, now, supplied);
    match &decision {
        Ok(assigned) => Some(Ok(assigned.time())),
        Err(failure) => {
            let reported = *failure;
            match reported {
                Ungranted::Refused(reason) => Some(Err(reason)),
                Ungranted::Uncovered => None,
            }
        },
    }
}

// Compare the scalar grant with a decision using only the applied cut.
// MAX represents exhaustion, so the equality includes two refusals.
pub fn granted_cut_iff(last: u64, first: u64, cut: TimedCut, witness: Option<Timestamp>,
    restore: Option<Timestamp>, floor: Timestamp, window: TimeWindow,
) {
    let seq = sequencer::home(Version(last));
    let decision = cut.predecessor_time();
    let previous = crate::clock::predecessor(decision, witness, restore);
    let Ok(grant) = seq.grant(Version(first), previous, floor, window) else {
        assert(first <= last);
        return;
    };
    let assigned = given(cut, floor, Some(grant.time)).unwrap();
    let ordinary = given(cut, floor, None).unwrap();
    let at = earliest(match decision { Some(t) => Some(t.0), None => None });
    let lo = earliest(match witness { Some(t) => Some(t.0), None => None });
    let marker = earliest(match restore { Some(t) => Some(t.0), None => None });
    let required = lo.max(marker);
    let baseline = floor.0.max(at);
    assert((assigned == ordinary) == (required <= baseline));
    assert(grant.time.covers(decision));
    if let Ok(t) = assigned {
        assert(baseline <= t.0 && required <= t.0 && t.0 < i64::MAX);
        assert(t.0 == baseline || t.0 == required);
    } else {
        assert(baseline == i64::MAX || required == i64::MAX);
    }
}

// Every version a grant orders is later than each erase its decision read under, so no whole-row mask covers it.
pub fn grant_follows_inherited_erases(last: u64, first: u64, cut: TimedCut, erased: Timestamp,
    witness: Option<Timestamp>, restore: Option<Timestamp>, floor: Timestamp, window: TimeWindow,
) {
    let seq = sequencer::home(Version(last));
    let decision = cut.predecessor_time();
    let previous = crate::clock::grant_predecessor(decision, Some(erased), witness, restore);
    assert(crate::clock::bound(previous) >= erased.0);
    let Ok(grant) = seq.grant(Version(first), previous, floor, window) else { return };
    let least = earliest(match previous { Some(t) => Some(t.0), None => None });
    if let Ok(t) = grant.time.assigned() {
        assert(least <= t.0 && t.0 < i64::MAX);
        assert(erased.0 < t.0);
    }
}

// Start at the physical head and any previous decided frontier. The
// nonnegative Home stream is reconstructed by the recovered cut.
pub fn resumed_batch(head: u64, cut: TimedCut, offset: i64, witness: Option<Timestamp>,
    restore: Option<Timestamp>, floor: Timestamp, count: usize, i: usize, observed: Timestamp,
    snapshot: Timestamp, before: Option<Timestamp>, census_floor: Timestamp, census: Timestamp,
)
    requires offset >= 0, count > 0,
{
    let through = cut.basis.position();
    let decision = cut.predecessor_time();
    let previous = crate::clock::predecessor(decision, witness, restore);
    let ghost end = if head + offset >= through { head + offset } else { through as int };
    let ghost prior = if through == 0 { i64::MIN - 1 } else { cut.system_time.0 as int };
    let ghost high = vstd::math::max(prior, vstd::math::max(crate::clock::bound(witness), crate::clock::bound(restore)));
    let ghost first = vstd::math::max(floor.0 as int, high + 1);
    let Some(current) = version_line::version(head, offset) else {
        assert(end + count > i64::MAX);
        return;
    };
    let Some((last, next)) = pipeline::after(head, current, through) else {
        assert(end + count > i64::MAX);
        return;
    };
    let Some(v) = version_line::version(next, offset) else {
        assert(end + count > i64::MAX);
        return;
    };
    let mut seq = sequencer::home(Version(current));
    seq.resume(Version(last));
    let out = seq.batch(next, Version(v), previous, floor, count);
    assert((out is Ok) == (end + count <= i64::MAX && first + count <= i64::MAX));
    assert(out != Err(Fault::Order));
    let Ok(batch) = out else { return };
    assert(seq.taken().0 == end);
    let item = paired(batch, i);
    assert((item is Some) == (i < count));
    let Some((grant, key)) = item else { return };
    assert(grant.version.0 == end + 1 + i);
    assert(key.tx_id.0 == end + 1 + i && key.system_time.0 == first + i);
    let position = version_line::position(grant.version.0, offset);
    assert(position == Some((next + i) as u64));
    let logical = key.version();
    assert(logical == Some(grant.version));
    if i == 0 {
        let predecessor = cut.frontier(Version(current));
        assert(predecessor.0 == end);
        let assigned = grant.time.assigned().ok().unwrap();
        assert(assigned == key.system_time && grant.time.predecessor == previous);
        let frame = FrameOrder {
            predecessor_position: predecessor, predecessor_time: decision,
            position: grant.version, time: assigned, observed, assignment: Some(grant.time),
        };
        let wire = frame.fields();
        let recovered = wire.open(false).unwrap();
        assert(recovered == frame);
        let receipt = TimedCut {
            basis: Cut::new(cut.basis.database_id(), grant.version.0),
            system_time: assigned,
        };
        let recorded = RecordOrder::check(cut, grant.version.0, receipt, false, census_floor, census);
        assert((recorded is Some) == (census_floor.0 <= census.0 < i64::MAX));
        if let Some(record) = recorded {
            let accepts = record.accepts(recovered);
            assert(accepts);
        }
        let reuse = grant.time.rebound(cut, grant.version, observed, snapshot, before);
        assert(reuse == if through == end && snapshot.0 <= assigned.0
                && !(before matches Some(t) && t.0 <= assigned.0) {
            Ok(Some(frame))
        } else { Ok(None) });
    }
    seq.took(grant.version);
    let last = seq.last();
    assert(last == grant.version);
    let replay = seq.grant(grant.version, previous, floor, TimeWindow::OPEN);
    assert(replay == Err(Fault::Order));
}

// GroupClock tries an append bound only for a grant with an upper
// window and no lower one. A clock refusal never counts as a fit.
pub fn before_bound(last: u64, first: u64, previous: Option<Timestamp>, floor: Timestamp, end: Timestamp) {
    let window = TimeWindow { not_before: None, before: Some(end) };
    let seq = sequencer::home(Version(last));
    let out = seq.grant(Version(first), previous, floor, window);
    assert((out is Ok) == (last < first));
    let Ok(grant) = out else { return };
    let assigned = grant.time.assigned();
    assert((assigned is Ok && grant.fit == WindowFit::Inside)
        == (assigned matches Ok(at) && at.0 < end.0));
}

pub open spec fn in_claim(lo: u64, x: u64, hi: u64) -> bool {
    lo <= x < hi
}

// The events of a transaction take rising ordinals: a claim starts where the last one ended, so no ordinal is given
// twice and a later write of a key is the newer version.
pub fn later_events_take_later_ordinals(next: u64, first: u64, second: u64) -> (out: Option<(u64, u64)>)
    ensures out matches Some((middle, end)) ==> {
        &&& middle == next + first && end == middle + second
        &&& forall|a: u64, b: u64| #[trigger] in_claim(next, a, middle) && #[trigger] in_claim(middle, b, end) ==> a < b
    },
{
    let Some(middle) = event_revision::claim(next, first) else { return None };
    let Some(end) = event_revision::claim(middle, second) else { return None };
    Some((middle, end))
}

}
