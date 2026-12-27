//! One database's head, observed at the conditional-write boundary.
//! Slots record effects. A committed send remains here if its caller
//! timed out, was cancelled, lost its reply or crashed before observing it.

use super::*;

verus! {

/// Exact result of witnessed_receipt, including section readback.
pub(super) open spec fn proposed(
    entries: Seq<(u128, Row<WitnessedDeadline>)>, journal_lower: Timestamp,
    floor: u64, before: u64, held: Pending, required: u64, archive_bound: u64,
    lower: Timestamp, upper: Timestamp, length: (u64, u32), rate: u32,
) -> Decision {
    let past = |d: WitnessedDeadline| d.instant().0 <= journal_lower.0;
    if before < required && admissible_cut(entries, |id: u128| id, past, archive_bound) {
        release::step(floor, before, held, required, Denial::InvalidBasis,
            |d: WitnessedDeadline| d.instant().0 <= lower.0, arm_at(upper, length, rate))
    } else {
        (Ok(false), before, held)
    }
}

/// Result of annex_delivery for a correctly projected direct write
/// to the same database, pool, feed and open head.
pub(super) open spec fn matches_source(
    shape: head::HeadShape, current: (u64, u128), source: (u64, u128),
) -> bool {
    !(shape is Ended) && current.0 == source.0 && current.1 == source.1
}

struct Register {
    version: u64,
    nonce: u128,
    shape: head::HeadShape,
    floor: u64,
    collected: u64,
    held: Pending,
}

struct Pass {
    observed: int,
    entries: Seq<(u128, Row<WitnessedDeadline>)>,
    journal_lower: Timestamp,
    required: u64,
    archive_bound: u64,
    lower: Timestamp,
    upper: Timestamp,
    length: (u64, u32),
    rate: u32,
}

enum Delivery {
    /// No effect, including a rejected tag, cancellation before
    /// delivery, or an unfinished reboot.
    Idle,
    /// A replacement writer or a change outside collection. Exposing
    /// a private restore may publish several versions at once.
    Carry { version: u64, shape: head::HeadShape, nonce: u128, history: History },
    /// Compare the proposal prepared from the indicated prior read.
    /// The same request can appear any number of times.
    Collect(Pass),
}

struct Run {
    initial_nonce: u128,
    through: u64,
    slots: Seq<Delivery>,
}

spec fn clean(p: Pass) -> bool {
    admissible_cut(p.entries, |id: u128| id,
        |d: WitnessedDeadline| d.instant().0 <= p.journal_lower.0, p.archive_bound)
}

spec fn proposal(snapshot: Register, p: Pass) -> Decision {
    proposed(p.entries, p.journal_lower, snapshot.floor, snapshot.collected, snapshot.held,
        p.required, p.archive_bound, p.lower, p.upper, p.length, p.rate)
}

/// The receiver sees two decoded sections, but no clock or journal.
/// For a change to the collection pair, the new section determines
/// a canonical candidate and callbacks that reproduce the transition.
/// This does not authenticate those callbacks.
spec fn explained(old: History, new: History) -> bool {
    let candidate = match new.held { None => new.collected, Some((at, _)) => at };
    let armed = match new.held { None => Err(Denial::Corrupted), Some((_, d)) => Ok(d) };
    &&& old.floor == new.floor
    &&& release::step(old.floor, old.collected, old.held, candidate, Denial::InvalidBasis,
        |_: WitnessedDeadline| true, armed) == (Ok(true), new.collected, new.held)
}

fn direct_shape(old: History, new: History) -> (ok: bool)
    requires
        bounded(old.floor, old.collected, old.held),
        bounded(new.floor, new.collected, new.held),
    ensures
        ok == (annex_step::retains(old, new) || explained(old, new)),
        ok ==> old.floor <= new.floor && old.collected <= new.collected,
        ok && old.floor < new.floor ==> old.collected == new.collected && old.held == new.held,
        ok && old.collected < new.collected ==>
            (old.held matches Some((at, _)) && new.collected == at),
{
    annex_step::direct(old, new)
}

spec fn section(r: Register) -> History {
    History { floor: r.floor, collected: r.collected, held: r.held }
}

spec fn register(run: Run, n: int) -> Register
    recommends 0 <= n <= run.slots.len(),
    decreases n,
{
    if n <= 0 {
        Register { version: 1, nonce: run.initial_nonce, shape: head::HeadShape::Sealed { through: run.through },
            floor: 0, collected: 0, held: None }
    } else {
        let cur = register(run, n - 1);
        let successor = (cur.version + 1) as u64;
        if cur.shape is Ended || cur.version == u64::MAX {
            cur
        } else {
            match run.slots[n - 1] {
                Delivery::Carry { version, shape, nonce, history }
                    if cur.version < version && annex_step::retains(section(cur), history) =>
                    Register { version, shape, nonce, floor: history.floor,
                        collected: history.collected, held: history.held },
                Delivery::Collect(p) if 0 <= p.observed < n => {
                    let source = register(run, p.observed);
                    let edit = proposal(source, p);
                    if matches_source(cur.shape, (cur.version, cur.nonce), (source.version, source.nonce))
                        && edit.0 == Ok(true) {
                        Register { version: successor, collected: edit.1, held: edit.2, ..cur }
                    } else { cur }
                },
                _ => cur,
            }
        }
    }
}

/// Even after binding fork roots, a successful create projects to the
/// initial register. No assumption about the incoming version, shape,
/// annex length or final collection section is needed.
fn initial(
    version: u64, shape: head::HeadShape, length: usize, installed: History,
    Ghost(run): Ghost<Run>,
) -> (ok: bool)
    ensures
        ok == (version == 1 && shape is Sealed && length <= head::MAX_HEAD_ANNEX
            && installed.floor == 0 && installed.collected == 0 && installed.held is None),
        ok ==> version == register(run, 0).version && installed == section(register(run, 0)),
        ok && shape == (head::HeadShape::Sealed { through: run.through }) ==>
            shape == register(run, 0).shape,
{
    annex_step::birth(version, matches!(shape, head::HeadShape::Sealed { .. }), length)
        && annex_step::sealed(None, installed)
}

/// Compare the two paths that can replace an open head. A seal takes
/// the exact successor of its prepared version. A restore can expose
/// multiple private steps at once in the same placement. Either one
/// can occupy the corresponding carrying slot used by receipt_origin.
fn replacement(
    shape: head::HeadShape, current: u64, next: u64, expected: Option<u64>,
    same_owner: bool, old: History, new: History, Ghost(run): Ghost<Run>, Ghost(i): Ghost<int>,
) -> (ok: bool)
    requires
        0 <= i < run.slots.len(),
        current == register(run, i).version,
        shape == register(run, i).shape,
        old == section(register(run, i)),
        run.slots[i] matches Delivery::Carry { version, history, .. } && version == next && history == new,
    ensures
        ok == (!(shape is Ended) && old == new && match expected {
            Some(base) => base == current && next == current + 1,
            None => same_owner && current < next,
        }),
        ok ==> register(run, i + 1).version == next
            && section(register(run, i + 1)) == old
            && register(run, i) != register(run, i + 1),
{
    let ended = matches!(shape, head::HeadShape::Ended { .. });
    let changes = match expected {
        Some(base) => base == current && annex_step::successor(current, next, ended),
        None => annex_step::exposes(current, next, ended, same_owner),
    };
    if !changes || !annex_step::sealed(Some(old), new) {
        return false;
    }
    proof {
        assert(!(shape is Ended));
        assert(current < next);
        assert(register(run, i + 1).version == next);
    }
    true
}

spec fn changed(run: Run, i: int) -> bool {
    register(run, i) != register(run, i + 1)
}

proof fn version_order(run: Run, i: int)
    requires 0 <= i < run.slots.len(),
    ensures
        register(run, i).floor <= register(run, i + 1).floor,
        changed(run, i) ==> register(run, i).version < register(run, i + 1).version,
        changed(run, i) && run.slots[i] is Collect ==>
            register(run, i + 1).version == register(run, i).version + 1,
        changed(run, i) ==> !(register(run, i).shape is Ended),
{
}

/// Equal versions in a single register recover the same collection
/// section, even across arbitrary interrupted and duplicated sends.
proof fn same_version(run: Run, earlier: int, later: int)
    requires 0 <= earlier <= later <= run.slots.len(),
    ensures
        register(run, earlier).version <= register(run, later).version,
        register(run, earlier).version == register(run, later).version ==>
            register(run, earlier) == register(run, later),
    decreases later - earlier,
{
    if earlier < later {
        same_version(run, earlier, later - 1);
        version_order(run, later - 1);
    }
}

/// The collection observer sees the head version, whether further
/// comparisons are possible, and the protected section. It does not
/// ask for a writer's nonce or the detailed shape.
spec fn answer(r: Register) -> (u64, bool, History) {
    (r.version, r.shape is Ended, section(r))
}

/// Agreement of the two prior reads, the clean verdict, the
/// requested position, the lower bound and the computed wait result.
spec fn inputs(p: Pass) -> (int, bool, u64, Timestamp, Result<WitnessedDeadline, Denial>) {
    (p.observed, clean(p), p.required, p.lower, arm_at(p.upper, p.length, p.rate))
}

proof fn same_proposals(left: Register, right: Register, p: Pass, q: Pass)
    requires section(left) == section(right), inputs(p) == inputs(q),
    ensures proposal(left, p) == proposal(right, q),
{
    hide(admissible_cut);
    hide(arm_at);
    hide(release::step);
}

spec fn inert(d: Delivery) -> bool {
    match d {
        Delivery::Idle => true,
        Delivery::Collect(p) => !clean(p) || p.required == 0 || p.observed < 0,
        _ => false,
    }
}

proof fn no_effect(run: Run, i: int)
    requires 0 <= i < run.slots.len(), inert(run.slots[i]),
    ensures !changed(run, i),
{
    hide(proposal);
    hide(clean);
    if changed(run, i) {
        assert(run.slots[i] is Collect);
        let p = run.slots[i]->Collect_0;
        accepted_source(run, i, p);
        invariant(run, i);
        committed(run, i, p);
    }
}

/// The projection preserves collection answers only. Receipt
/// identity and journal disclosure use richer observations.
enum Input {
    Idle,
    Carry(u64, bool, History),
    Compare(int, u64, Timestamp, Result<WitnessedDeadline, Denial>),
}

spec fn project(d: Delivery) -> Input {
    if inert(d) { Input::Idle } else {
        match d {
            Delivery::Carry { version, shape, history, .. } => Input::Carry(version, shape is Ended, history),
            Delivery::Collect(p) => Input::Compare(p.observed, p.required, p.lower, arm_at(p.upper, p.length, p.rate)),
            Delivery::Idle => Input::Idle,
        }
    }
}

spec fn equivalent(left: Delivery, right: Delivery) -> bool {
    project(left) == project(right)
}

/// For authentic requests to one register, nonces and nonterminal
/// head details may differ everywhere, including at birth. A delayed
/// request reads its own prior version, never an externally chosen
/// nonce. The actual register still rejects a malformed offer.
proof fn same_replay(left: Run, right: Run, n: int)
    requires
        0 <= n <= left.slots.len(), n <= right.slots.len(),
        forall|i: int| 0 <= i < n ==>
            #[trigger] equivalent(left.slots[i], right.slots[i]),
    ensures
        answer(register(left, n)) == answer(register(right, n)),
        n > 0 ==> changed(left, n - 1) == changed(right, n - 1),
    decreases n,
{
    hide(proposal);
    hide(clean);
    hide(arm_at);
    if n > 0 {
        let i = n - 1;
        same_replay(left, right, i);
        version_order(left, i);
        version_order(right, i);
        assert(equivalent(left.slots[i], right.slots[i]));
        if inert(left.slots[i]) {
            no_effect(left, i);
            no_effect(right, i);
        } else if let Delivery::Collect(p) = left.slots[i] {
            assert(right.slots[i] is Collect);
            let q = right.slots[i]->Collect_0;
            assert(inputs(p) == inputs(q));
            if 0 <= p.observed <= i {
                same_replay(left, right, p.observed);
                same_version(left, p.observed, i);
                same_version(right, p.observed, i);
                same_proposals(register(left, p.observed), register(right, p.observed), p, q);
            }
        }
    }
}

/// No delayed request can reopen an ended or exhausted head.
proof fn stopped(run: Run, i: int, n: int)
    requires
        0 <= i <= n <= run.slots.len(),
        register(run, i).shape is Ended || register(run, i).version == u64::MAX,
    ensures register(run, i) == register(run, n),
    decreases n - i,
{
    if i < n {
        stopped(run, i, n - 1);
    }
}

/// The receiver compares versions, never the projected collection
/// fields. The complete issuing state is recovered as a consequence.
proof fn accepted_source(run: Run, i: int, p: Pass)
    requires 0 <= i < run.slots.len(), run.slots[i] == Delivery::Collect(p), changed(run, i),
    ensures
        0 <= p.observed <= i,
        register(run, p.observed) == register(run, i),
        proposal(register(run, i), p).0 == Ok(true),
        register(run, i + 1).collected == proposal(register(run, i), p).1,
        register(run, i + 1).held == proposal(register(run, i), p).2,
        clean(p),
{
    assert(0 <= p.observed <= i);
    same_version(run, p.observed, i);
}

/// Once one send won, even an independently prepared different pass
/// from the same observation cannot land at a later slot.
proof fn delayed_delivery(run: Run, i: int, j: int, p: Pass)
    requires 0 <= i < j < run.slots.len(), changed(run, i), run.slots[j] == Delivery::Collect(p), p.observed <= i,
    ensures !changed(run, j),
{
    if changed(run, j) {
        accepted_source(run, j, p);
        same_version(run, p.observed, i);
        same_version(run, i + 1, j);
        version_order(run, i);
    }
}

/// Interpret the signed instant stored in a successful rearm. The
/// rounded duration and the slow-clock margin are Logkeeper's.
proof fn wait_preserved(p: Pass, d: WitnessedDeadline)
    requires arm_at(p.upper, p.length, p.rate) == Ok(d),
    ensures
        armable(p.upper, p.length, p.rate),
        d.instant().0 == p.upper.0 as int + lapse_deadline::covering_wait(p.length, p.rate),
        d.instant().0 >= lapse_deadline::fence(p.upper, p.length) + 1_000,
{
    let t = (lapse_deadline::nanoseconds(p.length) + 999) / 1_000;
    let rate = p.rate as int;
    let delay = lapse_deadline::covering_wait(p.length, p.rate);
    let at = p.upper.0 as int + delay;
    assert(0 <= t && 0 <= rate < 1_000_000);
    assert(t * (1_000_000 - rate) <= t * 1_000_000) by (nonlinear_arith)
        requires 0 <= t, 0 <= rate;
    let denom = 1_000_000 - rate;
    vstd::arithmetic::div_mod::lemma_div_by_multiple(t, denom);
    vstd::arithmetic::div_mod::lemma_div_is_ordered(t * denom, t * 1_000_000 + denom - 1, denom);
    assert(delay >= t + 1_000);
    WitnessedDeadline::exact_instant(Timestamp(at as i64));
}

spec fn valid(r: Register) -> bool {
    bounded(r.floor, r.collected, r.held)
}

/// A successful collection pass can install only its own claim and
/// release only its predecessor. Neither conclusion is a run premise.
proof fn committed(run: Run, i: int, p: Pass)
    requires
        0 <= i < run.slots.len(), run.slots[i] == Delivery::Collect(p), changed(run, i),
        valid(register(run, i)),
    ensures ({
        let old = register(run, i);
        let new = register(run, i + 1);
        &&& valid(new)
        &&& annex_step::permitted(section(old), section(new))
        &&& clean(p)
        &&& old.collected < p.required <= old.floor
        &&& old.collected <= new.collected <= p.required
        &&& (new.collected > old.collected) == (old.held is Some)
        &&& old.held matches Some((at, d)) ==> at == new.collected && d.instant().0 <= p.lower.0
        &&& (new.held is Some) == (new.collected < p.required)
        &&& new.held matches Some((at, d)) ==> {
            &&& at == p.required
            &&& arm_at(p.upper, p.length, p.rate) == Ok(d)
        }
    }),
{
    accepted_source(run, i, p);
}

proof fn invariant(run: Run, n: int)
    requires 0 <= n <= run.slots.len(),
    ensures
        valid(register(run, n)),
        n > 0 ==> register(run, n - 1).collected <= register(run, n).collected,
    decreases n,
{
    if n > 0 {
        invariant(run, n - 1);
        if let Delivery::Collect(p) = run.slots[n - 1] {
            if changed(run, n - 1) {
                committed(run, n - 1, p);
            }
        }
        version_order(run, n - 1);
    }
}

spec fn releasable(cur: Register, p: Pass) -> bool {
    &&& !(cur.shape is Ended)
    &&& cur.version < u64::MAX
    &&& clean(p)
    &&& cur.collected < p.required <= cur.floor
    &&& cur.held matches Some((at, d)) ==> at <= p.required && d.instant().0 <= p.lower.0
    &&& (cur.held matches Some((at, _)) && at == p.required) || armable(p.upper, p.length, p.rate)
}

spec fn released(cur: Register) -> u64 {
    match cur.held { Some((at, _)) => at, None => cur.collected }
}

/// In the absence of an external veto, a valid comparison changes
/// the register exactly for a sufficient new pass from the current
/// version. Nonces and whole snapshot equality are derived.
proof fn comparison(run: Run, i: int, p: Pass)
    requires
        0 <= i < run.slots.len(), run.slots[i] == Delivery::Collect(p), 0 <= p.observed <= i,
    ensures ({
        let cur = register(run, i);
        let next = register(run, i + 1);
        &&& changed(run, i) == (
            register(run, p.observed).version == cur.version && releasable(cur, p))
        &&& changed(run, i) ==> {
            &&& next.version == cur.version + 1
            &&& next.collected == released(cur)
            &&& (next.held is None) == (p.required == next.collected)
            &&& next.held matches Some((at, d)) ==> {
                &&& at == p.required
                &&& arm_at(p.upper, p.length, p.rate) == Ok(d)
            }
        }
    }),
{
    hide(admissible_cut);
    invariant(run, i);
    same_version(run, p.observed, i);
    version_order(run, i);
    if changed(run, i) {
        committed(run, i, p);
        accepted_source(run, i, p);
    }
}

/// Neither later passage of time nor delayed delivery can rescue a
/// pass that was too weak or too early at its own observation.
proof fn held_denies(run: Run, i: int, p: Pass, at: u64, d: WitnessedDeadline)
    requires
        0 <= i < run.slots.len(), run.slots[i] == Delivery::Collect(p), 0 <= p.observed <= i,
        register(run, p.observed).held == Some((at, d)),
        p.required < at || p.lower.0 < d.instant().0,
    ensures !changed(run, i),
{
    hide(register);
    hide(proposed);
    if changed(run, i) {
        accepted_source(run, i, p);
        invariant(run, i);
        committed(run, i, p);
    }
}

spec fn held_from(run: Run, n: int, slot: int, p: Pass, at: u64, d: WitnessedDeadline) -> bool {
    &&& 0 <= slot < n
    &&& run.slots[slot] == Delivery::Collect(p)
    &&& 0 <= p.observed <= slot
    &&& register(run, p.observed) == register(run, slot)
    &&& changed(run, slot)
    &&& clean(p)
    &&& p.required == at
    &&& register(run, slot + 1).held == Some((at, d))
    &&& arm_at(p.upper, p.length, p.rate) == Ok(d)
    &&& d.instant().0 == p.upper.0 as int + lapse_deadline::covering_wait(p.length, p.rate)
    &&& d.instant().0 >= lapse_deadline::fence(p.upper, p.length) + 1_000
}

/// Recover the actual installation of the persisted claim across
/// any number of writer changes, failed comparisons and lost replies.
proof fn claim_origin(run: Run, n: int, at: u64, d: WitnessedDeadline) -> (source: (int, Pass))
    requires 0 <= n <= run.slots.len(), register(run, n).held == Some((at, d)),
    ensures held_from(run, n, source.0, source.1, at, d),
    decreases n,
{
    assert(n > 0);
    let i = n - 1;
    if let Delivery::Collect(p) = run.slots[i] {
        if changed(run, i) {
            invariant(run, i);
            committed(run, i, p);
            accepted_source(run, i, p);
            wait_preserved(p, d);
            return (i, p);
        }
    }
    assert(register(run, i).held == Some((at, d)));
    claim_origin(run, i, at, d)
}

struct Evidence {
    armed: int,
    released: int,
    first: Pass,
    second: Pass,
    deadline: WitnessedDeadline,
}

/// The second pass saw a state *after* the arm committed. Merely
/// delivering two successful comparisons from the same observation
/// could not supply this evidence.
spec fn supports(run: Run, n: int, at: u64, e: Evidence) -> bool {
    let i = e.armed;
    let j = e.released;
    let p = e.second;
    &&& 0 <= i < j < n
    &&& held_from(run, j, i, e.first, at, e.deadline)
    &&& i < p.observed <= j
    &&& run.slots[j] == Delivery::Collect(p)
    &&& changed(run, j)
    &&& clean(p)
    &&& at <= p.required <= register(run, j).floor
    &&& e.deadline.instant().0 <= p.lower.0
    &&& register(run, p.observed) == register(run, j)
    &&& register(run, p.observed).held == Some((at, e.deadline))
    &&& register(run, j).collected < at
    &&& register(run, j + 1).collected == at
}

/// Each advancement, and every later read of its nonzero value, has
/// two actual comparison slots and two clean journal decisions. The
/// receipt preserves exactly the first claim across writer replacement.
proof fn receipt_origin(run: Run, n: int) -> (e: Evidence)
    requires 0 <= n <= run.slots.len(), register(run, n).collected > 0,
    ensures supports(run, n, register(run, n).collected, e),
    decreases n,
{
    assert(n > 0);
    let j = n - 1;
    let before = register(run, j);
    let after = register(run, n);
    invariant(run, n);
    if before.collected == after.collected {
        return receipt_origin(run, j);
    }
    assert(run.slots[j] is Collect);
    let p = run.slots[j]->Collect_0;
    invariant(run, j);
    committed(run, j, p);
    accepted_source(run, j, p);
    assert(before.held is Some);
    let d = (before.held->0).1;
    let (i, first) = claim_origin(run, j, after.collected, d);
    if p.observed <= i {
        delayed_delivery(run, i, j, p);
    }
    Evidence { armed: i, released: j, first, second: p, deadline: d }
}

/// A later physical head cannot revoke an already read collection
/// answer, whether or not its caller received the original reply.
proof fn retained(run: Run, i: int, j: int)
    requires 0 <= i <= j <= run.slots.len(),
    ensures register(run, i).collected <= register(run, j).collected,
    decreases j - i,
{
    if i < j {
        retained(run, i, j - 1);
        invariant(run, j);
    }
}

/// A real settled journal entry covers every requested position in
/// this example, so the two-pass rule is exercised beyond the origin.
spec fn rows() -> Seq<(u128, Row<WitnessedDeadline>)> {
    seq![(1u128, Row {
        format: retirement::SEGMENT_RETIREMENT_FORMAT,
        extent: retirement::SegmentExtent { base: 1, end: 10, begins_log: true, predecessor: None },
        state: Settled(WitnessedDeadline::exact(Timestamp(20))),
    })]
}

#[verifier::spinoff_prover]
proof fn ten_frames()
    ensures admissible_cut(rows(), |id: u128| id,
        |d: WitnessedDeadline| d.instant().0 <= 20, 11),
{
    WitnessedDeadline::exact_instant(Timestamp(20));
    let id = |id: u128| id;
    let past = |d: WitnessedDeadline| d.instant().0 <= 20;
    let links = row_links(rows(), id);
    let order = seq![0usize];
    assert(links[0].begins_log && links[0].base == 1);
    assert(first_in(links, 1, Some(1)));
    assert(follows(links, Some(1), order)) by { reveal(follows); }
    assert(frontier::walked(links, 1, order));
    assert(frontier::last_end(links, order) == Some(10));
    assert(laws::released(rows()[0].1, past));
    assert forall|i: u64| 1 <= i < 11 implies #[trigger] laws::released_position(rows(), past, i) by {
        assert(rows()[0].1.extent.base <= i <= rows()[0].1.extent.end);
    }
    assert(released_range(rows(), past, 1, 11));
}

/// A lost reply, replacement writer, delayed comparison, early pass,
/// successful stronger pass, second loss and a retry at exact expiry.
#[verifier::spinoff_prover]
proof fn after_replacement() -> (history: Run)
    ensures
        history.slots.len() == 10,
        register(history, 7).collected == 7,
        register(history, 10).collected == 11,
        changed(history, 1), changed(history, 3), changed(history, 6), changed(history, 9),
        !changed(history, 2), !changed(history, 4), !changed(history, 5),
        !changed(history, 7), !changed(history, 8),
        !(history.slots[0] is Collect), !(history.slots[3] is Collect),
{
    hide(proposal);
    ten_frames();
    let first = Pass { observed: 1, entries: rows(), journal_lower: Timestamp(20),
        required: 7, archive_bound: 11, lower: Timestamp(20), upper: Timestamp(20),
        length: (600, 0), rate: 500 };
    let end = Timestamp(600_301_173);
    let early = Pass { observed: 4, required: 11, lower: Timestamp(600_301_172), upper: end, ..first };
    let stronger = Pass { lower: end, ..early };
    let stale = Pass { observed: 2, ..stronger };
    let next_end = Timestamp(1_200_602_326);
    let last = Pass { observed: 8, lower: next_end, upper: next_end, ..stronger };
    let slots = seq![
        Delivery::Carry { version: 2, nonce: 3, shape: head::HeadShape::Open,
            history: History { floor: 11, collected: 0, held: None } },
        Delivery::Collect(first),
        Delivery::Idle,
        Delivery::Carry { version: 7, nonce: 4, shape: head::HeadShape::Open,
            history: History { floor: 11, collected: 0, held: Some((7, WitnessedDeadline::exact(end))) } },
        Delivery::Collect(stale),
        Delivery::Collect(early),
        Delivery::Collect(stronger),
        Delivery::Idle,
        Delivery::Collect(stronger),
        Delivery::Collect(last),
    ];
    let run = Run { initial_nonce: 1, through: 0, slots };
    assert(clean(first) && clean(stronger));
    assert(lapse_deadline::covering_wait(first.length, first.rate) == 600_301_153);
    WitnessedDeadline::exact_instant(end);
    WitnessedDeadline::exact_instant(next_end);
    assert(register(run, 0).version == 1);
    assert(register(run, 1).floor == 11);
    comparison(run, 1, first);
    assert(register(run, 2).held == Some((7u64, WitnessedDeadline::exact(end))));
    assert(register(run, 2).collected == 0);
    assert(register(run, 3) == register(run, 2));
    assert(register(run, 4).nonce == 4 && register(run, 4).version == 7);
    delayed_delivery(run, 3, 4, stale);
    held_denies(run, 5, early, 7, WitnessedDeadline::exact(end));
    assert(register(run, 6) == register(run, 4));
    comparison(run, 6, stronger);
    assert(register(run, 7).collected == 7);
    assert(register(run, 7).held == Some((11u64, WitnessedDeadline::exact(next_end))));
    delayed_delivery(run, 6, 8, stronger);
    assert(register(run, 8) == register(run, 7));
    comparison(run, 9, last);
    assert(register(run, 10).collected == 11 && register(run, 10).held == None);
    assert(register(run, 9) == register(run, 8));
    assert(register(run, 10).version == 9);
    assert(changed(run, 1) && changed(run, 6) && changed(run, 9));
    run
}

/// The same stronger comparison certifies seven and arms eleven.
/// No other pair of slots could explain either answer.
proof fn exact_slots() {
    hide(register);
    hide(clean);
    hide(arm_at);
    let run = after_replacement();
    let a = receipt_origin(run, 7);
    let b = receipt_origin(run, 10);
    assert(changed(run, a.armed) && changed(run, a.released));
    assert(run.slots[a.armed] is Collect && run.slots[a.released] is Collect);
    assert(a.armed == 1 && a.released == 6);
    assert(changed(run, b.armed) && changed(run, b.released));
    assert(run.slots[b.armed] is Collect && run.slots[b.released] is Collect);
    assert(b.armed != a.armed);
    assert(b.armed == 6 && b.released == 9);
}

}
