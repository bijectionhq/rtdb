//! One scoped register over an arbitrary history of conditional deliveries.
//! The provider may reject a comparison even when bytes agree. A matched
//! tag must identify the bytes captured at the original read. No liveness,
//! tag generation rule, request order or reply delivery is assumed.

use super::{head_word as big_endian, restore, revision};
use vstd::prelude::*;

verus! {

type Image = Option<Seq<u8>>;

struct Write {
    read: int,
    before: Image,
    bytes: Seq<u8>,
    compare: bool,
}

// Count a cancelled, lost or duplicated RPC by its effects at storage.
// A slot can stutter for any reason, including a restart or timeout.
type History = Seq<Option<Write>>;

spec fn age(cell: Image) -> int {
    match cell {
        None => -1,
        Some(raw) => revision::number(raw),
    }
}

spec fn offered(before: Image, bytes: Seq<u8>) -> bool {
    &&& before matches Some(raw) ==> raw.len() >= 37
    &&& bytes.len() >= 37
    &&& revision::number(bytes) == age(before) + 1
}

spec fn applied(cell: Image, slot: Option<Write>) -> bool {
    slot matches Some(p) && p.compare && p.before == cell
}

spec fn apply(cell: Image, slot: Option<Write>) -> Image {
    if applied(cell, slot) { Some(slot->Some_0.bytes) } else { cell }
}

spec fn replay(h: History, n: int) -> Image
    recommends 0 <= n <= h.len(),
    decreases n,
{
    if n <= 0 { None } else { apply(replay(h, n - 1), h[n - 1]) }
}

spec fn won(h: History, i: int) -> bool
    recommends 0 <= i < h.len(),
{
    applied(replay(h, i), h[i])
}

/// A writer copies both the predecessor bytes and its tag at read time.
/// An offer must have passed stamp. It need not still match at delivery.
spec fn issued(h: History, i: int) -> bool
    recommends 0 <= i < h.len(),
{
    h[i] matches Some(p) ==> 0 <= p.read <= i
        && p.before == replay(h, p.read) && offered(p.before, p.bytes)
}

spec fn well_formed(h: History) -> bool {
    forall|i: int| 0 <= i < h.len() ==> #[trigger] issued(h, i)
}

proof fn step(h: History, i: int)
    requires well_formed(h), 0 <= i < h.len(),
    ensures
        won(h, i) ==> age(replay(h, i + 1)) == age(replay(h, i)) + 1,
        won(h, i) ==> (h[i] matches Some(p) && p.before == replay(h, i)
            && replay(h, i + 1) == Some(p.bytes)),
        !won(h, i) ==> replay(h, i + 1) == replay(h, i),
{
    assert(issued(h, i));
    reveal(replay);
}

proof fn order(h: History, earlier: int, later: int)
    requires well_formed(h), 0 <= earlier <= later <= h.len(),
    ensures
        age(replay(h, earlier)) <= age(replay(h, later)),
        age(replay(h, earlier)) == age(replay(h, later)) ==> replay(h, earlier) == replay(h, later),
    decreases later - earlier,
{
    if earlier < later {
        order(h, earlier, later - 1);
        step(h, later - 1);
    }
}

/// A cancellation counts as one write even if the public version and
/// every evidence byte return to their old values. No older comparison
/// survives it, including a second delivery of the cancellation itself.
proof fn no_crossing(h: History, change: int, later: int)
    requires
        well_formed(h), 0 <= change < later < h.len(), won(h, change),
        h[later] matches Some(p) && p.read <= change,
    ensures !won(h, later),
{
    assert(issued(h, later));
    let p = h[later]->Some_0;
    order(h, p.read, change);
    step(h, change);
    order(h, change + 1, later);
}

/// The exact-byte reply permits two competing senders of identical
/// proposals. It still identifies a unique installed change and its
/// predecessor. A different intervening write cannot yield that reply.
proof fn readback(h: History, seen: int, now: int, bytes: Seq<u8>) -> (slot: int)
    requires
        well_formed(h), 0 <= seen <= now <= h.len(), offered(replay(h, seen), bytes),
        replay(h, now) == Some(bytes),
    ensures
        seen <= slot < now, won(h, slot),
        replay(h, slot) == replay(h, seen), replay(h, slot + 1) == Some(bytes),
        forall|j: int| seen <= j < now && #[trigger] won(h, j) ==> slot == j,
    decreases now - seen,
{
    assert(seen < now);
    let i = now - 1;
    step(h, i);
    if won(h, i) {
        order(h, seen, i);
        assert forall|j: int| seen <= j < now && #[trigger] won(h, j) implies i == j by {
            if j < i {
                order(h, seen, j);
                step(h, j);
                order(h, j + 1, i);
            }
        };
        i
    } else {
        readback(h, seen, i, bytes)
    }
}

proof fn prefix(h: History, event: Option<Write>, n: int)
    requires 0 <= n <= h.len(),
    ensures replay(h.push(event), n) == replay(h, n),
    decreases n,
{
    reveal(replay);
    if n > 0 {
        prefix(h, event, n - 1);
        assert(h.push(event)[n - 1] == h[n - 1]);
    }
}

proof fn extend(h: History, event: Option<Write>)
    requires
        well_formed(h),
        event matches Some(p) ==> 0 <= p.read <= h.len()
            && p.before == replay(h, p.read) && offered(p.before, p.bytes),
    ensures well_formed(h.push(event)),
{
    let next = h.push(event);
    assert forall|i: int| 0 <= i < next.len() implies #[trigger] issued(next, i) by {
        if i < h.len() {
            assert(next[i] == h[i]);
            assert(issued(h, i));
        } else {
            assert(next[i] == event);
        }
        if let Some(p) = next[i] {
            prefix(h, event, p.read);
        }
    };
}

spec fn snapshot(raw: Option<&[u8]>) -> Image {
    match raw { Some(bytes) => Some(bytes@), None => None }
}

/// Append the production update at any delivery slot at or after its
/// original observation. The caller supplies the read, proposed bytes
/// and provider choice. The new revision is derived here.
fn prepare(
    before: Option<&[u8]>, bytes: &mut [u8],
    Ghost(h): Ghost<History>, Ghost(read): Ghost<int>, Ghost(compare): Ghost<bool>,
) -> (result: Result<(), revision::Failure>)
    requires well_formed(h), 0 <= read <= h.len(), snapshot(before) == replay(h, read),
    ensures
        result is Ok <==> revision::readable(before) && old(bytes)@.len() >= 37
            && revision::start(before) < u128::MAX,
        result is Ok ==> offered(snapshot(before), final(bytes)@),
        result is Ok ==> final(bytes)@.take(21) == old(bytes)@.take(21)
            && final(bytes)@.skip(37) == old(bytes)@.skip(37),
        result is Ok ==> well_formed(h.push(Some(Write {
            read, before: snapshot(before), bytes: final(bytes)@, compare,
        }))),
        result is Err ==> final(bytes)@ == old(bytes)@,
{
    proof {
        if let Some(raw) = before {
            if raw@.len() >= 37 { revision::bounds(raw@); }
        }
    }
    revision::stamp(before, bytes)?;
    proof {
        extend(h, Some(Write { read, before: snapshot(before), bytes: bytes@, compare }));
    }
    Ok(())
}

spec fn attempt(read: int, before: Image, bytes: Seq<u8>) -> Option<Write> {
    Some(Write { read, before, bytes, compare: true })
}

spec fn installs(h: History, lo: int, hi: int) -> int
    recommends 0 <= lo <= hi <= h.len(),
    decreases hi - lo,
{
    if hi <= lo { 0 }
    else { installs(h, lo, hi - 1) + if won(h, hi - 1) { 1int } else { 0int } }
}

/// The exact cost of any interval of deliveries includes every applied
/// write, regardless of lost replies, and no rejected or repeated send.
proof fn physical_cost(h: History, lo: int, hi: int)
    requires well_formed(h), 0 <= lo <= hi <= h.len(),
    ensures
        0 <= installs(h, lo, hi) <= hi - lo,
        age(replay(h, lo)) + installs(h, lo, hi) == age(replay(h, hi)),
        age(replay(h, hi)) <= u128::MAX,
        replay(h, hi) matches Some(bytes) ==> bytes.len() >= 37,
    decreases hi,
{
    if hi == 0 {
        reveal(replay);
    } else {
        let i = hi - 1;
        physical_cost(h, if lo == hi { i } else { lo }, i);
        step(h, i);
        if won(h, i) {
            assert(issued(h, i));
            revision::bounds(h[i]->Some_0.bytes);
        }
    }
}

/// A complete physical header exists at every ordinal. The contents
/// outside the revision can be arbitrary at this storage boundary.
spec fn at_age(raw: Seq<u8>, n: int) -> Seq<u8>
    recommends raw.len() >= 37, 0 <= n <= u128::MAX,
{
    let high = (n / 18446744073709551616) as u64;
    let low = (n % 18446744073709551616) as u64;
    raw.take(21) + big_endian::bytes(high) + big_endian::bytes(low) + raw.skip(37)
}

proof fn age_bytes(raw: Seq<u8>, n: int)
    requires raw.len() >= 37, 0 <= n <= u128::MAX,
    ensures
        at_age(raw, n).len() == raw.len(),
        at_age(raw, n).take(21) == raw.take(21),
        at_age(raw, n).skip(37) == raw.skip(37),
        revision::number(at_age(raw, n)) == n,
{
    let high = (n / 18446744073709551616) as u64;
    let low = (n % 18446744073709551616) as u64;
    let bytes = at_age(raw, n);
    assert(revision::ordinal(high, low) == n);
    assert(bytes.take(21) =~= raw.take(21));
    assert(bytes.skip(37) =~= raw.skip(37));
    assert(bytes.skip(21).take(8) =~= big_endian::bytes(high));
    assert(bytes.skip(29).take(8) =~= big_endian::bytes(low));
    big_endian::bytes_value(bytes.skip(21));
    big_endian::bytes_value(bytes.skip(29));
    big_endian::value_bytes(high);
    big_endian::value_bytes(low);
    big_endian::value_bytes(big_endian::value(bytes.skip(21)));
    big_endian::value_bytes(big_endian::value(bytes.skip(29)));
}

/// The history premise of the capacity theorem excludes no physical
/// starting header, including the last four revisions.
proof fn header_history(raw: Seq<u8>) -> (h: History)
    requires raw.len() >= 37,
    ensures
        well_formed(h), replay(h, h.len() as int) == Some(raw),
        h.len() == revision::number(raw) + 1,
    decreases revision::number(raw),
{
    revision::bounds(raw);
    let n = revision::number(raw);
    let h = if n == 0 {
        Seq::empty()
    } else {
        age_bytes(raw, n - 1);
        header_history(at_age(raw, n - 1))
    };
    let i = h.len() as int;
    let write = attempt(i, replay(h, i), raw);
    extend(h, write);
    let after = h.push(write);
    prefix(h, write, i);
    assert(after[i] == write);
    step(after, i);
    after
}

/// A successful comparison using the actual stamp operation. Its
/// payload, including any private wrapper, comes from the caller.
fn install(
    raw: &[u8], draft: &[u8], Ghost(h): Ghost<History>,
) -> (out: (Vec<u8>, Ghost<History>))
    requires
        raw@.len() >= 37, draft@.len() >= 37, revision::number(raw@) < u128::MAX,
        well_formed(h), replay(h, h.len() as int) == Some(raw@),
    ensures
        offered(Some(raw@), out.0@),
        out.0@.take(21) == draft@.take(21), out.0@.skip(37) == draft@.skip(37),
        well_formed(out.1@), out.1@.len() == h.len() + 1,
        replay(out.1@, out.1@.len() as int) == Some(out.0@),
        forall|i: int| 0 <= i <= h.len() ==> #[trigger] replay(out.1@, i) == replay(h, i),
        forall|i: int| 0 <= i < h.len() ==> #[trigger] out.1@[i] == h[i],
{
    let mut next = Vec::new();
    next.extend_from_slice(draft);
    assert(next@ =~= draft@);
    let ok = prepare(Some(raw), &mut next, Ghost(h), Ghost(h.len() as int), Ghost(true));
    assert(ok is Ok);
    let ghost event = attempt(h.len() as int, Some(raw@), next@);
    let ghost after = h.push(event);
    proof {
        assert forall|i: int| 0 <= i <= h.len() implies #[trigger] replay(after, i) == replay(h, i) by {
            prefix(h, event, i);
        }
        assert(after[h.len() as int] == event);
        step(after, h.len() as int);
    }
    (next, Ghost(after))
}

/// Any route has claim, one or more writer installs, Park, then
/// exposure. The caller supplies the payloads. Only the two external
/// comparisons leave the working version unchanged.
fn restore_budget(
    base: &[u8], version: u64, through: u64, drafts: &[Vec<u8>], Ghost(h): Ghost<History>,
) -> (out: Option<(Vec<u8>, u64, Ghost<History>)>)
    requires
        base@.len() >= 37, drafts@.len() >= 4,
        forall |i: int| 0 <= i < drafts@.len() ==> #[trigger] drafts@[i]@.len() >= 37,
        well_formed(h), replay(h, h.len() as int) == Some(base@),
    ensures
        out is Some <==> {
            &&& revision::number(base@) + drafts@.len() <= u128::MAX
            &&& version + drafts@.len() - 2 <= u64::MAX
            &&& through + 1 < u64::MAX
        },
        out matches Some((raw, v, trace)) ==> {
            &&& v == version + drafts@.len() - 2
            &&& revision::number(raw@) == revision::number(base@) + drafts@.len()
            &&& well_formed(trace@) && trace@.len() == h.len() + drafts@.len()
            &&& trace@.take(h.len() as int) == h
            &&& replay(trace@, trace@.len() as int) == Some(raw@)
            &&& installs(trace@, h.len() as int, trace@.len() as int) == drafts@.len()
        },
{
    let mut raw = Vec::new();
    raw.extend_from_slice(base);
    assert(raw@ =~= base@);
    let mut trace = Ghost(h);
    let mut v = version;
    let n = drafts.len();
    let mut i = 0usize;
    proof { revision::bounds(base@); }
    while i < n
        invariant
            0 <= i <= n, n == drafts@.len(), n >= 4,
            forall |j: int| 0 <= j < n ==> #[trigger] drafts@[j]@.len() >= 37,
            raw@.len() >= 37, revision::number(raw@) == revision::number(base@) + i,
            revision::number(raw@) <= u128::MAX,
            v == version + (if i == 0 { 0int } else if i == n { i - 2 } else { i - 1 }),
            i > 0 ==> through + 1 < u64::MAX,
            1 <= i <= n - 2 ==> v < u64::MAX && revision::number(raw@) + 2 <= u128::MAX,
            i == n - 1 ==> revision::number(raw@) < u128::MAX,
            well_formed(trace@), trace@.len() == h.len() + i,
            replay(trace@, trace@.len() as int) == Some(raw@),
            replay(trace@, h.len() as int) == Some(base@),
            forall |j: int| 0 <= j < h.len() ==> #[trigger] trace@[j] == h[j],
        decreases n - i,
    {
        if i == 0 {
            if !restore::claim_room(&raw, version, through) { return None; }
        } else if i < n - 2 {
            if !restore::wake_room(v, through) || !restore::seal_room(&raw, None) { return None; }
            v += 1;
        } else if i == n - 2 {
            let ready = restore::seal_room(&raw, Some((through + 1, through + 1)));
            assert(ready);
            v += 1;
        }
        let (next, history) = install(&raw, &drafts[i], trace);
        raw = next;
        trace = history;
        i += 1;
    }
    proof {
        assert(trace@.take(h.len() as int) =~= h);
        physical_cost(trace@, h.len() as int, trace@.len() as int);
    }
    Some((raw, v, trace))
}

/// Birth, a claim, cancellation, then a late delivery of that same claim.
/// If cancellation reinstalls the old object literally, exact content
/// comparison permits the delayed claim to resurrect the private wrapper.
proof fn delayed_claim(base: Seq<u8>, claim: Seq<u8>, cancelled: Seq<u8>)
    requires offered(None, base), offered(Some(base), claim), offered(Some(claim), cancelled),
{
    let birth = attempt(0, None, base);
    let acquire = attempt(1, Some(base), claim);
    let release = attempt(2, Some(claim), cancelled);
    let h = seq![birth, acquire, release, acquire];
    let wrong = seq![birth, acquire, attempt(2, Some(claim), base), acquire];
    reveal_with_fuel(replay, 6);
    assert(replay(h, 1) == Some(base));
    assert(replay(h, 2) == Some(claim));
    assert(replay(h, 3) == Some(cancelled));
    assert(well_formed(h)) by {
        assert forall|i: int| 0 <= i < h.len() implies #[trigger] issued(h, i) by {
            assert(i == 0 || i == 1 || i == 2 || i == 3);
        };
    };
    no_crossing(h, 2, 3);
    assert(replay(h, 4) == Some(cancelled));
    assert(!issued(wrong, 2));
    assert(won(wrong, 3));
    assert(replay(wrong, 4) == Some(claim));
}

proof fn frame_after_stamp(
    draft: Seq<u8>, staged: Seq<u8>, retry: Seq<u8>, epoch: u64,
    base: Seq<u8>, working: Seq<u8>, original: Seq<u8>,
)
    requires
        original.len() == 16, retry.len() == 32, base.len() <= u32::MAX,
        draft == restore::frame(original, retry, epoch, base, working),
        draft.take(21) == staged.take(21), draft.skip(37) == staged.skip(37), draft.len() == staged.len(),
    ensures
        staged == restore::frame(staged.subrange(21, 37), retry, epoch, base, working),
        restore::fits(staged),
        staged.subrange(37, 69) == retry,
        super::big_endian::value(staged.skip(69)) == epoch,
        staged.skip(81).take(restore::length(staged.skip(77)) as int) == base,
        staged.skip(81).skip(restore::length(staged.skip(77)) as int) == working,
{
    restore::recover(original, retry, epoch, base, working);
    let stamp = staged.subrange(21, 37);
    let expected = restore::frame(stamp, retry, epoch, base, working);
    restore::recover(stamp, retry, epoch, base, working);
    assert(expected.skip(37) =~= draft.skip(37));
    assert(expected =~= staged) by {
        assert forall|i: int| 0 <= i < staged.len() implies expected[i] == staged[i] by {
            if i < 21 {
                assert(staged.take(21)[i] == staged[i]);
            } else if i < 37 {
                assert(stamp[i - 21] == staged[i]);
            } else {
                assert(staged.skip(37)[i - 37] == staged[i]);
            }
        };
    };
}

/// The cancellation path in isolation costs two revisions. Admission
/// also has to budget for success. All public fields except the
/// physical generation survive a cancellation.
fn claim_round(base: &[u8], retry: [u8; 32], epoch: u64) -> (out: (Vec<u8>, Vec<u8>))
    requires
        37 <= base@.len() <= u32::MAX, 81 + 2 * base@.len() <= isize::MAX,
        !restore::wrapped(base@), revision::number(base@) + 2 <= u128::MAX,
    ensures
        offered(Some(base@), out.0@), offered(Some(out.0@), out.1@),
        out.1@.len() == base@.len(), !restore::wrapped(out.1@),
        out.1@.take(21) == base@.take(21), out.1@.skip(37) == base@.skip(37),
        revision::number(out.1@) == revision::number(base@) + 2,
{
    let pending = restore::PendingRestore { retry, predecessor_epoch: epoch, base, working: base };
    let empty = [0u8; 16];
    let Some(mut staged) = restore::encode(empty, &pending) else {
        assert(false); return (Vec::new(), Vec::new());
    };
    let ghost draft = staged@;
    let Ok(()) = revision::stamp(Some(base), &mut staged) else { assert(false); return (staged, Vec::new()); };
    proof {
        frame_after_stamp(draft, staged@, retry@, epoch, base@, base@, empty@);
    }
    let Some(current) = restore::decode(&staged) else { assert(false); return (staged, Vec::new()); };
    assert(current.base@ == current.working@);
    assert(current.retry@ == retry@);
    assert(current.predecessor_epoch == epoch);
    let Some(untouched) = restore::unstarted(&staged) else { assert(false); return (staged, Vec::new()); };
    let mut released = Vec::new();
    released.extend_from_slice(untouched);
    assert(released@ =~= base@);
    let Ok(()) = revision::stamp(Some(&staged), &mut released) else { assert(false); return (staged, released); };
    assert(restore::RESTORE_TAG@.len() == 21);
    (staged, released)
}

/// Exercise the production encoders, revision update, pending reader
/// and exact base copy for every well-sized public object and turn.
fn claim_and_cancel(base: &[u8], retry: [u8; 32], epoch: u64) -> (released: Vec<u8>)
    requires
        37 <= base@.len() <= u32::MAX, 81 + 2 * base@.len() <= isize::MAX,
        !restore::wrapped(base@),
    ensures
        !restore::wrapped(released@),
        released@.take(21) == base@.take(21), released@.skip(37) == base@.skip(37),
        revision::number(released@) == 2,
{
    let mut initial = Vec::new();
    initial.extend_from_slice(base);
    assert(initial@ =~= base@);
    let Ok(()) = revision::stamp(None, &mut initial) else { assert(false); return initial; };
    assert(restore::RESTORE_TAG@.len() == 21);
    let (staged, released) = claim_round(&initial, retry, epoch);
    let (again, rebound) = claim_round(&released, retry, epoch);
    proof {
        delayed_claim(initial@, staged@, released@);
        delayed_release(initial@, staged@, released@, again@, rebound@);
    }
    released
}

/// A release observed under the original tag remains ineffective after
/// a second claim, even when both retry and predecessor epoch repeat.
proof fn delayed_release(
    base: Seq<u8>, claim: Seq<u8>, released: Seq<u8>, again: Seq<u8>, rebound: Seq<u8>,
)
    requires
        offered(None, base), offered(Some(base), claim), offered(Some(claim), released),
        offered(Some(released), again), offered(Some(again), rebound),
{
    let birth = attempt(0, None, base);
    let acquire = attempt(1, Some(base), claim);
    let cancel = attempt(2, Some(claim), released);
    let retry = attempt(3, Some(released), again);
    let h = seq![birth, acquire, cancel, retry, cancel];
    reveal_with_fuel(replay, 6);
    assert(replay(h, 4) == Some(again));
    assert(well_formed(h)) by {
        assert forall|i: int| 0 <= i < h.len() implies #[trigger] issued(h, i) by {
            assert(i == 0 || i == 1 || i == 2 || i == 3 || i == 4);
        };
    };
    no_crossing(h, 2, 4);
    assert(!won(h, 4));
    assert(replay(h, 5) == Some(again));
    // Re-reading a fresh tag for the old caller makes even a completely
    // valid, monotone comparison erase the new registration.
    let reloaded = attempt(4, Some(again), rebound);
    let wrong = seq![birth, acquire, cancel, retry, reloaded];
    assert(well_formed(wrong)) by {
        assert forall|i: int| 0 <= i < wrong.len() implies #[trigger] issued(wrong, i) by {
            assert(i == 0 || i == 1 || i == 2 || i == 3 || i == 4);
        };
    };
    assert(won(wrong, 4));
    assert(replay(wrong, 5) == Some(rebound));
    assert(replay(h, 5) != replay(wrong, 5));
}

/// The opaque provider input has exactly the retry, predecessor epoch
/// and physical generation read from the immutable base.
proof fn binding(held: restore::PendingRestore<'_>, input: Seq<u8>)
    requires held.base@.len() >= 37, restore::matches_turn(held, input),
    ensures
        input.len() == 56,
        input.take(32) == held.retry@,
        big_endian::value(input.skip(32)) == held.predecessor_epoch,
        revision::ordinal(big_endian::value(input.skip(40)), big_endian::value(input.skip(48)))
            == revision::number(held.base@),
{
    big_endian::value_bytes(held.predecessor_epoch);
    assert(input.take(32) =~= held.retry@);
    assert(input.skip(32).take(8) =~= big_endian::bytes(held.predecessor_epoch));
    assert(input.skip(40).take(8) =~= held.base@.skip(21).take(8));
    assert(input.skip(48).take(8) =~= held.base@.skip(29).take(8));
}

/// Re-read an arbitrary retained working edit after a crash. The
/// register may have advanced any number of times since either base
/// was acquired. No request crossing a release can use the new claim.
fn reservation<I>(
    first: &restore::PendingRestore<'_>, later: &restore::PendingRestore<'_>,
    Ghost(project): Ghost<spec_fn(Seq<u8>) -> I>,
    Ghost(answer): Ghost<spec_fn(I, Seq<u8>) -> bool>,
) -> (out: (bool, bool))
    requires
        first.base@.len() >= 37, later.base@.len() >= 37,
        first.retry@ == later.retry@, first.predecessor_epoch == later.predecessor_epoch,
    ensures
        out.0,
        out.1 <==> first.base@.subrange(21, 37) == later.base@.subrange(21, 37),
        revision::number(first.base@) != revision::number(later.base@) ==> !out.1,
        ({
            let request = restore::ticket(first.retry@, first.predecessor_epoch, first.base@);
            answer(project(first.base@), request) == out.0 && answer(project(later.base@), request) == out.1
                && !out.1
        }) ==> project(first.base@) != project(later.base@),
{
    let Some(input) = restore::issue(first) else { assert(false); return (false, false); };
    let before = restore::owns(Some(first), Some(&input), true);
    let after = restore::owns(Some(later), Some(&input), true);
    proof {
        binding(*first, input@);
        if after {
            binding(*later, input@);
            assert(input@.skip(40) =~= first.base@.subrange(21, 37));
            assert(input@.skip(40) =~= later.base@.subrange(21, 37));
        }
    }
    (before, after)
}

/// A winner after the first base invalidates the first turn for
/// every subsequent base in this register lifetime.
proof fn no_rebinding(
    h: History, earlier: int, change: int, later: int,
    first: restore::PendingRestore<'_>, next: restore::PendingRestore<'_>, input: Seq<u8>,
)
    requires
        well_formed(h), 0 <= earlier <= change < later <= h.len(), won(h, change),
        replay(h, earlier) == Some(first.base@), replay(h, later) == Some(next.base@),
        restore::matches_turn(first, input),
    ensures !restore::matches_turn(next, input),
{
    order(h, earlier, change);
    step(h, change);
    order(h, change + 1, later);
    if restore::matches_turn(next, input) {
        binding(first, input);
        binding(next, input);
    }
}

/// The release gate reads the same byte ranges as the working and
/// public selectors. Even equal-length heads need full comparison.
fn untouched(write: [u8; 16], pending: &restore::PendingRestore<'_>) -> (out: Option<bool>)
    ensures
        out is Some <==> pending.base@.len() <= u32::MAX
            && 81 + pending.base@.len() + pending.working@.len() <= isize::MAX,
        out matches Some(allowed) ==> allowed == (pending.base@ == pending.working@),
{
    let stored = restore::encode(write, pending)?;
    proof {
        restore::recover(write@, pending.retry@, pending.predecessor_epoch, pending.base@, pending.working@);
    }
    let base = restore::unstarted(&stored);
    if let Some(selected) = base {
        assert(selected@ == pending.base@);
    }
    Some(base.is_some())
}

} // verus!
