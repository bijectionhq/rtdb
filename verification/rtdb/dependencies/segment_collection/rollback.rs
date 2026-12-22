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
/// exposure, and leaves the version of the End. The caller supplies the payloads. Only the two external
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
            &&& version + drafts@.len() - 1 <= u64::MAX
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
            1 <= i <= n - 2 ==> v + 2 <= u64::MAX && revision::number(raw@) + 2 <= u128::MAX,
            i == n - 1 ==> revision::number(raw@) < u128::MAX,
            n - 1 <= i ==> v < u64::MAX,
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

pub(super) proof fn frame_after_stamp(
    draft: Seq<u8>, staged: Seq<u8>, retry: Seq<u8>,
    base: Seq<u8>, working: Seq<u8>, original: Seq<u8>,
)
    requires
        original.len() == 16, retry.len() == 32, 0 < base.len() <= u32::MAX, 0 < working.len(),
        draft == restore::frame(original, retry, base, working),
        draft.take(21) == staged.take(21), draft.skip(37) == staged.skip(37), draft.len() == staged.len(),
    ensures
        staged == restore::frame(staged.subrange(21, 37), retry, base, working),
        restore::fits(staged),
        staged.subrange(37, 69) == retry,
        restore::original(staged) == base,
        restore::current(staged) == working,
        base == working ==> staged.skip(73) == base,
{
    reveal(restore::frame);
    restore::recover(original, retry, base, working);
    let stamp = staged.subrange(21, 37);
    let expected = restore::frame(stamp, retry, base, working);
    restore::recover(stamp, retry, base, working);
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

/// Even ordinals are public. The following odd ordinal stores a claim
/// with that exact public value in both views. All rounds reuse one
/// retry and epoch, with no logical head change.
#[verifier::opaque]
spec fn cycle_image(raw: Seq<u8>, retry: Seq<u8>, i: int) -> Seq<u8> {
    if i % 2 == 0 {
        at_age(raw, i)
    } else {
        let base = at_age(raw, i - 1);
        let draft = restore::frame(raw.subrange(21, 37), retry, base, base);
        at_age(draft, i)
    }
}

spec fn admissible_base(raw: Seq<u8>, retry: Seq<u8>) -> bool {
    &&& 37 <= raw.len() <= u32::MAX
    &&& 73 + raw.len() <= isize::MAX
    &&& !restore::wrapped(raw)
    &&& retry.len() == 32
}

proof fn cycle_shape(raw: Seq<u8>, retry: Seq<u8>, i: int)
    requires admissible_base(raw, retry), 0 <= i <= u128::MAX - 3,
    ensures ({
        let bytes = cycle_image(raw, retry, i);
        &&& bytes.len() >= 37
        &&& revision::number(bytes) == i
        &&& if i % 2 == 0 {
            &&& !restore::wrapped(bytes)
            &&& bytes.len() == raw.len()
            &&& bytes.take(21) == raw.take(21)
            &&& bytes.skip(37) == raw.skip(37)
        } else {
            let base = cycle_image(raw, retry, i - 1);
            &&& revision::number(base) + 4 <= u128::MAX
            &&& restore::fits(bytes)
            &&& bytes == restore::frame(bytes.subrange(21, 37), retry, base, base)
            &&& restore::original(bytes) == base
            &&& restore::current(bytes) == base
        }
    }),
{
    reveal(cycle_image);
    if i % 2 == 0 {
        age_bytes(raw, i);
        restore::same_prefix(raw, at_age(raw, i));
    } else {
        assert((i - 1) % 2 == 0 && i + 3 <= u128::MAX);
        age_bytes(raw, i - 1);
        let base = at_age(raw, i - 1);
        let stamp = raw.subrange(21, 37);
        let draft = restore::frame(stamp, retry, base, base);
        restore::recover(stamp, retry, base, base);
        age_bytes(draft, i);
        frame_after_stamp(draft, at_age(draft, i), retry, base, base, stamp);
    }
}

spec fn cycles(raw: Seq<u8>, retry: Seq<u8>, rounds: int) -> History {
    Seq::new((2 * rounds + 1) as nat, |i: int|
        attempt(i, if i == 0 { None } else { Some(cycle_image(raw, retry, i - 1)) },
            cycle_image(raw, retry, i)))
}

proof fn cycle_ordinal(raw: Seq<u8>, retry: Seq<u8>, i: int)
    requires admissible_base(raw, retry), 0 <= i <= u128::MAX - 3,
    ensures
        cycle_image(raw, retry, i).len() >= 37,
        revision::number(cycle_image(raw, retry, i)) == i,
{
    cycle_shape(raw, retry, i);
}

proof fn cycle_slot(raw: Seq<u8>, retry: Seq<u8>, rounds: int, i: int)
    requires
        admissible_base(raw, retry), 0 <= i <= 2 * rounds, 2 * rounds + 3 <= u128::MAX,
    ensures ({
        let h = cycles(raw, retry, rounds);
        &&& issued(h, i)
        &&& won(h, i)
        &&& replay(h, i + 1) == Some(cycle_image(raw, retry, i))
    }),
    decreases i,
{
    let h = cycles(raw, retry, rounds);
    cycle_ordinal(raw, retry, i);
    if i > 0 {
        cycle_slot(raw, retry, rounds, i - 1);
        cycle_ordinal(raw, retry, i - 1);
    }
    let bytes = cycle_image(raw, retry, i);
    assert(0 <= i < h.len());
    assert(h[i] == attempt(i, replay(h, i), bytes));
    assert(offered(replay(h, i), bytes));
    reveal(replay);
}

/// A complete history from birth, without assuming that a cancellation
/// or repeated claim was reachable.
proof fn cycle_history(raw: Seq<u8>, retry: Seq<u8>, rounds: int)
    requires admissible_base(raw, retry), 0 <= rounds, 2 * rounds + 3 <= u128::MAX,
    ensures well_formed(cycles(raw, retry, rounds)),
{
    let h = cycles(raw, retry, rounds);
    assert forall |i: int| 0 <= i < h.len() implies #[trigger] issued(h, i) by {
        cycle_slot(raw, retry, rounds, i);
    }
}

proof fn repeated_delivery(h: History, at: int)
    requires well_formed(h), 0 <= at < h.len(), won(h, at),
    ensures
        well_formed(h.push(h[at])),
        !applied(replay(h, h.len() as int), h[at]),
{
    let q = h[at];
    assert(issued(h, at));
    extend(h, q);
    let delayed = h.push(q);
    prefix(h, q, at);
    prefix(h, q, h.len() as int);
    assert(delayed[at] == q && delayed[h.len() as int] == q);
    no_crossing(delayed, at, h.len() as int);
}

proof fn public_shape(raw: Seq<u8>, retry: Seq<u8>, k: int)
    requires admissible_base(raw, retry), 0 <= k, 2 * k + 3 <= u128::MAX,
    ensures ({
        let base = cycle_image(raw, retry, 2 * k);
        &&& admissible_base(base, retry)
        &&& base.take(21) == raw.take(21)
        &&& base.skip(37) == raw.skip(37)
        &&& restore::prior(base) == restore::prior(raw)
        &&& revision::number(base) == 2 * k
    }),
{
    cycle_shape(raw, retry, 2 * k);
    reveal(super::evidence::encoded_epoch);
    assert((2 * k) % 2 == 0);
}

/// One request, applied immediately or delivered again after any
/// positive number of round trips. Both deliveries use the same
/// comparison and a provider willing to apply it on exact equality.
proof fn public_probe(raw: Seq<u8>, retry: Seq<u8>, i: int, j: int)
    requires admissible_base(raw, retry), 0 <= i < j, 2 * j + 3 <= u128::MAX,
    ensures ({
        let h = cycles(raw, retry, j);
        let q = h[2 * i + 1];
        let first = cycle_image(raw, retry, 2 * i);
        let later = cycle_image(raw, retry, 2 * j);
        &&& first.take(21) == later.take(21)
        &&& first.skip(37) == later.skip(37)
        &&& well_formed(h.push(q))
        &&& applied(Some(first), q)
        &&& !applied(Some(later), q)
    }),
{
    let h = cycles(raw, retry, j);
    let at = 2 * i + 1;
    cycle_history(raw, retry, j);
    public_shape(raw, retry, i);
    public_shape(raw, retry, j);
    cycle_slot(raw, retry, j, 2 * i);
    cycle_slot(raw, retry, j, at);
    cycle_slot(raw, retry, j, 2 * j);
    assert(h.len() == 2 * j + 1);
    repeated_delivery(h, at);
}

/// Preserve only the first delivery and a later replay of that very
/// request. A representation may store its answer in the provider's
/// tag, the register, or both.
spec fn exact_probe<T>(
    raw: Seq<u8>, retry: Seq<u8>, i: int, j: int,
    project: spec_fn(Seq<u8>) -> T, answer: spec_fn(T, Option<Write>) -> bool,
) -> bool {
    let q = cycles(raw, retry, j)[2 * i + 1];
    let x = cycle_image(raw, retry, 2 * i);
    let y = cycle_image(raw, retry, 2 * j);
    &&& answer(project(x), q) == applied(Some(x), q)
    &&& answer(project(y), q) == applied(Some(y), q)
}

spec fn public_states<T>(
    raw: Seq<u8>, retry: Seq<u8>, rounds: int, project: spec_fn(Seq<u8>) -> T,
) -> Set<T> {
    vstd::set_lib::set_int_range(0, rounds + 1).map(|k: int| project(cycle_image(raw, retry, 2 * k)))
}

proof fn public_count<T>(
    raw: Seq<u8>, retry: Seq<u8>, rounds: int,
    project: spec_fn(Seq<u8>) -> T, answer: spec_fn(T, Option<Write>) -> bool,
)
    requires
        admissible_base(raw, retry), 0 <= rounds, 2 * rounds + 3 <= u128::MAX,
        forall |i: int, j: int| 0 <= i < j <= rounds ==>
            #[trigger] exact_probe(raw, retry, i, j, project, answer),
    ensures public_states(raw, retry, rounds, project).len() == rounds + 1,
{
    let domain = vstd::set_lib::set_int_range(0, rounds + 1);
    let f = |k: int| project(cycle_image(raw, retry, 2 * k));
    vstd::set_lib::lemma_int_range(0, rounds + 1);
    assert forall |a: int, b: int| domain.to_iset().contains(a) && domain.to_iset().contains(b)
        && #[trigger] f(a) == #[trigger] f(b) implies a == b by {
        assert(domain.contains(a) && domain.contains(b));
        if a < b {
            public_probe(raw, retry, a, b);
            assert(exact_probe(raw, retry, a, b, project, answer));
        } else if b < a {
            public_probe(raw, retry, b, a);
            assert(exact_probe(raw, retry, b, a, project, answer));
        }
    }
    assert(domain.injective_on(f));
    vstd::set_lib::lemma_map_size(domain, domain.map(f), f);
}


spec fn ordinal_probe(k: int, q: Option<Write>) -> bool {
    q matches Some(write) && write.compare && age(write.before) == 2 * k
}

/// With a four-comparison admission rule, there are exactly
/// 2^127 - 1 public states in this language, counting the birth.
/// Dividing the revision by two attains the lower bound here.
proof fn returning_states(raw: Seq<u8>, retry: Seq<u8>)
    requires admissible_base(raw, retry),
    ensures ({
        let last = i128::MAX as int - 1;
        let rank = |bytes: Seq<u8>| revision::number(bytes) / 2;
        let decide = |k: int, q: Option<Write>| ordinal_probe(k, q);
        &&& 2 * last + 3 == u128::MAX
        &&& well_formed(cycles(raw, retry, last))
        &&& forall |k: int| 0 <= k <= last ==>
            #[trigger] rank(cycle_image(raw, retry, 2 * k)) == k
                && restore::prior(cycle_image(raw, retry, 2 * k)) == restore::prior(raw)
        &&& forall |i: int, j: int| 0 <= i < j <= last ==>
            #[trigger] exact_probe(raw, retry, i, j, rank, decide)
        &&& public_states(raw, retry, last, rank).len() == i128::MAX
    }),
{
    let last = i128::MAX as int - 1;
    let rank = |bytes: Seq<u8>| revision::number(bytes) / 2;
    let decide = |k: int, q: Option<Write>| ordinal_probe(k, q);
    cycle_history(raw, retry, last);
    assert forall |k: int| 0 <= k <= last implies
        #[trigger] rank(cycle_image(raw, retry, 2 * k)) == k
            && restore::prior(cycle_image(raw, retry, 2 * k)) == restore::prior(raw) by {
        public_shape(raw, retry, k);
    }
    assert forall |i: int, j: int| 0 <= i < j <= last implies
        #[trigger] exact_probe(raw, retry, i, j, rank, decide) by {
        public_probe(raw, retry, i, j);
        let x = cycle_image(raw, retry, 2 * i);
        let y = cycle_image(raw, retry, 2 * j);
        let q = cycles(raw, retry, j)[2 * i + 1];
        cycle_ordinal(raw, retry, 2 * i);
        cycle_ordinal(raw, retry, 2 * j);
        assert(rank(x) == i && rank(y) == j);
        assert(applied(Some(x), q));
        assert(decide(i, q));
        assert(!decide(j, q));
    }
    public_count(raw, retry, last, rank, decide);
}

/// The cancellation path in isolation costs two revisions. Admission
/// also has to budget for success. All public fields except the
/// physical generation survive a cancellation.
fn claim_round(base: &[u8], retry: [u8; 32]) -> (out: (Vec<u8>, Vec<u8>))
    requires
        37 <= base@.len() <= u32::MAX, 73 + base@.len() <= isize::MAX,
        !restore::wrapped(base@), revision::number(base@) + 2 <= u128::MAX,
    ensures
        offered(Some(base@), out.0@), offered(Some(out.0@), out.1@),
        out.0@ == restore::frame(out.0@.subrange(21, 37), retry@, base@, base@),
        out.0@.len() == 73 + base@.len(), out.0@.skip(73) == base@,
        out.1@.len() == base@.len(), !restore::wrapped(out.1@),
        out.1@.take(21) == base@.take(21), out.1@.skip(37) == base@.skip(37),
        revision::number(out.1@) == revision::number(base@) + 2,
{
    let pending = restore::PendingRestore { retry, base, working: base };
    let empty = [0u8; 16];
    let Some(mut staged) = restore::encode(empty, &pending) else {
        assert(false); return (Vec::new(), Vec::new());
    };
    let ghost draft = staged@;
    let Ok(()) = revision::stamp(Some(base), &mut staged) else { assert(false); return (staged, Vec::new()); };
    proof {
        frame_after_stamp(draft, staged@, retry@, base@, base@, empty@);
        assert(staged@.skip(73) == base@);
    }
    let Some(current) = restore::decode(&staged) else { assert(false); return (staged, Vec::new()); };
    assert(current.base@ == current.working@);
    assert(current.retry@ == retry@);
    assert(current.base@ == base@);
    let Some(untouched) = restore::unstarted(&staged) else { assert(false); return (staged, Vec::new()); };
    let mut released = Vec::new();
    released.extend_from_slice(untouched);
    assert(released@ =~= base@);
    let Ok(()) = revision::stamp(Some(&staged), &mut released) else { assert(false); return (staged, released); };
    proof { restore::same_prefix(base@, released@); }
    (staged, released)
}

proof fn stamp_exact(raw: Seq<u8>)
    requires raw.len() >= 37,
    ensures at_age(raw, revision::number(raw)) == raw,
{
    let high = big_endian::value(raw.skip(21));
    let low = big_endian::value(raw.skip(29));
    let n = revision::number(raw);
    assert(n / 18446744073709551616 == high);
    assert(n % 18446744073709551616 == low);
    big_endian::bytes_value(raw.skip(21));
    big_endian::bytes_value(raw.skip(29));
    assert(at_age(raw, n) =~= raw);
}

proof fn same_stamp(x: Seq<u8>, y: Seq<u8>)
    requires
        x.len() >= 37, y.len() >= 37,
        x.take(21) == y.take(21), x.skip(37) == y.skip(37),
        revision::number(x) == revision::number(y),
    ensures x == y,
{
    stamp_exact(x);
    stamp_exact(y);
}

proof fn unique_claim(x: Seq<u8>, y: Seq<u8>, retry: Seq<u8>, base: Seq<u8>)
    requires
        x.len() >= 37, y.len() >= 37, revision::number(x) == revision::number(y),
        retry.len() == 32, 0 < base.len() <= u32::MAX,
        x == restore::frame(x.subrange(21, 37), retry, base, base),
        y == restore::frame(y.subrange(21, 37), retry, base, base),
    ensures x == y,
{
    reveal(restore::frame);
    let a = x.subrange(21, 37);
    let b = y.subrange(21, 37);
    restore::recover(a, retry, base, base);
    restore::recover(b, retry, base, base);
    assert(x.take(21) =~= y.take(21));
    assert(x.skip(37) =~= y.skip(37));
    same_stamp(x, y);
}

/// Executing the production admission, frame, stamp, readback and
/// cancellation on any even entry yields precisely the next two
/// entries. The final public entry has no further claim.
fn cycle_round(
    base: &[u8], retry: [u8; 32], version: u64, through: u64,
    Ghost(raw): Ghost<Seq<u8>>, Ghost(k): Ghost<int>,
) -> (out: Option<(Vec<u8>, Vec<u8>)>)
    requires
        admissible_base(raw, retry@), 0 <= k, 2 * k + 3 <= u128::MAX,
        base@ == cycle_image(raw, retry@, 2 * k),
        0 < restore::prior(raw) <= version, version + 3 <= u64::MAX, through + 1 < u64::MAX,
    ensures
        out is Some <==> 2 * (k + 1) + 3 <= u128::MAX,
        out matches Some((claimed, released)) ==> {
            &&& claimed@ == cycle_image(raw, retry@, 2 * k + 1)
            &&& released@ == cycle_image(raw, retry@, 2 * k + 2)
        },
{
    proof {
        public_shape(raw, retry@, k);
    }
    if !restore::claim_room(base, version, through) { return None; }
    let (claimed, released) = claim_round(base, retry);
    proof {
        assert(2 * k + 5 <= u128::MAX);
        let x = cycle_image(raw, retry@, 2 * k + 1);
        let y = cycle_image(raw, retry@, 2 * k + 2);
        cycle_shape(raw, retry@, 2 * k + 1);
        public_shape(raw, retry@, k + 1);
        assert(y == cycle_image(raw, retry@, 2 * (k + 1)));
        assert((2 * k + 1) % 2 == 1);
        assert(x == restore::frame(x.subrange(21, 37), retry@, base@, base@));
        unique_claim(x, claimed@, retry@, base@);
        same_stamp(y, released@);
    }
    Some((claimed, released))
}

/// Exercise the production encoders, revision update, pending reader
/// and exact base copy for every well-sized public object and turn.
fn claim_and_cancel(base: &[u8], retry: [u8; 32]) -> (released: Vec<u8>)
    requires
        37 <= base@.len() <= u32::MAX, 73 + base@.len() <= isize::MAX,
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
    proof { restore::same_prefix(base@, initial@); }
    let (staged, released) = claim_round(&initial, retry);
    let (again, rebound) = claim_round(&released, retry);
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
pub(super) proof fn binding(held: restore::PendingRestore<'_>, input: Seq<u8>)
    requires restore::matches_turn(held, input),
    ensures
        input.len() == 56,
        input.take(32) == held.retry@,
        big_endian::value(input.skip(32)) == restore::prior(held.base@),
        revision::ordinal(big_endian::value(input.skip(40)), big_endian::value(input.skip(48)))
            == revision::number(held.base@),
{
    reveal(super::evidence::encoded_epoch);
    assert(input.take(32) =~= held.retry@);
    assert(input.skip(32).take(8) =~= held.base@.skip(37).take(8));
    assert(input.skip(40).take(8) =~= held.base@.skip(21).take(8));
    assert(input.skip(48).take(8) =~= held.base@.skip(29).take(8));
}

/// Re-read an arbitrary retained working edit after a crash. The
/// register may have advanced any number of times since either base
/// was acquired. No request crossing a release can use the new claim.
fn reservation<I>(
    first: &restore::PendingRestore<'_>, later: &restore::PendingRestore<'_>,
    Ghost(project): Ghost<spec_fn(Seq<u8>, Seq<u8>) -> I>,
    Ghost(answer): Ghost<spec_fn(I, Seq<u8>) -> bool>,
) -> (out: (bool, bool))
    requires
        restore::prior(first.base@) > 0, later.base@.len() >= 45,
    ensures
        out.0,
        out.1 <==> first.retry@ == later.retry@ && first.base@.subrange(21, 45) == later.base@.subrange(21, 45),
        revision::number(first.base@) != revision::number(later.base@) ==> !out.1,
        ({
            let request = restore::ticket(first.retry@, first.base@);
            answer(project(first.retry@, first.base@), request) == out.0
                && answer(project(later.retry@, later.base@), request) == out.1
                && !out.1
        }) ==> project(first.retry@, first.base@) != project(later.retry@, later.base@),
{
    let Some(input) = restore::issue(first) else { assert(false); return (false, false); };
    let before = restore::owns(Some(first), Some(&input), true);
    let after = restore::owns(Some(later), Some(&input), true);
    proof {
        binding(*first, input@);
        reveal(super::evidence::encoded_epoch);
        if first.base@.subrange(21, 45) == later.base@.subrange(21, 45) {
            assert(first.base@.subrange(21, 37) =~= later.base@.subrange(21, 37));
            let identity = first.base@.subrange(21, 45);
            assert(identity.skip(16) =~= first.base@.subrange(37, 45));
            assert(identity.skip(16) =~= later.base@.subrange(37, 45));
            assert(first.base@.skip(37).take(8) =~= later.base@.skip(37).take(8));
        }
        if after {
            binding(*later, input@);
            assert(input@.skip(40) =~= first.base@.subrange(21, 37));
            assert(input@.skip(40) =~= later.base@.subrange(21, 37));
            assert(input@.subrange(32, 40) =~= first.base@.subrange(37, 45));
            assert(input@.subrange(32, 40) =~= later.base@.subrange(37, 45));
            assert(first.base@.subrange(21, 45) =~= later.base@.subrange(21, 45));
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
        out is Some <==> 0 < pending.base@.len() <= u32::MAX
            && pending.working@.len() > 0
            && 73 + pending.base@.len()
                + (if pending.working@ == pending.base@ { 0int } else { pending.working@.len() as int })
                <= isize::MAX,
        out matches Some(allowed) ==> allowed == (pending.base@ == pending.working@),
{
    let stored = restore::encode(write, pending)?;
    proof {
        restore::recover(write@, pending.retry@, pending.base@, pending.working@);
    }
    let base = restore::unstarted(&stored);
    if let Some(selected) = base {
        assert(selected@ == pending.base@);
    }
    Some(base.is_some())
}

/// The register bytes are identical just before and just after the
/// singleton append. A caller that sees only the wrapper cannot decide
/// whether it may give up this attempt, even with its exact current tag.
fn retry_refusal<I>(
    write: [u8; 16], pending: &restore::PendingRestore<'_>, id: u128, at: u64,
    Ghost(project): Ghost<spec_fn(u64) -> I>,
    Ghost(release): Ghost<spec_fn(I) -> bool>,
) -> (out: Option<(bool, bool, bool)>)
    requires
        0 < at,
        restore::prior(pending.base@) > 0, pending.base@.len() <= u32::MAX,
        pending.working@.len() > 0,
        pending.base@ != pending.working@,
        73 + pending.base@.len() + pending.working@.len() <= isize::MAX,
    ensures
        out == Some((false, true, false)),
        out matches Some((_, empty, landed))
            && release(project((at - 1) as u64)) == empty && release(project(at)) == landed
            ==> project((at - 1) as u64) != project(at),
{
    let unstarted = untouched(write, pending)?;
    let turn = restore::issue(pending)?;
    let held = (id, at);
    let empty = restore::empty(at, at - 1)
        && super::cancel_original(write, pending, &turn, true, held, held, at - 1, true, true)?;
    let landed = super::cancel_original(write, pending, &turn, true, held, held, at, true, true)?;
    Some((unstarted, empty, landed))
}

/// What reaches the quorum of one private segment, in any order and any
/// number: the record of the writer that reserved it, however late, or a
/// fence of any later writer.
enum Reached {
    Record,
    Fence,
}

/// A crashed or cancelled writer sends no reply and leaves no other trace
/// here. A segment is fenced once a fence reached it.
spec fn fenced(h: Seq<Reached>, n: int) -> bool
    recommends 0 <= n <= h.len(),
{
    exists|i: int| 0 <= i < n && #[trigger] h[i] is Fence
}

/// The keepers take the record only before a fence.
spec fn recorded(h: Seq<Reached>, n: int) -> bool
    recommends 0 <= n <= h.len(),
    decreases n,
{
    n > 0 && (recorded(h, n - 1) || (h[n - 1] is Record && !fenced(h, n - 1)))
}

proof fn fence_fixes(h: Seq<Reached>, f: int, n: int)
    requires 0 <= f < n <= h.len(), h[f] is Fence,
    ensures recorded(h, n) == recorded(h, f),
    decreases n,
{
    if n == f + 1 {
        assert(!(h[n - 1] is Record));
    } else {
        fence_fixes(h, f, n - 1);
        assert(h[f] is Fence);
        assert(fenced(h, n - 1));
    }
}

/// A writer stopped somewhere between its seal and its append's reply.
/// The mark it left has the same bytes wherever it stopped, so the next
/// writer fences the segment the mark names, at `f`, and `settled` reads
/// that fence. An empty answer holds for every later delivery, including
/// the first writer's own record, so the attempt may be declined or begun
/// again. Otherwise the record is there for good and must be finished.
/// No premise says who fences: a wake, a drop or a restore with another
/// retry decides here as the first caller's own retry does.
fn crashed_attempt(
    write: [u8; 16], pending: &restore::PendingRestore<'_>, id: u128, at: u64, end: u64,
    Ghost(h): Ghost<Seq<Reached>>, Ghost(f): Ghost<int>,
) -> (out: Option<(restore::RestoreEnd, bool)>)
    requires
        0 < at,
        restore::prior(pending.base@) > 0, pending.base@.len() <= u32::MAX,
        pending.working@.len() > 0,
        73 + pending.base@.len() + pending.working@.len() <= isize::MAX,
        0 <= f < h.len(), h[f] is Fence,
        end as int == (if recorded(h, f) { at as int } else { at - 1 }),
    ensures
        out matches Some((answer, cancels)) && {
            &&& cancels <==> answer == restore::RestoreEnd::Empty
            &&& answer == restore::RestoreEnd::Empty
                ==> forall|n: int| f < n <= h.len() ==> !#[trigger] recorded(h, n)
            &&& answer == restore::RestoreEnd::Recorded
                ==> forall|n: int| f < n <= h.len() ==> #[trigger] recorded(h, n)
        },
{
    let turn = restore::issue(pending)?;
    let held = (id, at);
    let answer = restore::settled(at, end)?;
    let cancels = super::cancel_original(write, pending, &turn, true, held, held, end, true, true)?;
    proof {
        assert forall|n: int| f < n <= h.len() implies #[trigger] recorded(h, n) == recorded(h, f) by {
            fence_fixes(h, f, n);
        }
    }
    Some((answer, cancels))
}

/// Without the fence no reading of the segment decides. It can be empty
/// when the next writer looks and hold the first writer's record after.
proof fn a_look_does_not_decide(h: Seq<Reached>)
    requires h == seq![Reached::Record],
    ensures !recorded(h, 0), recorded(h, 1),
{
    assert(!fenced(h, 0));
    assert(h[0] is Record);
    assert(!recorded(h, 0));
}

} // verus!
