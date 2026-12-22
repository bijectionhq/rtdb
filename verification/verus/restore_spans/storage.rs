//! Byte lower bounds for the projected restore language. Hold two later
//! markers fixed, including the predecessor named by the last one. Every
//! older marker in the family changes the answer at one common position.
//! No assumption that an external issuer signs every projection is needed.

use crate::interval::{RestoreLink, RestoreMark, covers, wins};
use crate::{evidence, marks, revision};
use marks::{answers, history, span};
use crate::marker_bytes::{self, canonical};
use crate::timestamp::Timestamp;
use vstd::prelude::*;
use vstd::set_lib::{lemma_int_range, lemma_len_subset, lemma_map_size, set_int_range};

verus! {

// Independent 62-bit coordinates leave room above every sample
// for two fixed successors and below its marker for a common query.
const R: u64 = 4611686018427387904;

spec fn population(timed: bool) -> int {
    if timed { R * R * R } else { R * R }
}

spec fn sample(i: int, timed: bool) -> RestoreMark {
    RestoreMark {
        position: (1 + i % (R as int)) as u64,
        at: (2 * R + (i / (R as int)) % (R as int)) as u64,
        cap: Timestamp(if timed { (i / (R as int) / (R as int)) as i64 } else { i64::MIN }),
    }
}

spec fn ordinal(mark: RestoreMark) -> int {
    let extra = if mark.cap.0 == i64::MIN { 0int } else { mark.cap.0 as int };
    (mark.position - 1) + R * ((mark.at - 2 * R) + R * extra)
}

spec fn following() -> RestoreMark {
    RestoreMark { position: (3 * R) as u64, at: (3 * R + 2) as u64, cap: Timestamp(i64::MIN) }
}

spec fn latest() -> RestoreMark {
    RestoreMark { position: (3 * R + 2) as u64, at: (3 * R + 4) as u64, cap: Timestamp(i64::MIN) }
}

spec fn query() -> u64 { (R + 1) as u64 }

spec fn observes(mark: RestoreMark, reply: Option<RestoreMark>) -> bool {
    answers(seq![mark, following()], latest(), query(), reply)
}

proof fn coordinates(i: int, timed: bool)
    requires 0 <= i < population(timed),
    ensures ({
        let mark = sample(i, timed);
        &&& canonical(mark)
        &&& mark.position < query() < mark.at < following().position
        &&& (mark.cap.0 != i64::MIN) == timed
        &&& mark.cap.0 < R
        &&& ordinal(mark) == i
    }),
{
    vstd::arithmetic::div_mod::lemma_fundamental_div_mod(i, R as int);
    vstd::arithmetic::div_mod::lemma_fundamental_div_mod(i / (R as int), R as int);
}

proof fn isolate(i: int, timed: bool, reply: Option<RestoreMark>)
    requires 0 <= i < population(timed), observes(sample(i, timed), reply),
    ensures reply == Some(sample(i, timed)), ordinal(reply.unwrap()) == i,
{
    coordinates(i, timed);
    let mark = sample(i, timed);
    let spans = history(seq![mark, following()]);
    assert(!covers(span(latest()), query()));
    assert(spans[0] == span(mark));
    assert(spans[1] == span(following()));
    assert(wins(spans, query(), 0));
}

/// Run the actual successor checks and compact lookup for every sample.
fn probe(mark: RestoreMark, timed: bool, Ghost(i): Ghost<int>) -> (out: Option<RestoreMark>)
    requires 0 <= i < population(timed), mark == sample(i, timed),
    ensures out == Some(mark),
{
    proof { coordinates(i, timed); }
    let second = RestoreMark { position: 3 * R, at: 3 * R + 2, cap: Timestamp(i64::MIN) };
    let last = RestoreMark { position: 3 * R + 2, at: 3 * R + 4, cap: Timestamp(i64::MIN) };
    let x = mark.link(Some(Timestamp(R as i64)));
    let y = second.link(Some(Timestamp(R as i64 + 1)));
    let z = last.link(Some(Timestamp(R as i64 + 2)));
    let starts = x.follows(None, None);
    let next = y.follows(Some(x), Some(mark.at));
    let end = z.follows(Some(y), Some(second.at));
    assert(starts && next && end);
    let a = x.span().contains(second.position);
    let b = x.span().contains(last.position);
    let c = y.span().contains(last.position);
    assert(!a && !b && !c);
    let prior = [mark, second];
    proof {
        assert(prior@ =~= seq![mark, following()]);
        assert(marks::admitted(prior@, second.at, last.position));
        reveal_with_fuel(marks::timed, 3);
        assert(prior@.drop_first() =~= seq![second]);
        assert(marks::timed(prior@) == if timed { 1int } else { 0int });
    }
    let (size, answer) = readback(&prior, second.at, last, R + 1)?;
    assert(size == width(timed) + 16);
    proof { isolate(i, timed, answer); }
    answer
}

// Rank every byte string, including the empty string. No prefix
// condition is needed in this argument.
spec fn rank(raw: Seq<u8>) -> int
    decreases raw.len(),
{
    if raw.len() == 0 { 0 } else { 1 + raw[0] + 256 * rank(raw.drop_first()) }
}

spec fn shorter(n: nat) -> int
    decreases n,
{
    if n == 0 { 0 } else { 1 + 256 * shorter((n - 1) as nat) }
}

proof fn rank_bound(raw: Seq<u8>, n: nat)
    requires raw.len() < n,
    ensures 0 <= rank(raw) < shorter(n),
    decreases n,
{
    if raw.len() > 0 {
        rank_bound(raw.drop_first(), (n - 1) as nat);
    } else if n > 1 {
        rank_bound(raw, (n - 1) as nat);
    } else {
        assert(shorter(0) == 0);
    }
}

proof fn faithful(a: Seq<u8>, b: Seq<u8>, n: nat)
    requires a.len() < n, b.len() < n, rank(a) == rank(b),
    ensures a == b,
    decreases n,
{
    if a.len() > 0 { rank_bound(a.drop_first(), (n - 1) as nat); }
    if b.len() > 0 { rank_bound(b.drop_first(), (n - 1) as nat); }
    if a.len() > 0 {
        assert(b.len() > 0 && a[0] == b[0]);
        faithful(a.drop_first(), b.drop_first(), (n - 1) as nat);
        assert(a =~= seq![a[0]] + a.drop_first());
        assert(b =~= seq![b[0]] + b.drop_first());
    } else {
        assert(a =~= b);
    }
}

spec fn width(timed: bool) -> nat { if timed { 24 } else { 16 } }

proof fn capacity_gap(timed: bool)
    ensures 0 < shorter(width(timed)) < population(timed),
{
    assert(0 < shorter(16) < population(false)) by (compute);
    assert(0 < shorter(24) < population(true)) by (compute);
}

/// Every encoding answering the single fixed query needs at least one
/// full-width string. The production writer attains this bound separately
/// for timed and untimed marks, even with arbitrary following bytes.
proof fn minimum_width(
    timed: bool, encode: spec_fn(RestoreMark) -> Seq<u8>,
    read: spec_fn(Seq<u8>) -> Option<RestoreMark>,
)
    requires forall|i: int| 0 <= i < population(timed) ==>
        #[trigger] observes(sample(i, timed), read(encode(sample(i, timed)))),
    ensures exists|i: int| 0 <= i < population(timed)
        && #[trigger] encode(sample(i, timed)).len() >= width(timed),
{
    if forall|i: int| 0 <= i < population(timed) ==> #[trigger] encode(sample(i, timed)).len() < width(timed) {
        let n = width(timed);
        let full = set_int_range(0, population(timed));
        let short = set_int_range(0, shorter(n));
        let f = |i: int| rank(encode(sample(i, timed)));
        capacity_gap(timed);
        lemma_int_range(0, population(timed));
        lemma_int_range(0, shorter(n));
        assert forall|i: int, j: int| full.to_iset().contains(i) && full.to_iset().contains(j)
            && #[trigger] f(i) == #[trigger] f(j) implies i == j by {
            assert(full.contains(i) && full.contains(j));
            let x = encode(sample(i, timed));
            let y = encode(sample(j, timed));
            faithful(x, y, n);
            assert(observes(sample(i, timed), read(x)));
            assert(observes(sample(j, timed), read(y)));
            isolate(i, timed, read(x));
            isolate(j, timed, read(y));
        }
        assert(full.injective_on(f));
        lemma_map_size(full, full.map(f), f);
        assert forall|k: int| #[trigger] full.map(f).contains(k) implies short.contains(k) by {
            full.lemma_map_contains(f, k);
            let i = choose|i: int| full.contains(i) && k == f(i);
            rank_bound(encode(sample(i, timed)), n);
        }
        assert(full.map(f).subset_of(short));
        lemma_len_subset(full.map(f), short);
        assert(false);
    }
}

/// Reopen an entire counted payload, including a subsumed predecessor.
/// Reading an arbitrary version must agree with the original history.
fn readback(
    rows: &[RestoreMark], previous: u64, last: RestoreMark, position: u64,
) -> (out: Option<(usize, Option<RestoreMark>)>)
    ensures
        out is Some <==> marks::admitted(rows@, previous, last.position),
        out matches Some((n, answer)) ==> {
            &&& n == 16 * rows@.len() + 8 * marks::timed(rows@)
            &&& answers(rows@, last, position, answer)
        },
{
    let count = rows.len();
    let mut bytes = Vec::new();
    if !marks::write(&mut bytes, rows, previous, last.position) { return None; }
    proof {
        marks::cost(rows@);
        assert(bytes@ =~= marks::image(rows@));
        assert(marks::represents(rows@, bytes@, count, previous, last.position));
    }
    let prior = marks::read(&bytes, count, previous, last.position)?;
    let answer = marks::undone(&prior, last, position);
    Some((bytes.len(), answer))
}

/// Removing a byte suffix with the original count, or changing the
/// count of an intact body, always fails. Neither length is assumed
/// authenticated in isolation.
fn partial_history(
    rows: &[RestoreMark], previous: u64, cap: u64, count: usize, end: usize,
) -> (out: Option<Vec<RestoreMark>>)
    requires
        marks::admitted(rows@, previous, cap),
        count == rows@.len() || end == marks::image(rows@).len(),
    ensures
        out is Some <==> count == rows@.len() && end == marks::image(rows@).len(),
        out matches Some(got) ==> got@ == rows@,
{
    let mut bytes = Vec::new();
    if !marks::write(&mut bytes, rows, previous, cap) { return None; }
    assert(bytes@ =~= marks::image(rows@));
    if end > bytes.len() { return None; }
    let raw = &bytes[..end];
    proof {
        if end == bytes@.len() && count == rows@.len() {
            assert(raw@ =~= bytes@);
            assert(marks::represents(rows@, raw@, count, previous, cap));
        }
    }
    let got = marks::read(raw, count, previous, cap)?;
    proof {
        assert(bytes@ =~= raw@ + bytes@.skip(end as int));
        marks::prefix(rows@, got@, bytes@.skip(end as int));
        assert(rows@.take(rows@.len() as int) =~= rows@);
    }
    Some(got)
}

/// A cap can subsume the signed predecessor entirely. Changing both
/// the count and payload then hides the loss of an older interval. The
/// register must still preserve the exact installed bytes.
fn omitted_interval() {
    let a = RestoreMark { position: 1, at: 4, cap: Timestamp(i64::MIN) };
    let b = RestoreMark { position: 5, at: 8, cap: Timestamp(i64::MIN) };
    let last = RestoreMark { position: 8, at: 12, cap: Timestamp(i64::MIN) };
    let long = [a, b];
    let short = [a];
    let mut bytes = Vec::new();
    let written = marks::write(&mut bytes, &long, 11, 8);
    proof {
        assert(marks::admitted(long@, 11, 8) && marks::admitted(short@, 11, 8));
        assert(written);
        assert(bytes@ =~= marks::image(long@));
        reveal_with_fuel(marks::image, 3);
        marker_bytes::recover(a, seq![]);
        marker_bytes::recover(b, seq![]);
        assert(bytes@ =~= marker_bytes::frame(a) + marker_bytes::frame(b));
        assert(bytes@.take(16) =~= marks::image(short@));
        assert(marks::represents(long@, bytes@, 2, 11, 8));
        assert(marks::represents(short@, bytes@.take(16), 1, 11, 8));
    }
    let intact = marks::read(&bytes, 2, 11, 8).unwrap();
    let altered = marks::read(&bytes[..16], 1, 11, 8).unwrap();
    let original = marks::undone(&intact, last, 6);
    let omitted = marks::undone(&altered, last, 6);
    assert(wins(history(intact@), 6, 1));
    assert(crate::interval::clear(history(altered@), 6, 0));
    assert(original == Some(b) && omitted is None);
}

fn body_lookup(
    body: &[u8], count: usize, previous: u64, last: RestoreMark, position: u64,
    Ghost(rows): Ghost<Seq<RestoreMark>>,
) -> (out: Option<Option<RestoreMark>>)
    requires marks::represents(rows, body@, count, previous, last.position),
    ensures out matches Some(answer) && answers(rows, last, position, answer),
{
    let stored = marks::read(body, count, previous, last.position)?;
    Some(marks::undone(&stored, last, position))
}

/// Keep the two issuer inputs distinct at the inner codec boundary.
fn scope_history<'a>(
    birth: &'a [u8], seal: &[u8], rows: &[RestoreMark], previous: u64, cap: u64,
) -> (out: Option<(&'a [u8], Vec<u8>)>)
    ensures
        out is Some <==> seal@.len() <= u32::MAX && rows@.len() <= u32::MAX
            && marks::admitted(rows@, previous, cap),
        out matches Some((anchor, history)) ==> {
            &&& anchor@ == birth@
            &&& history@ == marks::framed(seal@, rows@)
            &&& history@.len() == 8 + seal@.len() + 16 * rows@.len() + 8 * marks::timed(rows@)
        },
{
    let history = marks::pack(seal, rows, previous, cap)?;
    Some((birth, history))
}

/// Stamp and reopen a scope containing both opaque evidence bodies.
/// The latest seal reaches the authenticator unchanged. Its checked
/// predecessor and cap projections select the original history.
fn scope_lookup(
    before: Option<&[u8]>, epoch: u64, birth: &[u8], predecessor: Option<(u64, [u8; 32])>,
    seal: &[u8], rows: &[RestoreMark], previous: u64, last: RestoreMark,
    suffix: &[u8], position: u64,
) -> (out: Option<(usize, Option<RestoreMark>)>)
    ensures
        out is Some <==> {
            let history = 8 + seal@.len() + 16 * rows@.len() + 8 * marks::timed(rows@);
            let extra = if predecessor matches Some((bound, _)) && bound == epoch { 32int } else { 0int };
            &&& epoch > 0 && birth@.len() <= u32::MAX && history <= u32::MAX
            &&& 53 + birth@.len() + history + extra <= isize::MAX
            &&& revision::readable(before) && revision::start(before) < u128::MAX
            &&& marks::admitted(rows@, previous, last.position)
        },
        out matches Some((size, result)) ==> {
            let extra = if predecessor matches Some((bound, _)) && bound == epoch { 32int } else { 0int };
            &&& size == 61 + birth@.len() + seal@.len() + 16 * rows@.len()
                + 8 * marks::timed(rows@) + extra + suffix@.len()
            &&& answers(rows@, last, position, result)
        },
{
    proof {
        if marks::admitted(rows@, previous, last.position) { marks::cost(rows@); }
    }
    let (birth, history) = scope_history(birth, seal, rows, previous, last.position)?;
    let source = evidence::BirthEvidence { birth, restores: &history, epoch_predecessor: predecessor };
    let write = [0u8; 16];
    let mut raw = evidence::header(write, epoch, source)?;
    raw.extend_from_slice(suffix);
    let ghost draft = raw@;
    assert(draft =~= evidence::packed(write@, epoch, source) + suffix@);
    if revision::stamp(before, &mut raw).is_err() { return None; }
    proof {
        evidence::recover(write@, epoch, source, suffix@);
        evidence::after_stamp(draft, raw@);
        assert(revision::number(raw@) == revision::start(before) + 1);
    }
    let (observed, writer, tail) = evidence::split_birth(&raw)?;
    assert(tail@ == suffix@ && observed.birth@ == birth@ && writer == epoch);
    assert(observed.restores@ == history@);
    proof { marks::recover_history(seal@, rows@); }
    let (current, count, body) = marks::unpack(observed.restores)?;
    assert(current@ == seal@);
    assert(marks::represents(rows@, body@, count, previous, last.position));
    let reply = body_lookup(body, count, previous, last, position, Ghost(rows@))?;
    Some((raw.len(), reply))
}


// This is Register.publish in RTDB.Serve.RestoreChain, on the oldest-first
// physical vector. Only an interval entirely covered by the new mark can go.
spec fn visible(next: RestoreMark) -> spec_fn(RestoreMark) -> bool {
    |m: RestoreMark| !(next.position <= m.position && m.at <= next.at)
}

proof fn projected(
    full: Seq<RestoreMark>, next: RestoreMark, kept: Seq<RestoreMark>, end: int,
)
    requires
        marks::ordered(full), marks::retained(full, next.position, kept),
        forall|i: int| 0 <= i < full.len() ==> (#[trigger] full[i]).at < next.at,
        0 <= end <= full.len(),
    ensures
        full.take(end).filter(visible(next))
            == full.take(if end <= kept.len() { end } else { kept.len() as int }),
    decreases end,
{
    if end == 0 { reveal(Seq::filter); return; }
    projected(full, next, kept, end - 1);
    let earlier = full.take(end - 1);
    let m = full[end - 1];
    assert(canonical(m));
    assert(earlier.push(m) =~= full.take(end));
    earlier.lemma_filter_push(m, visible(next));
}

proof fn preserved(
    full: Seq<RestoreMark>, next: RestoreMark, kept: Seq<RestoreMark>, p: u64,
    result: Option<RestoreMark>,
)
    requires
        marks::retained(full, next.position, kept),
        forall|i: int| 0 <= i < full.len() ==> (#[trigger] full[i]).at < next.at,
        answers(kept, next, p, result),
    ensures answers(full, next, p, result),
{
    if covers(span(next), p) { return; }
    let old = history(full);
    let compact = history(kept);
    assert forall|i: int| 0 <= i < full.len() implies
        (covers(#[trigger] old[i], p) == (i < kept.len() && covers(compact[i], p))) by {
        assert(old[i] == span(full[i]));
        if i < kept.len() {
            assert(kept[i] == full[i]);
            assert(compact[i] == span(kept[i]));
        }
    }
    assert(crate::interval::clear(old, p, 0) == crate::interval::clear(compact, p, 0)) by {
        assert forall|i: int| 0 <= i < compact.len()
            implies !covers(#[trigger] compact[i], p) || !crate::interval::clear(old, p, 0) by {
            assert(kept[i] == full[i] && old[i] == compact[i]);
        }
    }
    assert forall|i: int| #[trigger] wins(old, p, i) implies result == Some(full[i]) by {
        assert(i < kept.len());
        assert forall|j: int| i + 1 <= j < compact.len()
            implies !covers(#[trigger] compact[j], p) by {
            assert(kept[j] == full[j] && old[j] == compact[j]);
        }
        assert(wins(compact, p, i));
        assert(kept[i] == full[i]);
    }
}


spec fn initial(
    raw: Seq<u8>, previous: Option<u64>, stored: RestoreLink, slot: u64,
    rows: Seq<RestoreMark>,
) -> bool {
    &&& evidence::complete(raw)
    &&& evidence::remaining(raw).len() >= 4
    &&& slot > 0 && stored.record(previous)
    &&& marks::represents(
        rows, marks::payload(raw), evidence::length(evidence::remaining(raw)) as usize,
        previous.unwrap_or(0), stored.cap.0,
    )
}

/// The signed field projections must come from the opaque seal. Parse
/// its boundary, check the projections and consume the entire list.
fn open_current(
    raw: &[u8], previous: Option<u64>, stored: RestoreLink, slot: u64,
) -> (out: Option<Vec<RestoreMark>>)
    ensures
        out matches Some(rows) ==> initial(raw@, previous, stored, slot, rows@),
        forall|rows: Seq<RestoreMark>| #[trigger] initial(raw@, previous, stored, slot, rows)
            ==> (out matches Some(got) && got@ == rows),
{
    let (seal, count, body) = marks::unpack(raw)?;
    assert(seal@ == evidence::content(raw@));
    if slot == 0 { return None; }
    stored.checked_time(previous)?;
    let named = previous.unwrap_or(0);
    let held = marks::read(body, count, named, stored.cap.0);
    proof {
        assert forall|rows: Seq<RestoreMark>| #[trigger] initial(raw@, previous, stored, slot, rows)
            implies (held matches Some(got) && got@ == rows) by {
            assert(marks::represents(rows, body@, count, named, stored.cap.0));
        }
    }
    held
}

/// Start with the stored restore field. The next candidate must
/// independently advance its signed position, name and commit instant.
/// The physical stamp and encoded size can prevent installation too.
/// A successful readback answers the same query as a full append.
fn published_lookup(
    before: Option<&[u8]>, epoch: u64, birth: &[u8], predecessor: Option<(u64, [u8; 32])>,
    raw: &[u8], previous: Option<u64>, stored: RestoreLink, slot: u64,
    seal: &[u8], named: Option<u64>, proposed: RestoreLink, at: u64, suffix: &[u8], p: u64,
) -> (out: Option<(usize, Option<RestoreMark>)>)
    ensures
        out is Some ==> exists|rows: Seq<RestoreMark>|
            #[trigger] initial(raw@, previous, stored, slot, rows),
        forall|rows: Seq<RestoreMark>| #[trigger] initial(raw@, previous, stored, slot, rows) ==> {
            &&& out is Some <==> {
                let last = marks::projected_mark(stored);
                let next = marks::projected_mark(proposed);
                let full = rows.push(last);
                let kept = full.filter(visible(next));
                let history_size = 8 + seal@.len() + 16 * kept.len() + 8 * marks::timed(kept);
                let extra = if predecessor matches Some((bound, _)) && bound == epoch { 32int } else { 0int };
                &&& slot < at
                &&& RestoreLink::successor(Some(stored), named, proposed)
                &&& crate::interval::clear(history(full), next.position, 0)
                &&& epoch > 0 && birth@.len() <= u32::MAX && history_size <= u32::MAX
                &&& 53 + birth@.len() + history_size + extra <= isize::MAX
                &&& revision::readable(before) && revision::start(before) < u128::MAX
            }
            &&& out matches Some((size, result)) ==> {
                let last = marks::projected_mark(stored);
                let next = marks::projected_mark(proposed);
                let full = rows.push(last);
                let kept = full.filter(visible(next));
                let extra = if predecessor matches Some((bound, _)) && bound == epoch { 32int } else { 0int };
                &&& size == 61 + birth@.len() + seal@.len() + 16 * kept.len()
                    + 8 * marks::timed(kept) + extra + suffix@.len()
                &&& answers(full, next, p, result)
            }
        },
{
    let prior = open_current(raw, previous, stored, slot)?;
    assert(initial(raw@, previous, stored, slot, prior@));
    let last = stored.mark();
    let next = proposed.mark();
    let ghost full = prior@.push(last);
    proof {
        marks::extend(prior@, last);
        if prior@.len() > 0 { assert(prior@[prior@.len() - 1].at <= last.position); }
    }
    let kept = marks::advance(Some((prior, stored, slot)), named, proposed, at)?;
    proof {
        assert forall|i: int| 0 <= i < full.len() implies (#[trigger] full[i]).at < next.at by {
            if i < full.len() - 1 { assert(full[i].at <= full[full.len() - 1].position); }
        }
        projected(full, next, kept@, full.len() as int);
        assert(full.take(full.len() as int) =~= full);
        assert(full.filter(visible(next)) == kept@);
    }
    let (size, result) = scope_lookup(
        before, epoch, birth, predecessor, seal, &kept, named.unwrap_or(0), next, suffix, p,
    )?;
    proof { preserved(full, next, kept@, p, result); }
    Some((size, result))
}

}
