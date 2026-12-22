//! Byte lower bounds for the projected restore language. Hold two later
//! markers fixed, including the predecessor named by the last one. Every
//! older marker in the family changes the answer at one common position.
//! No assumption that an external issuer signs every projection is needed.

use crate::interval::{RestoreMark, covers, wins};
use crate::marks::{answers, canonical, history, span};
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

/// (R as int)un the actual successor checks and compact lookup for every sample.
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
        assert(crate::marks::admitted(prior@, second.at, last.position));
        reveal_with_fuel(crate::marks::timed, 3);
        assert(prior@.drop_first() =~= seq![second]);
        assert(crate::marks::timed(prior@) == if timed { 1int } else { 0int });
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
        out is Some <==> crate::marks::admitted(rows@, previous, last.position),
        out matches Some((n, answer)) ==> {
            &&& n == 16 * rows@.len() + 8 * crate::marks::timed(rows@)
            &&& answers(rows@, last, position, answer)
        },
{
    let count = rows.len();
    let mut bytes = Vec::new();
    if !crate::marks::write(&mut bytes, rows, previous, last.position) { return None; }
    proof {
        crate::marks::cost(rows@);
        assert(bytes@ =~= crate::marks::image(rows@));
        assert(crate::marks::represents(rows@, bytes@, count, previous, last.position));
    }
    let prior = crate::marks::read(&bytes, count, previous, last.position)?;
    let answer = crate::marks::undone(&prior, last, position);
    Some((bytes.len(), answer))
}

/// Removing a byte suffix with the original count, or changing the
/// count of an intact body, always fails. Neither length is assumed
/// authenticated in isolation.
fn partial_history(
    rows: &[RestoreMark], previous: u64, cap: u64, count: usize, end: usize,
) -> (out: Option<Vec<RestoreMark>>)
    requires
        crate::marks::admitted(rows@, previous, cap),
        count == rows@.len() || end == crate::marks::image(rows@).len(),
    ensures
        out is Some <==> count == rows@.len() && end == crate::marks::image(rows@).len(),
        out matches Some(got) ==> got@ == rows@,
{
    let mut bytes = Vec::new();
    if !crate::marks::write(&mut bytes, rows, previous, cap) { return None; }
    assert(bytes@ =~= crate::marks::image(rows@));
    if end > bytes.len() { return None; }
    let raw = &bytes[..end];
    proof {
        if end == bytes@.len() && count == rows@.len() {
            assert(raw@ =~= bytes@);
            assert(crate::marks::represents(rows@, raw@, count, previous, cap));
        }
    }
    let got = crate::marks::read(raw, count, previous, cap)?;
    proof {
        assert(bytes@ =~= raw@ + bytes@.skip(end as int));
        crate::marks::prefix(rows@, got@, bytes@.skip(end as int));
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
    let written = crate::marks::write(&mut bytes, &long, 11, 8);
    proof {
        assert(crate::marks::admitted(long@, 11, 8) && crate::marks::admitted(short@, 11, 8));
        assert(written);
        assert(bytes@ =~= crate::marks::image(long@));
        reveal_with_fuel(crate::marks::image, 3);
        crate::marks::recover(a, seq![]);
        crate::marks::recover(b, seq![]);
        assert(bytes@ =~= crate::marks::frame(a) + crate::marks::frame(b));
        assert(bytes@.take(16) =~= crate::marks::image(short@));
        assert(crate::marks::represents(long@, bytes@, 2, 11, 8));
        assert(crate::marks::represents(short@, bytes@.take(16), 1, 11, 8));
    }
    let intact = crate::marks::read(&bytes, 2, 11, 8).unwrap();
    let altered = crate::marks::read(&bytes[..16], 1, 11, 8).unwrap();
    let original = crate::marks::undone(&intact, last, 6);
    let omitted = crate::marks::undone(&altered, last, 6);
    assert(wins(history(intact@), 6, 1));
    assert(crate::interval::clear(history(altered@), 6, 0));
    assert(original == Some(b) && omitted is None);
}

}
