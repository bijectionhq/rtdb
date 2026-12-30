//! Byte lower bounds for the projected restore language. Hold two later
//! markers fixed, including the predecessor named by the last one. Every
//! older marker in the family changes the answer at one common position.
//! No assumption that an external issuer signs every projection is needed.

use crate::chain::{Named, projects};
use crate::interval::{RestoreMark, UndoneSpan, clear, covers, wins};
use crate::lookup::{Asked, newest, spans as lookup_spans};
use crate::marker_bytes::canonical;
use crate::timestamp::Timestamp;
use vstd::prelude::*;
use crate::width::{lower_bound, shorter};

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

spec fn span(mark: RestoreMark) -> UndoneSpan {
    UndoneSpan { cap: mark.position, marker: mark.at }
}

spec fn history(mark: RestoreMark) -> Seq<UndoneSpan> {
    seq![span(mark), span(following()), span(latest())]
}

/// The Undone search reports the newest covering record across both slices.
spec fn observes(mark: RestoreMark, reply: Option<RestoreMark>) -> bool {
    let rows = seq![mark, following(), latest()];
    &&& reply is None <==> clear(history(mark), query(), 0)
    &&& forall|i: int| #[trigger] wins(history(mark), query(), i) ==> reply == Some(rows[i])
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
    let spans = history(mark);
    assert forall|j: int| 1 <= j < spans.len() implies !covers(#[trigger] spans[j], query()) by {
        assert(j == 1 || j == 2);
    }
    assert(wins(spans, query(), 0));
}

/// Each sample survives the compact codec and is observable behind two later restores.
fn probe(mark: RestoreMark, timed: bool, suffix: &[u8], Ghost(i): Ghost<int>) -> (out: Option<RestoreMark>)
    requires 0 <= i < population(timed), mark == sample(i, timed),
    ensures observes(mark, out), out == Some(mark),
{
    proof { coordinates(i, timed); }
    let (decoded, size) = crate::compact_field(mark, suffix)?;
    assert(size == width(timed));
    let second = RestoreMark { position: 3 * R, at: 3 * R + 2, cap: Timestamp(i64::MIN) };
    let last = RestoreMark { position: 3 * R + 2, at: 3 * R + 4, cap: Timestamp(i64::MIN) };
    let x = decoded.link(Some(Timestamp(R as i64)));
    let y = second.link(Some(Timestamp(R as i64 + 1)));
    let z = last.link(Some(Timestamp(R as i64 + 2)));
    let starts = x.follows(None, None);
    let next = y.follows(Some(x), Some(mark.at));
    let end = z.follows(Some(y), Some(second.at));
    assert(starts && next && end);
    let compact = [(None, x), (Some(mark.at), y)];
    let full = [(Some(second.at), z)];
    let id = |e: &Named| -> (out: Named)
        ensures out == *e,
    {
        *e
    };
    let selected = newest(&compact, &full, id, id, Asked::Undone(R + 1));
    proof {
        assert(projects(compact@, id, compact@));
        assert(projects(full@, id, full@));
        let all = lookup_spans(compact@ + full@);
        assert(all[0] == span(mark));
        assert(all[1] == span(following()));
        assert(all[2] == span(latest()));
        assert(all =~= history(mark));
        assert forall|j: int| 1 <= j < all.len() implies !covers(#[trigger] all[j], query()) by {
            assert(j == 1 || j == 2);
        }
        assert(wins(all, query(), 0));
        assert(selected == Some(x));
    }
    let answer = selected?.mark();
    assert(answer == mark);
    proof {
        assert forall|j: int| #[trigger] wins(history(mark), query(), j) implies j == 0 by {
            assert(j == 0 || j == 1 || j == 2);
        }
        assert(covers(history(mark)[0], query()));
    }
    Some(answer)
}

spec fn width(timed: bool) -> nat { if timed { 24 } else { 16 } }

proof fn capacity_gap(timed: bool)
    ensures 0 < shorter(width(timed)) < population(timed),
{
    reveal(shorter);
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
    capacity_gap(timed);
    let code = |i: int| encode(sample(i, timed));
    assert forall|i: int, j: int| 0 <= i < population(timed) && 0 <= j < population(timed)
        && #[trigger] code(i) == #[trigger] code(j) implies i == j by {
        assert(observes(sample(i, timed), read(code(i))));
        assert(observes(sample(j, timed), read(code(j))));
        isolate(i, timed, read(code(i)));
        isolate(j, timed, read(code(j)));
    }
    lower_bound(population(timed), width(timed), code);
}

}
