//! The only observations here are replies to successive key requests.
//! A miss carries no exhaustion bit. A successful answer is the entire
//! typed receipt, including its basis and retry identity.

use crate::receipt::Receipt;
use crate::retry_identity::RetryIdentity;
use crate::sparse::{Slots, increasing, lookup, requested_row};
use vstd::prelude::*;

verus! {

spec fn trace(s: Slots, keys: Seq<RetryIdentity>) -> Seq<Option<Receipt>> {
    Seq::new(keys.len(), |i: int| requested_row(s.item(i), keys[i]))
}

/// One production step realizes the head of every finite trace and
/// leaves exactly its suffix, even when the head is a miss.
fn step(s: &mut Slots, key: &RetryIdentity, rest: Ghost<Seq<RetryIdentity>>)
    requires old(s).valid(),
{
    let ghost before = trace(*s, seq![*key] + rest@);
    let response = s.answer(key);
    let ghost tail = trace(*s, rest@);
    assert forall|i: int| 0 <= i < tail.len() implies #[trigger] tail[i] == before[i + 1] by {
        assert(s.item(i) == old(s).item(i + 1));
    }
    assert(before =~= seq![response] + tail);
}

spec fn equivalent(left: Slots, right: Slots) -> bool {
    forall|keys: Seq<RetryIdentity>| #[trigger] trace(left, keys) == trace(right, keys)
}

/// A successful row at depth n is exposed by n+1 repetitions of its own
/// key. Wrong earlier keys never affect the position of a later reply.
proof fn reveal_row(a: Slots, b: Slots, n: int, row: Receipt)
    requires equivalent(a, b), 0 <= n, a.item(n) == Some(row),
    ensures b.item(n) == Some(row),
{
    let probes = Seq::new((n + 1) as nat, |_: int| row.key);
    assert(trace(a, probes) == trace(b, probes));
    assert(trace(a, probes)[n] == Some(row));
    assert(trace(b, probes)[n] == requested_row(b.item(n), row.key));
}

/// Equal lookups above a common lower bound recover the ordered list.
proof fn recover_rows(a: Seq<Receipt>, b: Seq<Receipt>, floor: int)
    requires
        increasing(a, a.len() as int, floor, u64::MAX as int),
        increasing(b, b.len() as int, floor, u64::MAX as int),
        forall|p: int| floor <= p ==> #[trigger] lookup(a, p) == lookup(b, p),
    ensures a == b,
    decreases a.len() + b.len(),
{
    reveal(lookup);
    if a.len() > 0 {
        assert(lookup(a, a[0].basis.version.0 as int) == Some(a[0]));
        assert(lookup(b, a[0].basis.version.0 as int) == Some(a[0]));
        assert(b.len() > 0 && b[0].basis.version.0 <= a[0].basis.version.0);
    }
    if b.len() > 0 {
        assert(lookup(b, b[0].basis.version.0 as int) == Some(b[0]));
        assert(lookup(a, b[0].basis.version.0 as int) == lookup(b, b[0].basis.version.0 as int));
        assert(a.len() > 0 && a[0].basis.version.0 <= b[0].basis.version.0);
    }
    if a.len() == 0 || b.len() == 0 {
        assert(a =~= b);
        return;
    }
    assert(a[0].basis.version.0 == b[0].basis.version.0);
    assert(a[0] == b[0]);
    let next = a[0].basis.version.0 + 1;
    let x = a.drop_first();
    let y = b.drop_first();
    assert forall|p: int| next <= p implies #[trigger] lookup(x, p) == lookup(y, p) by {
        assert(lookup(a, p) == lookup(b, p));
    }
    recover_rows(x, y, next);
    assert forall|i: int| 0 <= i < a.len() implies #[trigger] a[i] == b[i] by {
        if i > 0 { assert(x[i - 1] == y[i - 1]); }
    }
    assert(a =~= b);
}

/// The deque's backing capacity, old offset, end and elapsed requests
/// supply no further observations. Neither a row nor the delay before
/// the first row can be forgotten.
proof fn quotient(a: Slots, b: Slots)
    requires a.valid(), b.valid(),
    ensures equivalent(a, b) == (a.state() == b.state()),
{
    if a.state() == b.state() {
        assert forall|keys: Seq<RetryIdentity>| #[trigger] trace(a, keys) == trace(b, keys) by {
            assert(trace(a, keys) =~= trace(b, keys));
        }
    }
    if !equivalent(a, b) { return; }
    assert(equivalent(b, a)) by {
        assert forall|keys: Seq<RetryIdentity>| #[trigger] trace(b, keys) == trace(a, keys) by {}
    }
    assert forall|n: int| 0 <= n implies #[trigger] a.item(n) == b.item(n) by {
        if let Some(row) = a.item(n) { reveal_row(a, b, n, row); }
        if let Some(row) = b.item(n) { reveal_row(b, a, n, row); }
    }
    let (x, dx) = a.state();
    let (y, dy) = b.state();
    reveal(lookup);
    if x.len() > 0 {
        assert(a.item(dx as int) == Some(x[0]));
        assert(b.item(dx as int) == Some(x[0]));
        assert(y.len() > 0 && dy <= dx);
    }
    if y.len() > 0 {
        assert(b.item(dy as int) == Some(y[0]));
        assert(a.item(dy as int) == Some(y[0]));
        assert(x.len() > 0 && dx <= dy);
    }
    if x.len() == 0 || y.len() == 0 {
        assert(x =~= y);
        return;
    }
    assert(dx == dy);
    assert(x[0] == y[0]);
    let origin = x[0].basis.version.0 - dx;
    assert forall|p: int| origin <= p implies #[trigger] lookup(x, p) == lookup(y, p) by {
        assert(a.item(p - origin) == b.item(p - origin));
    }
    recover_rows(x, y, origin);
}

/// With a fixed row, the delay alone determines all observations.
spec fn single(row: Receipt, gap: int, keys: Seq<RetryIdentity>) -> Seq<Option<Receipt>> {
    Seq::new(keys.len(), |i: int|
        if i == gap && row.key.wire() == keys[i].wire() { Some(row) } else { None })
}

/// Realize every delay in a fixed physical interval at one fixed version
/// by changing the signed offset. This is a selector input family. It
/// makes no assumption that a writer issues intervals of every size.
fn delayed(
    rows: std::collections::VecDeque<Receipt>, first: u64, end: u64, gap: u64,
) -> (s: Slots)
    requires
        rows@.len() == 1, !rows@[0].request_local(),
        first + gap <= end,
        i64::MIN <= rows@[0].basis.version.0 - end,
        rows@[0].basis.version.0 - first <= i64::MAX,
    ensures
        s.valid(), s.state() == (rows@, gap),
        forall|keys: Seq<RetryIdentity>| #[trigger] trace(s, keys) == single(rows@[0], gap as int, keys),
{
    let db = rows[0].basis.database_id();
    let offset = (rows[0].basis.position() as i128 - (first + gap) as i128) as i64;
    let s = crate::sparse::slots(rows, first, end, db, offset);
    proof {
        assert(crate::sparse::ordered(rows@, 1, db, first + offset, end + offset));
        assert(s.state() == (rows@, gap));
        assert forall|i: int| 0 <= i implies #[trigger] s.item(i) ==
            if i == gap { Some(rows@[0]) } else { None } by {
            let slot = rows@[0].basis.version.0 - gap + i;
            crate::sparse::lookup_exact(rows@, first + offset, end + offset, slot);
            assert((crate::sparse::hit(rows@, slot, 0)) == (i == gap));
            if s.item(i).is_some() {
                let j = choose|j: int| #[trigger] crate::sparse::hit(rows@, slot, j);
                assert(j == 0);
            }
        }
        assert forall|keys: Seq<RetryIdentity>| #[trigger] trace(s, keys) == single(rows@[0], gap as int, keys) by {
            assert(trace(s, keys) =~= single(rows@[0], gap as int, keys));
        }
    }
    s
}

type Code = spec_fn(int) -> int;
type Read = spec_fn(int, Seq<RetryIdentity>) -> Seq<Option<Receipt>>;

spec fn faithful(row: Receipt, span: int, capacity: int, code: Code, read: Read) -> bool {
    forall|i: int| 0 <= i < span ==> {
        &&& 0 <= #[trigger] code(i) < capacity
        &&& forall|keys: Seq<RetryIdentity>| #[trigger] read(code(i), keys) == single(row, i, keys)
    }
}

spec fn fits(row: Receipt, span: int, capacity: int) -> bool {
    exists|code: Code, read: Read| #[trigger] faithful(row, span, capacity, code, read)
}

/// The decoder may be any mathematical function on the code and the whole
/// finite request sequence. A single repeated-key query separates any two
/// unequal delays, so even this powerful decoder needs one code per delay.
proof fn capacity_iff(row: Receipt, span: int, capacity: int)
    requires 0 < span,
    ensures fits(row, span, capacity) == (span <= capacity),
{
    if span <= capacity {
        let code = |i: int| i;
        let read = |i: int, keys: Seq<RetryIdentity>| single(row, i, keys);
        assert(faithful(row, span, capacity, code, read));
        return;
    }
    if !fits(row, span, capacity) { return; }
    let (code, read) = choose|code: Code, read: Read| #[trigger] faithful(row, span, capacity, code, read);
    assert(0 <= code(0) < capacity);
    let inputs = Set::<int>::range(0, span);
    let outputs = Set::<int>::range(0, capacity);
    vstd::set_lib::range_set_properties(0int, span);
    vstd::set_lib::range_set_properties(0int, capacity);
    assert forall|i: int, j: int| inputs.contains(i) && inputs.contains(j)
        && #[trigger] code(i) == #[trigger] code(j) implies i == j by {
        let probes = Seq::new((i + 1) as nat, |_: int| row.key);
        assert(read(code(i), probes) == single(row, i, probes));
        assert(read(code(j), probes) == single(row, j, probes));
        assert(single(row, i, probes)[i] == Some(row));
        assert(single(row, j, probes)[i] == Some(row));
    }
    vstd::set_lib::lemma_map_size(inputs, inputs.map(code), code);
    assert forall|x: int| #[trigger] inputs.map(code).contains(x) implies outputs.contains(x) by {
        inputs.lemma_map_contains(code, x);
        let i = choose|i: int| inputs.contains(i) && x == code(i);
        assert(0 <= code(i) < capacity);
    }
    vstd::set_lib::lemma_len_subset(inputs.map(code), outputs);
}

/// For a row at version i64::MAX, every offset needed to realize
/// the positive physical interval 1..=u64::MAX fits an i64.
proof fn delay_bits(row: Receipt)
    requires !row.request_local(), row.basis.version.0 == i64::MAX,
    ensures
        i64::MIN <= row.basis.version.0 - u64::MAX,
        row.basis.version.0 - 1 <= i64::MAX,
        !fits(row, u64::MAX as int, 9_223_372_036_854_775_808),
        fits(row, u64::MAX as int, 18_446_744_073_709_551_616),
{
    capacity_iff(row, u64::MAX as int, 9_223_372_036_854_775_808);
    capacity_iff(row, u64::MAX as int, 18_446_744_073_709_551_616);
}

}
