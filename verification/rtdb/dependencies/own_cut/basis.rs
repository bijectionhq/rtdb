//! Observation and exact capacity of the captured read basis.
//! This is the ordered read API over supplied heads, not journal replay.

use super::{basis_head::{BasisHead, applied}, coord::Version, timestamp::Timestamp};
use std::collections::VecDeque;
use vstd::prelude::*;

verus! {

type Inherited = Option<(Version, Option<Timestamp>)>;

/// The time of the journal's cut: `None` without a cut, and `Some(None)` for a cut that has no data time.
type Recorded = Option<Option<Timestamp>>;

enum Action {
    Position,
    Read(Version, Inherited),
    Advance(Version),
    Capture(Version, Recorded),
}

enum Reply {
    Position(Version),
    Time(Option<Option<Timestamp>>),
    Installed,
    Regressed,
}

/// The reference machine retains all that the journal hands over. The
/// digest and the preparation of its cut never reach a head, by type.
/// A read at the register precedes the inherited observation, even when
/// the register explicitly says there is no data timestamp.
spec fn step(v: Version, cut: Recorded, op: Action) -> (Version, Recorded, Reply) {
    match op {
        Action::Position => (v, cut, Reply::Position(v)),
        Action::Read(at, inherited) => {
            let time = match cut {
                Some(time) if at == v => Some(time),
                _ => match inherited { Some((i, t)) if i == at => Some(t), _ => None },
            };
            (v, cut, Reply::Time(time))
        },
        Action::Advance(next) if next.0 > v.0 => (next, None, Reply::Installed),
        Action::Advance(_) => (v, cut, Reply::Installed),
        Action::Capture(at, _) if at.0 < v.0 => (v, cut, Reply::Regressed),
        Action::Capture(at, c) => (at, c, Reply::Installed),
    }
}

#[verifier::opaque]
spec fn run(v: Version, c: Recorded, ops: Seq<Action>) -> Seq<Reply>
    decreases ops.len(),
{
    if ops.len() == 0 {
        Seq::empty()
    } else {
        let (version, cut, reply) = step(v, c, ops[0]);
        seq![reply] + run(version, cut, ops.skip(1))
    }
}

/// Consume the actual compact implementation over arbitrary interleavings.
/// Neither successful captures nor monotone proposals are required.
fn replay(version: Version, cut: Recorded, mut actions: VecDeque<Action>) -> (out: Vec<Reply>)
    ensures out@ == run(version, cut, actions@),
{
    let mut basis = BasisHead::Applied(version).capture(version, cut).unwrap();
    let mut answer = Vec::new();
    let ghost original = actions@;
    let ghost mut v = version;
    let ghost mut record = cut;
    while actions.len() > 0
        invariant
            basis == applied(v, record),
            answer@ + run(v, record, actions@) == run(version, cut, original),
            answer@.len() + actions@.len() == original.len(),
        decreases actions.len(),
    {
        let ghost prior = actions@;
        let action = actions.pop_front().unwrap();
        let reply = match action {
            Action::Position => Reply::Position(basis.version()),
            Action::Read(at, inherited) => Reply::Time(basis.lookup(at, inherited)),
            Action::Advance(next) => {
                basis = basis.advance(next);
                Reply::Installed
            },
            Action::Capture(at, candidate) => match basis.capture(at, candidate) {
                None => Reply::Regressed,
                Some(new) => {
                    basis = new;
                    Reply::Installed
                },
            },
        };
        answer.push(reply);
        proof {
            let (next, retained, expected) = step(v, record, action);
            assert(reply == expected);
            assert(basis == applied(next, retained));
            assert(run(v, record, prior) == seq![expected] + run(next, retained, actions@)) by {
                reveal(run);
                assert(prior.skip(1) =~= actions@);
            }
            v = next;
            record = retained;
        }
    }
    proof { assert(run(v, record, actions@) == Seq::<Reply>::empty()) by { reveal(run); } }
    answer
}

spec fn same(v: Version, a: Recorded, w: Version, b: Recorded) -> bool {
    forall|ops: Seq<Action>| #[trigger] run(v, a, ops) == #[trigger] run(w, b, ops)
}

/// Version and a single read at that version already distinguish all
/// distinguishable states.
proof fn quotient(v: Version, a: Recorded, w: Version, b: Recorded)
    ensures
        same(v, a, w, b) == (v == w && a == b),
        same(v, a, w, b) == (applied(v, a) == applied(w, b)),
{
    if same(v, a, w, b) {
        reveal(run);
        let p = seq![Action::Position];
        assert(run(v, a, p)[0] == run(w, b, p)[0]);
        assert(v == w);
        let t = seq![Action::Read(v, None)];
        assert(run(v, a, t)[0] == run(w, b, t)[0]);
        assert(a == b);
    }
}


/// A complete version line has two additional observations at each
/// position besides the full signed timestamp range.
spec fn width() -> int { 18_446_744_073_709_551_618 }

spec fn rank(first: int, v: Version, cut: Recorded) -> int {
    (v.0 - first) * width() + match cut {
        None => 0int,
        Some(None) => 1int,
        Some(Some(t)) => 2 + t.0 - i64::MIN,
    }
}

spec fn representative(first: int, code: int) -> (Version, Recorded) {
    let v = Version((first + code / width()) as u64);
    let offset = code % width();
    let cut = if offset == 0 { None } else {
        Some(if offset == 1 { None } else { Some(Timestamp((i64::MIN + offset - 2) as i64)) })
    };
    (v, cut)
}

proof fn decode(first: int, stop: int, i: int)
    requires 0 <= first < stop <= u64::MAX + 1, 0 <= i < (stop - first) * width(),
    ensures
        first <= representative(first, i).0.0 < stop,
        rank(first, representative(first, i).0, representative(first, i).1) == i,
{
    assert(0 <= i % width() < width());
    assert(0 <= i / width() < stop - first);
    assert(i / width() * width() + i % width() == i);
}

proof fn encode(first: int, stop: int, v: Version, cut: Recorded)
    requires 0 <= first <= v.0 < stop <= u64::MAX + 1,
    ensures
        0 <= rank(first, v, cut) < (stop - first) * width(),
        same(v, cut, representative(first, rank(first, v, cut)).0, representative(first, rank(first, v, cut)).1),
{
    let i = rank(first, v, cut);
    let k = v.0 - first;
    assert(0 <= i - k * width() < width());
    assert(i / width() == k);
    assert(i % width() == i - k * width());
    let (w, c) = representative(first, i);
    assert(v == w && cut == c);
    quotient(v, cut, w, c);
}

type Code = spec_fn(Version, Recorded) -> int;
type Read = spec_fn(int, Seq<Action>) -> Seq<Reply>;

spec fn faithful(first: int, stop: int, capacity: int, code: Code, read: Read) -> bool {
    forall|v: Version, c: Recorded| first <= v.0 < stop ==> {
        &&& 0 <= #[trigger] code(v, c) < capacity
        &&& forall|ops: Seq<Action>| #[trigger] read(code(v, c), ops) == run(v, c, ops)
    }
}

spec fn fits(first: int, stop: int, capacity: int) -> bool {
    exists|code: Code, read: Read| #[trigger] faithful(first, stop, capacity, code, read)
}

/// Exact capacity for any nonempty interval of supplied versions, with
/// unrestricted subsequent advances and register observations. An encoder
/// can inspect all evidence. Its decoder receives even the entire future.
proof fn capacity_iff(first: int, stop: int, capacity: int)
    requires 0 <= first < stop <= u64::MAX + 1,
    ensures fits(first, stop, capacity) == ((stop - first) * width() <= capacity),
{
    let n = (stop - first) * width();
    if n <= capacity {
        let code = |v: Version, c: Recorded| rank(first, v, c);
        let read = |i: int, ops: Seq<Action>| run(representative(first, i).0, representative(first, i).1, ops);
        assert forall|v: Version, c: Recorded| first <= v.0 < stop implies {
            &&& 0 <= #[trigger] code(v, c) < capacity
            &&& forall|ops: Seq<Action>| #[trigger] read(code(v, c), ops) == run(v, c, ops)
        } by {
            encode(first, stop, v, c);
        }
        assert(faithful(first, stop, capacity, code, read));
        return;
    }
    if !fits(first, stop, capacity) { return; }
    let (code, read) = choose|code: Code, read: Read| #[trigger] faithful(first, stop, capacity, code, read);
    assert(0 <= code(Version(first as u64), None) < capacity);
    let index = |i: int| code(representative(first, i).0, representative(first, i).1);
    let inputs = Set::<int>::range(0, n);
    let outputs = Set::<int>::range(0, capacity);
    vstd::set_lib::range_set_properties(0int, n);
    vstd::set_lib::range_set_properties(0int, capacity);
    assert forall|i: int, j: int| inputs.contains(i) && inputs.contains(j)
        && #[trigger] index(i) == #[trigger] index(j) implies i == j by {
        decode(first, stop, i);
        decode(first, stop, j);
        let (v, a) = representative(first, i);
        let (w, b) = representative(first, j);
        assert forall|ops: Seq<Action>| #[trigger] run(v, a, ops) == #[trigger] run(w, b, ops) by {
            assert(read(code(v, a), ops) == run(v, a, ops));
            assert(read(code(w, b), ops) == run(w, b, ops));
        }
        quotient(v, a, w, b);
    }
    vstd::set_lib::lemma_map_size(inputs, inputs.map(index), index);
    assert forall|x: int| #[trigger] inputs.map(index).contains(x) implies outputs.contains(x) by {
        inputs.lemma_map_contains(index, x);
        let i = choose|i: int| inputs.contains(i) && x == index(i);
        decode(first, stop, i);
        assert(0 <= index(i) < capacity);
    }
    vstd::set_lib::lemma_len_subset(inputs.map(index), outputs);
}

/// For a known version 65 bits suffice and 64 cannot. Over every version
/// together the corresponding bounds are 129 and 128 bits. This concerns
/// supplied typed inputs, without claiming every head is protocol-reachable.
proof fn bits(at: Version)
    ensures
        !fits(at.0 as int, at.0 + 1, u64::MAX + 1),
        fits(at.0 as int, at.0 + 1, 2 * (u64::MAX + 1)),
        !fits(0, u64::MAX + 1, u128::MAX + 1),
        fits(0, u64::MAX + 1, 2 * (u128::MAX + 1)),
{
    capacity_iff(at.0 as int, at.0 + 1, u64::MAX + 1);
    capacity_iff(at.0 as int, at.0 + 1, 2 * (u64::MAX + 1));
    capacity_iff(0, u64::MAX + 1, u128::MAX + 1);
    capacity_iff(0, u64::MAX + 1, 2 * (u128::MAX + 1));
}

}
