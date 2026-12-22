//! The stored form of one root register under one write identity.
//! Every field has a fixed width or a preceding count, so each byte
//! string is the encoding of at most one register and write.
//!
//! | Field | Bytes |
//! | --- | --- |
//! | Format | 1 |
//! | Write identity | 16 |
//! | Writer epoch | 8 |
//! | Covered count, then each entry | 8, then 41 for a catalog or 73 for a sealed image |
//! | Pending count, then each root | 8, then 40 |
//! | First-split scan | 1, then 40 when held |

#![allow(unexpected_cfgs)]

use super::register::{CoveredRoot, ImageConstraint, RegisteredEntry, RegisteredRoot, RootRegister};
#[cfg(not(verus_keep_ghost))]
use rtdb_value::big_endian as word;
#[cfg(verus_keep_ghost)]
use crate::head_word as word;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub(super) const FORMAT: u8 = 6;

#[cfg(verus_keep_ghost)]
verus! {
spec fn root(r: RegisteredRoot) -> Seq<u8> { word::bytes(r.0) + r.1@ }

spec fn entry(e: RegisteredEntry) -> Seq<u8> {
    root(e.root) + match e.evidence {
        ImageConstraint::Catalog => seq![0u8],
        ImageConstraint::Seal { object } => seq![1u8] + object@,
    }
}

spec fn scan(held: Option<RegisteredRoot>) -> Seq<u8> {
    match held { None => seq![0u8], Some(r) => seq![1u8] + root(r) }
}

#[verifier::opaque]
spec fn run<T>(items: Seq<T>, item: spec_fn(T) -> Seq<u8>) -> Seq<u8>
    decreases items.len(),
{
    if items.len() == 0 { Seq::empty() } else { item(items[0]) + run(items.skip(1), item) }
}

#[verifier::opaque]
spec fn list<T>(items: Seq<T>, item: spec_fn(T) -> Seq<u8>) -> Seq<u8> {
    word::bytes(items.len() as u64) + run(items, item)
}

spec fn roots() -> spec_fn(RegisteredRoot) -> Seq<u8> { |r: RegisteredRoot| root(r) }
spec fn entries() -> spec_fn(RegisteredEntry) -> Seq<u8> { |e: RegisteredEntry| entry(e) }

impl RootRegister {
    spec fn fields(self) -> Seq<u8> {
        list(self.covered@, entries()) + (list(self.pending@, roots()) + scan(self.first_split_scan))
    }

    pub(super) closed spec fn encoded(self, write: [u8; 16]) -> Seq<u8> {
        seq![FORMAT] + (write@ + (word::bytes(self.epoch) + self.fields()))
    }

    proof fn lengths(&self)
        ensures self.covered@.len() <= u64::MAX, self.pending@.len() <= u64::MAX,
    {
        assert(self.covered.len() == self.covered@.len());
        assert(self.pending.len() == self.pending@.len());
    }

    pub(super) open spec fn same(self, other: Self) -> bool {
        &&& self.epoch == other.epoch
        &&& self.covered@ == other.covered@
        &&& self.pending@ == other.pending@
        &&& self.first_split_scan == other.first_split_scan
    }
}

// An item ends where its own bytes say it ends, whatever follows.
#[verifier::opaque]
spec fn separates<T>(item: spec_fn(T) -> Seq<u8>) -> bool {
    forall|a: T, b: T, x: Seq<u8>, y: Seq<u8>| #[trigger] (item(a) + x) == #[trigger] (item(b) + y)
        ==> a == b && x == y
}

proof fn heads(a: Seq<u8>, b: Seq<u8>, x: Seq<u8>, y: Seq<u8>)
    requires a + x == b + y, a.len() == b.len(),
    ensures a == b, x == y,
{
    assert(a =~= (a + x).take(a.len() as int));
    assert(b =~= (b + y).take(b.len() as int));
    assert(x =~= (a + x).skip(a.len() as int));
    assert(y =~= (b + y).skip(b.len() as int));
}

proof fn words(a: u64, b: u64, x: Seq<u8>, y: Seq<u8>)
    requires word::bytes(a) + x == word::bytes(b) + y,
    ensures a == b, x == y,
{
    heads(word::bytes(a), word::bytes(b), x, y);
    word::value_bytes(a);
    word::value_bytes(b);
}

proof fn root_ends(a: RegisteredRoot, b: RegisteredRoot, x: Seq<u8>, y: Seq<u8>)
    requires root(a) + x == root(b) + y,
    ensures a == b, x == y,
{
    heads(root(a), root(b), x, y);
    words(a.0, b.0, a.1@, b.1@);
    assert(a.1 =~= b.1);
}

proof fn entry_ends(a: RegisteredEntry, b: RegisteredEntry, x: Seq<u8>, y: Seq<u8>)
    requires entry(a) + x == entry(b) + y,
    ensures a == b, x == y,
{
    let tail = |e: RegisteredEntry| match e.evidence {
        ImageConstraint::Catalog => seq![0u8],
        ImageConstraint::Seal { object } => seq![1u8] + object@,
    };
    assert(entry(a) + x =~= root(a.root) + (tail(a) + x));
    assert(entry(b) + y =~= root(b.root) + (tail(b) + y));
    root_ends(a.root, b.root, tail(a) + x, tail(b) + y);
    assert((tail(a) + x)[0] == tail(a)[0]);
    assert((tail(b) + y)[0] == tail(b)[0]);
    heads(tail(a), tail(b), x, y);
    match (a.evidence, b.evidence) {
        (ImageConstraint::Seal { object: l }, ImageConstraint::Seal { object: r }) => {
            heads(seq![1u8], seq![1u8], l@, r@);
            assert(l =~= r);
        },
        _ => {},
    }
}

proof fn separated()
    ensures separates(roots()), separates(entries()),
{
    reveal(separates);
    assert forall|a: RegisteredRoot, b: RegisteredRoot, x: Seq<u8>, y: Seq<u8>|
        #[trigger] (roots()(a) + x) == #[trigger] (roots()(b) + y) implies a == b && x == y by {
        root_ends(a, b, x, y);
    }
    assert forall|a: RegisteredEntry, b: RegisteredEntry, x: Seq<u8>, y: Seq<u8>|
        #[trigger] (entries()(a) + x) == #[trigger] (entries()(b) + y) implies a == b && x == y by {
        entry_ends(a, b, x, y);
    }
}

proof fn run_ends<T>(s: Seq<T>, t: Seq<T>, item: spec_fn(T) -> Seq<u8>, x: Seq<u8>, y: Seq<u8>)
    requires separates(item), s.len() == t.len(), run(s, item) + x == run(t, item) + y,
    ensures s == t, x == y,
    decreases s.len(),
{
    reveal(run);
    reveal(separates);
    if s.len() == 0 {
        assert(run(s, item) + x =~= x);
        assert(run(t, item) + y =~= y);
        assert(s =~= t);
    } else {
        let (a, b) = (run(s.skip(1), item) + x, run(t.skip(1), item) + y);
        assert(run(s, item) + x =~= item(s[0]) + a);
        assert(run(t, item) + y =~= item(t[0]) + b);
        assert(item(s[0]) + a == item(t[0]) + b);
        run_ends(s.skip(1), t.skip(1), item, x, y);
        assert(s =~= seq![s[0]] + s.skip(1));
        assert(t =~= seq![t[0]] + t.skip(1));
    }
}

proof fn list_ends<T>(s: Seq<T>, t: Seq<T>, item: spec_fn(T) -> Seq<u8>, x: Seq<u8>, y: Seq<u8>)
    requires
        separates(item), s.len() <= u64::MAX, t.len() <= u64::MAX,
        list(s, item) + x == list(t, item) + y,
    ensures s == t, x == y,
{
    reveal(list);
    assert(list(s, item) + x =~= word::bytes(s.len() as u64) + (run(s, item) + x));
    assert(list(t, item) + y =~= word::bytes(t.len() as u64) + (run(t, item) + y));
    words(s.len() as u64, t.len() as u64, run(s, item) + x, run(t, item) + y);
    run_ends(s, t, item, x, y);
}

proof fn run_joins<T>(s: Seq<T>, t: Seq<T>, item: spec_fn(T) -> Seq<u8>)
    ensures run(s + t, item) == run(s, item) + run(t, item),
    decreases s.len(),
{
    reveal(run);
    if s.len() == 0 {
        assert(s + t =~= t);
        assert(run(s, item) + run(t, item) =~= run(t, item));
    } else {
        assert((s + t).skip(1) =~= s.skip(1) + t);
        run_joins(s.skip(1), t, item);
        assert(run(s + t, item) =~= run(s, item) + run(t, item));
    }
}

proof fn run_push<T>(s: Seq<T>, last: T, item: spec_fn(T) -> Seq<u8>)
    ensures run(s.push(last), item) == run(s, item) + item(last),
{
    reveal(run);
    assert(s.push(last) =~= s + seq![last]);
    run_joins(s, seq![last], item);
    assert(seq![last].skip(1) =~= Seq::<T>::empty());
    assert(run(seq![last].skip(1), item) == Seq::<u8>::empty());
    assert(run(seq![last], item) =~= item(last));
}

// Once `read` items are consumed, an encoded list with more items must
// continue with a whole item. A failed item therefore refutes the list.
proof fn continues<T>(
    items: Seq<T>, read: Seq<T>, count: u64, item: spec_fn(T) -> Seq<u8>, x: Seq<u8>, rest: Seq<u8>,
)
    requires
        separates(item), items.len() <= u64::MAX, read.len() < count,
        list(items, item) + x == word::bytes(count) + (run(read, item) + rest),
    ensures exists|next: T, y: Seq<u8>| #[trigger] (item(next) + y) == rest,
{
    reveal(run);
    reveal(list);
    let n = read.len() as int;
    assert(list(items, item) + x =~= word::bytes(items.len() as u64) + (run(items, item) + x));
    words(items.len() as u64, count, run(items, item) + x, run(read, item) + rest);
    let tail = items.skip(n);
    assert(items =~= items.take(n) + tail);
    run_joins(items.take(n), tail, item);
    assert(run(items, item) + x =~= run(items.take(n), item) + (run(tail, item) + x));
    run_ends(items.take(n), read, item, run(tail, item) + x, rest);
    let y = run(tail.skip(1), item) + x;
    assert(item(tail[0]) + y =~= run(tail, item) + x);
}

proof fn started<T>(item: spec_fn(T) -> Seq<u8>, rest: Seq<u8>)
    ensures
        run(Seq::<T>::empty(), item) == Seq::<u8>::empty(),
        run(Seq::<T>::empty(), item) + rest == rest,
        forall|items: Seq<T>, x: Seq<u8>| #[trigger] (list(items, item) + x).len() >= 8,
{
    reveal(run);
    reveal(list);
    assert(run(Seq::<T>::empty(), item) + rest =~= rest);
}

proof fn finished<T>(read: Seq<T>, count: u64, item: spec_fn(T) -> Seq<u8>, rest: Seq<u8>)
    requires read.len() == count,
    ensures word::bytes(count) + (run(read, item) + rest) == list(read, item) + rest,
{
    reveal(list);
    assert(word::bytes(count) + (run(read, item) + rest) =~= list(read, item) + rest);
}

proof fn advanced<T>(
    read: Seq<T>, last: T, count: u64, item: spec_fn(T) -> Seq<u8>, rest: Seq<u8>, data: Seq<u8>,
)
    requires data == word::bytes(count) + (run(read, item) + (item(last) + rest)),
    ensures data == word::bytes(count) + (run(read.push(last), item) + rest),
{
    run_push(read, last, item);
    assert(run(read, item) + (item(last) + rest) =~= run(read.push(last), item) + rest);
}

proof fn refuted<T>(read: Seq<T>, count: u64, item: spec_fn(T) -> Seq<u8>, rest: Seq<u8>, data: Seq<u8>)
    requires
        separates(item), read.len() < count,
        data == word::bytes(count) + (run(read, item) + rest),
        forall|next: T, y: Seq<u8>| #[trigger] (item(next) + y) != rest,
    ensures
        forall|items: Seq<T>, x: Seq<u8>| items.len() <= u64::MAX ==> #[trigger] (list(items, item) + x) != data,
{
    assert forall|items: Seq<T>, x: Seq<u8>| items.len() <= u64::MAX implies
        #[trigger] (list(items, item) + x) != data by {
        if list(items, item) + x == data { continues(items, read, count, item, x, rest); }
    }
}

impl RootRegister {
    /// The bytes name one register and one write.
    pub(super) proof fn injective(&self, other: &Self, write: [u8; 16], peer: [u8; 16])
        ensures (self.encoded(write) == other.encoded(peer)) == (self.same(*other) && write == peer),
    {
        if self.encoded(write) == other.encoded(peer) {
            separated();
            self.lengths();
            other.lengths();
            let (a, b) = (scan(self.first_split_scan), scan(other.first_split_scan));
            let (p, q) = (list(self.pending@, roots()) + a, list(other.pending@, roots()) + b);
            let (e, f) = (word::bytes(self.epoch) + self.fields(), word::bytes(other.epoch) + other.fields());
            heads(seq![FORMAT], seq![FORMAT], write@ + e, peer@ + f);
            heads(write@, peer@, e, f);
            assert(write =~= peer);
            words(self.epoch, other.epoch, self.fields(), other.fields());
            list_ends(self.covered@, other.covered@, entries(), p, q);
            list_ends(self.pending@, other.pending@, roots(), a, b);
            assert(a[0] == b[0]);
            match (self.first_split_scan, other.first_split_scan) {
                (Some(l), Some(r)) => {
                    heads(seq![1u8], seq![1u8], root(l), root(r));
                    assert(root(l) + Seq::<u8>::empty() =~= root(r) + Seq::<u8>::empty());
                    root_ends(l, r, Seq::empty(), Seq::empty());
                },
                _ => {},
            }
        }
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(ensures final(bytes)@ == old(bytes)@ + root(held)))]
fn put_root(bytes: &mut Vec<u8>, held: RegisteredRoot) {
    bytes.extend_from_slice(&word::encode(held.0));
    bytes.extend_from_slice(&held.1);
    #[cfg(verus_keep_ghost)]
    proof! { assert(bytes@ =~= old(bytes)@ + root(held)); }
}

#[cfg_attr(verus_keep_ghost, verus_spec(ensures final(bytes)@ == old(bytes)@ + entry(held)))]
fn put_entry(bytes: &mut Vec<u8>, held: RegisteredEntry) {
    put_root(bytes, held.root);
    match held.evidence {
        ImageConstraint::Catalog => bytes.push(0),
        ImageConstraint::Seal { object } => {
            bytes.push(1);
            bytes.extend_from_slice(&object);
        }
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(bytes@ =~= old(bytes)@ + entry(held)); }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some((array, rest)) ==> data@ == array@ + rest@,
    out is None ==> data@.len() < N,
))]
fn array<const N: usize>(data: &[u8]) -> Option<([u8; N], &[u8])> {
    if data.len() < N { return None; }
    let mut array = [0u8; N];
    array.copy_from_slice(&data[..N]);
    #[cfg(verus_keep_ghost)]
    proof! { assert(data@ =~= array@ + data@.skip(N as int)); }
    Some((array, &data[N..]))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some((held, rest)) ==> data@ == root(held) + rest@,
    out is None ==> forall|held: RegisteredRoot, x: Seq<u8>| #[trigger] (root(held) + x) != data@,
))]
fn take_root(data: &[u8]) -> Option<(RegisteredRoot, &[u8])> {
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|held: RegisteredRoot, x: Seq<u8>| data@.len() < 40 implies
            #[trigger] (root(held) + x) != data@ by {
            assert((root(held) + x).len() >= 40);
        }
    }
    let (at, rest) = word::split(data)?;
    let (digest, rest) = array::<32>(rest)?;
    #[cfg(verus_keep_ghost)]
    proof! { assert(data@ =~= root((at, digest)) + rest@); }
    Some(((at, digest), rest))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some((held, rest)) ==> data@ == entry(held) + rest@,
    out is None ==> forall|held: RegisteredEntry, x: Seq<u8>| #[trigger] (entry(held) + x) != data@,
))]
fn take_entry(data: &[u8]) -> Option<(RegisteredEntry, &[u8])> {
    let Some((held, rest)) = take_root(data) else {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|e: RegisteredEntry, x: Seq<u8>| #[trigger] (entry(e) + x) != data@ by {
                let y = (entry(e) + x).skip(40);
                assert(entry(e) + x =~= root(e.root) + y);
            }
        }
        return None;
    };
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|e: RegisteredEntry, x: Seq<u8>| #[trigger] (entry(e) + x) == data@ implies
            rest@.len() > 0 && match e.evidence {
                ImageConstraint::Catalog => rest@[0] == 0,
                ImageConstraint::Seal { .. } => rest@[0] == 1 && rest@.len() >= 33,
            } by {
            let y = (entry(e) + x).skip(40);
            assert(entry(e) + x =~= root(e.root) + y);
            root_ends(e.root, held, y, rest@);
        }
    }
    if rest.is_empty() { return None; }
    let body = &rest[1..];
    #[cfg(verus_keep_ghost)]
    proof! { assert(rest@ =~= seq![rest@[0]] + body@); }
    let (evidence, tail) = match rest[0] {
        0 => (ImageConstraint::Catalog, body),
        1 => {
            let (object, tail) = array::<32>(body)?;
            #[cfg(verus_keep_ghost)]
            proof! { assert(rest@ =~= seq![1u8] + object@ + tail@); }
            (ImageConstraint::Seal { object }, tail)
        }
        _ => return None,
    };
    let out = CoveredRoot { root: held, evidence };
    #[cfg(verus_keep_ghost)]
    proof! { assert(data@ =~= entry(out) + tail@); }
    Some((out, tail))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some((items, rest)) ==> data@ == list(items@, entries()) + rest@,
    out is None ==> forall|items: Seq<RegisteredEntry>, x: Seq<u8>| items.len() <= u64::MAX
        ==> #[trigger] (list(items, entries()) + x) != data@,
))]
fn take_entries(data: &[u8]) -> Option<(Vec<RegisteredEntry>, &[u8])> {
    let Some((count, mut rest)) = word::split(data) else {
        #[cfg(verus_keep_ghost)]
        proof! {
            started::<RegisteredEntry>(entries(), data@);
        }
        return None;
    };
    #[cfg(verus_keep_ghost)]
    proof! { separated(); }
    let mut items = Vec::new();
    #[cfg(verus_keep_ghost)]
    proof! { started::<RegisteredEntry>(entries(), rest@); assert(items@ =~= Seq::empty()); }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            separates(entries()), items@.len() <= count,
            data@ == word::bytes(count) + (run(items@, entries()) + rest@),
        decreases count - items@.len(),
    ))]
    while (items.len() as u64) < count {
        let Some((item, tail)) = take_entry(rest) else {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|next: RegisteredEntry, y: Seq<u8>| #[trigger] (entries()(next) + y) != rest@ by {
                    assert(entry(next) + y != rest@);
                }
                refuted(items@, count, entries(), rest@, data@);
            }
            return None;
        };
        #[cfg(verus_keep_ghost)]
        proof! {
            advanced(items@, item, count, entries(), tail@, data@);
        }
        items.push(item);
        rest = tail;
    }
    #[cfg(verus_keep_ghost)]
    proof! { finished(items@, count, entries(), rest@); }
    Some((items, rest))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some((items, rest)) ==> data@ == list(items@, roots()) + rest@,
    out is None ==> forall|items: Seq<RegisteredRoot>, x: Seq<u8>| items.len() <= u64::MAX
        ==> #[trigger] (list(items, roots()) + x) != data@,
))]
fn take_roots(data: &[u8]) -> Option<(Vec<RegisteredRoot>, &[u8])> {
    let Some((count, mut rest)) = word::split(data) else {
        #[cfg(verus_keep_ghost)]
        proof! {
            started::<RegisteredRoot>(roots(), data@);
        }
        return None;
    };
    #[cfg(verus_keep_ghost)]
    proof! { separated(); }
    let mut items = Vec::new();
    #[cfg(verus_keep_ghost)]
    proof! { started::<RegisteredRoot>(roots(), rest@); assert(items@ =~= Seq::empty()); }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            separates(roots()), items@.len() <= count,
            data@ == word::bytes(count) + (run(items@, roots()) + rest@),
        decreases count - items@.len(),
    ))]
    while (items.len() as u64) < count {
        let Some((item, tail)) = take_root(rest) else {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|next: RegisteredRoot, y: Seq<u8>| #[trigger] (roots()(next) + y) != rest@ by {
                    assert(root(next) + y != rest@);
                }
                refuted(items@, count, roots(), rest@, data@);
            }
            return None;
        };
        #[cfg(verus_keep_ghost)]
        proof! {
            advanced(items@, item, count, roots(), tail@, data@);
        }
        items.push(item);
        rest = tail;
    }
    #[cfg(verus_keep_ghost)]
    proof! { finished(items@, count, roots(), rest@); }
    Some((items, rest))
}

/// The scan is the last field, so it must account for every byte left.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(held) ==> data@ == scan(held),
    out is None ==> forall|held: Option<RegisteredRoot>| #[trigger] scan(held) != data@,
))]
fn take_scan(data: &[u8]) -> Option<Option<RegisteredRoot>> {
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|held: Option<RegisteredRoot>| #[trigger] scan(held) == data@ implies
            data@.len() == (if held is Some { 41int } else { 1int }) && data@[0] == (if held is Some { 1u8 } else { 0u8 }) by {}
    }
    if data.len() == 1 && data[0] == 0 {
        #[cfg(verus_keep_ghost)]
        proof! { assert(data@ =~= scan(None)); }
        return Some(None);
    }
    if data.len() != 41 || data[0] != 1 { return None; }
    let body = &data[1..];
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(data@ =~= seq![1u8] + body@);
        assert forall|held: Option<RegisteredRoot>| #[trigger] scan(held) == data@ implies
            exists|r: RegisteredRoot, x: Seq<u8>| #[trigger] (root(r) + x) == body@ by {
            let r = held.unwrap();
            assert(root(r) + Seq::<u8>::empty() =~= scan(held).skip(1));
            assert(scan(held).skip(1) =~= body@);
        }
    }
    let (held, _rest) = take_root(body)?;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(root(held).len() == 40);
        assert(_rest@.len() == 0);
        assert(data@ =~= scan(Some(held)));
    }
    Some(Some(held))
}

type Fields = (Vec<RegisteredEntry>, Vec<RegisteredRoot>, Option<RegisteredRoot>);

/// Everything after the epoch, through the last byte.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(held) ==> data@ == list(held.0@, entries()) + (list(held.1@, roots()) + scan(held.2)),
    out is None ==> forall|register: RootRegister| #[trigger] register.fields() != data@,
))]
fn take_fields(data: &[u8]) -> Option<Fields> {
    #[cfg(verus_keep_ghost)]
    proof! {
        separated();
        assert forall|r: RootRegister| #[trigger] r.fields() == data@ implies
            r.covered@.len() <= u64::MAX && r.pending@.len() <= u64::MAX by { r.lengths(); }
    }
    let (covered, held) = take_entries(data)?;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(covered.len() == covered@.len());
        assert forall|r: RootRegister| #[trigger] r.fields() == data@ implies
            held@ == list(r.pending@, roots()) + scan(r.first_split_scan) by {
            list_ends(r.covered@, covered@, entries(),
                list(r.pending@, roots()) + scan(r.first_split_scan), held@);
        }
    }
    let (pending, last) = take_roots(held)?;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(pending.len() == pending@.len());
        assert forall|r: RootRegister| #[trigger] r.fields() == data@ implies
            last@ == scan(r.first_split_scan) by {
            list_ends(r.pending@, pending@, roots(), scan(r.first_split_scan), last@);
        }
    }
    let first_split_scan = take_scan(last)?;
    Some((covered, pending, first_split_scan))
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl RootRegister {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == self.encoded(*write)))]
    pub(super) fn to_bytes(&self, write: &[u8; 16]) -> Vec<u8> {
        let mut bytes = Vec::new();
        bytes.push(FORMAT);
        bytes.extend_from_slice(write);
        bytes.extend_from_slice(&word::encode(self.epoch));
        bytes.extend_from_slice(&word::encode(self.covered.len() as u64));
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost before = bytes@; }
        #[cfg(verus_keep_ghost)]
        proof! { started::<RegisteredEntry>(entries(), before); assert(self.covered@.take(0) =~= Seq::empty()); }
        let mut i = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                i <= self.covered@.len(),
                bytes@ == before + run(self.covered@.take(i as int), entries()),
            decreases self.covered@.len() - i,
        ))]
        while i < self.covered.len() {
            put_entry(&mut bytes, self.covered[i]);
            #[cfg(verus_keep_ghost)]
            proof! {
                run_push(self.covered@.take(i as int), self.covered@[i as int], entries());
                assert(self.covered@.take(i + 1) =~= self.covered@.take(i as int).push(self.covered@[i as int]));
                assert(bytes@ =~= before + run(self.covered@.take(i + 1), entries()));
            }
            i += 1;
        }
        #[cfg(verus_keep_ghost)]
        proof! { assert(self.covered@.take(i as int) =~= self.covered@); }
        bytes.extend_from_slice(&word::encode(self.pending.len() as u64));
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost middle = bytes@; }
        #[cfg(verus_keep_ghost)]
        proof! { started::<RegisteredRoot>(roots(), middle); assert(self.pending@.take(0) =~= Seq::empty()); }
        let mut j = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                j <= self.pending@.len(),
                bytes@ == middle + run(self.pending@.take(j as int), roots()),
            decreases self.pending@.len() - j,
        ))]
        while j < self.pending.len() {
            put_root(&mut bytes, self.pending[j]);
            #[cfg(verus_keep_ghost)]
            proof! {
                run_push(self.pending@.take(j as int), self.pending@[j as int], roots());
                assert(self.pending@.take(j + 1) =~= self.pending@.take(j as int).push(self.pending@[j as int]));
                assert(bytes@ =~= middle + run(self.pending@.take(j + 1), roots()));
            }
            j += 1;
        }
        #[cfg(verus_keep_ghost)]
        proof! { assert(self.pending@.take(j as int) =~= self.pending@); }
        match self.first_split_scan {
            None => bytes.push(0),
            Some(held) => {
                bytes.push(1);
                put_root(&mut bytes, held);
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            reveal(list);
            assert(bytes@ =~= self.encoded(*write));
        }
        bytes
    }

    /// Accept exactly the bytes `to_bytes` writes for some register and
    /// write. Structural validity is a separate question.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out matches Some((register, write)) ==> data@ == register.encoded(write),
        out is None ==> forall|register: RootRegister, write: [u8; 16]|
            #[trigger] register.encoded(write) != data@,
    ))]
    pub(super) fn from_bytes(data: &[u8]) -> Option<(Self, [u8; 16])> {
        if data.is_empty() || data[0] != FORMAT {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|register: RootRegister, write: [u8; 16]|
                    #[trigger] register.encoded(write) != data@ by {
                    assert(register.encoded(write)[0] == FORMAT);
                }
            }
            return None;
        }
        let body = &data[1..];
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(data@ =~= seq![FORMAT] + body@);
            assert forall|r: RootRegister, w: [u8; 16]| #[trigger] r.encoded(w) == data@ implies
                body@.len() >= 24 && body@.skip(24) == r.fields() by {
                let framed = w@ + (word::bytes(r.epoch) + r.fields());
                heads(seq![FORMAT], seq![FORMAT], framed, body@);
                assert(framed.skip(24) =~= r.fields());
            }
        }
        let (write, rest) = array::<16>(body)?;
        let (epoch, fields) = word::split(rest)?;
        #[cfg(verus_keep_ghost)]
        proof! { assert(body@.skip(24) =~= fields@); }
        let (covered, pending, first_split_scan) = take_fields(fields)?;
        let register = Self { epoch, covered, pending, first_split_scan };
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(fields@ == register.fields());
            assert(data@ =~= register.encoded(write));
        }
        Some((register, write))
    }
}
