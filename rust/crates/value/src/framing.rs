//! A byte string that a hash takes, part by part.
//!
//! A part of variable length follows its length, so where it ends is known and two values never share a string. The
//! `*_layout` functions are the codes of Lean `RTDB.Transaction.DecisionEncoding`.

#![allow(unexpected_cfgs)]

use crate::big_endian;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

pub struct Framing(Vec<u8>);

#[cfg(verus_keep_ghost)]
verus! {
impl Framing {
    pub closed spec fn view(self) -> Seq<u8> { self.0@ }
}

/// Eight bytes, big-endian.
pub open spec fn word(n: u64) -> Seq<u8> { big_endian::bytes(n) }

/// Four bytes, big-endian.
pub open spec fn half(n: u32) -> Seq<u8> {
    seq![(n >> 24u32) as u8, (n >> 16u32) as u8, (n >> 8u32) as u8, n as u8]
}

/// Lean `bigEndian 8`.
// lean-link: decision_encoding = RTDB.Core.Values.bigEndian
pub open spec fn count_layout(n: nat) -> Seq<u8> {
    seq![
        (n / 72057594037927936) as u8, (n / 281474976710656) as u8,
        (n / 1099511627776) as u8, (n / 4294967296) as u8,
        (n / 16777216) as u8, (n / 65536) as u8,
        (n / 256) as u8, n as u8,
    ]
}

/// Lean `framed`.
// lean-link: decision_encoding = RTDB.Transaction.DecisionEncoding.framed
pub open spec fn framed_layout(bytes: Seq<u8>) -> Seq<u8> {
    count_layout(bytes.len()) + bytes
}

// lean-link: decision_encoding = RTDB.Transaction.DecisionEncoding.Code.either
pub open spec fn tagged_layout(tag: u8, rest: Seq<u8>) -> Seq<u8> {
    seq![tag] + rest
}

/// Lean `Code.opt`.
// lean-link: decision_encoding = RTDB.Transaction.DecisionEncoding.Code.opt
pub open spec fn option_layout(item: Option<Seq<u8>>) -> Seq<u8> {
    match item {
        None => tagged_layout(0u8, Seq::empty()),
        Some(item) => tagged_layout(1u8, item),
    }
}

/// Lean `body`.
// lean-link: decision_encoding = RTDB.Transaction.DecisionEncoding.body
pub open spec fn joined_layout(items: Seq<Seq<u8>>) -> Seq<u8>
    decreases items.len(),
{
    if items.len() == 0 {
        Seq::empty()
    } else {
        items[0] + joined_layout(items.drop_first())
    }
}

/// Lean `Code.many`: a list after the number of its items.
// lean-link: decision_encoding = RTDB.Transaction.DecisionEncoding.Code.many
pub open spec fn many_layout(items: Seq<Seq<u8>>) -> Seq<u8> {
    count_layout(items.len()) + joined_layout(items)
}

/// The first `n` items of a list, each by its own bytes.
pub open spec fn each<T>(items: Seq<T>, one: spec_fn(T) -> Seq<u8>, n: nat) -> Seq<Seq<u8>> {
    Seq::new(n, |i: int| one(items[i]))
}

pub open spec fn all<T>(items: Seq<T>, one: spec_fn(T) -> Seq<u8>) -> Seq<Seq<u8>> {
    each(items, one, items.len())
}

pub proof fn joined_push(items: Seq<Seq<u8>>, item: Seq<u8>)
    ensures joined_layout(items.push(item)) == joined_layout(items) + item,
    decreases items.len(),
{
    let more = items.push(item);
    if items.len() == 0 {
        assert(more.drop_first() =~= Seq::<Seq<u8>>::empty());
        assert(joined_layout(more.drop_first()) =~= Seq::<u8>::empty());
        assert(joined_layout(more) =~= joined_layout(items) + item);
    } else {
        assert(more.drop_first() =~= items.drop_first().push(item));
        joined_push(items.drop_first(), item);
        assert(joined_layout(more) =~= joined_layout(items) + item);
    }
}

/// One more item of a list adds its bytes at the end.
pub proof fn each_push<T>(items: Seq<T>, one: spec_fn(T) -> Seq<u8>, n: nat)
    ensures joined_layout(each(items, one, n + 1)) == joined_layout(each(items, one, n)) + one(items[n as int]),
{
    assert(each(items, one, n + 1) =~= each(items, one, n).push(one(items[n as int])));
    joined_push(each(items, one, n), one(items[n as int]));
}

pub proof fn count_word(n: u64)
    ensures count_layout(n as nat) == word(n),
{
    assert((n >> 56) == n / 72057594037927936u64) by(bit_vector);
    assert((n >> 48) == n / 281474976710656u64) by(bit_vector);
    assert((n >> 40) == n / 1099511627776u64) by(bit_vector);
    assert((n >> 32) == n / 4294967296u64) by(bit_vector);
    assert((n >> 24) == n / 16777216u64) by(bit_vector);
    assert((n >> 16) == n / 65536u64) by(bit_vector);
    assert((n >> 8) == n / 256u64) by(bit_vector);
    assert(count_layout(n as nat) =~= word(n));
}

/// The two strings differ before either ends.
pub open spec fn parted(left: Seq<u8>, right: Seq<u8>) -> bool {
    exists|i: int| 0 <= i < left.len() && i < right.len() && #[trigger] left[i] != right[i]
}

/// Nothing that starts with one of two parted domains starts with the other.
pub proof fn parted_never_meets(left: Seq<u8>, right: Seq<u8>, x: Seq<u8>, y: Seq<u8>)
    requires parted(left, right),
    ensures left + x != right + y,
{
    let i = choose|i: int| 0 <= i < left.len() && i < right.len() && #[trigger] left[i] != right[i];
    assert((left + x)[i] == left[i] && (right + y)[i] == right[i]);
}

/// Four bytes are of one number.
pub proof fn half_binds(a: u32, b: u32)
    requires half(a) == half(b),
    ensures a == b,
{
    let (x, y) = (half(a), half(b));
    assert(x[0] == y[0] && x[1] == y[1] && x[2] == y[2] && x[3] == y[3]);
    assert(a == b) by(bit_vector)
        requires
            (a >> 24u32) as u8 == (b >> 24u32) as u8, (a >> 16u32) as u8 == (b >> 16u32) as u8,
            (a >> 8u32) as u8 == (b >> 8u32) as u8, a as u8 == b as u8;
}

/// Whatever follows a framed string, its end is known.
pub proof fn framed_ends(a: Seq<u8>, b: Seq<u8>, x: Seq<u8>, y: Seq<u8>)
    requires a.len() <= u64::MAX, b.len() <= u64::MAX, framed_layout(a) + x == framed_layout(b) + y,
    ensures a == b, x == y,
{
    let left = framed_layout(a) + x;
    let right = framed_layout(b) + y;
    count_word(a.len() as u64);
    count_word(b.len() as u64);
    big_endian::value_bytes(a.len() as u64);
    big_endian::value_bytes(b.len() as u64);
    assert(left.take(8) =~= word(a.len() as u64));
    assert(right.take(8) =~= word(b.len() as u64));
    assert(a.len() == b.len());
    assert(left.subrange(8, 8 + a.len() as int) =~= a);
    assert(right.subrange(8, 8 + b.len() as int) =~= b);
    assert(left.skip(8 + a.len() as int) =~= x);
    assert(right.skip(8 + b.len() as int) =~= y);
}
}

/// Whether no input under one domain is an input under the other. Two domains of one hash are compared where they are
/// declared, so a pair that fails does not compile.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out ==> parted(left@, right@)))]
pub const fn apart(left: &[u8], right: &[u8]) -> bool {
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant i <= left@.len(), i <= right@.len(),
        decreases left@.len() - i,
    ))]
    while i < left.len() && i < right.len() {
        if left[i] != right[i] {
            #[cfg(verus_keep_ghost)]
            proof! { assert(left@[i as int] != right@[i as int]); }
            return true;
        }
        i += 1;
    }
    false
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Framing {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == domain@))]
    pub fn new(domain: &[u8]) -> Self {
        let mut bytes = Vec::new();
        bytes.extend_from_slice(domain);
        #[cfg(verus_keep_ghost)]
        proof! { assert(bytes@ =~= domain@); }
        Self(bytes)
    }

    /// A part whose length the parts before it, or its type, fix.
    #[cfg_attr(verus_keep_ghost, verus_spec(ensures final(self)@ == old(self)@ + part@))]
    pub fn fixed(&mut self, part: &[u8]) {
        self.0.extend_from_slice(part);
        #[cfg(verus_keep_ghost)]
        proof! { assert(self@ =~= old(self)@ + part@); }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(ensures final(self)@ == old(self)@ + seq![tag]))]
    pub fn tag(&mut self, tag: u8) {
        self.0.push(tag);
        #[cfg(verus_keep_ghost)]
        proof! { assert(self@ =~= old(self)@ + seq![tag]); }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(ensures final(self)@ == old(self)@ + word(n)))]
    pub fn word(&mut self, n: u64) {
        self.fixed(&big_endian::encode(n));
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(ensures final(self)@ == old(self)@ + half(n)))]
    pub fn half(&mut self, n: u32) {
        self.fixed(&[(n >> 24u32) as u8, (n >> 16u32) as u8, (n >> 8u32) as u8, n as u8]);
        #[cfg(verus_keep_ghost)]
        proof! { assert(self@ =~= old(self)@ + half(n)); }
    }

    /// The number of items or bytes that follow.
    #[cfg_attr(verus_keep_ghost, verus_spec(ensures final(self)@ == old(self)@ + count_layout(count as nat)))]
    pub fn count(&mut self, count: usize) {
        #[cfg(verus_keep_ghost)]
        proof! { count_word(count as u64); }
        self.word(count as u64);
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(ensures final(self)@ == old(self)@ + framed_layout(part@)))]
    pub fn bytes(&mut self, part: &[u8]) {
        self.count(part.len());
        self.fixed(part);
        #[cfg(verus_keep_ghost)]
        proof! { assert(self@ =~= old(self)@ + framed_layout(part@)); }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == self@))]
    pub fn into_bytes(self) -> Vec<u8> { self.0 }
}
