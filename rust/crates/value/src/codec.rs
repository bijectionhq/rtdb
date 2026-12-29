//! The canonical bytes of a stored record.
//!
//! `#[derive(CanonicalCodec)]` writes and reads the fields in declaration order. A number has a fixed width, most significant
//! byte first, a list has the number of its items as eight bytes in front, and an enum has one tag byte. What was written
//! reads back, no value has two forms, no two values share their bytes, and a reader refuses all other bytes by name.
//!
//! The derive checks the form of a record. What else its owner demands of the fields, such as an order or a bound, its owner
//! checks after the read.

#![allow(unexpected_cfgs)]

pub use rtdb_codec_derive::CanonicalCodec;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
use crate::framing::{half, half_binds, word};
use crate::{big_endian, framing::Framing, record_field};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
#[path = "codec/codec_step.rs"]
mod codec_step;

/// Why bytes are not a record. It names no byte of a field.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum ImageError {
    /// The bytes end inside a field.
    Truncated,
    /// A tag byte names no variant, no version or no truth value.
    Tag(u8),
    /// Bytes follow the last field.
    Trailing,
}

/// A type with a canonical image.
/// Erasing the proof keeps the bounds on the fields of a composite image.
///
/// ```compile_fail
/// use rtdb_value::codec::{Image, Pair};
/// struct Unspecified;
/// fn needs_image<T: Image>() {}
/// needs_image::<Pair<u64, Vec<Unspecified>>>();
/// ```
#[cfg(not(verus_keep_ghost))]
pub trait Image {}

#[cfg(not(verus_keep_ghost))]
impl Image for () {}
#[cfg(not(verus_keep_ghost))]
impl Image for bool {}
#[cfg(not(verus_keep_ghost))]
impl Image for u16 {}
#[cfg(not(verus_keep_ghost))]
impl Image for u32 {}
#[cfg(not(verus_keep_ghost))]
impl Image for u64 {}
#[cfg(not(verus_keep_ghost))]
impl Image for i64 {}
#[cfg(not(verus_keep_ghost))]
impl Image for u128 {}
#[cfg(not(verus_keep_ghost))]
impl<const N: usize> Image for [u8; N] {}
#[cfg(not(verus_keep_ghost))]
impl<T: Image> Image for &T {}
#[cfg(not(verus_keep_ghost))]
impl<T: Image> Image for Vec<T> {}
#[cfg(not(verus_keep_ghost))]
impl<A: Image, B: Image> Image for Pair<A, B> {}

#[cfg(verus_keep_ghost)]
verus! {

/// The fields of a value and their bytes, placed in front of whatever follows them.
pub trait Image {
    /// Equality of every field, by value.
    spec fn same(&self, other: &Self) -> bool;

    /// The number of items of each list fits its word. A value that was written has this.
    spec fn fits(&self) -> bool;

    spec fn ahead(&self, rest: Seq<u8>) -> Seq<u8>;

    /// The bytes determine the fields, and where they end.
    proof fn exact(&self, other: &Self, rest: Seq<u8>, tail: Seq<u8>)
        requires self.fits(), other.fits(), self.ahead(rest) == other.ahead(tail),
        ensures self.same(other), rest == tail;
}

/// All bytes of one value.
pub open spec fn image_spec<T: Image>(value: &T) -> Seq<u8> { value.ahead(Seq::empty()) }

pub proof fn image_exact<T: Image>(a: &T, b: &T)
    requires a.fits(), b.fits(), image_spec(a) == image_spec(b),
    ensures a.same(b),
{
    a.exact(b, Seq::empty(), Seq::empty());
}

/// What was appended stands in front of whatever follows.
pub proof fn appended(before: Seq<u8>, part: Seq<u8>, after: Seq<u8>)
    requires after == before + part,
    ensures forall|rest: Seq<u8>| #[trigger] (after + rest) == before + (part + rest),
{
    assert forall|rest: Seq<u8>| #[trigger] (after + rest) == before + (part + rest) by {
        assert(after + rest =~= before + (part + rest));
    }
}

/// One byte that names the variant.
pub open spec fn tagged(tag: u8, rest: Seq<u8>) -> Seq<u8> { seq![tag] + rest }

pub proof fn tagged_first(tag: u8, rest: Seq<u8>)
    ensures tagged(tag, rest).len() > 0, tagged(tag, rest)[0] == tag,
{
    assert(seq![tag].len() == 1);
    assert(seq![tag][0] == tag);
}

/// Equal tagged bytes have one tag, and the same bytes behind it.
pub proof fn tagged_same(tag: u8, other: u8, rest: Seq<u8>, tail: Seq<u8>)
    requires tagged(tag, rest) == tagged(other, tail),
    ensures tag == other, rest == tail,
{
    tagged_first(tag, rest);
    tagged_first(other, tail);
    big_endian::heads(seq![tag], seq![other], rest, tail);
}

pub proof fn tagged_exact<T: Image>(tag: u8, a: &T, b: &T, rest: Seq<u8>, tail: Seq<u8>)
    requires a.fits(), b.fits(), tagged(tag, a.ahead(rest)) == tagged(tag, b.ahead(tail)),
    ensures a.same(b), rest == tail,
{
    tagged_same(tag, tag, a.ahead(rest), b.ahead(tail));
    a.exact(b, rest, tail);
}

/// Two bytes, the most significant first.
pub open spec fn quarter(n: u16) -> Seq<u8> { seq![(n >> 8u16) as u8, n as u8] }

impl Image for () {
    open spec fn same(&self, _other: &Self) -> bool { true }
    open spec fn fits(&self) -> bool { true }
    open spec fn ahead(&self, rest: Seq<u8>) -> Seq<u8> { rest }
    proof fn exact(&self, _other: &Self, _rest: Seq<u8>, _tail: Seq<u8>) {}
}

impl Image for bool {
    open spec fn same(&self, other: &Self) -> bool { *self == *other }
    open spec fn fits(&self) -> bool { true }
    open spec fn ahead(&self, rest: Seq<u8>) -> Seq<u8> { tagged(if *self { 1u8 } else { 0u8 }, rest) }
    proof fn exact(&self, other: &Self, rest: Seq<u8>, tail: Seq<u8>) {
        tagged_same(if *self { 1u8 } else { 0u8 }, if *other { 1u8 } else { 0u8 }, rest, tail);
    }
}

impl Image for u16 {
    open spec fn same(&self, other: &Self) -> bool { *self == *other }
    open spec fn fits(&self) -> bool { true }
    open spec fn ahead(&self, rest: Seq<u8>) -> Seq<u8> { quarter(*self) + rest }
    proof fn exact(&self, other: &Self, rest: Seq<u8>, tail: Seq<u8>) {
        let (a, b) = (*self, *other);
        let (x, y) = (quarter(a), quarter(b));
        big_endian::heads(x, y, rest, tail);
        assert(x[0] == y[0] && x[1] == y[1]);
        assert(a == b) by (bit_vector) requires (a >> 8u16) as u8 == (b >> 8u16) as u8, a as u8 == b as u8;
    }
}

impl Image for u32 {
    open spec fn same(&self, other: &Self) -> bool { *self == *other }
    open spec fn fits(&self) -> bool { true }
    open spec fn ahead(&self, rest: Seq<u8>) -> Seq<u8> { half(*self) + rest }
    proof fn exact(&self, other: &Self, rest: Seq<u8>, tail: Seq<u8>) {
        big_endian::heads(half(*self), half(*other), rest, tail);
        half_binds(*self, *other);
    }
}

impl Image for u64 {
    open spec fn same(&self, other: &Self) -> bool { *self == *other }
    open spec fn fits(&self) -> bool { true }
    open spec fn ahead(&self, rest: Seq<u8>) -> Seq<u8> { word(*self) + rest }
    proof fn exact(&self, other: &Self, rest: Seq<u8>, tail: Seq<u8>) {
        big_endian::ends(*self, *other, rest, tail);
    }
}

// Two's complement.
impl Image for i64 {
    open spec fn same(&self, other: &Self) -> bool { *self == *other }
    open spec fn fits(&self) -> bool { true }
    open spec fn ahead(&self, rest: Seq<u8>) -> Seq<u8> { (*self as u64).ahead(rest) }
    proof fn exact(&self, other: &Self, rest: Seq<u8>, tail: Seq<u8>) {
        let (a, b) = (*self, *other);
        (a as u64).exact(&(b as u64), rest, tail);
        assert(a == b) by (bit_vector) requires a as u64 == b as u64;
    }
}

// Two words, the high one first.
impl Image for u128 {
    open spec fn same(&self, other: &Self) -> bool { *self == *other }
    open spec fn fits(&self) -> bool { true }
    open spec fn ahead(&self, rest: Seq<u8>) -> Seq<u8> {
        ((*self >> 64u128) as u64).ahead((*self as u64).ahead(rest))
    }
    proof fn exact(&self, other: &Self, rest: Seq<u8>, tail: Seq<u8>) {
        let (a, b) = (*self, *other);
        ((a >> 64u128) as u64).exact(&((b >> 64u128) as u64), (a as u64).ahead(rest), (b as u64).ahead(tail));
        (a as u64).exact(&(b as u64), rest, tail);
        assert(a == b) by (bit_vector)
            requires (a >> 64u128) as u64 == (b >> 64u128) as u64, a as u64 == b as u64;
    }
}

impl<const N: usize> Image for [u8; N] {
    open spec fn same(&self, other: &Self) -> bool { self@ == other@ }
    open spec fn fits(&self) -> bool { true }
    open spec fn ahead(&self, rest: Seq<u8>) -> Seq<u8> { self@ + rest }
    proof fn exact(&self, other: &Self, rest: Seq<u8>, tail: Seq<u8>) {
        assert(self@.len() == N && other@.len() == N);
        big_endian::heads(self@, other@, rest, tail);
    }
}

// A borrowed field has the bytes of the field.
impl<T: Image> Image for &T {
    open spec fn same(&self, other: &Self) -> bool { (**self).same(&**other) }
    open spec fn fits(&self) -> bool { (**self).fits() }
    open spec fn ahead(&self, rest: Seq<u8>) -> Seq<u8> { (**self).ahead(rest) }
    proof fn exact(&self, other: &Self, rest: Seq<u8>, tail: Seq<u8>) {
        (**self).exact(&**other, rest, tail);
    }
}

#[verifier::opaque]
pub open spec fn list_ahead<T: Image>(items: Seq<T>, rest: Seq<u8>) -> Seq<u8>
    decreases items.len(),
{
    if items.len() == 0 { rest } else { items[0].ahead(list_ahead(items.drop_first(), rest)) }
}

pub proof fn list_push<T: Image>(items: Seq<T>, item: T, rest: Seq<u8>)
    ensures list_ahead(items.push(item), rest) == list_ahead(items, item.ahead(rest)),
    decreases items.len(),
{
    reveal(list_ahead);
    let longer = items.push(item);
    if items.len() == 0 {
        assert(longer.drop_first() =~= Seq::<T>::empty());
        assert(list_ahead(longer.drop_first(), rest) == rest);
    } else {
        assert(longer.drop_first() =~= items.drop_first().push(item));
        assert(longer[0] == items[0]);
        list_push(items.drop_first(), item, rest);
    }
}

pub proof fn list_exact<T: Image>(a: Seq<T>, b: Seq<T>, rest: Seq<u8>, tail: Seq<u8>)
    requires
        a.len() == b.len(),
        forall|i: int| 0 <= i < a.len() ==> (#[trigger] a[i]).fits(),
        forall|i: int| 0 <= i < b.len() ==> (#[trigger] b[i]).fits(),
        list_ahead(a, rest) == list_ahead(b, tail),
    ensures
        forall|i: int| 0 <= i < a.len() ==> (#[trigger] a[i]).same(&b[i]),
        rest == tail,
    decreases a.len(),
{
    reveal(list_ahead);
    if a.len() > 0 {
        let (x, y) = (a.drop_first(), b.drop_first());
        a[0].exact(&b[0], list_ahead(x, rest), list_ahead(y, tail));
        assert forall|i: int| 0 <= i < x.len() implies (#[trigger] x[i]).fits() by { assert(x[i] == a[i + 1]); }
        assert forall|i: int| 0 <= i < y.len() implies (#[trigger] y[i]).fits() by { assert(y[i] == b[i + 1]); }
        list_exact(x, y, rest, tail);
        assert forall|i: int| 0 <= i < a.len() implies (#[trigger] a[i]).same(&b[i]) by {
            if i > 0 { assert(x[i - 1] == a[i] && y[i - 1] == b[i]); }
        }
    }
}

/// Items that were read from a longer list have its next item in front of what is left.
pub proof fn list_next<T: Image>(items: Seq<T>, all: Seq<T>, rest: Seq<u8>, tail: Seq<u8>) -> (after: Seq<u8>)
    requires
        items.len() < all.len(),
        forall|i: int| 0 <= i < items.len() ==> (#[trigger] items[i]).fits(),
        forall|i: int| 0 <= i < all.len() ==> (#[trigger] all[i]).fits(),
        list_ahead(items, rest) == list_ahead(all, tail),
    ensures rest == all[items.len() as int].ahead(after),
    decreases items.len(),
{
    reveal(list_ahead);
    let others = all.drop_first();
    if items.len() == 0 {
        list_ahead(others, tail)
    } else {
        let left = items.drop_first();
        items[0].exact(&all[0], list_ahead(left, rest), list_ahead(others, tail));
        assert forall|i: int| 0 <= i < left.len() implies (#[trigger] left[i]).fits() by { assert(left[i] == items[i + 1]); }
        assert forall|i: int| 0 <= i < others.len() implies (#[trigger] others[i]).fits() by { assert(others[i] == all[i + 1]); }
        assert(others[left.len() as int] == all[items.len() as int]);
        list_next(left, others, rest, tail)
    }
}

impl<T: Image> Image for Vec<T> {
    open spec fn same(&self, other: &Self) -> bool {
        self@.len() == other@.len()
            && forall|i: int| 0 <= i < self@.len() ==> (#[trigger] self@[i]).same(&other@[i])
    }
    open spec fn fits(&self) -> bool {
        self@.len() <= u64::MAX && forall|i: int| 0 <= i < self@.len() ==> (#[trigger] self@[i]).fits()
    }
    open spec fn ahead(&self, rest: Seq<u8>) -> Seq<u8> {
        (self@.len() as u64).ahead(list_ahead(self@, rest))
    }
    proof fn exact(&self, other: &Self, rest: Seq<u8>, tail: Seq<u8>) {
        (self@.len() as u64).exact(&(other@.len() as u64), list_ahead(self@, rest), list_ahead(other@, tail));
        list_exact(self@, other@, rest, tail);
    }
}

}

/// A value that has canonical bytes.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub trait Committed: Image {
    #[cfg_attr(verus_keep_ghost, verus_spec(ensures
        self.fits(),
        forall|rest: Seq<u8>| #[trigger] (final(out)@ + rest) == old(out)@ + self.ahead(rest),
    ))]
    fn commit(&self, out: &mut Framing);
}

/// A record that is written and read back. `#[derive(CanonicalCodec)]` implements both directions.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub trait CanonicalCodec: Committed + Sized {
    /// The value in front of `bytes`, and the bytes after it.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out matches Ok(read) ==> read.0.fits() && bytes@ == read.0.ahead(read.1@),
        out is Err ==> forall|value: Self, rest: Seq<u8>| value.fits() ==> #[trigger] value.ahead(rest) != bytes@,
    ))]
    fn restore(bytes: &[u8]) -> Result<(Self, &[u8]), ImageError>;
}

/// All bytes of `value`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    value.fits(),
    out@ == image_spec(value),
    forall|rest: Seq<u8>| #[trigger] value.ahead(rest) == out@ + rest,
))]
pub fn image<T: Committed>(value: &T) -> Vec<u8> {
    let mut out = Framing::new(&[]);
    #[cfg(verus_keep_ghost)]
    proof! { assert(out@ =~= Seq::<u8>::empty()); }
    value.commit(&mut out);
    #[cfg(verus_keep_ghost)]
    proof! {
        let none = Seq::<u8>::empty();
        assert forall|rest: Seq<u8>| #[trigger] value.ahead(rest) == out@ + rest by {
            assert(out@ + rest == none + value.ahead(rest));
            assert(none + value.ahead(rest) =~= value.ahead(rest));
        }
        assert(value.ahead(none) == out@ + none);
        assert(out@ + none =~= out@);
    }
    out.into_bytes()
}

/// The one value whose bytes are exactly `bytes`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Ok(value) ==> value.fits() && bytes@ == image_spec(&value),
    out is Err ==> forall|value: T| value.fits() ==> #[trigger] image_spec(&value) != bytes@,
))]
pub fn read_image<T: CanonicalCodec>(bytes: &[u8]) -> Result<T, ImageError> {
    let (value, rest) = match T::restore(bytes) {
        Ok(read) => read,
        Err(error) => {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|other: T| other.fits() implies #[trigger] image_spec(&other) != bytes@ by {
                    assert(other.ahead(Seq::empty()) != bytes@);
                }
            }
            return Err(error);
        }
    };
    if !rest.is_empty() {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|other: T| other.fits() implies #[trigger] image_spec(&other) != bytes@ by {
                if image_spec(&other) == bytes@ {
                    other.exact(&value, Seq::empty(), rest@);
                    assert(rest@.len() == 0);
                }
            }
        }
        return Err(ImageError::Trailing);
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(rest@ =~= Seq::<u8>::empty()); }
    Ok(value)
}

/// Appends a tag and the bytes of `value`. The derive calls it.
#[cfg_attr(verus_keep_ghost, verus_spec(ensures
    value.fits(),
    forall|rest: Seq<u8>| #[trigger] (final(out)@ + rest) == old(out)@ + tagged(tag, value.ahead(rest)),
))]
pub fn tag_commit<T: Committed>(out: &mut Framing, tag: u8, value: &T) {
    out.tag(tag);
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost named = out@; }
    #[cfg(verus_keep_ghost)]
    proof! { appended(old(out)@, seq![tag], named); }
    value.commit(out);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert forall|rest: Seq<u8>| #[trigger] (out@ + rest) == old(out)@ + tagged(tag, value.ahead(rest)) by {
            assert(out@ + rest == named + value.ahead(rest));
        }
    }
}

/// The first byte and what follows it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Some(read) ==> bytes@ == tagged(read.0, read.1@),
    out is None ==> bytes@.len() == 0,
))]
pub fn split_tag(bytes: &[u8]) -> Option<(u8, &[u8])> {
    if bytes.is_empty() {
        return None;
    }
    let (head, rest) = bytes.split_at(1);
    #[cfg(verus_keep_ghost)]
    proof! { assert(bytes@ =~= tagged(head@[0], rest@)); }
    Some((head[0], rest))
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Committed for () {
    fn commit(&self, _out: &mut Framing) {}
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl CanonicalCodec for () {
    fn restore(bytes: &[u8]) -> Result<(Self, &[u8]), ImageError> { Ok(((), bytes)) }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Committed for bool {
    fn commit(&self, out: &mut Framing) {
        out.tag(codec_step::truth_tag(*self));
        #[cfg(verus_keep_ghost)]
        proof! { appended(old(out)@, seq![if *self { 1u8 } else { 0u8 }], out@); }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl CanonicalCodec for bool {
    fn restore(bytes: &[u8]) -> Result<(Self, &[u8]), ImageError> {
        let read = split_tag(bytes);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|value: bool, rest: Seq<u8>| value.fits() && (match read {
                Some(read) => read.0 > 1,
                None => true,
            }) implies #[trigger] value.ahead(rest) != bytes@ by {
                let tag = if value { 1u8 } else { 0u8 };
                tagged_first(tag, rest);
                if value.ahead(rest) == bytes@ {
                    tagged_same(tag, read->Some_0.0, rest, read->Some_0.1@);
                }
            }
        }
        match read {
            Some((0, rest)) => Ok((false, rest)),
            Some((1, rest)) => Ok((true, rest)),
            Some((tag, _)) => Err(ImageError::Tag(tag)),
            None => Err(ImageError::Truncated),
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Committed for u16 {
    fn commit(&self, out: &mut Framing) {
        let n = *self;
        let encoded = [codec_step::first_byte(n), codec_step::last_byte(n)];
        #[cfg(verus_keep_ghost)]
        proof! { assert(encoded@ =~= quarter(n)); }
        out.fixed(&encoded);
        #[cfg(verus_keep_ghost)]
        proof! { appended(old(out)@, quarter(n), out@); }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl CanonicalCodec for u16 {
    fn restore(bytes: &[u8]) -> Result<(Self, &[u8]), ImageError> {
        if !codec_step::holds(bytes.len(), 2) {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|value: u16, rest: Seq<u8>| value.fits() implies #[trigger] value.ahead(rest) != bytes@ by {
                    assert(quarter(value).len() == 2);
                    assert(value.ahead(rest).len() >= 2);
                }
            }
            return Err(ImageError::Truncated);
        }
        let (head, rest) = bytes.split_at(2);
        let (a, b) = (head[0], head[1]);
        let n = codec_step::quarter_of(a, b);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert((n >> 8u16) as u8 == a && n as u8 == b) by (bit_vector)
                requires n == ((a as u16) << 8u16) | b as u16;
            assert(bytes@ =~= quarter(n) + rest@);
        }
        Ok((n, rest))
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Committed for u32 {
    fn commit(&self, out: &mut Framing) {
        out.half(*self);
        #[cfg(verus_keep_ghost)]
        proof! { appended(old(out)@, half(*self), out@); }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl CanonicalCodec for u32 {
    fn restore(bytes: &[u8]) -> Result<(Self, &[u8]), ImageError> {
        if !codec_step::holds(bytes.len(), 4) {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|value: u32, rest: Seq<u8>| value.fits() implies #[trigger] value.ahead(rest) != bytes@ by {
                    assert(half(value).len() == 4);
                    assert(value.ahead(rest).len() >= 4);
                }
            }
            return Err(ImageError::Truncated);
        }
        let (head, rest) = bytes.split_at(4);
        let n = (head[0] as u32) << 24 | (head[1] as u32) << 16 | (head[2] as u32) << 8 | head[3] as u32;
        #[cfg(verus_keep_ghost)]
        proof! {
            big_endian::bytes_value32(head@);
            assert(head@.take(4) =~= head@);
            assert(bytes@ =~= half(n) + rest@);
        }
        Ok((n, rest))
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Committed for u64 {
    fn commit(&self, out: &mut Framing) {
        out.word(*self);
        #[cfg(verus_keep_ghost)]
        proof! { appended(old(out)@, word(*self), out@); }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl CanonicalCodec for u64 {
    fn restore(bytes: &[u8]) -> Result<(Self, &[u8]), ImageError> {
        match big_endian::split(bytes) {
            Some(read) => Ok(read),
            None => {
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert forall|value: u64, rest: Seq<u8>| value.fits() implies
                        #[trigger] value.ahead(rest) != bytes@ by {
                        assert(word(value).len() == 8);
                        assert(value.ahead(rest).len() >= 8);
                    }
                }
                Err(ImageError::Truncated)
            }
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Committed for i64 {
    fn commit(&self, out: &mut Framing) { codec_step::unsigned(*self).commit(out) }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl CanonicalCodec for i64 {
    fn restore(bytes: &[u8]) -> Result<(Self, &[u8]), ImageError> {
        match u64::restore(bytes) {
            Ok((n, rest)) => {
                #[cfg(verus_keep_ghost)]
                proof! { assert((n as i64) as u64 == n) by (bit_vector); }
                Ok((codec_step::signed(n), rest))
            }
            Err(error) => {
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert forall|value: i64, rest: Seq<u8>| value.fits() implies
                        #[trigger] value.ahead(rest) != bytes@ by {
                        let held = value as u64;
                        assert(held.fits() && held.ahead(rest) != bytes@);
                    }
                }
                Err(error)
            }
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Committed for u128 {
    fn commit(&self, out: &mut Framing) {
        codec_step::high_word(*self).commit(out);
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost high = out@; }
        codec_step::low_word(*self).commit(out);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|rest: Seq<u8>| #[trigger] (out@ + rest) == old(out)@ + self.ahead(rest) by {
                assert(out@ + rest == high + (*self as u64).ahead(rest));
            }
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl CanonicalCodec for u128 {
    fn restore(bytes: &[u8]) -> Result<(Self, &[u8]), ImageError> {
        match Pair::<u64, u64>::restore(bytes) {
            Ok((Pair(high, low), rest)) => {
                let n = codec_step::joined(high, low);
                #[cfg(verus_keep_ghost)]
                proof! {
                    reveal(Pair::__ahead);
                    assert((n >> 64u128) as u64 == high && n as u64 == low) by (bit_vector)
                        requires n == ((high as u128) << 64u128) | low as u128;
                }
                Ok((n, rest))
            }
            Err(error) => {
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert forall|value: u128, rest: Seq<u8>| value.fits() implies
                        #[trigger] value.ahead(rest) != bytes@ by {
                        reveal(Pair::__fits);
                        reveal(Pair::__ahead);
                        let held = Pair((value >> 64u128) as u64, value as u64);
                        assert(held.fits() && held.ahead(rest) != bytes@);
                    }
                }
                Err(error)
            }
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<const N: usize> Committed for [u8; N] {
    fn commit(&self, out: &mut Framing) {
        out.fixed(self);
        #[cfg(verus_keep_ghost)]
        proof! { appended(old(out)@, self@, out@); }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<const N: usize> CanonicalCodec for [u8; N] {
    fn restore(bytes: &[u8]) -> Result<(Self, &[u8]), ImageError> {
        if codec_step::holds(bytes.len(), N) {
            let (head, rest) = bytes.split_at(N);
            if let Some(held) = record_field::fixed::<N>(head) {
                #[cfg(verus_keep_ghost)]
                proof! { assert(bytes@ =~= held@ + rest@); }
                return Ok((held, rest));
            }
        }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(bytes@.len() < N);
            assert forall|value: [u8; N], rest: Seq<u8>| value.fits() implies #[trigger] value.ahead(rest) != bytes@ by {
                assert(value@.len() == N);
                assert(value.ahead(rest).len() >= N);
            }
        }
        Err(ImageError::Truncated)
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<T: Committed> Committed for &T {
    fn commit(&self, out: &mut Framing) { (**self).commit(out) }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<T: Committed> Committed for Vec<T> {
    fn commit(&self, out: &mut Framing) {
        (self.len() as u64).commit(out);
        let mut at = 0usize;
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(self@.take(0) =~= Seq::<T>::empty());
            assert forall|rest: Seq<u8>| #[trigger] (out@ + rest)
                == old(out)@ + (self@.len() as u64).ahead(list_ahead(self@.take(0), rest)) by {
                assert(list_ahead(self@.take(0), rest) == rest) by { reveal(list_ahead); }
            }
        }
        #[cfg_attr(verus_keep_ghost, verus_spec(invariant
            at <= self@.len(),
            forall|i: int| 0 <= i < at ==> (#[trigger] self@[i]).fits(),
            forall|rest: Seq<u8>| #[trigger] (out@ + rest)
                == old(out)@ + (self@.len() as u64).ahead(list_ahead(self@.take(at as int), rest)),
            decreases self@.len() - at,
        ))]
        while at < self.len() {
            #[cfg(verus_keep_ghost)]
            proof_decl! { let ghost before = out@; }
            self[at].commit(out);
            #[cfg(verus_keep_ghost)]
            proof! {
                let item = self@[at as int];
                assert(self@.take(at + 1) =~= self@.take(at as int).push(item));
                assert forall|rest: Seq<u8>| #[trigger] (out@ + rest)
                    == old(out)@ + (self@.len() as u64).ahead(list_ahead(self@.take(at + 1), rest)) by {
                    assert(out@ + rest == before + item.ahead(rest));
                    list_push(self@.take(at as int), item, rest);
                }
            }
            at += 1;
        }
        #[cfg(verus_keep_ghost)]
        proof! { assert(self@.take(at as int) =~= self@); }
    }
}

// The number of items is not trusted: nothing is reserved for it, and a missing item ends the read.
#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<T: CanonicalCodec> CanonicalCodec for Vec<T> {
    fn restore(bytes: &[u8]) -> Result<(Self, &[u8]), ImageError> {
        let (count, body) = match u64::restore(bytes) {
            Ok(read) => read,
            Err(error) => {
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert forall|value: Vec<T>, tail: Seq<u8>| value.fits() implies
                        #[trigger] value.ahead(tail) != bytes@ by {
                        let len = value@.len() as u64;
                        assert(len.fits() && len.ahead(list_ahead(value@, tail)) != bytes@);
                    }
                }
                return Err(error);
            }
        };
        let mut items: Vec<T> = Vec::new();
        let mut rest = body;
        let mut at = 0u64;
        #[cfg(verus_keep_ghost)]
        proof! { assert(list_ahead(items@, rest@) == body@) by { reveal(list_ahead); } }
        #[cfg_attr(verus_keep_ghost, verus_spec(invariant
            at <= count,
            items@.len() == at,
            bytes@ == count.ahead(body@),
            forall|i: int| 0 <= i < items@.len() ==> (#[trigger] items@[i]).fits(),
            list_ahead(items@, rest@) == body@,
            decreases count - at,
        ))]
        while at < count {
            match T::restore(rest) {
                Ok((item, after)) => {
                    #[cfg(verus_keep_ghost)]
                    proof! { list_push(items@, item, after@); }
                    items.push(item);
                    rest = after;
                    at += 1;
                }
                Err(error) => {
                    #[cfg(verus_keep_ghost)]
                    proof! {
                        assert forall|value: Vec<T>, tail: Seq<u8>| value.fits() implies
                            #[trigger] value.ahead(tail) != bytes@ by {
                            if value.ahead(tail) == bytes@ {
                                (value@.len() as u64).exact(&count, list_ahead(value@, tail), body@);
                                let after = list_next(items@, value@, rest@, tail);
                                assert(value@[items@.len() as int].ahead(after) != rest@);
                            }
                        }
                    }
                    return Err(error);
                }
            }
        }
        Ok((items, rest))
    }
}

/// Two fields, or two halves of the fields. The derive packs a record of any width into a balanced tree of these.
pub struct Pair<A, B>(pub A, pub B);

#[cfg(verus_keep_ghost)]
verus! {

impl<A: Image, B: Image> Pair<A, B> {
    #[verifier::opaque]
    pub open spec fn __same(&self, other: &Self) -> bool { self.0.same(&other.0) && self.1.same(&other.1) }

    #[verifier::opaque]
    pub open spec fn __fits(&self) -> bool { self.0.fits() && self.1.fits() }

    #[verifier::opaque]
    pub open spec fn __ahead(&self, rest: Seq<u8>) -> Seq<u8> { self.0.ahead(self.1.ahead(rest)) }
}

impl<A: Image, B: Image> Image for Pair<A, B> {
    open spec fn same(&self, other: &Self) -> bool { self.__same(other) }
    open spec fn fits(&self) -> bool { self.__fits() }
    open spec fn ahead(&self, rest: Seq<u8>) -> Seq<u8> { self.__ahead(rest) }
    proof fn exact(&self, other: &Self, rest: Seq<u8>, tail: Seq<u8>) {
        reveal(Pair::__same);
        reveal(Pair::__fits);
        reveal(Pair::__ahead);
        self.0.exact(&other.0, self.1.ahead(rest), other.1.ahead(tail));
        self.1.exact(&other.1, rest, tail);
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<A: Committed, B: Committed> Committed for Pair<A, B> {
    fn commit(&self, out: &mut Framing) {
        let Pair(first, second) = self;
        first.commit(out);
        #[cfg(verus_keep_ghost)]
        proof_decl! { let ghost middle = out@; }
        second.commit(out);
        #[cfg(verus_keep_ghost)]
        proof! {
            reveal(Pair::__fits);
            assert forall|rest: Seq<u8>| #[trigger] (out@ + rest) == old(out)@ + self.ahead(rest) by {
                reveal(Pair::__ahead);
                assert(out@ + rest == middle + second.ahead(rest));
            }
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<A: CanonicalCodec, B: CanonicalCodec> CanonicalCodec for Pair<A, B> {
    fn restore(bytes: &[u8]) -> Result<(Self, &[u8]), ImageError> {
        let (first, middle) = match A::restore(bytes) {
            Ok(read) => read,
            Err(error) => {
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert forall|value: Pair<A, B>, rest: Seq<u8>| value.fits() implies
                        #[trigger] value.ahead(rest) != bytes@ by {
                        reveal(Pair::__fits);
                        reveal(Pair::__ahead);
                        assert(value.0.ahead(value.1.ahead(rest)) != bytes@);
                    }
                }
                return Err(error);
            }
        };
        let (second, rest) = match B::restore(middle) {
            Ok(read) => read,
            Err(error) => {
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert forall|value: Pair<A, B>, rest: Seq<u8>| value.fits() implies
                        #[trigger] value.ahead(rest) != bytes@ by {
                        reveal(Pair::__fits);
                        reveal(Pair::__ahead);
                        if value.ahead(rest) == bytes@ {
                            value.0.exact(&first, value.1.ahead(rest), middle@);
                            assert(value.1.ahead(rest) != middle@);
                        }
                    }
                }
                return Err(error);
            }
        };
        let value = Pair(first, second);
        #[cfg(verus_keep_ghost)]
        proof! {
            reveal(Pair::__fits);
            reveal(Pair::__ahead);
            assert(value.ahead(rest@) == first.ahead(second.ahead(rest@)));
        }
        Ok((value, rest))
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::{CanonicalCodec, ImageError, image, read_image};

    #[derive(Clone, Debug, PartialEq, CanonicalCodec)]
    enum Act {
        #[codec(tag = 4)]
        Idle,
        #[codec(tag = 9)]
        Moved { at: i64, by: u128, past: Vec<u16> },
        #[codec(tag = 0)]
        Counted(u32, bool, [u8; 3]),
    }

    #[derive(Clone, Debug, PartialEq, CanonicalCodec)]
    enum Phase { Open, Closed }

    #[derive(Clone, Debug, PartialEq, CanonicalCodec)]
    #[codec(tag = 3)]
    struct Versioned { first: u64, phase: Phase, acts: Vec<Act>, last: u64 }

    /// The value reads back, and no shorter or longer bytes are read.
    fn round_trips<T: CanonicalCodec + std::fmt::Debug + PartialEq>(value: &T) -> Vec<u8> {
        let mut bytes = image(value);
        assert_eq!(read_image::<T>(&bytes).as_ref(), Ok(value));
        for end in 0..bytes.len() {
            assert_eq!(read_image::<T>(&bytes[..end]), Err(ImageError::Truncated), "{value:?} at {end}");
        }
        bytes.push(0);
        assert_eq!(read_image::<T>(&bytes), Err(ImageError::Trailing));
        bytes.pop();
        bytes
    }

    #[test]
    fn numbers_have_a_fixed_width_with_the_most_significant_byte_first() {
        assert_eq!(round_trips(&0x0102_u16), 0x0102_u16.to_be_bytes());
        assert_eq!(round_trips(&0x0102_0304_u32), 0x0102_0304_u32.to_be_bytes());
        assert_eq!(round_trips(&u64::MAX), [0xff; 8]);
        for value in [0, -1, i64::MIN, i64::MAX] {
            assert_eq!(round_trips(&value), value.to_be_bytes());
        }
        for value in [0, 1 << 64, u128::MAX - 1] {
            assert_eq!(round_trips(&value), value.to_be_bytes());
        }
    }

    #[test]
    fn each_variant_has_its_declared_tag_and_every_other_tag_is_refused() {
        let acts = [Act::Idle, Act::Moved { at: -3, by: 7, past: vec![1, 2] }, Act::Counted(7, true, [9; 3])];
        for (act, tag) in acts.iter().zip([4, 9, 0]) {
            assert_eq!(round_trips(act).first(), Some(&tag));
        }
        for tag in (0..=u8::MAX).filter(|tag| ![4, 9, 0].contains(tag)) {
            assert_eq!(read_image::<Act>(&[&[tag][..], &[0; 64]].concat()), Err(ImageError::Tag(tag)));
        }
        assert_eq!((image(&Phase::Open), image(&Phase::Closed)), (vec![0], vec![1]));
        assert_eq!(read_image::<Phase>(&[2]), Err(ImageError::Tag(2)));
        assert_eq!(read_image::<bool>(&[2]), Err(ImageError::Tag(2)));
    }

    #[test]
    fn the_tag_of_a_struct_is_its_version() {
        let value = Versioned { first: 1, phase: Phase::Closed, acts: vec![Act::Idle, Act::Idle], last: 2 };
        let mut bytes = round_trips(&value);
        assert_eq!(bytes, [&[3][..], &1_u64.to_be_bytes(), &[1], &2_u64.to_be_bytes(), &[4, 4], &2_u64.to_be_bytes()].concat());
        bytes[0] = 2;
        assert_eq!(read_image::<Versioned>(&bytes), Err(ImageError::Tag(2)));
    }

    #[test]
    fn the_number_of_items_is_not_trusted() {
        assert_eq!(read_image::<Vec<bool>>(&[&u64::MAX.to_be_bytes()[..], &[1]].concat()), Err(ImageError::Truncated));
        assert_eq!(round_trips(&Vec::<u16>::new()), [0; 8]);
    }
}
