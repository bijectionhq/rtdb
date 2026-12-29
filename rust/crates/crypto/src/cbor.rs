//! The CBOR items that signed statements and certified images are made of, and the one form that each of them has.
//!
//! What a statement holds, and in which order, is its owner's: an owner reads one item after the other, so nothing here
//! calls itself and no depth is claimed. The items are whole numbers with a sign or without, byte strings, texts, lists and
//! maps of a stated length, tags, truth values and null. No statement has a list without a length, a float or another
//! simple value, so none is read.
//!
//! A [`Reader`] answers `None` for whatever it refuses, stays where it was, and the caller drops the whole value. It takes
//! an item only in the form that a [`Writer`] gives it, with every number in its fewest bytes. So bytes that a decoder
//! accepts are the bytes that its value is written as, and a signature over them is a signature over the value. No list or
//! map claims more than the bytes that are left can hold, so a loop over a claimed length ends within the input. The keys of
//! a map are items like others: the statement that has one names each key in its order, so no key comes twice.
//!
//! `verification/verus/cbor_items` mounts this file. That a text is read as its bytes is `std::str::from_utf8`'s.

#![allow(unexpected_cfgs)]

use {rtdb_value::big_endian, rtdb_storage_encoding::byte_reader::Reader as Input};
#[cfg(verus_keep_ghost)]
use {
    rtdb_storage_encoding::byte_reader::{begins16_be, begins32_be, begins64_be, bytes16_be, number16_be},
    vstd::{prelude::*, string::StringSliceAdditionalSpecFns},
};

/// What an item with a number in its head is.
#[derive(Clone, Copy)]
pub enum Kind {
    Unsigned,
    /// The number `n` stands for `-1 - n`.
    Negative,
    /// The number of bytes that follow.
    Bytes,
    /// The number of bytes of UTF-8 that follow.
    Text,
    /// The number of items that follow.
    List,
    /// The number of entries that follow, each a key and its value.
    Map,
    /// The meaning of the one item that follows.
    Tag,
}

#[cfg(verus_keep_ghost)]
verus! {

impl Kind {
    /// The upper three bits of the first byte.
    pub open spec fn bits(self) -> u8 {
        match self {
            Kind::Unsigned => 0x00, Kind::Negative => 0x20, Kind::Bytes => 0x40, Kind::Text => 0x60,
            Kind::List => 0x80, Kind::Map => 0xa0, Kind::Tag => 0xc0,
        }
    }
}

/// The head of an item: its kind, and its number in the fewest bytes.
pub open spec fn head(kind: Kind, n: u64) -> Seq<u8> {
    if n < 24 { seq![(kind.bits() + n) as u8] }
    else if n <= 0xff { seq![(kind.bits() + 24) as u8, n as u8] }
    else if n <= 0xffff { seq![(kind.bits() + 25) as u8] + bytes16_be(n as u16) }
    else if n <= 0xffff_ffff { seq![(kind.bits() + 26) as u8] + big_endian::bytes32(n as u32) }
    else { seq![(kind.bits() + 27) as u8] + big_endian::bytes(n) }
}

/// An input that begins with this head.
pub open spec fn begun(kind: Kind, n: u64, tail: Seq<u8>) -> Seq<u8> { head(kind, n) + tail }

/// A byte string or a text behind its length.
pub open spec fn part(kind: Kind, bytes: Seq<u8>) -> Seq<u8> { head(kind, bytes.len() as u64) + bytes }

/// An input that begins with this part.
pub open spec fn carried(kind: Kind, bytes: Seq<u8>, tail: Seq<u8>) -> Seq<u8> {
    begun(kind, bytes.len() as u64, bytes + tail)
}

/// A number that may be negative.
pub open spec fn whole(n: i64) -> Seq<u8> {
    if n >= 0 { head(Kind::Unsigned, n as u64) } else { head(Kind::Negative, (-1 - n) as u64) }
}

/// An input that begins with this number.
pub open spec fn begun_whole(n: i64, tail: Seq<u8>) -> Seq<u8> { whole(n) + tail }

pub open spec fn truth(value: bool) -> Seq<u8> { seq![if value { 0xf5u8 } else { 0xf4u8 }] }

pub open spec fn null() -> Seq<u8> { seq![0xf6u8] }

/// What the first bytes of an input tell where the head of `kind` with `n` is in front.
pub open spec fn shown(kind: Kind, n: u64, input: Seq<u8>) -> bool {
    let low = input[0] - kind.bits();
    let behind = input.skip(1);
    input.len() > 0 && 0 <= low <= 27
        && (low < 24 ==> n == low)
        && (low == 24 ==> behind.len() >= 1 && n == behind[0] && n >= 24)
        && (low == 25 ==> behind.len() >= 2 && n == number16_be(behind) && n > 0xff)
        && (low == 26 ==> behind.len() >= 4 && n == big_endian::value32(behind) && n > 0xffff)
        && (low == 27 ==> behind.len() >= 8 && n == big_endian::value(behind) && n > 0xffff_ffff)
}

pub proof fn a_head_shows_its_number(kind: Kind, n: u64, tail: Seq<u8>)
    ensures shown(kind, n, begun(kind, n, tail)),
{
    let input = begun(kind, n, tail);
    let behind = input.skip(1);
    if n < 24 {
        assert(input[0] == (kind.bits() + n) as u8);
    } else if n <= 0xff {
        assert(input[0] == (kind.bits() + 24) as u8);
        assert(behind =~= seq![n as u8] + tail);
    } else if n <= 0xffff {
        begins16_be(n as u16, tail);
        assert(input[0] == (kind.bits() + 25) as u8);
        assert(behind =~= bytes16_be(n as u16) + tail);
    } else if n <= 0xffff_ffff {
        begins32_be(n as u32, tail);
        assert(input[0] == (kind.bits() + 26) as u8);
        assert(behind =~= big_endian::bytes32(n as u32) + tail);
    } else {
        begins64_be(n, tail);
        assert(input[0] == (kind.bits() + 27) as u8);
        assert(behind =~= big_endian::bytes(n) + tail);
    }
}

/// One input begins with one head of a kind.
pub proof fn one_head(kind: Kind, n: u64, tail: Seq<u8>, other: u64, behind: Seq<u8>)
    requires begun(kind, n, tail) == begun(kind, other, behind),
    ensures n == other, tail == behind,
{
    a_head_shows_its_number(kind, n, tail);
    a_head_shows_its_number(kind, other, behind);
    big_endian::heads(head(kind, n), head(kind, other), tail, behind);
}

/// And with one part.
pub proof fn one_part(kind: Kind, bytes: Seq<u8>, tail: Seq<u8>, other: Seq<u8>, behind: Seq<u8>)
    requires
        carried(kind, bytes, tail) == carried(kind, other, behind),
        bytes.len() <= u64::MAX, other.len() <= u64::MAX,
    ensures bytes == other, tail == behind,
{
    one_head(kind, bytes.len() as u64, bytes + tail, other.len() as u64, other + behind);
    big_endian::heads(bytes, other, tail, behind);
}

/// And with one number, whatever its sign.
pub proof fn one_whole(n: i64, tail: Seq<u8>, other: i64, behind: Seq<u8>)
    requires begun_whole(n, tail) == begun_whole(other, behind),
    ensures n == other, tail == behind,
{
    let (kind, a) = if n >= 0 { (Kind::Unsigned, n as u64) } else { (Kind::Negative, (-1 - n) as u64) };
    let (kind2, b) = if other >= 0 { (Kind::Unsigned, other as u64) } else { (Kind::Negative, (-1 - other) as u64) };
    assert(begun_whole(n, tail) == begun(kind, a, tail));
    assert(begun_whole(other, behind) == begun(kind2, b, behind));
    a_head_shows_its_number(kind, a, tail);
    a_head_shows_its_number(kind2, b, behind);
    assert(kind == kind2);
    one_head(kind, a, tail, b, behind);
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Kind {
    #[inline]
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.bits(), out <= 0xc0))]
    fn base(self) -> u8 {
        match self {
            Kind::Unsigned => 0x00,
            Kind::Negative => 0x20,
            Kind::Bytes => 0x40,
            Kind::Text => 0x60,
            Kind::List => 0x80,
            Kind::Map => 0xa0,
            Kind::Tag => 0xc0,
        }
    }
}

/// Reads items from the front of `'b`. Byte strings and texts are borrowed from it.
pub struct Reader<'b>(Input<'b>);

#[cfg(verus_keep_ghost)]
verus! {

impl Reader<'_> {
    /// The bytes that are left.
    pub closed spec fn rest(self) -> Seq<u8> { self.0.rest() }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<'b> Reader<'b> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.rest() == bytes@))]
    pub fn new(bytes: &'b [u8]) -> Self { Self(Input::new(bytes)) }

    /// Whether every byte was read.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self.rest().len() == 0)))]
    pub fn finished(&self) -> bool { self.0.left().is_empty() }

    /// The number in the head of `kind` that is next, if it is `most` at most.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out matches Some(n) ==> n <= most && old(self).rest() == begun(kind, n, final(self).rest()),
        out is None ==> final(self).rest() == old(self).rest()
            && (forall|n: u64, tail: Seq<u8>| n <= most ==> old(self).rest() != #[trigger] begun(kind, n, tail)),
    ))]
    fn head(&mut self, kind: Kind, most: u64) -> Option<u64> {
        let mut ahead = self.0;
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|n: u64, tail: Seq<u8>| old(self).rest() == #[trigger] begun(kind, n, tail)
                implies shown(kind, n, old(self).rest()) by { a_head_shows_its_number(kind, n, tail); }
        }
        let first = match ahead.u8() {
            Ok(first) => first,
            Err(_) => return None,
        };
        #[cfg(verus_keep_ghost)]
        proof! { assert(old(self).rest().skip(1) =~= ahead.rest()); }
        let base = kind.base();
        if first < base || first - base > 27 { return None; }
        let low = first - base;
        let number = if low < 24 {
            low as u64
        } else if low == 24 {
            match ahead.u8() {
                Ok(n) => {
                    if n < 24 { return None; }
                    n as u64
                }
                Err(_) => return None,
            }
        } else if low == 25 {
            match ahead.u16_be() {
                Ok(n) => {
                    #[cfg(verus_keep_ghost)]
                    proof! { begins16_be(n, ahead.rest()); }
                    if n <= 0xff { return None; }
                    n as u64
                }
                Err(_) => return None,
            }
        } else if low == 26 {
            match ahead.u32_be() {
                Ok(n) => {
                    #[cfg(verus_keep_ghost)]
                    proof! { begins32_be(n, ahead.rest()); }
                    if n <= 0xffff { return None; }
                    n as u64
                }
                Err(_) => return None,
            }
        } else {
            match ahead.u64_be() {
                Ok(n) => {
                    #[cfg(verus_keep_ghost)]
                    proof! { begins64_be(n, ahead.rest()); }
                    if n <= 0xffff_ffff { return None; }
                    n
                }
                Err(_) => return None,
            }
        };
        #[cfg(verus_keep_ghost)]
        proof! { assert(old(self).rest() =~= begun(kind, number, ahead.rest())); }
        if number > most {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|n: u64, tail: Seq<u8>| n <= most implies old(self).rest() != #[trigger] begun(kind, n, tail) by {
                    if old(self).rest() == begun(kind, n, tail) { one_head(kind, number, ahead.rest(), n, tail); }
                }
            }
            return None;
        }
        self.0 = ahead;
        Some(number)
    }

    /// The part of `kind` that is next.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out matches Some(bytes) ==> old(self).rest() == carried(kind, bytes@, final(self).rest()),
        out is None ==> final(self).rest() == old(self).rest()
            && (forall|bytes: Seq<u8>, tail: Seq<u8>| bytes.len() <= u64::MAX
                ==> old(self).rest() != #[trigger] carried(kind, bytes, tail)),
    ))]
    fn part(&mut self, kind: Kind) -> Option<&'b [u8]> {
        let mut ahead = Self(self.0);
        let length = ahead.head(kind, u64::MAX)?;
        if length > ahead.0.left().len() as u64 {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|bytes: Seq<u8>, tail: Seq<u8>| bytes.len() <= u64::MAX
                    implies old(self).rest() != #[trigger] carried(kind, bytes, tail) by {
                    if old(self).rest() == carried(kind, bytes, tail) {
                        one_head(kind, length, ahead.rest(), bytes.len() as u64, bytes + tail);
                    }
                }
            }
            return None;
        }
        match ahead.0.take(length as usize) {
            Ok(bytes) => {
                *self = ahead;
                Some(bytes)
            }
            Err(_) => None,
        }
    }

    /// The whole number that is next, if it lies between `-1 - most` and `most`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires most <= i64::MAX,
        ensures
            out matches Some(n) ==> -1 - most <= n <= most && old(self).rest() == begun_whole(n, final(self).rest()),
            out is None ==> final(self).rest() == old(self).rest()
                && (forall|n: i64, tail: Seq<u8>| -1 - most <= n <= most ==> old(self).rest() != #[trigger] begun_whole(n, tail)),
    ))]
    fn whole(&mut self, most: u64) -> Option<i64> {
        if let Some(n) = self.head(Kind::Unsigned, most) { return Some(n as i64); }
        if let Some(n) = self.head(Kind::Negative, most) { return Some(-1 - n as i64); }
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|n: i64, tail: Seq<u8>| -1 - most <= n <= most
                implies old(self).rest() != #[trigger] begun_whole(n, tail) by {
                if n >= 0 {
                    assert(begun_whole(n, tail) == begun(Kind::Unsigned, n as u64, tail));
                } else {
                    assert(begun_whole(n, tail) == begun(Kind::Negative, (-1 - n) as u64, tail));
                }
            }
        }
        None
    }

    /// The number of items of the list that begins here. Each takes a byte at least.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out matches Some(items) ==> items <= final(self).rest().len()
            && old(self).rest() == begun(Kind::List, items, final(self).rest()),
        out is None ==> final(self).rest() == old(self).rest()
            && (forall|items: u64, tail: Seq<u8>| items <= tail.len()
                ==> old(self).rest() != #[trigger] begun(Kind::List, items, tail)),
    ))]
    pub fn array(&mut self) -> Option<u64> {
        let mut ahead = Self(self.0);
        let items = ahead.head(Kind::List, u64::MAX)?;
        if items > ahead.0.left().len() as u64 {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|n: u64, tail: Seq<u8>| n <= tail.len()
                    implies old(self).rest() != #[trigger] begun(Kind::List, n, tail) by {
                    if old(self).rest() == begun(Kind::List, n, tail) { one_head(Kind::List, items, ahead.rest(), n, tail); }
                }
            }
            return None;
        }
        *self = ahead;
        Some(items)
    }

    /// The number of entries of the map that begins here. Each takes two bytes at least.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out matches Some(entries) ==> 2 * entries <= final(self).rest().len()
            && old(self).rest() == begun(Kind::Map, entries, final(self).rest()),
        out is None ==> final(self).rest() == old(self).rest()
            && (forall|entries: u64, tail: Seq<u8>| 2 * entries <= tail.len()
                ==> old(self).rest() != #[trigger] begun(Kind::Map, entries, tail)),
    ))]
    pub fn map(&mut self) -> Option<u64> {
        let mut ahead = Self(self.0);
        let entries = ahead.head(Kind::Map, u64::MAX)?;
        if entries > ahead.0.left().len() as u64 / 2 {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|n: u64, tail: Seq<u8>| 2 * n <= tail.len()
                    implies old(self).rest() != #[trigger] begun(Kind::Map, n, tail) by {
                    if old(self).rest() == begun(Kind::Map, n, tail) { one_head(Kind::Map, entries, ahead.rest(), n, tail); }
                }
            }
            return None;
        }
        *self = ahead;
        Some(entries)
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out matches Some(n) ==> old(self).rest() == begun(Kind::Tag, n as u64, final(self).rest()),
        out is None ==> final(self).rest() == old(self).rest()
            && (forall|n: u64, tail: Seq<u8>| old(self).rest() != #[trigger] begun(Kind::Tag, n as u64, tail)),
    ))]
    pub fn tag(&mut self) -> Option<u64> { self.head(Kind::Tag, u64::MAX) }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out matches Some(n) ==> old(self).rest() == begun(Kind::Unsigned, n as u64, final(self).rest()),
        out is None ==> final(self).rest() == old(self).rest()
            && (forall|n: u8, tail: Seq<u8>| old(self).rest() != #[trigger] begun(Kind::Unsigned, n as u64, tail)),
    ))]
    pub fn u8(&mut self) -> Option<u8> { Some(self.head(Kind::Unsigned, u8::MAX as u64)? as u8) }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out matches Some(n) ==> old(self).rest() == begun(Kind::Unsigned, n as u64, final(self).rest()),
        out is None ==> final(self).rest() == old(self).rest()
            && (forall|n: u16, tail: Seq<u8>| old(self).rest() != #[trigger] begun(Kind::Unsigned, n as u64, tail)),
    ))]
    pub fn u16(&mut self) -> Option<u16> { Some(self.head(Kind::Unsigned, u16::MAX as u64)? as u16) }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out matches Some(n) ==> old(self).rest() == begun(Kind::Unsigned, n as u64, final(self).rest()),
        out is None ==> final(self).rest() == old(self).rest()
            && (forall|n: u32, tail: Seq<u8>| old(self).rest() != #[trigger] begun(Kind::Unsigned, n as u64, tail)),
    ))]
    pub fn u32(&mut self) -> Option<u32> { Some(self.head(Kind::Unsigned, u32::MAX as u64)? as u32) }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out matches Some(n) ==> old(self).rest() == begun(Kind::Unsigned, n as u64, final(self).rest()),
        out is None ==> final(self).rest() == old(self).rest()
            && (forall|n: u64, tail: Seq<u8>| old(self).rest() != #[trigger] begun(Kind::Unsigned, n as u64, tail)),
    ))]
    pub fn u64(&mut self) -> Option<u64> { self.head(Kind::Unsigned, u64::MAX) }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out matches Some(n) ==> old(self).rest() == begun_whole(n as i64, final(self).rest()),
        out is None ==> final(self).rest() == old(self).rest()
            && (forall|n: i32, tail: Seq<u8>| old(self).rest() != #[trigger] begun_whole(n as i64, tail)),
    ))]
    pub fn i32(&mut self) -> Option<i32> { Some(self.whole(i32::MAX as u64)? as i32) }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out matches Some(n) ==> old(self).rest() == begun_whole(n as i64, final(self).rest()),
        out is None ==> final(self).rest() == old(self).rest()
            && (forall|n: i64, tail: Seq<u8>| old(self).rest() != #[trigger] begun_whole(n as i64, tail)),
    ))]
    pub fn i64(&mut self) -> Option<i64> { self.whole(i64::MAX as u64) }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out matches Some(value) ==> old(self).rest() == truth(value) + final(self).rest(),
        out is None ==> final(self).rest() == old(self).rest()
            && (old(self).rest().len() > 0 ==> old(self).rest()[0] != 0xf4 && old(self).rest()[0] != 0xf5),
    ))]
    pub fn bool(&mut self) -> Option<bool> {
        let mut ahead = self.0;
        let value = match ahead.u8() {
            Ok(byte) => {
                if byte != 0xf4 && byte != 0xf5 { return None; }
                byte == 0xf5
            }
            Err(_) => return None,
        };
        self.0 = ahead;
        Some(value)
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Some ==> old(self).rest() == null() + final(self).rest(),
        out is None ==> final(self).rest() == old(self).rest()
            && (old(self).rest().len() > 0 ==> old(self).rest()[0] != 0xf6),
    ))]
    pub fn null(&mut self) -> Option<()> {
        match self.absent() {
            Some(true) => Some(()),
            _ => None,
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out matches Some(bytes) ==> old(self).rest() == carried(Kind::Bytes, bytes@, final(self).rest()),
        out is None ==> final(self).rest() == old(self).rest()
            && (forall|bytes: Seq<u8>, tail: Seq<u8>| bytes.len() <= u64::MAX
                ==> old(self).rest() != #[trigger] carried(Kind::Bytes, bytes, tail)),
    ))]
    pub fn bytes(&mut self) -> Option<&'b [u8]> { self.part(Kind::Bytes) }

    /// Commit the text item only when its payload decodes.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires
            forall|bytes: &[u8]| #[trigger] call_requires(decode, (bytes,)),
            forall|bytes: &[u8], result: Option<&str>| #[trigger] call_ensures(decode, (bytes,), result) ==> {
                &&& result.is_some() == vstd::utf8::valid_utf8(bytes@)
                &&& result matches Some(text) ==> text.spec_bytes() == bytes@
            },
        ensures
            out matches Some(text) ==> old(self).rest() == carried(Kind::Text, text.spec_bytes(), final(self).rest()),
            out is None ==> final(self).rest() == old(self).rest()
                && (forall|bytes: Seq<u8>, tail: Seq<u8>| bytes.len() <= u64::MAX && vstd::utf8::valid_utf8(bytes)
                    ==> old(self).rest() != #[trigger] carried(Kind::Text, bytes, tail)),
    ))]
    fn read_text<F: FnOnce(&'b [u8]) -> Option<&'b str>>(&mut self, decode: F) -> Option<&'b str> {
        let mut ahead = Self(self.0);
        let payload = ahead.part(Kind::Text)?;
        let decoded = decode(payload);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(call_ensures(decode, (payload,), decoded));
            if decoded is None {
                assert(payload.len() == payload@.len());
                assert forall|bytes: Seq<u8>, tail: Seq<u8>| bytes.len() <= u64::MAX && vstd::utf8::valid_utf8(bytes)
                    implies old(self).rest() != #[trigger] carried(Kind::Text, bytes, tail) by {
                    if old(self).rest() == carried(Kind::Text, bytes, tail) {
                        one_part(Kind::Text, payload@, ahead.rest(), bytes, tail);
                    }
                }
            }
        }
        let text = decoded?;
        *self = ahead;
        Some(text)
    }

    // Verus has no contract for `from_utf8`.
    #[cfg_attr(verus_keep_ghost, verifier::external)]
    pub fn str(&mut self) -> Option<&'b str> {
        self.read_text(|bytes| std::str::from_utf8(bytes).ok())
    }

    /// Whether the next item is null, which is then read. Any other item stays unread.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is None <==> old(self).rest().len() == 0,
        out == Some(true) ==> old(self).rest() == null() + final(self).rest(),
        out != Some(true) ==> final(self).rest() == old(self).rest(),
        out == Some(false) ==> old(self).rest()[0] != 0xf6,
    ))]
    pub fn absent(&mut self) -> Option<bool> {
        let mut ahead = self.0;
        match ahead.u8() {
            Ok(byte) => {
                if byte != 0xf6 { return Some(false); }
                self.0 = ahead;
                Some(true)
            }
            Err(_) => None,
        }
    }

    /// Whether the next item is a byte string. It stays unread.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == (if self.rest().len() == 0 { None } else { Some(0x40 <= self.rest()[0] && self.rest()[0] < 0x60) }),
    ))]
    #[allow(clippy::manual_range_contains, reason = "Verus reads a comparison of two numbers.")]
    pub fn at_bytes(&self) -> Option<bool> {
        match self.0.peek() {
            Some(byte) => Some(0x40 <= byte && byte < 0x60),
            None => None,
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(ensures final(out)@ == old(out)@ + head(kind, n)))]
fn put_head(out: &mut Vec<u8>, kind: Kind, n: u64) {
    let base = kind.base();
    if n < 24 {
        out.push(base + n as u8);
    } else if n <= 0xff {
        out.push(base + 24);
        out.push(n as u8);
    } else if n <= 0xffff {
        let n = n as u16;
        out.push(base + 25);
        out.push((n >> 8u16) as u8);
        out.push(n as u8);
    } else if n <= 0xffff_ffff {
        let n = n as u32;
        out.push(base + 26);
        out.push((n >> 24u32) as u8);
        out.push((n >> 16u32) as u8);
        out.push((n >> 8u32) as u8);
        out.push(n as u8);
    } else {
        out.push(base + 27);
        out.extend_from_slice(&big_endian::encode(n));
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(out@ =~= old(out)@ + head(kind, n)); }
}

#[cfg_attr(verus_keep_ghost, verus_spec(ensures final(out)@ == old(out)@ + part(kind, bytes@)))]
fn put_part(out: &mut Vec<u8>, kind: Kind, bytes: &[u8]) {
    put_head(out, kind, bytes.len() as u64);
    out.extend_from_slice(bytes);
    #[cfg(verus_keep_ghost)]
    proof! { assert(out@ =~= old(out)@ + part(kind, bytes@)); }
}

#[cfg_attr(verus_keep_ghost, verus_spec(ensures final(out)@ == old(out)@ + whole(n)))]
fn put_whole(out: &mut Vec<u8>, n: i64) {
    if n >= 0 { put_head(out, Kind::Unsigned, n as u64) } else { put_head(out, Kind::Negative, (-1 - n) as u64) }
}

/// Appends items to a vector.
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Writer(Vec<u8>);

#[cfg(verus_keep_ghost)]
verus! {

impl Writer {
    /// The bytes so far.
    pub closed spec fn written(self) -> Seq<u8> { self.0@ }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Default for Writer {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.written() == Seq::<u8>::empty()))]
    fn default() -> Self { Self::new() }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Writer {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.written() == Seq::<u8>::empty()))]
    pub fn new() -> Self { Self(Vec::new()) }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == self.written()))]
    pub fn finish(self) -> Vec<u8> { self.0 }

    /// Begins a list of `items` items, which the caller writes next.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        (*out).written() == old(self).written() + head(Kind::List, items), *final(self) == *final(out),
    ))]
    pub fn array(&mut self, items: u64) -> &mut Self {
        put_head(&mut self.0, Kind::List, items);
        self
    }

    /// Begins a map of `entries` entries, which the caller writes next.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        (*out).written() == old(self).written() + head(Kind::Map, entries), *final(self) == *final(out),
    ))]
    pub fn map(&mut self, entries: u64) -> &mut Self {
        put_head(&mut self.0, Kind::Map, entries);
        self
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        (*out).written() == old(self).written() + head(Kind::Tag, tag), *final(self) == *final(out),
    ))]
    pub fn tag(&mut self, tag: u64) -> &mut Self {
        put_head(&mut self.0, Kind::Tag, tag);
        self
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        (*out).written() == old(self).written() + head(Kind::Unsigned, value as u64), *final(self) == *final(out),
    ))]
    pub fn u8(&mut self, value: u8) -> &mut Self {
        put_head(&mut self.0, Kind::Unsigned, value as u64);
        self
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        (*out).written() == old(self).written() + head(Kind::Unsigned, value as u64), *final(self) == *final(out),
    ))]
    pub fn u16(&mut self, value: u16) -> &mut Self {
        put_head(&mut self.0, Kind::Unsigned, value as u64);
        self
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        (*out).written() == old(self).written() + head(Kind::Unsigned, value as u64), *final(self) == *final(out),
    ))]
    pub fn u32(&mut self, value: u32) -> &mut Self {
        put_head(&mut self.0, Kind::Unsigned, value as u64);
        self
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        (*out).written() == old(self).written() + head(Kind::Unsigned, value), *final(self) == *final(out),
    ))]
    pub fn u64(&mut self, value: u64) -> &mut Self {
        put_head(&mut self.0, Kind::Unsigned, value);
        self
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        (*out).written() == old(self).written() + whole(value as i64), *final(self) == *final(out),
    ))]
    pub fn i32(&mut self, value: i32) -> &mut Self {
        put_whole(&mut self.0, value as i64);
        self
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        (*out).written() == old(self).written() + whole(value), *final(self) == *final(out),
    ))]
    pub fn i64(&mut self, value: i64) -> &mut Self {
        put_whole(&mut self.0, value);
        self
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        (*out).written() == old(self).written() + truth(value), *final(self) == *final(out),
    ))]
    pub fn bool(&mut self, value: bool) -> &mut Self {
        self.0.push(if value { 0xf5 } else { 0xf4 });
        #[cfg(verus_keep_ghost)]
        proof! { assert(self.written() =~= old(self).written() + truth(value)); }
        self
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        (*out).written() == old(self).written() + null(), *final(self) == *final(out),
    ))]
    pub fn null(&mut self) -> &mut Self {
        self.0.push(0xf6);
        #[cfg(verus_keep_ghost)]
        proof! { assert(self.written() =~= old(self).written() + null()); }
        self
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        (*out).written() == old(self).written() + part(Kind::Bytes, value@), *final(self) == *final(out),
    ))]
    pub fn bytes(&mut self, value: &[u8]) -> &mut Self {
        put_part(&mut self.0, Kind::Bytes, value);
        self
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        (*out).written() == old(self).written() + part(Kind::Text, value.spec_bytes()), *final(self) == *final(out),
    ))]
    pub fn str(&mut self, value: &str) -> &mut Self {
        put_part(&mut self.0, Kind::Text, value.as_bytes());
        self
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_writer_emits_only_the_requested_items() {
        assert!(Writer::default().finish().is_empty());
        let mut writer = Writer::default();
        writer.array(2).u8(24).bool(true);
        assert_eq!(writer.finish(), [0x82, 0x18, 0x18, 0xf5]);
    }

    #[test]
    fn a_list_cannot_claim_more_items_than_bytes_are_left() {
        assert_eq!(Reader::new(&[0x82, 1, 2]).array(), Some(2));
        assert_eq!(Reader::new(&[0x83, 1, 2]).array(), None);
        assert_eq!(Reader::new(&[0x9b, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff]).array(), None);
        assert_eq!(Reader::new(&[0x9f, 1, 0xff]).array(), None, "a list without a length");
        assert_eq!(Reader::new(&[0xa1, 1, 2]).map(), Some(1));
        assert_eq!(Reader::new(&[0xa2, 1, 2]).map(), None);
    }

    #[test]
    fn an_absent_value_is_read_and_a_present_one_is_left() {
        let mut reader = Reader::new(&[0xf6, 7]);
        assert_eq!((reader.absent(), reader.absent(), reader.u8(), reader.finished()), (Some(true), Some(false), Some(7), true));
        assert_eq!(reader.absent(), None);
    }

    #[test]
    fn a_number_in_more_bytes_than_it_needs_is_refused_and_stays() {
        for longer in [
            [0x18, 23].as_slice(), &[0x19, 0, 24], &[0x19, 0, 0xff], &[0x1a, 0, 0, 0xff, 0xff],
            &[0x1b, 0, 0, 0, 0, 0xff, 0xff, 0xff, 0xff], &[0x1c], &[0x1f], &[0x18], &[0x19, 1],
        ] {
            let mut reader = Reader::new(longer);
            assert_eq!((reader.u64(), reader.i64(), reader.0.left()), (None, None, longer), "{longer:?}");
        }
        assert_eq!(Reader::new(&[0x58, 1, 7]).bytes(), None);
    }

    #[test]
    fn only_a_complete_utf8_text_advances_the_reader() {
        for bytes in [[0x61, 0xff, 7].as_slice(), &[0x62, 0xc3], &[0x41, b'a'], &[0x78, 1, b'a']] {
            let mut reader = Reader::new(bytes);
            assert_eq!(reader.str(), None);
            assert_eq!(reader.0.left(), bytes);
        }
        let mut reader = Reader::new(&[0x60, 0x62, 0xc3, 0xa9, 7]);
        assert_eq!(reader.str(), Some(""));
        assert_eq!(reader.str(), Some("é"));
        assert_eq!(reader.u8(), Some(7));
        assert!(reader.finished());
    }

    #[test]
    fn what_is_written_reads_back() {
        let mut writer = Writer::new();
        writer.array(7).tag(18).map(1).u8(200).i32(-7).i64(i64::MIN).u64(u64::MAX).bool(true).bytes(&[1; 300]).str("cell");
        let bytes = writer.finish();
        let mut reader = Reader::new(&bytes);
        assert_eq!((reader.array(), reader.tag(), reader.map(), reader.u8(), reader.i32()), (Some(7), Some(18), Some(1), Some(200), Some(-7)));
        assert_eq!((reader.i64(), reader.u64(), reader.bool()), (Some(i64::MIN), Some(u64::MAX), Some(true)));
        assert_eq!((reader.bytes(), reader.str(), reader.finished()), (Some([1; 300].as_slice()), Some("cell"), true));
    }

    /// The items as `minicbor` 2.3.1 writes and reads them. It wrote every signed statement before this module did.
    mod compared {
        use super::*;
        use minicbor::{Decoder, Encoder, data::Tag};

        #[derive(Clone, Debug, PartialEq)]
        enum Item { Array(u64), Map(u64), Tag(u64), U8(u8), U16(u16), U32(u32), U64(u64), I32(i32), I64(i64), Bool(bool), Null, Bytes(Vec<u8>), Str(String) }

        const KINDS: u64 = 13;

        /// A sequence of numbers that is the same in every run (SplitMix64).
        struct Numbers(u64);

        impl Numbers {
            fn draw(&mut self) -> u64 {
                self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
                let mut n = self.0;
                n = (n ^ (n >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
                n = (n ^ (n >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
                n ^ (n >> 31)
            }

            /// Numbers of every width, and often one beside a border between two widths.
            fn wide(&mut self) -> u64 {
                let borders = [0, 23, 24, 0xff, 0x100, 0xffff, 0x1_0000, 0xffff_ffff, 0x1_0000_0000, i64::MAX as u64, u64::MAX];
                match self.draw() % 3 {
                    0 => borders[self.draw() as usize % borders.len()].wrapping_add(self.draw() % 3).wrapping_sub(1),
                    _ => { let shift = self.draw() % 64; self.draw() >> shift }
                }
            }

            fn item(&mut self) -> Item {
                let kind = self.draw() % KINDS;
                let n = self.wide();
                match kind {
                    0 => Item::Array(n), 1 => Item::Map(n), 2 => Item::Tag(n), 3 => Item::U8(n as u8), 4 => Item::U16(n as u16),
                    5 => Item::U32(n as u32), 6 => Item::U64(n), 7 => Item::I32(n as i32), 8 => Item::I64(n as i64),
                    9 => Item::Bool(n % 2 == 0), 10 => Item::Null,
                    11 => Item::Bytes((0..n % 300).map(|_| self.draw() as u8).collect()),
                    _ => Item::Str((0..n % 100).filter_map(|_| char::from_u32(self.draw() as u32 % 0x3000)).collect()),
                }
            }
        }

        fn ours(item: &Item) -> Vec<u8> {
            let mut out = Writer::new();
            match item {
                Item::Array(n) => out.array(*n), Item::Map(n) => out.map(*n), Item::Tag(n) => out.tag(*n), Item::U8(n) => out.u8(*n),
                Item::U16(n) => out.u16(*n), Item::U32(n) => out.u32(*n), Item::U64(n) => out.u64(*n), Item::I32(n) => out.i32(*n),
                Item::I64(n) => out.i64(*n), Item::Bool(value) => out.bool(*value), Item::Null => out.null(),
                Item::Bytes(bytes) => out.bytes(bytes), Item::Str(text) => out.str(text),
            };
            out.finish()
        }

        fn theirs(item: &Item) -> Vec<u8> {
            let mut out = Encoder::new(Vec::new());
            match item {
                Item::Array(n) => out.array(*n), Item::Map(n) => out.map(*n), Item::Tag(n) => out.tag(Tag::new(*n)), Item::U8(n) => out.u8(*n),
                Item::U16(n) => out.u16(*n), Item::U32(n) => out.u32(*n), Item::U64(n) => out.u64(*n), Item::I32(n) => out.i32(*n),
                Item::I64(n) => out.i64(*n), Item::Bool(value) => out.bool(*value), Item::Null => out.null(),
                Item::Bytes(bytes) => out.bytes(bytes), Item::Str(text) => out.str(text),
            }.unwrap();
            out.into_writer()
        }

        /// What this module reads as an item of `kind`, with the number of bytes that it took.
        fn read(kind: u64, input: &[u8]) -> Option<(Item, usize)> {
            let mut reader = Reader::new(input);
            let item = match kind {
                0 => reader.array().map(Item::Array), 1 => reader.map().map(Item::Map), 2 => reader.tag().map(Item::Tag),
                3 => reader.u8().map(Item::U8), 4 => reader.u16().map(Item::U16), 5 => reader.u32().map(Item::U32),
                6 => reader.u64().map(Item::U64), 7 => reader.i32().map(Item::I32), 8 => reader.i64().map(Item::I64),
                9 => reader.bool().map(Item::Bool), 10 => reader.null().map(|()| Item::Null),
                11 => reader.bytes().map(|bytes| Item::Bytes(bytes.to_vec())), _ => reader.str().map(|text| Item::Str(text.to_owned())),
            };
            let took = input.len() - reader.0.left().len();
            if item.is_none() { assert_eq!(took, 0, "a refusal takes nothing"); }
            Some((item?, took))
        }

        fn library(kind: u64, input: &[u8]) -> Option<(Item, usize)> {
            let mut decoder = Decoder::new(input);
            let item = match kind {
                0 => decoder.array().ok()?.map(Item::Array), 1 => decoder.map().ok()?.map(Item::Map),
                2 => decoder.tag().ok().map(|tag| Item::Tag(tag.as_u64())), 3 => decoder.u8().ok().map(Item::U8),
                4 => decoder.u16().ok().map(Item::U16), 5 => decoder.u32().ok().map(Item::U32), 6 => decoder.u64().ok().map(Item::U64),
                7 => decoder.i32().ok().map(Item::I32), 8 => decoder.i64().ok().map(Item::I64), 9 => decoder.bool().ok().map(Item::Bool),
                10 => decoder.null().ok().map(|()| Item::Null), 11 => decoder.bytes().ok().map(|bytes| Item::Bytes(bytes.to_vec())),
                _ => decoder.str().ok().map(|text| Item::Str(text.to_owned())),
            };
            Some((item?, decoder.position()))
        }

        /// This module reads exactly what the library reads, less the longer forms and the lists that cannot fit.
        fn compare(input: &[u8]) {
            for kind in 0..KINDS {
                let expected = library(kind, input).filter(|(item, took)| {
                    let left = (input.len() - took) as u64;
                    input[..*took] == theirs(item) && match item {
                        Item::Array(items) => *items <= left,
                        Item::Map(entries) => *entries <= left / 2,
                        _ => true,
                    }
                });
                assert_eq!(read(kind, input), expected, "kind {kind} of {input:?}");
            }
        }

        #[test]
        fn every_item_has_the_bytes_that_the_library_gives_it() {
            let mut numbers = Numbers(1);
            for _ in 0..50_000 {
                let item = numbers.item();
                assert_eq!(ours(&item), theirs(&item), "{item:?}");
            }
        }

        #[test]
        fn random_and_damaged_input_is_read_as_the_library_reads_it() {
            let mut numbers = Numbers(2);
            for first in 0..=u8::MAX {
                for second in 0..=u8::MAX { compare(&[first, second, 0, 0, 0, 0, 0, 0, 1, 2]); }
            }
            for _ in 0..50_000 {
                let mut input: Vec<u8> = (0..1 + numbers.draw() % 3).flat_map(|_| ours(&numbers.item())).collect();
                compare(&input);
                let at = numbers.draw() as usize % input.len();
                match numbers.draw() % 3 {
                    0 => input[at] = numbers.draw() as u8,
                    1 => input.truncate(at),
                    _ => input.insert(at, numbers.draw() as u8),
                }
                compare(&input);
                let noise: Vec<u8> = (0..numbers.draw() % 16).map(|_| numbers.draw() as u8).collect();
                compare(&noise);
            }
        }
    }
}
