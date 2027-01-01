//! Messages of which every field stands, each once and in the order of its number.
//! A message with one field may also leave it out ([`write_maybe`]), hold text ([`write_text`]) or repeat a message of two
//! fields ([`write_many`]), which may also follow another field ([`write_headed`]).
//!
//! A section with such a message says which values its fields hold. That the message reads back, that two sections never share
//! their bytes and that no other bytes are read is proved here once, for every kind of field ([`Field`]) and every count of
//! fields. A reader accepts exactly what a writer wrote, as [`rtdb_storage_encoding::proto_field`] says. The Verus area is `section_fields`.

#![allow(unexpected_cfgs)]

use rtdb_storage_encoding::{
    proto_field::{FieldError, end, put_bytes, put_number, put_signed, take_bytes, take_fixed, take_number, take_signed},
    submessage::{append, unpack},
};
#[cfg(verus_keep_ghost)]
use {
    rtdb_storage_encoding::proto_field::{
        bytes_spec, lemma_bytes_read, lemma_fixed_read, lemma_number_read, lemma_signed_read, number_spec, signed_spec,
    },
    rtdb_storage_encoding::submessage::{borrowed, next_row, prefix_bound, rows as rows_spec, scan, utf8, with_rows},
    vstd::{prelude::*, utf8::{decode_utf8_encode_utf8, encode_utf8, encode_utf8_valid_utf8}},
};

#[cfg(not(verus_keep_ghost))]
pub trait Image: Sized {}

#[cfg(not(verus_keep_ghost))]
impl Image for u64 {}
#[cfg(not(verus_keep_ghost))]
impl Image for u32 {}
#[cfg(not(verus_keep_ghost))]
impl Image for i64 {}
#[cfg(not(verus_keep_ghost))]
impl Image for bool {}
#[cfg(not(verus_keep_ghost))]
impl<const N: usize> Image for [u8; N] {}

#[cfg(verus_keep_ghost)]
verus! {

/// What a field with the number `number` writes for a value.
pub trait Image: Sized {
    spec fn image(self, number: u8) -> Seq<u8>;

    /// The bytes give back the value, whatever follows them.
    proof fn splits(number: u8, a: Self, b: Self, after_a: Seq<u8>, after_b: Seq<u8>)
        requires 0 < number <= 15, a.image(number) + after_a == b.image(number) + after_b,
        ensures a == b, after_a == after_b;

    /// A field that stands has bytes.
    proof fn stands(self, number: u8)
        ensures self.image(number).len() > 0;
}

// lean-link: section_keys = RTDB.Recovery.SectionKeys.numberKey
pub open spec fn number_key(number: u8) -> u8 { (number * 8) as u8 }

// lean-link: section_keys = RTDB.Recovery.SectionKeys.bytesKey
pub open spec fn bytes_key(number: u8) -> u8 { (number * 8 + 2) as u8 }

impl Image for u64 {
    open spec fn image(self, number: u8) -> Seq<u8> { number_spec(number_key(number), self) }

    proof fn splits(number: u8, a: Self, b: Self, after_a: Seq<u8>, after_b: Seq<u8>) {
        lemma_number_read(number_key(number), a, after_a);
        lemma_number_read(number_key(number), b, after_b);
    }

    proof fn stands(self, number: u8) {}
}

impl Image for u32 {
    open spec fn image(self, number: u8) -> Seq<u8> { number_spec(number_key(number), self as u64) }

    proof fn splits(number: u8, a: Self, b: Self, after_a: Seq<u8>, after_b: Seq<u8>) {
        lemma_number_read(number_key(number), a as u64, after_a);
        lemma_number_read(number_key(number), b as u64, after_b);
    }

    proof fn stands(self, number: u8) {}
}

impl Image for i64 {
    open spec fn image(self, number: u8) -> Seq<u8> { signed_spec(number_key(number), self) }

    proof fn splits(number: u8, a: Self, b: Self, after_a: Seq<u8>, after_b: Seq<u8>) {
        lemma_signed_read(number_key(number), a, after_a);
        lemma_signed_read(number_key(number), b, after_b);
    }

    proof fn stands(self, number: u8) {}
}

// lean-link: section_keys = RTDB.Recovery.SectionKeys.truth
pub open spec fn truth(held: bool) -> u64 { if held { 1 } else { 0 } }

impl Image for bool {
    open spec fn image(self, number: u8) -> Seq<u8> { number_spec(number_key(number), truth(self)) }

    proof fn splits(number: u8, a: Self, b: Self, after_a: Seq<u8>, after_b: Seq<u8>) {
        lemma_number_read(number_key(number), truth(a), after_a);
        lemma_number_read(number_key(number), truth(b), after_b);
    }

    proof fn stands(self, number: u8) {}
}

impl<const N: usize> Image for [u8; N] {
    open spec fn image(self, number: u8) -> Seq<u8> { bytes_spec(bytes_key(number), self@) }

    proof fn splits(number: u8, a: Self, b: Self, after_a: Seq<u8>, after_b: Seq<u8>) {
        assert(a@.len() == N && b@.len() == N);
        lemma_fixed_read(bytes_key(number), a@, after_a);
        lemma_fixed_read(bytes_key(number), b@, after_b);
        assert(a =~= b);
    }

    proof fn stands(self, number: u8) {}
}

pub open spec fn one<A: Image>(a: A) -> Seq<u8> { a.image(1) }

pub open spec fn two<A: Image, B: Image>(a: A, b: B) -> Seq<u8> { a.image(1) + b.image(2) }

pub open spec fn three<A: Image, B: Image, C: Image>(a: A, b: B, c: C) -> Seq<u8> { a.image(1) + (b.image(2) + c.image(3)) }

/// Messages with the same bytes have the same fields.
pub proof fn one_form<A: Image, B: Image, C: Image>(a: (A, B, C), b: (A, B, C))
    ensures
        one(a.0) == one(b.0) ==> a.0 == b.0,
        two(a.0, a.1) == two(b.0, b.1) ==> a.0 == b.0 && a.1 == b.1,
        three(a.0, a.1, a.2) == three(b.0, b.1, b.2) ==> a == b,
{
    if one(a.0) == one(b.0) { ends(1, a.0, b.0); }
    if two(a.0, a.1) == two(b.0, b.1) {
        A::splits(1, a.0, b.0, a.1.image(2), b.1.image(2));
        ends(2, a.1, b.1);
    }
    if three(a.0, a.1, a.2) == three(b.0, b.1, b.2) {
        A::splits(1, a.0, b.0, a.1.image(2) + a.2.image(3), b.1.image(2) + b.2.image(3));
        B::splits(2, a.1, b.1, a.2.image(3), b.2.image(3));
        ends(3, a.2, b.2);
    }
}

/// [`Image::splits`] for a value that nothing follows.
pub proof fn ends<A: Image>(number: u8, a: A, b: A)
    requires 0 < number <= 15, a.image(number) == b.image(number),
    ensures a == b,
{
    let none = Seq::<u8>::empty();
    assert(a.image(number) + none =~= a.image(number));
    assert(b.image(number) + none =~= b.image(number));
    A::splits(number, a, b, none, none);
}

/// A message whose one field may be left out.
pub closed spec fn maybe_one<A: Image>(a: Option<A>) -> Seq<u8> {
    match a { Some(a) => one(a), None => Seq::empty() }
}

pub proof fn maybe_form<A: Image>(a: Option<A>, b: Option<A>)
    requires maybe_one(a) == maybe_one(b),
    ensures a == b,
{
    if let Some(a) = a { a.stands(1); }
    if let Some(b) = b { b.stands(1); }
    if let (Some(a), Some(b)) = (a, b) { ends(1, a, b); }
}

/// A message whose one field is text.
pub open spec fn text_one(text: Seq<char>) -> Seq<u8> { bytes_spec(bytes_key(1), encode_utf8(text)) }

pub open spec fn bodies<A: Image, B: Image>(rows: Seq<(A, B)>) -> Seq<Seq<u8>> {
    rows.map_values(|row: (A, B)| two(row.0, row.1))
}

/// The field `number`, which repeats a message of two fields.
pub open spec fn rows_at<A: Image, B: Image>(number: u8, rows: Seq<(A, B)>) -> Seq<u8> { rows_spec(bytes_key(number), bodies(rows)) }

/// A message that repeats a message of two fields.
pub open spec fn many<A: Image, B: Image>(rows: Seq<(A, B)>) -> Seq<u8> { rows_at(1, rows) }

/// A message of one field, and of a second one that repeats a message of two fields.
pub open spec fn headed<H: Image, A: Image, B: Image>(head: H, rows: Seq<(A, B)>) -> Seq<u8> { one(head) + rows_at(2, rows) }

proof fn scanned<A: Image, B: Image>(number: u8, rows: Seq<(A, B)>)
    requires rows_at(number, rows).len() <= u64::MAX,
    ensures scan(bytes_key(number), rows_at(number, rows), Seq::empty()) == Some((bodies(rows), Seq::<u8>::empty())),
{
    let key = bytes_key(number);
    let all = bodies(rows);
    assert forall|i: int| 0 <= i < all.len() implies #[trigger] all[i].len() <= u64::MAX by {
        next_row(key, all, i);
        prefix_bound(key, all, i + 1);
        assert(bytes_spec(key, all[i]).len() >= all[i].len());
    }
    let none = Seq::<u8>::empty();
    with_rows(key, all, none);
    assert(rows_spec(key, all) + none =~= rows_at(number, rows));
}

pub proof fn rows_form<A: Image, B: Image>(number: u8, a: Seq<(A, B)>, b: Seq<(A, B)>)
    requires rows_at(number, a) == rows_at(number, b), rows_at(number, a).len() <= u64::MAX,
    ensures a == b,
{
    scanned(number, a);
    scanned(number, b);
    assert(bodies(a).len() == a.len() && bodies(b).len() == b.len());
    assert forall|i: int| 0 <= i < a.len() implies a[i] == b[i] by {
        assert(bodies(a)[i] == two(a[i].0, a[i].1));
        assert(bodies(b)[i] == two(b[i].0, b[i].1));
        one_form((a[i].0, a[i].1, 0u64), (b[i].0, b[i].1, 0u64));
    }
    assert(a =~= b);
}

pub proof fn many_form<A: Image, B: Image>(a: Seq<(A, B)>, b: Seq<(A, B)>)
    requires many(a) == many(b), many(a).len() <= u64::MAX,
    ensures a == b,
{
    rows_form(1, a, b);
}

pub proof fn headed_form<H: Image, A: Image, B: Image>(a: (H, Seq<(A, B)>), b: (H, Seq<(A, B)>))
    requires headed(a.0, a.1) == headed(b.0, b.1), headed(a.0, a.1).len() <= u64::MAX,
    ensures a == b,
{
    H::splits(1, a.0, b.0, rows_at(2, a.1), rows_at(2, b.1));
    rows_form(2, a.1, b.1);
}

}

/// A value that one field of a message holds.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub trait Field: Image + Sized {
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires 0 < number <= 15,
        ensures final(out)@ == old(out)@ + self.image(number),
    ))]
    fn put(self, out: &mut Vec<u8>, number: u8);

    /// The value of the field that `bytes` start with, and what follows it.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires 0 < number <= 15,
        ensures
            out matches Ok((value, rest)) ==> bytes@ == value.image(number) + rest@,
            out is Err ==> forall|value: Self, rest: Seq<u8>| bytes@ != #[trigger] (value.image(number) + rest),
    ))]
    fn take(bytes: &[u8], number: u8) -> Result<(Self, &[u8]), FieldError>;
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Field for u64 {
    #[cfg_attr(verus_keep_ghost, verus_spec(ensures final(out)@ == old(out)@ + number_spec(number_key(number), self)))]
    fn put(self, out: &mut Vec<u8>, number: u8) { put_number(out, number * 8, self); }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out matches Ok((value, rest)) ==> bytes@ == number_spec(number_key(number), value) + rest@,
    ))]
    fn take(bytes: &[u8], number: u8) -> Result<(Self, &[u8]), FieldError> {
        let read = take_number(bytes, number * 8);
        #[cfg(verus_keep_ghost)]
        proof! {
            if read is Err {
                assert forall|value: u64, rest: Seq<u8>| bytes@ != #[trigger] (value.image(number) + rest) by {
                    lemma_number_read(number_key(number), value, rest);
                }
            }
        }
        read
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Field for u32 {
    #[cfg_attr(verus_keep_ghost, verus_spec(ensures final(out)@ == old(out)@ + number_spec(number_key(number), self as u64)))]
    fn put(self, out: &mut Vec<u8>, number: u8) { put_number(out, number * 8, self as u64); }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out matches Ok((value, rest)) ==> bytes@ == number_spec(number_key(number), value as u64) + rest@,
    ))]
    fn take(bytes: &[u8], number: u8) -> Result<(Self, &[u8]), FieldError> {
        let read = take_number(bytes, number * 8);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|value: u32, rest: Seq<u8>| bytes@ == #[trigger] (value.image(number) + rest)
                implies (read matches Ok((held, _)) && held == value as u64) by {
                lemma_number_read(number_key(number), value as u64, rest);
            }
        }
        match read {
            Ok((held, rest)) => {
                if held > u32::MAX as u64 { return Err(FieldError::Malformed(number * 8)); }
                Ok((held as u32, rest))
            }
            Err(error) => Err(error),
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Field for i64 {
    #[cfg_attr(verus_keep_ghost, verus_spec(ensures final(out)@ == old(out)@ + signed_spec(number_key(number), self)))]
    fn put(self, out: &mut Vec<u8>, number: u8) { put_signed(out, number * 8, self); }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out matches Ok((value, rest)) ==> bytes@ == signed_spec(number_key(number), value) + rest@,
    ))]
    fn take(bytes: &[u8], number: u8) -> Result<(Self, &[u8]), FieldError> {
        let read = take_signed(bytes, number * 8);
        #[cfg(verus_keep_ghost)]
        proof! {
            if read is Err {
                assert forall|value: i64, rest: Seq<u8>| bytes@ != #[trigger] (value.image(number) + rest) by {
                    lemma_signed_read(number_key(number), value, rest);
                }
            }
        }
        read
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Field for bool {
    #[cfg_attr(verus_keep_ghost, verus_spec(ensures final(out)@ == old(out)@ + number_spec(number_key(number), truth(self))))]
    fn put(self, out: &mut Vec<u8>, number: u8) { put_number(out, number * 8, if self { 1 } else { 0 }); }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out matches Ok((value, rest)) ==> bytes@ == number_spec(number_key(number), truth(value)) + rest@,
    ))]
    fn take(bytes: &[u8], number: u8) -> Result<(Self, &[u8]), FieldError> {
        let read = take_number(bytes, number * 8);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|value: bool, rest: Seq<u8>| bytes@ == #[trigger] (value.image(number) + rest)
                implies (read matches Ok((held, _)) && held == truth(value)) by {
                lemma_number_read(number_key(number), truth(value), rest);
            }
        }
        match read {
            Ok((0, rest)) => Ok((false, rest)),
            Ok((1, rest)) => Ok((true, rest)),
            Ok(_) => Err(FieldError::Malformed(number * 8)),
            Err(error) => Err(error),
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<const N: usize> Field for [u8; N] {
    #[cfg_attr(verus_keep_ghost, verus_spec(ensures final(out)@ == old(out)@ + bytes_spec(bytes_key(number), self@)))]
    fn put(self, out: &mut Vec<u8>, number: u8) { put_bytes(out, number * 8 + 2, &self); }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out matches Ok((value, rest)) ==> bytes@ == bytes_spec(bytes_key(number), value@) + rest@,
    ))]
    fn take(bytes: &[u8], number: u8) -> Result<(Self, &[u8]), FieldError> {
        let read = take_fixed::<N>(bytes, number * 8 + 2);
        #[cfg(verus_keep_ghost)]
        proof! {
            if read is Err {
                assert forall|value: [u8; N], rest: Seq<u8>| bytes@ != #[trigger] (value.image(number) + rest) by {
                    assert(value@.len() == N);
                    lemma_fixed_read(bytes_key(number), value@, rest);
                }
            }
        }
        read
    }
}

/// The last field of a message, which nothing follows.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires 0 < number <= 15,
    ensures
        out matches Ok(value) ==> bytes@ == value.image(number),
        out is Err ==> forall|value: A| bytes@ != #[trigger] value.image(number),
))]
fn last<A: Field>(bytes: &[u8], number: u8) -> Result<A, FieldError> {
    match A::take(bytes, number) {
        Err(error) => {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|value: A| bytes@ != #[trigger] value.image(number) by {
                    assert(value.image(number) + Seq::<u8>::empty() =~= value.image(number));
                }
            }
            Err(error)
        }
        Ok((value, rest)) => match end(rest) {
            Err(error) => {
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert forall|other: A| bytes@ != #[trigger] other.image(number) by {
                        let none = Seq::<u8>::empty();
                        assert(other.image(number) + none =~= other.image(number));
                        if bytes@ == other.image(number) { A::splits(number, value, other, rest@, none); }
                    }
                }
                Err(error)
            }
            Ok(()) => {
                #[cfg(verus_keep_ghost)]
                proof! { assert(value.image(number) + rest@ =~= value.image(number)); }
                Ok(value)
            }
        },
    }
}

/// The message with the one field `a`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == one(a)))]
pub fn write_one<A: Field>(a: A) -> Vec<u8> {
    let mut out = Vec::new();
    a.put(&mut out, 1);
    #[cfg(verus_keep_ghost)]
    proof! { assert(out@ =~= one(a)); }
    out
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Ok(a) ==> bytes@ == one(a),
    out is Err ==> forall|a: A| bytes@ != #[trigger] one(a),
))]
pub fn read_one<A: Field>(bytes: &[u8]) -> Result<A, FieldError> { last(bytes, 1) }

/// The message with the fields `a` and `b`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == two(a, b)))]
pub fn write_two<A: Field, B: Field>(a: A, b: B) -> Vec<u8> {
    let mut out = Vec::new();
    a.put(&mut out, 1);
    b.put(&mut out, 2);
    #[cfg(verus_keep_ghost)]
    proof! { assert(out@ =~= two(a, b)); }
    out
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Ok((a, b)) ==> bytes@ == two(a, b),
    out is Err ==> forall|a: A, b: B| bytes@ != #[trigger] two(a, b),
))]
pub fn read_two<A: Field, B: Field>(bytes: &[u8]) -> Result<(A, B), FieldError> {
    let (a, rest) = match A::take(bytes, 1) { Ok(read) => read, Err(error) => return Err(error) };
    let b = last::<B>(rest, 2);
    #[cfg(verus_keep_ghost)]
    proof! {
        if b is Err {
            assert forall|x: A, y: B| bytes@ != #[trigger] two(x, y) by {
                if bytes@ == two(x, y) { A::splits(1, a, x, rest@, y.image(2)); }
            }
        }
    }
    match b { Ok(b) => Ok((a, b)), Err(error) => Err(error) }
}

/// The message with the fields `a`, `b` and `c`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == three(a, b, c)))]
pub fn write_three<A: Field, B: Field, C: Field>(a: A, b: B, c: C) -> Vec<u8> {
    let mut out = Vec::new();
    a.put(&mut out, 1);
    b.put(&mut out, 2);
    c.put(&mut out, 3);
    #[cfg(verus_keep_ghost)]
    proof! { assert(out@ =~= three(a, b, c)); }
    out
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Ok((a, b, c)) ==> bytes@ == three(a, b, c),
    out is Err ==> forall|a: A, b: B, c: C| bytes@ != #[trigger] three(a, b, c),
))]
pub fn read_three<A: Field, B: Field, C: Field>(bytes: &[u8]) -> Result<(A, B, C), FieldError> {
    let (a, after_a) = match A::take(bytes, 1) { Ok(read) => read, Err(error) => return Err(error) };
    let (b, after_b) = match B::take(after_a, 2) {
        Ok(read) => read,
        Err(error) => {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|x: A, y: B, z: C| bytes@ != #[trigger] three(x, y, z) by {
                    if bytes@ == three(x, y, z) { A::splits(1, a, x, after_a@, y.image(2) + z.image(3)); }
                }
            }
            return Err(error);
        }
    };
    let c = last::<C>(after_b, 3);
    #[cfg(verus_keep_ghost)]
    proof! {
        if c is Err {
            assert forall|x: A, y: B, z: C| bytes@ != #[trigger] three(x, y, z) by {
                if bytes@ == three(x, y, z) {
                    A::splits(1, a, x, after_a@, y.image(2) + z.image(3));
                    B::splits(2, b, y, after_b@, z.image(3));
                }
            }
        }
    }
    match c { Ok(c) => Ok((a, b, c)), Err(error) => Err(error) }
}

/// The message with the field `a`, or without it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == maybe_one(a)))]
pub fn write_maybe<A: Field>(a: Option<A>) -> Vec<u8> {
    match a { Some(a) => write_one(a), None => Vec::new() }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Ok(a) ==> bytes@ == maybe_one(a),
    out is Err ==> forall|a: Option<A>| bytes@ != #[trigger] maybe_one(a),
))]
pub fn read_maybe<A: Field>(bytes: &[u8]) -> Result<Option<A>, FieldError> {
    if bytes.is_empty() {
        #[cfg(verus_keep_ghost)]
        proof! { assert(bytes@ =~= Seq::<u8>::empty()); }
        return Ok(None);
    }
    match read_one::<A>(bytes) {
        Ok(a) => Ok(Some(a)),
        Err(error) => {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|a: Option<A>| bytes@ != #[trigger] maybe_one(a) by {
                    match a {
                        Some(a) => assert(bytes@ != one(a)),
                        None => assert(bytes@.len() > 0),
                    }
                }
            }
            Err(error)
        }
    }
}

/// The message with the one text field `text`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == text_one(text@)))]
pub fn write_text(text: &str) -> Vec<u8> {
    let mut out = Vec::new();
    put_bytes(&mut out, 10, text.as_bytes());
    #[cfg(verus_keep_ghost)]
    proof! { assert(out@ =~= text_one(text@)); }
    out
}

/// `decode` gives the text of bytes that are UTF-8.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires utf8(decode),
    ensures
        out matches Ok(text) ==> bytes@ == text_one(text@),
        out is Err ==> forall|text: Seq<char>| bytes@ != #[trigger] text_one(text),
))]
pub fn read_text<F: Fn(&[u8]) -> Option<String>>(bytes: &[u8], decode: F) -> Result<String, FieldError> {
    let read = take_bytes(bytes, 10);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(vstd::slice::spec_slice_len(bytes) == bytes@.len());
        let none = Seq::<u8>::empty();
        assert forall|text: Seq<char>| bytes@ == #[trigger] text_one(text)
            implies (read matches Ok((raw, rest)) && raw@ == encode_utf8(text) && rest@ == none) by {
            assert(text_one(text).len() >= encode_utf8(text).len());
            lemma_bytes_read(bytes_key(1), encode_utf8(text), none);
            assert(text_one(text) + none =~= text_one(text));
        }
    }
    let (raw, rest) = match read { Ok(read) => read, Err(error) => return Err(error) };
    if let Err(error) = end(rest) { return Err(error); }
    let text = decode(raw);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(bytes@ =~= bytes_spec(bytes_key(1), raw@));
        match text {
            Some(_) => decode_utf8_encode_utf8(raw@),
            None => {
                assert forall|text: Seq<char>| bytes@ != #[trigger] text_one(text) by { encode_utf8_valid_utf8(text); }
            }
        }
    }
    match text { Some(text) => Ok(text), None => Err(FieldError::Malformed(10)) }
}

/// `head`, and after it the field `number`, which repeats the message of the fields of each row.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires 0 < number <= 15,
    ensures out@ == head@ + rows_at(number, rows@),
))]
fn push_rows<A: Field + Copy, B: Field + Copy>(head: Vec<u8>, number: u8, rows: &[(A, B)]) -> Vec<u8> {
    #[cfg(verus_keep_ghost)]
    proof_decl! { let ghost before = head@; }
    let key = number * 8 + 2;
    let mut out = head;
    let mut i = 0;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(bodies(rows@).take(0) =~= Seq::<Seq<u8>>::empty());
        assert(before + rows_spec(key, bodies(rows@).take(0)) =~= before) by { reveal(rows_spec); }
    }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant i <= rows.len(), out@ == before + rows_spec(key, bodies(rows@).take(i as int)),
        decreases rows.len() - i,
    ))]
    while i < rows.len() {
        let (a, b) = rows[i];
        let body = write_two(a, b);
        append(&mut out, key, &body);
        #[cfg(verus_keep_ghost)]
        proof! {
            assert(bodies(rows@)[i as int] == two(a, b));
            next_row(key, bodies(rows@), i as int);
            assert(out@ =~= before + rows_spec(key, bodies(rows@).take(i + 1)));
        }
        i += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! { assert(bodies(rows@).take(i as int) =~= bodies(rows@)); }
    out
}

/// The rows of the field `number`, which nothing follows.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires 0 < number <= 15,
    ensures
        out matches Ok(rows) ==> bytes@ == rows_at(number, rows@),
        out is Err ==> forall|rows: Seq<(A, B)>| bytes@ != #[trigger] rows_at(number, rows),
))]
fn last_rows<A: Field, B: Field>(bytes: &[u8], number: u8) -> Result<Vec<(A, B)>, FieldError> {
    let key = number * 8 + 2;
    let read = unpack(bytes, key);
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(vstd::slice::spec_slice_len(bytes) == bytes@.len());
        assert forall|rows: Seq<(A, B)>| bytes@ == #[trigger] rows_at(number, rows)
            implies (read matches Some((found, rest)) && borrowed(found@) == bodies(rows) && rest@.len() == 0) by {
            scanned(number, rows);
        }
    }
    let (found, rest) = match read { Some(read) => read, None => return Err(FieldError::Malformed(key)) };
    if let Err(error) = end(rest) { return Err(error); }
    let mut rows: Vec<(A, B)> = Vec::new();
    let mut i = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= found.len(), rows@.len() == i,
            bytes@ == rows_spec(bytes_key(number), borrowed(found@)) + rest@, rest@.len() == 0,
            forall|others: Seq<(A, B)>| bytes@ == #[trigger] rows_at(number, others) ==> borrowed(found@) == bodies(others),
            forall|j: int| 0 <= j < i ==> (#[trigger] found@[j])@ == two(rows@[j].0, rows@[j].1),
        decreases found.len() - i,
    ))]
    while i < found.len() {
        match read_two::<A, B>(found[i]) {
            Ok(row) => rows.push(row),
            Err(error) => {
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert forall|others: Seq<(A, B)>| bytes@ != #[trigger] rows_at(number, others) by {
                        if bytes@ == rows_at(number, others) {
                            assert(borrowed(found@).len() == found@.len() && bodies(others).len() == others.len());
                            assert(borrowed(found@)[i as int] == found@[i as int]@);
                            assert(bodies(others)[i as int] == two(others[i as int].0, others[i as int].1));
                        }
                    }
                }
                return Err(error);
            }
        }
        i += 1;
    }
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(borrowed(found@) =~= bodies(rows@));
        assert(bytes@ =~= rows_at(number, rows@));
    }
    Ok(rows)
}

/// The message that repeats the message of the fields of each row.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == many(rows@)))]
pub fn write_many<A: Field + Copy, B: Field + Copy>(rows: &[(A, B)]) -> Vec<u8> {
    let out = push_rows(Vec::new(), 1, rows);
    #[cfg(verus_keep_ghost)]
    proof! { assert(out@ =~= many(rows@)); }
    out
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Ok(rows) ==> bytes@ == many(rows@),
    out is Err ==> forall|rows: Seq<(A, B)>| bytes@ != #[trigger] many(rows),
))]
pub fn read_many<A: Field, B: Field>(bytes: &[u8]) -> Result<Vec<(A, B)>, FieldError> { last_rows(bytes, 1) }

/// The message with the field `head`, which then repeats the message of the fields of each row.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == headed(head, rows@)))]
pub fn write_headed<H: Field, A: Field + Copy, B: Field + Copy>(head: H, rows: &[(A, B)]) -> Vec<u8> {
    push_rows(write_one(head), 2, rows)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out matches Ok((head, rows)) ==> bytes@ == headed(head, rows@),
    out is Err ==> forall|head: H, rows: Seq<(A, B)>| bytes@ != #[trigger] headed(head, rows),
))]
pub fn read_headed<H: Field, A: Field, B: Field>(bytes: &[u8]) -> Result<(H, Vec<(A, B)>), FieldError> {
    let (head, rest) = match H::take(bytes, 1) {
        Ok(read) => read,
        Err(error) => {
            #[cfg(verus_keep_ghost)]
            proof! {
                assert forall|other: H, rows: Seq<(A, B)>| bytes@ != #[trigger] headed(other, rows) by {
                    assert(headed(other, rows) == other.image(1) + rows_at(2, rows));
                }
            }
            return Err(error);
        }
    };
    let rows = last_rows::<A, B>(rest, 2);
    #[cfg(verus_keep_ghost)]
    proof! {
        if rows is Err {
            assert forall|other: H, others: Seq<(A, B)>| bytes@ != #[trigger] headed(other, others) by {
                if bytes@ == headed(other, others) { H::splits(1, head, other, rest@, rows_at(2, others)); }
            }
        }
    }
    match rows { Ok(rows) => Ok((head, rows)), Err(error) => Err(error) }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use prost::Message;

    use super::*;

    #[derive(Clone, PartialEq, Message)]
    struct Declared {
        #[prost(uint64, optional, tag = "1")]
        number: Option<u64>,
        #[prost(sint64, optional, tag = "2")]
        signed: Option<i64>,
        #[prost(bytes = "vec", optional, tag = "3")]
        digest: Option<Vec<u8>>,
    }

    #[derive(Clone, PartialEq, Message)]
    struct DeclaredRow {
        #[prost(uint32, optional, tag = "1")]
        number: Option<u32>,
        #[prost(sint64, optional, tag = "2")]
        signed: Option<i64>,
    }

    #[derive(Clone, PartialEq, Message)]
    struct DeclaredRows {
        #[prost(message, repeated, tag = "1")]
        rows: Vec<DeclaredRow>,
    }

    #[derive(Clone, PartialEq, Message)]
    struct DeclaredHeaded {
        #[prost(uint32, optional, tag = "1")]
        head: Option<u32>,
        #[prost(message, repeated, tag = "2")]
        rows: Vec<DeclaredRow>,
    }

    #[derive(Clone, PartialEq, Message)]
    struct DeclaredText {
        #[prost(string, optional, tag = "1")]
        text: Option<String>,
    }

    fn decode(raw: &[u8]) -> Option<String> { String::from_utf8(raw.to_vec()).ok() }

    #[test]
    fn a_repeated_message_has_the_bytes_of_its_schema_and_reads_back() {
        for rows in [vec![], vec![(0, 0)], vec![(3, 150), (u32::MAX, i64::MIN), (3, 150)]] {
            let bytes = write_many(&rows);
            let declared = rows.iter().map(|(number, signed)| DeclaredRow { number: Some(*number), signed: Some(*signed) }).collect();
            assert_eq!(bytes, DeclaredRows { rows: declared }.encode_to_vec());
            assert_eq!(read_many(&bytes), Ok(rows.clone()));
            let declared = rows.iter().map(|(number, signed)| DeclaredRow { number: Some(*number), signed: Some(*signed) }).collect();
            let bytes = write_headed(7u32, &rows);
            assert_eq!(bytes, DeclaredHeaded { head: Some(7), rows: declared }.encode_to_vec());
            assert_eq!(read_headed(&bytes), Ok((7u32, rows)));
        }
        assert_eq!(read_headed::<u32, u32, i64>(&[]), Err(FieldError::Absent(8)), "rows without their head");
        assert_eq!(read_headed::<u32, u32, i64>(&[8, 7, 10, 4, 8, 1, 16, 2]), Err(FieldError::Trailing));
        assert_eq!(read_many::<u32, i64>(&[10, 2, 8, 1]), Err(FieldError::Absent(16)));
        assert_eq!(read_many::<u32, i64>(&[10, 3, 8, 1]), Err(FieldError::Malformed(10)));
        assert_eq!(read_many::<u32, i64>(&[10, 2, 8, 1, 8, 1]), Err(FieldError::Trailing));
        assert_eq!(read_one::<u32>(&write_one(u64::from(u32::MAX) + 1)), Err(FieldError::Malformed(8)));
    }

    #[test]
    fn a_field_may_be_left_out_or_hold_text() {
        assert_eq!((write_maybe::<i64>(None), read_maybe::<i64>(&[])), (vec![], Ok(None)));
        assert_eq!(read_maybe(&write_maybe(Some(-7i64))), Ok(Some(-7i64)));
        assert_eq!(read_maybe::<i64>(&[16, 1]), Err(FieldError::Absent(8)));
        for text in ["", "nightly", "n\u{e4}chtlich"] {
            assert_eq!(write_text(text), DeclaredText { text: Some(text.into()) }.encode_to_vec());
            assert_eq!(read_text(&write_text(text), decode), Ok(text.to_owned()));
        }
        assert_eq!(read_text(&[], decode), Err(FieldError::Absent(10)));
        assert_eq!(read_text(&[10, 1, 255], decode), Err(FieldError::Malformed(10)));
        assert_eq!(read_text(&[10, 0, 8, 1], decode), Err(FieldError::Trailing));
    }

    #[test]
    fn a_message_has_the_bytes_of_its_schema_and_reads_back() {
        for (number, signed) in [(0, 0), (1, -1), (127, i64::MIN), (128, i64::MAX), (u64::MAX, 300)] {
            let bytes = write_three(number, signed, [7u8; 32]);
            let declared = Declared { number: Some(number), signed: Some(signed), digest: Some(vec![7; 32]) };
            assert_eq!(bytes, declared.encode_to_vec());
            assert_eq!(read_three(&bytes), Ok((number, signed, [7u8; 32])));
            for end in 0..bytes.len() { assert!(read_three::<u64, i64, [u8; 32]>(&bytes[..end]).is_err()); }
        }
        assert_eq!((write_one(true), write_one(false)), (vec![8, 1], vec![8, 0]));
    }

    #[test]
    fn no_other_bytes_are_read() {
        assert_eq!(read_one::<bool>(&[8, 2]), Err(FieldError::Malformed(8)));
        assert_eq!(read_one::<u64>(&[8, 1, 8, 1]), Err(FieldError::Trailing));
        assert_eq!(read_two::<u64, i64>(&[16, 1, 8, 1]), Err(FieldError::Absent(8)));
        assert_eq!(read_two::<u64, [u8; 2]>(&[8, 1, 18, 1, 0]), Err(FieldError::Malformed(18)));
    }
}
