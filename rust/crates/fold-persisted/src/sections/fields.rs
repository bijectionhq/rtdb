//! Messages of which every field stands, each once and in the order of its number.
//!
//! A section with such a message says which values its fields hold. That the message reads back, that two sections never share
//! their bytes and that no other bytes are read is proved here once, for every kind of field ([`Field`]) and every count of
//! fields. A reader accepts exactly what a writer wrote, as [`rtdb_value::proto_field`] says. The Verus area is `section_fields`.

#![allow(unexpected_cfgs)]

use rtdb_value::proto_field::{FieldError, end, put_bytes, put_number, put_signed, take_fixed, take_number, take_signed};
#[cfg(verus_keep_ghost)]
use {
    rtdb_value::proto_field::{bytes_spec, lemma_fixed_read, lemma_number_read, lemma_signed_read, number_spec, signed_spec},
    vstd::prelude::*,
};

#[cfg(not(verus_keep_ghost))]
pub trait Image {}
#[cfg(not(verus_keep_ghost))]
impl<T> Image for T {}

#[cfg(verus_keep_ghost)]
verus! {

/// What a field with the number `number` writes for a value.
pub trait Image: Sized {
    spec fn image(self, number: u8) -> Seq<u8>;

    /// The bytes give back the value, whatever follows them.
    proof fn splits(number: u8, a: Self, b: Self, after_a: Seq<u8>, after_b: Seq<u8>)
        requires 0 < number <= 15, a.image(number) + after_a == b.image(number) + after_b,
        ensures a == b, after_a == after_b;
}

pub open spec fn number_key(number: u8) -> u8 { (number * 8) as u8 }

pub open spec fn bytes_key(number: u8) -> u8 { (number * 8 + 2) as u8 }

impl Image for u64 {
    open spec fn image(self, number: u8) -> Seq<u8> { number_spec(number_key(number), self) }

    proof fn splits(number: u8, a: Self, b: Self, after_a: Seq<u8>, after_b: Seq<u8>) {
        lemma_number_read(number_key(number), a, after_a);
        lemma_number_read(number_key(number), b, after_b);
    }
}

impl Image for i64 {
    open spec fn image(self, number: u8) -> Seq<u8> { signed_spec(number_key(number), self) }

    proof fn splits(number: u8, a: Self, b: Self, after_a: Seq<u8>, after_b: Seq<u8>) {
        lemma_signed_read(number_key(number), a, after_a);
        lemma_signed_read(number_key(number), b, after_b);
    }
}

pub open spec fn truth(held: bool) -> u64 { if held { 1 } else { 0 } }

impl Image for bool {
    open spec fn image(self, number: u8) -> Seq<u8> { number_spec(number_key(number), truth(self)) }

    proof fn splits(number: u8, a: Self, b: Self, after_a: Seq<u8>, after_b: Seq<u8>) {
        lemma_number_read(number_key(number), truth(a), after_a);
        lemma_number_read(number_key(number), truth(b), after_b);
    }
}

impl<const N: usize> Image for [u8; N] {
    open spec fn image(self, number: u8) -> Seq<u8> { bytes_spec(bytes_key(number), self@) }

    proof fn splits(number: u8, a: Self, b: Self, after_a: Seq<u8>, after_b: Seq<u8>) {
        assert(a@.len() == N && b@.len() == N);
        lemma_fixed_read(bytes_key(number), a@, after_a);
        lemma_fixed_read(bytes_key(number), b@, after_b);
        assert(a =~= b);
    }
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
    #[cfg_attr(verus_keep_ghost, verus_spec(ensures final(out)@ == old(out)@ + self.image(number)))]
    fn put(self, out: &mut Vec<u8>, number: u8) { put_number(out, number * 8, self); }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out matches Ok((value, rest)) ==> bytes@ == value.image(number) + rest@,
        out is Err ==> forall|value: Self, rest: Seq<u8>| bytes@ != #[trigger] (value.image(number) + rest),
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
impl Field for i64 {
    #[cfg_attr(verus_keep_ghost, verus_spec(ensures final(out)@ == old(out)@ + self.image(number)))]
    fn put(self, out: &mut Vec<u8>, number: u8) { put_signed(out, number * 8, self); }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out matches Ok((value, rest)) ==> bytes@ == value.image(number) + rest@,
        out is Err ==> forall|value: Self, rest: Seq<u8>| bytes@ != #[trigger] (value.image(number) + rest),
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
    #[cfg_attr(verus_keep_ghost, verus_spec(ensures final(out)@ == old(out)@ + self.image(number)))]
    fn put(self, out: &mut Vec<u8>, number: u8) { put_number(out, number * 8, if self { 1 } else { 0 }); }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out matches Ok((value, rest)) ==> bytes@ == value.image(number) + rest@,
        out is Err ==> forall|value: Self, rest: Seq<u8>| bytes@ != #[trigger] (value.image(number) + rest),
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
    #[cfg_attr(verus_keep_ghost, verus_spec(ensures final(out)@ == old(out)@ + self.image(number)))]
    fn put(self, out: &mut Vec<u8>, number: u8) { put_bytes(out, number * 8 + 2, &self); }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out matches Ok((value, rest)) ==> bytes@ == value.image(number) + rest@,
        out is Err ==> forall|value: Self, rest: Seq<u8>| bytes@ != #[trigger] (value.image(number) + rest),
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
