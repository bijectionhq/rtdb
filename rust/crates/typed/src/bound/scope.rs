//! The canonical bytes of a bound's scope group: equal bytes exactly for equal typed tuples.
#![allow(unexpected_cfgs)]

use crate::model::{F64, Value};
use rtdb_value::float_bits;
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use rtdb_value::big_endian;
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use vstd::{prelude::*, utf8::encode_utf8};

/// A scope column's value. A total groups only by these types.
enum Part<'a> {
    Null,
    Bool(bool),
    Int64(i64),
    /// The binary64 bits.
    Float64(u64),
    /// UTF-8.
    Utf8(&'a [u8]),
    Binary(&'a [u8]),
    Timestamp(i64),
    Id(&'a [u8]),
}

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {
    /// What a part means. All NaNs are one value.
    pub(crate) enum Scalar {
        Null,
        Bool(bool),
        Int64(i64),
        Float64(u64),
        Utf8(Seq<u8>),
        Binary(Seq<u8>),
        Timestamp(i64),
        Id(Seq<u8>),
    }

    impl Part<'_> {
        spec fn scalar(self) -> Scalar {
            match self {
                Part::Null => Scalar::Null,
                Part::Bool(value) => Scalar::Bool(value),
                Part::Int64(value) => Scalar::Int64(value),
                Part::Float64(bits) => Scalar::Float64(float_bits::canonical_of(bits)),
                Part::Utf8(bytes) => Scalar::Utf8(bytes@),
                Part::Binary(bytes) => Scalar::Binary(bytes@),
                Part::Timestamp(value) => Scalar::Timestamp(value),
                Part::Id(bytes) => Scalar::Id(bytes@),
            }
        }
    }

    /// What a value means in a scope, given the bits of its floats. `None` for a type no total groups by.
    pub(crate) open spec fn meaning(value: Value, repr: spec_fn(F64) -> u64) -> Option<Scalar> {
        match value {
            Value::Null => Some(Scalar::Null),
            Value::Bool(value) => Some(Scalar::Bool(value)),
            Value::Int64(value) => Some(Scalar::Int64(value)),
            Value::Float64(value) => Some(Scalar::Float64(float_bits::canonical_of(repr(value)))),
            Value::Utf8(text) => Some(Scalar::Utf8(encode_utf8(text@))),
            Value::Binary(bytes) => Some(Scalar::Binary(bytes@)),
            Value::Timestamp(value) => Some(Scalar::Timestamp(value)),
            Value::Id(bytes) => Some(Scalar::Id(bytes@)),
            _ => None,
        }
    }

    pub(crate) open spec fn meanings(values: Seq<Value>, repr: spec_fn(F64) -> u64) -> Seq<Scalar> {
        values.map_values(|value: Value| meaning(value, repr)->0)
    }

    pub(crate) open spec fn groupable(values: Seq<Value>, repr: spec_fn(F64) -> u64) -> bool {
        forall|i: int| 0 <= i < values.len() ==> (#[trigger] meaning(values[i], repr)) is Some
    }

    /// `bits` answers every float with its representation.
    pub(crate) open spec fn represents<B: Fn(&F64) -> u64>(bits: B, repr: spec_fn(F64) -> u64) -> bool {
        forall|value: &F64, out: u64| #[trigger] bits.ensures((value,), out) ==> out == repr(*value)
    }

    spec fn scalars(parts: Seq<Part<'_>>) -> Seq<Scalar> { parts.map_values(|part: Part<'_>| part.scalar()) }

    pub(crate) open spec fn word(value: u64) -> Seq<u8> {
        seq![value as u8, (value >> 8u64) as u8, (value >> 16u64) as u8, (value >> 24u64) as u8,
            (value >> 32u64) as u8, (value >> 40u64) as u8, (value >> 48u64) as u8, (value >> 56u64) as u8]
    }

    pub(crate) open spec fn tag(value: u8) -> Seq<u8> { seq![value, 0u8, 0u8, 0u8] }

    pub(crate) open spec fn sized(bytes: Seq<u8>) -> Seq<u8> { word(bytes.len() as u64) + bytes }

    pub(crate) open spec fn part_bytes(part: Scalar) -> Seq<u8> {
        match part {
            Scalar::Null => tag(0),
            Scalar::Bool(value) => tag(1) + seq![if value { 1u8 } else { 0u8 }],
            Scalar::Int64(value) => tag(2) + word(value as u64),
            Scalar::Float64(bits) => tag(3) + word(bits),
            Scalar::Utf8(bytes) => tag(4) + sized(bytes),
            Scalar::Binary(bytes) => tag(5) + sized(bytes),
            Scalar::Timestamp(value) => tag(6) + word(value as u64),
            Scalar::Id(bytes) => tag(7) + sized(bytes),
        }
    }

    pub(crate) open spec fn list_bytes(parts: Seq<Scalar>) -> Seq<u8>
        decreases parts.len()
    {
        if parts.len() == 0 { Seq::empty() } else { part_bytes(parts[0]) + list_bytes(parts.drop_first()) }
    }

    pub(crate) open spec fn scope_of(parts: Seq<Scalar>) -> Seq<u8> { word(parts.len() as u64) + list_bytes(parts) }

    /// Every length is held in memory.
    pub(crate) open spec fn sizes(parts: Seq<Scalar>) -> bool {
        &&& parts.len() <= u64::MAX
        &&& forall|i: int| 0 <= i < parts.len() ==> held(#[trigger] parts[i])
    }

    pub(crate) open spec fn held(part: Scalar) -> bool {
        match part {
            Scalar::Utf8(bytes) | Scalar::Binary(bytes) | Scalar::Id(bytes) => bytes.len() <= u64::MAX,
            _ => true,
        }
    }

    proof fn word_injects(a: u64, b: u64)
        requires word(a) == word(b),
        ensures a == b,
    {
        let (x, y) = (word(a), word(b));
        assert(x[0] == y[0] && x[1] == y[1] && x[2] == y[2] && x[3] == y[3] && x[4] == y[4] && x[5] == y[5] && x[6] == y[6] && x[7] == y[7]);
        assert(a == b) by (bit_vector)
            requires
                a as u8 == b as u8, (a >> 8u64) as u8 == (b >> 8u64) as u8, (a >> 16u64) as u8 == (b >> 16u64) as u8,
                (a >> 24u64) as u8 == (b >> 24u64) as u8, (a >> 32u64) as u8 == (b >> 32u64) as u8,
                (a >> 40u64) as u8 == (b >> 40u64) as u8, (a >> 48u64) as u8 == (b >> 48u64) as u8,
                (a >> 56u64) as u8 == (b >> 56u64) as u8;
    }

    proof fn word_split(a: u64, x: Seq<u8>, b: u64, y: Seq<u8>)
        requires word(a) + x == word(b) + y,
        ensures a == b, x == y,
    {
        big_endian::heads(word(a), word(b), x, y);
        word_injects(a, b);
    }

    proof fn sized_split(a: Seq<u8>, x: Seq<u8>, b: Seq<u8>, y: Seq<u8>)
        requires sized(a) + x == sized(b) + y, a.len() <= u64::MAX, b.len() <= u64::MAX,
        ensures a == b, x == y,
    {
        assert(sized(a) + x =~= word(a.len() as u64) + (a + x));
        assert(sized(b) + y =~= word(b.len() as u64) + (b + y));
        word_split(a.len() as u64, a + x, b.len() as u64, b + y);
        big_endian::heads(a, b, x, y);
    }

    spec fn rank(part: Scalar) -> u8 {
        match part {
            Scalar::Null => 0, Scalar::Bool(_) => 1, Scalar::Int64(_) => 2, Scalar::Float64(_) => 3,
            Scalar::Utf8(_) => 4, Scalar::Binary(_) => 5, Scalar::Timestamp(_) => 6, Scalar::Id(_) => 7,
        }
    }

    spec fn payload(part: Scalar) -> Seq<u8> {
        match part {
            Scalar::Null => Seq::empty(),
            Scalar::Bool(value) => seq![if value { 1u8 } else { 0u8 }],
            Scalar::Int64(value) | Scalar::Timestamp(value) => word(value as u64),
            Scalar::Float64(bits) => word(bits),
            Scalar::Utf8(bytes) | Scalar::Binary(bytes) | Scalar::Id(bytes) => sized(bytes),
        }
    }

    proof fn part_split(a: Scalar, x: Seq<u8>, b: Scalar, y: Seq<u8>)
        requires part_bytes(a) + x == part_bytes(b) + y, held(a), held(b),
        ensures a == b, x == y,
    {
        assert(part_bytes(a) + x =~= tag(rank(a)) + (payload(a) + x));
        assert(part_bytes(b) + y =~= tag(rank(b)) + (payload(b) + y));
        big_endian::heads(tag(rank(a)), tag(rank(b)), payload(a) + x, payload(b) + y);
        assert(tag(rank(a))[0] == tag(rank(b))[0]);
        match (a, b) {
            (Scalar::Null, Scalar::Null) => { big_endian::heads(payload(a), payload(b), x, y); }
            (Scalar::Bool(_), Scalar::Bool(_)) => {
                big_endian::heads(payload(a), payload(b), x, y);
                assert(payload(a)[0] == payload(b)[0]);
            }
            (Scalar::Int64(p), Scalar::Int64(q)) | (Scalar::Timestamp(p), Scalar::Timestamp(q)) => {
                word_split(p as u64, x, q as u64, y);
                assert(p as u64 == q as u64 ==> p == q) by (bit_vector);
            }
            (Scalar::Float64(p), Scalar::Float64(q)) => { word_split(p, x, q, y); }
            (Scalar::Utf8(p), Scalar::Utf8(q)) | (Scalar::Binary(p), Scalar::Binary(q)) | (Scalar::Id(p), Scalar::Id(q)) => {
                sized_split(p, x, q, y);
            }
            _ => { assert(false); }
        }
    }

    proof fn list_injects(a: Seq<Scalar>, b: Seq<Scalar>)
        requires a.len() == b.len(), list_bytes(a) == list_bytes(b), sizes(a), sizes(b),
        ensures a == b,
        decreases a.len(),
    {
        if a.len() > 0 {
            part_split(a[0], list_bytes(a.drop_first()), b[0], list_bytes(b.drop_first()));
            assert(sizes(a.drop_first())) by {
                assert forall|i: int| 0 <= i < a.drop_first().len() implies held(#[trigger] a.drop_first()[i]) by { assert(held(a[i + 1])); }
            }
            assert(sizes(b.drop_first())) by {
                assert forall|i: int| 0 <= i < b.drop_first().len() implies held(#[trigger] b.drop_first()[i]) by { assert(held(b[i + 1])); }
            }
            list_injects(a.drop_first(), b.drop_first());
            assert(a =~= seq![a[0]] + a.drop_first());
            assert(b =~= seq![b[0]] + b.drop_first());
        } else { assert(a =~= b); }
    }

    /// Two groups share a key's scope bytes exactly when their tuples are equal.
    pub(crate) proof fn scope_injects(a: Seq<Scalar>, b: Seq<Scalar>)
        requires sizes(a), sizes(b),
        ensures (scope_of(a) == scope_of(b)) == (a == b),
    {
        if scope_of(a) == scope_of(b) {
            word_split(a.len() as u64, list_bytes(a), b.len() as u64, list_bytes(b));
            list_injects(a, b);
        }
    }

    proof fn list_push(parts: Seq<Scalar>, part: Scalar)
        ensures list_bytes(parts.push(part)) == list_bytes(parts) + part_bytes(part),
        decreases parts.len(),
    {
        let next = parts.push(part);
        if parts.len() == 0 {
            reveal_with_fuel(list_bytes, 2);
            assert(next.drop_first() =~= Seq::empty());
            assert(list_bytes(next) =~= list_bytes(parts) + part_bytes(part));
        } else {
            list_push(parts.drop_first(), part);
            assert(next.drop_first() =~= parts.drop_first().push(part));
            assert(list_bytes(next) =~= list_bytes(parts) + part_bytes(part));
        }
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(ensures final(out)@ == old(out)@ + word(value)))]
#[allow(clippy::cast_possible_truncation)] // Each byte is the low part of its shift.
fn put_word(out: &mut Vec<u8>, value: u64) {
    out.push(value as u8);
    out.push((value >> 8) as u8);
    out.push((value >> 16) as u8);
    out.push((value >> 24) as u8);
    out.push((value >> 32) as u8);
    out.push((value >> 40) as u8);
    out.push((value >> 48) as u8);
    out.push((value >> 56) as u8);
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { assert(out@ =~= old(out)@ + word(value)); }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(ensures final(out)@ == old(out)@ + tag(value)))]
fn put_tag(out: &mut Vec<u8>, value: u8) {
    out.push(value);
    out.push(0);
    out.push(0);
    out.push(0);
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { assert(out@ =~= old(out)@ + tag(value)); }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(ensures final(out)@ == old(out)@ + tag(value) + sized(bytes@), bytes@.len() <= u64::MAX))]
fn put_sized(out: &mut Vec<u8>, value: u8, bytes: &[u8]) {
    put_tag(out, value);
    put_word(out, bytes.len() as u64);
    out.extend_from_slice(bytes);
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { assert(out@ =~= old(out)@ + tag(value) + sized(bytes@)); assert(bytes@.len() == bytes.len()); }
}

/// The scope bytes of a group's column values in declared order. `None` for a type no total groups by.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    requires forall|value: &F64| #[trigger] bits.requires((value,)),
    ensures
        forall|repr: spec_fn(F64) -> u64| #[trigger] represents(*bits, repr) ==> {
            &&& out.is_some() == groupable(values@, repr)
            &&& out matches Some(bytes) ==> bytes@ == scope_of(meanings(values@, repr)) && sizes(meanings(values@, repr))
        },
))]
pub(crate) fn bytes<B: Fn(&F64) -> u64>(values: &[Value], bits: &B) -> Option<Vec<u8>> {
    let mut parts: Vec<Part<'_>> = Vec::with_capacity(values.len());
    let mut i = 0;
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        invariant
            i <= values.len(), parts@.len() == i,
            forall|value: &F64| #[trigger] bits.requires((value,)),
            forall|repr: spec_fn(F64) -> u64, j: int| #[trigger] represents(*bits, repr) && 0 <= j < i ==>
                #[trigger] meaning(values@[j], repr) == Some(parts@[j].scalar()),
        decreases values.len() - i,
    ))]
    while i < values.len() {
        parts.push(part(&values[i], bits)?);
        i += 1;
    }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        assert forall|repr: spec_fn(F64) -> u64| #[trigger] represents(*bits, repr) implies
            groupable(values@, repr) && scalars(parts@) == meanings(values@, repr) by {
            assert forall|j: int| 0 <= j < values@.len() implies scalars(parts@)[j] == meanings(values@, repr)[j] by {
                assert(meaning(values@[j], repr) == Some(parts@[j].scalar()));
            }
            assert(scalars(parts@) =~= meanings(values@, repr));
        }
    }
    Some(encode(&parts))
}

/// The types [`crate::model::ColumnType::ordered`] admits, and null.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    requires forall|value: &F64| #[trigger] bits.requires((value,)),
    ensures
        forall|repr: spec_fn(F64) -> u64| #[trigger] represents(*bits, repr) ==>
            meaning(*value, repr) == (match out { Some(part) => Some(part.scalar()), None => None }),
))]
fn part<'a, B: Fn(&F64) -> u64>(value: &'a Value, bits: &B) -> Option<Part<'a>> {
    Some(match value {
        Value::Null => Part::Null,
        Value::Bool(value) => Part::Bool(*value),
        Value::Int64(value) => Part::Int64(*value),
        Value::Float64(value) => Part::Float64(bits(value)),
        Value::Utf8(text) => Part::Utf8(str::as_bytes(text.as_str())),
        Value::Binary(bytes) => Part::Binary(bytes.as_slice()),
        Value::Timestamp(micros) => Part::Timestamp(*micros),
        Value::Id(bytes) => Part::Id(bytes.as_slice()),
        Value::Vector(_) | Value::Point { .. } | Value::List(_) | Value::Struct(_) | Value::Decimal { .. } | Value::Geometry(_) => return None,
    })
}

/// A count, then each part's tag and value. Integers are little-endian and bytes carry their length.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out@ == scope_of(scalars(parts@)), sizes(scalars(parts@))))]
#[allow(clippy::cast_sign_loss, clippy::bool_to_int_with_if)] // The two's complement bits are stored, and a flag as one byte.
fn encode(parts: &[Part<'_>]) -> Vec<u8> {
    let mut out = Vec::with_capacity(parts.len().saturating_mul(16).saturating_add(8));
    put_word(&mut out, parts.len() as u64);
    let mut i = 0;
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { assert(scalars(parts@).take(0) =~= Seq::empty()); assert(out@ =~= word(parts.len() as u64) + list_bytes(Seq::empty())); }
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(
        invariant
            i <= parts.len(),
            out@ == word(parts.len() as u64) + list_bytes(scalars(parts@).take(i as int)),
            forall|j: int| 0 <= j < i ==> held(#[trigger] scalars(parts@)[j]),
        decreases parts.len() - i,
    ))]
    while i < parts.len() {
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof_decl! { let ghost before = out@; let ghost all = scalars(parts@); }
        match &parts[i] {
            Part::Null => put_tag(&mut out, 0),
            Part::Bool(value) => {
                put_tag(&mut out, 1);
                out.push(if *value { 1 } else { 0 });
            }
            Part::Int64(value) => {
                put_tag(&mut out, 2);
                put_word(&mut out, *value as u64);
            }
            Part::Float64(bits) => {
                put_tag(&mut out, 3);
                put_word(&mut out, float_bits::canonical(*bits));
            }
            Part::Utf8(bytes) => put_sized(&mut out, 4, bytes),
            Part::Binary(bytes) => put_sized(&mut out, 5, bytes),
            Part::Timestamp(value) => {
                put_tag(&mut out, 6);
                put_word(&mut out, *value as u64);
            }
            Part::Id(bytes) => put_sized(&mut out, 7, bytes),
        }
        #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
        proof! {
            let part = all[i as int];
            assert(part == parts@[i as int].scalar());
            assert(held(part));
            assert(out@ =~= before + part_bytes(part));
            assert(all.take(i + 1) =~= all.take(i as int).push(part));
            list_push(all.take(i as int), part);
            assert(out@ =~= word(parts.len() as u64) + list_bytes(all.take(i + 1)));
        }
        i += 1;
    }
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! { assert(scalars(parts@).take(i as int) =~= scalars(parts@)); }
    out
}
